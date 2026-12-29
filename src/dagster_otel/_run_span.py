"""A run-level root span, emitted from the run worker (Issue #136).

`traced_executor(some_executor)` wraps any executor. The wrapped executor's `execute()`
runs in the run worker process of every run, however it was started (schedule, sensor,
manual, an external caller), so it can open one span covering the whole run and end it
when the step event stream ends. Every `@traced()` step of that run then parents under
it, instead of under its upstream step: multiple roots and fan-in need no special
handling, and a step's dependencies are `Link`s to its upstream steps.

The run span's `span_id` is derived from the run_id, the same way the `trace_id`
already is, and a step's own `span_id` from `(run_id, step_key, attempt)` (Issue #138).
A step therefore knows its parent, and the target of every `Link`, without reading
anything another step published, and publishes nothing itself. It needs no run tag
marking the run as opted in either: it looks at its own job's executor (every process
of a run imports the same job definition), which is a `_TracedExecutorDefinition` when
the run span is on.

If the run was seeded with an external trace context (`EXTERNAL_TRACE_CONTEXT_TAG_KEY`,
which `traced_sensor()`/`traced_schedule()` also write for the runs they launch), the
run span is a child of that context and the whole run shares its trace_id.

`traced_executor(..., attributes=...)` accepts an optional callback that receives the
`DagsterRun` when the run span opens and returns extra attributes for that span (Issue
#161), for values such as run tags that differ per run.

Known limits, all of the "the run worker itself died" kind: if the run worker is
killed (OOM, node loss) the run span is never ended, so never exported, and the steps
that did run point at a parent that isn't there. `execute_in_process()` ignores the
job's executor, so it emits no run span, and its steps are parented as before. The graph
spans (Issue #139) are emitted when the run ends, so they share the first limit and a graph
is not visible while its run is going; see `_emit_graph_spans`.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from dagster import AssetKey, ExecutorDefinition
from dagster._core.events import DagsterEvent, DagsterEventType
from dagster._core.executor.base import Executor
from opentelemetry import trace
from opentelemetry.trace import Link, SpanContext, Status, StatusCode, TraceFlags
from opentelemetry.util.types import AttributeValue

from dagster_otel._dagster_compat import (
    GraphInstance,
    asset_keys_of_graph,
    graph_instances,
    step_events,
    step_is_traced,
)
from dagster_otel._propagation import (
    _find_external_carrier,
    _upstream_step_keys,
    _walk_ancestor_runs,
    carrier_to_span_context,
)
from dagster_otel._setup import (
    _current_run_id,
    _forced_span_id,
    _graph_span_id,
    _sdk_disabled,
    _span_id_from_run_id,
    _step_span_id,
    _trace_id_from_run_id,
    configure,
    current_sampler,
    get_tracer,
)

if TYPE_CHECKING:
    from dagster._core.execution.context.system import PlanOrchestrationContext
    from dagster._core.execution.plan.plan import ExecutionPlan
    from dagster._core.execution.retries import RetryMode
    from dagster._core.execution.step_dependency_config import StepDependencyConfig

    from dagster_otel._types import ExecutionContext

logger = logging.getLogger(__name__)

#: At most this many asset keys go in the span *name* of an implicit asset job
#: (`__ASSET_JOB`), which would otherwise be the same unhelpful name for every
#: materialization. All of them are still in the `dagster.asset_keys` attribute.
_MAX_ASSET_KEYS_IN_NAME = 3

#: What `traced_executor(attributes=...)` takes (Issue #161): called once with the
#: `DagsterRun` as the run span opens, returning the extra attributes to put on it.
RunAttributes = Callable[[Any], Mapping[str, AttributeValue]]


def _run_trace_flags(trace_id: int, external: SpanContext | None) -> TraceFlags:
    """Whether the run span is sampled, asked again (Issue #172). A step only builds its
    parent from ids, so it puts the same question to the sampler that the run span's
    start did: the same trace_id and the same parent, `external` or none. A parent-based
    sampler believes this flag, so a fixed "sampled" kept the steps of a sampled-out run.

    The built-in samplers decide by the trace_id and the parent alone. One that also
    looks at the span's name or attributes may answer differently here, where neither
    is known.
    """
    sampler = current_sampler()
    if sampler is None:
        return TraceFlags(TraceFlags.SAMPLED)
    parent = None
    if external is not None:
        parent = trace.set_span_in_context(trace.NonRecordingSpan(external))
    try:
        sampled = sampler.should_sample(parent, trace_id, "run").decision.is_sampled()
    except Exception:  # noqa: BLE001 -- tracing must not fail the run
        logger.warning("the sampler failed; treating the run as sampled", exc_info=True)
        sampled = True
    return TraceFlags(TraceFlags.SAMPLED if sampled else TraceFlags.DEFAULT)


def run_span_context(run_id: str, external: SpanContext | None = None) -> SpanContext:
    """The context every step of `run_id` uses as its parent: the run span's.

    `external` is the span context the run was seeded with (if any), whose trace_id the
    run span -- and so every step -- shares instead of the run_id-derived one.
    """
    trace_id = external.trace_id if external is not None else _trace_id_from_run_id(run_id)
    return SpanContext(
        trace_id=trace_id,
        span_id=_span_id_from_run_id(run_id),
        is_remote=True,
        trace_flags=_run_trace_flags(trace_id, external),
    )


def graph_span_context(
    run_id: str, instance: GraphInstance, external: SpanContext | None = None
) -> SpanContext:
    """The context of the span of one instance of a `@graph`/`@graph_asset` (Issue #139)."""
    run = run_span_context(run_id, external)
    return SpanContext(
        trace_id=run.trace_id,
        span_id=_graph_span_id(run_id, *instance),
        is_remote=True,
        trace_flags=run.trace_flags,
    )


def parent_span_context(
    run_id: str, enclosing: Sequence[GraphInstance], external: SpanContext | None = None
) -> SpanContext:
    """What a step, or a graph, whose enclosing graphs are `enclosing` (outermost first)
    parents under: the innermost graph's span, or the run span when it is not in one."""
    if enclosing:
        return graph_span_context(run_id, enclosing[-1], external)
    return run_span_context(run_id, external)


def run_span_enabled(context: ExecutionContext) -> bool:
    """Whether this step's run emits a run span, i.e. its job runs under a
    `traced_executor`. Read off the job definition every process of the run imports,
    so no run tag has to carry it to the step."""
    job_def = getattr(context, "job_def", None)
    return isinstance(getattr(job_def, "executor_def", None), _TracedExecutorDefinition)


def step_span_context(
    run_id: str, step_key: str, attempt: int, external: SpanContext | None = None
) -> SpanContext:
    """The context of one attempt of one step, built from ids alone (Issue #138). It is
    what a `Link` to that step points at, and what the step's own span is created with:
    both come from the same derivation, so nothing has to be published for the link to
    find its target."""
    run = run_span_context(run_id, external)
    return SpanContext(
        trace_id=run.trace_id,
        span_id=_step_span_id(run_id, step_key, attempt),
        is_remote=True,
        trace_flags=run.trace_flags,
    )


def _attempts_in_run(instance: Any, run_id: str, step_key: str) -> int:
    """How many attempts of `step_key` preceded the last one in `run_id`: the number of
    times it was sent up for retry. That is the last attempt's `retry_number`, which
    `KnownExecutionState` has only for the run in progress, not for a parent run."""
    events = instance.all_logs(run_id, of_type=DagsterEventType.STEP_UP_FOR_RETRY)
    return sum(1 for event in events if event.step_key == step_key)


def upstream_step_span_contexts(
    context: ExecutionContext, external: SpanContext | None
) -> list[SpanContext]:
    """The span of the attempt that finished each traced step this one depends on, sorted by
    step key so the Links come out in a stable order. None are looked up in anything
    another step wrote.

    Within this run, the upstream's last attempt is the number of attempts that
    preceded it, which Dagster hands every step (`previous_retry_attempts`). After a
    retry-from-failure, an upstream that was not re-run belongs to a parent run:
    `parent_state` is a chain of (run_id, the outputs that run produced), and the first
    one holding the upstream's output names the run. That run's attempt count is not
    handed down, so it is read from that run's event log.
    """
    step_context = context.get_step_execution_context()
    known_state = step_context.get_known_state()
    retry_state = known_state.get_retry_state()
    executed_here = set(step_context.execution_plan.step_keys_to_execute)
    contexts = []
    for key in sorted(_upstream_step_keys(context)):
        # Issue #141: an upstream that is not traced has no span to link to.
        if not step_is_traced(context.job_def, step_context.execution_plan, key):
            continue
        run_id, attempt = context.run.run_id, retry_state.get_attempt_count(key)
        if key not in executed_here:
            # `PastExecutionState.parent_state` is typed `object` (no cycles in a NamedTuple).
            past: Any = known_state.parent_state
            while past is not None:
                if any(handle.step_key == key for handle in past.produced_outputs):
                    run_id = past.run_id
                    attempt = _attempts_in_run(context.instance, run_id, key)
                    break
                past = past.parent_state
        contexts.append(step_span_context(run_id, key, attempt, external))
    return contexts


def _span_name_and_attributes(
    run: Any, implicit_job_assets: Iterable[AssetKey] = ()
) -> tuple[str, dict[str, str]]:
    """The run span's name and attributes. An implicit asset job (`__ASSET_JOB`) is named
    after its assets, and a run that did not select any (a GraphQL launch with no
    selection, say) gets the job's own, `implicit_job_assets`."""
    attributes = {"dagster.run_id": run.run_id, "dagster.job_name": run.job_name}
    implicit = run.job_name.startswith("__ASSET_JOB")
    keys = run.asset_selection or (implicit_job_assets if implicit else ())
    asset_keys = sorted(k.to_user_string() for k in keys)
    if asset_keys:
        attributes["dagster.asset_keys"] = ",".join(asset_keys)
    if implicit and asset_keys:
        shown = ", ".join(asset_keys[:_MAX_ASSET_KEYS_IN_NAME])
        more = ", ..." if len(asset_keys) > _MAX_ASSET_KEYS_IN_NAME else ""
        return f"run {shown}{more}", attributes
    return f"run {run.job_name}", attributes


def _user_attributes(run: Any, attributes: RunAttributes | None) -> dict[str, AttributeValue]:
    """The extra attributes for the run span (Issue #161). A callback that raises, or
    returns something that is not a mapping, costs the run span its custom attributes
    and a warning, never the run itself: telemetry does not fail a run."""
    if attributes is None:
        return {}
    try:
        return dict(attributes(run))
    except Exception:
        logger.warning(
            "the `attributes` callback of traced_executor() failed; "
            "the run span has no custom attributes",
            exc_info=True,
        )
        return {}


def _emit_graph_spans(
    instance: Any, job_def: Any, run_id: str, external: SpanContext | None
) -> None:
    """One span per `@graph`/`@graph_asset` that ran a step in this run (Issue #139),
    between the run span and the steps, nested like the graphs are.

    A graph is not a step, so nothing runs "as" it: it is the span from the first to the
    last event of any step under it. Those are read from the run's event log when the run
    ends, so the times are the steps' own (an event's receipt time here would trail the
    step's start), and a graph none of whose steps ran (a retry that skipped it) has no
    span. Every instance of a dynamically mapped graph gets its own span, `graph name[key]`.

    Revisit if either of these starts to matter. The spans are emitted once, when the run
    ends, so a graph is not visible while the run is still going, and none is if the run
    worker dies (the same limit as the run span's). And it reads every step event of the
    run back from the event log in one call, which is fine for a run of hundreds of steps
    but would want paging, or tracking from the executor's own event stream, for a run of
    many thousands.
    """
    graphs: dict[GraphInstance, dict[str, Any]] = {}
    for event in step_events(instance, run_id):
        enclosing = graph_instances(job_def, event.step_handle)
        for depth, graph_instance in enumerate(enclosing):
            graph = graphs.setdefault(
                graph_instance,
                {"start": None, "end": 0.0, "failed": False, "parents": enclosing[:depth]},
            )
            if event.event_type == DagsterEventType.STEP_START:
                graph["start"] = min(graph["start"] or event.timestamp, event.timestamp)
            graph["end"] = max(graph["end"], event.timestamp)
            graph["failed"] = graph["failed"] or event.event_type == DagsterEventType.STEP_FAILURE

    tracer = get_tracer("dagster_otel")
    # Outer graphs first, so a parent is always started before its children.
    for graph_instance in sorted(graphs, key=lambda g: len(g[0])):
        path, mapping_key = graph_instance
        graph = graphs[graph_instance]
        attributes = {"dagster.run_id": run_id, "dagster.graph": ".".join(path)}
        if mapping_key is not None:
            attributes["dagster.mapping_key"] = mapping_key
        if len(path) == 1:
            keys = asset_keys_of_graph(job_def.asset_layer, path[0])
            if keys:
                attributes["dagster.asset_keys"] = ",".join(keys)
        parent = parent_span_context(run_id, graph["parents"], external)
        token = _forced_span_id.set(_graph_span_id(run_id, path, mapping_key))
        try:
            span = tracer.start_span(
                f"graph {path[-1]}" + ("" if mapping_key is None else f"[{mapping_key}]"),
                context=trace.set_span_in_context(trace.NonRecordingSpan(parent)),
                attributes=attributes,
                start_time=int((graph["start"] or graph["end"]) * 1e9),
            )
        finally:
            _forced_span_id.reset(token)
        if graph["failed"]:
            span.set_status(Status(StatusCode.ERROR, "a step failed"))
        span.end(end_time=int(graph["end"] * 1e9))


class _TracedExecutor(Executor):
    def __init__(self, inner: Executor, attributes: RunAttributes | None = None) -> None:
        self._inner = inner
        self._attributes = attributes

    @property
    def retries(self) -> RetryMode:
        return self._inner.retries

    @property
    def step_dependency_config(self) -> StepDependencyConfig:
        return self._inner.step_dependency_config

    def __getattr__(self, name: str) -> Any:
        # Executors have extras the base class doesn't declare (e.g. the
        # step-event-or-retry helpers some executors call on themselves).
        return getattr(self._inner, name)

    def execute(
        self, plan_context: PlanOrchestrationContext, execution_plan: ExecutionPlan
    ) -> Iterator[DagsterEvent]:
        if _sdk_disabled():
            yield from self._inner.execute(plan_context, execution_plan)
            return

        configure()
        run = plan_context.dagster_run
        instance = plan_context.instance
        runs = _walk_ancestor_runs(instance, run.run_id)

        external_carrier = _find_external_carrier(instance, runs)
        if external_carrier is not None:
            external = carrier_to_span_context(external_carrier)
            parent_context = trace.set_span_in_context(trace.NonRecordingSpan(external))
        else:
            parent_context = trace.set_span_in_context(trace.INVALID_SPAN)

        # A retry-from-failure run points back at the run it retried.
        links = []
        if run.parent_run_id is not None:
            links.append(Link(run_span_context(run.parent_run_id)))

        job_def = plan_context.job.get_definition()
        name, builtin_attributes = _span_name_and_attributes(
            run, job_def.asset_layer.executable_asset_keys
        )
        attributes = _user_attributes(run, self._attributes)
        # Issue #39/#161: the user's attributes go on first, so a `dagster.*` key of the
        # built-in ones always reports what Dagster says, whatever the callback did.
        attributes.update(builtin_attributes)
        record = instance.get_run_record_by_id(run.run_id)
        started_at = record.start_time if record is not None else None

        run_id_token = _current_run_id.set(run.run_id)
        span_id_token = _forced_span_id.set(_span_id_from_run_id(run.run_id))
        try:
            span = get_tracer("dagster_otel").start_span(
                name,
                context=parent_context,
                links=links,
                attributes=attributes,
                start_time=int(started_at * 1e9) if started_at is not None else None,
            )
        finally:
            _forced_span_id.reset(span_id_token)
            _current_run_id.reset(run_id_token)

        step_failed = False
        try:
            for event in self._inner.execute(plan_context, execution_plan):
                if event.event_type == DagsterEventType.STEP_FAILURE:
                    step_failed = True
                yield event
        except BaseException as exc:
            span.record_exception(exc)
            span.set_status(Status(StatusCode.ERROR, str(exc)))
            raise
        else:
            if step_failed:
                span.set_status(Status(StatusCode.ERROR, "a step failed"))
        finally:
            try:
                _emit_graph_spans(
                    instance,
                    job_def,
                    run.run_id,
                    carrier_to_span_context(external_carrier) if external_carrier else None,
                )
            except Exception:  # noqa: BLE001 -- tracing must not fail the run
                logger.warning("could not emit graph spans", exc_info=True)
            span.end()


class _TracedExecutorDefinition(ExecutorDefinition):
    """Marks a job as opted in to the run span. A subclass, so a step can tell from
    its own job definition; `configured()` keeps the class."""

    def copy_for_configured(self, name: Any, description: Any, config_schema: Any) -> Any:
        return _TracedExecutorDefinition(
            name=name,
            config_schema=config_schema,
            executor_creation_fn=self.executor_creation_fn,
            description=description or self.description,
            requirements=self._requirements_fn,
        )


def traced_executor(
    executor_def: ExecutorDefinition, *, attributes: RunAttributes | None = None
) -> ExecutorDefinition:
    """Wrap `executor_def` so every run emits a run-level root span, and every
    `@traced()` step of it parents under that span (Issue #136).

        defs = Definitions(jobs=[...], executor=traced_executor(multiprocess_executor))

    or per job, `@job(executor_def=traced_executor(k8s_job_executor))`. A job with its
    own `executor_def` ignores the one on `Definitions`, so wrap that one instead.

    Pass `attributes=` to add attributes that vary per run to the run span only (Issue
    #161):

        executor=traced_executor(
            multiprocess_executor,
            attributes=lambda run: {"team": run.tags.get("team", "")},
        )

    The callback is called once in the run worker when the run span opens, with the
    `DagsterRun`, and returns a mapping of extra attributes. Built-in `dagster.*`
    attributes win on a key clash. A callback that raises, or returns something that
    is not a mapping, logs a warning and leaves the run span without custom attributes;
    it never fails the run. Graph and step spans do not get these attributes; use
    `@traced(attributes=...)` for a step span. For deployment-wide values shared by
    every span, use `configure(resource_attributes=...)` or `OTEL_RESOURCE_ATTRIBUTES`
    instead.

    Wrap an already-`configured()` executor, or call `configured()` on the result; both
    work. The run worker is the process that emits the run span, so it needs the same
    `OTEL_*` exporter settings the steps have. Under `K8sRunLauncher` that means the
    run pod's environment too, not only the step pods'.
    """
    if isinstance(executor_def, _TracedExecutorDefinition):
        if attributes is None:
            return executor_def
        raise ValueError(
            "this executor is already wrapped by traced_executor(); "
            "pass `attributes=` on the original call instead"
        )
    inner_creation_fn = executor_def.executor_creation_fn
    if inner_creation_fn is None:
        raise ValueError(f"executor {executor_def.name!r} has no executor_creation_fn to wrap")

    def creation_fn(init_context: Any) -> Executor:
        return _TracedExecutor(inner_creation_fn(init_context), attributes)

    return _TracedExecutorDefinition(
        name=executor_def.name,
        config_schema=cast("Any", executor_def.config_schema),
        executor_creation_fn=creation_fn,
        description=executor_def.description,
        requirements=executor_def.get_requirements,
    )
