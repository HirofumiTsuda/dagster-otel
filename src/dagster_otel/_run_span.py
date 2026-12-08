"""A run-level root span, emitted from the run worker (Issue #136).

`traced_executor(some_executor)` wraps any executor. The wrapped executor's `execute()`
runs in the run worker process of every run, however it was started (schedule, sensor,
manual, an external caller), so it can open one span covering the whole run and end it
when the step event stream ends. Every `@traced()` step of that run then parents under
it, instead of under its upstream step: multiple roots and fan-in need no special
handling, and a step's dependencies are `Link`s to its upstream steps.

The run span's `span_id` is derived from the run_id, the same way the `trace_id`
already is. A step therefore knows its parent without reading anything another step
published, and without a run tag marking the run as opted in: it just looks at its own
job's executor (every process of a run imports the same job definition), which is a
`_TracedExecutorDefinition` when the run span is on.

If the run was seeded with an external trace context (`EXTERNAL_TRACE_CONTEXT_TAG_KEY`,
which `traced_sensor()`/`traced_schedule()` also write for the runs they launch), the
run span is a child of that context and the whole run shares its trace_id.

Known limits, all of the "the run worker itself died" kind: if the run worker is
killed (OOM, node loss) the run span is never ended, so never exported, and the steps
that did run point at a parent that isn't there. `execute_in_process()` ignores the
job's executor, so it emits no run span, and its steps are parented as before.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, cast

from dagster import ExecutorDefinition
from dagster._core.events import DagsterEvent, DagsterEventType
from dagster._core.executor.base import Executor
from opentelemetry import trace
from opentelemetry.trace import Link, SpanContext, Status, StatusCode, TraceFlags

from dagster_otel._propagation import (
    _find_external_carrier,
    _walk_ancestor_runs,
    carrier_to_span_context,
)
from dagster_otel._setup import (
    _current_run_id,
    _current_run_span_id,
    _sdk_disabled,
    _span_id_from_run_id,
    _trace_id_from_run_id,
    configure,
    get_tracer,
)

if TYPE_CHECKING:
    from dagster._core.execution.context.system import PlanOrchestrationContext
    from dagster._core.execution.plan.plan import ExecutionPlan
    from dagster._core.execution.retries import RetryMode
    from dagster._core.execution.step_dependency_config import StepDependencyConfig

    from dagster_otel._types import ExecutionContext

#: At most this many asset keys go in the span *name* of an implicit asset job
#: (`__ASSET_JOB`), which would otherwise be the same unhelpful name for every
#: materialization. All of them are still in the `dagster.asset_keys` attribute.
_MAX_ASSET_KEYS_IN_NAME = 3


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
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )


def run_span_enabled(context: ExecutionContext) -> bool:
    """Whether this step's run emits a run span, i.e. its job runs under a
    `traced_executor`. Read off the job definition every process of the run imports,
    so no run tag has to carry it to the step."""
    job_def = getattr(context, "job_def", None)
    return isinstance(getattr(job_def, "executor_def", None), _TracedExecutorDefinition)


def _span_name_and_attributes(run: Any) -> tuple[str, dict[str, str]]:
    attributes = {"dagster.run_id": run.run_id, "dagster.job_name": run.job_name}
    asset_keys = sorted(k.to_user_string() for k in (run.asset_selection or ()))
    if asset_keys:
        attributes["dagster.asset_keys"] = ",".join(asset_keys)
    if run.job_name.startswith("__ASSET_JOB") and asset_keys:
        shown = ", ".join(asset_keys[:_MAX_ASSET_KEYS_IN_NAME])
        more = ", ..." if len(asset_keys) > _MAX_ASSET_KEYS_IN_NAME else ""
        return f"run {shown}{more}", attributes
    return f"run {run.job_name}", attributes


class _TracedExecutor(Executor):
    def __init__(self, inner: Executor) -> None:
        self._inner = inner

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

        name, attributes = _span_name_and_attributes(run)
        record = instance.get_run_record_by_id(run.run_id)
        started_at = record.start_time if record is not None else None

        run_id_token = _current_run_id.set(run.run_id)
        span_id_token = _current_run_span_id.set(_span_id_from_run_id(run.run_id))
        try:
            span = get_tracer("dagster_otel").start_span(
                name,
                context=parent_context,
                links=links,
                attributes=attributes,
                start_time=int(started_at * 1e9) if started_at is not None else None,
            )
        finally:
            _current_run_span_id.reset(span_id_token)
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


def traced_executor(executor_def: ExecutorDefinition) -> ExecutorDefinition:
    """Wrap `executor_def` so every run emits a run-level root span, and every
    `@traced()` step of it parents under that span (Issue #136).

        defs = Definitions(jobs=[...], executor=traced_executor(multiprocess_executor))

    or per job, `@job(executor_def=traced_executor(k8s_job_executor))`. A job with its
    own `executor_def` ignores the one on `Definitions`, so wrap that one instead.

    Wrap an already-`configured()` executor, or call `configured()` on the result; both
    work. The run worker is the process that emits the run span, so it needs the same
    `OTEL_*` exporter settings the steps have. Under `K8sRunLauncher` that means the
    run pod's environment too, not only the step pods'.
    """
    if isinstance(executor_def, _TracedExecutorDefinition):
        return executor_def
    inner_creation_fn = executor_def.executor_creation_fn
    if inner_creation_fn is None:
        raise ValueError(f"executor {executor_def.name!r} has no executor_creation_fn to wrap")

    def creation_fn(init_context: Any) -> Executor:
        return _TracedExecutor(inner_creation_fn(init_context))

    return _TracedExecutorDefinition(
        name=executor_def.name,
        config_schema=cast("Any", executor_def.config_schema),
        executor_creation_fn=creation_fn,
        description=executor_def.description,
        requirements=executor_def.get_requirements,
    )
