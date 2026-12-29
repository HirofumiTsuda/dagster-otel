"""`traced_executor()` (Issue #136): a run-level root span, with every step under it.

Run through real Dagster (`execute_job` on a reconstructable job, an ephemeral
instance) rather than a fake context: the whole point is what the executor sees in the
run worker and what a step finds out about its own job, neither of which a stand-in
can prove. `in_process_executor` keeps everything in this process so the in-memory
exporter sees every span; the multiprocess/k8s cases are covered by the
verify-tracing skill against a real backend.
"""

import json
import logging
from types import SimpleNamespace
from typing import Any, cast

import pytest
from dagster import (
    AssetKey,
    AssetOut,
    DagsterInstance,
    DagsterRun,
    Definitions,
    DynamicOut,
    DynamicOutput,
    ExecutorDefinition,
    ReexecutionOptions,
    asset,
    define_asset_job,
    execute_job,
    graph,
    graph_asset,
    in_process_executor,
    job,
    multi_asset,
    multiprocess_executor,
    op,
    reconstructable,
)
from opentelemetry import trace
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode, format_span_id, format_trace_id

from dagster_otel import EXTERNAL_TRACE_CONTEXT_TAG_KEY, traced, traced_executor
from dagster_otel._run_span import (
    _span_name_and_attributes,
    _TracedExecutorDefinition,
    run_span_context,
)
from dagster_otel._setup import _graph_span_id, _span_id_from_run_id, _trace_id_from_run_id


@op
@traced()
def root_a() -> int:
    return 1


@op
@traced()
def root_b() -> int:
    return 2


@op
@traced()
def merge(a: int, b: int) -> int:
    return a + b


@op
@traced()
def boom(x: int) -> int:
    raise RuntimeError("boom")


@job(executor_def=traced_executor(in_process_executor))
def traced_job() -> None:
    merge(root_a(), root_b())


@job(executor_def=traced_executor(in_process_executor))
def failing_job() -> None:
    boom(root_a())


@job(executor_def=in_process_executor)
def plain_job() -> None:
    merge(root_a(), root_b())


def get_traced_job():  # type: ignore[no-untyped-def]
    return traced_job


def get_failing_job():  # type: ignore[no-untyped-def]
    return failing_job


def get_plain_job():  # type: ignore[no-untyped-def]
    return plain_job


def _run(fn, tags: dict[str, str] | None = None):  # type: ignore[no-untyped-def]
    with DagsterInstance.ephemeral() as instance:
        result = execute_job(reconstructable(fn), instance=instance, tags=tags)
        return result.run_id, result.success


def _by_name(exporter: InMemorySpanExporter) -> dict[str, ReadableSpan]:
    return {s.name: s for s in exporter.get_finished_spans()}


def _ctx(span: ReadableSpan) -> trace.SpanContext:
    assert span.context is not None
    return span.context


def test_steps_are_children_of_one_run_span(spans: InMemorySpanExporter) -> None:
    run_id, success = _run(get_traced_job)
    assert success
    by_name = _by_name(spans)
    run_span = by_name["run traced_job"]

    # The run span is the trace's root, with ids derived from the run_id.
    assert run_span.parent is None
    assert _ctx(run_span).span_id == _span_id_from_run_id(run_id)
    assert _ctx(run_span).trace_id == _trace_id_from_run_id(run_id)
    assert run_span.attributes is not None
    assert run_span.attributes["dagster.run_id"] == run_id

    # Every step, root or not, hangs off it -- including the fan-in one.
    for step in ("root_a", "root_b", "merge"):
        s = by_name[step]
        assert s.parent is not None
        assert s.parent.span_id == _ctx(run_span).span_id, step
        assert _ctx(s).trace_id == _ctx(run_span).trace_id, step

    # A step's real dependencies are Links, not parents.
    merge_links = {format_span_id(link.context.span_id) for link in by_name["merge"].links}
    assert merge_links == {
        format_span_id(_ctx(by_name["root_a"]).span_id),
        format_span_id(_ctx(by_name["root_b"]).span_id),
    }
    assert not by_name["root_a"].links

    # It spans the whole run.
    assert run_span.start_time is not None and run_span.end_time is not None
    assert by_name["root_a"].start_time is not None and by_name["merge"].end_time is not None
    assert run_span.start_time <= by_name["root_a"].start_time
    assert run_span.end_time >= by_name["merge"].end_time


def test_a_failed_step_marks_the_run_span_as_an_error(spans: InMemorySpanExporter) -> None:
    _, success = _run(get_failing_job)
    assert not success
    by_name = _by_name(spans)
    assert by_name["run failing_job"].status.status_code == StatusCode.ERROR
    assert by_name["boom"].status.status_code == StatusCode.ERROR
    assert by_name["root_a"].status.status_code != StatusCode.ERROR
    assert by_name["boom"].parent is not None
    assert by_name["boom"].parent.span_id == _ctx(by_name["run failing_job"]).span_id


def test_without_traced_executor_nothing_changes(spans: InMemorySpanExporter) -> None:
    _run(get_plain_job)
    by_name = _by_name(spans)
    assert not any(name.startswith("run ") for name in by_name)
    # Still the upstream-parent model: merge's parent is one of its upstream steps.
    merge_parent = by_name["merge"].parent
    assert merge_parent is not None
    assert merge_parent.span_id in {
        _ctx(by_name["root_a"]).span_id,
        _ctx(by_name["root_b"]).span_id,
    }


def test_run_span_nests_under_an_external_trace_context(spans: InMemorySpanExporter) -> None:
    """Issue #13's tag still seeds the run: the run span is the external span's child
    and the whole run shares its trace_id."""
    ext_trace_id, ext_span_id = 0xABCDEF0123456789ABCDEF0123456789, 0x1234567890ABCDEF
    carrier = {"traceparent": f"00-{ext_trace_id:032x}-{ext_span_id:016x}-01"}
    run_id, success = _run(
        get_traced_job, tags={EXTERNAL_TRACE_CONTEXT_TAG_KEY: json.dumps(carrier)}
    )
    assert success
    by_name = _by_name(spans)
    run_span = by_name["run traced_job"]

    assert run_span.parent is not None
    assert run_span.parent.span_id == ext_span_id
    assert format_trace_id(_ctx(run_span).trace_id) == f"{ext_trace_id:032x}"
    assert _ctx(run_span).span_id == _span_id_from_run_id(run_id)
    for step in ("root_a", "root_b", "merge"):
        s = by_name[step]
        assert _ctx(s).trace_id == ext_trace_id
        assert s.parent is not None
        assert s.parent.span_id == _ctx(run_span).span_id


def test_a_retry_run_links_back_to_the_run_it_retried(spans: InMemorySpanExporter) -> None:
    with DagsterInstance.ephemeral() as instance:
        first = execute_job(reconstructable(get_failing_job), instance=instance)
        assert not first.success
        spans.clear()
        retry = execute_job(
            reconstructable(get_failing_job),
            instance=instance,
            reexecution_options=ReexecutionOptions.from_failure(first.run_id, instance),
        )
    run_span = next(s for s in spans.get_finished_spans() if s.name == "run failing_job")
    assert _ctx(run_span).span_id == _span_id_from_run_id(retry.run_id)
    assert [link.context.span_id for link in run_span.links] == [_span_id_from_run_id(first.run_id)]


def test_no_run_span_when_the_sdk_is_disabled(
    spans: InMemorySpanExporter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    _, success = _run(get_traced_job)
    assert success
    assert not spans.get_finished_spans()


def test_wrapping_is_idempotent_and_survives_configured() -> None:
    wrapped = traced_executor(multiprocess_executor)
    assert isinstance(wrapped, _TracedExecutorDefinition)
    assert traced_executor(wrapped) is wrapped
    assert wrapped.name == multiprocess_executor.name

    configured = wrapped.configured({"max_concurrent": 2})
    assert isinstance(configured, _TracedExecutorDefinition)
    # And wrapping an already-configured executor works the other way round too.
    assert isinstance(
        traced_executor(multiprocess_executor.configured({"max_concurrent": 2})),
        _TracedExecutorDefinition,
    )
    assert not isinstance(multiprocess_executor, _TracedExecutorDefinition)
    assert isinstance(wrapped, ExecutorDefinition)


def test_attributes_survive_configured_and_cannot_be_added_later() -> None:
    wrapped = traced_executor(multiprocess_executor, attributes=lambda run: {"team": "analytics"})
    assert isinstance(wrapped, _TracedExecutorDefinition)
    configured = wrapped.configured({"max_concurrent": 2})
    assert isinstance(configured, _TracedExecutorDefinition)
    assert configured.executor_creation_fn is wrapped.executor_creation_fn
    assert traced_executor(configured) is configured
    with pytest.raises(ValueError, match="already wrapped"):
        traced_executor(configured, attributes=lambda run: {"team": "other"})


def test_run_span_context_uses_the_external_trace_id_when_given() -> None:
    external = trace.SpanContext(
        trace_id=0x1234, span_id=0x5678, is_remote=True, trace_flags=trace.TraceFlags(1)
    )
    assert run_span_context("r1").trace_id == _trace_id_from_run_id("r1")
    assert run_span_context("r1", external).trace_id == 0x1234
    assert run_span_context("r1", external).span_id == _span_id_from_run_id("r1")


def test_implicit_asset_job_is_named_after_its_assets() -> None:
    def run(job_name: str, keys: list[str] | None) -> SimpleNamespace:
        selection = frozenset(AssetKey(k) for k in keys) if keys else None
        return SimpleNamespace(run_id="r", job_name=job_name, asset_selection=selection)

    name, attrs = _span_name_and_attributes(run("__ASSET_JOB", ["raw", "cleaned"]))
    assert name == "run cleaned, raw"
    assert attrs["dagster.asset_keys"] == "cleaned,raw"

    name, _ = _span_name_and_attributes(run("__ASSET_JOB", ["a", "b", "c", "d"]))
    assert name == "run a, b, c, ..."

    # A launch that selected nothing falls back to the implicit job's own assets ...
    name, attrs = _span_name_and_attributes(
        run("__ASSET_JOB", None), [AssetKey("raw"), AssetKey("cleaned")]
    )
    assert name == "run cleaned, raw"
    assert attrs["dagster.asset_keys"] == "cleaned,raw"
    # ... but a named job never borrows them.
    name, attrs = _span_name_and_attributes(run("my_job", None), [AssetKey("raw")])
    assert name == "run my_job"
    assert "dagster.asset_keys" not in attrs

    # A named job keeps its own name, and only gets the attribute if it has assets.
    name, attrs = _span_name_and_attributes(run("my_job", None))
    assert name == "run my_job"
    assert "dagster.asset_keys" not in attrs


# --- Issue #139: a span per @graph / @graph_asset -------------------------------------


@op
@traced()
def g_extract() -> int:
    return 1


@op
@traced()
def g_transform(x: int) -> int:
    return x + 1


@op
@traced()
def g_load(x: int) -> int:
    return x


@graph
def inner_graph(x: int) -> int:
    return g_load(x)


@graph_asset
def my_graph_asset() -> int:
    return cast("int", inner_graph(g_transform(g_extract())))


@asset
@traced()
def downstream(my_graph_asset: int) -> int:
    return my_graph_asset


def get_graph_asset_job():  # type: ignore[no-untyped-def]
    return Definitions(
        assets=[my_graph_asset, downstream],
        jobs=[define_asset_job("ga_job", executor_def=traced_executor(in_process_executor))],
    ).resolve_job_def("ga_job")


def test_a_graph_asset_gets_a_span_between_the_run_and_its_steps(
    spans: InMemorySpanExporter,
) -> None:
    run_id, success = _run(get_graph_asset_job)
    assert success
    by_name = _by_name(spans)
    run_span = by_name["run ga_job"]
    graph_span = by_name["graph my_graph_asset"]
    nested = by_name["graph inner_graph"]

    assert graph_span.parent is not None and nested.parent is not None
    assert graph_span.parent.span_id == _ctx(run_span).span_id
    assert _ctx(graph_span).span_id == _graph_span_id(run_id, ("my_graph_asset",))
    assert nested.parent.span_id == _ctx(graph_span).span_id
    assert graph_span.attributes is not None
    assert graph_span.attributes["dagster.asset_keys"] == "my_graph_asset"

    for step, parent in (
        ("g_extract", graph_span),
        ("g_transform", graph_span),
        ("g_load", nested),
        ("downstream", run_span),
    ):
        s = by_name[step]
        assert s.parent is not None
        assert s.parent.span_id == _ctx(parent).span_id, step
        assert _ctx(s).trace_id == _ctx(run_span).trace_id

    # A graph spans its steps and sits inside the run.
    for graph_, steps in (
        (graph_span, ("g_extract", "g_transform", "g_load")),
        (nested, ("g_load",)),
    ):
        assert graph_.start_time is not None and graph_.end_time is not None
        for step in steps:
            step_span = by_name[step]
            assert step_span.start_time is not None and step_span.end_time is not None
            assert graph_.start_time <= step_span.start_time
            assert graph_.end_time >= step_span.end_time
    assert run_span.start_time is not None and run_span.end_time is not None
    assert graph_span.start_time is not None and graph_span.end_time is not None
    assert run_span.start_time <= graph_span.start_time
    assert run_span.end_time >= graph_span.end_time


@op
@traced()
def g_boom(x: int) -> int:
    raise RuntimeError("boom")


@graph
def failing_graph(x: int) -> int:
    return g_boom(x)


@job(executor_def=traced_executor(in_process_executor))
def failing_graph_job() -> None:
    failing_graph(g_extract())


def get_failing_graph_job():  # type: ignore[no-untyped-def]
    return failing_graph_job


def test_a_plain_job_graph_failure_marks_its_span(spans: InMemorySpanExporter) -> None:
    _, success = _run(get_failing_graph_job)
    assert not success
    by_name = _by_name(spans)
    assert by_name["graph failing_graph"].status.status_code == StatusCode.ERROR
    assert by_name["g_boom"].parent is not None
    assert by_name["g_boom"].parent.span_id == _ctx(by_name["graph failing_graph"]).span_id
    # g_extract is a top-level op: still the run span's child, and no graph span for it.
    assert by_name["g_extract"].parent is not None
    assert by_name["g_extract"].parent.span_id == _ctx(by_name["run failing_graph_job"]).span_id
    assert "graph g_extract" not in by_name


def test_no_graph_span_without_the_run_span(spans: InMemorySpanExporter) -> None:
    @job(executor_def=in_process_executor)
    def plain_graph_job() -> None:
        failing_graph(g_extract())

    # Not reconstructable, so run in this process.
    with DagsterInstance.ephemeral() as instance:
        plain_graph_job.execute_in_process(instance=instance, raise_on_error=False)
    assert not any(s.name.startswith("graph ") for s in spans.get_finished_spans())


@op(out=DynamicOut())
def fan_out():  # type: ignore[no-untyped-def]
    for key in ("a", "b"):
        yield DynamicOutput(1, mapping_key=key)


@op
@traced()
def work(x: int) -> int:
    return x


@op
@traced()
def collect(xs: list[int]) -> int:
    return len(xs)


@graph
def mapped_graph(x: int) -> int:
    return work(x)


@job(executor_def=traced_executor(in_process_executor))
def dynamic_graph_job() -> None:
    collect(fan_out().map(mapped_graph).collect())


def get_dynamic_graph_job():  # type: ignore[no-untyped-def]
    return dynamic_graph_job


def test_each_instance_of_a_dynamically_mapped_graph_gets_its_span(
    spans: InMemorySpanExporter,
) -> None:
    """Every step in a mapped graph carries the instance's mapping key, which is what
    tells the instances' spans apart."""
    _, success = _run(get_dynamic_graph_job)
    assert success
    finished = spans.get_finished_spans()
    by_name = _by_name(spans)
    run_span = by_name["run dynamic_graph_job"]
    assert sorted(s.name for s in finished if s.name.startswith("graph ")) == [
        "graph mapped_graph[a]",
        "graph mapped_graph[b]",
    ]
    for key in ("a", "b"):
        instance = by_name[f"graph mapped_graph[{key}]"]
        assert instance.parent is not None
        assert instance.parent.span_id == _ctx(run_span).span_id
        assert instance.attributes is not None
        assert instance.attributes["dagster.mapping_key"] == key
        works = [
            s
            for s in finished
            if s.name == "work"
            and (s.attributes or {})["dagster.step_key"] == f"mapped_graph.work[{key}]"
        ]
        assert len(works) == 1
        assert works[0].parent is not None
        assert works[0].parent.span_id == _ctx(instance).span_id

    # The collecting step is outside the graph.
    collect_span = by_name["collect"]
    assert collect_span.parent is not None
    assert collect_span.parent.span_id == _ctx(run_span).span_id


@graph
def holder_graph() -> None:
    fan_out().map(work)


@job(executor_def=traced_executor(in_process_executor))
def mapped_op_in_graph_job() -> None:
    holder_graph()


def get_mapped_op_in_graph_job():  # type: ignore[no-untyped-def]
    return mapped_op_in_graph_job


def test_a_mapped_op_inside_a_plain_graph_does_not_split_the_graph(
    spans: InMemorySpanExporter,
) -> None:
    """`holder_graph.work[a]` has the same shape as a step of a mapped graph, but the
    graph is not what is mapped: one graph span, with both steps under it."""
    _, success = _run(get_mapped_op_in_graph_job)
    assert success
    finished = spans.get_finished_spans()
    graph_spans = [s for s in finished if s.name.startswith("graph ")]
    assert [s.name for s in graph_spans] == ["graph holder_graph"]
    works = [s for s in finished if s.name == "work"]
    assert len(works) == 2
    for s in works:
        assert s.parent is not None
        assert s.parent.span_id == _ctx(graph_spans[0]).span_id


# --- Issue #141: Links only to upstream steps that are traced -------------------------


def _link_targets(spans: InMemorySpanExporter, step: str) -> set[int]:
    return {link.context.span_id for link in _by_name(spans)[step].links}


@op
def plain_upstream() -> int:  # not @traced(): has no span of its own
    return 1


@op
@traced()
def traced_upstream() -> int:
    return 2


@op
@traced()
def joins(a: int, b: int) -> int:
    return a + b


@job(executor_def=traced_executor(in_process_executor))
def untraced_upstream_job() -> None:
    joins(plain_upstream(), traced_upstream())


def get_untraced_upstream_job():  # type: ignore[no-untyped-def]
    return untraced_upstream_job


def test_an_op_links_only_to_traced_upstreams(spans: InMemorySpanExporter) -> None:
    _, success = _run(get_untraced_upstream_job)
    assert success
    assert "plain_upstream" not in _by_name(spans)
    assert _link_targets(spans, "joins") == {_ctx(_by_name(spans)["traced_upstream"]).span_id}


@asset
def plain_asset() -> int:
    return 1


@multi_asset(outs={"plain_multi_a": AssetOut(), "plain_multi_b": AssetOut()})
def plain_multi_asset() -> tuple[int, int]:
    return 1, 2


@asset
@traced()
def traced_asset() -> int:
    return 2


@asset
@traced()
def joins_assets(plain_asset: int, traced_asset: int, plain_multi_a: int) -> int:
    return plain_asset + traced_asset + plain_multi_a


def get_untraced_assets_job():  # type: ignore[no-untyped-def]
    return Definitions(
        assets=[plain_asset, plain_multi_asset, traced_asset, joins_assets],
        jobs=[
            define_asset_job(
                "untraced_assets_job", executor_def=traced_executor(in_process_executor)
            )
        ],
    ).resolve_job_def("untraced_assets_job")


def test_an_asset_links_only_to_traced_upstreams(spans: InMemorySpanExporter) -> None:
    """A plain `@asset` and a plain `@multi_asset` upstream have no span; the traced
    `@asset` does, and its Link stays."""
    _, success = _run(get_untraced_assets_job)
    assert success
    assert _link_targets(spans, "joins_assets") == {_ctx(_by_name(spans)["traced_asset"]).span_id}


@op
def plain_graph_op() -> int:
    return 1


@graph_asset
def graph_asset_of_plain_ops() -> int:
    return plain_graph_op()


@asset
@traced()
def after_plain_graph_asset(graph_asset_of_plain_ops: int) -> int:
    return graph_asset_of_plain_ops


def get_plain_graph_asset_job():  # type: ignore[no-untyped-def]
    return Definitions(
        assets=[graph_asset_of_plain_ops, after_plain_graph_asset],
        jobs=[
            define_asset_job(
                "plain_graph_asset_job", executor_def=traced_executor(in_process_executor)
            )
        ],
    ).resolve_job_def("plain_graph_asset_job")


def test_an_op_inside_a_graph_asset_is_checked_too(spans: InMemorySpanExporter) -> None:
    _, success = _run(get_plain_graph_asset_job)
    assert success
    assert not _link_targets(spans, "after_plain_graph_asset")
    # The graph span is there regardless: it comes from the run, not from `@traced()`.
    assert "graph graph_asset_of_plain_ops" in _by_name(spans)


def test_a_dynamically_mapped_step_links_only_to_traced_upstreams(
    spans: InMemorySpanExporter,
) -> None:
    """`work[a]`'s upstream is the untraced `fan_out`; `collect`'s are the traced `work`s."""
    _, success = _run(get_dynamic_graph_job)
    assert success
    finished = spans.get_finished_spans()
    for work_span in (s for s in finished if s.name == "work"):
        assert not work_span.links
    work_ids = {_ctx(s).span_id for s in finished if s.name == "work"}
    assert _link_targets(spans, "collect") == work_ids


def test_a_retry_run_does_not_link_to_an_untraced_upstream_either(
    spans: InMemorySpanExporter,
) -> None:
    """The upstream that was not re-run belongs to the parent run; the check does not
    depend on it being in this run."""
    with DagsterInstance.ephemeral() as instance:
        first = execute_job(reconstructable(get_untraced_then_failing_job), instance=instance)
        assert not first.success
        spans.clear()
        execute_job(
            reconstructable(get_untraced_then_failing_job),
            instance=instance,
            reexecution_options=ReexecutionOptions.from_failure(first.run_id, instance),
        )
    ids = {s.name: _ctx(s).span_id for s in spans.get_finished_spans()}
    assert "plain_upstream" not in ids
    boom_span = next(s for s in spans.get_finished_spans() if s.name == "boom")
    assert not boom_span.links


@job(executor_def=traced_executor(in_process_executor))
def untraced_then_failing_job() -> None:
    boom(plain_upstream())


def get_untraced_then_failing_job():  # type: ignore[no-untyped-def]
    return untraced_then_failing_job


# --- Issue #161: per-run attributes on the run span ----------------------------------


_seen_runs: list[DagsterRun] = []


def _tagged_run_attributes(run: DagsterRun) -> dict[str, str]:
    _seen_runs.append(run)
    return {
        "team": run.tags.get("team", ""),
        "my.run_id": run.run_id,
        "dagster.run_id": "from-callback",
        "dagster.job_name": "from-callback",
    }


@job(
    executor_def=traced_executor(
        in_process_executor,
        attributes=_tagged_run_attributes,
    )
)
def run_attributes_job() -> None:
    root_a()


def get_run_attributes_job():  # type: ignore[no-untyped-def]
    return run_attributes_job


@graph
def run_attributes_graph() -> None:
    root_a()


@job(
    executor_def=traced_executor(
        in_process_executor,
        attributes=_tagged_run_attributes,
    )
)
def graph_run_attributes_job() -> None:
    run_attributes_graph()


def get_graph_run_attributes_job():  # type: ignore[no-untyped-def]
    return graph_run_attributes_job


def _failing_run_attributes(run: DagsterRun) -> dict[str, str]:
    raise RuntimeError("callback bug")


@job(
    executor_def=traced_executor(
        in_process_executor,
        attributes=_failing_run_attributes,
    )
)
def failing_run_attributes_job() -> None:
    root_a()


def get_failing_run_attributes_job():  # type: ignore[no-untyped-def]
    return failing_run_attributes_job


def _non_mapping_run_attributes(run: DagsterRun) -> Any:
    return 42


@job(
    executor_def=traced_executor(
        in_process_executor,
        attributes=_non_mapping_run_attributes,
    )
)
def non_mapping_run_attributes_job() -> None:
    root_a()


def get_non_mapping_run_attributes_job():  # type: ignore[no-untyped-def]
    return non_mapping_run_attributes_job


def test_per_run_attributes_go_on_the_run_span_only(
    spans: InMemorySpanExporter,
) -> None:
    _seen_runs.clear()
    run_id, success = _run(get_run_attributes_job, tags={"team": "platform"})
    assert success

    assert len(_seen_runs) == 1
    assert _seen_runs[0].run_id == run_id
    assert _seen_runs[0].tags["team"] == "platform"

    run_span = _by_name(spans)["run run_attributes_job"]
    assert run_span.attributes is not None
    assert run_span.attributes["team"] == "platform"
    assert run_span.attributes["my.run_id"] == run_id
    # The built-in attributes win over a callback that tries to set them.
    assert run_span.attributes["dagster.run_id"] == run_id
    assert run_span.attributes["dagster.job_name"] == "run_attributes_job"

    # The callback's attributes are not set on graph or step spans.
    step_attributes = _by_name(spans)["root_a"].attributes or {}
    assert "team" not in step_attributes
    assert "my.run_id" not in step_attributes

    spans.clear()
    _seen_runs.clear()
    _, success = _run(get_graph_run_attributes_job, tags={"team": "platform"})
    assert success
    graph_span = _by_name(spans)["graph run_attributes_graph"]
    assert "team" not in (graph_span.attributes or {})
    assert _by_name(spans)["run graph_run_attributes_job"].attributes["team"] == "platform"


def test_a_failing_run_attributes_callback_never_fails_the_run(
    spans: InMemorySpanExporter, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger="dagster_otel._run_span"):
        run_id, success = _run(get_failing_run_attributes_job)
    assert success
    assert "the `attributes` callback of traced_executor() failed" in caplog.text
    assert "callback bug" in caplog.text
    run_span = _by_name(spans)["run failing_run_attributes_job"]
    assert run_span.attributes is not None
    assert run_span.attributes["dagster.run_id"] == run_id
    assert run_span.attributes["dagster.job_name"] == "failing_run_attributes_job"


def test_a_non_mapping_run_attributes_callback_never_fails_the_run(
    spans: InMemorySpanExporter, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING, logger="dagster_otel._run_span"):
        run_id, success = _run(get_non_mapping_run_attributes_job)
    assert success
    assert "the `attributes` callback of traced_executor() failed" in caplog.text
    run_span = _by_name(spans)["run non_mapping_run_attributes_job"]
    assert run_span.attributes is not None
    assert run_span.attributes["dagster.run_id"] == run_id


def test_per_run_attributes_callback_is_skipped_when_the_sdk_is_disabled(
    spans: InMemorySpanExporter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seen_runs.clear()
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    _, success = _run(get_run_attributes_job)
    assert success
    assert not _seen_runs
    assert not spans.get_finished_spans()
