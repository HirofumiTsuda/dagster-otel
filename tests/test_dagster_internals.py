"""The reads `_dagster_compat.py` makes of Dagster that are not `@public` API.

Two kinds of test. The first runs each read with `strict=True` against a real Dagster job,
so it fails when a Dagster release removes or reshapes something -- `strict` is what tells
"it worked" from "it fell back", which the tracing tests alone cannot (a fallback is a
quieter trace, not an error). The second breaks each read on purpose and checks the
fallback, and that it says so, once.
"""

import logging
from types import SimpleNamespace
from typing import Any

import pytest
from dagster import (
    DagsterEventType,
    DagsterInstance,
    Definitions,
    DynamicOut,
    DynamicOutput,
    OpExecutionContext,
    define_asset_job,
    graph,
    graph_asset,
    in_process_executor,
    job,
    op,
)

from dagster_otel import _dagster_compat as compat
from dagster_otel import traced

seen: dict[str, Any] = {}


@op
def untraced_op() -> int:
    return 1


@op
@traced()
def traced_op() -> int:
    return 2


@op
def probe(context: OpExecutionContext, a: int, b: int) -> int:
    seen["step_context"] = context.get_step_execution_context()
    return a + b


@job(executor_def=in_process_executor)
def probe_job() -> None:
    probe(untraced_op(), traced_op())


@op(out=DynamicOut())
def fan_out():  # type: ignore[no-untyped-def]
    for key in ("a", "b"):
        yield DynamicOutput(1, mapping_key=key)


@op
def mapped_op(context: OpExecutionContext, x: int) -> int:
    seen.setdefault("mapped", []).append(context.get_step_execution_context())
    return x


@graph
def mapped_graph(x: int) -> int:
    return mapped_op(x)


@job(executor_def=in_process_executor)
def mapped_job() -> None:
    fan_out().map(mapped_graph)


@graph_asset
def graph_asset_probe() -> int:
    return untraced_op()


def _run(a_job: Any) -> tuple[DagsterInstance, str]:
    seen.clear()
    instance = DagsterInstance.ephemeral()
    result = a_job.execute_in_process(instance=instance)
    assert result.success
    return instance, result.run_id


def test_step_is_traced_reads_the_compute_function_of_each_upstream() -> None:
    _run(probe_job)
    step_context = seen["step_context"]
    job_def, plan = step_context.job_def, step_context.execution_plan
    assert compat.step_is_traced(job_def, plan, "untraced_op", strict=True) is False
    assert compat.step_is_traced(job_def, plan, "traced_op", strict=True) is True


def test_graph_instances_reads_the_graph_structure_and_the_mapping_key() -> None:
    _run(mapped_job)
    for step_context in seen["mapped"]:
        handle = step_context.step.handle
        got = compat.graph_instances(step_context.job_def, handle, strict=True)
        assert got == [(("mapped_graph",), handle.mapping_key)]
    assert {c.step.handle.mapping_key for c in seen["mapped"]} == {"a", "b"}


def test_asset_keys_of_graph_reads_the_asset_layer() -> None:
    job_def = Definitions(
        assets=[graph_asset_probe], jobs=[define_asset_job("asset_keys_probe")]
    ).resolve_job_def("asset_keys_probe")
    keys = compat.asset_keys_of_graph(job_def.asset_layer, "graph_asset_probe", strict=True)
    assert keys == ["graph_asset_probe"]


def test_step_events_reads_the_event_log() -> None:
    instance, run_id = _run(mapped_job)
    events = list(compat.step_events(instance, run_id))
    starts = [e for e in events if e.event_type == DagsterEventType.STEP_START]
    assert {e.node_path for e in starts} == {("fan_out",), ("mapped_graph", "mapped_op")}
    assert {e.mapping_key for e in starts} == {None, "a", "b"}
    assert all(e.timestamp > 0 for e in events)


# --- When a read fails ------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _forget_warnings() -> None:
    compat._warned.clear()


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == compat.logger.name]


def test_graph_instances_falls_back_to_a_span_per_graph_and_says_so_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    handle = SimpleNamespace(
        node_handle=SimpleNamespace(path=["outer", "inner", "op"]), mapping_key="a"
    )
    with caplog.at_level(logging.WARNING, logger=compat.logger.name):
        results = [compat.graph_instances(object(), handle) for _ in range(2)]
    expected = [(("outer",), None), (("outer", "inner"), None)]
    assert results == [expected, expected]
    assert len(_warnings(caplog)) == 1
    assert "dynamically mapped graph" in _warnings(caplog)[0]


def test_step_is_traced_falls_back_to_linking_and_says_so_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger=compat.logger.name):
        results = [compat.step_is_traced(object(), object(), "some_step") for _ in range(2)]
    assert results == [True, True]
    assert len(_warnings(caplog)) == 1
    assert "links to every upstream step" in _warnings(caplog)[0]


def test_step_is_traced_with_no_compute_function_links_too(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A node without a `compute_fn` (the attribute is not there) is not an answer."""
    node = SimpleNamespace(definition=SimpleNamespace())
    job_def = SimpleNamespace(graph=SimpleNamespace(node_named=lambda name: node))
    plan = SimpleNamespace(
        get_step_by_key=lambda key: SimpleNamespace(node_handle=SimpleNamespace(path=["op"]))
    )
    with caplog.at_level(logging.WARNING, logger=compat.logger.name):
        assert compat.step_is_traced(job_def, plan, "op") is True
    assert len(_warnings(caplog)) == 1


def test_asset_keys_of_graph_falls_back_to_no_keys_and_says_so_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger=compat.logger.name):
        results = [compat.asset_keys_of_graph(object(), "g") for _ in range(2)]
    assert results == [[], []]
    assert len(_warnings(caplog)) == 1


def test_strict_raises_instead_of_falling_back(caplog: pytest.LogCaptureFixture) -> None:
    with pytest.raises(AttributeError):
        compat.step_is_traced(object(), object(), "some_step", strict=True)
    assert not _warnings(caplog)
