"""Issue #39: `traced(attributes=...)`, a callback that adds attributes of the user's own
to the step's span. Through real Dagster, with the span the step actually ends up with."""

import logging
from collections.abc import Callable
from typing import Any

import dagster as dg
import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from dagster_otel import traced
from dagster_otel.dbt import traced_dbt


def _attrs(spans: InMemorySpanExporter, name: str) -> dict[str, object]:
    matching = [s for s in spans.get_finished_spans() if s.name == name]
    assert len(matching) == 1, [s.name for s in spans.get_finished_spans()]
    return dict(matching[0].attributes or {})


def test_the_callback_adds_attributes_from_the_context(spans: InMemorySpanExporter) -> None:
    seen = []

    def from_context(context: dg.AssetExecutionContext) -> dict[str, str | int]:
        seen.append(context)
        return {"my.source": "crm", "my.partition": context.partition_key, "my.count": 3}

    @dg.asset(partitions_def=dg.StaticPartitionsDefinition(["a", "b"]))
    @traced(attributes=from_context)
    def with_attrs(context: dg.AssetExecutionContext) -> int:
        return 1

    assert dg.materialize([with_attrs], partition_key="b").success
    attributes = _attrs(spans, "with_attrs")
    assert attributes["my.source"] == "crm"
    assert attributes["my.partition"] == "b"
    assert attributes["my.count"] == 3
    # The same context the function itself got, and the built-in attributes are still there.
    assert len(seen) == 1 and isinstance(seen[0], dg.AssetExecutionContext)
    assert attributes["dagster.asset_keys"] == "with_attrs"


def test_it_works_with_a_span_name_and_on_every_function_shape(
    spans: InMemorySpanExporter,
) -> None:
    @dg.op
    @traced("named", attributes=lambda context: {"shape": "plain"})
    def plain_op(context: dg.OpExecutionContext) -> int:
        return 1

    @dg.op
    @traced(attributes=lambda context: {"shape": "generator"})
    def generator_op(context: dg.OpExecutionContext):  # type: ignore[no-untyped-def]
        yield dg.Output(1)

    @dg.op
    @traced(attributes=lambda context: {"shape": "async"})
    async def async_op(context: dg.OpExecutionContext) -> int:
        return 1

    @dg.job
    def shapes() -> None:
        plain_op()
        generator_op()
        async_op()

    assert shapes.execute_in_process().success
    assert _attrs(spans, "named")["shape"] == "plain"
    assert _attrs(spans, "generator_op")["shape"] == "generator"
    assert _attrs(spans, "async_op")["shape"] == "async"


def test_a_context_less_function_gets_the_context_from_dagster(
    spans: InMemorySpanExporter,
) -> None:
    @dg.asset
    @traced(attributes=lambda context: {"my.run": context.run_id})
    def no_context() -> int:
        return 1

    result = dg.materialize([no_context])
    assert result.success
    assert _attrs(spans, "no_context")["my.run"] == result.run_id


def test_a_value_known_only_after_the_function_is_set_from_inside_it(
    spans: InMemorySpanExporter,
) -> None:
    """What the docs point at for "after": the step's span is the current span in its body."""

    @dg.asset
    @traced()
    def counted() -> int:
        trace.get_current_span().set_attribute("my.row_count", 42)
        return 1

    assert dg.materialize([counted]).success
    assert _attrs(spans, "counted")["my.row_count"] == 42


def test_the_builtin_attributes_win_on_a_clash(spans: InMemorySpanExporter) -> None:
    @dg.asset
    @traced(attributes=lambda context: {"dagster.run_id": "not-the-run", "dagster.job_name": "x"})
    def clashing() -> int:
        return 1

    result = dg.materialize([clashing])
    attributes = _attrs(spans, "clashing")
    assert attributes["dagster.run_id"] == result.run_id
    assert attributes["dagster.job_name"] != "x"


def _boom(context: object) -> dict[str, str]:
    raise RuntimeError("callback bug")


@pytest.mark.parametrize("callback", [_boom, lambda context: 42, lambda context: None])
def test_a_broken_callback_never_fails_the_step(
    callback: Callable[[Any], Any], spans: InMemorySpanExporter, caplog: pytest.LogCaptureFixture
) -> None:
    @dg.asset
    @traced(attributes=callback)
    def survives() -> int:
        return 7

    with caplog.at_level(logging.WARNING, logger="dagster_otel._tracing"):
        result = dg.materialize([survives])
    assert result.success
    assert result.output_for_node("survives") == 7
    attributes = _attrs(spans, "survives")
    assert attributes["dagster.asset_keys"] == "survives"
    assert not [k for k in attributes if k.startswith("my.")]
    assert any("attributes` callback" in r.getMessage() for r in caplog.records)


def test_a_value_otel_cannot_hold_loses_its_value_without_failing(
    spans: InMemorySpanExporter,
) -> None:
    @dg.asset
    @traced(attributes=lambda context: {"good": "yes", "bad": object()})  # type: ignore[dict-item]
    def partly_valid() -> int:
        return 1

    assert dg.materialize([partly_valid]).success
    attributes = _attrs(spans, "partly_valid")
    assert attributes["good"] == "yes"
    # OTel keeps the key with no value, and warns; the step and the valid attributes are fine.
    assert attributes["bad"] is None


def test_traced_dbt_passes_the_callback_to_the_step_span(spans: InMemorySpanExporter) -> None:
    @dg.op
    @traced_dbt(attributes=lambda context: {"my.tool": "dbt"})
    def dbt_like(context: dg.OpExecutionContext):  # type: ignore[no-untyped-def]
        yield dg.Output(1)

    @dg.job
    def dbt_job() -> None:
        dbt_like()

    assert dbt_job.execute_in_process().success
    assert _attrs(spans, "dbt_like")["my.tool"] == "dbt"


def test_the_sdk_kill_switch_skips_the_callback(
    spans: InMemorySpanExporter, monkeypatch: pytest.MonkeyPatch
) -> None:
    called: list[int] = []
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")

    def record(context: object) -> dict[str, str]:
        called.append(1)
        return {}

    @dg.asset
    @traced(attributes=record)
    def disabled() -> int:
        return 1

    assert dg.materialize([disabled]).success
    assert not called
    assert not spans.get_finished_spans()
