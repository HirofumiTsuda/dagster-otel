"""Issue #89: `OTEL_SDK_DISABLED=true` makes the decorators plain pass-throughs.

Before, it only kept an exporter from being attached: spans were still created, the
ancestor-run chain was still walked, run tags were still read, and a tag was still
written to every run. Now a disabled SDK does none of that and just calls the wrapped
function. The generator/coroutine/plain split is decided when the function is
decorated, so each shape is run here, through real Dagster."""

import inspect

import dagster as dg
import pytest
from conftest import FakeInstance, make_context
from dagster import RunRequest, build_sensor_context
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from dagster_otel import EXTERNAL_TRACE_CONTEXT_TAG_KEY, traced, traced_sensor
from dagster_otel._propagation import _TAG_PREFIX
from dagster_otel.dbt import traced_dbt


@pytest.fixture
def disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")


@pytest.fixture
def no_lookups(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail the test if anything reaches for run storage or publishes a context."""

    def boom(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("touched run storage or published a trace context")

    for name in (
        "_ancestor_runs",
        "find_upstream_trace_contexts",
        "find_external_trace_context",
        "find_previous_attempt_context",
        "publish_trace_context",
    ):
        monkeypatch.setattr(f"dagster_otel._tracing.{name}", boom)


def _run_tags(instance: dg.DagsterInstance, run_id: str) -> dict[str, str]:
    run = instance.get_run_by_id(run_id)
    assert run is not None
    return dict(run.tags)


def test_plain_op_runs_with_no_span_lookup_or_tag(
    disabled: None, no_lookups: None, spans: InMemorySpanExporter
) -> None:
    @dg.op
    @traced()
    def plain() -> int:
        return 7

    @dg.job
    def plain_job() -> None:
        plain()

    with dg.DagsterInstance.ephemeral() as instance:
        result = plain_job.execute_in_process(instance=instance)
        assert result.success
        assert result.output_for_node("plain") == 7
        assert not [k for k in _run_tags(instance, result.run_id) if k.startswith(_TAG_PREFIX)]
    assert spans.get_finished_spans() == ()


def test_generator_op_still_yields_everything(
    disabled: None, no_lookups: None, spans: InMemorySpanExporter
) -> None:
    @dg.op(out={"a": dg.Out(), "b": dg.Out()})
    @traced()
    def two_outputs():  # type: ignore[no-untyped-def]
        yield dg.Output(1, output_name="a")
        yield dg.Output(2, output_name="b")

    @dg.job
    def gen_job() -> None:
        two_outputs()

    result = gen_job.execute_in_process()
    assert result.success
    assert (
        result.output_for_node("two_outputs", "a"),
        result.output_for_node("two_outputs", "b"),
    ) == (1, 2)
    assert spans.get_finished_spans() == ()


def test_async_op_is_still_awaited(
    disabled: None, no_lookups: None, spans: InMemorySpanExporter
) -> None:
    @dg.op
    @traced()
    async def awaited() -> int:
        return 3

    @dg.job
    def async_job() -> None:
        awaited()

    result = async_job.execute_in_process()
    assert result.success
    assert result.output_for_node("awaited") == 3
    assert spans.get_finished_spans() == ()


def test_the_wrapper_shape_does_not_depend_on_the_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Decided at decoration time: decorating while enabled and calling while disabled
    (or the other way round) must not change what kind of function comes back."""

    @traced()
    def gen():  # type: ignore[no-untyped-def]
        yield 1

    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    assert inspect.isgeneratorfunction(gen)


def test_enabled_still_traces(spans: InMemorySpanExporter) -> None:
    @dg.op
    @traced()
    def plain() -> int:
        return 1

    @dg.job
    def plain_job() -> None:
        plain()

    assert plain_job.execute_in_process().success
    assert [s.name for s in spans.get_finished_spans()] == ["plain"]


@pytest.mark.parametrize("value", ["TRUE", " true ", "True"])
def test_the_switch_is_case_and_space_insensitive(
    value: str, monkeypatch: pytest.MonkeyPatch, spans: InMemorySpanExporter
) -> None:
    monkeypatch.setenv("OTEL_SDK_DISABLED", value)

    @dg.op
    @traced()
    def plain() -> int:
        return 1

    @dg.job
    def plain_job() -> None:
        plain()

    assert plain_job.execute_in_process().success
    assert spans.get_finished_spans() == ()


@pytest.mark.parametrize("value", ["false", "", "0"])
def test_other_values_leave_tracing_on(
    value: str, monkeypatch: pytest.MonkeyPatch, spans: InMemorySpanExporter
) -> None:
    monkeypatch.setenv("OTEL_SDK_DISABLED", value)

    @dg.op
    @traced()
    def plain() -> int:
        return 1

    @dg.job
    def plain_job() -> None:
        plain()

    assert plain_job.execute_in_process().success
    assert len(spans.get_finished_spans()) == 1


def test_sensor_run_requests_are_not_tagged_and_no_span(
    disabled: None, spans: InMemorySpanExporter
) -> None:
    @traced_sensor()
    def my_sensor(context):  # type: ignore[no-untyped-def]
        return RunRequest(run_key="k1")

    result = my_sensor(build_sensor_context(sensor_name="my_sensor"))
    assert isinstance(result, RunRequest)
    assert EXTERNAL_TRACE_CONTEXT_TAG_KEY not in result.tags
    assert spans.get_finished_spans() == ()


def test_generator_sensor_run_requests_are_not_tagged(
    disabled: None, spans: InMemorySpanExporter
) -> None:
    @traced_sensor()
    def my_sensor(context):  # type: ignore[no-untyped-def]
        yield RunRequest(run_key="a")
        yield RunRequest(run_key="b")

    results = list(my_sensor(build_sensor_context(sensor_name="my_sensor")))
    assert [r.run_key for r in results] == ["a", "b"]
    assert all(EXTERNAL_TRACE_CONTEXT_TAG_KEY not in r.tags for r in results)
    assert spans.get_finished_spans() == ()


def test_traced_dbt_passes_events_through_with_no_spans(
    disabled: None, spans: InMemorySpanExporter
) -> None:
    @traced_dbt()
    def my_dbt_assets(context):  # type: ignore[no-untyped-def]
        yield dg.Output(
            value=None,
            output_name="stg_customers",
            metadata={"Execution Duration": dg.MetadataValue.float(0.05)},
        )

    context = make_context(FakeInstance(), "run-1", ["my_dbt_assets"])
    events = list(my_dbt_assets(context))
    assert len(events) == 1
    assert spans.get_finished_spans() == ()
