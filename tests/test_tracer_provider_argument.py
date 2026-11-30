"""Issue #92: `configure(tracer_provider=...)` sends dagster-otel's spans to a provider
that is not the global one.

The tracers used to be created once at import against the global provider, so a test
harness with its own exporter, or an app keeping a provider per subsystem, had no way to
receive them. Run through real Dagster: what matters is where the spans of a real step,
sensor tick and dbt event end up."""

import logging
from collections.abc import Iterator

import dagster as dg
import pytest
from conftest import FakeInstance, make_context
from dagster import RunRequest, build_sensor_context
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.sdk.trace.id_generator import RandomIdGenerator

from dagster_otel import DeterministicRunIdGenerator, configure, traced, traced_sensor
from dagster_otel import _setup as setup
from dagster_otel.dbt import traced_dbt


def _own_provider(
    id_generator: object | None = None,
) -> tuple[TracerProvider, InMemorySpanExporter]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(id_generator=id_generator or DeterministicRunIdGenerator())  # type: ignore[arg-type]
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider, exporter


@pytest.fixture(autouse=True)
def _forget_the_provider(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Each test starts, and leaves, with no provider handed to configure()."""
    monkeypatch.setattr(setup._Settings, "tracer_provider", None)
    setup._warn_about_generator.cache_clear()
    yield


def _plain_job():  # type: ignore[no-untyped-def]
    @dg.op
    @traced()
    def plain() -> int:
        return 1

    @dg.job
    def plain_job() -> None:
        plain()

    return plain_job


def test_a_steps_span_goes_to_the_given_provider_not_the_global_one(
    spans: InMemorySpanExporter,
) -> None:
    provider, own = _own_provider()
    configure(tracer_provider=provider)

    assert _plain_job().execute_in_process().success

    assert [s.name for s in own.get_finished_spans()] == ["plain"]
    assert spans.get_finished_spans() == ()


def test_without_one_the_spans_still_go_to_the_global_provider(
    spans: InMemorySpanExporter,
) -> None:
    assert _plain_job().execute_in_process().success
    assert [s.name for s in spans.get_finished_spans()] == ["plain"]


def test_a_run_with_two_roots_is_one_trace_on_the_given_provider() -> None:
    provider, own = _own_provider()
    configure(tracer_provider=provider)

    @dg.op
    @traced()
    def root_a() -> int:
        return 1

    @dg.op
    @traced()
    def root_b() -> int:
        return 2

    @dg.job
    def two_roots() -> None:
        root_a()
        root_b()

    assert two_roots.execute_in_process().success
    assert len({s.context.trace_id for s in own.get_finished_spans() if s.context}) == 1


def test_nothing_is_installed_globally(monkeypatch: pytest.MonkeyPatch) -> None:
    installed: list[object] = []
    monkeypatch.setattr(trace, "set_tracer_provider", installed.append)
    provider, _ = _own_provider()

    configure(tracer_provider=provider)
    configure()  # what traced() calls on first use

    assert installed == []


def test_a_later_plain_configure_keeps_the_given_provider(
    spans: InMemorySpanExporter,
) -> None:
    provider, own = _own_provider()
    configure(tracer_provider=provider)
    configure()

    assert _plain_job().execute_in_process().success
    assert len(own.get_finished_spans()) == 1


def test_a_provider_without_the_generator_gets_one_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    provider, _ = _own_provider(id_generator=RandomIdGenerator())
    with caplog.at_level(logging.WARNING):
        configure(tracer_provider=provider)
        configure(tracer_provider=provider)
    warnings = [r for r in caplog.records if "DeterministicRunIdGenerator" in r.getMessage()]
    assert len(warnings) == 1


def test_a_provider_with_the_generator_gets_no_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    provider, _ = _own_provider()
    with caplog.at_level(logging.WARNING):
        configure(tracer_provider=provider)
    assert caplog.records == []


def test_configuring_again_replaces_the_provider() -> None:
    first, first_exporter = _own_provider()
    second, second_exporter = _own_provider()

    configure(tracer_provider=first)
    configure(tracer_provider=second)
    assert _plain_job().execute_in_process().success

    assert first_exporter.get_finished_spans() == ()
    assert len(second_exporter.get_finished_spans()) == 1


def test_a_sensor_tick_span_goes_to_the_given_provider(spans: InMemorySpanExporter) -> None:
    provider, own = _own_provider()
    configure(tracer_provider=provider)

    @traced_sensor()
    def my_sensor(context):  # type: ignore[no-untyped-def]
        return RunRequest(run_key="k1")

    my_sensor(build_sensor_context(sensor_name="my_sensor"))

    assert [s.name for s in own.get_finished_spans()] == ["my_sensor"]
    assert spans.get_finished_spans() == ()


def test_dbt_spans_go_to_the_given_provider(spans: InMemorySpanExporter) -> None:
    provider, own = _own_provider()
    configure(tracer_provider=provider)

    @traced_dbt()
    def my_dbt_assets(context):  # type: ignore[no-untyped-def]
        yield dg.Output(
            value=None,
            output_name="stg_customers",
            metadata={"Execution Duration": dg.MetadataValue.float(0.05)},
        )

    context = make_context(FakeInstance(), "run-1", ["my_dbt_assets"])
    context.asset_key_for_output = lambda name: dg.AssetKey(name)  # type: ignore[method-assign, union-attr]
    list(my_dbt_assets(context))  # type: ignore[arg-type]

    assert {s.name for s in own.get_finished_spans()} == {"my_dbt_assets", "stg_customers"}
    assert spans.get_finished_spans() == ()


def test_the_kill_switch_still_wins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    provider, own = _own_provider()
    configure(tracer_provider=provider)

    assert _plain_job().execute_in_process().success
    assert own.get_finished_spans() == ()
