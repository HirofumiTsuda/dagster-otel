"""`configure(resource_attributes=...)`: set resource attributes from code, merged
onto `Resource.create()`'s defaults, instead of only through OTEL_RESOURCE_ATTRIBUTES."""

import logging
from collections.abc import Callable, Iterator

import pytest
from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from dagster_otel import DeterministicRunIdGenerator, configure
from dagster_otel import _setup as setup


@pytest.fixture(autouse=True)
def _clean_setup_state(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(setup._Settings, "tracer_provider", None)
    setup._warn_about_generator.cache_clear()
    for var in (
        "OTEL_RESOURCE_ATTRIBUTES",
        "OTEL_SERVICE_NAME",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_PROTOCOL",
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
    ):
        monkeypatch.delenv(var, raising=False)
    yield
    setup._warn_about_generator.cache_clear()


@pytest.fixture
def current_provider(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[object], list[object]]:
    """Pretend `provider` is the process-wide TracerProvider, and record installs."""
    installed: list[object] = []

    def use(provider: object) -> list[object]:
        monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)
        monkeypatch.setattr(trace, "set_tracer_provider", installed.append)
        return installed

    return use


def test_resource_attributes_are_merged_onto_the_defaults(current_provider) -> None:
    installed = current_provider(trace.ProxyTracerProvider())

    configure(
        resource_attributes={
            "deployment.environment.name": "staging",
            "service.name": "my_pipeline",
        }
    )

    assert len(installed) == 1
    provider = installed[0]
    assert isinstance(provider, TracerProvider)
    assert provider.resource.attributes["deployment.environment.name"] == "staging"
    assert provider.resource.attributes["service.name"] == "my_pipeline"
    assert "telemetry.sdk.name" in provider.resource.attributes
    assert isinstance(provider.id_generator, DeterministicRunIdGenerator)


def test_env_resource_attributes_remain_and_code_values_win(
    monkeypatch: pytest.MonkeyPatch, current_provider
) -> None:
    monkeypatch.setenv(
        "OTEL_RESOURCE_ATTRIBUTES",
        "deployment.environment.name=from-env,team.name=platform",
    )
    monkeypatch.setenv("OTEL_SERVICE_NAME", "from-env")
    installed = current_provider(trace.ProxyTracerProvider())

    configure(
        resource_attributes={
            "deployment.environment.name": "from-code",
            "vcs.revision": "abc123",
        }
    )

    provider = installed[0]
    assert isinstance(provider, TracerProvider)
    attributes = provider.resource.attributes
    assert attributes["deployment.environment.name"] == "from-code"
    assert attributes["team.name"] == "platform"
    assert attributes["service.name"] == "from-env"
    assert attributes["vcs.revision"] == "abc123"


def test_spans_created_by_the_provider_carry_the_resource_attributes(
    monkeypatch: pytest.MonkeyPatch, current_provider
) -> None:
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")
    exporter = InMemorySpanExporter()
    monkeypatch.setattr(setup, "_build_otlp_exporter", lambda timeout: exporter)
    installed = current_provider(trace.ProxyTracerProvider())

    configure(resource_attributes={"deployment.environment.name": "staging"})

    provider = installed[0]
    assert isinstance(provider, TracerProvider)
    with provider.get_tracer("test").start_as_current_span("a span"):
        pass
    (span,) = exporter.get_finished_spans()
    assert span.resource.attributes["deployment.environment.name"] == "staging"


def test_an_existing_provider_gets_a_warning_and_is_left_alone(
    caplog: pytest.LogCaptureFixture, current_provider
) -> None:
    provider = TracerProvider(
        resource=Resource.create({"deployment.environment.name": "original"}),
        id_generator=DeterministicRunIdGenerator(),
    )
    installed = current_provider(provider)

    with caplog.at_level(logging.WARNING):
        configure(resource_attributes={"deployment.environment.name": "new"})

    assert installed == []
    assert provider.resource.attributes["deployment.environment.name"] == "original"
    warnings = [
        r for r in caplog.records if "resource attributes were not applied" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "configure(tracer_provider=...)" in warnings[0].getMessage()


def test_a_previously_given_provider_also_cannot_take_resource_attributes(
    caplog: pytest.LogCaptureFixture, current_provider
) -> None:
    provider = TracerProvider(id_generator=DeterministicRunIdGenerator())
    installed = current_provider(trace.ProxyTracerProvider())
    configure(tracer_provider=provider)

    with caplog.at_level(logging.WARNING):
        configure(resource_attributes={"deployment.environment.name": "new"})

    assert installed == []
    assert setup._Settings.tracer_provider is provider
    warnings = [
        r for r in caplog.records if "resource attributes were not applied" in r.getMessage()
    ]
    assert len(warnings) == 1


def test_resource_attributes_cannot_be_combined_with_tracer_provider(
    current_provider,
) -> None:
    provider = TracerProvider(id_generator=DeterministicRunIdGenerator())
    current_provider(trace.ProxyTracerProvider())

    with pytest.raises(ValueError, match="resource_attributes"):
        configure(
            tracer_provider=provider,
            resource_attributes={"deployment.environment.name": "staging"},
        )

    assert setup._Settings.tracer_provider is None
