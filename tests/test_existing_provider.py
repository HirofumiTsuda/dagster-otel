"""Issue #87: a TracerProvider that was installed before dagster-otel's.

`trace.set_tracer_provider()` takes effect once per process, so when something else got
there first, `configure()` cannot give that provider `DeterministicRunIdGenerator`, and
runs with several independent roots split into several traces. These tests cover what
dagster-otel does about it: say so once, stop retrying the install, and let the user opt
in through the public class or the `OTEL_PYTHON_ID_GENERATOR` entry point."""

import logging
import os
import subprocess
import sys
from importlib.metadata import entry_points

import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.id_generator import RandomIdGenerator

import dagster_otel
from dagster_otel import DeterministicRunIdGenerator, configure
from dagster_otel import _setup as setup


@pytest.fixture
def current_provider(monkeypatch: pytest.MonkeyPatch):  # type: ignore[no-untyped-def]
    """Pretend `provider` is the process-wide TracerProvider, and record installs."""
    installed: list[object] = []

    def use(provider: object) -> list[object]:
        monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)
        monkeypatch.setattr(trace, "set_tracer_provider", installed.append)
        return installed

    monkeypatch.setattr(setup, "_warned_about_id_generator", False)
    return use


def test_a_provider_with_another_generator_gets_one_warning(
    current_provider, caplog: pytest.LogCaptureFixture
) -> None:
    installed = current_provider(TracerProvider(id_generator=RandomIdGenerator()))
    with caplog.at_level(logging.WARNING):
        configure()
        configure()
        configure()
    warnings = [r for r in caplog.records if "DeterministicRunIdGenerator" in r.getMessage()]
    assert len(warnings) == 1
    assert "RandomIdGenerator" in warnings[0].getMessage()
    assert "OTEL_PYTHON_ID_GENERATOR=dagster_otel" in warnings[0].getMessage()
    assert installed == []


def test_a_provider_that_already_has_the_generator_is_left_alone_silently(
    current_provider, caplog: pytest.LogCaptureFixture
) -> None:
    installed = current_provider(TracerProvider(id_generator=DeterministicRunIdGenerator()))
    with caplog.at_level(logging.WARNING):
        configure()
    assert caplog.records == []
    assert installed == []


def test_a_provider_that_is_not_an_sdk_provider_is_left_alone_silently(
    current_provider, caplog: pytest.LogCaptureFixture
) -> None:
    installed = current_provider(trace.NoOpTracerProvider())
    with caplog.at_level(logging.WARNING):
        configure()
    assert caplog.records == []
    assert installed == []


def test_with_no_provider_yet_one_is_installed_with_the_generator(
    current_provider,
) -> None:
    installed = current_provider(trace.ProxyTracerProvider())
    configure()
    assert len(installed) == 1
    provider = installed[0]
    assert isinstance(provider, TracerProvider)
    assert isinstance(provider.id_generator, DeterministicRunIdGenerator)


def test_the_generator_is_public() -> None:
    assert "DeterministicRunIdGenerator" in dagster_otel.__all__


def test_the_generator_is_selectable_through_the_sdks_env_var() -> None:
    """`OTEL_PYTHON_ID_GENERATOR=dagster_otel` is looked up in this entry-point group by
    the SDK's auto-configuration (what `opentelemetry-instrument` runs)."""
    (entry,) = [
        e for e in entry_points(group="opentelemetry_id_generator") if e.name == "dagster_otel"
    ]
    assert entry.load() is DeterministicRunIdGenerator


_TWO_ROOTS = """
import dagster as dg
from opentelemetry import trace
from opentelemetry.sdk._configuration import _OTelSDKConfigurator
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from dagster_otel import traced

# What `opentelemetry-instrument` does at start-up: build the provider from OTEL_* vars.
_OTelSDKConfigurator().configure()
exporter = InMemorySpanExporter()
trace.get_tracer_provider().add_span_processor(SimpleSpanProcessor(exporter))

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
print(len({s.context.trace_id for s in exporter.get_finished_spans()}))
"""


def _traces_in_one_run(extra_env: dict[str, str]) -> int:
    env = {k: v for k, v in os.environ.items() if k != "OTEL_PYTHON_ID_GENERATOR"}
    env |= {"OTEL_TRACES_EXPORTER": "none", **extra_env}
    out = subprocess.run(
        [sys.executable, "-c", _TWO_ROOTS], env=env, capture_output=True, text=True, check=True
    )
    return int(out.stdout.strip().splitlines()[-1])


def test_a_run_with_two_roots_is_one_trace_when_the_generator_is_selected_by_env() -> None:
    """The whole point, end to end in a fresh process, with a provider that something
    else (the SDK's own auto-configuration) built before dagster-otel ran."""
    assert _traces_in_one_run({"OTEL_PYTHON_ID_GENERATOR": "dagster_otel"}) == 1


def test_the_same_run_is_split_without_it() -> None:
    """Pins the limitation the warning is about, so a change in how the SDK picks its
    generator shows up here instead of silently."""
    assert _traces_in_one_run({}) == 2
