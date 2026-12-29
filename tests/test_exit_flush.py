"""Queued spans in a supplied or pre-existing provider are exported before the process
exits (e.g. at the end of `dg launch --job`). Runs real interpreter shutdown in a
subprocess, where the `atexit` hook and SDK teardown actually happen.
"""

import logging
import os
import subprocess
import sys
from pathlib import Path

import pytest

from dagster_otel import _setup as setup
from dagster_otel import configure

_EXIT_FLUSH_SCRIPT = """
import os
from pathlib import Path

import dagster as dg
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult

from dagster_otel import DeterministicRunIdGenerator, configure, traced

out = Path(os.environ["DAGSTER_OTEL_SPAN_OUT"])


class FileExporter(SpanExporter):
    def export(self, spans):
        with out.open("a", encoding="utf-8") as f:
            for span in spans:
                f.write(span.name + "\\n")
        return SpanExportResult.SUCCESS

    def shutdown(self):
        pass


provider = TracerProvider(
    shutdown_on_exit=False, id_generator=DeterministicRunIdGenerator()
)
provider.add_span_processor(
    BatchSpanProcessor(FileExporter(), schedule_delay_millis=600_000)
)

if os.environ["DAGSTER_OTEL_PROVIDER_MODE"] == "global":
    trace.set_tracer_provider(provider)
else:
    configure(tracer_provider=provider)


@dg.op
@traced()
def plain() -> int:
    return 1


@dg.job
def plain_job() -> None:
    plain()


assert plain_job.execute_in_process().success
"""


@pytest.mark.parametrize("mode", ["global", "supplied"])
def test_queued_spans_are_flushed_when_the_process_exits(tmp_path: Path, mode: str) -> None:
    out = tmp_path / "spans.txt"
    env = {key: value for key, value in os.environ.items() if not key.startswith("OTEL_")}
    env |= {
        "DAGSTER_OTEL_PROVIDER_MODE": mode,
        "DAGSTER_OTEL_SPAN_OUT": str(out),
    }

    subprocess.run(
        [sys.executable, "-c", _EXIT_FLUSH_SCRIPT],
        env=env,
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )

    assert out.read_text(encoding="utf-8").splitlines() == ["plain"]


def test_configure_registers_the_exit_hook_only_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(setup, "_exit_flush_registered", False)
    monkeypatch.setattr(setup._Settings, "tracer_provider", None)
    registered: list[object] = []
    monkeypatch.setattr(setup.atexit, "register", registered.append)

    configure()
    configure()
    configure(tracer_provider=object())  # type: ignore[arg-type]

    assert registered == [setup._flush_active_provider]


def test_exit_flush_skips_a_provider_without_force_flush(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(setup._Settings, "tracer_provider", object())
    setup._flush_active_provider()


def test_exit_flush_failure_does_not_escape(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    class BrokenProvider:
        def force_flush(self) -> None:
            raise RuntimeError("collector down")

    monkeypatch.setattr(setup._Settings, "tracer_provider", BrokenProvider())
    with caplog.at_level(logging.WARNING):
        setup._flush_active_provider()

    assert "could not flush pending spans on process exit" in caplog.text
