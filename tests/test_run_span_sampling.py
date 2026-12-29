"""Issue #172: under `traced_executor()`, a run is sampled or not as a whole."""

from dataclasses import dataclass

import pytest
from dagster import (
    DagsterInstance,
    execute_job,
    graph,
    in_process_executor,
    job,
    op,
    reconstructable,
)
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.sdk.trace.sampling import (
    ALWAYS_OFF,
    ALWAYS_ON,
    ParentBased,
    Sampler,
    TraceIdRatioBased,
)

from dagster_otel import (
    EXTERNAL_TRACE_CONTEXT_TAG_KEY,
    DeterministicRunIdGenerator,
    traced,
    traced_executor,
)
from dagster_otel._setup import _Settings


@op
@traced()
def first() -> int:
    return 1


@op
@traced()
def second(x: int) -> int:
    return x


@graph
def both() -> None:
    second(first())


@job(executor_def=traced_executor(in_process_executor))
def sampled_job() -> None:
    both()


def get_sampled_job():  # type: ignore[no-untyped-def]
    return sampled_job


@dataclass
class Run:
    names: set[str]


def _run(
    monkeypatch: pytest.MonkeyPatch, sampler: Sampler, tags: dict[str, str] | None = None
) -> Run:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(sampler=sampler, id_generator=DeterministicRunIdGenerator())
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(_Settings, "tracer_provider", provider)
    with DagsterInstance.ephemeral() as instance:
        job_def = reconstructable(get_sampled_job)
        assert execute_job(job_def, instance=instance, tags=tags).success
    return Run({s.name for s in exporter.get_finished_spans()})


_ALL = {"run sampled_job", "graph both", "first", "second"}


@pytest.mark.parametrize(
    "sampler",
    [ParentBased(TraceIdRatioBased(0)), ParentBased(ALWAYS_OFF), TraceIdRatioBased(0), ALWAYS_OFF],
)
def test_a_sampled_out_run_exports_nothing(
    monkeypatch: pytest.MonkeyPatch, sampler: Sampler
) -> None:
    assert _run(monkeypatch, sampler).names == set()


@pytest.mark.parametrize("sampler", [ParentBased(ALWAYS_ON), ALWAYS_ON])
def test_a_sampled_run_exports_every_span(
    monkeypatch: pytest.MonkeyPatch, sampler: Sampler
) -> None:
    assert _run(monkeypatch, sampler).names == _ALL


def test_a_ratio_never_splits_a_run(monkeypatch: pytest.MonkeyPatch) -> None:
    results = [_run(monkeypatch, ParentBased(TraceIdRatioBased(0.5))).names for _ in range(20)]
    assert all(names in (set(), _ALL) for names in results)
    # 20 runs all falling on one side happens about twice in a million times.
    assert set() in results
    assert _ALL in results


@pytest.mark.parametrize(("flags", "expected"), [("01", _ALL), ("00", set())])
def test_a_run_follows_the_external_trace_it_was_seeded_with(
    monkeypatch: pytest.MonkeyPatch, flags: str, expected: set[str]
) -> None:
    carrier = f'{{"traceparent": "00-{"a" * 32}-{"b" * 16}-{flags}"}}'
    tags = {EXTERNAL_TRACE_CONTEXT_TAG_KEY: carrier}
    # A root sampler that would decide the other way, so only the parent's flag explains it.
    root = ALWAYS_OFF if expected else ALWAYS_ON
    assert _run(monkeypatch, ParentBased(root), tags).names == expected
