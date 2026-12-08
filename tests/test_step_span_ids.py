"""Step span_ids derived from the run (Issue #138): under `traced_executor()` a step
builds its `Link`s from ids alone and publishes nothing.

Real Dagster again (`execute_job`, `in_process_executor` so one exporter sees it all).
The check that matters is that a Link's target is the span that was *actually exported*
for that attempt, including across a retry-from-failure, where the upstream ran in a
parent run and its attempt count is not handed down.
"""

import dagster as dg
import pytest
from dagster import (
    DagsterInstance,
    ReexecutionOptions,
    execute_job,
    in_process_executor,
    reconstructable,
)
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from dagster_otel import traced, traced_executor
from dagster_otel._setup import _step_span_id

#: Per-test knobs the ops below read. In-process, so a module global is enough.
_state = {"fail_last": True}


@dg.op(retry_policy=dg.RetryPolicy(max_retries=2, delay=0))
@traced()
def flaky(context: dg.OpExecutionContext) -> int:
    if context.retry_number < 2:
        raise RuntimeError("retry me")
    return 1


@dg.op
@traced()
def mid(x: int) -> int:
    return x


@dg.op
@traced()
def last(x: int, y: int) -> int:
    if _state["fail_last"]:
        raise RuntimeError("fail the first run")
    return x + y


@dg.job(executor_def=traced_executor(in_process_executor))
def retry_job() -> None:
    f = flaky()
    last(mid(f), f)


def get_retry_job():  # type: ignore[no-untyped-def]
    return retry_job


def _retry_number(span: ReadableSpan) -> int:
    assert span.attributes is not None
    return int(span.attributes["dagster.retry_number"])  # type: ignore[arg-type]


def _spans(exporter: InMemorySpanExporter, name: str, run_id: str) -> list[ReadableSpan]:
    found = [
        s
        for s in exporter.get_finished_spans()
        if s.name == name and s.attributes is not None and s.attributes["dagster.run_id"] == run_id
    ]
    return sorted(found, key=_retry_number)


def _span_id(span: ReadableSpan) -> int:
    assert span.context is not None
    return span.context.span_id


def _link_ids(span: ReadableSpan) -> list[int]:
    return [link.context.span_id for link in span.links]


def test_step_span_id_is_derived_from_run_step_and_attempt() -> None:
    ids = {
        _step_span_id("r1", "a", 0),
        _step_span_id("r1", "a", 1),
        _step_span_id("r1", "b", 0),
        _step_span_id("r2", "a", 0),
        # Different parts must not join to the same string.
        _step_span_id("r1a", "", 0),
        _step_span_id("r1", "a0", 0),
    }
    assert len(ids) == 6
    assert _step_span_id("r1", "a", 0) == _step_span_id("r1", "a", 0)
    assert 0 not in ids


def test_a_step_span_has_the_derived_span_id_and_nothing_is_published(
    spans: InMemorySpanExporter,
) -> None:
    _state["fail_last"] = False
    with DagsterInstance.ephemeral() as instance:
        result = execute_job(reconstructable(get_retry_job), instance=instance)
        assert result.success
        run = instance.get_run_by_id(result.run_id)
        assert run is not None
        # No step wrote a trace context to the run's tags.
        assert not [k for k in run.tags if k.startswith("dagster_otel/trace_context/")]

    for step, attempts in (("flaky", 3), ("mid", 1), ("last", 1)):
        got = _spans(spans, step, result.run_id)
        assert len(got) == attempts
        for attempt, span in enumerate(got):
            assert _span_id(span) == _step_span_id(result.run_id, step, attempt)


def test_links_point_at_the_attempts_that_actually_ran(spans: InMemorySpanExporter) -> None:
    _state["fail_last"] = False
    with DagsterInstance.ephemeral() as instance:
        run_id = execute_job(reconstructable(get_retry_job), instance=instance).run_id

    first, second, third = _spans(spans, "flaky", run_id)
    # A retried attempt links to the one before it ...
    assert _link_ids(first) == []
    assert _link_ids(second) == [_span_id(first)]
    assert _link_ids(third) == [_span_id(second)]
    # ... and a downstream step to the attempt that finished, not an earlier one.
    (mid_span,) = _spans(spans, "mid", run_id)
    assert _link_ids(mid_span) == [_span_id(third)]


def test_retry_from_failure_links_to_the_parent_runs_spans(spans: InMemorySpanExporter) -> None:
    """`last` fails, and a retry-from-failure runs only `last` again. Its upstreams ran in
    the parent run, so the Links must name the parent run's spans. `flaky` needed three
    attempts there, and that count is not in the new run's retry state: the Link must
    still reach its *third* attempt, found from the parent's event log."""
    _state["fail_last"] = True
    with DagsterInstance.ephemeral() as instance:
        first = execute_job(reconstructable(get_retry_job), instance=instance)
        assert not first.success
        _state["fail_last"] = False
        second = execute_job(
            reconstructable(get_retry_job),
            instance=instance,
            reexecution_options=ReexecutionOptions.from_failure(first.run_id, instance),
        )
        assert second.success

    (mid_in_first,) = _spans(spans, "mid", first.run_id)
    flaky_in_first = _spans(spans, "flaky", first.run_id)[-1]  # the attempt that finished
    assert _spans(spans, "mid", second.run_id) == []  # not re-run
    assert _spans(spans, "flaky", second.run_id) == []
    (last_in_second,) = _spans(spans, "last", second.run_id)
    # Sorted by step key: flaky, then mid.
    assert _link_ids(last_in_second) == [_span_id(flaky_in_first), _span_id(mid_in_first)]
    # The targets are real spans of the parent run, in the parent's own trace.
    for link in last_in_second.links:
        assert link.context.trace_id == mid_in_first.context.trace_id  # type: ignore[union-attr]


def test_a_two_hop_retry_chain_finds_the_run_that_ran_the_upstream(
    spans: InMemorySpanExporter,
) -> None:
    """Retry-from-failure twice: the third run's `last` depends on `mid` and `flaky`,
    which ran in the *first* run -- so the chain of parents has to be walked, not just
    one hop (the second run's own outputs are only `last`'s, and it failed)."""
    _state["fail_last"] = True
    with DagsterInstance.ephemeral() as instance:
        first = execute_job(reconstructable(get_retry_job), instance=instance)
        second = execute_job(
            reconstructable(get_retry_job),
            instance=instance,
            reexecution_options=ReexecutionOptions.from_failure(first.run_id, instance),
        )
        assert not second.success  # `last` fails again
        _state["fail_last"] = False
        third = execute_job(
            reconstructable(get_retry_job),
            instance=instance,
            reexecution_options=ReexecutionOptions.from_failure(second.run_id, instance),
        )
        assert third.success

    (mid_in_first,) = _spans(spans, "mid", first.run_id)
    flaky_in_first = _spans(spans, "flaky", first.run_id)[-1]
    (last_in_third,) = _spans(spans, "last", third.run_id)
    assert _link_ids(last_in_third) == [_span_id(flaky_in_first), _span_id(mid_in_first)]


@pytest.fixture(autouse=True)
def _reset_state() -> None:
    _state["fail_last"] = True
