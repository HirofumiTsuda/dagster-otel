"""Issue #85: `@traced()` must not leave its activated OTel context behind.

Under `in_process` execution (`execute_in_process()`, `in_process_executor`) several
steps, or several runs, share one process. A context a step activated used to stay
current after its span ended, so a later step or run picked it up as its parent.

Run through real Dagster, not a fake context: what matters is the order Dagster calls
the steps in, and that a second run really happens in the same process."""

import dagster as dg
from opentelemetry import context as otel_context
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanContext

from dagster_otel import traced


def _span_context(span: ReadableSpan) -> SpanContext:
    assert span.context is not None
    return span.context


def _by_name(spans: InMemorySpanExporter) -> dict[str, tuple[int, int | None]]:
    """span name -> (trace_id, parent span_id); a root has parent None."""
    return {
        s.name: (_span_context(s).trace_id, s.parent.span_id if s.parent else None)
        for s in spans.get_finished_spans()
    }


def test_step_after_an_untraced_root_is_a_root_not_a_child_of_an_earlier_step(
    spans: InMemorySpanExporter,
) -> None:
    @dg.op
    @traced()
    def root_a() -> int:
        return 1

    @dg.op
    @traced()
    def child_a(x: int) -> int:
        return x

    @dg.op
    def untraced_root() -> int:
        return 1

    @dg.op
    @traced()
    def traced_after_untraced(x: int) -> int:
        return x

    @dg.job
    def mixed_job() -> None:
        child_a(root_a())
        traced_after_untraced(untraced_root())

    assert mixed_job.execute_in_process().success

    got = _by_name(spans)
    assert got["traced_after_untraced"][1] is None
    assert got["child_a"][1] == otel_span_id(spans, "root_a")


def test_two_runs_in_one_process_get_their_own_traces(spans: InMemorySpanExporter) -> None:
    @dg.op
    @traced()
    def a() -> int:
        return 1

    @dg.op
    @traced()
    def b(x: int) -> int:
        return x

    @dg.job
    def two_step_job() -> None:
        b(a())

    first = two_step_job.execute_in_process()
    second = two_step_job.execute_in_process()
    assert first.success and second.success

    by_run: dict[str, set[int]] = {}
    roots = 0
    for s in spans.get_finished_spans():
        assert s.attributes is not None
        by_run.setdefault(str(s.attributes["dagster.run_id"]), set()).add(_span_context(s).trace_id)
        if s.parent is None:
            roots += 1

    assert len(by_run) == 2
    assert all(len(trace_ids) == 1 for trace_ids in by_run.values())
    first_trace, second_trace = (next(iter(t)) for t in by_run.values())
    assert first_trace != second_trace
    assert roots == 2


def test_the_context_current_before_a_step_is_current_again_after_it(
    spans: InMemorySpanExporter,
) -> None:
    before = otel_context.get_current()

    @dg.op
    @traced()
    def a() -> int:
        return 1

    @dg.op
    @traced()
    def b(x: int) -> int:
        return x

    @dg.job
    def chain() -> None:
        b(a())

    assert chain.execute_in_process().success
    assert otel_context.get_current() is before


def otel_span_id(spans: InMemorySpanExporter, name: str) -> int:
    (span,) = [s for s in spans.get_finished_spans() if s.name == name]
    return _span_context(span).span_id
