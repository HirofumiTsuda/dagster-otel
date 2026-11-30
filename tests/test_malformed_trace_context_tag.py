"""Issue #88: a run tag that doesn't hold a trace context must not fail the step.

`EXTERNAL_TRACE_CONTEXT_TAG_KEY` is set by whatever launches the run, so its value is
not ours to guarantee. Each bad value is ignored with a warning and the step carries on
as if no context had been published."""

import json
import logging

import dagster as dg
import pytest
from conftest import FakeInstance, make_context
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from dagster_otel import traced
from dagster_otel._propagation import (
    _TAG_PREFIX,
    EXTERNAL_TRACE_CONTEXT_TAG_KEY,
    find_external_trace_context,
    find_upstream_trace_contexts,
)

VALID_TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

BAD_VALUES = [
    pytest.param("not json at all", id="not-json"),
    pytest.param("", id="empty"),
    pytest.param("5", id="json-number"),
    pytest.param('["traceparent"]', id="json-list"),
    pytest.param('{"traceparent": 5}', id="non-string-value"),
    pytest.param("{}", id="empty-object"),
    pytest.param('{"traceparent": "garbage"}', id="mangled-traceparent"),
]


def _instance_with_tag(key: str, value: str) -> FakeInstance:
    instance = FakeInstance()
    instance.create_run("run-1")
    instance.add_run_tags("run-1", {key: value})
    return instance


@pytest.mark.parametrize("value", BAD_VALUES)
def test_bad_external_context_is_ignored_with_a_warning(
    value: str, caplog: pytest.LogCaptureFixture
) -> None:
    ctx = make_context(
        _instance_with_tag(EXTERNAL_TRACE_CONTEXT_TAG_KEY, value), "run-1", ["root_op"]
    )
    with caplog.at_level(logging.WARNING):
        assert find_external_trace_context(ctx) is None
    assert EXTERNAL_TRACE_CONTEXT_TAG_KEY in caplog.text


@pytest.mark.parametrize("value", BAD_VALUES)
def test_bad_upstream_context_is_ignored_with_a_warning(
    value: str, caplog: pytest.LogCaptureFixture
) -> None:
    ctx = make_context(
        _instance_with_tag(_TAG_PREFIX + "root_op", value), "run-1", ["child_op"], deps=["root_op"]
    )
    with caplog.at_level(logging.WARNING):
        assert find_upstream_trace_contexts(ctx) == []
    assert _TAG_PREFIX + "root_op" in caplog.text


def test_the_bad_value_itself_is_not_logged(caplog: pytest.LogCaptureFixture) -> None:
    secret = "do-not-log-this-caller-supplied-value"
    ctx = make_context(
        _instance_with_tag(EXTERNAL_TRACE_CONTEXT_TAG_KEY, secret), "run-1", ["root_op"]
    )
    with caplog.at_level(logging.WARNING):
        find_external_trace_context(ctx)
    assert secret not in caplog.text


def test_a_good_value_is_still_found() -> None:
    carrier = {"traceparent": VALID_TRACEPARENT}
    ctx = make_context(
        _instance_with_tag(EXTERNAL_TRACE_CONTEXT_TAG_KEY, json.dumps(carrier)),
        "run-1",
        ["root_op"],
    )
    assert find_external_trace_context(ctx) == carrier


def test_a_bad_value_in_a_newer_run_does_not_hide_a_good_one_in_its_parent() -> None:
    carrier = {"traceparent": VALID_TRACEPARENT}
    instance = FakeInstance()
    instance.create_run("run-1")
    instance.add_run_tags("run-1", {EXTERNAL_TRACE_CONTEXT_TAG_KEY: json.dumps(carrier)})
    instance.create_run("run-2", parent_run_id="run-1")
    instance.add_run_tags("run-2", {EXTERNAL_TRACE_CONTEXT_TAG_KEY: "oops"})
    ctx = make_context(instance, "run-2", ["root_op"])
    assert find_external_trace_context(ctx) == carrier


@pytest.mark.parametrize("value", ["not json", "[1, 2]", "{}"])
def test_a_real_run_with_a_bad_external_context_still_succeeds_as_a_root(
    value: str, spans: InMemorySpanExporter
) -> None:
    @dg.op
    @traced()
    def root_op() -> int:
        return 1

    @dg.op
    @traced()
    def child_op(x: int) -> int:
        return x

    @dg.job(tags={EXTERNAL_TRACE_CONTEXT_TAG_KEY: value})
    def tagged_job() -> None:
        child_op(root_op())

    assert tagged_job.execute_in_process().success
    finished = {s.name: s for s in spans.get_finished_spans()}
    assert finished["root_op"].parent is None
    root_context = finished["root_op"].context
    child_parent = finished["child_op"].parent
    assert root_context is not None and child_parent is not None
    assert child_parent.span_id == root_context.span_id
