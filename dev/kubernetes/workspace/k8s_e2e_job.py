"""Issue #3 verification: multi-root + fan-in, each step in its own k8s pod
(k8s_job_executor), instead of multiprocess's separate-processes-same-host."""

from typing import cast

from dagster import (
    Definitions,
    DynamicOut,
    DynamicOutput,
    OpExecutionContext,
    asset,
    define_asset_job,
    graph,
    graph_asset,
    job,
    op,
)
from dagster_k8s import k8s_job_executor

from dagster_otel import traced, traced_executor


@op
@traced()
def root_a(context: OpExecutionContext) -> str:
    return "a"


@op
@traced()
def root_b(context: OpExecutionContext) -> str:
    return "b"


@op
@traced()
def child_a(context: OpExecutionContext, upstream: str) -> str:
    return "a_done"


@op
@traced()
def child_b(context: OpExecutionContext, upstream: str) -> str:
    return "b_done"


@op
@traced()
def merge_op(context: OpExecutionContext, a: str, b: str) -> str:
    context.log.info(f"merging {a} and {b}")
    return f"{a}+{b}"


def _wire() -> None:
    a = root_a()
    b = root_b()
    child_a(a)
    child_b(b)
    merge_op(a, b)


@job(executor_def=k8s_job_executor)
def k8s_e2e_job():
    _wire()


# Issue #136: the same graph, with a run-level root span (every step its child).
@job(executor_def=traced_executor(k8s_job_executor))
def k8s_e2e_run_span_job():
    _wire()


# Issue #139: a span per @graph_asset / @graph, between the run span and its steps. A graph
# asset with a nested graph, and a downstream asset outside it...
@op
@traced()
def extract() -> int:
    return 1


@op
@traced()
def transform(x: int) -> int:
    return x + 1


@op
@traced()
def load(x: int) -> int:
    return x


@graph
def inner_graph(x: int) -> int:
    return load(x)


@graph_asset
def graph_asset_demo() -> int:
    return cast("int", inner_graph(transform(extract())))


@asset
@traced()
def after_graph_asset(graph_asset_demo: int) -> int:
    return graph_asset_demo


k8s_e2e_graph_job = define_asset_job(
    "k8s_e2e_graph_job", executor_def=traced_executor(k8s_job_executor)
)


# ...and a dynamically mapped graph, one span per instance.
@op(out=DynamicOut())
def fan_out():
    for key in ("a", "b"):
        yield DynamicOutput(1, mapping_key=key)


@op
@traced()
def work(x: int) -> int:
    return x


@op
@traced()
def collect(xs: list[int]) -> int:
    return len(xs)


@graph
def mapped_graph(x: int) -> int:
    return work(x)


@job(executor_def=traced_executor(k8s_job_executor))
def k8s_e2e_mapped_graph_job():
    collect(fan_out().map(mapped_graph).collect())


defs = Definitions(
    assets=[graph_asset_demo, after_graph_asset],
    jobs=[
        k8s_e2e_job,
        k8s_e2e_run_span_job,
        k8s_e2e_graph_job,
        k8s_e2e_mapped_graph_job,
    ],
)
