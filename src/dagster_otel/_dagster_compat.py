"""Every read this library makes of Dagster that is not `@public` API, for the graph
spans (Issue #139) and the traced-upstream check (Issue #141). One place to look when a
Dagster release changes something, instead of a docstring in each caller.

None of what is read here has a public equivalent: a step has no public way to see the
job's graph structure, another step's compute function, or the run's step events. It is
what the job definition, the execution plan and the event log carry, and each read is
checked on the supported Dagster versions by `tests/test_dagster_internals.py`, which
fails when one disappears.

What is read, and where:

- `JobDefinition.graph`, `GraphDefinition.node_named`, `DependencyStructure.
  is_dynamic_mapped`: which graph a step is in, and whether it is dynamically mapped
  (`graph_instances`).
- `ExecutionPlan.get_step_by_key`, `ExecutionStep.node_handle`, `OpDefinition.
  compute_fn`, `DecoratedOpFunction.decorated_fn`: the compute function of an upstream
  step (`step_is_traced`).
- `AssetLayer.get_assets_def_for_node` (1.11+) / `assets_defs_by_node_handle` (1.10): the
  asset keys of a graph asset (`asset_keys_of_graph`).
- `DagsterInstance.all_logs`, `DagsterEvent.step_handle`: the run's step events
  (`step_events`).

Every reader that has a safe answer when its read fails takes it, and says so once per
process, through the `dagster_otel` logger, so a Dagster change shows up as a warning
instead of as a trace that is quietly less detailed. `strict=True` raises instead, which
is what the tests use to tell "worked" from "fell back".
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from typing import Any, NamedTuple

from dagster._core.definitions.dependency import NodeHandle
from dagster._core.events import DagsterEventType

from dagster_otel._propagation import _is_traced

logger = logging.getLogger(__name__)

#: One enclosing graph of a step: its node path, and the mapping key of the instance of
#: it the step belongs to (`None` unless the graph is dynamically mapped).
GraphInstance = tuple[tuple[str, ...], "str | None"]

_warned: set[str] = set()


def _warn_once(what: str, fallback: str) -> None:
    if what in _warned:
        return
    _warned.add(what)
    logger.warning(
        "dagster-otel could not read %s from this version of Dagster, so %s. "
        "Please report it at https://github.com/HirofumiTsuda/dagster-otel/issues",
        what,
        fallback,
        exc_info=True,
    )


def graph_instances(job_def: Any, step_handle: Any, *, strict: bool = False) -> list[GraphInstance]:
    """The `@graph`s a step is inside, outermost first (Issue #139).

    Every step inside a graph that is dynamically mapped (`dyn.map(my_graph)`) carries
    that instance's mapping key (`my_graph.op[a]`), which is how the instances are told
    apart. The same key also sits on a step that is itself the thing mapped inside a plain
    graph, so whether a graph is mapped is read off the job definition rather than guessed
    from the step key: the key belongs to a graph once it or an enclosing graph is mapped.
    A step carries a single mapping key, so a mapped graph inside a mapped graph is one
    instance per outer key.

    If a read fails, the answer is a span per graph, with a mapped graph's instances
    merged into one. The span-emitting side and the step side both call this, so they
    still agree on a step's parent.
    """
    path = tuple(step_handle.node_handle.path)
    key = getattr(step_handle, "mapping_key", None)
    instances: list[GraphInstance] = []
    try:
        mapped = False
        graph = job_def.graph
        for depth in range(1, len(path)):
            name = path[depth - 1]
            mapped = mapped or graph.dependency_structure.is_dynamic_mapped(name)
            instances.append((path[:depth], key if mapped else None))
            graph = graph.node_named(name).definition
    except Exception:
        if strict:
            raise
        _warn_once(
            "the graph structure of the job",
            "an instance of a dynamically mapped graph is not given a span of its own",
        )
        instances = [(path[:depth], None) for depth in range(1, len(path))]
    return instances


def step_is_traced(
    job_def: Any, execution_plan: Any, step_key: str, *, strict: bool = False
) -> bool:
    """Whether the step `step_key` runs a function `traced()`/`traced_dbt()` wrapped, so
    that a span exists for a `Link` to point at (Issue #141). Read off the job definition
    every process of the run imports: the step's node, by its handle, and that node's
    compute function (`DecoratedOpFunction.decorated_fn`, the function `@op`/`@asset`/
    `@multi_asset` was given). The same path serves a plain op, an asset, a multi-asset,
    an asset check, an op inside a `@graph`/`@graph_asset`, and a dynamically mapped step
    (whose handle has no mapping key).

    When it cannot tell, it says yes: a Link to a span that turns out not to exist is
    better than a dependency that silently has none. Not covered: a step that is
    `@traced()` but runs with `OTEL_SDK_DISABLED=true` in its own process emits no span,
    and nothing here can know that.
    """
    try:
        graph = job_def.graph
        node_def: Any = graph
        for name in execution_plan.get_step_by_key(step_key).node_handle.path:
            node_def = graph.node_named(name).definition
            graph = node_def
        compute_fn = node_def.compute_fn
        return _is_traced(getattr(compute_fn, "decorated_fn", compute_fn))
    except Exception:
        if strict:
            raise
        _warn_once(
            "the compute function of an upstream step",
            "a step links to every upstream step, traced or not",
        )
        return True


def asset_keys_of_graph(asset_layer: Any, name: str, *, strict: bool = False) -> list[str]:
    """The asset keys of the `@graph_asset` named `name`, if it is one, for the graph
    span's `dagster.asset_keys`. `AssetLayer` maps the graph's own node to its
    `AssetsDefinition` from 1.11 on (`get_assets_def_for_node`); before, only the nodes
    inside it are mapped (`assets_defs_by_node_handle`). The keys are a nicety on the
    span, so a failed read leaves them off.

    The `assets_defs_by_node_handle` branch is only for 1.10: remove it when the
    `dagster >= 1.10` floor reaches 1.11 (`tests/test_floor_tripwires.py` says so).
    """
    try:
        lookup = getattr(asset_layer, "get_assets_def_for_node", None)
        if lookup is not None:
            assets_defs = [lookup(NodeHandle(name, None))]
        else:
            by_handle = asset_layer.assets_defs_by_node_handle
            assets_defs = [d for h, d in by_handle.items() if h.path[0] == name]
        return sorted({k.to_user_string() for d in assets_defs if d is not None for k in d.keys})
    except Exception:
        if strict:
            raise
        _warn_once("the asset keys of a graph asset", "graph spans have no dagster.asset_keys")
        return []


class StepEvent(NamedTuple):
    """One step event of a run, as `step_events` reads it."""

    node_path: tuple[str, ...]
    mapping_key: str | None
    step_handle: Any
    event_type: DagsterEventType
    timestamp: float


_STEP_EVENT_TYPES = {
    DagsterEventType.STEP_START,
    DagsterEventType.STEP_SUCCESS,
    DagsterEventType.STEP_FAILURE,
    DagsterEventType.STEP_SKIPPED,
    DagsterEventType.STEP_UP_FOR_RETRY,
}


def step_events(instance: Any, run_id: str) -> Iterator[StepEvent]:
    """The start, end, failure, skip and retry events of every step of a run, read back
    from the event log in one call (Issue #139). Raises if the event log cannot be read;
    the caller is the executor's end-of-run hook, which must not fail the run."""
    for entry in instance.all_logs(run_id, of_type=_STEP_EVENT_TYPES):
        event = entry.dagster_event
        if event is None or event.step_handle is None:
            continue
        handle = event.step_handle
        yield StepEvent(
            tuple(handle.node_handle.path),
            getattr(handle, "mapping_key", None),
            handle,
            event.event_type,
            entry.timestamp,
        )
