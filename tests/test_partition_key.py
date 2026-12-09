"""Issue #36: `dagster.partition_key` on the span of a partitioned step.

Through real Dagster: what `has_partition_key` / `partition_key` / `partition_key_range`
say for a daily, a multi-dimensional, a ranged and an unpartitioned asset is the point,
and a fake context only repeats what the code already assumes."""

import dagster as dg
import pytest
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from dagster_otel import traced


def _attrs(spans: InMemorySpanExporter, name: str) -> dict[str, object]:
    matching = [s for s in spans.get_finished_spans() if s.name == name]
    assert len(matching) == 1, [s.name for s in spans.get_finished_spans()]
    return dict(matching[0].attributes or {})


def test_a_partitioned_asset_gets_its_partition_key(spans: InMemorySpanExporter) -> None:
    @dg.asset(partitions_def=dg.DailyPartitionsDefinition("2024-01-01"))
    @traced()
    def daily() -> int:
        return 1

    assert dg.materialize([daily], partition_key="2024-01-03").success
    attributes = _attrs(spans, "daily")
    assert attributes["dagster.partition_key"] == "2024-01-03"
    assert "dagster.partition_key_range" not in attributes


def test_a_multi_partition_key_is_also_split_per_dimension(spans: InMemorySpanExporter) -> None:
    multi = dg.MultiPartitionsDefinition(
        {
            "date": dg.DailyPartitionsDefinition("2024-01-01"),
            "region": dg.StaticPartitionsDefinition(["us", "eu"]),
        }
    )

    @dg.asset(partitions_def=multi)
    @traced()
    def by_region() -> int:
        return 1

    key = dg.MultiPartitionKey({"date": "2024-01-02", "region": "us"})
    assert dg.materialize([by_region], partition_key=key).success
    attributes = _attrs(spans, "by_region")
    assert attributes["dagster.partition_key"] == "2024-01-02|us"
    assert attributes["dagster.partition_key.date"] == "2024-01-02"
    assert attributes["dagster.partition_key.region"] == "us"


def test_an_unpartitioned_asset_has_no_partition_attribute(spans: InMemorySpanExporter) -> None:
    @dg.asset
    @traced()
    def plain() -> int:
        return 1

    assert dg.materialize([plain]).success
    attributes = _attrs(spans, "plain")
    assert not [k for k in attributes if k.startswith("dagster.partition")]


def test_a_context_less_partitioned_asset_gets_it_too(spans: InMemorySpanExporter) -> None:
    """The context is fetched from Dagster for a function that takes none (Issue #94)."""

    @dg.asset(partitions_def=dg.StaticPartitionsDefinition(["a", "b"]))
    @traced()
    def static() -> int:
        return 1

    assert dg.materialize([static], partition_key="b").success
    assert _attrs(spans, "static")["dagster.partition_key"] == "b"


@pytest.mark.filterwarnings("ignore::dagster.BetaWarning")
def test_a_run_over_several_partitions_gets_the_range(spans: InMemorySpanExporter) -> None:
    """A single-run backfill: one step, many partitions, so there is no one key."""

    @dg.asset(
        partitions_def=dg.DailyPartitionsDefinition("2024-01-01"),
        backfill_policy=dg.BackfillPolicy.single_run(),
    )
    @traced()
    def ranged() -> dg.MaterializeResult:
        # No output value: the default IO manager cannot store a range of partitions.
        return dg.MaterializeResult()

    tags = {
        "dagster/asset_partition_range_start": "2024-01-01",
        "dagster/asset_partition_range_end": "2024-01-03",
    }
    with dg.DagsterInstance.ephemeral() as instance:
        result = dg.materialize([ranged], instance=instance, tags=tags)
    assert result.success
    attributes = _attrs(spans, "ranged")
    assert attributes["dagster.partition_key_range"] == "2024-01-01...2024-01-03"
    assert "dagster.partition_key" not in attributes


def test_the_span_is_found_by_the_same_helper(spans: InMemorySpanExporter) -> None:
    """Guards `_attrs` itself: a name that is not there fails loudly, not silently."""
    with pytest.raises(AssertionError):
        _attrs(spans, "nothing")
