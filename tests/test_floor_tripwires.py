"""Tests that fail on purpose once the `dagster >= X` floor moves, to say what code only
exists for the versions the floor just dropped. Each one names what to delete, so raising
the floor cannot leave dead compatibility code behind unnoticed."""

import re
from pathlib import Path

_PYPROJECT = Path(__file__).resolve().parent.parent / "pyproject.toml"


def _dagster_floor() -> tuple[int, int]:
    # Regex, not tomllib: the suite also runs on Python 3.10, which has no tomllib.
    match = re.search(r'"dagster\s*>=\s*(\d+)\.(\d+)', _PYPROJECT.read_text())
    assert match, "no `dagster >= X.Y` dependency found in pyproject.toml"
    return int(match.group(1)), int(match.group(2))


def test_the_1_10_asset_keys_fallback_is_still_needed() -> None:
    """`_asset_keys_of_graph` (_run_span.py) has a branch only for Dagster 1.10, where
    `AssetLayer` does not map a graph asset's own node (Issue #139). Once the floor is
    1.11 or later, delete that branch -- the `assets_defs_by_node_handle` fallback -- and
    this test."""
    assert _dagster_floor() < (1, 11), (
        "the dagster floor is 1.11+: remove the `assets_defs_by_node_handle` fallback in "
        "_run_span._asset_keys_of_graph, and this test"
    )
