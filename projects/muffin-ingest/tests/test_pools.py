"""Which slot each step holds while it runs.

`dagster.yaml` (muffin-deployment) gives every pool one slot, held by the step that names it
(`granularity: op`, the user's decision of 2026-12-25). It has no list of pools, and Dagster's
config schema takes none: a pool exists once something names it. So `pool="yfinanc"` would get a
slot of its own, bound nothing, and report success for ever, while two lanes burst at one provider.
The names are here, and a new provider is a line in `PROVIDERS`.
"""

from __future__ import annotations

from collections import defaultdict

from muffin_ingest_dagster.defs.serving.core import SERVING_POOL
from muffin_ingest_dagster.lib.priority import FLOOR_LANE
from muffin_ingest_dagster.lib.readers import READERS_POOL
from tests import loaded_defs

#: One provider, one slot. `sql` is the database's, `pdf` the readers' of long documents,
#: and `serving` that of the tables made from what the lanes wrote.
PROVIDERS = {
    "alphavantage",
    "cninfo",
    "cvm",
    "dart",
    "edinet",
    "finviz",
    "hkex",
    "mops",
    "nse",
    "openfigi_filter",
    "openfigi_mapping",
    "sec",
    "wikidata",
    "xbrl_org",
    "yfinance",
}


def _assets_by_pool() -> dict[str | None, set[str]]:
    found: dict[str | None, set[str]] = defaultdict(set)
    for asset in loaded_defs().resolve_asset_graph().assets_defs:
        if asset.is_executable:
            for key in asset.keys:
                found[asset.op.pool].add(key.to_user_string())
    return found


def test_every_pool_is_one_we_know() -> None:
    named = {pool for pool in _assets_by_pool() if pool is not None}
    assert named == PROVIDERS | {"sql", READERS_POOL, SERVING_POOL}


def test_yahoo_has_one_slot_whichever_lane_asks() -> None:
    """FX and the ISIN search had a pool of their own, `yahoo`, beside `yfinance`. They never asked
    beside another lane only because each of their runs also waited for `sql`. With slots held per
    step they would, and Yahoo limits the address, not the lane."""
    graph = loaded_defs().resolve_asset_graph()
    asked = {
        key.to_user_string(): asset.op.pool
        for asset in graph.assets_defs
        if asset.is_executable and asset.op.pool not in (None, "sql")
        for key in asset.keys
        if "yahoo" in graph.get(key).kinds
    }
    assert {"raw_fx_spot", "raw_yahoo_symbol", "raw_price_chart", "raw_yahoo_summary"} <= set(asked)
    assert set(asked.values()) == {"yfinance"}, asked


def test_only_the_pdf_readers_read_beside_the_writers() -> None:
    """China's, Taiwan's and Hong Kong's stage 2 read PDFs for minutes and write for moments. On
    `sql` they kept every other lane from writing for 10 of 48 hours. SEC's two writers stay on
    `sql`: both write the same filing rows, and side by side they could wait on each other."""
    by_pool = _assets_by_pool()
    assert by_pool[READERS_POOL] == {
        "cninfo_segment",
        "mops_segment",
        "hkex_segment",
        "cvm_segment",
    }
    assert {"sec_segment", "sec_filing"} <= by_pool["sql"]


def test_a_background_run_says_so_in_the_words_the_instance_limits() -> None:
    """muffin-deployment's `dagster.yaml` lets two runs tagged `muffin/background` be in flight at
    once. The key is spelled in both repos and nothing else joins them: renamed here alone, the
    limit would bind nothing, and three PDF runs could hold every run slot again."""
    assert FLOOR_LANE["muffin/background"] == "true"
