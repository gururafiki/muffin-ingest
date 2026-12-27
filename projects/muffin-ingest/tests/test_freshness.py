"""Every lane says how old it may get.

Dagster records an asset whose deadline passed, and Grafana's `muffin-dagster-lane-late` reads that
record (muffin-deployment). It is the only thing that notices a schedule that stopped: no run
fails, because none starts. An asset with no deadline is outside it, and until 2026-12-27 the
nightly price lane was one.
"""

from __future__ import annotations

from tests import loaded_defs

#: RUN WHEN SOMETHING ASKS, never on a schedule: a history when a currency or a company joins, and
#: the search an operator starts for the companies OpenFIGI cannot name.
ON_DEMAND = {
    "fx_rate_history",
    "raw_fx_history",
    "raw_yahoo_earnings_history",
    "raw_yahoo_symbol",
    "yahoo_earnings_history",
}


def test_every_lane_that_runs_by_itself_has_a_deadline() -> None:
    graph = loaded_defs().resolve_asset_graph()
    without = {
        key.to_user_string()
        for key in graph.get_all_asset_keys()
        if graph.get(key).is_executable and graph.get(key).freshness_policy is None
    }
    assert without == ON_DEMAND
