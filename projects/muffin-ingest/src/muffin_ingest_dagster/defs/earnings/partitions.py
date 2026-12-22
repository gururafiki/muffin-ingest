"""The earnings lanes' grids, and what bounds a run (umbrella
docs/specs/2026-12-22-us-earnings-after-nasdaq.md).

THREE GRIDS, ONE PER WAY A PROVIDER IS ASKED (ingestion rule 6):
  * `alpha_vantage_days`: one request a day returns the whole forward calendar, so the partition is
    the day it was asked for. Alpha Vantage serves no past snapshot, so no backfill exists before
    the first day.
  * `report_days`: the companies that reported on a day are asked the next morning, one request
    each, in ONE run. Partitioning that visit by company would make Dagster run each scattered
    reporter alone (it runs only contiguous ranges): up to 437 runs on a peak day.
  * `us_earnings_history`: one request per US company, loaded once. A grid of its own, holding only
    US equities, so the load is contiguous: ~16 runs of 200 rather than one run per US company
    scattered through the 14,000-key security grid.
"""

from datetime import timedelta

import dagster as dg

#: THE NAMES ARE STATE: Dagster keys partition status on them.
alpha_vantage_days = dg.DailyPartitionsDefinition(
    start_date="2026-12-22", timezone="UTC", end_offset=1
)
#: The first report day the visit can be asked about: the week before the lane began.
REPORT_DAYS_START = "2026-12-15"
report_days = dg.DailyPartitionsDefinition(start_date=REPORT_DAYS_START, timezone="UTC")

US_EARNINGS_HISTORY = "us_earnings_history"
us_earnings_history = dg.DynamicPartitionsDefinition(name=US_EARNINGS_HISTORY)

#: Days a backfill of the after-report visit covers in one run: the companies of a day are the unit.
REPORT_DAYS_PER_RUN = 1

#: Companies per history run: ~200 requests at the price lane's 1.4 s is ~5 minutes.
HISTORY_COMPANIES_PER_RUN = 200

#: The after-report schedule also re-asks this many earlier days whose partition is missing, so a
#: day whose run was refused is asked again rather than left behind.
REPORT_LOOKBACK_DAYS = 3

#: Wall-clock budget of one after-report run. ~350 companies on the busiest day at 1.4 s each is
#: ~8 minutes; the run limit (30) is twice this, so stage 2 always has room after it.
REPORT_BUDGET_SECONDS = 900

#: ALPHA VANTAGE IS ASKED DAILY and the after-report visit runs daily, so a day and a half without a
#: materialisation is a lane that stopped.
FRESH = dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=36))
