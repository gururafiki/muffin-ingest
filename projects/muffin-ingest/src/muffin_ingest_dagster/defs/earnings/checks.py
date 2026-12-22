"""Asset checks of the earnings family."""

import dagster as dg

from muffin_ingest_dagster.defs.earnings.core import alpha_vantage_earnings
from muffin_ingest_dagster.lib.resources import Postgres

#: ALPHA VANTAGE'S FORWARD CALENDAR, WRITTEN IN THE LAST 36 HOURS. The schedule asks daily, so a
#: forward calendar older than a day and a half is a lane that stopped, as the edge's history did
#: for ten weeks while reporting `ok`, and nasdaq's for four days before it was noticed.
FORWARD_WINDOW = """
select count(*)::int
  from market.earnings_calendar
 where source_code = 'alpha-vantage'
   and report_date >= current_date
   and as_of >= now() - interval '36 hours'
"""


@dg.asset_check(asset=alpha_vantage_earnings, blocking=False)
def alpha_vantage_calendar_is_current(postgres: Postgres) -> dg.AssetCheckResult:
    """Has the daily schedule refreshed the dates ahead? A warning: the calendar's absence costs
    upcoming dates, which Yahoo's summaries still carry for most companies."""
    with postgres.connect() as conn, conn.cursor() as cur:
        cur.execute(FORWARD_WINDOW)
        fresh = int((cur.fetchone() or (0,))[0] or 0)
    return dg.AssetCheckResult(
        passed=fresh > 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"forward_rows_written_in_36h": fresh},
    )
