"""The earnings family's jobs, schedules and grid sensor (umbrella
docs/specs/2026-12-22-us-earnings-after-nasdaq.md).

THE NASDAQ LANE IS RETIRED (2026-12-22): its front refuses non-browser TLS fingerprints. Its job and
schedule, `nasdaq_earnings_window`, are gone; its stored rows and raw files stay.
"""

from collections.abc import Sequence
from datetime import timedelta

import dagster as dg

from muffin_ingest_dagster.defs.earnings import partitions as earnings_partitions
from muffin_ingest_dagster.defs.earnings.core import (
    alpha_vantage_earnings,
    yahoo_earnings_after_report,
    yahoo_earnings_history,
)
from muffin_ingest_dagster.defs.earnings.partitions import (
    US_EARNINGS_HISTORY,
    alpha_vantage_days,
    report_days,
    us_earnings_history,
)
from muffin_ingest_dagster.defs.earnings.raw import (
    raw_alpha_vantage_calendar,
    raw_yahoo_after_report,
    raw_yahoo_earnings_history,
)
from muffin_ingest_dagster.lib.priority import COMPANY_LANE
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import COMPANY_RUN, SHORT_RUN

#: THE NAMES ARE STATE: a schedule's and a job's name key Dagster's run history.
ALPHA_VANTAGE_SCHEDULE = "alpha_vantage_calendar"
AFTER_REPORT_SCHEDULE = "yahoo_after_report"
HISTORY_JOB = "yahoo_earnings_history_load"

#: STAGE 1 AND STAGE 2 IN ONE RUN, so a day's answer and its rows land together.
alpha_vantage_job = dg.define_asset_job(
    ALPHA_VANTAGE_SCHEDULE,
    selection=dg.AssetSelection.assets(raw_alpha_vantage_calendar, alpha_vantage_earnings),
    partitions_def=alpha_vantage_days,
    # One request and one write: seconds. Nothing contends for `alphavantage`.
    run_tags=SHORT_RUN,
)


@dg.schedule(
    name=ALPHA_VANTAGE_SCHEDULE,
    job=alpha_vantage_job,
    # 07:10 UTC, nasdaq's former slot: after the company lane has dated the night's reports and
    # before the SEC wave (11:00).
    cron_schedule="10 7 * * *",
    # RUNNING since its live run of 2026-12-22 (1,689 rows, 1,245 matched).
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="Alpha Vantage's three-month US calendar, once a day.",
)
def alpha_vantage_calendar(context: dg.ScheduleEvaluationContext) -> Sequence[dg.RunRequest]:
    """Today's partition. THE RUN KEY CARRIES THE DAY, so each tick launches once."""
    today = context.scheduled_execution_time.date().isoformat()
    return [dg.RunRequest(run_key=f"{ALPHA_VANTAGE_SCHEDULE}:{today}", partition_key=today)]


#: STAGE 1 AND STAGE 2 IN ONE RUN, at the company lane's priority: created at 03:20, ten minutes
#: before the lane's runs, it is first in line for `yfinance` among equals, and never ahead of the
#: short lanes (FX, indices), which must outrank everything.
after_report_job = dg.define_asset_job(
    AFTER_REPORT_SCHEDULE,
    selection=dg.AssetSelection.assets(raw_yahoo_after_report, yahoo_earnings_after_report),
    partitions_def=report_days,
    run_tags={**COMPANY_LANE, **COMPANY_RUN},
)


@dg.schedule(
    name=AFTER_REPORT_SCHEDULE,
    job=after_report_job,
    # 03:20 UTC: after the price night (00:00 to ~02:00) frees `yfinance`, before the company lane
    # (03:30). A US report after the close is ~6 hours old by then.
    cron_schedule="20 3 * * *",
    # RUNNING since its live run of 2026-12-22 (2026-12-21: 1 reporter asked, 1 answered).
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="The companies that reported yesterday, and any of the three days before it that "
    "no run completed.",
)
def yahoo_after_report(context: dg.ScheduleEvaluationContext) -> Sequence[dg.RunRequest]:
    """One run per day: yesterday, plus each earlier day in the lookback with no materialisation.

    A REFUSED DAY IS ASKED AGAIN, because a stopped run does not materialise its day (rule: a
    materialised partition claims every reporter was asked). THE RUN KEY CARRIES THE TICK, since
    Dagster launches a key once per schedule and a re-ask must be able to launch.
    """
    tick = context.scheduled_execution_time.date()
    done = context.instance.get_materialized_partitions(yahoo_earnings_after_report.key)
    days = [tick - timedelta(days=1)]
    for back in range(2, earnings_partitions.REPORT_LOOKBACK_DAYS + 2):
        day = tick - timedelta(days=back)
        if day.isoformat() >= earnings_partitions.REPORT_DAYS_START and day.isoformat() not in done:
            days.append(day)
    return [
        dg.RunRequest(
            run_key=f"{AFTER_REPORT_SCHEDULE}:{tick.isoformat()}:{day.isoformat()}",
            partition_key=day.isoformat(),
        )
        for day in sorted(days)
    ]


#: THE ONE-TIME LOAD: no schedule and no automation. An operator backfills the grid once, at
#: priority -1, so every scheduled `yfinance` run goes first.
history_job = dg.define_asset_job(
    HISTORY_JOB,
    selection=dg.AssetSelection.assets(raw_yahoo_earnings_history, yahoo_earnings_history),
    partitions_def=us_earnings_history,
    run_tags=COMPANY_RUN,
)

#: The US equities the one-time load covers.
US_EQUITIES = """
select security_id::text
  from market.security_current
 where security_type_code = 'equity' and country_iso2 = 'US'
 order by security_id
"""


@dg.sensor(
    target=raw_yahoo_earnings_history,
    minimum_interval_seconds=24 * 3600,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description="Each US equity the history grid lacks becomes a partition; nothing is requested.",
)
def us_earnings_history_keys(
    context: dg.SensorEvaluationContext, postgres: Postgres
) -> dg.SensorResult:
    """ADDS KEYS AND REQUESTS NOTHING. The load is one operator backfill over the grid; a company
    promoted later gains a key, and a backfill of the keys added since loads it."""
    with postgres.connect() as conn, conn.cursor() as cur:
        cur.execute(US_EQUITIES)
        wanted = [str(r[0]) for r in cur.fetchall()]
    existing = set(context.instance.get_dynamic_partitions(US_EARNINGS_HISTORY))
    add = [sid for sid in wanted if sid not in existing]
    context.log.info("%s US equities, %s new history keys", len(wanted), len(add))
    return dg.SensorResult(
        run_requests=[],
        dynamic_partitions_requests=[us_earnings_history.build_add_request(add)] if add else [],
    )
