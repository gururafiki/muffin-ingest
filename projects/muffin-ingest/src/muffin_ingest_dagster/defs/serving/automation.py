"""The served tables' hourly refresh and the business lines' daily comparison."""

import dagster as dg

from muffin_ingest_dagster.defs.serving.checks import the_business_lines_match_a_rebuild
from muffin_ingest_dagster.defs.serving.core import security_facets, security_segment_spine
from muffin_ingest_dagster.lib.priority import SERVING_LANE
from muffin_ingest_dagster.lib.runtime import SERVING_RUN

#: THE NAMES ARE STATE (`tests/test_definitions_snapshot.py`).
SERVING_JOB = "serving_tables"
REBUILD_JOB = "segment_spine_rebuild"

#: WITHOUT THE CHECK, which Dagster otherwise adds to every run of the asset: it reads the whole
#: table for minutes, and belongs to the daily job alone.
serving_tables_job = dg.define_asset_job(
    SERVING_JOB,
    selection=dg.AssetSelection.assets(security_segment_spine, security_facets).without_checks(),
    run_tags={**SERVING_RUN, **SERVING_LANE},
)

segment_spine_rebuild_job = dg.define_asset_job(
    REBUILD_JOB,
    selection=dg.AssetSelection.checks(the_business_lines_match_a_rebuild),
    run_tags=SERVING_RUN,
)


@dg.schedule(
    job=serving_tables_job,
    cron_schedule="16 * * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="The business lines of the companies that changed, and the screener, hourly.",
)
def serving_tables_hourly(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(run_key=context.scheduled_execution_time.isoformat())


@dg.schedule(
    job=segment_spine_rebuild_job,
    # AFTER THE SEC WAVE (11:00 to ~13:00) AND WELL BEFORE THE PRICE NIGHT: it reads every segment
    # figure for minutes.
    cron_schedule="40 14 * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="The business-lines table computed whole and compared, daily 14:40 UTC.",
)
def segment_spine_rebuild_daily(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(run_key=context.scheduled_execution_time.date().isoformat())
