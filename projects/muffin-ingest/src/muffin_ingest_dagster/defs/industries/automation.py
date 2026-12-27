"""The industries family's job and weekly schedule."""

import dagster as dg
from muffin_ingest.facets import industries

from muffin_ingest_dagster.defs.industries.core import security_wikidata_industry
from muffin_ingest_dagster.defs.industries.raw import raw_wikidata_industry
from muffin_ingest_dagster.lib.runtime import WIKIDATA_RUN

#: THE NAME IS STATE: the schedule's and the job's name key Dagster's run history.
WIKIDATA_SCHEDULE = "wikidata_industries"

#: Stage 1 and stage 2 in one run, so a bucket's answers and its labels land together.
wikidata_industries_job = dg.define_asset_job(
    WIKIDATA_SCHEDULE,
    selection=dg.AssetSelection.assets(raw_wikidata_industry, security_wikidata_industry),
    run_tags=WIKIDATA_RUN,
)


@dg.schedule(
    name=WIKIDATA_SCHEDULE,
    job=wikidata_industries_job,
    # Mondays 04:30 UTC, after the weekly registries (04:00), whose SEC numbers it asks by.
    cron_schedule="30 4 * * 1",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="One of thirteen buckets of companies a week, so each is asked every quarter.",
)
def wikidata_industries(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    """THE RUN KEY CARRIES THE DAY: Dagster launches a key once per schedule, and a bucket returns
    every thirteen weeks."""
    day = context.scheduled_execution_time.date()
    bucket = industries.bucket_for(day)
    return dg.RunRequest(run_key=f"{day.isoformat()}:{bucket}", partition_key=bucket)
