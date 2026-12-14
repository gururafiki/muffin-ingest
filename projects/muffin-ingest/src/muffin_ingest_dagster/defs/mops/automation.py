"""Taiwan's segment lane: its jobs, schedules and sensor.

THE FLOOR SHIPS STOPPED: the grid is drained first by an operator's paced backfill (FY2013 on,
~6,800 reports, ~1-1.5 days), and only then does a daily tick have only a floor's worth to ask.
The registry and the sensor run: they ask MOPS nothing.
"""

from datetime import date

import dagster as dg
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from muffin_ingest.facets import mops as fm

from muffin_ingest_dagster.defs.mops.core import mops_segment, security_mops_filer
from muffin_ingest_dagster.defs.mops.partitions import (
    MOPS_FILER_PARTITION,
    MOPS_FILERS_PER_RUN,
    mops_filers,
)
from muffin_ingest_dagster.defs.mops.raw import MOPS_FILINGS, raw_mops_filings
from muffin_ingest_dagster.defs.segments.automation import floor_chunks
from muffin_ingest_dagster.lib.priority import FLOOR_LANE
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import MOPS_RUN, SHORT_RUN

#: THE NAMES ARE STATE: a job's name keys its run history, a sensor's its cursor and status.
MOPS_REGISTRY_JOB = "mops_registry"
MOPS_SEGMENTS_JOB = "mops_segments"

#: One query and one upsert: the codes are the symbols' stems, and MOPS is asked nothing.
mops_registry_job = dg.define_asset_job(
    MOPS_REGISTRY_JOB,
    selection=dg.AssetSelection.assets(security_mops_filer),
    run_tags=SHORT_RUN,
)

#: A filer's list and reports, and their segments, in one run: stage 2 reads what raw holds, so a
#: report fetched is read before the run ends.
mops_segments_job = dg.define_asset_job(
    MOPS_SEGMENTS_JOB,
    selection=dg.AssetSelection.assets(raw_mops_filings, mops_segment),
    partitions_def=mops_filers,
    run_tags=MOPS_RUN,
)


@dg.schedule(
    job=mops_registry_job,
    cron_schedule="05 8 * * 1",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="The MOPS registry, Mondays 08:05 UTC: the company code of every Taiwanese equity.",
)
def mops_registry(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    day = context.scheduled_execution_time.date().isoformat()
    return dg.RunRequest(run_key=day)


@dg.sensor(
    minimum_interval_seconds=6 * 3600,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description="A company code a Taiwanese equity holds becomes a MOPS filer partition.",
)
def new_mops_filers(context: dg.SensorEvaluationContext, postgres: Postgres) -> dg.SensorResult:
    """Keeps the grid in step with `security_filer`. ADDS KEYS AND REQUESTS NOTHING; a key is never
    deleted (a company gone from the registry keeps its history)."""
    with postgres.connect() as conn, conn.cursor() as cur:
        cur.execute(
            "select distinct filer_id from market.security_filer where source_code = %s",
            (fm.REGULATOR,),
        )
        held = [str(r[0]) for r in cur.fetchall()]
    existing = set(context.instance.get_dynamic_partitions(MOPS_FILER_PARTITION))
    new = sorted(k for k in held if k not in existing)
    context.log.info("%s MOPS filers held, %s new", len(held), len(new))
    return dg.SensorResult(
        run_requests=[],
        dynamic_partitions_requests=[mops_filers.build_add_request(new)] if new else [],
    )


def floor_runs(grid: list[str], day: date, collected: set[str]) -> list[dg.RunRequest]:
    """THE DAY IS IN EVERY RUN KEY, so a chunk is asked again on its next floor day."""
    return [
        dg.RunRequest(
            run_key=f"{day.isoformat()}:{keys[0]}",
            tags={
                ASSET_PARTITION_RANGE_START_TAG: keys[0],
                ASSET_PARTITION_RANGE_END_TAG: keys[-1],
                **MOPS_RUN,
                **FLOOR_LANE,
            },
        )
        for keys in floor_chunks(grid, day, collected, MOPS_FILERS_PER_RUN)
    ]


@dg.schedule(
    job=mops_segments_job,
    cron_schedule="35 9 * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.STOPPED,
    description="MOPS filers on their 30-day floor, daily 09:35 UTC, outside the run windows.",
)
def mops_filers_floor(context: dg.ScheduleEvaluationContext) -> list[dg.RunRequest]:
    """A filer never collected is due on any day; the backlog of every filer is the operator's
    backfill. Stage 1 lists a filer only once its stored list is 29 days old, so a daily tick
    lists ~1/30 of the grid."""
    day = context.scheduled_execution_time.date()
    grid = list(context.instance.get_dynamic_partitions(MOPS_FILER_PARTITION))
    collected = set(context.instance.get_materialized_partitions(MOPS_FILINGS))
    return floor_runs(grid, day, collected)
