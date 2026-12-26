"""Brazil's segment lane: its jobs, schedules and sensors.

IT SHIPS STOPPED: a tiny subset is read live first, then its schedules and sensors are turned on
here. The due sensor asks for what is left in bounded waves, as EDINET's does (`plan_wave`).
"""

from collections.abc import Mapping, Sequence

import dagster as dg
from dagster._core.storage.dagster_run import NOT_FINISHED_STATUSES
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from muffin_ingest.facets import cvm as fc
from muffin_ingest.facets import hkex

from muffin_ingest_dagster.defs.cvm.core import cvm_filing, cvm_segment, security_cvm_filer
from muffin_ingest_dagster.defs.cvm.partitions import (
    CVM_FILER_PARTITION,
    CVM_FILERS_PER_RUN,
    cvm_filers,
    cvm_years,
)
from muffin_ingest_dagster.defs.cvm.raw import (
    raw_cvm_filings,
    raw_cvm_register,
    raw_cvm_report_index,
)
from muffin_ingest_dagster.lib.priority import FLOOR_LANE
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import CVM_RUN, SHORT_RUN

#: THE NAMES ARE STATE: a job's name keys its run history, a sensor's its cursor and status.
CVM_REGISTRY_JOB = "cvm_registry"
CVM_LISTS_JOB = "cvm_report_lists"
CVM_LISTS_REPLAY_JOB = "cvm_filings_replay"
CVM_SEGMENTS_JOB = "cvm_segments"

#: Three small files, one query and one upsert.
cvm_registry_job = dg.define_asset_job(
    CVM_REGISTRY_JOB,
    selection=dg.AssetSelection.assets(raw_cvm_register, security_cvm_filer),
    run_tags=SHORT_RUN,
)

#: A year's index and its filings in one run: stage 2 reads what stage 1 stored.
cvm_lists_job = dg.define_asset_job(
    CVM_LISTS_JOB,
    selection=dg.AssetSelection.assets(raw_cvm_report_index, cvm_filing),
    run_tags=SHORT_RUN,
)

#: The stored lists filed again, for filers mapped since: no request.
cvm_replay_job = dg.define_asset_job(
    CVM_LISTS_REPLAY_JOB,
    selection=dg.AssetSelection.assets(cvm_filing),
    run_tags=SHORT_RUN,
)

#: A filer's reports and their segments in one run: a report fetched is read before it ends.
cvm_segments_job = dg.define_asset_job(
    CVM_SEGMENTS_JOB,
    selection=dg.AssetSelection.assets(raw_cvm_filings, cvm_segment),
    run_tags=CVM_RUN,
)


@dg.schedule(
    job=cvm_registry_job,
    cron_schedule="20 8 * * 1",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.STOPPED,
    description="CVM's register, Mondays 08:20 UTC: the CVM code of every Brazilian equity.",
)
def cvm_registry(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(run_key=context.scheduled_execution_time.date().isoformat())


@dg.schedule(
    job=cvm_lists_job,
    cron_schedule="40 8 * * 1",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.STOPPED,
    description="The last two reference years' reports, Mondays 08:40 UTC.",
)
def cvm_report_lists_weekly(context: dg.ScheduleEvaluationContext) -> list[dg.RunRequest]:
    """The reports for the year before are filed from January on, and corrected all year; a few
    companies' years end within this one. CVM rewrites both files weekly. An older year's file
    changes only when a company corrects it long after, and is read again when the grid grows."""
    day = context.scheduled_execution_time.date()
    return [
        dg.RunRequest(run_key=f"{day.isoformat()}:{year}", partition_key=str(year))
        for year in (day.year - 1, day.year)
    ]


@dg.sensor(
    job=cvm_replay_job,
    minimum_interval_seconds=6 * 3600,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="A CVM code a Brazilian equity holds becomes a CVM filer partition.",
)
def new_cvm_filers(context: dg.SensorEvaluationContext, postgres: Postgres) -> dg.SensorResult:
    """Keeps the grid in step with `security_filer`, and files the stored indexes again when it
    grows: a company promoted today has reports back to 2010 on indexes raw already holds. A key is
    never
    deleted (a company gone from the registry keeps its history)."""
    with postgres.connect() as conn:
        held = sorted(fc.filers(conn))
    existing = set(context.instance.get_dynamic_partitions(CVM_FILER_PARTITION))
    new = [k for k in held if k not in existing]
    context.log.info("%s CVM filers held, %s new", len(held), len(new))
    listed = context.instance.get_materialized_partitions(raw_cvm_report_index.key)
    years = [y for y in cvm_years.get_partition_keys() if y in listed]
    wave = int(context.cursor or 0) + 1
    return dg.SensorResult(
        run_requests=[
            dg.RunRequest(
                run_key=f"{wave}",
                tags={
                    ASSET_PARTITION_RANGE_START_TAG: years[0],
                    ASSET_PARTITION_RANGE_END_TAG: years[-1],
                    **SHORT_RUN,
                },
            )
        ]
        if new and years
        else [],
        dynamic_partitions_requests=[cvm_filers.build_add_request(new)] if new else [],
        cursor=str(wave) if new else context.cursor,
    )


#: THE MOST REPORTS ONE TICK MAY SET IN MOTION AT ONCE. Ours file ~117 reports a year, most of them
#: in March, and correct some. Above this the queue is a history.
MAX_DUE_PER_TICK = 150

#: History chunks one wave asks for above the cap. A chunk is five filers and fifteen minutes of
#: requests on the `cvm` pool, so a wave is about an hour.
HISTORY_CHUNKS_PER_WAVE = 4


def chunks_of(grid: Sequence[str], due: Sequence[str]) -> list[list[str]]:
    """The run-aligned chunks of the grid holding a filer with a report due. A scattered set would
    be one run per key; aligned chunks bound a tick by the grid's size."""
    position = {key: n for n, key in enumerate(grid)}
    width = CVM_FILERS_PER_RUN
    found = sorted({position[k] // width for k in due if k in position})
    return [list(grid[c * width : (c + 1) * width]) for c in found]


def plan_wave(
    grid: Sequence[str], due: Mapping[str, hkex.Due]
) -> tuple[list[list[str]], list[list[str]]]:
    """(chunks at the lane's priority, chunks that yield): every chunk with something due while the
    queue is small; above the cap, those holding a report filed lately, and a few of the history's
    (`edinet.automation.plan_wave`, decided by the user on 2026-12-04)."""
    if sum(d.filings for d in due.values()) <= MAX_DUE_PER_TICK:
        return chunks_of(grid, list(due)), []
    recent = chunks_of(grid, [code for code, d in due.items() if d.recent])
    asked = {chunk[0] for chunk in recent}
    rest = [chunk for chunk in chunks_of(grid, list(due)) if chunk[0] not in asked]
    return recent, rest[:HISTORY_CHUNKS_PER_WAVE]


@dg.sensor(
    job=cvm_segments_job,
    minimum_interval_seconds=1800,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="CVM filers with an annual report not read at the current parser version.",
)
def cvm_reports_due(
    context: dg.SensorEvaluationContext, postgres: Postgres
) -> dg.SensorResult | dg.SkipReason:
    """Requests the filer chunks holding a report to read, one wave at a time: the queue is
    `security_filing`'s own marks, and nothing is requested while a run of the job is queued or
    running."""
    unfinished = context.instance.get_runs(
        filters=dg.RunsFilter(job_name=CVM_SEGMENTS_JOB, statuses=list(NOT_FINISHED_STATUSES)),
        limit=1,
    )
    if unfinished:
        return dg.SkipReason(f"run {unfinished[0].run_id[:8]} of the last wave has not finished")
    with postgres.connect() as conn:
        due = fc.due_by_filer(conn)
    if not due:
        return dg.SkipReason("no report is due")
    grid = context.instance.get_dynamic_partitions(CVM_FILER_PARTITION)
    recent, history = plan_wave(grid, due)
    if not recent and not history:
        return dg.SkipReason(f"{len(due)} filers are due and none is in the grid yet")
    wave = int(context.cursor or 0) + 1
    context.log.info(
        "wave %s: %s reports of %s filers due; %s recent chunks, %s history chunks",
        wave,
        sum(d.filings for d in due.values()),
        len(due),
        len(recent),
        len(history),
    )

    def request(keys: list[str], tags: Mapping[str, str]) -> dg.RunRequest:
        return dg.RunRequest(
            run_key=f"{wave}:{keys[0]}",
            tags={
                ASSET_PARTITION_RANGE_START_TAG: keys[0],
                ASSET_PARTITION_RANGE_END_TAG: keys[-1],
                **CVM_RUN,
                **tags,
            },
        )

    return dg.SensorResult(
        run_requests=[request(keys, {}) for keys in recent]
        + [request(keys, FLOOR_LANE) for keys in history],
        cursor=str(wave),
    )
