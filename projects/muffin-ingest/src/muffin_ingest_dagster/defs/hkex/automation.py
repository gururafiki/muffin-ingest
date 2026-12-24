"""Hong Kong's segment lane: its jobs, schedules and sensors.

ALL OF IT RUNS since 2026-12-24. The tiny subset read first (Tencent, CITIC and Xinyi Glass, every
report since 2007), then the history was fetched by an operator's backfill of stage 1 alone, on the
`hkex` pool. The due sensor asks for what is left in bounded waves, as EDINET's does (`plan_wave`).
"""

from collections.abc import Mapping, Sequence
from zoneinfo import ZoneInfo

import dagster as dg
from dagster._core.storage.dagster_run import NOT_FINISHED_STATUSES
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from muffin_ingest.facets import hkex as fh

from muffin_ingest_dagster.defs.hkex.core import hkex_filing, hkex_segment, security_hkex_filer
from muffin_ingest_dagster.defs.hkex.partitions import (
    HKEX_FILER_PARTITION,
    HKEX_FILERS_PER_RUN,
    hkex_filers,
    hkex_years,
)
from muffin_ingest_dagster.defs.hkex.raw import raw_hkex_filings, raw_hkex_report_list
from muffin_ingest_dagster.lib.priority import FLOOR_LANE
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import HKEX_RUN, SHORT_RUN

HONG_KONG = ZoneInfo("Asia/Hong_Kong")

#: THE NAMES ARE STATE: a job's name keys its run history, a sensor's its cursor and status.
HKEX_REGISTRY_JOB = "hkex_registry"
HKEX_LISTS_JOB = "hkex_report_lists"
HKEX_LISTS_REPLAY_JOB = "hkex_filings_replay"
HKEX_SEGMENTS_JOB = "hkex_segments"

#: One query and one upsert: the codes are the symbols' stems.
hkex_registry_job = dg.define_asset_job(
    HKEX_REGISTRY_JOB,
    selection=dg.AssetSelection.assets(security_hkex_filer),
    run_tags=SHORT_RUN,
)

#: A year's list and its filings in one run: stage 2 reads what stage 1 stored.
hkex_lists_job = dg.define_asset_job(
    HKEX_LISTS_JOB,
    selection=dg.AssetSelection.assets(raw_hkex_report_list, hkex_filing),
    run_tags=SHORT_RUN,
)

#: The stored lists filed again, for filers mapped since: no request.
hkex_replay_job = dg.define_asset_job(
    HKEX_LISTS_REPLAY_JOB,
    selection=dg.AssetSelection.assets(hkex_filing),
    run_tags=SHORT_RUN,
)

#: A filer's reports and their segments in one run: a report fetched is read before it ends.
hkex_segments_job = dg.define_asset_job(
    HKEX_SEGMENTS_JOB,
    selection=dg.AssetSelection.assets(raw_hkex_filings, hkex_segment),
    run_tags=HKEX_RUN,
)


@dg.schedule(
    job=hkex_registry_job,
    cron_schedule="10 8 * * 1",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="The HKEX registry, Mondays 08:10 UTC: the stock code of every Hong Kong equity.",
)
def hkex_registry(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(run_key=context.scheduled_execution_time.date().isoformat())


@dg.schedule(
    job=hkex_lists_job,
    cron_schedule="10 15 * * 1-5",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="This year's annual reports, weekdays 15:10 UTC (23:10 in Hong Kong).",
)
def hkex_report_list_daily(context: dg.ScheduleEvaluationContext) -> list[dg.RunRequest]:
    """The current year's list, one request. In January the year before's too: a report filed on its
    last evening is on that list, and the last run of December came before it."""
    today = context.scheduled_execution_time.astimezone(HONG_KONG).date()
    years = [today.year - 1, today.year] if today.month == 1 else [today.year]
    return [
        dg.RunRequest(run_key=f"{today.isoformat()}:{year}", partition_key=str(year))
        for year in years
    ]


@dg.sensor(
    job=hkex_replay_job,
    minimum_interval_seconds=6 * 3600,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description="A stock code a Hong Kong equity holds becomes an HKEX filer partition.",
)
def new_hkex_filers(context: dg.SensorEvaluationContext, postgres: Postgres) -> dg.SensorResult:
    """Keeps the grid in step with `security_filer`, and files the stored lists again when it grows:
    a company promoted today has reports back to 2007 on lists raw already holds. A key is never
    deleted (a company gone from the registry keeps its history)."""
    with postgres.connect() as conn:
        held = sorted(fh.filers(conn))
    existing = set(context.instance.get_dynamic_partitions(HKEX_FILER_PARTITION))
    new = [k for k in held if k not in existing]
    context.log.info("%s HKEX filers held, %s new", len(held), len(new))
    listed = context.instance.get_materialized_partitions(raw_hkex_report_list.key)
    years = [y for y in hkex_years.get_partition_keys() if y in listed]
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
        dynamic_partitions_requests=[hkex_filers.build_add_request(new)] if new else [],
        cursor=str(wave) if new else context.cursor,
    )


#: THE MOST REPORTS ONE TICK MAY SET IN MOTION AT ONCE. Hong Kong's December year ends file in the
#: last fortnight of April, and ours are ~300 of them. Above this the queue is a history.
MAX_DUE_PER_TICK = 400

#: History chunks one wave asks for above the cap. A chunk is ten filers and up to 300 MB of
#: reports, about ten minutes on the `hkex` pool and five reading, so a wave is about an hour.
HISTORY_CHUNKS_PER_WAVE = 5


def chunks_of(grid: Sequence[str], due: Sequence[str]) -> list[list[str]]:
    """The run-aligned chunks of the grid holding a filer with a report due. A scattered set would
    be one run per key; aligned chunks bound a tick by the grid's size."""
    position = {key: n for n, key in enumerate(grid)}
    width = HKEX_FILERS_PER_RUN
    found = sorted({position[k] // width for k in due if k in position})
    return [list(grid[c * width : (c + 1) * width]) for c in found]


def plan_wave(
    grid: Sequence[str], due: Mapping[str, fh.Due]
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
    job=hkex_segments_job,
    minimum_interval_seconds=1800,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description="HKEX filers with an annual report not read at the current parser version.",
)
def hkex_reports_due(
    context: dg.SensorEvaluationContext, postgres: Postgres
) -> dg.SensorResult | dg.SkipReason:
    """Requests the filer chunks holding a report to read, one wave at a time: the queue is
    `security_filing`'s own marks, and nothing is requested while a run of the job is queued or
    running."""
    unfinished = context.instance.get_runs(
        filters=dg.RunsFilter(job_name=HKEX_SEGMENTS_JOB, statuses=list(NOT_FINISHED_STATUSES)),
        limit=1,
    )
    if unfinished:
        return dg.SkipReason(f"run {unfinished[0].run_id[:8]} of the last wave has not finished")
    with postgres.connect() as conn:
        due = fh.due_by_filer(conn)
    if not due:
        return dg.SkipReason("no report is due")
    grid = context.instance.get_dynamic_partitions(HKEX_FILER_PARTITION)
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
                **HKEX_RUN,
                **tags,
            },
        )

    return dg.SensorResult(
        run_requests=[request(keys, {}) for keys in recent]
        + [request(keys, FLOOR_LANE) for keys in history],
        cursor=str(wave),
    )
