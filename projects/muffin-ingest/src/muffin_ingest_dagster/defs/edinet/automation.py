"""Japan's segment lane: its jobs, schedules and sensors.

Everything RUNS (2026-11-29): the lane was driven live on a tiny subset, the whole grid's ten years
were fetched and read at parser version 3, and the regulator is enabled in the same change
(muffin-deployment, `disclosure_source.enabled`).
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta

import dagster as dg
from dagster._core.storage.dagster_run import NOT_FINISHED_STATUSES
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from muffin_ingest.facets import edinet as fe

from muffin_ingest_dagster.defs.edinet.checks import (
    every_edinet_report_was_read,
    tagged_business_splits_agree,
)
from muffin_ingest_dagster.defs.edinet.core import (
    edinet_document,
    edinet_segment,
    security_edinet_filer,
)
from muffin_ingest_dagster.defs.edinet.partitions import (
    EDINET_FILER_PARTITION,
    EDINET_FILERS_PER_RUN,
    edinet_filers,
)
from muffin_ingest_dagster.defs.edinet.raw import (
    TOKYO,
    raw_edinet_code_list,
    raw_edinet_days,
    raw_edinet_filings,
)
from muffin_ingest_dagster.lib.priority import FLOOR_LANE
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import EDINET_RUN, SHORT_RUN

#: THE NAMES ARE STATE: a job's name keys its run history, a sensor's its cursor and status.
EDINET_REGISTRY_JOB = "edinet_registry"
EDINET_DAYS_JOB = "edinet_days"
EDINET_SEGMENTS_JOB = "edinet_segments"
EDINET_READ_CHECK_JOB = "edinet_read_check"
DAILY_SCHEDULE = "edinet_daily"

#: One 576 KB download and one upsert, then the catalogue filed for every mapped filer.
edinet_registry_job = dg.define_asset_job(
    EDINET_REGISTRY_JOB,
    selection=dg.AssetSelection.assets(raw_edinet_code_list, security_edinet_filer),
    run_tags=SHORT_RUN,
)

#: Days' lists and their catalogue in one run: stage 2 reads what stage 1 stored.
edinet_days_job = dg.define_asset_job(
    EDINET_DAYS_JOB,
    selection=dg.AssetSelection.assets(raw_edinet_days, edinet_document),
    run_tags=EDINET_RUN,
)

#: The accounts the same archives state (`defs/accounts`), named by key because that family imports
#: this one.
EDINET_STATEMENT = dg.AssetKey("edinet_statement")

#: A filer's archives, their segments and its accounts in one run: an archive fetched is read before
#: it ends.
edinet_segments_job = dg.define_asset_job(
    EDINET_SEGMENTS_JOB,
    selection=dg.AssetSelection.assets(raw_edinet_filings, edinet_segment, EDINET_STATEMENT),
    run_tags=EDINET_RUN,
)

#: THE READ CHECK ALONE, so it is evaluated whether or not the due sensor launched anything. As a
#: check on `edinet_segment` it otherwise ran only when the sensor's runs materialised that asset,
#: and from 2026-11-30 to 12-04 the sensor launched nothing (a history over the cap), so the check
#: last evaluated while the stranded reports were under its threshold and stayed green.
#: The tagged-split check rides along: a seventh of the grid's newest archives, 32 s (2026-12-06).
edinet_read_check_job = dg.define_asset_job(
    EDINET_READ_CHECK_JOB,
    selection=dg.AssetSelection.checks(every_edinet_report_was_read, tagged_business_splits_agree),
    run_tags=SHORT_RUN,
)


@dg.schedule(
    job=edinet_read_check_job,
    cron_schedule="10 16 * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="Japan's read check and tagged-split check, daily 16:10 UTC.",
)
def edinet_read_check_daily(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(run_key=context.scheduled_execution_time.date().isoformat())


@dg.schedule(
    job=edinet_registry_job,
    cron_schedule="35 8 * * 1",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="EDINET's code list, Mondays 08:35 UTC: the EDINET code of every Japanese equity.",
)
def edinet_code_list(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(run_key=context.scheduled_execution_time.date().isoformat())


#: The days a nightly run asks: the newest ten, so a list fetched while documents still landed, or
#: before a withdrawal, is asked again until it settles (`raw.SETTLE_DAYS`).
LOOKBACK_DAYS = 10


@dg.schedule(
    job=edinet_days_job,
    name=DAILY_SCHEDULE,
    cron_schedule="40 15 * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description=(
        "EDINET's lists for the last ten days in Tokyo, daily 15:40 UTC (00:40 in Tokyo, the day "
        "after), outside the run windows."
    ),
)
def edinet_daily(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    """THE TICK'S DATE IS IN THE RUN KEY, so a range is asked again every night."""
    tokyo_today = context.scheduled_execution_time.astimezone(TOKYO).date()
    last = tokyo_today - timedelta(days=1)
    first = last - timedelta(days=LOOKBACK_DAYS - 1)
    return dg.RunRequest(
        run_key=f"{tokyo_today.isoformat()}:{first.isoformat()}",
        tags={
            ASSET_PARTITION_RANGE_START_TAG: first.isoformat(),
            ASSET_PARTITION_RANGE_END_TAG: last.isoformat(),
            **EDINET_RUN,
        },
    )


@dg.sensor(
    minimum_interval_seconds=6 * 3600,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description="An EDINET code a Japanese equity holds becomes an EDINET filer partition.",
)
def new_edinet_filers(context: dg.SensorEvaluationContext, postgres: Postgres) -> dg.SensorResult:
    """Keeps the grid in step with `security_filer`. ADDS KEYS AND REQUESTS NOTHING; a key is never
    deleted (a company gone from the code list keeps its history)."""
    with postgres.connect() as conn, conn.cursor() as cur:
        cur.execute(
            "select distinct filer_id from market.security_filer where source_code = %s",
            (fe.SOURCE,),
        )
        held = [str(r[0]) for r in cur.fetchall()]
    existing = set(context.instance.get_dynamic_partitions(EDINET_FILER_PARTITION))
    new = sorted(k for k in held if k not in existing)
    context.log.info("%s EDINET filers held, %s new", len(held), len(new))
    return dg.SensorResult(
        run_requests=[],
        dynamic_partitions_requests=[edinet_filers.build_add_request(new)] if new else [],
    )


#: THE MOST REPORTS ONE TICK MAY SET IN MOTION AT ONCE. Annual reports cluster in late June (154 on
#: 2026-06-18 alone), so a day's mapped share is a few hundred. Above this the queue is a history,
#: which is drained in bounded waves (`plan_wave`).
MAX_DUE_PER_TICK = 1_000

#: History chunks one wave asks for above the cap, besides every chunk holding a recent report.
#: A chunk is ten filers and a history ~9 reports a filer, ~90 archives at 3.6-8 s: about ten
#: minutes on the `edinet` pool, so a wave is under an hour. The weekly registry maps a Monday's
#: promotions (297 filers, 2,060 reports on 2026-11-30, ~23 chunks), which drain within a day; a
#: parser-version bump re-reads held archives at about a minute a chunk.
HISTORY_CHUNKS_PER_WAVE = 5


@dataclass(frozen=True)
class Wave:
    """One tick's requests: chunks holding a recent report, and history chunks, which yield."""

    recent: list[list[str]]
    history: list[list[str]]


def chunks_due(grid: Sequence[str], due: Iterable[str]) -> list[list[str]]:
    """The `EDINET_FILERS_PER_RUN`-aligned chunks of the grid that hold a filer with a report due.
    A scattered set would be one run per key; aligned chunks bound a tick by the grid's size."""
    position = {key: n for n, key in enumerate(grid)}
    found = sorted({position[k] // EDINET_FILERS_PER_RUN for k in due if k in position})
    width = EDINET_FILERS_PER_RUN
    return [list(grid[c * width : (c + 1) * width]) for c in found]


def plan_wave(
    grid: Sequence[str],
    due: Mapping[str, fe.Due],
    cap: int = MAX_DUE_PER_TICK,
    history_chunks: int = HISTORY_CHUNKS_PER_WAVE,
) -> Wave:
    """Which chunks a tick asks for.

    AT OR UNDER THE CAP, every chunk holding a due report, as one wave.

    ABOVE IT, every chunk holding a report filed in the last `fe.RECENT_DAYS`, so a large history
    never delays a new annual report, plus the first `history_chunks` other chunks in grid order.
    A HISTORY DRAINS BY ITSELF: decided by the user on 2026-12-04, after the 11-30 registry's
    2,060 reports sat unread for four days behind a rule that left a history to an operator, while
    the weekly promotions make one every Monday.
    """
    reports = sum(d.filings for d in due.values())
    if reports <= cap:
        return Wave(recent=chunks_due(grid, due), history=[])
    recent = chunks_due(grid, [code for code, d in due.items() if d.recent])
    asked = {chunk[0] for chunk in recent}
    rest = [chunk for chunk in chunks_due(grid, due) if chunk[0] not in asked]
    return Wave(recent=recent, history=rest[:history_chunks])


@dg.sensor(
    job=edinet_segments_job,
    minimum_interval_seconds=1800,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description="EDINET filers with an annual report not read at the current parser version.",
)
def edinet_reports_due(
    context: dg.SensorEvaluationContext, postgres: Postgres
) -> dg.SensorResult | dg.SkipReason:
    """Requests the filer chunks holding a report to read, one wave at a time, as
    `sec_instances_due` does: the queue is `security_filing`'s own marks, and nothing is requested
    while a run of the job is queued or running.

    ABOVE `MAX_DUE_PER_TICK` A HISTORY IS DRAINED IN BOUNDED WAVES (`plan_wave`): the recent
    reports at the lane's own priority, and `HISTORY_CHUNKS_PER_WAVE` history chunks at the
    floor's (`FLOOR_LANE`), which yields to every scheduled lane.
    """
    unfinished = context.instance.get_runs(
        filters=dg.RunsFilter(job_name=EDINET_SEGMENTS_JOB, statuses=list(NOT_FINISHED_STATUSES)),
        limit=1,
    )
    if unfinished:
        return dg.SkipReason(f"run {unfinished[0].run_id[:8]} of the last wave has not finished")
    with postgres.connect() as conn:
        due = fe.due_by_filer(conn)
    if not due:
        return dg.SkipReason("no report is due")
    grid = context.instance.get_dynamic_partitions(EDINET_FILER_PARTITION)
    plan = plan_wave(grid, due)
    if not plan.recent and not plan.history:
        return dg.SkipReason(f"{len(due)} filers are due and none is in the grid yet")
    wave = int(context.cursor or 0) + 1
    reports = sum(d.filings for d in due.values())
    context.log.info(
        "wave %s: %s reports of %s filers due; %s recent chunks, %s history chunks",
        wave,
        reports,
        len(due),
        len(plan.recent),
        len(plan.history),
    )

    def request(keys: list[str], tags: Mapping[str, str]) -> dg.RunRequest:
        return dg.RunRequest(
            run_key=f"{wave}:{keys[0]}",
            tags={
                ASSET_PARTITION_RANGE_START_TAG: keys[0],
                ASSET_PARTITION_RANGE_END_TAG: keys[-1],
                **EDINET_RUN,
                **tags,
            },
        )

    return dg.SensorResult(
        run_requests=[request(keys, {}) for keys in plan.recent]
        + [request(keys, FLOOR_LANE) for keys in plan.history],
        cursor=str(wave),
    )
