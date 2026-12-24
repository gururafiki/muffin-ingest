"""Dagster's own event log, kept to the events something still reads.

Dagster OSS prunes no events, and this deployment writes one materialization and one planned event
for every partition of every run: ~200,000 events a day through December 2026, 90% of them
superseded by a later one for the same partition (measured 2026-12-23: 7.7 M of 8.5 M, in a 19 GB
database). The user decided on 2026-11-04 to build this when the 20 GB alert fired.

THE NEWEST EVENT PER (ASSET, PARTITION) IS NEVER DELETED, WHATEVER ITS AGE. `prune_dagster_storage`,
retired 2026-09-19, cut by age alone, and `get_materialized_partitions` reads these very rows, so it
was deleting the partition grid every sensor here walks. What counts as newest is asked of Dagster's
own reader (`get_latest_storage_id_by_partition`) rather than restated in SQL: what Dagster calls
current is exactly what is kept. Every status reader takes the newest event of a partition, and a
cursor read (`after_storage_id`) that would have met a deleted event still meets the newer one.

What is lost is history: an old run's page no longer lists the partitions it wrote, and a
partition's counters from before `keep_days` are gone unless they are its newest.
"""

from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from itertools import product
from time import monotonic
from typing import Any

import dagster as dg
import sqlalchemy as sa
from dagster import AssetExecutionContext
from dagster._core.events import DagsterEventType
from dagster._core.storage.event_log.schema import AssetEventTagsTable, SqlEventLogStorageTable
from dagster._core.storage.event_log.sql_event_log import SqlEventLogStorage
from pydantic import Field

from muffin_ingest_dagster.lib.runtime import EVENT_LOG_RUN

#: The two events written per partition per run. Everything else in the log is per step or per run.
SUPERSEDABLE = (
    DagsterEventType.ASSET_MATERIALIZATION,
    DagsterEventType.ASSET_MATERIALIZATION_PLANNED,
)

_EVENTS = SqlEventLogStorageTable.c
_TAGS = AssetEventTagsTable.c


class EventLogRun(dg.Config):
    """What one visit deletes. A launch by hand counts and deletes nothing unless told to."""

    dry_run: bool = Field(default=True, description="Count what would be deleted, delete nothing.")
    keep_days: int = Field(default=14, ge=0, description="Every event younger than this is kept.")
    max_seconds: int = Field(default=900, gt=0, description="Stop after this long; the rest waits.")
    batch: int = Field(default=5_000, gt=0, description="Events read, and deleted, at a time.")


def _first_id_since(storage: SqlEventLogStorage, moment: datetime) -> int:
    """The id of the first event at or after `moment` (naive UTC, as Dagster stores it).

    A search over the primary key, because the timestamp column has no index and ids are written in
    time order.
    """
    with storage.index_connection() as conn:
        low, high = conn.execute(sa.select(sa.func.min(_EVENTS.id), sa.func.max(_EVENTS.id))).one()
        if low is None:
            return 0
        high += 1
        while low < high:
            middle = (low + high) // 2
            stamp = conn.execute(
                sa.select(_EVENTS.timestamp)
                .where(_EVENTS.id >= middle)
                .order_by(_EVENTS.id)
                .limit(1)
            ).scalar()
            if stamp is None or stamp >= moment:
                high = middle
            else:
                low = middle + 1
    return int(low)


def _newest(
    storage: SqlEventLogStorage, key: dg.AssetKey, kind: DagsterEventType
) -> dict[str | None, int]:
    """Each partition's newest event id; `None` is the asset's own, for one without partitions.

    An asset holding both (one of 101 did on 2026-12-23, 204 events from before it was partitioned)
    keeps its partitionless events: no index finds them, and looking for them read a partitioned
    asset's whole history, 200 times a pass.
    """
    newest: dict[str | None, int] = {}
    newest.update(storage.get_latest_storage_id_by_partition(key, kind).items())
    if newest:
        return newest
    with storage.index_connection() as conn:
        whole = conn.execute(
            sa.select(sa.func.max(_EVENTS.id)).where(
                _EVENTS.asset_key == key.to_string(), _EVENTS.dagster_event_type == kind.value
            )
        ).scalar()
    return {} if whole is None else {None: int(whole)}


def _superseded(
    storage: SqlEventLogStorage,
    key: dg.AssetKey,
    kind: DagsterEventType,
    newest: Mapping[str | None, int],
    *,
    before: int,
    batch: int,
) -> Iterator[list[int]]:
    """Batches of event ids below `before` that a later event of the same partition replaced.

    WALKED IN THE ORDER OF DAGSTER'S PARTITION INDEX (asset, type, partition, id), which answers it
    without touching a row. Walked by id, each event was read from the table to learn its partition,
    and on production (a 12 GB table, 2026-12-23) a pass that only counted ran past 11 minutes.
    """
    partitioned = None not in newest
    where = [
        _EVENTS.asset_key == key.to_string(),
        _EVENTS.dagster_event_type == kind.value,
        _EVENTS.partition.is_not(None) if partitioned else _EVENTS.partition.is_(None),
    ]
    order = (_EVENTS.partition, _EVENTS.id) if partitioned else (_EVENTS.id,)
    after: tuple[Any, ...] | None = None
    while True:
        query = sa.select(_EVENTS.id, _EVENTS.partition).where(*where, _EVENTS.id < before)
        if after is not None:
            query = query.where(sa.tuple_(*order) > sa.tuple_(*after))
        with storage.index_connection() as conn:
            rows = conn.execute(query.order_by(*order).limit(batch)).all()
        if not rows:
            return
        last = rows[-1]
        after = (last.partition, last.id) if partitioned else (last.id,)
        # A partition Dagster names no newest event for is left alone: nothing replaced it.
        yield [row.id for row in rows if row.id < newest.get(row.partition, 0)]


def _delete(storage: SqlEventLogStorage, ids: list[int]) -> int:
    """Delete these events and their tags. Tags first: nothing in the schema ties them together, and
    Dagster's Postgres connection commits each statement, so an interrupted pass leaves an event
    without tags (it is superseded and goes next time), never a tag without its event."""
    with storage.index_connection() as conn:
        conn.execute(sa.delete(AssetEventTagsTable).where(_TAGS.event_id.in_(ids)))
        gone = conn.execute(sa.delete(SqlEventLogStorageTable).where(_EVENTS.id.in_(ids)))
        return int(gone.rowcount)


def _vacuum(storage: SqlEventLogStorage) -> None:
    """Make the deleted rows' space reusable now: autovacuum waits for a fifth of the table, and
    every status query here is an index-only scan, which needs the visibility map as well."""
    with storage.index_connection() as conn:
        if conn.dialect.name == "postgresql":
            conn.execute(sa.text("vacuum (analyze) event_logs"))
            conn.execute(sa.text("vacuum (analyze) asset_event_tags"))


def prune(
    keys: Iterable[dg.AssetKey], storage: SqlEventLogStorage, config: EventLogRun
) -> dict[str, Any]:
    """Delete what is superseded and older than the window, and prove no partition moved.

    A CONNECTION IS HELD FOR ONE BATCH, never across a call to Dagster's own readers: its SQLite
    storage allows one at a time and deadlocks on a second.
    """
    started = monotonic()
    moment = datetime.now(UTC).replace(tzinfo=None) - timedelta(days=config.keep_days)
    before = _first_id_since(storage, moment)
    counts = dict.fromkeys(SUPERSEDABLE, 0)
    finished = True
    for key, kind in product(sorted(keys, key=lambda k: k.to_user_string()), SUPERSEDABLE):
        if monotonic() - started > config.max_seconds:
            finished = False
            break
        newest = _newest(storage, key, kind)
        removed = 0
        for ids in _superseded(storage, key, kind, newest, before=before, batch=config.batch):
            if ids:
                removed += len(ids) if config.dry_run else _delete(storage, ids)
            if monotonic() - started > config.max_seconds:
                finished = False
                break
        counts[kind] += removed
        if removed and not config.dry_run:
            _refuse_a_lost_partition(key, kind, newest, _newest(storage, key, kind))
        if not finished:
            break
    deleted = 0 if config.dry_run else sum(counts.values())
    if deleted:
        _vacuum(storage)
    return {
        "dry_run": config.dry_run,
        "superseded_materializations": counts[DagsterEventType.ASSET_MATERIALIZATION],
        "superseded_planned": counts[DagsterEventType.ASSET_MATERIALIZATION_PLANNED],
        "deleted": deleted,
        "older_than": moment.isoformat(timespec="seconds"),
        "finished": finished,
        "seconds": round(monotonic() - started),
    }


def _refuse_a_lost_partition(
    key: dg.AssetKey,
    kind: DagsterEventType,
    before: Mapping[str | None, int],
    after: Mapping[str | None, int],
) -> None:
    """A partition's newest event may only have moved forward, by a run writing meanwhile."""
    lost = [p for p, event_id in before.items() if after.get(p, 0) < event_id]
    if lost:
        raise RuntimeError(
            f"pruning took the newest {kind.value} of {len(lost)} partition(s) of "
            f"{key.to_user_string()}, e.g. {lost[:3]}: stop the schedule. Last night's dump of "
            "the dagster database holds them; or report the partitions as materialized again"
        )


@dg.asset(
    group_name="platform",
    description="Dagster's event log without the events a later one replaced: the newest "
    "materialization and planned event of every partition are kept for ever, and everything "
    "younger than the window.",
    # NO POOL, like the heartbeat: it touches Dagster's database and none of the market tables, so
    # it must not hold the `sql` slot every lane's second stage waits for.
    kinds={"postgres"},
    # A daily schedule, so two days is one missed tick and part of the next.
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(days=2)),
)
def dagster_event_log(
    context: AssetExecutionContext, config: EventLogRun
) -> "dg.MaterializeResult[None]":
    storage = context.instance.event_log_storage
    if not isinstance(storage, SqlEventLogStorage):
        raise dg.Failure(f"{type(storage).__name__} is not a SQL event log")
    result = prune(context.instance.all_asset_keys(), storage, config)
    context.log.info("event log: %s", result)
    return dg.MaterializeResult(metadata=result)


#: CLEAR OF THE PRICE NIGHT, AND AFTER THE 03:00 DUMP, which loads the same Postgres and since
#: 2026-12-23 holds Dagster's database too: whatever a visit deletes is in the dump taken before it.
#: Running since the first pass was made by hand and its counts agreed (2026-12-24).
dagster_event_log_schedule = dg.ScheduleDefinition(
    name="dagster_event_log_daily",
    target=[dagster_event_log],
    cron_schedule="40 4 * * *",
    execution_timezone="UTC",
    run_config={"ops": {"dagster_event_log": {"config": {"dry_run": False}}}},
    default_status=dg.DefaultScheduleStatus.RUNNING,
    tags=EVENT_LOG_RUN,
)
