"""Pruning Dagster's event log keeps every partition's state and removes only what was replaced.

Each case drives real runs through a real (SQLite) instance and asks DAGSTER what it believes before
and after, because the last prune here deleted rows no count of ours missed and Dagster's own
partition status did.

`from __future__ import annotations` is left out on purpose: it breaks an asset's config parameter.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import dagster as dg
import pytest
import sqlalchemy as sa
from dagster._core.events import DagsterEventType
from dagster._core.storage.event_log.schema import AssetEventTagsTable, SqlEventLogStorageTable

import muffin_ingest_dagster.defs.platform.event_log as event_log

MATERIALIZED = DagsterEventType.ASSET_MATERIALIZATION
PLANNED = DagsterEventType.ASSET_MATERIALIZATION_PLANNED
FILERS = dg.StaticPartitionsDefinition(["a", "b", "c"])


class Visit(dg.Config):
    n: int = 0
    fail: bool = False


@dg.asset(partitions_def=FILERS)
def filer(context: dg.AssetExecutionContext, config: Visit) -> dg.MaterializeResult[None]:
    if config.fail:
        raise dg.Failure("the provider refused")
    return dg.MaterializeResult(metadata={"visit": config.n})


@dg.asset
def registry(config: Visit) -> dg.MaterializeResult[None]:
    return dg.MaterializeResult(metadata={"visit": config.n})


def _visit(instance: dg.DagsterInstance, n: int, partition: str | None, fail: bool = False) -> None:
    asset = filer if partition else registry
    dg.materialize(
        [asset],
        instance=instance,
        partition_key=partition,
        run_config={"ops": {asset.key.to_user_string(): {"config": {"n": n, "fail": fail}}}},
        raise_on_error=False,
    )


@pytest.fixture
def instance() -> Iterator[dg.DagsterInstance]:
    with dg.instance_for_test() as made:
        for n in range(3):
            for partition in ("a", "b", None):
                _visit(made, n, partition)
        # `c` was collected once and has failed since: its newest planned event has no
        # materialization after it, which is how Dagster knows the last attempt failed.
        _visit(made, 0, "c")
        _visit(made, 1, "c", fail=True)
        yield made


def _tags(instance: dg.DagsterInstance, newest: dict[str, int]) -> dict[str, dict[str, str]]:
    """The tags of each partition's newest event, where Dagster keeps its data versions."""
    tags = AssetEventTagsTable.c
    with instance.event_log_storage.index_connection() as conn:  # type: ignore[attr-defined]
        rows = conn.execute(
            sa.select(tags.event_id, tags.key, tags.value).where(tags.event_id.in_(newest.values()))
        ).all()
    return {
        partition: {row.key: row.value for row in rows if row.event_id == event_id}
        for partition, event_id in newest.items()
    }


def _state(instance: dg.DagsterInstance) -> dict[str, Any]:
    """What Dagster says about every partition, through the readers its UI and daemon use."""
    storage = instance.event_log_storage
    state: dict[str, Any] = {}
    for key in (filer.key, registry.key):
        newest = instance.get_latest_materialization_event(key)
        assert newest is not None and newest.asset_materialization is not None
        newest_ids = {
            kind.value: dict(storage.get_latest_storage_id_by_partition(key, kind))
            for kind in (MATERIALIZED, PLANNED)
        }
        state[key.to_user_string()] = {
            "held": instance.get_materialized_partitions(key),
            "newest": newest_ids,
            "attempts": dict(
                storage.get_latest_asset_partition_materialization_attempts_without_materializations(
                    key
                )
            ),
            "tags": _tags(instance, newest_ids[MATERIALIZED.value]),
            "last visit": newest.asset_materialization.metadata["visit"].value,
        }
    return state


def _count(instance: dg.DagsterInstance, kind: DagsterEventType) -> int:
    with instance.event_log_storage.index_connection() as conn:  # type: ignore[attr-defined]
        found = conn.execute(
            sa.select(sa.func.count()).where(
                SqlEventLogStorageTable.c.dagster_event_type == kind.value
            )
        ).scalar()
    return int(found)


def _age(instance: dg.DagsterInstance, days: int) -> None:
    """Every event so far happened `days` ago."""
    with instance.event_log_storage.index_connection() as conn:  # type: ignore[attr-defined]
        conn.execute(
            sa.update(SqlEventLogStorageTable).values(
                timestamp=datetime.now(UTC).replace(tzinfo=None) - timedelta(days=days)
            )
        )


def _prune(instance: dg.DagsterInstance, **config: Any) -> dict[str, Any]:
    result = dg.materialize(
        [event_log.dagster_event_log],
        instance=instance,
        run_config={"ops": {"dagster_event_log": {"config": config}}},
    )
    event = result.asset_materializations_for_node("dagster_event_log")[0]
    return {name: value.value for name, value in event.metadata.items()}


def test_every_partition_keeps_its_state_and_only_replaced_events_go(
    instance: dg.DagsterInstance,
) -> None:
    _age(instance, 30)
    before = _state(instance)
    assert before["filer"]["attempts"].keys() == {"c"}  # the control: a failed attempt is held
    assert before["filer"]["tags"].keys() == {"a", "b", "c"}
    assert all("dagster/data_version" in tags for tags in before["filer"]["tags"].values())
    assert before["filer"]["last visit"] == 0 and before["registry"]["last visit"] == 2

    counted = _prune(instance, dry_run=False)

    assert _state(instance) == before
    # Three visits each to a, b and the registry leave two replaced; `c` was planned twice.
    assert counted["superseded_materializations"] == 6
    assert counted["superseded_planned"] == 7
    assert counted["deleted"] == 13 and counted["finished"] is True
    assert _count(instance, MATERIALIZED) == 4 + 1  # one per partition, the registry's, and its own
    with instance.event_log_storage.index_connection() as conn:  # type: ignore[attr-defined]
        orphans = conn.execute(
            sa.select(sa.func.count())
            .select_from(AssetEventTagsTable)
            .where(
                AssetEventTagsTable.c.event_id.not_in(sa.select(SqlEventLogStorageTable.c.id)),
            )
        ).scalar()
    assert orphans == 0


def test_an_event_younger_than_the_window_is_kept_even_when_replaced(
    instance: dg.DagsterInstance,
) -> None:
    _age(instance, 30)
    _visit(instance, 9, "a")
    _visit(instance, 10, "a")
    counted = _prune(instance, dry_run=False, keep_days=14)
    # `a` loses its three old visits and keeps both new ones, though the first is replaced.
    assert counted["superseded_materializations"] == 3 + 2 + 2
    held = instance.fetch_materializations(
        dg.AssetRecordsFilter(asset_key=filer.key, asset_partitions=["a"]), limit=10
    ).records
    assert [r.asset_materialization.metadata["visit"].value for r in held] == [10, 9]  # type: ignore[union-attr]


def test_events_from_before_an_asset_was_partitioned_are_left_alone(
    instance: dg.DagsterInstance,
) -> None:
    for _ in range(2):
        instance.report_runless_asset_event(dg.AssetMaterialization(filer.key))
    _age(instance, 30)
    counted = _prune(instance, dry_run=False)
    assert counted["superseded_materializations"] == 6
    assert _count(instance, MATERIALIZED) == 4 + 2 + 1


def test_a_launch_by_hand_counts_and_deletes_nothing(instance: dg.DagsterInstance) -> None:
    _age(instance, 30)
    held = _count(instance, MATERIALIZED)
    counted = _prune(instance)
    assert counted["dry_run"] is True and counted["deleted"] == 0
    assert (counted["superseded_materializations"], counted["superseded_planned"]) == (6, 7)
    assert _count(instance, MATERIALIZED) == held + 1  # its own


def test_a_pass_that_runs_out_of_time_says_so_and_the_next_one_finishes(
    instance: dg.DagsterInstance, monkeypatch: pytest.MonkeyPatch
) -> None:
    _age(instance, 30)
    before = _state(instance)
    clock = iter(range(0, 100_000, 10))
    monkeypatch.setattr(f"{event_log.__name__}.monotonic", lambda: next(clock))
    first = _prune(instance, dry_run=False, max_seconds=5, batch=1)
    assert first["finished"] is False and first["deleted"] < 13
    monkeypatch.undo()
    second = _prune(instance, dry_run=False)
    assert second["finished"] is True
    assert first["deleted"] + second["deleted"] == 13
    assert _state(instance) == before


def test_a_partition_that_lost_its_newest_event_fails_the_run() -> None:
    key = filer.key
    event_log._refuse_a_lost_partition(key, MATERIALIZED, {"a": 5, None: 7}, {"a": 9, None: 7})
    with pytest.raises(RuntimeError, match="1 partition"):
        event_log._refuse_a_lost_partition(key, MATERIALIZED, {"a": 5, "b": 6}, {"a": 5})
    with pytest.raises(RuntimeError, match="1 partition"):
        event_log._refuse_a_lost_partition(key, MATERIALIZED, {"a": 5}, {"a": 4})


def test_only_the_schedule_deletes_and_it_ships_stopped() -> None:
    schedule = event_log.dagster_event_log_schedule
    assert schedule.default_status is dg.DefaultScheduleStatus.STOPPED
    assert event_log.EventLogRun().dry_run is True
    with dg.build_schedule_context() as context:
        requests = schedule.evaluate_tick(context).run_requests or []
    assert requests[0].run_config["ops"]["dagster_event_log"]["config"] == {"dry_run": False}
