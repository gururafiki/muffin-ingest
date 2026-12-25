"""Companies held twice become one record: the Dagster side of `market.merge_duplicate_securities`.

Which pairs are one company, which record survives and what moves is SQL, tested against real
Postgres in muffin-deployment (`stack/supabase/tests/one-company-is-one-record.sql`). This side owns
the bound on one run, the commit, what the run reports, and the partition grids that list ids.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any, ClassVar

import dagster as dg
import pytest

from muffin_ingest_dagster.defs.prices.partitions import SECURITY_PARTITION
from muffin_ingest_dagster.defs.symbology import derived
from muffin_ingest_dagster.defs.symbology.checks import one_company_per_price_symbol
from muffin_ingest_dagster.defs.symbology.partitions import SYMBOLOGY_PARTITIONS
from muffin_ingest_dagster.lib.resources import Postgres

#: What the function answers for one pair, in the shape it answered on production (rolled back).
REPORT: dict[str, Any] = {
    "found": 3,
    "merged": [
        {
            "kept_id": "keep",
            "dropped_id": "drop",
            "kept_symbol": "WLN.PA",
            "dropped_symbol": "WWLNF",
            "name": "Worldline SA/France",
            "chosen_by": "the home line",
            "moved": {"fund_holding": 3},
            "already_held": {"security_statement": 17},
            "other_line": {"price_bar": 2619},
        }
    ],
}


class _Cursor:
    def __init__(self, db: type[FakePostgres]) -> None:
        self._db = db
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        text = " ".join(sql.split())
        self._db.executed.append((text, tuple(params)))
        if text.startswith("select market.merge_duplicate_securities"):
            self._rows = [(self._db.report,)]
        elif text == "select security_id::text from market.security":
            self._rows = [(sid,) for sid in self._db.held]
        elif "from market.symbol_security" in text:
            self._rows = list(self._db.shared)
        else:
            raise AssertionError(f"unexpected query: {text[:120]}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _Conn:
    def __init__(self, db: type[FakePostgres]) -> None:
        self._db = db

    def cursor(self) -> _Cursor:
        return _Cursor(self._db)

    def commit(self) -> None:
        self._db.executed.append(("commit", ()))


class FakePostgres(Postgres):
    executed: ClassVar[list[tuple[str, tuple[Any, ...]]]] = []
    report: ClassVar[dict[str, Any]] = {}
    held: ClassVar[list[str]] = []
    shared: ClassVar[list[tuple[str, str]]] = []

    @contextmanager
    def connect(self) -> Iterator[Any]:
        yield _Conn(type(self))


@pytest.fixture
def instance() -> Iterator[dg.DagsterInstance]:
    FakePostgres.executed = []
    FakePostgres.report = dict(REPORT)
    FakePostgres.held = ["keep", "other"]
    FakePostgres.shared = []
    with dg.instance_for_test() as inst:
        yield inst


def _run(instance: dg.DagsterInstance, *, raise_on_error: bool = True) -> dg.ExecuteInProcessResult:
    return dg.materialize(
        [derived.merged_security, one_company_per_price_symbol],
        resources={"postgres": FakePostgres()},
        instance=instance,
        raise_on_error=raise_on_error,
    )


def test_a_merge_is_bounded_committed_and_reported(instance: dg.DagsterInstance) -> None:
    result = _run(instance)
    assert FakePostgres.executed[0] == (
        "select market.merge_duplicate_securities(%s)",
        (derived.MERGE_LIMIT,),
    )
    assert FakePostgres.executed[1][0] == "commit", "the merge was never committed"
    event = result.asset_materializations_for_node("merged_security")[0]
    meta = {k: v.value for k, v in event.metadata.items()}
    assert (meta["found"], meta["merged"], meta["left_for_the_next_run"]) == (3, 1, 2)
    assert meta["pairs"] == "WWLNF into WLN.PA"


def test_a_merged_company_leaves_both_grids_and_nothing_else_does(
    instance: dg.DagsterInstance,
) -> None:
    instance.add_dynamic_partitions(SECURITY_PARTITION, ["keep", "drop", "other"])
    instance.add_dynamic_partitions(SYMBOLOGY_PARTITIONS, ["drop", "keep"])
    _run(instance)
    assert list(instance.get_dynamic_partitions(SECURITY_PARTITION)) == ["keep", "other"]
    assert list(instance.get_dynamic_partitions(SYMBOLOGY_PARTITIONS)) == ["keep"]


def test_a_short_read_of_the_universe_never_empties_a_grid(instance: dg.DagsterInstance) -> None:
    keys = [f"s{i:04}" for i in range(derived.MAX_RETIRED_KEYS + 1)]
    instance.add_dynamic_partitions(SECURITY_PARTITION, keys)
    FakePostgres.held = []
    result = _run(instance, raise_on_error=False)
    assert not result.success
    assert len(instance.get_dynamic_partitions(SECURITY_PARTITION)) == len(keys)


def test_two_companies_on_one_symbol_are_named(instance: dg.DagsterInstance) -> None:
    FakePostgres.shared = [("XOM", "Exxon Mobil Corp. / ExxonMobil Holdings Corp.")]
    check = _run(instance).get_asset_check_evaluations()[0]
    assert (check.passed, check.severity) == (False, dg.AssetCheckSeverity.WARN)
    assert "XOM" in str(check.metadata["first"].value)
