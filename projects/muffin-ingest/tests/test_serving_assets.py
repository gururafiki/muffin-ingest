"""The served tables' refresh over a fake database."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import dagster as dg
import pytest

from muffin_ingest_dagster.defs.serving import automation, checks, core
from tests import loaded_defs


class Database:
    """Answers the three functions; `pages` is what each update takes and leaves."""

    def __init__(self) -> None:
        self.pages: list[tuple[int, int, int]] = [(0, 0, 0)]
        self.missed: list[str] = []
        self.rebuilt = 0
        self.log: list[str] = []


DB = Database()


class Cursor:
    def __init__(self) -> None:
        self.row: tuple[Any, ...] | None = None

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        if "update_segment_spine" in sql:
            assert tuple(params) == (core.COMPANIES_PER_UPDATE,)
            DB.log.append("update")
            self.row = DB.pages.pop(0) if len(DB.pages) > 1 else DB.pages[0]
        elif "rebuild_segment_spine" in sql:
            DB.log.append("rebuild")
            self.row = (DB.rebuilt, DB.missed)
        elif "refresh_facets" in sql:
            DB.log.append("facets")
            self.row = (28_000,)
        elif "statement_timeout" in sql:
            DB.log.append(f"timeout {params[0]}")
        else:
            raise AssertionError(sql)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.row


class Connection:
    def __enter__(self) -> Connection:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def cursor(self) -> Cursor:
        return Cursor()

    def commit(self) -> None:
        DB.log.append("commit")


class FakePostgres(dg.ConfigurableResource):  # type: ignore[type-arg]
    def connect(self) -> Connection:
        return Connection()


@pytest.fixture(autouse=True)
def fresh() -> None:
    global DB
    DB = Database()


def run(*, whole: bool = False) -> dg.ExecuteInProcessResult:
    assets: list[Any] = [core.security_segment_spine, core.security_facets]
    if whole:
        assets.append(checks.the_business_lines_match_a_rebuild)
    selection = (
        dg.AssetSelection.checks(checks.the_business_lines_match_a_rebuild) if whole else None
    )
    return dg.materialize(assets, resources={"postgres": FakePostgres()}, selection=selection)


def said(result: dg.ExecuteInProcessResult, asset: str) -> dict[str, Any]:
    made = result.asset_materializations_for_node(asset)[0].metadata
    return {name: value.value for name, value in made.items()}


def test_every_waiting_company_is_updated_one_transaction_a_page() -> None:
    DB.pages = [(200, 90, 130), (130, 11, 0)]
    result = run()
    assert said(result, "security_segment_spine") == {
        "companies": 330,
        "rows_changed": 101,
        "waiting": 0,
        "updates": 2,
    }
    first = DB.log.index("update")
    assert DB.log[first : first + 4] == ["update", "commit", "update", "commit"]
    assert said(result, "security_facets")["rows"] == 28_000


def test_companies_a_lane_is_writing_are_left_for_the_next_hour() -> None:
    """The database skips a company whose writer has not committed: asking again at once would spin
    until that lane ended."""
    DB.pages = [(3, 3, 2), (0, 0, 2)]
    assert said(run(), "security_segment_spine")["waiting"] == 2
    assert DB.log.count("update") == 2


def test_a_run_stops_asking_when_its_time_is_spent() -> None:
    DB.pages = [(200, 0, 5000), (200, 0, 4800), (200, 0, 4600)]
    postgres: Any = FakePostgres()
    assert core.update_segment_spine(postgres, seconds=-1.0)["waiting"] == 5000
    assert DB.log.count("update") == 1


@pytest.mark.parametrize(
    ("missed", "passed", "severity"),
    [
        ([], True, dg.AssetCheckSeverity.WARN),
        (["a"], False, dg.AssetCheckSeverity.WARN),
        ([str(n) for n in range(checks.MANY)], False, dg.AssetCheckSeverity.ERROR),
    ],
)
def test_the_daily_rebuild_names_what_the_updates_missed(
    missed: list[str], passed: bool, severity: dg.AssetCheckSeverity
) -> None:
    DB.pages, DB.missed, DB.rebuilt = [(7, 4, 0)], missed, 2 * len(missed)
    result = run(whole=True)
    evaluation = result.get_asset_check_evaluations()[0]
    assert evaluation.passed is passed
    if not passed:
        assert evaluation.severity is severity
    # UPDATED FIRST, or every company still waiting its turn would be read as one missed; and with
    # its own time, because the worker's 120 s a statement would end it.
    assert DB.log == ["update", "commit", f"timeout {checks.REBUILD_TIMEOUT}", "rebuild", "commit"]
    assert evaluation.metadata["companies_missed"].value == len(missed)


def test_the_hourly_run_does_not_carry_the_daily_comparison() -> None:
    """Dagster adds an asset's checks to every run that materialises it unless told not to, and
    this one reads the whole table for minutes."""
    graph = loaded_defs().resolve_job_def(automation.SERVING_JOB)
    steps = {node.name for node in graph.nodes}
    assert steps == {"security_segment_spine", "security_facets"}
    daily = loaded_defs().resolve_job_def(automation.REBUILD_JOB)
    assert len(list(daily.nodes)) == 1


def test_a_schedule_s_run_is_one_an_hour_and_one_a_day() -> None:
    keys = []
    for when in ("2026-12-27T13:16:00+00:00", "2026-12-27T14:16:00+00:00"):
        with dg.build_schedule_context(
            scheduled_execution_time=datetime.fromisoformat(when)
        ) as context:
            hourly = automation.serving_tables_hourly(context)
            daily = automation.segment_spine_rebuild_daily(context)
        assert isinstance(hourly, dg.RunRequest) and isinstance(daily, dg.RunRequest)
        keys.append((hourly.run_key, daily.run_key))
    assert keys[0][0] != keys[1][0]
    assert keys[0][1] == keys[1][1] == "2026-12-27"
