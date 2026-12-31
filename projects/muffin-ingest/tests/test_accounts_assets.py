"""The accounts family: yearly statements read from the reports the segment lanes hold.

The reports are REAL (Makita's, Samsung's of 2014, Reliance's of FY2024) and so is the reader. The
raw store and the database are fakes: the store holds documents a test sets, and the database
answers what a company has and records what is written.
"""

from __future__ import annotations

import gzip
import io
import json
import zipfile
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime
from typing import Any

import dagster as dg
import pytest
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from muffin_ingest.facets import filed_accounts, fx
from muffin_ingest.facets.filed_accounts import Filer, Way

from muffin_ingest_dagster.defs.accounts import checks, core
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.resources import Postgres
from tests import FIXTURES, loaded_defs

FETCHED = "2026-12-01T00:00:00+00:00"

#: partition -> the documents stage 1 holds for it.
HELD: dict[str, list[dict[str, Any]]] = {}
FILERS: dict[str, Filer] = {}
#: accession -> filing date, as the catalogue lists them.
FILED: dict[str, date] = {}
CALLS: list[tuple[str, list[Any]]] = []
#: A write whose parameters hold this raises.
BREAKS: list[str] = []


def _document(accession: str, document: str, body: bytes, outcome: str = "answered") -> Any:
    return {
        "accession": accession,
        "document": document,
        "outcome": outcome,
        "fetched_at": FETCHED,
        "body": body,
    }


class FakeRawStore(RawStore):
    def stored_rows_for(
        self, asset_key: dg.AssetKey, partition_key: str, columns: Sequence[str] | None = None
    ) -> Sequence[Mapping[str, Any]]:
        assert columns is not None and "body" not in columns, (
            "a filer's bodies are never read whole"
        )
        return [{c: r[c] for c in columns} for r in HELD.get(partition_key, [])]

    def stored_rows_where(
        self,
        asset_key: dg.AssetKey,
        partition_key: str,
        where: Mapping[str, Any],
        columns: Sequence[str] | None = None,
    ) -> Sequence[Mapping[str, Any]]:
        held = HELD.get(partition_key, [])
        return [r for r in held if all(r.get(c) == v for c, v in where.items())]


class Cursor:
    rowcount = 0

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        CALLS.append((" ".join(sql.split()), list(params)))
        if any(b in str(params) for b in BREAKS) and "insert into" in sql:
            raise RuntimeError("the write failed")
        self.rowcount = 1 if sql.lstrip().startswith(("insert", "delete", "update")) else 0

    def fetchall(self) -> list[tuple[Any, ...]]:
        return []

    def fetchone(self) -> tuple[Any, ...] | None:
        return None


class Conn:
    def cursor(self) -> Cursor:
        return Cursor()

    def commit(self) -> None:
        CALLS.append(("commit", []))

    def rollback(self) -> None:
        CALLS.append(("rollback", []))


class FakePostgres(Postgres):
    @contextmanager
    def connect(self) -> Iterator[Any]:
        yield Conn()


WAYS = {
    "edinet": [
        Way("revenue", 100, ("RevenueIFRSSummaryOfBusinessResults",)),
        Way("total_assets", 100, ("TotalAssetsIFRSSummaryOfBusinessResults",)),
    ],
    "dart": [Way("revenue", 100, ("Revenue",)), Way("total_assets", 100, ("Assets",))],
    "nse": [
        Way("revenue", 100, ("RevenueFromOperations",)),
        Way("total_assets", 100, ("Assets",)),
    ],
}


@pytest.fixture(autouse=True)
def _database(monkeypatch: pytest.MonkeyPatch) -> None:
    for held in (HELD, FILERS, FILED, CALLS, BREAKS):
        held.clear()
    answers: dict[str, Any] = {
        "filers": lambda conn, source, keys: {k: FILERS[k] for k in keys if k in FILERS},
        "ways": lambda conn, source: WAYS[source],
        "statements": lambda conn, source: {"revenue": "income", "total_assets": "balance"},
        "version": lambda conn, source: 3,
        "filed_on": lambda conn, source, sids: dict(FILED),
        "yahoo_stated": lambda conn, source, sids: {},
        "split_days": lambda conn, sids: [],
    }
    for name, answer in answers.items():
        monkeypatch.setattr(filed_accounts, name, answer)
    monkeypatch.setattr(fx, "known_currencies", lambda conn: {"JPY", "KRW", "INR"})


def _run(
    asset: dg.AssetsDefinition, *keys: str, tags: Mapping[str, str] | None = None
) -> dg.ExecuteInProcessResult:
    grid = asset.partitions_def
    assert isinstance(grid, dg.DynamicPartitionsDefinition) and grid.name
    with dg.instance_for_test() as instance:
        instance.add_dynamic_partitions(grid.name, list(keys))
        return dg.materialize(
            [asset],
            instance=instance,
            tags={
                ASSET_PARTITION_RANGE_START_TAG: keys[0],
                ASSET_PARTITION_RANGE_END_TAG: keys[-1],
                **(tags or {}),
            },
            resources={"postgres": FakePostgres(), "raw_store": FakeRawStore(base_path="/none")},
            raise_on_error=False,
        )


def _meta(result: dg.ExecuteInProcessResult) -> dict[str, Any]:
    event, *_ = result.get_asset_materialization_events()
    held = event.step_materialization_data.materialization.metadata
    meta: dict[str, Any] = {k: v.value for k, v in held.items()}
    assert sum(meta[o] for o in core.OUTCOMES) == meta["requested"], "every filer is counted once"
    return meta


def _written() -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for sql, params in CALLS:
        if sql.startswith("insert into market.security_statement"):
            columns = sql[sql.index("(") + 1 : sql.index(")")].split(", ")
            out += [
                dict(zip(columns, params[n : n + len(columns)], strict=True))
                for n in range(0, len(params), len(columns))
            ]
    return out


def _figures(line: str) -> dict[str, float]:
    held = [(r["period_ending"], json.loads(r["data"])) for r in _written()]
    return {end: data[line] for end, data in held if line in data}


def _marked() -> list[tuple[int, str]]:
    return [
        (params[0], params[3])
        for sql, params in CALLS
        if sql.startswith("update market.security_filer")
    ]


NSE = FIXTURES / "nse"
GROUP = _document(
    "group", "instance", (NSE / "INDAS_104634_1106038_22042024074704.xml").read_bytes()
)
OWN = _document("own", "instance", (NSE / "INDAS_104633_1106029_22042024074028.xml").read_bytes())
NEW = Filer(("s-in",), None, None)


def _archive() -> bytes:
    """Makita's report as EDINET's archive holds it."""
    body = gzip.decompress((FIXTURES / "edinet" / "edinet_makita-S100YH4M.xbrl.gz").read_bytes())
    held = io.BytesIO()
    with zipfile.ZipFile(held, "w") as archive:
        archive.writestr("XBRL/PublicDoc/jpcrp030000-asr-001_E02144-000_2026-03-31.xbrl", body)
    return held.getvalue()


# --- each country's reports are opened ------------------------------------------------------------


def test_a_japanese_company_s_five_years_are_written() -> None:
    HELD["E01484"] = [_document("S100YH4M", "archive", _archive())]
    FILERS["E01484"], FILED["S100YH4M"] = Filer(("s-jp",), None, None), date(2026, 6, 25)
    result = _run(core.edinet_statement, "E01484")
    assert result.success
    assert _figures("revenue")["2023-03-31"] == 764702e6
    assert len(_figures("revenue")) == 5
    assert {(r["source_code"], r["currency"]) for r in _written()} == {("edinet", "JPY")}
    assert _meta(result)["read"] == 1


def test_a_korean_company_s_years_are_the_group_s() -> None:
    body = (FIXTURES / "dart" / "samsung_20150331002915.zip").read_bytes()
    HELD["00126380"] = [_document("20150331002915", "instance", body)]
    FILERS["00126380"] = Filer(("s-kr",), None, None)
    FILED["20150331002915"] = date(2015, 3, 31)
    assert _run(core.dart_statement, "00126380").success
    assert _figures("revenue")["2014-12-31"] == 206205987e6


def test_a_broken_archive_costs_only_itself() -> None:
    body = (FIXTURES / "dart" / "samsung_20150331002915.zip").read_bytes()
    HELD["00126380"] = [_document("a", "instance", body), _document("b", "instance", b"PK broken")]
    FILERS["00126380"] = Filer(("s-kr",), None, None)
    FILED.update(a=date(2015, 3, 31), b=date(2016, 3, 31))
    result = _run(core.dart_statement, "00126380")
    assert len(_figures("revenue")) == 3
    assert _meta(result)["reports_without_figures"] == 1


def test_an_indian_company_s_two_files_are_one_year_of_the_group() -> None:
    HELD["RELIANCE"], FILERS["RELIANCE"] = [GROUP, OWN], NEW
    FILED.update(group=date(2024, 4, 22), own=date(2024, 4, 22))
    result = _run(core.nse_statement, "RELIANCE")
    assert _figures("total_assets") == {"2024-03-31": 17559860e6}
    assert _meta(result)["reports"] == 2


# --- what is not read -----------------------------------------------------------------------------


def test_a_year_india_s_list_names_a_group_result_for_is_not_the_company_s_own() -> None:
    listed = [{"toDate": "31-Mar-2024", "consolidated": "Consolidated", "xbrl": "-"}]
    HELD["RELIANCE"] = [OWN, _document("list", "filings", json.dumps(listed).encode())]
    FILERS["RELIANCE"], FILED["own"] = NEW, date(2024, 4, 22)
    result = _run(core.nse_statement, "RELIANCE")
    assert _written() == []
    assert _meta(result)["years_lacking_the_group"] == 1
    # And what an earlier reading wrote of it is taken back.
    assert len(_deleted()) == 1 and _marked() == [(3, "RELIANCE")]


def test_a_report_the_catalogue_no_longer_lists_is_not_read() -> None:
    HELD["RELIANCE"], FILERS["RELIANCE"] = [GROUP, OWN], NEW
    FILED["own"] = date(2024, 4, 22)
    result = _run(core.nse_statement, "RELIANCE")
    assert _figures("total_assets") == {"2024-03-31": 9596430e6}
    assert _meta(result)["reports_not_listed"] == 1


def test_a_filer_with_nothing_new_is_left_alone() -> None:
    HELD["RELIANCE"], FILED["group"] = [GROUP], date(2024, 4, 22)
    read_since = datetime(2026, 12, 2, tzinfo=UTC)
    FILERS["RELIANCE"] = Filer(("s-in",), 3, read_since)
    result = _run(core.nse_statement, "RELIANCE")
    assert _meta(result)["not_due"] == 1 and _written() == [] and _marked() == []
    FILERS["RELIANCE"] = Filer(("s-in",), 2, read_since)
    assert _meta(_run(core.nse_statement, "RELIANCE"))["read"] == 1


def test_a_refused_fetch_does_not_make_a_filer_due() -> None:
    refused = {**_document("next", "instance", b"", "refused"), "fetched_at": "2026-12-03T00:00:00"}
    HELD["RELIANCE"], FILED["group"] = [GROUP, {**refused}], date(2024, 4, 22)
    FILERS["RELIANCE"] = Filer(("s-in",), 3, datetime(2026, 12, 2, tzinfo=UTC))
    assert _meta(_run(core.nse_statement, "RELIANCE"))["not_due"] == 1


def _deleted() -> list[str]:
    return [sql for sql, _ in CALLS if sql.startswith("delete from market.security_statement")]


def test_a_filer_none_of_whose_reports_is_listed_stays_due_and_loses_nothing() -> None:
    HELD["RELIANCE"], FILERS["RELIANCE"] = [GROUP], NEW
    result = _run(core.nse_statement, "RELIANCE")
    assert _meta(result)["no_report"] == 1
    assert _deleted() == [] and _marked() == []


def test_a_filer_whose_reports_cannot_be_opened_loses_nothing_and_is_not_asked_for_ever() -> None:
    HELD["X"] = [_document("a", "instance", b"PK broken")]
    FILERS["X"], FILED["a"] = NEW, date(2024, 4, 22)
    _run(core.dart_statement, "X")
    assert _deleted() == [] and _marked() == [(3, "X")]


def test_a_filer_with_no_report_held_loses_nothing() -> None:
    """Its statements were read from reports this disk no longer has, or none was ever answered."""
    HELD["RELIANCE"] = [_document("group", "instance", b"", outcome="refused")]
    FILERS["RELIANCE"] = NEW
    result = _run(core.nse_statement, "GONE", "RELIANCE")
    meta = _meta(result)
    assert (meta["no_report"], meta["not_a_filer"]) == (1, 1)
    assert not [sql for sql, _ in CALLS if sql.startswith("delete")]


# --- the writes -----------------------------------------------------------------------------------


def test_what_a_reading_no_longer_gives_is_deleted_within_the_filer_s_own_source() -> None:
    HELD["RELIANCE"], FILED["group"] = [GROUP], date(2024, 4, 22)
    FILERS["RELIANCE"] = Filer(("s-1", "s-2"), None, None)
    result = _run(core.nse_statement, "RELIANCE")
    deletes = [p for sql, p in CALLS if sql.startswith("delete from market.security_statement")]
    assert [(p[0], p[1]) for p in deletes] == [("s-1", "nse"), ("s-2", "nse")]
    assert {r["security_id"] for r in _written()} == {"s-1", "s-2"}
    assert _meta(result)["rows"] == 4
    # The calendar and the labels follow in the same transaction, then the mark.
    order = [sql.split("(")[0] for sql, _ in CALLS]
    labelled = order.index("select market.label_fiscal_periods")
    marked = order.index(next(s for s in order if s.startswith("update market.security_filer")))
    assert labelled < marked < order.index("commit")
    assert _marked() == [(3, "RELIANCE")]


def test_one_filer_s_failure_leaves_the_others_and_itself_due() -> None:
    for key in ("BAD", "GOOD"):
        HELD[key] = [GROUP]
        FILERS[key] = Filer((f"s-{key}",), None, None)
    FILED["group"] = date(2024, 4, 22)
    BREAKS.append("s-BAD")
    result = _run(core.nse_statement, "BAD", "GOOD")
    assert result.success
    meta = _meta(result)
    assert (meta["failed"], meta["read"]) == (1, 1)
    assert "BAD: RuntimeError" in meta["errors"]
    assert _marked() == [(3, "GOOD")]
    assert ("rollback", []) in CALLS


def test_a_run_that_reads_nobody_because_every_filer_failed_fails() -> None:
    HELD["BAD"], FILERS["BAD"], FILED["group"] = [GROUP], NEW, date(2024, 4, 22)
    BREAKS.append("s-in")
    assert not _run(core.nse_statement, "BAD").success


def test_a_run_out_of_time_leaves_the_rest_due(monkeypatch: pytest.MonkeyPatch) -> None:
    HELD["RELIANCE"], FILERS["RELIANCE"], FILED["group"] = [GROUP], NEW, date(2024, 4, 22)
    monkeypatch.setattr(core, "stop_at", lambda context: 0.0)
    result = _run(core.nse_statement, "RELIANCE")
    assert _meta(result)["unreached"] == 1 and _marked() == []


# --- where it runs --------------------------------------------------------------------------------


@pytest.mark.parametrize("source", ["edinet", "dart", "nse"])
def test_the_accounts_are_read_in_the_run_that_fetches_the_reports(source: str) -> None:
    job = loaded_defs().resolve_job_def(f"{source}_segments")
    assert f"{source}_statement" in job.graph.node_dict


def test_new_accounts_are_derived_at_once() -> None:
    graph = loaded_defs().resolve_asset_graph()
    derived = graph.get(dg.AssetKey("derived_security_metrics")).parent_keys
    assert {dg.AssetKey(f"{s}_statement") for s in ("edinet", "dart", "nse")} <= derived


# --- the checks -----------------------------------------------------------------------------------


def _check(check: dg.AssetChecksDefinition) -> dg.AssetCheckResult:
    result = check(postgres=FakePostgres())
    assert isinstance(result, dg.AssetCheckResult)
    return result


def test_a_filer_whose_accounts_were_never_read_is_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(filed_accounts, "unread", lambda conn, days: {})
    assert _check(checks.every_filer_s_accounts_were_read).passed
    monkeypatch.setattr(filed_accounts, "unread", lambda conn, days: {"dart": 3})
    unread = _check(checks.every_filer_s_accounts_were_read)
    assert not unread.passed and unread.severity is dg.AssetCheckSeverity.ERROR


def test_a_country_whose_core_figures_leave_yahoo_s_is_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def found(same: int, of: int) -> dg.AssetCheckResult:
        answer = {("dart", "net_income"): (same, of), ("nse", "net_income"): (99, 100)}
        monkeypatch.setattr(filed_accounts, "agreement", lambda conn: answer)
        return _check(checks.filed_accounts_agree_with_yahoo)

    assert found(96, 100).passed
    assert not found(60, 100).passed
    # Too few to say.
    assert found(2, 10).passed
