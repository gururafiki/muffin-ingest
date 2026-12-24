"""Hong Kong's segment lane, end to end through Dagster.

HKEXnews is faked at the provider (`hkex.report_list`, `hkex.report`), so the lane's own choice of
what to fetch runs and each test counts the requests a run made. The reader is faked at
`cn_child.read`: `en_note` has its own tests over real pages. The database is a fake that HOLDS
`security_filing` and its marks: a report a run reads stops being due.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import dagster as dg
import pytest
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
)
from muffin_ingest.facets import cn_child, segments
from muffin_ingest.facets import hkex as fh
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.facets.segment_note import NoteTable
from muffin_ingest.providers import hkex
from muffin_ingest.providers.documents import Document

from muffin_ingest_dagster.defs.hkex import automation, checks, core, raw
from muffin_ingest_dagster.defs.hkex.partitions import HKEX_FILER_PARTITION, hkex_years
from muffin_ingest_dagster.lib.io_managers import ParquetIOManager, RawStore
from muffin_ingest_dagster.lib.resources import Postgres

CITIC, TENCENT = "00267", "00700"
PDF = b"%PDF-1.7 fake"


def item(accession: str, codes: str, title: str, filed: str, kind: str = "PDF") -> dict[str, str]:
    """A row of a list as HKEXnews serves it."""
    folder = f"{accession[:4]}/{accession[4:8]}"
    return {
        "FILE_LINK": f"/listedco/listconews/sehk/{folder}/{accession}.pdf",
        "STOCK_CODE": codes,
        "TITLE": title,
        "DATE_TIME": f"{filed} 17:21",
        "FILE_TYPE": kind,
    }


def listing(*rows: dict[str, str], **changes: Any) -> bytes:
    return json.dumps(
        {"result": json.dumps(list(rows)), "recordCnt": len(rows), "hasNextRow": False, **changes}
    ).encode()


LISTS = {
    2025: listing(
        item("2025040801000", "00700<br/>80700", "Annual Report 2024", "08/04/2025"),
        item("2025042201000", "00267", "Annual Report 2024", "22/04/2025"),
    ),
    2026: listing(
        item("2026040901231", "00700<br/>80700", "ANNUAL REPORT 2025", "09/04/2026"),
        item("2026042301000", "00267", "Annual Report 2025", "23/04/2026"),
        # Not one of ours, not a whole report, and not one file: none is filed.
        item("2026042401000", "01697", "Annual Report 2025", "24/04/2026"),
        item("2026042501000", "00267", "SUPPLEMENTAL TO THE 2025 ANNUAL REPORT", "25/04/2026"),
        item("2026042601000", "00700", "Annual Report 2025", "26/04/2026", "MULTI-FILES"),
    ),
}


class Hkex:
    """Answers by request, and records each."""

    def __init__(self) -> None:
        self.lists: dict[int, bytes] = dict(LISTS)
        self.reports: dict[str, hkex.Answer | Exception] = {}
        self.calls: list[str] = []

    def report_list(self, year: int, timeout_s: float = 90.0) -> hkex.Answer:
        self.calls.append(f"list {year}")
        return hkex.Answer(_document(f"list {year}", self.lists[year]), 200)

    def report(self, path: str, *, max_bytes: int, timeout_s: float = 180.0) -> hkex.Answer:
        accession = path.rsplit("/", 1)[1].removesuffix(".pdf")
        self.calls.append(f"report {accession}")
        answer = self.reports.get(accession, hkex.Answer(_document(path, PDF), 200))
        if isinstance(answer, Exception):
            raise answer
        return answer


def _document(url: str, body: bytes) -> Document:
    return Document(url=url, body=body, content_type="text/html", fetched_at=datetime.now(UTC))


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> Hkex:
    fake = Hkex()
    monkeypatch.setattr(hkex, "report_list", fake.report_list)
    monkeypatch.setattr(hkex, "report", fake.report)
    return fake


ANSWER: dict[str, CnParseResult | cn_child.Unreadable] = {}


@pytest.fixture(autouse=True)
def reader(monkeypatch: pytest.MonkeyPatch) -> None:
    fact = segments.SegmentFact(
        axis="hkex:segments",
        member_code="hkex:VAS",
        metric_code="revenue",
        period_type="annual",
        period_start="2025-01-01",
        period_ending="2025-12-31",
        value=369_281e6,
        currency="CNY",
        parent_axis=None,
        parent_member=None,
        reconciled_to=751_766e6,
        partition_id=1,
    )
    table = NoteTable(0, "Segment information", [["", "VAS"]], "business", "read", 1e6)
    ANSWER["now"] = CnParseResult([fact], 194, "2025-12-31", "note", (table,))

    def read(body: bytes, *, english: cn_child.English | None = None, **_: object) -> object:
        assert body == PDF
        assert english is not None
        assert (english.prefix, english.axes) == ("hkex:", {"business": "hkex:segments"})
        # The day the exchange lists for the report, which its year end comes before.
        assert english.published in {r["filing_date"] for r in FILING_ROWS.values()}
        return ANSWER["now"]

    monkeypatch.setattr(cn_child, "read", read)


# --- the database --------------------------------------------------------------------------------

#: Module level: a resource's class attribute becomes a config field.
FILERS: dict[str, list[str]] = {}
FILING_ROWS: dict[tuple[str, str], dict[str, Any]] = {}
SECURITIES: list[tuple[str, str, bool]] = []
STATE: dict[str, Any] = {}
CALLS: list[tuple[str, Any]] = []


def _unread(row: dict[str, Any]) -> bool:
    mark = row.get("segments_parser_version")
    return row.get("segments_parsed_at") is None or (mark or 0) < STATE["version"]


class Cursor:
    def __init__(self) -> None:
        self.rows: list[tuple[Any, ...]] = []
        self.rowcount = 0

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, given: Sequence[Any] | Mapping[str, Any] = ()) -> None:
        text = " ".join(sql.split())
        params = [] if isinstance(given, Mapping) else list(given)
        CALLS.append((text, params))
        self.rows, self.rowcount = [], 0
        if text.startswith("select count(distinct f.accession_number) filter"):
            self.rows = [STATE["unread"]]
        elif "market.security_filer sf where sf.source_code" in text:
            asked = params[0]
            self.rows = [(c, ids) for c, ids in FILERS.items() if asked is None or c in asked]
        elif "security_provider_symbol p" in text:
            self.rows = list(SECURITIES)
        elif text.startswith("with released as"):
            self.rows = [(len(params[0]), 0, 0)]
        elif text.startswith("select distinct f.accession_number"):
            wanted = set(params[0])
            self.rows = sorted(
                {(r["accession_number"],) for r in FILING_ROWS.values()
                 if r["accession_number"] in wanted and not _unread(r)}
            )  # fmt: skip
        elif text.startswith("select sf.filer_id, count(distinct"):
            for code, ids in FILERS.items():
                rows = [r for (sid, _), r in FILING_ROWS.items() if sid in ids and _unread(r)]
                if rows:
                    recent = any(r.get("recent") for r in rows)
                    self.rows.append((code, len(rows), recent))
        elif "having bool_or" in text:
            sids, named = set(params[0]), set(params[1])
            by: dict[str, list[dict[str, Any]]] = {}
            for r in FILING_ROWS.values():
                if r["security_id"] in sids and r["report_type"] == fh.FORM:
                    by.setdefault(r["accession_number"], []).append(r)
            for acc, rows in by.items():
                unread = sorted(r["security_id"] for r in rows if _unread(r))
                if unread or acc in named:
                    filed = min(date.fromisoformat(r["filing_date"]) for r in rows)
                    holding = [r["security_id"] for r in rows]
                    self.rows.append((acc, filed, rows[0]["report_url"], unread or None, holding))
        elif "from market.segment_note_rule" in text and STATE["vocabulary"]:
            self.rows = [
                ("concept", "^Revenue$", "revenue"),
                ("heading", "segment", "business"),
                ("label", "^revenue$", "revenue"),
            ]
        elif text.startswith("select kind, axis from market.segment_axis"):
            self.rows = [("business", "hkex:segments")]
        elif "from market.segment_axis" in text:
            self.rows = [("hkex:segments", "business", 90, None)]
        elif "from market.xbrl_concept" in text:
            self.rows = [("revenue", "Revenues", 100, None, None)]
        elif "from market.segment_parser" in text:
            self.rows = [(STATE["version"],)]
        elif text.startswith("select code from market.currency"):
            self.rows = [("USD",), ("CNY",)]
        elif text.startswith("insert into market.security_filing"):
            columns = text[text.index("(") + 1 : text.index(")")].split(", ")
            for n in range(0, len(params), len(columns)):
                row = dict(zip(columns, params[n : n + len(columns)], strict=True))
                held = FILING_ROWS.setdefault(
                    (row["security_id"], row["accession_number"]),
                    {"segments_parsed_at": None, "segments_parser_version": None},
                )
                held.update(row)
                self.rowcount += 1
        elif text.startswith("update market.security_filing set report_date"):
            ending, accession, security_ids, _ = params
            for sid in security_ids:
                FILING_ROWS[(sid, accession)]["report_date"] = ending
        elif text.startswith("update market.security_filing"):
            at, version, accession, security_ids = params
            for sid in security_ids:
                row = FILING_ROWS[(sid, accession)]
                row["segments_parsed_at"], row["segments_parser_version"] = at, version

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None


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


@pytest.fixture(autouse=True)
def _clean() -> None:
    FILERS.clear()
    FILERS.update({CITIC: ["s-citic"], TENCENT: ["s-tencent"]})
    FILING_ROWS.clear()
    SECURITIES.clear()
    STATE.update(version=1, vocabulary=True, unread=(0, 0, 0))
    CALLS.clear()


def instance_with(*keys: str) -> dg.DagsterInstance:
    instance = dg.DagsterInstance.ephemeral()
    instance.add_dynamic_partitions(HKEX_FILER_PARTITION, list(keys))
    return instance


def run(
    tmp_path: Path,
    instance: dg.DagsterInstance,
    assets: Sequence[dg.AssetsDefinition],
    keys: Sequence[str],
    config: Mapping[str, Any] | None = None,
) -> dg.ExecuteInProcessResult:
    single = len(keys) == 1
    return dg.materialize(
        list(assets),
        instance=instance,
        partition_key=keys[0] if single else None,
        tags=None
        if single
        else {ASSET_PARTITION_RANGE_START_TAG: keys[0], ASSET_PARTITION_RANGE_END_TAG: keys[-1]},
        run_config={
            "ops": {assets[0].key.to_user_string(): {
                "config": {"pace_seconds": 0.0, **(config or {})}
            }}
        },
        resources={
            "postgres": FakePostgres(),
            "parquet_io": ParquetIOManager(str(tmp_path)),
            "raw_store": RawStore(base_path=str(tmp_path)),
        },
        raise_on_error=False,
    )  # fmt: skip


def lists(tmp_path: Path, instance: dg.DagsterInstance, *years: str) -> dg.ExecuteInProcessResult:
    return run(tmp_path, instance, [raw.raw_hkex_report_list, core.hkex_filing], years)


def reports(
    tmp_path: Path,
    instance: dg.DagsterInstance,
    *keys: str,
    config: Mapping[str, Any] | None = None,
) -> dg.ExecuteInProcessResult:
    return run(tmp_path, instance, [raw.raw_hkex_filings, core.hkex_segment], keys, config)


def meta(result: dg.ExecuteInProcessResult, key: str) -> dict[str, Any]:
    for event in result.get_asset_materialization_events():
        materialization = event.step_materialization_data.materialization
        if materialization.asset_key == dg.AssetKey(key):
            return {k: v.value for k, v in materialization.metadata.items()}
    raise AssertionError(f"{key} did not materialize")


def marked() -> set[str]:
    return {acc for (_, acc), r in FILING_ROWS.items() if not _unread(r)}


# --- the lists -----------------------------------------------------------------------------------


def test_a_year_s_list_files_only_our_filers_whole_annual_reports(
    tmp_path: Path, provider: Hkex
) -> None:
    result = lists(tmp_path, dg.DagsterInstance.ephemeral(), "2025", "2026")
    assert result.success
    assert provider.calls == ["list 2025", "list 2026"]
    assert set(FILING_ROWS) == {
        ("s-tencent", "2025040801000"), ("s-citic", "2025042201000"),
        ("s-tencent", "2026040901231"), ("s-citic", "2026042301000"),
    }  # fmt: skip
    data = meta(result, "hkex_filing")
    assert (data["reports_listed"], data["ours"]) == (7, 6)
    assert (data["multi_file"], data["not_an_annual_report"]) == (1, 1)


def test_a_list_cut_short_fails_the_run_and_files_nothing(tmp_path: Path, provider: Hkex) -> None:
    provider.lists[2026] = listing(
        item("2026040901231", "00700", "ANNUAL REPORT 2025", "09/04/2026"), recordCnt=2762
    )
    assert not lists(tmp_path, dg.DagsterInstance.ephemeral(), "2026").success
    assert not FILING_ROWS


def test_a_list_read_again_leaves_a_read_report_read(tmp_path: Path, provider: Hkex) -> None:
    instance = instance_with(TENCENT)
    assert lists(tmp_path, instance, "2026").success
    assert reports(tmp_path, instance, TENCENT).success
    assert lists(tmp_path, instance, "2026").success
    row = FILING_ROWS[("s-tencent", "2026040901231")]
    assert not _unread(row)
    assert row["report_date"] == "2025-12-31"


# --- the reports ---------------------------------------------------------------------------------


def test_a_first_visit_fetches_and_reads_every_report(tmp_path: Path, provider: Hkex) -> None:
    instance = instance_with(CITIC, TENCENT)
    assert lists(tmp_path, instance, "2025", "2026").success
    provider.calls.clear()
    result = reports(tmp_path, instance, CITIC, TENCENT)
    assert result.success
    # Newest first, a round across the filers at a time.
    assert provider.calls == [
        "report 2026042301000", "report 2026040901231",
        "report 2025042201000", "report 2025040801000",
    ]  # fmt: skip
    stage1 = meta(result, "raw_hkex_filings")
    assert stage1["report_outcomes"] == stage1["reports_named"] == stage1["report_answered"] == 4
    stage2 = meta(result, "hkex_segment")
    assert stage2["outcomes"] == stage2["filings"] == stage2["read"] == 4
    assert stage2["note_tables"] == 4
    assert len(marked()) == 4
    # The list states no year end; the report does.
    assert FILING_ROWS[("s-tencent", "2026040901231")]["report_date"] == "2025-12-31"


def test_a_second_visit_asks_nothing(tmp_path: Path, provider: Hkex) -> None:
    instance = instance_with(TENCENT)
    assert lists(tmp_path, instance, "2026").success
    assert reports(tmp_path, instance, TENCENT).success
    provider.calls.clear()
    assert reports(tmp_path, instance, TENCENT).success
    assert provider.calls == []


def test_a_new_parser_version_reads_what_raw_holds_and_fetches_nothing(
    tmp_path: Path, provider: Hkex
) -> None:
    instance = instance_with(TENCENT)
    assert lists(tmp_path, instance, "2026").success
    assert reports(tmp_path, instance, TENCENT).success
    provider.calls.clear()
    STATE["version"] = 2
    result = reports(tmp_path, instance, TENCENT)
    assert provider.calls == []
    assert meta(result, "raw_hkex_filings")["report_held_already"] == 1
    assert meta(result, "hkex_segment")["read"] == 1


def test_a_refusal_stops_the_run_and_marks_nothing_unfetched(
    tmp_path: Path, provider: Hkex
) -> None:
    provider.reports["2026040901231"] = hkex.HkexRefused("url", "HTTP 503")
    instance = instance_with(CITIC, TENCENT)
    assert lists(tmp_path, instance, "2025", "2026").success
    result = reports(tmp_path, instance, CITIC, TENCENT)
    stage1 = meta(result, "raw_hkex_filings")
    assert (stage1["report_answered"], stage1["report_refused"]) == (1, 1)
    assert stage1["report_unasked"] == 2
    assert stage1["report_outcomes"] == stage1["reports_named"] == 4
    assert marked() == {"2026042301000"}
    assert meta(result, "hkex_segment")["not_held"] == 3


def test_a_missing_or_oversized_report_is_settled(tmp_path: Path, provider: Hkex) -> None:
    provider.reports["2026040901231"] = hkex.Answer(_document("x", b"<html>"), 404)
    provider.reports["2026042301000"] = hkex.Answer(_document("x", b""), 200, too_large=True)
    instance = instance_with(CITIC, TENCENT)
    assert lists(tmp_path, instance, "2026").success
    stage2 = meta(reports(tmp_path, instance, CITIC, TENCENT), "hkex_segment")
    assert (stage2["no_report"], stage2["too_large"], stage2["read"]) == (1, 1, 0)
    assert marked() == {"2026040901231", "2026042301000"}


def test_a_report_no_child_can_read_is_marked_and_counted(tmp_path: Path, provider: Hkex) -> None:
    ANSWER["now"] = cn_child.Unreadable("died with signal 9")
    instance = instance_with(TENCENT)
    assert lists(tmp_path, instance, "2026").success
    stage2 = meta(reports(tmp_path, instance, TENCENT), "hkex_segment")
    assert (stage2["unreadable"], stage2["outcomes"]) == (1, 1)
    assert marked() == {"2026040901231"}


def test_without_its_vocabulary_nothing_is_read_or_marked(tmp_path: Path, provider: Hkex) -> None:
    # The image can roll before muffin-deployment seeds the rules.
    STATE["vocabulary"] = False
    instance = instance_with(TENCENT)
    assert lists(tmp_path, instance, "2026").success
    stage2 = meta(reports(tmp_path, instance, TENCENT), "hkex_segment")
    assert (stage2["not_held"], stage2["read"]) == (1, 0)
    assert marked() == set()


def test_the_byte_budget_ends_a_run_and_leaves_the_rest_due(tmp_path: Path, provider: Hkex) -> None:
    instance = instance_with(CITIC, TENCENT)
    assert lists(tmp_path, instance, "2025", "2026").success
    result = reports(tmp_path, instance, CITIC, TENCENT, config={"budget_bytes": len(PDF)})
    stage1 = meta(result, "raw_hkex_filings")
    assert (stage1["report_answered"], stage1["report_unasked"]) == (1, 3)
    assert len(marked()) == 1


def test_a_run_past_its_stop_time_leaves_every_report_due(
    tmp_path: Path, provider: Hkex, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(core, "stop_at", lambda context: 0.0)
    instance = instance_with(TENCENT)
    assert lists(tmp_path, instance, "2026").success
    stage2 = meta(reports(tmp_path, instance, TENCENT), "hkex_segment")
    assert stage2["unreached"] == stage2["filings"] == stage2["outcomes"] == 1
    assert marked() == set()


def test_a_named_report_is_fetched_again(tmp_path: Path, provider: Hkex) -> None:
    instance = instance_with(TENCENT)
    assert lists(tmp_path, instance, "2026").success
    assert reports(tmp_path, instance, TENCENT).success
    provider.calls.clear()
    again = {"reread": {TENCENT: ["2026040901231"]}}
    result = reports(tmp_path, instance, TENCENT, config=again)
    assert provider.calls == ["report 2026040901231"]
    assert meta(result, "hkex_segment")["read"] == 1


# --- the registry --------------------------------------------------------------------------------


def test_the_registry_leaves_a_company_another_regulator_splits() -> None:
    SECURITIES.extend([("s-tencent", TENCENT, False), ("s-hsbc", "00005", True)])
    result = dg.materialize([core.security_hkex_filer], resources={"postgres": FakePostgres()})
    assert result.success
    data = meta(result, "security_hkex_filer")
    assert (data["mapped"], data["another_regulator_s"], data["released"]) == (1, 1, 1)
    upserted = [p for t, p in CALLS if t.startswith("insert into market.security_filer")]
    assert upserted and "00005" not in upserted[0] and TENCENT in upserted[0]


# --- the sensors and the schedule ----------------------------------------------------------------


def due(**filers: tuple[int, bool]) -> dict[str, fh.Due]:
    return {code: fh.Due(n, recent) for code, (n, recent) in filers.items()}


def test_a_small_queue_is_asked_whole_and_a_history_in_waves() -> None:
    grid = [f"c{n:03d}" for n in range(200)]
    recent, history = automation.plan_wave(grid, due(c005=(3, False), c117=(2, True)))
    assert [chunk[0] for chunk in recent] == ["c000", "c110"]
    assert history == []
    # Over the cap: the chunk of a report filed lately, and a few of the history's.
    everything = {code: fh.Due(13, code == "c150") for code in grid}
    recent, history = automation.plan_wave(grid, everything)
    assert [chunk[0] for chunk in recent] == ["c150"]
    assert [chunk[0] for chunk in history] == ["c000", "c010", "c020", "c030", "c040"]


def test_a_new_filer_joins_the_grid_and_has_the_stored_lists_filed_again(
    tmp_path: Path, provider: Hkex
) -> None:
    instance = instance_with(CITIC)
    assert lists(tmp_path, instance, "2025", "2026").success
    with dg.build_sensor_context(instance=instance) as context:
        found = automation.new_hkex_filers(context, postgres=FakePostgres())
    assert isinstance(found, dg.SensorResult)
    assert found.dynamic_partitions_requests is not None
    assert list(found.dynamic_partitions_requests[0].partition_keys) == [TENCENT]
    assert found.run_requests is not None
    tags = found.run_requests[0].tags
    assert (tags[ASSET_PARTITION_RANGE_START_TAG], tags[ASSET_PARTITION_RANGE_END_TAG]) == (
        "2025",
        "2026",
    )


def test_the_due_sensor_asks_for_the_chunk_of_an_unread_report(
    tmp_path: Path, provider: Hkex
) -> None:
    instance = instance_with(CITIC, TENCENT)
    assert lists(tmp_path, instance, "2026").success
    with dg.build_sensor_context(instance=instance) as context:
        found = automation.hkex_reports_due(context, postgres=FakePostgres())
    assert isinstance(found, dg.SensorResult)
    assert found.run_requests is not None
    tags = found.run_requests[0].tags
    assert (tags[ASSET_PARTITION_RANGE_START_TAG], tags[ASSET_PARTITION_RANGE_END_TAG]) == (
        CITIC,
        TENCENT,
    )
    assert "dagster/max_runtime" in tags


def test_january_asks_for_the_year_before_too() -> None:
    def keys(day: datetime) -> list[str | None]:
        with dg.build_schedule_context(scheduled_execution_time=day) as context:
            asked = automation.hkex_report_list_daily(context)
        assert isinstance(asked, list)
        return [r.partition_key for r in asked]

    assert keys(datetime(2027, 1, 4, 15, 10, tzinfo=UTC)) == ["2026", "2027"]
    assert keys(datetime(2027, 3, 1, 15, 10, tzinfo=UTC)) == ["2027"]
    assert hkex_years.get_first_partition_key() == "2007"


# --- the check -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("unread", "passed"), [((0, 0, 0), True), ((3, 2, 0), False), ((0, 0, 1), False)]
)
def test_the_check_counts_reports_never_read_and_behind(
    unread: tuple[int, int, int], passed: bool
) -> None:
    STATE["unread"] = unread
    found = checks.every_hkex_report_was_read(postgres=FakePostgres())
    assert isinstance(found, dg.AssetCheckResult)
    assert found.passed is passed
