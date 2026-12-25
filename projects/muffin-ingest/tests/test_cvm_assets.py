"""Brazil's segment lane, end to end through Dagster.

CVM is faked at the provider (`cvm.yearly`, `cvm.report`), so the lane's own choice of what to
fetch runs and each test counts the requests a run made. The reader is faked at `cn_child.read`: `br_note`
has its own tests over real pages. The database is a fake that HOLDS `security_filing` and its marks:
a report a run reads stops being due.
"""

from __future__ import annotations

import io
import zipfile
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
from muffin_ingest.facets import cn_child, hkex, segments
from muffin_ingest.facets import cvm as fc
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.facets.segment_note import NoteTable
from muffin_ingest.providers import cvm
from muffin_ingest.providers.documents import Document

from muffin_ingest_dagster.defs.cvm import automation, checks, core, raw
from muffin_ingest_dagster.defs.cvm.partitions import CVM_FILER_PARTITION, cvm_years
from muffin_ingest_dagster.lib.io_managers import ParquetIOManager, RawStore
from muffin_ingest_dagster.lib.resources import Postgres

CSN, WEG = "004030", "005410"
FILING = b"PK\x03\x04 a filing"
PAGE = b"<html>Erro</html>"


def zipped(**tables: list[str]) -> bytes:
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w") as archive:
        for name, lines in tables.items():
            archive.writestr(f"{name}.csv", "\n".join(lines).encode("latin-1"))
    return body.getvalue()


def index(year: int, *rows: tuple[str, str, int, str]) -> bytes:
    """A DFP index: (document, CVM code, version, the day it was received)."""
    head = "CNPJ_CIA;DT_REFER;VERSAO;DENOM_CIA;CD_CVM;CATEG_DOC;ID_DOC;DT_RECEB;LINK_DOC"
    lines = [f"1;{year}-12-31;{v};X;{code};DFP;{doc};{day};http://x" for doc, code, v, day in rows]
    return zipped(**{f"dfp_cia_aberta_{year}": [head, *lines]})


def register(year: int, *rows: tuple[str, str]) -> bytes:
    """An FCA register: (CVM code, ticker)."""
    companies = ["CNPJ_Companhia;Codigo_CVM", *(f"c{code};{code}" for code, _ in rows)]
    papers = ["CNPJ_Companhia;Codigo_Negociacao", *(f"c{code};{ticker}" for code, ticker in rows)]
    return zipped(
        **{
            f"fca_cia_aberta_geral_{year}": companies,
            f"fca_cia_aberta_valor_mobiliario_{year}": papers,
        }
    )


INDEXES = {
    2024: index(2024, ("140001", CSN, 1, "2025-03-12"), ("140002", WEG, 1, "2025-02-26")),
    2025: index(
        2025,
        ("155288", CSN, 1, "2026-03-11"),
        ("154872", WEG, 1, "2026-02-25"),
        # Not one of ours.
        ("150000", "099999", 1, "2026-02-25"),
    ),
}


class Cvm:
    """Answers by request, and records each."""

    def __init__(self) -> None:
        self.indexes: dict[int, bytes] = dict(INDEXES)
        self.registers: dict[int, bytes] = {}
        self.reports: dict[str, list[cvm.Answer | Exception]] = {}
        self.calls: list[str] = []

    def yearly(self, form: str, year: int, timeout_s: float = 120.0) -> cvm.Answer:
        self.calls.append(f"{form} {year}")
        body = (self.indexes if form == "DFP" else self.registers).get(year)
        return cvm.Answer(_document(f"{form} {year}", body or b""), 200 if body else 404)

    def report(self, document_id: str, *, max_bytes: int, timeout_s: float = 300.0) -> cvm.Answer:
        self.calls.append(document_id)
        queued = self.reports.get(document_id)
        answer = queued.pop(0) if queued else cvm.Answer(_document(document_id, FILING), 200)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _document(url: str, body: bytes) -> Document:
    return Document(url=url, body=body, content_type="x/y", fetched_at=datetime.now(UTC))


def error_page() -> cvm.CvmNotReady:
    return cvm.CvmNotReady(cvm.Answer(_document("x", PAGE), 200))


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> Cvm:
    fake = Cvm()
    monkeypatch.setattr(cvm, "yearly", fake.yearly)
    monkeypatch.setattr(cvm, "report", fake.report)
    return fake


ANSWER: dict[str, CnParseResult | cn_child.Unreadable] = {}


@pytest.fixture(autouse=True)
def reader(monkeypatch: pytest.MonkeyPatch) -> None:
    fact = segments.SegmentFact(
        axis="cvm:segments",
        member_code="cvm:Energia",
        metric_code="revenue",
        period_type="annual",
        period_start="2025-01-01",
        period_ending="2025-12-31",
        value=6_583_353e3,
        currency="BRL",
        parent_axis=None,
        parent_member=None,
        reconciled_to=59_714_219e3,
        partition_id=1,
    )
    table = NoteTable(0, "Segmentos", [["", "Energia"]], "business", "read", 1e3)
    ANSWER["now"] = CnParseResult([fact], 34, "2025-12-31", "note", (table,))

    def read(body: bytes, *, english: cn_child.English | None = None, **_: object) -> object:
        assert body == FILING
        assert english == cn_child.English("cvm:", {"business": "cvm:segments"}, dfp=True)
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
        elif "from market.filer_ticker" in text:
            self.rows = [("CSNA3", CSN)]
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
                if r["security_id"] in sids and r["report_type"] == fc.FORM:
                    by.setdefault(r["accession_number"], []).append(r)
            for acc, rows in by.items():
                unread = sorted(r["security_id"] for r in rows if _unread(r))
                if unread or acc in named:
                    ending = date.fromisoformat(rows[0]["report_date"])
                    filed = date.fromisoformat(rows[0]["filing_date"])
                    holding = [r["security_id"] for r in rows]
                    self.rows.append((acc, ending, filed, unread or None, holding))
        elif "from market.segment_note_rule" in text and STATE["vocabulary"]:
            self.rows = [
                ("concept", "^Revenue$", "revenue"),
                ("heading", "segment", "business"),
                ("label", "^revenue$", "revenue"),
            ]
        elif text.startswith("select kind, axis from market.segment_axis"):
            self.rows = [("business", "cvm:segments")]
        elif "from market.segment_axis" in text:
            self.rows = [("cvm:segments", "business", 90, None)]
        elif "from market.xbrl_concept" in text:
            self.rows = [("revenue", "Revenues", 100, None, None)]
        elif "from market.segment_parser" in text:
            self.rows = [(STATE["version"],)]
        elif text.startswith("select code from market.currency"):
            self.rows = [("USD",), ("BRL",)]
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
    FILERS.update({CSN: ["s-csn"], WEG: ["s-weg"]})
    FILING_ROWS.clear()
    SECURITIES.clear()
    STATE.update(version=1, vocabulary=True, unread=(0, 0, 0))
    CALLS.clear()


def instance_with(*keys: str) -> dg.DagsterInstance:
    instance = dg.DagsterInstance.ephemeral()
    instance.add_dynamic_partitions(CVM_FILER_PARTITION, list(keys))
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
    return run(tmp_path, instance, [raw.raw_cvm_report_index, core.cvm_filing], years)


def reports(
    tmp_path: Path,
    instance: dg.DagsterInstance,
    *keys: str,
    config: Mapping[str, Any] | None = None,
) -> dg.ExecuteInProcessResult:
    return run(tmp_path, instance, [raw.raw_cvm_filings, core.cvm_segment], keys, config)


def meta(result: dg.ExecuteInProcessResult, key: str) -> dict[str, Any]:
    for event in result.get_asset_materialization_events():
        materialization = event.step_materialization_data.materialization
        if materialization.asset_key == dg.AssetKey(key):
            return {k: v.value for k, v in materialization.metadata.items()}
    raise AssertionError(f"{key} did not materialize")


def marked() -> set[str]:
    return {acc for (_, acc), r in FILING_ROWS.items() if not _unread(r)}


# --- the lists -----------------------------------------------------------------------------------


def test_a_year_s_index_files_our_filers_reports(tmp_path: Path, provider: Cvm) -> None:
    result = lists(tmp_path, dg.DagsterInstance.ephemeral(), "2024", "2025")
    assert result.success
    assert provider.calls == ["DFP 2024", "DFP 2025"]
    assert set(FILING_ROWS) == {
        ("s-csn", "140001"), ("s-weg", "140002"), ("s-csn", "155288"), ("s-weg", "154872"),
    }  # fmt: skip
    # THE INDEX STATES THE YEAR END, so the row has it before the report is read.
    assert FILING_ROWS[("s-weg", "154872")]["report_date"] == "2025-12-31"
    data = meta(result, "cvm_filing")
    assert (data["reports_listed"], data["ours"]) == (5, 4)


def test_a_year_with_no_file_yet_is_an_absence(tmp_path: Path, provider: Cvm) -> None:
    result = lists(tmp_path, dg.DagsterInstance.ephemeral(), "2026")
    assert result.success
    assert meta(result, "raw_cvm_report_index")["absent"] == 1
    assert meta(result, "cvm_filing")["years_not_held"] == 1


def test_an_index_read_again_leaves_a_read_report_read(tmp_path: Path, provider: Cvm) -> None:
    instance = instance_with(WEG)
    assert lists(tmp_path, instance, "2025").success
    assert reports(tmp_path, instance, WEG).success
    # A corrected version is a report of its own, and due.
    provider.indexes[2025] = index(
        2025, ("154872", WEG, 1, "2026-02-25"), ("160000", WEG, 2, "2026-06-01")
    )
    assert lists(tmp_path, instance, "2025").success
    assert not _unread(FILING_ROWS[("s-weg", "154872")])
    assert _unread(FILING_ROWS[("s-weg", "160000")])


# --- the reports ---------------------------------------------------------------------------------


def test_a_first_visit_fetches_and_reads_every_report(tmp_path: Path, provider: Cvm) -> None:
    instance = instance_with(CSN, WEG)
    assert lists(tmp_path, instance, "2024", "2025").success
    provider.calls.clear()
    result = reports(tmp_path, instance, CSN, WEG)
    assert result.success
    # Newest first, a round across the filers at a time.
    assert provider.calls == ["155288", "154872", "140001", "140002"]
    stage1 = meta(result, "raw_cvm_filings")
    assert stage1["report_outcomes"] == stage1["reports_named"] == stage1["report_answered"] == 4
    stage2 = meta(result, "cvm_segment")
    assert stage2["outcomes"] == stage2["filings"] == stage2["read"] == 4
    assert len(marked()) == 4


def test_a_second_visit_asks_nothing_and_a_new_parser_version_reads_again(
    tmp_path: Path, provider: Cvm
) -> None:
    instance = instance_with(WEG)
    assert lists(tmp_path, instance, "2025").success
    assert reports(tmp_path, instance, WEG).success
    provider.calls.clear()
    assert reports(tmp_path, instance, WEG).success
    STATE["version"] = 2
    result = reports(tmp_path, instance, WEG)
    assert provider.calls == []
    assert meta(result, "raw_cvm_filings")["report_held_already"] == 1
    assert meta(result, "cvm_segment")["read"] == 1


def test_an_error_page_is_asked_past(tmp_path: Path, provider: Cvm) -> None:
    provider.reports["154872"] = [error_page(), error_page()]
    instance = instance_with(WEG)
    assert lists(tmp_path, instance, "2025").success
    stage1 = meta(reports(tmp_path, instance, WEG), "raw_cvm_filings")
    assert provider.calls[1:] == ["154872"] * 3
    assert (stage1["report_answered"], stage1["error_pages"]) == (1, 2)
    assert marked() == {"154872"}


def test_a_report_never_served_is_absent_only_beside_one_that_was(
    tmp_path: Path, provider: Cvm
) -> None:
    provider.reports["155288"] = [error_page() for _ in range(4)]
    instance = instance_with(CSN, WEG)
    assert lists(tmp_path, instance, "2025").success
    result = reports(tmp_path, instance, CSN, WEG)
    stage1 = meta(result, "raw_cvm_filings")
    assert (stage1["report_absent"], stage1["report_answered"]) == (1, 1)
    assert stage1["report_outcomes"] == stage1["reports_named"] == 2
    assert meta(result, "cvm_segment")["no_report"] == 1
    assert marked() == {"155288", "154872"}


def test_a_report_never_served_with_nothing_after_it_stays_due(
    tmp_path: Path, provider: Cvm
) -> None:
    # The host may have gone down between the two: nothing says the report is what is missing.
    provider.reports["154872"] = [error_page() for _ in range(4)]
    instance = instance_with(CSN, WEG)
    assert lists(tmp_path, instance, "2025").success
    result = reports(tmp_path, instance, CSN, WEG)
    stage1 = meta(result, "raw_cvm_filings")
    assert (stage1["report_not_ready"], stage1["report_absent"]) == (1, 0)
    assert stage1["report_outcomes"] == stage1["reports_named"] == 2
    assert marked() == {"155288"}


def test_a_host_that_serves_nothing_is_given_up_on(tmp_path: Path, provider: Cvm) -> None:
    for document in ("155288", "154872"):
        provider.reports[document] = [cvm.CvmTransport("timed out")]
    instance = instance_with(CSN, WEG)
    assert lists(tmp_path, instance, "2024", "2025").success
    result = reports(tmp_path, instance, CSN, WEG, config={"give_up_after": 2})
    stage1 = meta(result, "raw_cvm_filings")
    assert (stage1["report_transport"], stage1["report_unasked"]) == (2, 2)
    assert marked() == set()


def test_a_refusal_stops_the_run_and_marks_nothing_unfetched(tmp_path: Path, provider: Cvm) -> None:
    provider.reports["154872"] = [cvm.CvmRefused("url", "HTTP 403")]
    instance = instance_with(CSN, WEG)
    assert lists(tmp_path, instance, "2024", "2025").success
    stage1 = meta(reports(tmp_path, instance, CSN, WEG), "raw_cvm_filings")
    assert (stage1["report_answered"], stage1["report_refused"]) == (1, 1)
    assert stage1["report_unasked"] == 2
    assert marked() == {"155288"}


def test_the_byte_budget_ends_a_run_and_leaves_the_rest_due(tmp_path: Path, provider: Cvm) -> None:
    instance = instance_with(CSN, WEG)
    assert lists(tmp_path, instance, "2024", "2025").success
    result = reports(tmp_path, instance, CSN, WEG, config={"budget_bytes": len(FILING)})
    stage1 = meta(result, "raw_cvm_filings")
    assert (stage1["report_answered"], stage1["report_unasked"]) == (1, 3)
    assert len(marked()) == 1


def test_a_report_no_child_can_read_is_marked_and_counted(tmp_path: Path, provider: Cvm) -> None:
    ANSWER["now"] = cn_child.Unreadable("died with signal 9")
    instance = instance_with(WEG)
    assert lists(tmp_path, instance, "2025").success
    stage2 = meta(reports(tmp_path, instance, WEG), "cvm_segment")
    assert (stage2["unreadable"], stage2["outcomes"]) == (1, 1)
    assert marked() == {"154872"}


def test_without_its_vocabulary_nothing_is_read_or_marked(tmp_path: Path, provider: Cvm) -> None:
    # The image can roll before muffin-deployment seeds the rules.
    STATE["vocabulary"] = False
    instance = instance_with(WEG)
    assert lists(tmp_path, instance, "2025").success
    stage2 = meta(reports(tmp_path, instance, WEG), "cvm_segment")
    assert (stage2["not_held"], stage2["read"]) == (1, 0)
    assert marked() == set()


def test_a_named_report_is_fetched_again(tmp_path: Path, provider: Cvm) -> None:
    instance = instance_with(WEG)
    assert lists(tmp_path, instance, "2025").success
    assert reports(tmp_path, instance, WEG).success
    provider.calls.clear()
    result = reports(tmp_path, instance, WEG, config={"reread": {WEG: ["154872"]}})
    assert provider.calls == ["154872"]
    assert meta(result, "cvm_segment")["read"] == 1


# --- the registry --------------------------------------------------------------------------------


def test_the_registry_names_a_company_by_ticker_and_leaves_another_regulator_s(
    tmp_path: Path, provider: Cvm
) -> None:
    this_year = datetime.now(UTC).year
    # This year's register is not out yet: the two before it name the companies.
    provider.registers = {this_year - 1: register(this_year - 1, (WEG, "WEGE3"))}
    SECURITIES.extend(
        [
            ("s-weg", "WEGE3", False),
            ("s-csn", "CSNA3", False),
            ("s-vale", "VALE3", True),
            ("s-fund", "HGLG11", False),
        ]
    )
    result = dg.materialize(
        [raw.raw_cvm_register, core.security_cvm_filer],
        run_config={"ops": {"raw_cvm_register": {"config": {"pace_seconds": 0.0}}}},
        resources={"postgres": FakePostgres(), "parquet_io": ParquetIOManager(str(tmp_path))},
    )
    assert result.success
    data = meta(result, "security_cvm_filer")
    assert (data["registers"], data["mapped"], data["another_regulator_s"]) == (1, 2, 1)
    assert (data["not_in_the_register"], data["unnamed"]) == (1, "HGLG11")
    upserted = [p for t, p in CALLS if t.startswith("insert into market.security_filer")]
    assert upserted and {WEG, CSN} <= set(upserted[0])


# --- the sensors and the schedules ---------------------------------------------------------------


def due(**filers: tuple[int, bool]) -> dict[str, hkex.Due]:
    return {code: hkex.Due(n, recent) for code, (n, recent) in filers.items()}


def test_a_small_queue_is_asked_whole_and_a_history_in_waves() -> None:
    grid = [f"c{n:03d}" for n in range(120)]
    recent, history = automation.plan_wave(grid, due(c003=(3, False), c117=(2, True)))
    assert [chunk[0] for chunk in recent] == ["c000", "c115"]
    assert history == []
    everything = {code: hkex.Due(13, code == "c050") for code in grid}
    recent, history = automation.plan_wave(grid, everything)
    assert [chunk[0] for chunk in recent] == ["c050"]
    assert [chunk[0] for chunk in history] == ["c000", "c005", "c010", "c015"]


def test_a_new_filer_joins_the_grid_and_has_the_stored_indexes_filed_again(
    tmp_path: Path, provider: Cvm
) -> None:
    instance = instance_with(CSN)
    assert lists(tmp_path, instance, "2024", "2025").success
    with dg.build_sensor_context(instance=instance) as context:
        found = automation.new_cvm_filers(context, postgres=FakePostgres())
    assert isinstance(found, dg.SensorResult)
    assert found.dynamic_partitions_requests is not None
    assert list(found.dynamic_partitions_requests[0].partition_keys) == [WEG]
    assert found.run_requests is not None
    tags = found.run_requests[0].tags
    assert (tags[ASSET_PARTITION_RANGE_START_TAG], tags[ASSET_PARTITION_RANGE_END_TAG]) == (
        "2024",
        "2025",
    )


def test_the_due_sensor_asks_for_the_chunk_of_an_unread_report(
    tmp_path: Path, provider: Cvm
) -> None:
    instance = instance_with(CSN, WEG)
    assert lists(tmp_path, instance, "2025").success
    with dg.build_sensor_context(instance=instance) as context:
        found = automation.cvm_reports_due(context, postgres=FakePostgres())
    assert isinstance(found, dg.SensorResult)
    assert found.run_requests is not None
    tags = found.run_requests[0].tags
    assert (tags[ASSET_PARTITION_RANGE_START_TAG], tags[ASSET_PARTITION_RANGE_END_TAG]) == (
        CSN,
        WEG,
    )
    assert "dagster/max_runtime" in tags


def test_the_weekly_lists_are_the_last_year_s_and_this_one_s() -> None:
    with dg.build_schedule_context(
        scheduled_execution_time=datetime(2027, 1, 4, 8, 40, tzinfo=UTC)
    ) as context:
        asked = automation.cvm_report_lists_weekly(context)
    assert isinstance(asked, list)
    assert [r.partition_key for r in asked] == ["2026", "2027"]
    assert cvm_years.get_first_partition_key() == "2010"


# --- the check -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("unread", "passed"), [((0, 0, 0), True), ((3, 2, 0), False), ((0, 0, 1), False)]
)
def test_the_check_counts_reports_never_read_and_behind(
    unread: tuple[int, int, int], passed: bool
) -> None:
    STATE["unread"] = unread
    found = checks.every_cvm_report_was_read(postgres=FakePostgres())
    assert isinstance(found, dg.AssetCheckResult)
    assert found.passed is passed
