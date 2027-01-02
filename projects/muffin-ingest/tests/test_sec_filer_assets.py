"""The SEC family's filer lane, end to end through Dagster, over bodies captured from SEC.

SEC is faked at `sec_edgar.fetch`, so each test counts the requests a run made. The database is a
recording fake that answers the lane's reads from the captured `xbrl_concept` export.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import dagster as dg
import pytest
from dagster._core.storage.tags import (
    ASSET_PARTITION_RANGE_END_TAG,
    ASSET_PARTITION_RANGE_START_TAG,
    MAX_RUNTIME_SECONDS_TAG,
)
from muffin_ingest.facets import fiscal, sec_filings, sec_index, sec_succession
from muffin_ingest.providers import sec_edgar
from muffin_ingest.providers.documents import Document

from muffin_ingest_dagster.defs.sec import automation as sec_automation
from muffin_ingest_dagster.defs.sec import checks as sec_checks
from muffin_ingest_dagster.defs.sec import core as sec_core
from muffin_ingest_dagster.defs.sec import raw as sec_raw
from muffin_ingest_dagster.defs.sec import succession as sec_succession_defs
from muffin_ingest_dagster.defs.sec.partitions import (
    FILERS_PER_RUN,
    SEC_FILER_PARTITION,
    cik_key,
    floor_day,
)
from muffin_ingest_dagster.lib import runtime
from muffin_ingest_dagster.lib.io_managers import ParquetIOManager, RawStore
from muffin_ingest_dagster.lib.resources import Postgres
from tests import sec_full_index

FIXTURES = Path(__file__).parents[3] / "libs" / "muffin-ingest-lib" / "tests" / "fixtures" / "sec"
TSM_SUB = (FIXTURES / "submissions_TSM.trimmed.json").read_bytes()
#: An older page's shape (Greif's): the page tests only need a body SEC would serve for one.
A_PAGE = (FIXTURES / "CIK0000043920-submissions-001.trimmed.json").read_bytes()


def listing(main: bytes, page: bytes, name: str, filing_to: str | None = None) -> bytes:
    """The main document listing `page` as SEC would, with its count and earliest filing date. The
    trimmed fixtures disagree (AAPL's main lists 1,268 filings from 1994-01-26; the page holds
    12), and a page that disagrees with its listing is a stale page, asked again on every visit.
    SEC's `filingTo` is often not the page's newest filing date, so a test can set it apart."""
    d = json.loads(main)
    dates = json.loads(page)["filingDate"]
    d["filings"]["files"] = [
        {
            "name": name,
            "filingCount": len(dates),
            "filingFrom": min(dates),
            "filingTo": filing_to or max(dates),
        }
    ]
    return json.dumps(d).encode()


def grown(page: bytes, filing_date: str) -> bytes:
    """`page` after SEC moved one more filing into it from the main document's thousand."""
    d = json.loads(page)
    for column, values in d.items():
        if isinstance(values, list) and values:
            values.insert(0, filing_date if column == "filingDate" else values[0])
    return json.dumps(d).encode()


FACTS = json.loads((FIXTURES / "companyfacts_trimmed.json").read_bytes())
AAPL_FACTS = json.dumps(FACTS["AAPL"]).encode()
TSM_FACTS = json.dumps(FACTS["TSM"]).encode()
XBRL = json.loads((FIXTURES / "xbrl_concept.json").read_bytes())
FULL = sec_full_index()
INDEX_1023 = (FIXTURES / "form.20261023.trimmed.idx").read_bytes()

AAPL, TSM, ABSENT = 320193, 1046179, 99
AAPL_PAGE, TSM_PAGE = "CIK0000320193-submissions-001.json", "CIK0001046179-submissions-001.json"
AAPL_SUB = listing((FIXTURES / "submissions_AAPL.trimmed.json").read_bytes(), A_PAGE, AAPL_PAGE)


# --- SEC -----------------------------------------------------------------------------------------


class Sec:
    """Answers by URL. A URL with no answer is a test asking for something it did not expect."""

    def __init__(self) -> None:
        self.answers: dict[str, tuple[int, bytes] | Exception] = {}
        self.calls: list[str] = []

    def fetch(self, url: str, *, provider: str, timeout_s: float = 60.0) -> sec_edgar.SecAnswer:
        self.calls.append(url)
        answer = self.answers.get(url)
        if answer is None:
            raise AssertionError(f"unexpected request: {url}")
        if isinstance(answer, Exception):
            raise answer
        status, body = answer
        return sec_edgar.SecAnswer(
            document=Document(
                url=url, body=body, content_type="application/json", fetched_at=datetime.now(UTC)
            ),
            status=status,
        )

    def filer(
        self, cik: int, sub: bytes, page: tuple[str, int, bytes] | None, facts: bytes
    ) -> None:
        self.answers[sec_edgar.submissions_url(cik)] = (200, sub)
        if page is not None:
            name, status, body = page
            self.answers[sec_edgar.submissions_page_url(name)] = (status, body)
        self.answers[sec_edgar.companyfacts_url(cik)] = (200, facts)


@pytest.fixture
def sec(monkeypatch: pytest.MonkeyPatch) -> Iterator[Sec]:
    fake = Sec()
    monkeypatch.setattr(sec_edgar, "fetch", fake.fetch)
    yield fake


# --- the database --------------------------------------------------------------------------------

#: Module level: a resource's class attribute becomes a config field.
FILERS: list[tuple[int, list[str]]] = []
#: `security_filer('sec')`'s holders per CIK, as `sec_filings.FILING_HOLDERS` reads them. Empty
#: means "the query found nothing", and the lane then writes for the CIK holders.
HOLDERS: list[tuple[int, list[str]]] = []
PROFILED: list[str] = []
CALLS: list[tuple[str, list[Any]]] = []
#: Answers for the checks' queries, by a fragment of their SQL.
ANSWERS: dict[str, list[tuple[Any, ...]]] = {}
FORMS = [
    ("10-K", True, True, False, "annual"),
    ("10-Q", True, True, False, "interim"),
    ("10-K/A", True, True, True, None),
    ("8-K", True, False, False, None),
    ("8-K/A", True, False, False, None),
    ("6-K", True, False, False, None),
    ("DEF 14A", True, False, False, None),
]
CATEGORY = {"income_statement": "income", "balance_sheet": "balance", "cash_flow": "cash"}


class Cursor:
    def __init__(self) -> None:
        self.rows: list[tuple[Any, ...]] = []
        self.rowcount = 0

    def __enter__(self) -> Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        text = " ".join(sql.split())
        CALLS.append((text, list(params)))
        self.rows, self.rowcount = [], 0
        answered = [rows for marker, rows in ANSWERS.items() if marker in text]
        if answered:
            self.rows = list(answered[0])
        elif "from market.security" in text and "group by cik" in text:
            self.rows = list(FILERS)
        elif "from market.security_filer sf" in text and "group by sf.filer_id" in text:
            self.rows = list(HOLDERS)
        elif "from market.filing_form" in text:
            self.rows = list(FORMS)
        elif "from market.xbrl_concept" in text:
            self.rows = [
                (c["metric_code"], c["taxonomy"], c["concept"], c["priority"], c["unit"])
                for c in XBRL["concepts"]
            ]
        elif "select metric_code, statement from market.metric_source_field" in text:
            self.rows = [(m, CATEGORY.get(c, "income")) for m, c in XBRL["categories"].items()]
        elif text.startswith("select code from market.currency"):
            self.rows = [("USD",), ("TWD",), ("EUR",), ("DKK",)]
        elif "from market.filer_profile" in text:
            self.rows = [(s,) for s in PROFILED]
        elif text.startswith("select market.label_fiscal_periods"):
            self.rows = [(5,)]
        elif text.startswith(("insert into", "update ", "delete from")):
            self.rowcount = 3

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows[0] if self.rows else None


class Conn:
    def cursor(self) -> Cursor:
        return Cursor()

    def commit(self) -> None:
        return None


class FakePostgres(Postgres):
    @contextmanager
    def connect(self) -> Iterator[Any]:
        yield Conn()


def _filings_table(table: dict[str, Any]) -> list[dict[str, Any]]:
    """edgartools' reading of SEC's parallel arrays, in the shape `filings_table` returns. This
    job installs no extra, so it proves the code location loads without edgartools; the library's
    tests drive the real reader over the same fixtures."""
    return [
        {
            "form": table["form"][i],
            "accession_number": table["accessionNumber"][i],
            "filing_date": date.fromisoformat(table["filingDate"][i]),
            "reportDate": table["reportDate"][i],
            "isXBRL": table["isXBRL"][i],
            "primaryDocument": table["primaryDocument"][i],
        }
        for i in range(len(table["accessionNumber"]))
    ]


@pytest.fixture(autouse=True)
def _edgar(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sec_edgar, "filings_table", _filings_table)


@pytest.fixture(autouse=True)
def _clean() -> Iterator[None]:
    FILERS[:] = [(AAPL, ["s-a1", "s-a2"]), (TSM, ["s-tsm"]), (ABSENT, ["s-x"])]
    HOLDERS.clear()
    PROFILED.clear()
    CALLS.clear()
    ANSWERS.clear()
    yield


def instance_with(*keys: str) -> dg.DagsterInstance:
    instance = dg.DagsterInstance.ephemeral()
    instance.add_dynamic_partitions(SEC_FILER_PARTITION, list(keys))
    return instance


def run(
    tmp_path: Path,
    instance: dg.DagsterInstance,
    keys: Sequence[str],
    *,
    stage2: bool = False,
    config: dict[str, Any] | None = None,
    facts_config: dict[str, Any] | None = None,
) -> dg.ExecuteInProcessResult:
    assets: list[Any] = [sec_raw.raw_sec_filer, *([sec_core.sec_filer_facts] if stage2 else [])]
    ops: dict[str, Any] = {"raw_sec_filer": {"config": config or {}}}
    if stage2:
        ops["sec_filer_facts"] = {"config": facts_config or {}}
    single = len(keys) == 1
    return dg.materialize(
        assets,
        instance=instance,
        partition_key=keys[0] if single else None,
        tags=None
        if single
        else {ASSET_PARTITION_RANGE_START_TAG: keys[0], ASSET_PARTITION_RANGE_END_TAG: keys[-1]},
        run_config={"ops": ops},
        resources={
            "postgres": FakePostgres(),
            "parquet_io": ParquetIOManager(str(tmp_path)),
            "raw_store": RawStore(base_path=str(tmp_path)),
        },
        raise_on_error=False,
    )


def meta(result: dg.ExecuteInProcessResult, key: str) -> dict[str, Any]:
    for event in result.get_asset_materialization_events():
        materialization = event.step_materialization_data.materialization
        if materialization.asset_key == dg.AssetKey(key):
            return {k: v.value for k, v in materialization.metadata.items()}
    raise AssertionError(f"{key} did not materialize")


def stored(tmp_path: Path, asset: str, key: str) -> list[dict[str, Any]]:
    return [
        dict(r) for r in RawStore(base_path=str(tmp_path)).stored_rows_for(dg.AssetKey(asset), key)
    ]


def sums(m: dict[str, Any], document: str) -> int:
    return sum(m[f"{document}_{o}"] for o in sec_raw.FILER_OUTCOMES)


K_AAPL, K_TSM, K_ABSENT = cik_key(AAPL), cik_key(TSM), cik_key(ABSENT)


# --- when a document is due ----------------------------------------------------------------------

NOW = datetime(2026, 10, 29, 12, tzinfo=UTC)


def _row(days_ago: float, status: int = 200) -> dict[str, Any]:
    return {"fetched_at": (NOW - timedelta(days=days_ago)).isoformat(), "http_status": status}


@pytest.mark.parametrize(
    ("stored_rows", "filed_on", "force", "want"),
    [
        ([], None, False, "never"),
        ([_row(1)], None, True, "forced"),
        ([_row(29)], None, False, None),
        ([_row(31)], None, False, "floor"),
        # Fetched before the filing day ended: the filing may not be in it.
        ([_row(2)], "2026-10-27", False, "filed"),
        # Fetched after the filing day: the filing is in it already.
        ([_row(1)], "2026-10-27", False, None),
        # The NEWEST row decides: an answer after an absence is not an absence.
        ([_row(40, 404), _row(1)], None, False, None),
        ([_row(10, 404)], None, False, None),
        ([_row(31, 404)], None, False, "absent_reask"),
        # A filing does not re-ask a document SEC says is not there; the re-ask clock does.
        ([_row(10, 404)], "2026-10-28", False, None),
    ],
)
def test_a_document_is_due_for_one_reason(
    stored_rows: list[dict[str, Any]], filed_on: str | None, force: bool, want: str | None
) -> None:
    got = sec_raw.filer_due(stored_rows, now=NOW, floor_days=30, filed_on=filed_on, force=force)
    assert got == want


# --- stage 1 -------------------------------------------------------------------------------------


def test_a_first_visit_asks_both_documents_and_every_older_page(tmp_path: Path, sec: Sec) -> None:
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    sec.filer(TSM, TSM_SUB, (TSM_PAGE, 404, b""), TSM_FACTS)
    instance = instance_with(K_AAPL, K_TSM)
    result = run(tmp_path, instance, [K_AAPL, K_TSM])
    assert result.success
    assert len(sec.calls) == 6
    m = meta(result, "raw_sec_submissions")
    assert (m["submissions_answered"], m["pages_fetched"], m["pages_absent"]) == (2, 1, 1)
    assert sums(m, "submissions") == m["requested"] - m["not_askable"] == 2
    f = meta(result, "raw_sec_companyfacts")
    assert f["companyfacts_answered"] == 2 and sums(f, "companyfacts") == 2
    assert f["due_never"] == 4
    held = stored(tmp_path, "raw_sec_submissions", K_AAPL)
    assert sorted((r["document"], r["page"]) for r in held) == [
        ("submissions", None),
        ("submissions_page", AAPL_PAGE),
    ]
    [facts] = stored(tmp_path, "raw_sec_companyfacts", K_AAPL)
    assert facts["http_status"] == 200 and bytes(facts["body"]) == AAPL_FACTS
    assert set(facts) - {"body"} <= {
        "url",
        "content_type",
        "fetched_at",
        "sha256",
        "run_id",
        "http_status",
    }


def test_a_visit_with_nothing_due_asks_nothing_and_rewrites_nothing(
    tmp_path: Path, sec: Sec
) -> None:
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    instance = instance_with(K_AAPL)
    assert run(tmp_path, instance, [K_AAPL]).success
    files = sorted(tmp_path.rglob("*.parquet"))
    before = {p: (p.stat().st_mtime_ns, p.read_bytes()) for p in files}
    sec.calls.clear()

    again = run(tmp_path, instance, [K_AAPL])
    assert again.success and sec.calls == []
    assert meta(again, "raw_sec_submissions")["submissions_not_due"] == 1
    assert meta(again, "raw_sec_companyfacts")["companyfacts_not_due"] == 1
    assert {p: (p.stat().st_mtime_ns, p.read_bytes()) for p in files} == before


def test_a_filing_makes_the_submissions_due_and_a_held_page_is_not_asked_again(
    tmp_path: Path, sec: Sec
) -> None:
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    instance = instance_with(K_AAPL)
    assert run(tmp_path, instance, [K_AAPL]).success
    sec.calls.clear()

    tomorrow = (datetime.now(UTC).date() + timedelta(days=1)).isoformat()
    result = run(tmp_path, instance, [K_AAPL], config={"filed_submissions": {K_AAPL: tomorrow}})
    assert result.success
    assert sec.calls == [sec_edgar.submissions_url(AAPL)]
    m = meta(result, "raw_sec_submissions")
    assert (m["due_filed"], m["pages_held"], m["submissions_answered"]) == (1, 1, 1)
    assert meta(result, "raw_sec_companyfacts")["companyfacts_not_due"] == 1
    # The new main document replaced the old one; the page stayed.
    assert len(stored(tmp_path, "raw_sec_submissions", K_AAPL)) == 2


def test_a_held_page_sec_now_lists_differently_is_asked_again(tmp_path: Path, sec: Sec) -> None:
    """SEC rewrites an older page as filings leave the main document's thousand. Arista's held page
    ended 2022-03-15 while SEC listed it to 2022-06-01, and the 10-Q between was in neither."""
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    instance = instance_with(K_AAPL)
    assert run(tmp_path, instance, [K_AAPL]).success
    sec.calls.clear()

    bigger = grown(A_PAGE, "2014-02-01")
    sec.filer(AAPL, listing(AAPL_SUB, bigger, AAPL_PAGE), (AAPL_PAGE, 200, bigger), AAPL_FACTS)
    tomorrow = (datetime.now(UTC).date() + timedelta(days=1)).isoformat()
    result = run(tmp_path, instance, [K_AAPL], config={"filed_submissions": {K_AAPL: tomorrow}})
    assert result.success
    assert sec.calls == [sec_edgar.submissions_url(AAPL), sec_edgar.submissions_page_url(AAPL_PAGE)]
    m = meta(result, "raw_sec_submissions")
    assert (m["pages_stale"], m["pages_fetched"], m.get("pages_held", 0)) == (1, 1, 0)
    [page] = [r for r in stored(tmp_path, "raw_sec_submissions", K_AAPL) if r["page"]]
    assert bytes(page["body"]) == bigger


def test_a_filing_list_with_a_hole_writes_no_calendar_and_retracts_no_statement(
    tmp_path: Path, sec: Sec
) -> None:
    """Stage 2 over a stale page: the missing 10-Qs would leave quarters off the calendar, and the
    retraction would delete statements the filer did file (Arista's 2022 first quarter)."""
    stale = listing(AAPL_SUB, grown(A_PAGE, "2014-02-01"), AAPL_PAGE)
    sec.filer(AAPL, stale, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    instance = instance_with(K_AAPL)
    # Stage 1 asks the page, SEC answers the old copy (a stale cache, say): the hole remains.
    result = run(tmp_path, instance, [K_AAPL], stage2=True)
    assert result.success
    writes = [sql for sql, _ in CALLS if sql.startswith(("insert", "delete", "update"))]
    assert writes, "the filings and profile are still written"
    assert not [w for w in writes if "security_statement" in w or "market.fiscal_" in w]
    assert meta(result, "sec_filing")["submissions_incomplete"] == 1


def test_a_page_listed_to_a_day_none_of_its_filings_carries_is_current(
    tmp_path: Path, sec: Sec
) -> None:
    """SEC listed AMD's newest page to 2018-02-21 seconds after serving it with a newest filing of
    2018-02-20. Read as an extent, that date made every freshly fetched page stale: stage 1 asked it
    again on every visit, and stage 2 held back the statements of 53 of the first 100 filers."""
    newest = max(json.loads(A_PAGE)["filingDate"])
    off = (date.fromisoformat(newest) + timedelta(days=1)).isoformat()
    sec.filer(AAPL, listing(AAPL_SUB, A_PAGE, AAPL_PAGE, off), (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    instance = instance_with(K_AAPL)
    result = run(tmp_path, instance, [K_AAPL], stage2=True)
    assert result.success
    assert meta(result, "sec_filing").get("submissions_incomplete", 0) == 0
    sec.calls.clear()

    tomorrow = (datetime.now(UTC).date() + timedelta(days=1)).isoformat()
    result = run(tmp_path, instance, [K_AAPL], config={"filed_submissions": {K_AAPL: tomorrow}})
    assert result.success
    assert sec.calls == [sec_edgar.submissions_url(AAPL)], "the held page is not asked again"
    assert meta(result, "raw_sec_submissions").get("pages_stale", 0) == 0


def test_a_page_sec_answers_404_for_is_absent_not_a_hole(tmp_path: Path, sec: Sec) -> None:
    """Nothing more can be read from a page SEC does not serve; counting it as a hole would stop the
    filer's statements for good."""
    sec.filer(TSM, TSM_SUB, (TSM_PAGE, 404, b""), TSM_FACTS)
    result = run(tmp_path, instance_with(K_TSM), [K_TSM], stage2=True)
    assert result.success
    assert meta(result, "raw_sec_submissions")["pages_absent"] == 1
    assert meta(result, "sec_filing").get("submissions_incomplete", 0) == 0
    cal = meta(result, "sec_fiscal_calendar")
    assert cal.get("calendar_filers", 0) + cal.get("calendar_none", 0) == 1, "the calendar was read"


def test_a_404_is_filed_only_once_the_control_shows_sec_answering(tmp_path: Path, sec: Sec) -> None:
    sec.answers[sec_edgar.submissions_url(ABSENT)] = (404, b"")
    sec.answers[sec_edgar.companyfacts_url(ABSENT)] = (404, b"")
    sec.answers[sec_edgar.submissions_url(sec_edgar.CONTROL_CIK)] = (200, AAPL_SUB)
    result = run(tmp_path, instance_with(K_ABSENT), [K_ABSENT])
    assert result.success
    assert sec.calls[-1] == sec_edgar.submissions_url(sec_edgar.CONTROL_CIK)
    m = meta(result, "raw_sec_submissions")
    assert (m["control_asked"], m["control_answered"], m["submissions_absent"]) == (1, 1, 1)
    assert [r["http_status"] for r in stored(tmp_path, "raw_sec_submissions", K_ABSENT)] == [404]
    assert [r["http_status"] for r in stored(tmp_path, "raw_sec_companyfacts", K_ABSENT)] == [404]


def test_a_404_that_nothing_proves_is_counted_and_not_filed(tmp_path: Path, sec: Sec) -> None:
    sec.answers[sec_edgar.submissions_url(ABSENT)] = (404, b"")
    sec.answers[sec_edgar.companyfacts_url(ABSENT)] = (404, b"")
    sec.answers[sec_edgar.submissions_url(sec_edgar.CONTROL_CIK)] = sec_edgar.SecTransport("reset")
    result = run(tmp_path, instance_with(K_ABSENT), [K_ABSENT])
    assert result.success
    m = meta(result, "raw_sec_submissions")
    assert (m["submissions_absent"], m["submissions_absent_unproven"]) == (0, 1)
    assert sums(m, "submissions") == 1
    assert stored(tmp_path, "raw_sec_submissions", K_ABSENT) == []


def test_a_refusal_stops_the_run_and_the_rest_are_unasked(tmp_path: Path, sec: Sec) -> None:
    sec.answers[sec_edgar.submissions_url(AAPL)] = sec_edgar.SecRefused(429, "x")
    result = run(tmp_path, instance_with(K_AAPL, K_TSM), [K_AAPL, K_TSM])
    assert result.success
    assert sec.calls == [sec_edgar.submissions_url(AAPL)]
    m = meta(result, "raw_sec_submissions")
    assert (m["submissions_refused"], m["submissions_unasked"], m["throttled"]) == (1, 1, 1)
    f = meta(result, "raw_sec_companyfacts")
    assert f["companyfacts_unasked"] == 2
    assert sums(m, "submissions") == sums(f, "companyfacts") == 2


def test_a_body_that_is_not_company_facts_never_replaces_the_stored_answer(
    tmp_path: Path, sec: Sec
) -> None:
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    instance = instance_with(K_AAPL)
    assert run(tmp_path, instance, [K_AAPL]).success
    sec.answers[sec_edgar.companyfacts_url(AAPL)] = (200, b"<html>maintenance</html>")
    result = run(tmp_path, instance, [K_AAPL], config={"force": True})
    assert result.success
    assert meta(result, "raw_sec_companyfacts")["companyfacts_unreadable"] == 1
    [facts] = stored(tmp_path, "raw_sec_companyfacts", K_AAPL)
    assert bytes(facts["body"]) == AAPL_FACTS


def test_a_filer_sec_does_not_know_is_parsed_once_not_every_visit(tmp_path: Path, sec: Sec) -> None:
    """It has no profile and never will, so "a share class with no profile" must not re-read its
    absences on every visit (step 5: the unknown CIK was parsed on each one)."""
    sec.answers[sec_edgar.submissions_url(ABSENT)] = (404, b"")
    sec.answers[sec_edgar.companyfacts_url(ABSENT)] = (404, b"")
    sec.answers[sec_edgar.submissions_url(sec_edgar.CONTROL_CIK)] = (200, AAPL_SUB)
    instance = instance_with(K_ABSENT)
    first = run(tmp_path, instance, [K_ABSENT], stage2=True)
    assert meta(first, "sec_statement")["filers_parsed"] == 1
    again = run(tmp_path, instance, [K_ABSENT], stage2=True)
    assert meta(again, "sec_statement")["filers_unchanged"] == 1


def test_a_cik_no_equity_holds_is_not_askable(tmp_path: Path, sec: Sec) -> None:
    key = cik_key(12345)
    result = run(tmp_path, instance_with(key), [key])
    assert result.success and sec.calls == []
    m = meta(result, "raw_sec_submissions")
    assert (m["requested"], m["not_askable"], sums(m, "submissions")) == (1, 1, 0)


# --- stage 2 -------------------------------------------------------------------------------------


def _inserts(table: str) -> list[tuple[str, list[Any]]]:
    return [(sql, p) for sql, p in CALLS if sql.startswith(f"insert into {table} ")]


def test_a_filer_fans_out_to_every_equity_holding_its_cik(tmp_path: Path, sec: Sec) -> None:
    """Both share classes get Apple's filings, profile, calendar and statements; the filings
    writer never names a segment marker; an unchanged statement keeps its `as_of`."""
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    result = run(tmp_path, instance_with(K_AAPL), [K_AAPL], stage2=True)
    assert result.success, result.get_step_failure_events()

    [(filings_sql, filings)] = _inserts("market.security_filing")
    assert "segments_" not in filings_sql
    assert {"s-a1", "s-a2"} <= set(filings)
    assert "0000320193-25-000079" in filings, "AAPL's own 10-K"
    assert filings_sql.endswith(
        "where (stored_row.filing_date, stored_row.report_date, stored_row.report_type, "
        "stored_row.report_url, stored_row.filing_detail_url, stored_row.is_xbrl, "
        "stored_row.source_code, stored_row.disclosure_source_code) is distinct from "
        "(excluded.filing_date, excluded.report_date, excluded.report_type, "
        "excluded.report_url, excluded.filing_detail_url, excluded.is_xbrl, "
        "excluded.source_code, excluded.disclosure_source_code)"
    ), filings_sql
    [(profile_sql, profile)] = _inserts("market.filer_profile")
    assert {"s-a1", "s-a2"} <= set(profile)
    assert profile_sql.startswith("insert into market.filer_profile as stored_row (")
    assert "stored_row.as_of" not in profile_sql.split(" where ", 1)[1], "as_of is not compared"
    [(_, names)] = _inserts("market.security_former_name")
    assert names.count("APPLE COMPUTER INC") == 2, "three former names under each share class"
    [sic] = [p for q, p in CALLS if q.startswith("update market.security as")]
    assert sic.count("3571") == 2, "SEC's SIC on both share classes"

    [(statements_sql, _)] = _inserts("market.security_statement")
    assert statements_sql.endswith(
        "where (stored_row.currency, stored_row.data, stored_row.share_basis) is distinct from "
        "(excluded.currency, excluded.data, excluded.share_basis)"
    ), statements_sql
    # The day the per-share figures were stated, on the statement that has them; and the splits a
    # row's figures may stand apart by are read for these securities.
    dated = {r["statement"] for r in _statement_rows() if r["share_basis"] is not None}
    assert dated == {"income"}
    [asked] = [p for q, p in CALLS if "from market.security_corporate_action a" in q]
    assert asked == [["s-a1", "s-a2"]]
    retractions = [
        p for sql, p in CALLS if sql.startswith("delete from market.security_statement as")
    ]
    # Each source in its own scope: a computed quarter goes when the filer later states it.
    assert [p[:2] for p in retractions] == [
        ["s-a1", "sec-xbrl"], ["s-a1", "sec-xbrl-ytd"],
        ["s-a2", "sec-xbrl"], ["s-a2", "sec-xbrl-ytd"],
    ]  # fmt: skip
    calendars = [p for sql, p in CALLS if sql.startswith("delete from market.fiscal_calendar")]
    assert calendars == [["s-a1"], ["s-a2"]]
    [labels] = [p for sql, p in CALLS if sql.startswith("select market.label_fiscal_periods")]
    assert sorted(labels[0]) == ["s-a1", "s-a2"]

    m = meta(result, "sec_statement")
    assert (m["filers_parsed"], m["statement_rows"] > 0, m["labelled"]) == (1, True, 5)
    assert meta(result, "sec_fiscal_calendar")["calendar_filers"] == 1


def test_a_listing_linked_to_the_filer_gets_its_filings_and_none_of_its_statements(
    tmp_path: Path, sec: Sec
) -> None:
    """Phase 6c decision 1: an issuer link maps a company's other listing (a Petrobras local
    line) onto the filer in `security_filer('sec')`, with no `security.cik`. It gets the FILING
    list, so the segment lane reads its filings for it too; the profile, calendar and statements
    stay with the CIK holders, or a local line would carry a second copy of its SEC statements."""
    HOLDERS[:] = [(AAPL, ["s-a1", "s-a2", "s-local"])]
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    result = run(tmp_path, instance_with(K_AAPL), [K_AAPL], stage2=True)
    assert result.success, result.get_step_failure_events()

    [(_, filings)] = _inserts("market.security_filing")
    assert {"s-a1", "s-a2", "s-local"} <= set(filings)
    [(_, profile)] = _inserts("market.filer_profile")
    assert "s-local" not in profile
    retractions = [
        p for sql, p in CALLS if sql.startswith("delete from market.security_statement as")
    ]
    assert retractions and all(p[0] != "s-local" for p in retractions)
    [labels] = [p for sql, p in CALLS if sql.startswith("select market.label_fiscal_periods")]
    assert "s-local" not in labels[0]


def test_a_filer_whose_documents_did_not_change_is_not_parsed(tmp_path: Path, sec: Sec) -> None:
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    instance = instance_with(K_AAPL)
    assert run(tmp_path, instance, [K_AAPL], stage2=True).success
    PROFILED[:] = ["s-a1", "s-a2"]
    CALLS.clear()

    again = run(tmp_path, instance, [K_AAPL], stage2=True)
    assert again.success
    assert meta(again, "sec_statement")["filers_unchanged"] == 1
    assert not [sql for sql, _ in CALLS if sql.startswith(("insert", "delete", "update"))]

    # A share class newly mapped to the CIK has no profile: the filer is parsed again.
    PROFILED[:] = ["s-a1"]
    third = run(tmp_path, instance, [K_AAPL], stage2=True)
    assert meta(third, "sec_statement")["filers_parsed"] == 1


def test_no_calendar_means_no_statement_is_written_or_retracted(
    tmp_path: Path, sec: Sec, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every fact would be refused as off the calendar, and a retraction over nothing produced
    deletes every statement the filer has."""
    monkeypatch.setattr(fiscal, "calendar_from_sec", lambda *a, **k: fiscal.Calendar([], []))
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    result = run(tmp_path, instance_with(K_AAPL), [K_AAPL], stage2=True)
    assert result.success
    writes = [sql for sql, _ in CALLS if sql.startswith(("insert", "delete", "update"))]
    assert writes, "the filings and profile are still written"
    assert not [w for w in writes if "security_statement" in w or "market.fiscal_" in w]
    assert meta(result, "sec_fiscal_calendar")["calendar_none"] == 1


def test_a_stored_page_that_is_not_submissions_skips_the_filer_and_writes_nothing(
    tmp_path: Path, sec: Sec
) -> None:
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, b"not json"), AAPL_FACTS)
    result = run(tmp_path, instance_with(K_AAPL), [K_AAPL], stage2=True)
    assert result.success
    assert meta(result, "sec_filing")["submissions_unreadable"] == 1
    assert not [sql for sql, _ in CALLS if sql.startswith(("insert", "delete", "update"))]


# --- the sensors ---------------------------------------------------------------------------------


def test_new_filers_are_added_sorted_and_nothing_is_requested() -> None:
    instance = instance_with(K_TSM)
    with dg.build_sensor_context(
        instance=instance, resources={"postgres": FakePostgres()}
    ) as context:
        result = sec_automation.new_sec_filers(context)
    assert isinstance(result, dg.SensorResult) and result.run_requests == []
    [request] = result.dynamic_partitions_requests or []
    assert list(request.partition_keys) == [K_ABSENT, K_AAPL]


AMEX, FLOWERS, NETWORK = 4962, 1084869, 1993097


def test_an_index_day_makes_its_filers_and_floor_and_never_collected_due() -> None:
    forms = sec_filings.forms(Conn())
    grid = [cik_key(c) for c in (AMEX, FLOWERS, NETWORK, AAPL, TSM)]
    day = date(2026, 10, 23)
    due, sub, facts = sec_automation.filers_due(
        day,
        sec_index.parse(INDEX_1023),
        grid,
        [AMEX, FLOWERS, NETWORK, AAPL, TSM],
        forms,
        collected=set(grid) - {cik_key(TSM)},
    )
    # A 10-Q refreshes the facts; an 8-K and a 6-K refresh only the submissions.
    assert sub == {cik_key(c): "2026-10-23" for c in (AMEX, FLOWERS, NETWORK)}
    assert facts == {cik_key(AMEX): "2026-10-23"}
    floor = {k for k in grid if floor_day(k) == day.toordinal() % 30}
    assert due == set(sub) | {cik_key(TSM)} | floor


def test_the_due_sensor_requests_each_chunk_holding_a_due_filer_once(
    tmp_path: Path, sec: Sec
) -> None:
    """Chunks are aligned to grid positions, so a filer due twice in a chunk is one run, and the
    run's config names when each of its filers filed."""
    instance = dg.DagsterInstance.ephemeral()
    sec.answers[sec_edgar.full_index_url(date(2026, 10, 23))] = (200, FULL)
    resources = {
        "postgres": FakePostgres(),
        "parquet_io": ParquetIOManager(str(tmp_path)),
        "raw_store": RawStore(base_path=str(tmp_path)),
    }
    assert dg.materialize(
        [sec_raw.raw_sec_daily_index], instance=instance, partition_key="2026-10-23",
        resources=resources,
    ).success  # fmt: skip

    # 120 filler filers (all collected), then AmEx and 1-800-Flowers in the third chunk.
    fillers = [cik_key(10_000_000 + n) for n in range(120)]
    grid = [*fillers, cik_key(AMEX), cik_key(FLOWERS)]
    instance.add_dynamic_partitions(SEC_FILER_PARTITION, grid)
    FILERS[:] = [(AMEX, ["s-amex"]), (FLOWERS, ["s-flowers"])]
    collected = [*fillers, cik_key(AMEX), cik_key(FLOWERS)]
    for key in collected:
        instance.report_runless_asset_event(
            dg.AssetMaterialization(asset_key=sec_raw.COMPANYFACTS, partition=key)
        )

    with dg.build_sensor_context(instance=instance, resources=resources) as context:
        result = sec_automation.sec_filers_due(context)
    assert isinstance(result, dg.SensorResult)
    [latest] = instance.fetch_materializations(sec_raw.INDEX, limit=1).records
    assert result.cursor == str(latest.storage_id)
    by_start = {r.tags[ASSET_PARTITION_RANGE_START_TAG]: r for r in result.run_requests or []}
    third = by_start[grid[2 * FILERS_PER_RUN]]
    assert third.tags[ASSET_PARTITION_RANGE_END_TAG] == grid[-1]
    assert third.run_key == f"2026-10-23:{grid[2 * FILERS_PER_RUN]}"
    assert third.tags[MAX_RUNTIME_SECONDS_TAG] == runtime.SEC_RUN[MAX_RUNTIME_SECONDS_TAG]
    config = third.run_config["ops"]["raw_sec_filer"]["config"]
    assert config["filed_submissions"] == {
        cik_key(AMEX): "2026-10-23",
        cik_key(FLOWERS): "2026-10-23",
    }
    assert config["filed_companyfacts"] == {cik_key(AMEX): "2026-10-23"}
    # The other chunks are requested only for a floor day; never twice.
    floor_chunks = {
        grid.index(k) // FILERS_PER_RUN
        for k in fillers
        if floor_day(k) == date(2026, 10, 23).toordinal() % 30
    }
    assert len(result.run_requests or []) == len(floor_chunks | {2})

    # The next tick has no new index day and requests nothing.
    with dg.build_sensor_context(
        instance=instance, resources=resources, cursor=result.cursor
    ) as context:
        quiet = sec_automation.sec_filers_due(context)
    assert isinstance(quiet, dg.SensorResult) and quiet.run_requests == []


def _collect(instance: dg.DagsterInstance, *days: str) -> None:
    for day in days:
        instance.report_runless_asset_event(
            dg.AssetMaterialization(asset_key=sec_raw.INDEX, partition=day)
        )


def _id_of_last(instance: dg.DagsterInstance) -> str:
    [latest] = instance.fetch_materializations(sec_raw.INDEX, limit=1).records
    return str(latest.storage_id)


def test_a_day_collected_after_a_later_one_is_still_read() -> None:
    """2026-12-13: SEC's form index stopped on 12-07, 12-12 was collected first, and the backfill
    of 12-07..12-11 landed behind a cursor holding the newest DAY read, so none was read."""
    instance = dg.DagsterInstance.ephemeral()
    _collect(instance, "2026-10-23")
    days, cursor = sec_automation.unread_days(instance, None)
    assert days == ["2026-10-23"] and cursor == _id_of_last(instance)

    _collect(instance, "2026-10-22")
    days, cursor = sec_automation.unread_days(instance, cursor)
    assert days == ["2026-10-22"] and cursor == _id_of_last(instance)
    assert sec_automation.unread_days(instance, cursor) == ([], cursor)


def test_a_tick_reads_at_most_its_days_and_the_next_reads_the_rest() -> None:
    instance = dg.DagsterInstance.ephemeral()
    _collect(instance, "2026-10-23")
    _, cursor = sec_automation.unread_days(instance, None)
    # Collected out of date order, and 10-27 twice.
    _collect(instance, "2026-10-28", "2026-10-26", "2026-10-27", "2026-10-27", "2026-10-29")
    days, cursor = sec_automation.unread_days(instance, cursor)
    assert days == ["2026-10-26", "2026-10-27", "2026-10-28"]
    days, cursor = sec_automation.unread_days(instance, cursor)
    assert days == ["2026-10-29"] and cursor == _id_of_last(instance)


def test_a_date_cursor_is_drained_and_then_replaced_by_a_storage_id() -> None:
    """The cursor's form before 2026-12-13 was the newest day read."""
    instance = dg.DagsterInstance.ephemeral()
    _collect(instance, "2026-10-29", "2026-10-22", "2026-10-26", "2026-10-23")
    days, cursor = sec_automation.unread_days(instance, "2026-10-23")
    assert days == ["2026-10-26", "2026-10-29"]
    assert cursor is not None and cursor.isdigit()
    # Nothing after the date: the cursor becomes the newest storage id, and nothing is read.
    assert sec_automation.unread_days(instance, "2026-10-29") == ([], _id_of_last(instance))


def test_a_filer_run_has_room_for_its_budget() -> None:
    budget = sec_raw.SecFilerRun().budget_seconds
    limit = float(runtime.SEC_RUN[MAX_RUNTIME_SECONDS_TAG]) - runtime.SLOT_WAIT_SECONDS
    assert limit >= 2 * budget


# --- the checks ----------------------------------------------------------------------------------


def _result(value: Any) -> dg.AssetCheckResult:
    assert isinstance(value, dg.AssetCheckResult)
    return value


def test_a_statement_currency_the_metrics_cannot_reference_fails_whoever_wrote_it() -> None:
    ANSWERS["not exists (select 1 from market.currency"] = [("yfinance", 3)]
    failed = _result(sec_checks.statements_carry_a_known_currency(FakePostgres()))
    assert failed.passed is False and failed.severity == dg.AssetCheckSeverity.ERROR
    assert failed.metadata["rows_by_source"].value == "yfinance 3"
    ANSWERS["not exists (select 1 from market.currency"] = []
    assert _result(sec_checks.statements_carry_a_known_currency(FakePostgres())).passed


def test_a_fiscal_period_twice_fails_for_sec_and_is_counted_for_yahoo() -> None:
    """SEC rows are placed on canonical periods, so a duplicate is the lane's defect; Yahoo's are
    observed and counted until the labelling drain is measured."""
    ANSWERS["having count(*) > 1"] = [("yfinance", 4)]
    yahoo = _result(sec_checks.one_fiscal_period_one_point(FakePostgres()))
    assert yahoo.passed and yahoo.metadata["by_source"].value == "yfinance 4"
    ANSWERS["having count(*) > 1"] = [("sec-xbrl", 1), ("yfinance", 4)]
    sec = _result(sec_checks.one_fiscal_period_one_point(FakePostgres()))
    assert sec.passed is False and sec.metadata["sec_xbrl_duplicates"].value == 1
    # Its computed quarters sit on canonical periods too.
    ANSWERS["having count(*) > 1"] = [("sec-xbrl-ytd", 2), ("yfinance", 4)]
    computed = _result(sec_checks.one_fiscal_period_one_point(FakePostgres()))
    assert computed.passed is False and computed.metadata["sec_xbrl_duplicates"].value == 2


def test_an_unlabelled_sec_statement_warns() -> None:
    ANSWERS["filter (where fiscal_period is null)"] = [(2, 120)]
    result = _result(sec_checks.sec_statements_are_labelled(FakePostgres()))
    assert result.passed is False and result.severity == dg.AssetCheckSeverity.WARN
    ANSWERS["filter (where fiscal_period is null)"] = [(0, 120)]
    assert _result(sec_checks.sec_statements_are_labelled(FakePostgres())).passed


def test_a_filing_the_index_named_and_the_lane_never_wrote_is_named(
    tmp_path: Path, sec: Sec
) -> None:
    instance = dg.DagsterInstance.ephemeral()
    sec.answers[sec_edgar.full_index_url(date(2026, 10, 23))] = (200, FULL)
    store = RawStore(base_path=str(tmp_path))
    assert dg.materialize(
        [sec_raw.raw_sec_daily_index], instance=instance, partition_key="2026-10-23",
        resources={"parquet_io": ParquetIOManager(str(tmp_path)), "raw_store": store},
    ).success  # fmt: skip
    FILERS[:] = [(AMEX, ["s-amex"]), (FLOWERS, ["s-flowers"])]
    lines = sec_index.parse(INDEX_1023)
    [amex] = [x.accession for x in lines if x.cik == AMEX]
    [flowers] = [x.accession for x in lines if x.cik == FLOWERS]
    ANSWERS["select distinct accession_number from market.security_filing"] = [(amex,)]

    result = _result(
        sec_checks.no_filer_is_behind_its_filings(
            dg.build_asset_check_context(instance=instance), FakePostgres(), store
        )
    )
    assert result.passed is False
    assert result.metadata["filings_named"].value == 2
    assert result.metadata["first_missing"].value == f"{flowers} (2026-10-23)"


def test_everything_that_asks_sec_runs() -> None:
    """2026-11-01: both schedules and the filer sensor run.

    Declared in code, so a reset of Dagster's state cannot start or stop them:
    - the index lane runs once the insider summary picks between the edge's rows and its own;
    - the data-set schedule runs once an unpublished quarter ends its run without failing it;
    - the filer sensor runs once the CIK grid's backfill has collected every filer (before it, the
      first tick would have made every never-collected filer due at once).
    """
    assert sec_automation.sec_daily_index.default_status == dg.DefaultScheduleStatus.RUNNING
    assert sec_automation.new_sec_filers.default_status == dg.DefaultSensorStatus.RUNNING
    assert sec_automation.sec_filers_due.default_status == dg.DefaultSensorStatus.RUNNING
    assert sec_automation.sec_insider_datasets.default_status == dg.DefaultScheduleStatus.RUNNING


# --- an earlier CIK ------------------------------------------------------------------------------
#
# A synthetic succession over AAPL's own documents: a successor (CIK 999) files from 2025-06-01 on,
# and AAPL (320193) is its adopted predecessor. The successor states what AAPL filed from that day
# (comparatives included); AAPL's documents hold the rest.

SUCC = 999
K_SUCC = cik_key(SUCC)
CUTOFF = date(2025, 6, 1)


def _successor_documents(*, interim: bool = True) -> tuple[bytes, bytes]:
    """`interim=False` drops the successor's 10-Qs, as a 20-F filer files none (Sohu)."""
    sub = json.loads((FIXTURES / "submissions_AAPL.trimmed.json").read_bytes())
    recent = sub["filings"]["recent"]
    keep = [
        i
        for i, d in enumerate(recent["filingDate"])
        if d >= CUTOFF.isoformat() and (interim or recent["form"][i] != "10-Q")
    ]
    sub["filings"]["recent"] = {k: [v[i] for i in keep] for k, v in recent.items()}
    sub["filings"]["files"] = []
    sub["cik"] = str(SUCC)
    facts = json.loads(AAPL_FACTS)
    for taxonomy in facts["facts"].values():
        for concept in taxonomy.values():
            for unit, points in concept["units"].items():
                concept["units"][unit] = [p for p in points if p["filed"] >= CUTOFF.isoformat()]
    return json.dumps(sub).encode(), json.dumps(facts).encode()


def _without_pages(body: bytes) -> bytes:
    sub = json.loads(body)
    sub["filings"]["files"] = []
    return json.dumps(sub).encode()


def _with_10qs(body: bytes, *report_dates: str) -> bytes:
    """`body` with a 10-Q filed for each report date given, before the succession: the trimmed
    fixture holds AAPL's 10-K of 2024 and no 10-Q before it."""
    sub = json.loads(body)
    recent = sub["filings"]["recent"]
    k = recent["form"].index("10-K")
    for n, report in enumerate(report_dates):
        for values in recent.values():
            values.append(values[k])
        recent["accessionNumber"][-1] = f"0000320193-25-90000{n}"
        recent["form"][-1] = "10-Q"
        recent["reportDate"][-1] = report
        recent["filingDate"][-1] = (date.fromisoformat(report) + timedelta(days=35)).isoformat()
    return json.dumps(sub).encode()


def _scaled(body: bytes, factor: int) -> bytes:
    """`body`'s company facts with every value multiplied, so a statement shows whose it is."""
    facts = json.loads(body)
    for taxonomy in facts["facts"].values():
        for concept in taxonomy.values():
            for points in concept["units"].values():
                for p in points:
                    p["val"] = p["val"] * factor
    return json.dumps(facts).encode()


def _statement_rows() -> list[dict[str, Any]]:
    return _rows_of("market.security_statement")


def _rows_of(table: str) -> list[dict[str, Any]]:
    """The rows an upsert into `table` wrote, rebuilt from its column list and parameters."""
    out: list[dict[str, Any]] = []
    for sql, params in _inserts(table):
        columns = [c.strip() for c in sql.split("(", 1)[1].split(")", 1)[0].split(",")]
        for i in range(0, len(params) - len(params) % len(columns), len(columns)):
            out.append(dict(zip(columns, params[i : i + len(columns)], strict=True)))
    return out


def _chain(
    sec: Sec, tmp_path: Path, *, adopted: bool, interim: bool = True, quarterly: bool = False,
    factor: int = 10, leaves_out: str = "",
) -> dg.ExecuteInProcessResult:  # fmt: skip
    """`factor` is how many times the predecessor's figures are the successor's, and `leaves_out`
    a concept the successor does not state."""
    sub, facts = _successor_documents(interim=interim)
    if leaves_out:
        stated = json.loads(facts)
        for taxonomy in stated["facts"].values():
            taxonomy.pop(leaves_out, None)
        facts = json.dumps(stated).encode()
    sec.filer(SUCC, sub, None, facts)
    # AAPL's main document alone: the trimmed fixture's older page is Greif's, whose October year
    # would read into the merged calendar as a year-end change.
    predecessor = _without_pages(AAPL_SUB)
    if quarterly:
        predecessor = _with_10qs(predecessor, "2024-12-28", "2025-03-29")
    sec.filer(AAPL, predecessor, None, _scaled(AAPL_FACTS, factor))
    FILERS[:] = [(SUCC, ["s-new"])]
    if adopted:
        ANSWERS["from market.sec_predecessor p where p.adopted"] = [(SUCC, AAPL, CUTOFF, 1)]
    keys = sorted([K_SUCC, *([K_AAPL] if adopted else [])])
    return run(tmp_path, instance_with(*keys), keys, stage2=True)


def test_an_adopted_predecessor_s_history_is_read_into_its_successor(
    tmp_path: Path, sec: Sec
) -> None:
    """The successor gains the periods only its predecessor stated, all ending before the
    succession, and nothing the predecessor states for a later period."""
    alone = _chain(sec, tmp_path / "alone", adopted=False)
    assert alone.success, alone.get_step_failure_events()
    own = {(r["statement"], r["period_ending"], r["period_type"]) for r in _statement_rows()}
    CALLS.clear()

    chained = _chain(sec, tmp_path / "chained", adopted=True)
    assert chained.success, chained.get_step_failure_events()
    rows = _statement_rows()
    keys = {(r["statement"], r["period_ending"], r["period_type"]) for r in rows}
    gained = keys - own
    assert gained, "the predecessor added no period"
    assert all(str(k[1]) < CUTOFF.isoformat() for k in gained), sorted(gained)
    assert {r["security_id"] for r in rows} == {"s-new"}, "only the successor's securities"
    m = meta(chained, "sec_filing")
    assert (m["chain_read"], m["filers_parsed"], m["filers_parsed_with_predecessors"]) == (1, 1, 1)


@pytest.mark.parametrize("interim", [True, False])
def test_a_predecessor_never_takes_a_statement_its_successor_writes_alone(
    tmp_path: Path, sec: Sec, interim: bool
) -> None:
    """Measured 2026-12-05: Sohu's successor files 20-Fs, its predecessor filed 10-Qs, and read on
    one calendar the 10-Qs made the successor a quarterly filer, so its half years and computed
    quarters were retracted (57 statements in six successors). With no 10-Q of its own, this
    successor computes its quarters alone, and the predecessor's 10-Qs would take them."""
    alone = _chain(sec, tmp_path / "alone", adopted=False, interim=interim, quarterly=True)
    assert alone.success, alone.get_step_failure_events()
    own = {(r["statement"], str(r["period_ending"]), r["period_type"]) for r in _statement_rows()}
    assert own
    CALLS.clear()
    chained = _chain(sec, tmp_path / "chained", adopted=True, interim=interim, quarterly=True)
    assert chained.success, chained.get_step_failure_events()
    keys = {(r["statement"], str(r["period_ending"]), r["period_type"]) for r in _statement_rows()}
    assert own <= keys, sorted(own - keys)


def test_the_successor_s_own_figures_win_where_both_state_a_period(
    tmp_path: Path, sec: Sec
) -> None:
    """The predecessor's values are scaled by ten: a period the successor states (a comparative)
    keeps the successor's value, and only a period it does not state takes the predecessor's."""
    alone = _chain(sec, tmp_path / "alone", adopted=False)
    assert alone.success
    own = {
        (r["statement"], r["period_ending"], r["period_type"]): r["data"] for r in _statement_rows()
    }
    CALLS.clear()
    assert _chain(sec, tmp_path / "chained", adopted=True).success
    for r in _statement_rows():
        key = (r["statement"], r["period_ending"], r["period_type"])
        if key in own:
            assert r["data"] == own[key], (
                f"the predecessor's figure replaced the successor's: {key}"
            )


@pytest.mark.parametrize(("factor", "completed"), [(1, True), (10, False)])
def test_a_line_the_successor_leaves_out_comes_from_its_predecessor(
    tmp_path: Path, sec: Sec, factor: int, completed: bool
) -> None:
    """Broadcom's 2016, until 2027-01-02: the successor repeats part of a year its predecessor
    reported whole, and that part hid the rest. A predecessor of another size completes nothing."""
    left_out: dict[str, Any] = {"factor": factor, "leaves_out": "NetIncomeLoss"}
    assert _chain(sec, tmp_path / "alone", adopted=False, **left_out).success
    own = {(r["statement"], r["period_ending"], r["period_type"]) for r in _statement_rows()}
    CALLS.clear()
    assert _chain(sec, tmp_path / "chained", adopted=True, **left_out).success
    both = [
        r
        for r in _statement_rows()
        if r["statement"] == "income"
        and (r["statement"], r["period_ending"], r["period_type"]) in own
    ]
    before = [r for r in both if str(r["period_ending"]) < CUTOFF.isoformat()]
    after = [r for r in both if str(r["period_ending"]) >= CUTOFF.isoformat()]
    assert before and after, "the two state no period in common, or the successor none of its own"
    assert all(("net_income" in json.loads(r["data"])) == completed for r in before), before
    assert not any("net_income" in json.loads(r["data"]) for r in after), after


def test_the_predecessor_s_filings_join_the_filing_list_up_to_the_succession(
    tmp_path: Path, sec: Sec
) -> None:
    """Filed under the predecessor's CIK, so a reader opens AAPL's own archive; none after the
    succession, when the successor reports for the company."""
    assert _chain(sec, tmp_path, adopted=True).success
    rows = _rows_of("market.security_filing")
    theirs = [r for r in rows if "/edgar/data/320193/" in str(r["report_url"])]
    assert theirs, "no filing of the predecessor's was written"
    assert all(str(r["filing_date"]) < CUTOFF.isoformat() for r in theirs)
    assert {r["security_id"] for r in theirs} == {"s-new"}
    mine = [r for r in rows if "/edgar/data/999/" in str(r["report_url"])]
    assert mine and all(str(r["filing_date"]) >= CUTOFF.isoformat() for r in mine)


def test_a_predecessor_s_partition_parses_its_head_once(tmp_path: Path, sec: Sec) -> None:
    """Both keys in one run: the predecessor's key is not a filer of its own (no equity holds its
    CIK) and parses the successor, which is parsed once."""
    result = _chain(sec, tmp_path, adopted=True)
    assert result.success
    m = meta(result, "sec_statement")
    assert (m["filers_parsed"], m.get("filers_not_mapped", 0)) == (1, 0)
    assert len([p for sql, p in CALLS if sql.startswith("delete from market.fiscal_calendar")]) == 1


def test_a_predecessor_whose_documents_are_not_held_leaves_the_successor_as_it_is(
    tmp_path: Path, sec: Sec
) -> None:
    """Adopted, not fetched yet (its key joins the grid after the adoption): the successor is not
    parsed at all, so nothing it holds is retracted on a history read half."""
    sub, facts = _successor_documents()
    sec.filer(SUCC, sub, None, facts)
    FILERS[:] = [(SUCC, ["s-new"])]
    ANSWERS["from market.sec_predecessor p where p.adopted"] = [(SUCC, AAPL, CUTOFF, 1)]
    result = run(tmp_path, instance_with(K_SUCC), [K_SUCC], stage2=True)
    assert result.success
    assert meta(result, "sec_filing")["chain_not_held"] == 1
    writes = [sql for sql, _ in CALLS if sql.startswith(("insert", "delete", "update"))]
    assert not writes, writes


def test_an_adopted_predecessor_is_asked_like_a_filer(tmp_path: Path, sec: Sec) -> None:
    """No equity holds AAPL's CIK here, and its documents are still fetched."""
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), AAPL_FACTS)
    FILERS[:] = [(SUCC, ["s-new"])]
    ANSWERS["from market.sec_predecessor p where p.adopted"] = [(SUCC, AAPL, CUTOFF, 1)]
    result = run(tmp_path, instance_with(K_AAPL), [K_AAPL])
    assert result.success
    m = meta(result, "raw_sec_companyfacts")
    assert (m["not_askable"], m["companyfacts_answered"]) == (0, 1)


# --- finding the earlier CIK ---------------------------------------------------------------------
#
# ExxonMobil's succession as SEC served it on 2026-12-05 (library fixtures, `sec/succession/`).

SUCC_FX = FIXTURES / "succession"
XOM, XOM_OLD = 2115436, 34088
K_XOM = cik_key(XOM)
XOM_ACC = "0001193125-26-291990"
XOM_DAY = date(2026, 7, 1)
SEARCH = (SUCC_FX / "deregistrations_2026-06-26_2026-08-05.trimmed.json").read_bytes()
EMPTY_PAGE = json.dumps({"hits": {"total": {"value": 211}, "hits": []}}).encode()
XOM_NEW_FACTS = (SUCC_FX / "companyfacts_CIK0002115436.trimmed.json").read_bytes()
XOM_OLD_FACTS = (SUCC_FX / "companyfacts_CIK0000034088.trimmed.json").read_bytes()
SUCCESSIONS_MARK = "with own as"
ELSEWHERE_MARK = "select predecessor_cik, successor_cik from market.sec_predecessor where adopted"


def _exxon(sec: Sec) -> None:
    start, end = XOM_DAY - timedelta(days=5), XOM_DAY + timedelta(days=35)
    forms = sec_succession.DEREGISTRATION_FORMS
    sec.answers[sec_edgar.deregistration_search_url(forms, start, end)] = (200, SEARCH)
    sec.answers[sec_edgar.deregistration_search_url(forms, start, end, 100)] = (200, EMPTY_PAGE)
    sec.answers[sec_edgar.filing_index_html_url(XOM, XOM_ACC)] = (
        200,
        (SUCC_FX / "index_0001193125-26-291990_8k12b.htm").read_bytes(),
    )
    sec.answers[
        sec_edgar.archive_url("/Archives/edgar/data/2115436/000119312526291990/d71068d8k12b.htm")
    ] = (200, (SUCC_FX / "8k12b_0001193125-26-291990.trimmed.htm").read_bytes())
    sec.answers[sec_edgar.companyfacts_url(XOM_OLD)] = (200, XOM_OLD_FACTS)
    sec.filer(XOM, _without_pages(AAPL_SUB), None, XOM_NEW_FACTS)
    FILERS[:] = [(XOM, ["s-xom"])]
    ANSWERS[SUCCESSIONS_MARK] = [(XOM, XOM_ACC, "8-K12B", XOM_DAY)]
    ANSWERS["from market.listing l"] = [(XOM, ["XOM"])]


def run_succession(
    tmp_path: Path,
    instance: dg.DagsterInstance,
    keys: Sequence[str],
    *,
    config: dict[str, Any] | None = None,
) -> dg.ExecuteInProcessResult:
    single = len(keys) == 1
    return dg.materialize(
        [sec_raw.raw_sec_filer, sec_succession_defs.raw_sec_succession,
         sec_succession_defs.sec_predecessor],
        instance=instance,
        partition_key=keys[0] if single else None,
        tags=None
        if single
        else {ASSET_PARTITION_RANGE_START_TAG: keys[0], ASSET_PARTITION_RANGE_END_TAG: keys[-1]},
        run_config={"ops": {"raw_sec_succession": {"config": config or {}}}},
        resources={
            "postgres": FakePostgres(),
            "parquet_io": ParquetIOManager(str(tmp_path)),
            "raw_store": RawStore(base_path=str(tmp_path)),
        },
        raise_on_error=False,
    )  # fmt: skip


def _verdicts() -> list[list[Any]]:
    return [p for sql, p in CALLS if sql.startswith("insert into market.sec_predecessor")]


def test_a_successor_is_checked_and_its_predecessor_adopted(tmp_path: Path, sec: Sec) -> None:
    """The search, the 8-K12B and the one candidate's company facts, then 230 of 230 values equal
    before the succession: Exxon Mobil Corp is adopted."""
    _exxon(sec)
    result = run_succession(tmp_path, instance_with(K_XOM), [K_XOM])
    assert result.success, result.get_step_failure_events()
    m = meta(result, "raw_sec_succession")
    assert (m["successors"], m["checked"], m["due_never"], m["candidates_fetched"]) == (1, 1, 1, 1)
    assert sec_edgar.companyfacts_url(XOM_OLD) in sec.calls
    [deleted] = [p for sql, p in CALLS if sql.startswith("delete from market.sec_predecessor")]
    assert deleted == [XOM]
    [verdict] = _verdicts()
    assert verdict == [
        XOM, XOM_OLD, XOM_DAY, "8-K12B", XOM_ACC, "EXXON MOBIL CORP", 230, 230, True, True,
        "sec-fts",
    ]  # fmt: skip
    p = meta(result, "sec_predecessor")
    assert (p["successors_measured"], p["verified"], p["adopted"]) == (1, 1, 1)


def test_a_filer_that_is_no_successor_asks_nothing(tmp_path: Path, sec: Sec) -> None:
    sec.filer(XOM, _without_pages(AAPL_SUB), None, XOM_NEW_FACTS)
    FILERS[:] = [(XOM, ["s-xom"])]
    result = run_succession(tmp_path, instance_with(K_XOM), [K_XOM])
    assert result.success
    assert [c for c in sec.calls if "search-index" in c or "Archives" in c] == []
    assert meta(result, "raw_sec_succession")["successors"] == 0
    assert _verdicts() == []


def test_a_successor_with_an_adopted_predecessor_is_not_asked_again(
    tmp_path: Path, sec: Sec
) -> None:
    """A succession is a past event: once adopted, nothing is asked unless forced."""
    _exxon(sec)
    ANSWERS[ELSEWHERE_MARK] = [(XOM_OLD, XOM)]
    result = run_succession(tmp_path, instance_with(K_XOM), [K_XOM])
    assert result.success
    assert meta(result, "raw_sec_succession")["not_due"] == 1
    assert not [c for c in sec.calls if "search-index" in c]
    forced = run_succession(tmp_path, instance_with(K_XOM), [K_XOM], config={"force": True})
    assert meta(forced, "raw_sec_succession")["checked"] == 1


def test_a_predecessor_another_successor_adopted_is_not_adopted_twice(
    tmp_path: Path, sec: Sec
) -> None:
    """Exxon Mobil Corp verifies here too, and stays unadopted: one history, one company."""
    _exxon(sec)
    ANSWERS[ELSEWHERE_MARK] = [(XOM_OLD, 777)]
    result = run_succession(tmp_path, instance_with(K_XOM), [K_XOM])
    assert result.success
    [verdict] = _verdicts()
    assert verdict[8:10] == [True, False], "verified, not adopted"
    assert meta(result, "sec_predecessor")["adopted_elsewhere"] == 1


def test_a_candidate_whose_figures_differ_is_recorded_and_not_adopted(
    tmp_path: Path, sec: Sec
) -> None:
    """Norbord for West Fraser: the name matched, the figures did not. The row stays, verified
    false, so the refusal and its numbers are visible."""
    _exxon(sec)
    sec.answers[sec_edgar.companyfacts_url(XOM_OLD)] = (200, _scaled(XOM_OLD_FACTS, 3))
    result = run_succession(tmp_path, instance_with(K_XOM), [K_XOM])
    assert result.success
    [verdict] = _verdicts()
    # One value is zero, and zero scaled is still zero: 1 of 230, far below 30%.
    assert verdict[6:10] == [230, 1, False, False]
    assert meta(result, "sec_predecessor")["adopted"] == 0


def test_a_refused_search_stops_the_run_and_files_nothing(tmp_path: Path, sec: Sec) -> None:
    _exxon(sec)
    start, end = XOM_DAY - timedelta(days=5), XOM_DAY + timedelta(days=35)
    url = sec_edgar.deregistration_search_url(sec_succession.DEREGISTRATION_FORMS, start, end)
    sec.answers[url] = sec_edgar.SecRefused(429, url)
    result = run_succession(tmp_path, instance_with(K_XOM), [K_XOM])
    assert result.success
    m = meta(result, "raw_sec_succession")
    assert (m["unasked"], m["throttled"], m.get("checked", 0)) == (1, 1, 0)
    assert _verdicts() == []


@pytest.mark.parametrize(
    ("stored_rows", "adopted", "force", "want"),
    [
        ([], False, False, "never"),
        ([{"fetched_at": "2026-11-20T00:00:00+00:00"}], False, False, None),
        ([{"fetched_at": "2026-08-01T00:00:00+00:00"}], False, False, "recheck"),
        ([{"fetched_at": "2026-08-01T00:00:00+00:00"}], True, False, None),
        ([], True, True, "forced"),
    ],
)
def test_a_succession_check_is_due_for_one_reason(
    stored_rows: list[dict[str, Any]], adopted: bool, force: bool, want: str | None
) -> None:
    now = datetime(2026, 12, 5, tzinfo=UTC)
    assert sec_succession_defs.check_due(stored_rows, adopted=adopted, now=now, force=force) == want


def test_a_restatement_the_predecessor_filed_after_the_succession_is_not_read(
    tmp_path: Path, sec: Sec
) -> None:
    """Apache kept filing as APA's subsidiary, restating its earlier years as a subsidiary. Such a
    figure, for a period before the succession the successor never stated, must not be read: only
    what the predecessor filed before the succession is its history."""
    sub, facts = _successor_documents()
    mine = json.loads(facts)
    stated = {
        (c, p.get("start"), p["end"])
        for t in mine["facts"].values()
        for c, node in t.items()
        for pts in node["units"].values()
        for p in pts
    }
    theirs = json.loads(AAPL_FACTS)
    marker = 123456789
    planted = False
    for t in theirs["facts"].values():
        for c, node in t.items():
            for pts in node["units"].values():
                for p in list(pts):
                    early = p["end"] < CUTOFF.isoformat() and p["filed"] < CUTOFF.isoformat()
                    if planted or not early or (c, p.get("start"), p["end"]) in stated:
                        continue
                    pts.append({**p, "val": marker, "filed": "2026-02-01", "accn": "x-later"})
                    planted = True
    assert planted, "the fixture has no period only the predecessor stated"
    sec.filer(SUCC, sub, None, facts)
    sec.filer(AAPL, _without_pages(AAPL_SUB), None, json.dumps(theirs).encode())
    FILERS[:] = [(SUCC, ["s-new"])]
    ANSWERS["from market.sec_predecessor p where p.adopted"] = [(SUCC, AAPL, CUTOFF, 1)]
    keys = sorted([K_SUCC, K_AAPL])
    assert run(tmp_path, instance_with(*keys), keys, stage2=True).success
    data = [str(r["data"]) for r in _statement_rows()]
    assert data, "no statement was written"
    assert not [d for d in data if str(marker) in d], "a later restatement was read as history"


CONTRACT_REVENUE = "RevenueFromContractWithCustomerExcludingAssessedTax"


def _with_a_larger_whole(body: bytes) -> bytes:
    """Apple's facts, with half as much again tagged `Revenues` for every period it states."""
    facts = json.loads(body)
    gaap = facts["facts"]["us-gaap"]
    whole = json.loads(json.dumps(gaap[CONTRACT_REVENUE]))
    for points in whole["units"].values():
        for p in points:
            p["val"] = p["val"] * 1.5
    gaap["Revenues"] = whole
    return json.dumps(facts).encode()


@pytest.mark.parametrize("yahoo_says_contract", [False, True])
def test_a_company_s_revenue_is_read_as_the_whole_unless_yahoo_says_otherwise(
    tmp_path: Path, sec: Sec, yahoo_says_contract: bool
) -> None:
    contract = {
        date.fromisoformat(p["end"]): float(p["val"])
        for p in json.loads(AAPL_FACTS)["facts"]["us-gaap"][CONTRACT_REVENUE]["units"]["USD"]
        if p["fp"] == "FY" and p["form"] == "10-K" and 345 <= _days(p) <= 385
    }
    end = max(contract)
    if yahoo_says_contract:
        ANSWERS["join market.metric_source_field f on"] = [
            ("s-a1", "revenue", "annual", end, str(contract[end]), 1)
        ]
    sec.filer(AAPL, AAPL_SUB, (AAPL_PAGE, 200, A_PAGE), _with_a_larger_whole(AAPL_FACTS))
    result = run(tmp_path, instance_with(K_AAPL), [K_AAPL], stage2=True)
    assert result.success, result.get_step_failure_events()
    [served] = {
        json.loads(r["data"])["revenue"]
        for r in _statement_rows()
        if (r["statement"], r["period_type"], str(r["period_ending"]))
        == ("income", "annual", end.isoformat())
    }
    assert served == contract[end] * (1.0 if yahoo_says_contract else 1.5)
    m = meta(result, "sec_statement")
    assert m["revenue_is_contract" if yahoo_says_contract else "revenue_is_whole"] == 1


def _days(point: dict[str, Any]) -> int:
    return (date.fromisoformat(point["end"]) - date.fromisoformat(point["start"])).days
