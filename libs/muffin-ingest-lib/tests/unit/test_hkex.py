"""HKEXnews's report list, its refusals and the lane's rows (Phase 6c step 10).

`tests/fixtures/hkex/list_20260409.json` is the whole market's answer for 2026-04-09 as HKEXnews
served it on 2026-12-23: 19 reports, Tencent's with its bonds and its renminbi counter.
Re-capture: tests/fixtures/capture.md.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest

from muffin_ingest.facets import hkex as fh
from muffin_ingest.providers import hkex

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "hkex"
LIST = (FIXTURES / "list_20260409.json").read_bytes()
TENCENT = "/listedco/listconews/sehk/2026/0409/2026040901231.pdf"


def answer(**changes: Any) -> bytes:
    return json.dumps({**json.loads(LIST), **changes}).encode()


# ── The list ───────────────────────────────────────────────────────────────────────────────────


def test_the_list_names_each_report_with_every_code_it_is_on() -> None:
    reports = fh.parse_list(LIST)
    assert len(reports) == 19
    tencent = next(r for r in reports if "00700" in r.codes)
    assert tencent.accession == "2026040901231"
    assert tencent.path == TENCENT
    assert tencent.filed == date(2026, 4, 9)  # `09/04/2026` is 9 April
    assert "80700" in tencent.codes
    assert tencent.is_annual


def test_a_list_cut_short_is_never_read_as_a_short_list() -> None:
    with pytest.raises(fh.ListCutShort):
        fh.parse_list(answer(hasNextRow=True))
    with pytest.raises(fh.ListCutShort):
        fh.parse_list(answer(recordCnt=2762))


def test_a_day_with_no_report_is_an_empty_list() -> None:
    assert fh.parse_list(answer(result="[]", recordCnt=0)) == []


@pytest.mark.parametrize(
    ("title", "file_type", "annual"),
    [
        ("ANNUAL REPORT 2025", "PDF", True),
        ("Annual Report 2025/26", "PDF", True),
        ("SUPPLEMENTAL INFORMATION TO THE 2024 ANNUAL REPORT", "PDF", False),
        ("Clarification on the Annual Report 2024", "PDF", False),
        ("2024 Separate Financial Statements", "PDF", False),  # Prada's parent company alone
        ("Annual Report 2007", "MULTI-FILES", False),
    ],
)
def test_what_is_an_annual_report_in_one_file(title: str, file_type: str, annual: bool) -> None:
    report = fh.Report("1", ("00700",), title, "/x.pdf", date(2026, 1, 1), file_type)
    assert report.is_annual is annual


def test_a_report_speaks_for_our_filers_alone() -> None:
    filers = {"00700": fh.Filer("00700", ("s-tencent",)), "09999": fh.Filer("09999", ("s-x",))}
    ours = fh.of_our_filers(fh.parse_list(LIST), filers)
    assert [(r.accession, ids) for r, ids in ours] == [("2026040901231", ("s-tencent",))]


def test_a_filing_row_never_carries_what_reading_it_found() -> None:
    filers = {"00700": fh.Filer("00700", ("s-1", "s-2"))}
    rows = fh.filing_rows(fh.of_our_filers(fh.parse_list(LIST), filers))
    assert [r["security_id"] for r in rows] == ["s-1", "s-2"]
    assert rows[0] == {
        "security_id": "s-1",
        "accession_number": "2026040901231",
        "report_type": "AR",
        "filing_date": "2026-04-09",
        "report_url": f"https://www1.hkexnews.hk{TENCENT}",
        "source_code": "hkex",
        "is_xbrl": False,
    }
    # A list read again must not blank these.
    assert not {"report_date", "segments_parsed_at", "segment_parser_version"} & set(rows[0])


def test_a_filing_s_path_is_its_link_s() -> None:
    filing = fh.Filing("1", date(2026, 4, 9), hkex.public_url(TENCENT), ("s",), True)
    assert filing.path == TENCENT


# ── What is held ───────────────────────────────────────────────────────────────────────────────


def test_the_newest_finished_fetch_is_the_one_held() -> None:
    rows = [
        {"accession": "a", "outcome": "answered", "fetched_at": "2026-12-24T02:00", "run_id": "2"},
        {"accession": "a", "outcome": "too_large", "fetched_at": "2026-12-24T01:00", "run_id": "1"},
        {"accession": "b", "outcome": "absent", "fetched_at": "2026-12-24T01:00", "run_id": "1"},
    ]
    held = fh.held_reports(rows)
    assert (held["a"].outcome, held["a"].run_id) == ("answered", "2")
    assert held["b"].outcome == "absent"


# ── The vocabulary ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("missing", ["heading", "label", "concept", "axes"])
def test_a_vocabulary_not_seeded_yet_reads_nothing(missing: str) -> None:
    rules = [(r, "x", "revenue") for r in ("heading", "label", "concept") if r != missing]
    axes = [] if missing == "axes" else [("business", "hkex:segments")]
    assert fh.build_vocabulary(rules, axes) is None


# ── The requests ───────────────────────────────────────────────────────────────────────────────


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> list[httpx.Request]:
    """HKEXnews answering whatever `RESPONSE` holds; the requests it was sent."""
    asked: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        asked.append(request)
        status, body, headers = RESPONSE["now"]
        return httpx.Response(status, content=body, headers=headers)

    client = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **k: client(transport=httpx.MockTransport(handle), **k)
    )
    return asked


RESPONSE: dict[str, tuple[int, bytes, dict[str, str]]] = {}


def test_a_year_is_asked_for_the_whole_market_at_once(served: list[httpx.Request]) -> None:
    RESPONSE["now"] = (200, LIST, {})
    got = hkex.report_list(2026)
    assert got.document.body == LIST  # the bytes as served
    query = dict(served[0].url.params)
    assert (query["stockId"], query["fromDate"], query["toDate"]) == ("-1", "20260101", "20261231")
    assert (query["t1code"], query["t2code"], query["lang"]) == ("40000", "40100", "EN")


def test_a_page_in_place_of_the_list_is_a_refusal(served: list[httpx.Request]) -> None:
    RESPONSE["now"] = (200, b"<html>busy</html>", {})
    with pytest.raises(hkex.HkexRefused):
        hkex.report_list(2026)


def test_a_missing_report_is_an_absence_and_any_other_status_a_refusal(
    served: list[httpx.Request],
) -> None:
    RESPONSE["now"] = (404, b"<html>not found</html>", {})
    assert hkex.report(TENCENT, max_bytes=100).status == 404
    RESPONSE["now"] = (503, b"", {})
    with pytest.raises(hkex.HkexRefused, match="503"):
        hkex.report(TENCENT, max_bytes=100)


def test_a_page_in_place_of_a_report_is_a_refusal(served: list[httpx.Request]) -> None:
    RESPONSE["now"] = (200, b"<html>busy</html>", {})
    with pytest.raises(hkex.HkexRefused, match="no PDF"):
        hkex.report(TENCENT, max_bytes=100)


def test_a_report_over_the_limit_is_not_read(served: list[httpx.Request]) -> None:
    RESPONSE["now"] = (200, b"%PDF-1.7 " + b"x" * 200, {})
    got = hkex.report(TENCENT, max_bytes=100)
    assert (got.too_large, got.document.body) == (True, b"")
    row = fh.report_row(got, accession="1", run_id="r")
    assert row["outcome"] == "too_large"


def test_a_report_behind_leading_bytes_is_still_a_pdf() -> None:
    assert hkex.is_pdf(b"\r\n\r\n%PDF-1.4")
    assert not hkex.is_pdf(b"<html>")
