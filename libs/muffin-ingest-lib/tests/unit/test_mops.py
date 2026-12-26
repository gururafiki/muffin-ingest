"""MOPS's report list and refusal (Phase 6c step 8b).

`tests/fixtures/mops/list_2317.html` is Hon Hai's whole list as MOPS served it on 2026-12-13 (year
left blank: every report since FY2013, 171 files), big5. `list_2801.html` is Chang Hwa Bank's, of
2026-12-26, and `menu_2881.html` what MOPS answered for Fubon Financial on 2026-12-19, before the
request said it wants the company itself. Re-capture: tests/fixtures/capture.md.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from muffin_ingest.facets import mops as fm
from muffin_ingest.providers import mops
from muffin_ingest.providers.documents import Document

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "mops"


def listing_of(name: str) -> fm.Listing:
    return fm.parse_list((FIXTURES / name).read_bytes())


def hon_hai() -> fm.Listing:
    return listing_of("list_2317.html")


def test_the_list_names_every_annual_consolidated_report_since_ifrs() -> None:
    listing = hon_hai()
    annual = listing.annual
    assert [r.year for r in annual] == list(range(2013, 2026))
    assert annual[-1] == fm.Report(
        filename="202504_2317_AI1.pdf",
        code="2317",
        year=2025,
        quarter=4,
        edition="AI1",
        size=4_939_006,
        uploaded=date(2026, 3, 16),
    )
    # The quarterly, English and parent-only files are listed and never read.
    assert {r.edition for r in listing.reports} >= {"AI1", "AIA", "AI3", "AIC"}
    assert all(r.quarter == 4 and r.edition == "AI1" for r in annual)


def test_a_roc_upload_date_is_its_gregorian_date() -> None:
    by_name = {r.filename: r for r in hon_hai().reports}
    assert by_name["201304_2317_AI1.pdf"].uploaded == date(2014, 3, 31)


def test_the_calendar_is_read_from_its_field_not_from_a_substring() -> None:
    assert hon_hai().calendar
    page = "<html>公司名稱：x<br>會計期間：\n非曆年制<br></html>".encode("cp950")
    assert not fm.parse_list(page).calendar


def test_a_report_uploaded_on_or_after_the_fetch_day_is_fetched_again() -> None:
    report = next(r for r in hon_hai().reports if r.filename == "202504_2317_AI1.pdf")
    on_the_day = fm.Held("answered", datetime(2026, 3, 16, 12, tzinfo=UTC).isoformat(), "r1")
    the_day_after = fm.Held("answered", datetime(2026, 3, 17, 1, tzinfo=UTC).isoformat(), "r1")
    assert fm.reuploaded(report, on_the_day)
    assert not fm.reuploaded(report, the_day_after)
    assert not fm.reuploaded(report, None)


def test_the_refusal_page_is_recognised_by_its_text() -> None:
    page = "<html><body>查詢過量，請稍後再查詢!</body></html>".encode("cp950")
    assert mops.refused(page)
    assert not mops.refused((FIXTURES / "list_2317.html").read_bytes())
    # A PDF is never decoded as a page, whatever its bytes hold.
    assert not mops.refused(b"%PDF-1.7 " + "查詢過量".encode("cp950"))


def test_a_filing_row_is_written_only_for_the_annual_reports() -> None:
    rows = fm.filing_rows(["s-2317"], hon_hai())
    assert len(rows) == 13
    newest = max(rows, key=lambda r: r["report_date"])
    assert newest == {
        "security_id": "s-2317",
        "accession_number": "202504_2317_AI1.pdf",
        "report_type": "AI1",
        "report_date": "2025-12-31",
        "filing_date": "2026-03-16",
        "report_url": (
            "https://doc.twse.com.tw/server-java/t57sb01"
            "?step=9&kind=A&co_id=2317&filename=202504_2317_AI1.pdf"
        ),
        "source_code": "mops",
        "is_xbrl": False,
    }


def test_a_company_with_nothing_to_consolidate_files_an_individual_report() -> None:
    """Chang Hwa Bank consolidated nothing for 2016 and 2017: those years' reports are `AI2`. The
    parent-only reports of the other years (`AI3`) are not the company's own statement."""
    annual = listing_of("list_2801.html").annual
    assert [r.year for r in annual] == list(range(2013, 2026))
    assert {r.year for r in annual if r.edition == "AI2"} == {2016, 2017}
    assert {r.edition for r in annual} == {"AI1", "AI2"}
    rows = fm.filing_rows(["s-2801"], listing_of("list_2801.html"))
    assert {r["report_type"] for r in rows if r["report_date"] == "2017-12-31"} == {"AI2"}


@pytest.mark.parametrize("order", [("AI1", "AI2"), ("AI2", "AI1")])
def test_the_consolidated_report_is_the_years_where_both_are_listed(order: tuple[str, str]) -> None:
    both = [
        fm.Report(f"202004_2801_{ed}.pdf", "2801", 2020, 4, ed, 1, date(2021, 3, 1)) for ed in order
    ]
    assert [r.edition for r in fm.Listing(both, True).annual] == ["AI1"]


def test_the_menu_of_a_group_names_no_report() -> None:
    menu = listing_of("menu_2881.html")
    assert not menu.reports and not menu.calendar


def test_the_list_is_asked_for_the_company_itself(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[str] = []

    def request(method: str, url: str, **_: object) -> mops.Answer:
        asked.append(url)
        document = Document(
            url=url, body=b"", content_type="text/html", fetched_at=datetime.now(UTC)
        )
        return mops.Answer(document, 200)

    monkeypatch.setattr(mops, "_request", request)
    answer = mops.report_list("2881")
    assert "co_id=2881&" in asked[0] and "check2858=Y" in asked[0]
    assert answer.document.url == mops.public_list_url("2881")
    assert "check2858=Y" in answer.document.url
