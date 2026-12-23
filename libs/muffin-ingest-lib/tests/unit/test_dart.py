"""DART's registry, filing lists and archives (Korea's segment lane).

Fixtures captured 2026-11-16 through http-cache from the node (`fixtures/dart/`): Samsung
Electronics' `list.json` page 1 (corp code 00126380, 47 periodic filings since 2015) and its FY2014
annual report's archive. DART's refusal bodies are the forms the edge recorded (`dart.ts`): they
arrive with HTTP 200.

Copied 2026-12-22 from the node's raw files (`raw_dart_filings/01288827.parquet`): HPSP's FY2025
annual report's archive. HPSP files separate statements only: every figure is qualified
`ConsolidatedAndSeparateFinancialStatementsAxis = SeparateMember`.

Trimmed 2026-12-22 from the node's raw files: Shinhan's (`00382199`, rcept 20261007000218) and
Hana's (`00547583`, rcept 20260814004019) FY2025 annual reports, cut to their segment tables: every
fact of a concept tagged on a segment context, with its undimensioned and column figures, the
contexts and units those facts use, and a label linkbase holding those concepts' standard Korean
labels. Shinhan tags no total-income line; Hana labels its own 총영업이익. Woori's (`01350869`,
rcept 20260313001235) the same way, 2026-12-23. EACH FACT SITS IN THE ORDER ITS CONTEXT IS FIRST
USED IN THE FULL INSTANCE: the reader keeps the first of equally ranked totals, and a first trim
that put the segment-total column before the consolidated context made Woori reconcile by accident.
"""

from __future__ import annotations

import io
import json
import re
import zipfile
from datetime import UTC, datetime
from pathlib import Path

import pytest

from muffin_ingest.facets import dart as fd
from muffin_ingest.facets import segments
from muffin_ingest.facets.segments import AxisSpec, ConceptSpec, MemberRole
from muffin_ingest.providers import dart
from muffin_ingest.providers.documents import Document

FIXTURES = Path(__file__).parent.parent / "fixtures" / "dart"
SAMSUNG_LIST = (FIXTURES / "samsung_list_p1.json").read_bytes()
SAMSUNG_2015 = (FIXTURES / "samsung_20150331002915.zip").read_bytes()
HPSP_FY2025 = (FIXTURES / "hpsp_20260319000776.zip").read_bytes()
SHINHAN_FY2025 = (FIXTURES / "shinhan_20261007000218.zip").read_bytes()
HANA_FY2025 = (FIXTURES / "hana_20260814004019.zip").read_bytes()
WOORI_FY2025 = (FIXTURES / "woori_20260313001235.zip").read_bytes()
VOCABULARY = json.loads((FIXTURES.parent / "segments" / "vocabulary.json").read_bytes())
AXES = [AxisSpec(**a) for a in VOCABULARY["axes"]]
CONCEPTS = [ConceptSpec(**c) for c in VOCABULARY["concepts"]]
ROLES = [MemberRole(r["member_code"], r["class"]) for r in VOCABULARY["member_roles"]]
NO_FILE = (
    '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n'
    "<result><status>014</status><message>파일이 존재하지 않습니다</message></result>"
).encode()
NO_DATA = '{"status":"013","message":"조회된 데이타가 없습니다."}'.encode()
LIMIT = '{"status":"020","message":"요청 제한을 초과하였습니다."}'.encode()


def _zip(entries: dict[str, bytes]) -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for name, body in entries.items():
            z.writestr(name, body)
    return out.getvalue()


def _answer(body: bytes, status: int = 200, too_large: bool = False) -> dart.Answer:
    document = Document(
        url="https://opendart.fss.or.kr/api/x?crtfc_key=REDACTED",
        body=body,
        content_type="application/json",
        fetched_at=datetime(2026, 11, 16, tzinfo=UTC),
    )
    return dart.Answer(document=document, status=status, too_large=too_large)


def test_the_registry_maps_a_listed_company_s_stock_code_to_its_corp_code() -> None:
    """`corpCode.xml` is one ZIP of every filer; only a listed one carries a stock code, and the
    first corp code a stock code names is kept."""
    xml = (
        "<result>"
        "<list><corp_code>00126380</corp_code><corp_name>삼성전자</corp_name>"
        "<stock_code>005930</stock_code><modify_date>20250101</modify_date></list>"
        "<list><corp_code>00999999</corp_code><corp_name>비상장</corp_name>"
        "<stock_code> </stock_code></list>"
        "<list><corp_code>00144164</corp_code><stock_code>018670</stock_code></list>"
        "<list><corp_code>00000001</corp_code><stock_code>018670</stock_code></list>"
        # KRX's alphanumeric codes for new listings (Samsung Epis Holdings, 2024).
        "<list><corp_code>01960063</corp_code><stock_code>0126Z0</stock_code></list>"
        "</result>"
    ).encode()
    assert fd.corp_codes(_zip({"CORPCODE.xml": xml})) == {
        "005930": "00126380",
        "018670": "00144164",
        "0126Z0": "01960063",
    }
    with pytest.raises(ValueError, match="no XML"):
        fd.corp_codes(_zip({"readme.txt": b"x"}))


def test_a_filing_list_names_each_filing_with_its_receipt_date() -> None:
    page = fd.parse_filings(SAMSUNG_LIST)
    assert (page.status, page.answered, page.total_pages, len(page.filed)) == ("000", True, 1, 47)
    annual = [f for f in page.filed if f.is_annual]
    assert annual[0] == fd.Filed("20260310002820", "사업보고서 (2025.12)", "2026-03-10")
    assert {f.rcept_no for f in annual} >= {"20150331002915", "20250311001085"}
    assert all("사업보고서" in f.report_name for f in annual)
    # 반기보고서 and 분기보고서 (half-year, quarter) are listed too, with no 11011 archive.
    assert len(annual) < len(page.filed)


def test_dart_saying_no_data_is_an_answer_and_any_other_status_a_refusal() -> None:
    """`013` is "no data", an answer about the company. `020` is the daily request limit: a filing
    list refused must not read as a company that never filed."""
    assert fd.parse_filings(NO_DATA) == fd.FilingsPage("013", (), 0)
    assert fd.parse_filings(NO_DATA).answered
    assert not fd.parse_filings(LIMIT).answered
    assert not fd.parse_filings(b"<html>maintenance</html>").answered
    assert fd.list_outcome(_answer(SAMSUNG_LIST)) == "answered"
    assert fd.list_outcome(_answer(NO_DATA)) == "answered"
    assert fd.list_outcome(_answer(LIMIT)) == "refused"
    assert fd.list_outcome(_answer(b"", status=404)) == "absent"


def test_an_archive_is_a_zip_dart_saying_no_or_neither() -> None:
    """Status 014 arrives as XML from an archive endpoint, 013 as JSON from a list: the edge held a
    backlog's head for 143 runs knowing only the JSON form."""
    assert fd.classify(SAMSUNG_2015) == "zip"
    assert fd.classify(NO_FILE) == "dart_says_no"
    assert fd.classify(NO_DATA) == "dart_says_no"
    assert fd.classify(b'{"status":"000"}') == "not_zip"
    assert fd.classify(b"<html>error</html>") == "not_zip"
    assert fd.archive_outcome(_answer(SAMSUNG_2015)) == "answered"
    assert fd.archive_outcome(_answer(NO_FILE)) == "absent"
    assert fd.archive_outcome(_answer(b"<html/>")) == "not_zip"
    assert fd.archive_outcome(_answer(b"", status=404)) == "absent"
    assert fd.archive_outcome(_answer(b"", too_large=True)) == "too_large"


def test_the_instance_is_the_archive_s_xbrl_entry(monkeypatch: pytest.MonkeyPatch) -> None:
    instance = fd.instance_of(SAMSUNG_2015)
    assert instance is not None and len(instance) == 297_908
    assert b"<xbrli:xbrl" in instance[:4000] or b"<xbrl" in instance[:4000]
    assert fd.instance_of(_zip({"report.xml": b"<a/>"})) is None
    monkeypatch.setattr(fd, "MAX_INSTANCE_BYTES", 10)
    with pytest.raises(fd.TooLarge):
        fd.instance_of(_zip({"x.XBRL": b"0123456789ab"}))


def _annual_revenue_splits(text: str) -> dict[tuple[str, str], tuple[float, float | None]]:
    """The placed annual revenue figures, keyed (axis, member) to (value, reconciled to)."""
    return {
        (f.axis, f.member_code): (f.value, f.reconciled_to)
        for f in segments.segment_facts_from(text, AXES, CONCEPTS, ROLES)
        if f.metric_code == "revenue"
        and f.partition_id
        and f.period_type == "annual"
        and f.period_ending == "2025-12-31"
        and not f.parent_member
    }


def test_a_company_filing_separate_statements_only_is_read_from_them() -> None:
    """HPSP has no subsidiaries, so its separate statements are its statement. Pinned to
    `ConsolidatedMember`, every figure was refused; read as the statement, its FY2025 geography and
    product splits each add up to its own revenue, 172,964,572,000 won."""
    instance = fd.instance_of(HPSP_FY2025)
    assert instance is not None
    assert _annual_revenue_splits(segments.text_of(instance)) == {}
    text, separate_only = fd.statement_text(instance)
    assert separate_only
    total = 172_964_572_000
    splits = _annual_revenue_splits(text)
    geography = {m: v for (a, m), v in splits.items() if a == "ifrs-full:GeographicalAreasAxis"}
    assert geography == {
        "ifrs-full:CountryOfDomicileMember": (3_872_497_000, total),
        "ifrs-full:ForeignCountriesMember": (169_092_075_000, total),
    }
    products = [v for (a, _), (v, to) in splits.items() if a == "ifrs-full:ProductsAndServicesAxis"]
    assert sorted(products) == [5_495_163_000, 13_376_480_000, 154_092_929_000]
    assert sum(products) == total


def test_an_instance_holding_any_consolidated_figure_is_read_unchanged() -> None:
    """A company that consolidates: its separate figures are the parent's alone and stay refused
    (Hyosung Heavy tags its segments on the separate statements, 1.57 T won, against a
    consolidated 5.97 T). Samsung's archive is returned byte for byte."""
    instance = fd.instance_of(SAMSUNG_2015)
    assert instance is not None
    assert fd.statement_text(instance) == (segments.text_of(instance), False)

    def context(member: str) -> bytes:
        return (
            f'<xbrli:context id="{member}"><xbrli:segment><xbrldi:explicitMember '
            f'dimension="ifrs-full:ConsolidatedAndSeparateFinancialStatementsAxis">'
            f"ifrs-full:{member}Member</xbrldi:explicitMember></xbrli:segment></xbrli:context>"
        ).encode()

    both = context("Separate") + context("Consolidated")
    assert fd.statement_text(both) == (both.decode(), False)
    assert fd.statement_text(b"<xbrli:xbrl/>")[1] is False
    renamed, separate_only = fd.statement_text(context("Separate"))
    assert separate_only and "SeparateMember" not in renamed


BANK_VOCABULARY = segments.Vocabulary(tuple(AXES), tuple(CONCEPTS), tuple(ROLES), 23)


def _total_income_split(
    facts: list[segments.SegmentFact], year: str = "2025-12-31"
) -> dict[str, tuple[float, float | None, bool]]:
    """The placed annual total-income split, keyed by member's local name."""
    return {
        f.member_code.split(":")[-1]: (f.value, f.reconciled_to, f.computed)
        for f in facts
        if f.metric_code == fd.TOTAL_INCOME
        and f.partition_id
        and f.period_type == "annual"
        and f.period_ending == year
        and not f.parent_member
    }


def _read_bank(
    archive: bytes, text: str | None = None
) -> tuple[list[segments.SegmentFact], str | None]:
    instance = fd.instance_of(archive)
    assert instance is not None
    text = segments.text_of(instance) if text is None else text
    return fd.with_bank_total_income(
        text, archive, BANK_VOCABULARY, segments.segment_facts(text, BANK_VOCABULARY)
    )


def test_a_bank_without_a_total_line_is_rebuilt_from_its_operating_profit() -> None:
    """Shinhan states net interest, net fees and other operating income per segment, then G&A and
    the credit-loss charge, and no total. Each segment's total income is its operating profit with
    its own G&A and charge added back, and the six add up to the 16.14 T won segment-total column,
    computed the same way (the user's decision, 2026-12-22)."""
    facts, bank = _read_bank(SHINHAN_FY2025)
    assert bank == "rebuilt"
    split = _total_income_split(facts)
    total = 16_139_023_000_000
    # Banking: operating profit 5,177,635 + G&A 4,260,611 + the credit-loss charge 666,420 m won.
    banking = 5_177_635_000_000 + 4_260_611_000_000 + 666_420_000_000
    assert split[
        "BankingSegmentOfReportableSegmentsMemberOfDisclosureOfOperatingSegmentsTableOfMember"
    ] == (
        banking,
        total,
        True,
    )
    assert len(split) == 6
    assert sum(v for v, _, _ in split.values()) == total
    assert all(to == total and computed for _, to, computed in split.values())
    # The comparative year rebuilds against its own column.
    assert {to for _, to, _ in _total_income_split(facts, "2024-12-31").values()} == {
        15_435_875_000_000
    }


def test_a_bank_s_own_total_is_taken_on_the_segments_its_profit_is_stated_for() -> None:
    """Hana labels its line 총영업이익 and tags it on two sets of member names, only one of which
    carries the rest of its segment table. Its own 15.37 T won is served, not the 13.59 T rebuilt
    (Hana books other operating expenses outside its gross line), and each business line once."""
    facts, bank = _read_bank(HANA_FY2025)
    assert bank == "own"
    split = _total_income_split(facts)
    total = 15_368_670_000_000
    assert sorted(v for v, _, _ in split.values()) == [
        806_350_000_000,
        845_000_000_000,
        1_362_380_000_000,
        2_330_963_000_000,
        10_023_977_000_000,
    ]
    assert all(to == total and not computed for _, to, computed in split.values())
    # Not even unplaced: every kept figure is shown, so the second set would appear twice.
    assert not any(
        "OfSegmentsMemberOfDisclosure" in f.member_code
        for f in facts
        if f.metric_code == fd.TOTAL_INCOME
    )


def test_nothing_is_rebuilt_without_net_interest_income() -> None:
    """Net interest income per segment is what makes a filing a bank's. Without it, operating
    profit plus SG&A is never called total income."""
    instance = fd.instance_of(SHINHAN_FY2025)
    assert instance is not None
    text = segments.text_of(instance).replace("InterestRevenueExpense", "SomethingElse")
    facts, bank = _read_bank(SHINHAN_FY2025, text)
    assert bank is None
    assert facts == segments.segment_facts(text, BANK_VOCABULARY)
    assert not _total_income_split(facts)


def test_a_rebuilt_split_that_cannot_reconcile_is_dropped() -> None:
    """A segment missing its G&A is not rebuilt, so the other five cannot add up to the column and
    nothing is placed. A rebuilt figure is ours, so an unplaced one is not stored either."""
    instance = fd.instance_of(SHINHAN_FY2025)
    assert instance is not None
    text = segments.text_of(instance)
    pattern = re.compile(
        r"<ifrs-full:GeneralAndAdministrativeExpense\b[^>]*CreditSegmentOf[^>]*>[^<]*"
        r"</ifrs-full:GeneralAndAdministrativeExpense>"
    )
    stripped = pattern.sub("", text)
    assert stripped != text
    facts, bank = _read_bank(SHINHAN_FY2025, stripped)
    assert bank is None
    assert not any(f.metric_code == fd.TOTAL_INCOME for f in facts)


def test_a_filing_that_already_places_a_split_keeps_it() -> None:
    """A fallback: HPSP's revenue split stands and no label linkbase is even read."""
    instance = fd.instance_of(HPSP_FY2025)
    assert instance is not None
    text, _ = fd.statement_text(instance)
    facts = segments.segment_facts(text, BANK_VOCABULARY)
    assert segments.places_a_revenue_split(facts)
    assert fd.with_bank_total_income(text, b"not a zip", BANK_VOCABULARY, facts) == (facts, None)


def test_a_cell_missing_the_consolidation_qualifier_reconciles_to_the_column_carrying_it() -> None:
    """Woori tags its segment cells without `SegmentConsolidationItemsAxis` and its segment total on
    it, at `OperatingSegmentsMember`. Offered only the consolidated 10.96 T won, its seven segments
    placed nothing; offered the column they sum to, both its operating profit and its rebuilt total
    income place (FY2025 12.67 T, FY2024 11.83 T)."""
    facts, bank = _read_bank(WOORI_FY2025)
    assert bank == "rebuilt"
    for year, total, members in (
        ("2025-12-31", 12_668_304_000_000, 7),
        ("2024-12-31", 11_825_116_000_000, 6),
    ):
        split = _total_income_split(facts, year)
        assert len(split) == members
        assert sum(v for v, _, _ in split.values()) == total
        assert {to for _, to, _ in split.values()} == {total}
    profit = [
        f
        for f in facts
        if f.metric_code == "operating_income"
        and f.partition_id
        and f.period_type == "annual"
        and f.period_ending == "2025-12-31"
        and not f.parent_member
    ]
    assert len(profit) == 7
    assert {f.reconciled_to for f in profit} == {5_303_903_000_000}


def test_a_concept_s_standard_korean_label_is_read() -> None:
    """Attributes in either order; a terse label of the same concept is ignored."""
    linkbase = (
        "<link:linkbase><link:labelLink>"
        '<link:loc xlink:type="locator" xlink:href="x.xsd#entity00547583_Gross" xlink:label="a"/>'
        '<link:loc xlink:label="b" xlink:href="x.xsd#ifrs-full_Revenue" xlink:type="locator"/>'
        '<link:label xlink:role="http://www.xbrl.org/2003/role/label" xlink:label="la">'
        "총영업이익</link:label>"
        '<link:label xlink:label="la" xlink:role="http://www.xbrl.org/2003/role/terseLabel">'
        "짧은</link:label>"
        '<link:label xlink:label="lb">수익(매출액)</link:label>'
        '<link:labelArc xlink:from="a" xlink:to="la"/><link:labelArc xlink:to="lb" xlink:from="b"/>'
        "</link:labelLink></link:linkbase>"
    ).encode()
    labels = fd.korean_labels(_zip({"e_2025-12-31_lab-ko.xml": linkbase}))
    assert labels == {"Gross": "총영업이익", "Revenue": "수익(매출액)"}
    assert fd.korean_labels(_zip({"e.xbrl": b"<x/>"})) == {}


def test_an_insurer_s_report_is_within_the_gate() -> None:
    """Hanwha Life's FY2025 instance, the largest DART instance held (52,948,953 bytes)."""
    assert fd.MAX_INSTANCE_BYTES > 52_948_953


def test_a_report_s_year_is_read_from_its_name() -> None:
    """Instances before 2019 state no `xbrli:endDate`; the report name always carries the year."""
    assert fd.report_period("사업보고서 (2018.12)") == "2018-12"
    assert fd.report_period("[기재정정]사업보고서 (2020.12)") == "2020-12"
    assert fd.report_period("[첨부정정]사업보고서 (2024.03)") == "2024-03"
    assert fd.report_period("분기보고서") is None


def test_the_key_never_reaches_a_stored_url() -> None:
    url = "http://http-cache:8080/dart/api/list.json?crtfc_key=abc123SECRET&corp_code=00126380"
    assert dart.redacted(url) == (
        "http://http-cache:8080/dart/api/list.json?crtfc_key=REDACTED&corp_code=00126380"
    )
    assert "SECRET" not in dart.redacted("x?a=1&crtfc_key=abc123SECRET")


def test_only_annual_reports_are_filed_and_the_marks_are_never_written() -> None:
    page = fd.parse_filings(SAMSUNG_LIST)
    rows = fd.filing_rows(["s1", "s2"], page.filed)
    annual = [f for f in page.filed if f.is_annual]
    assert len(rows) == 2 * len(annual)
    assert {r["report_type"] for r in rows} == {"사업보고서"}
    assert rows[0] == {
        "security_id": "s1",
        "accession_number": "20260310002820",
        "report_type": "사업보고서",
        "filing_date": "2026-03-10",
        "source_code": "dart",
        "is_xbrl": True,
    }
    assert not {"segments_parsed_at", "segments_parser_version"} & set(rows[0])


def test_the_newest_finished_fetch_of_an_archive_decides() -> None:
    rows = [
        {"document": "instance", "accession": "A", "outcome": "absent",
         "fetched_at": "2026-11-01", "run_id": "r1", "body": NO_FILE},
        {"document": "instance", "accession": "A", "outcome": "answered",
         "fetched_at": "2026-11-16", "run_id": "r2", "body": SAMSUNG_2015},
        {"document": "instance", "accession": "B", "outcome": "answered",
         "fetched_at": "2026-11-16", "run_id": "r2", "body": b"PK"},
        {"document": "filings", "accession": "page-1", "outcome": "answered",
         "fetched_at": "2026-11-15", "run_id": "r1", "body": NO_DATA},
        {"document": "filings", "accession": "page-1", "outcome": "answered",
         "fetched_at": "2026-11-16", "run_id": "r2", "body": SAMSUNG_LIST},
        {"document": "filings", "accession": "page-2", "outcome": "refused",
         "fetched_at": "2026-11-16", "run_id": "r2", "body": LIMIT},
    ]  # fmt: skip
    held = fd.held_archive(rows, "A")
    assert held == fd.Held("answered", "2026-11-16", "r2")
    assert fd.archive_body([r for r in rows if r["accession"] == "A"], held) == SAMSUNG_2015
    assert fd.held_archive(rows, "C") is None
    assert fd.archive_body(rows, fd.Held("absent", "2026-11-01", "r1")) is None
    newest = fd.newest_lists(rows)
    assert [(r["accession"], r["run_id"]) for r in newest] == [("page-1", "r2")]
