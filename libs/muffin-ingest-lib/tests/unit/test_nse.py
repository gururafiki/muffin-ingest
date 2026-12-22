"""NSE's results lists, instances and the normaliser (India's segment lane).

Fixtures captured 2026-11-16 from the node (`fixtures/nse/`):
  * Reliance's results list from `www.nseindia.in`, NSE's API host since it began redirecting
    `www.nseindia.com/api` there (a 301, measured that day), and the answer for a symbol NSE does
    not list (`[]`, HTTP 200);
  * three instances through http-cache's `nse-archives` location: Reliance FY2024 consolidated and
    standalone (`INDAS_*`), Axis Bank FY2024 consolidated (`BANKING_*`, the bank taxonomy).

Fixtures captured 2026-12-20, the integrated filings SEBI moved results to from the quarter ended
March 2025 (`api/integrated-filing-results`, `size=100`): the lists of Reliance, Maruti Suzuki and
ABB India (a December year), and Reliance's FY2026 consolidated instance (taxonomy `in-capmkt`).

Fixtures copied 2026-12-22 from the node's raw files (`raw_nse_filings/TATAELXSI.parquet`): Tata
Elxsi's results list and integrated filings (it has filed standalone only since FY2016, after
consolidated results to FY2015 listed with no XBRL), and its FY2024 standalone instance.

`expected_*.json` are the rows the EDGE produced for the two consolidated instances: its `in.ts`
normaliser and `segments.ts` parser, run under Deno with `fixtures/segments/vocabulary.json`. Like
the SEC golden rows, they cannot be regenerated once the edge's handlers are deleted (step 8).
"""

from __future__ import annotations

import json
from dataclasses import astuple
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from muffin_ingest.facets import nse as fn
from muffin_ingest.facets import segments
from muffin_ingest.facets.segments import AxisSpec, ConceptSpec, MemberRole
from muffin_ingest.providers import nse
from muffin_ingest.providers.documents import Document

FIXTURES = Path(__file__).parents[1] / "fixtures"
RELIANCE = (FIXTURES / "nse" / "INDAS_104634_1106038_22042024074704.xml").read_bytes()
RELIANCE_STANDALONE = (FIXTURES / "nse" / "INDAS_104633_1106029_22042024074028.xml").read_bytes()
AXIS = (FIXTURES / "nse" / "BANKING_104697_1107859_25042024023559.xml").read_bytes()
RELIANCE_LIST = (FIXTURES / "nse" / "nse_list_RELIANCE.json").read_bytes()
NOT_LISTED = (FIXTURES / "nse" / "nse_list_ZZQQNOTASYMBOL.json").read_bytes()
INTEGRATED = {
    symbol: (FIXTURES / "nse" / f"nse_integrated_{symbol}.json").read_bytes()
    for symbol in ("RELIANCE", "MARUTI", "ABB")
}
RELIANCE_FY2026 = (
    FIXTURES / "nse" / "INTEGRATED_FILING_INDAS_1658776_24042026105714_WEB.xml"
).read_bytes()
TATAELXSI_LIST = (FIXTURES / "nse" / "nse_list_TATAELXSI.json").read_bytes()
TATAELXSI_INTEGRATED = (FIXTURES / "nse" / "nse_integrated_TATAELXSI.json").read_bytes()
TATAELXSI_FY2024 = (FIXTURES / "nse" / "INDAS_104659_1107076_24042024023801.xml").read_bytes()

VOCABULARY: dict[str, Any] = json.loads((FIXTURES / "segments" / "vocabulary.json").read_bytes())
AXES = [AxisSpec(**a) for a in VOCABULARY["axes"]]
CONCEPTS = [ConceptSpec(**c) for c in VOCABULARY["concepts"]]
ROLES = [MemberRole(r["member_code"], r["class"]) for r in VOCABULARY["member_roles"]]
#: The integrated filing's axes: the results list's, under the `in-capmkt` prefix (control rows,
#: muffin-deployment).
CAPMKT_AXES = [
    AxisSpec(a.axis.replace("in-bse-fin:", "in-capmkt:"), a.kind, a.priority, a.required_member)
    for a in AXES
    if a.axis.startswith("in-bse-fin:")
]


def _answer(body: bytes, status: int = 200) -> nse.Answer:
    document = Document(
        url="https://www.nseindia.in/api/corporates-financial-results?symbol=RELIANCE",
        body=body,
        content_type="application/json",
        fetched_at=datetime(2026, 11, 16, tzinfo=UTC),
    )
    return nse.Answer(document=document, status=status)


@pytest.mark.parametrize(
    ("label", "body"), [("reliance_fy2024", RELIANCE), ("axisbank_fy2024", AXIS)]
)
def test_a_consolidated_instance_parses_to_the_rows_the_edge_produced(
    label: str, body: bytes
) -> None:
    expected = json.loads((FIXTURES / "nse" / f"expected_{label}.json").read_bytes())
    fields = list(segments.SegmentFact.__dataclass_fields__)
    assert expected["columns"] == fields[: fields.index("qualifiers")]

    normalised = fn.normalise(segments.text_of(body))
    facts = segments.segment_facts_from(normalised.xml, AXES, CONCEPTS, ROLES)

    assert (normalised.named, normalised.annualised) == (expected["named"], expected["annualised"])
    # The same rows in the same order: the writer keeps the LAST row per key, so order is an answer.
    # Every figure is kept since 2026-12-06, after the edge's rows and never placed.
    edge = facts[: len(expected["rows"])]
    width = len(expected["columns"])
    assert [list(astuple(f))[:width] for f in edge] == expected["rows"]
    assert len(edge) == 25 and all(f.partition_id > 0 and not f.qualifiers for f in edge)
    assert all(f.partition_id == 0 for f in facts[len(edge) :])


def test_the_year_is_told_from_the_quarter_by_the_context_id() -> None:
    """Reliance's FY2024 split: the `Four*` column becomes the year ending 2024-03-31 and reconciles
    to 11,094,900,000,000 (the edge measured 14,011,150,000,000 when quarter and year were
    unioned). The `One*` column stays a quarter."""
    normalised = fn.normalise(segments.text_of(RELIANCE))
    facts = segments.segment_facts_from(normalised.xml, AXES, CONCEPTS, ROLES)
    year = {
        f.member_code: f.value
        for f in facts
        if f.metric_code == "revenue" and f.period_type == "annual"
    }
    assert year["nse:RetailMember"] == 3_068_480_000_000
    assert {f.period_start for f in facts if f.period_type == "annual"} == {"2023-04-01"}
    assert {
        f.reconciled_to for f in facts if f.metric_code == "revenue" and f.period_type == "annual"
    } == {11_094_900_000_000}
    assert any(f.period_type == "quarter" for f in facts)
    assert "OneReportableSegmentRevenue01Member" not in normalised.xml


def test_a_standalone_filing_is_not_wanted_and_is_not_a_failure() -> None:
    with pytest.raises(fn.NotConsolidated):
        fn.normalise(segments.text_of(RELIANCE_STANDALONE))
    with pytest.raises(fn.NotConsolidated):
        fn.normalise("<xbrli:xbrl>no nature at all</xbrli:xbrl>")
    # A filing that does not say which it is is never read, even as a year's statement.
    with pytest.raises(fn.NotConsolidated):
        fn.normalise("<xbrli:xbrl>no nature at all</xbrli:xbrl>", standalone_ok=True)


def test_a_company_without_subsidiaries_is_read_from_its_standalone_filing() -> None:
    """Tata Elxsi has filed standalone results only since FY2016, so its standalone filing IS its
    statement. The integrated filings named none of its years and its FY2024 split was refused; now
    both lists name them, and the FY2024 instance places the split its own revenue adds up to."""
    integrated = fn.parse_integrated(TATAELXSI_INTEGRATED, 3) or []
    assert {(f.period_end, f.consolidated) for f in integrated} == {
        ("2025-03-31", False),
        ("2026-03-31", False),
    }
    filed = fn.results(TATAELXSI_LIST, TATAELXSI_INTEGRATED)
    consolidated = fn.consolidated_years(TATAELXSI_LIST, TATAELXSI_INTEGRATED)
    # Its consolidated span: FY2008 to FY2015, every one listed with no XBRL link.
    assert (min(consolidated), max(consolidated)) == ("2008-03-31", "2015-03-31")
    alone = fn.standalone_statements(filed, consolidated)
    assert {f.period_end for f in filed if f.link in alone} >= {
        "2023-03-31",
        "2024-03-31",
        "2025-03-31",
        "2026-03-31",
    }

    with pytest.raises(fn.NotConsolidated):
        fn.normalise(segments.text_of(TATAELXSI_FY2024))
    normalised = fn.normalise(segments.text_of(TATAELXSI_FY2024), standalone_ok=True)
    facts = segments.segment_facts_from(normalised.xml, AXES, CONCEPTS, ROLES)
    year = {
        f.member_code: (f.value, f.partition_id, f.reconciled_to, f.period_start)
        for f in facts
        if f.metric_code == "revenue" and f.period_type == "annual" and not f.parent_member
    }
    # The name is unescaped XML text: "&", never `Amp`.
    assert year == {
        "nse:SoftwareDevelopmentServicesMember": (34_562_573_000, 1, 35_521_457_000, "2023-04-01"),
        "nse:SystemIntegrationSupportServicesMember": (
            958_884_000,
            1,
            35_521_457_000,
            "2023-04-01",
        ),
    }


def test_a_gap_year_between_consolidated_years_is_not_a_statement() -> None:
    """Reliance's list holds only a standalone FY2022 row, between consolidated years: a
    consolidated row missing from the list, not a company without subsidiaries. Read, it would
    serve standalone figures, without Jio or Retail, as Reliance's split."""
    filed = fn.results(RELIANCE_LIST, INTEGRATED["RELIANCE"])
    assert {f.consolidated for f in filed if f.period_end == "2022-03-31"} == {False}
    consolidated = fn.consolidated_years(RELIANCE_LIST, INTEGRATED["RELIANCE"])
    assert "2022-03-31" not in consolidated
    assert fn.standalone_statements(filed, consolidated) == set()

    def standalone(end: str) -> fn.Filed:
        return fn.Filed(f"{end}.xml", end, None, False)

    span = {"2019-03-31", "2021-03-31"}
    rows = [standalone(e) for e in ("2018-03-31", "2020-03-31", "2022-03-31")]
    # Before the first consolidated year and after the last: statements. Between them: not.
    assert fn.standalone_statements(rows, span) == {"2018-03-31.xml", "2022-03-31.xml"}
    # A year with its own consolidated result is never read from the standalone one.
    assert fn.standalone_statements([standalone("2019-03-31")], span) == set()
    # A filing whose nature no list states is not a statement.
    assert fn.standalone_statements([fn.Filed("x.xml", "2018-03-31", None)], span) == set()
    # A company that never consolidated: every standalone year.
    assert fn.standalone_statements(rows, set()) == {f.link for f in rows}


def test_a_member_code_is_the_segment_s_own_name() -> None:
    assert fn.member_code_for("Oil to Chemicals (O2C)") == "nse:OilToChemicalsO2CMember"
    assert (
        fn.member_code_for("Energy, Utilities, Resources and Services")
        == "nse:EnergyUtilitiesResourcesAndServicesMember"
    )
    assert fn.member_code_for("  ") == "nse:UnnamedMember"


def test_the_year_runs_twelve_months_to_the_period_end_as_javascript_counts_them() -> None:
    assert fn.year_start_for("2024-03-31") == "2023-04-01"
    assert fn.year_start_for("2024-12-31") == "2024-01-01"
    # 29 February in a common year rolls over to 1 March, then the day after: the edge's Date.UTC.
    assert fn.year_start_for("2024-02-29") == "2023-03-02"


def test_a_results_list_names_each_xml_result_on_the_com_archives_host() -> None:
    """NSE now writes `nsearchives.nseindia.in`; every stored filing is keyed by the `.com` link,
    which serves the same bytes. A result with no XBRL is listed as `.../xbrl/-` and is not a
    filing (the edge filed that placeholder for 440 companies)."""
    filed = fn.parse_filings(RELIANCE_LIST)
    assert filed is not None and len(filed) == 11
    assert all(f.link.startswith("https://nsearchives.nseindia.com/corporate/xbrl/") for f in filed)
    assert all(f.link.endswith(".xml") for f in filed)
    assert filed[0] == fn.Filed(
        "https://nsearchives.nseindia.com/corporate/xbrl/INDAS_104634_1106038_22042024074704.xml",
        "2024-03-31",
        "2024-04-22",
        True,
    )
    # The list states each result's nature: `Consolidated` or `Non-Consolidated`.
    assert {f.consolidated for f in filed} == {True, False}
    assert fn.parse_filings(NOT_LISTED) == []
    assert fn.parse_filings(b"<html>Access Denied</html>") is None
    assert fn.parse_filings(b'{"data": []}') == []


def test_a_link_is_canonical_on_either_archives_host() -> None:
    link = "https://nsearchives.nseindia.in/corporate/xbrl/INDAS_1.xml"
    assert nse.canonical(link) == "https://nsearchives.nseindia.com/corporate/xbrl/INDAS_1.xml"
    assert nse.canonical(nse.canonical(link)) == nse.canonical(link)
    assert nse.canonical("https://example.com/x.xml") == "https://example.com/x.xml"


def test_a_list_or_an_instance_that_is_not_an_answer_is_asked_again() -> None:
    assert fn.list_outcome(_answer(RELIANCE_LIST)) == "answered"
    assert fn.list_outcome(_answer(NOT_LISTED)) == "answered"
    assert fn.list_outcome(_answer(b"<html>gateway</html>")) == "not_answer"
    assert fn.list_outcome(_answer(b"", status=404)) == "absent"
    assert fn.instance_outcome(_answer(RELIANCE)) == "answered"
    assert fn.instance_outcome(_answer(b"<html>gateway</html>")) == "not_answer"
    assert fn.instance_outcome(_answer(b"", status=404)) == "absent"


def test_filing_rows_carry_the_filing_date_and_never_the_marks() -> None:
    filed = fn.parse_filings(RELIANCE_LIST) or []
    rows = fn.filing_rows(["s1", "s2"], filed)
    assert len(rows) == 2 * len(filed)
    assert rows[0] == {
        "security_id": "s1",
        "accession_number": filed[0].link,
        "report_type": "Annual",
        "report_date": "2024-03-31",
        "filing_date": "2024-04-22",
        "report_url": filed[0].link,
        "source_code": "nse",
        "is_xbrl": True,
    }
    assert not {"segments_parsed_at", "segments_parser_version"} & set(rows[0])


def test_the_newest_finished_fetch_of_an_instance_decides() -> None:
    link = "https://nsearchives.nseindia.com/corporate/xbrl/A.xml"
    rows = [
        {"document": "instance", "accession": link, "outcome": "not_answer",
         "fetched_at": "2026-11-01", "run_id": "r1", "body": b"<html/>"},
        {"document": "instance", "accession": link, "outcome": "answered",
         "fetched_at": "2026-11-16", "run_id": "r2", "body": RELIANCE},
        {"document": "instance", "accession": "other", "outcome": "answered",
         "fetched_at": "2026-11-16", "run_id": "r2", "body": AXIS},
        {"document": "filings", "accession": "results", "outcome": "answered",
         "fetched_at": "2026-11-15", "run_id": "r1", "body": NOT_LISTED},
        {"document": "filings", "accession": "results", "outcome": "answered",
         "fetched_at": "2026-11-16", "run_id": "r2", "body": RELIANCE_LIST},
    ]  # fmt: skip
    held = fn.held_instance(rows, link)
    assert held == fn.Held("answered", "2026-11-16", "r2")
    assert fn.instance_body(rows, link, held) == RELIANCE
    assert fn.held_instance(rows, "missing") is None
    newest = fn.newest_list(rows)
    assert newest is not None and newest["body"] == RELIANCE_LIST


def test_a_date_reads_with_or_without_its_time() -> None:
    assert fn.iso_from_nse_date("31-Mar-2024") == "2024-03-31"
    assert fn.iso_from_nse_date("22-Apr-2024 19:47") == "2024-04-22"
    assert fn.iso_from_nse_date("2024-03-31") is None
    assert fn.iso_from_nse_date(None) is None


def test_the_integrated_filings_name_each_year_s_consolidated_result() -> None:
    """Results since the quarter ended March 2025 are listed only as integrated filings. A year's
    result is the consolidated filing of the quarter that closes it."""
    filed = fn.parse_integrated(INTEGRATED["RELIANCE"], 3)
    assert filed == [
        fn.Filed(
            "https://nsearchives.nseindia.com/corporate/xbrl/"
            "INTEGRATED_FILING_INDAS_1658776_24042026105714_WEB.xml",
            "2026-03-31",
            "2026-04-24",
            True,
        ),
        fn.Filed(
            "https://nsearchives.nseindia.com/corporate/xbrl/"
            "INTEGRATED_FILING_INDAS_1425445_25042025095716_WEB.xml",
            "2025-03-31",
            "2025-04-25",
            True,
        ),
    ]
    assert fn.parse_integrated(b"<html>Access Denied</html>", 3) is None
    assert fn.parse_integrated(b'{"data": []}', 3) == []


def test_a_year_s_result_is_chosen_by_its_quarter_not_by_its_audit_mark() -> None:
    """Maruti's FY2025 consolidated filing is marked `Un-Audited` and states the audited year: a
    rule reading `audited` would lose the year."""
    rows = json.loads(INTEGRATED["MARUTI"])["data"]
    fy2025 = [
        r for r in rows if r["qe_Date"] == "31-MAR-2025" and r["consolidated"] == "Consolidated"
    ]
    assert [r["audited"] for r in fy2025] == ["Un-Audited"]
    assert {f.period_end for f in fn.parse_integrated(INTEGRATED["MARUTI"], 3) or []} == {
        "2025-03-31",
        "2026-03-31",
    }


def test_a_december_year_takes_its_december_quarter() -> None:
    """ABB India closes its year in December: its March quarter is a quarter, not a year."""
    assert [f.period_end for f in fn.parse_integrated(INTEGRATED["ABB"], 12) or []] == [
        "2025-12-31"
    ]
    assert fn.year_end_month([fn.Filed("x.xml", "2024-12-31", None)]) == 12
    assert fn.year_end_month([]) == 3


def test_a_filer_s_results_come_from_both_lists() -> None:
    """The results list to FY2024, the integrated filings from FY2025, read at the year end the
    results list states."""
    both = fn.results(RELIANCE_LIST, INTEGRATED["RELIANCE"])
    ends = sorted({f.period_end or "" for f in both})
    assert ends[-3:] == ["2024-03-31", "2025-03-31", "2026-03-31"]
    assert len(both) == len(fn.parse_filings(RELIANCE_LIST) or []) + 2
    assert fn.results(None, INTEGRATED["RELIANCE"]) == fn.parse_integrated(
        INTEGRATED["RELIANCE"], 3
    )
    assert fn.results(None, None) == []


def test_an_integrated_instance_names_and_places_its_segments() -> None:
    """Reliance's FY2026: five segments named from `in-capmkt:DescriptionOfReportableSegment`, the
    year adding up to the filing's own `SegmentRevenue`, 13,140,330,000,000. Without the
    `in-capmkt` axes nothing is placed."""
    normalised = fn.normalise(segments.text_of(RELIANCE_FY2026))
    assert normalised.named == 30
    before = segments.segment_facts_from(normalised.xml, AXES, CONCEPTS, ROLES)
    assert not any(f.partition_id for f in before)
    facts = segments.segment_facts_from(normalised.xml, AXES + CAPMKT_AXES, CONCEPTS, ROLES)
    year = {
        f.member_code: (f.value, f.partition_id, f.reconciled_to, f.period_start)
        for f in facts
        if f.metric_code == "revenue" and f.period_type == "annual" and not f.parent_member
    }
    assert year == {
        "nse:OilToChemicalsO2CMember": (6_624_010_000_000, 1, 13_140_330_000_000, "2025-04-01"),
        "nse:OilAndGasMember": (238_610_000_000, 1, 13_140_330_000_000, "2025-04-01"),
        "nse:RetailMember": (3_710_850_000_000, 1, 13_140_330_000_000, "2025-04-01"),
        "nse:DigitalServicesMember": (1_761_640_000_000, 1, 13_140_330_000_000, "2025-04-01"),
        "nse:OthersMember": (805_220_000_000, 1, 13_140_330_000_000, "2025-04-01"),
    }


def test_an_integrated_list_is_a_list_and_says_when_one_page_was_not_enough() -> None:
    answer = _answer(INTEGRATED["RELIANCE"])
    row = fn.integrated_row(answer, run_id="r1")
    assert (row["document"], row["accession"], row["outcome"]) == (
        fn.INTEGRATED,
        "integrated",
        "answered",
    )
    assert fn.integrated_row(_answer(b"<html>Access Denied</html>"), run_id="r1")["outcome"] == (
        "not_answer"
    )
    assert fn.integrated_row(_answer(b"", 404), run_id="r1")["outcome"] == "absent"
    assert not fn.integrated_incomplete(INTEGRATED["RELIANCE"])
    assert fn.integrated_incomplete(b'{"data": [{}], "totalCount": 120}')
    assert fn.newest_list([row], fn.INTEGRATED) is row
    assert fn.newest_list([row]) is None
