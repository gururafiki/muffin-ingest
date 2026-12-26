"""A European company whose segment note states no split, read from its revenue note instead.

On 2026-12-26, 75 large European companies had a filing and no split. Twenty of them state one in
the note of their revenue: a company of one segment lists its countries and its products there, and
tags no segment note, or one that says it has one segment.
"""

from __future__ import annotations

import json

from muffin_ingest.facets import esef
from tests.unit import esef_rules

SEGMENTS = "ifrs-full:DisclosureOfEntitysReportableSegmentsExplanatory"
REVENUE = "ifrs-full:DisclosureOfRevenueExplanatory"
YEAR = "2025-01-01T00:00:00/2026-01-01T00:00:00"


def _table(rows: list[list[str]], before: str = "") -> str:
    cells = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in row) + "</tr>" for row in rows)
    return f"<p>{before}</p><table>{cells}</table>"


def _read(
    revenue_note: str, segment_note: str = "", tagged: float = 3_132_128_000
) -> dict[str, dict[str, float]]:
    """Each axis's served split of a report tagging one revenue."""
    entity = {"entity": "scheme:LEI", "language": "it"}
    facts = {
        "tag": {
            "value": str(int(tagged)),
            "decimals": -3,
            "dimensions": {
                "concept": "ifrs-full:Revenue",
                "period": YEAR,
                "unit": "iso4217:EUR",
                **entity,
            },
        }
    }
    for concept, text in ((SEGMENTS, segment_note), (REVENUE, revenue_note)):
        if text:
            facts[concept] = {
                "value": text,
                "dimensions": {"concept": concept, "period": YEAR, **entity},
            }
    read = esef.read_report(json.dumps({"facts": facts}).encode(), esef_rules.vocabulary())
    out: dict[str, dict[str, float]] = {}
    for f in read.note.facts:
        if f.partition_id == 1 and f.metric_code == "revenue":
            out.setdefault(f.axis, {})[f.member_code.removeprefix("esef:")] = f.value / 1e3
    return out


BRANDS = _table(
    [
        ["(Euro/000)", "Esercizio 2025", "%", "Esercizio 2024", "%"],
        ["Ricavi consolidati", "3.132.128", "100,0%", "3.108.924", "100,0%"],
        ["Moncler", "2.720.934", "86,9%", "2.707.315", "87,1%"],
        ["Stone Island", "411.194", "13,1%", "401.609", "12,9%"],
    ],
    "Ricavi per brand",
)
COUNTRIES = _table(
    [
        ["", "Netto-", "", "Netto-", ""],
        ["", "omsättning", "Antal butiker", "omsättning", "Antal butiker"],
        ["", "2025", "30 nov 2025", "2024", "30 nov 2024"],
        ["Tyskland", "35 895", "401", "35 716", "407"],
        ["Storbritannien", "16 437", "221", "17 242", "228"],
        ["Polen", "8 574", "181", "8 370", "181"],
        ["Övriga", "90 258", "2 047", "94 141", "2 164"],
        ["Totalt", "151 164", "2 850", "155 469", "2 980"],
    ]
)


def test_brands_under_a_total_printed_first_are_read_from_the_revenue_note() -> None:
    # Moncler: its segment note is in a layout with no table.
    assert _read(BRANDS, "<p>Il Gruppo opera in un unico segmento.</p>") == {
        "esef:products": {"Moncler": 2_720_934, "Stone Island": 411_194}
    }


def test_countries_in_another_language_are_places() -> None:
    # H&M's: with `Tyskland` and `Polen` unknown, its countries were its businesses.
    assert _read(COUNTRIES, tagged=151_164_000_000) == {
        "esef:geography": {
            "Tyskland": 35_895_000,
            "Storbritannien": 16_437_000,
            "Polen": 8_574_000,
            "Övriga": 90_258_000,
        }
    }


def test_the_revenue_note_is_not_read_beside_a_segment_note_that_states_a_split() -> None:
    segments = _table(
        [
            ["EUR 1,000", "Gas", "Homecare", "Total"],
            ["Revenue", "2,000,000", "1,132,128", "3,132,128"],
        ],
        "Operating segments",
    )
    assert _read(BRANDS, segments) == {"esef:segments": {"Gas": 2_000_000, "Homecare": 1_132_128}}


def test_a_total_the_report_does_not_tag_is_no_revenue() -> None:
    # The same table over another figure: contract liabilities are set out just like it.
    assert _read(BRANDS, tagged=2_900_000_000) == {}
    # A total printed to a tenth of a million is the tagged one (Evolution).
    assert _read(BRANDS, tagged=3_132_150_000) != {}


def test_when_revenue_is_recognised_and_what_is_underlying_are_no_parts_of_it() -> None:
    timing = [
        ["EUR 1,000", "2025"],
        ["Point in time", "2,000,000"],
        ["Over time", "1,132,128"],
        ["Total revenue", "3,132,128"],
    ]
    assert _read(_table(timing, "Timing of revenue recognition")) == {}
    # Land Securities: two columns of one income statement.
    columns = [
        ["EUR 1,000", "EPRA earnings", "Capital and other items", "Total"],
        ["Revenue", "3,000,000", "132,128", "3,132,128"],
    ]
    assert _read(_table(columns, "Revenue")) == {}
