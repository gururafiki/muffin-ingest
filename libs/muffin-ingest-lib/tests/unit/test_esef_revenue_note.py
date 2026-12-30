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


def test_the_revenue_note_adds_what_a_segment_note_with_a_split_leaves_out() -> None:
    segments = _table(
        [
            ["EUR 1,000", "Gas", "Homecare", "Total"],
            ["Revenue", "2,000,000", "1,132,128", "3,132,128"],
        ],
        "Operating segments",
    )
    assert _read(BRANDS, segments) == {
        "esef:segments": {"Gas": 2_000_000, "Homecare": 1_132_128},
        "esef:products": {"Moncler": 2_720_934, "Stone Island": 411_194},
    }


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


def _lines(*rows: tuple[str, str], title: str = "Revenue") -> str:
    """A revenue note of one table, its lines adding up to the tagged figure."""
    listed = [list(row) for row in rows]
    return _table([["EUR 1,000", "2025"], *listed, ["Total revenue", "3,132,128"]], title)


def test_when_revenue_is_recognised_is_no_part_of_it_in_any_language() -> None:
    for once, over in (
        ("Yhtenä ajankohtana", "Ajan kuluessa"),  # YIT 2022
        ("Vid en viss tidpunkt", "Över tid"),
        ("På et tidspunkt", "Over tid"),
        ("À un moment précis", "Au fil du temps"),
        ("In un determinato momento", "Nel corso del tempo"),
    ):
        assert _read(_lines((once, "2,000,000"), (over, "1,132,128"))) == {}, once
    # Beside the time, a name: Elekta's equipment and its software.
    elekta = (
        ("Utrustning Vid viss tidpunkt", "1,700,000"),
        ("Mjukvara Vid viss tidpunkt", "300,000"),
        ("Över tid", "1,132,128"),
    )
    assert set(_read(_lines(*elekta))) == {"esef:products"}


def test_a_day_a_note_s_number_and_letters_nobody_can_read_name_no_part() -> None:
    # Brunello Cucinelli 2023: a figure and its change. Unite Group 2023: a note's number.
    assert _read(_lines(("31 dicembre", "2,000,000"), ("Variazione", "1,132,128"))) == {}
    unite = (("2.2a", "3,000,000"), ("Impact of non-controlling interests", "132,000"),
             ("Operations segment", "128"))  # fmt: skip
    assert _read(_lines(*unite)) == {}
    # Gamma Communications 2025 sets one of its lines in a font that maps to no text.
    line = "\ue6d1\ue6e4\ue6de\ue6d8\ue6da"
    assert _read(_lines((line, "2,000,000"), ("Equipment sales", "1,132,128"))) == {}
    # A marker in such a font at a name's end is taken off.
    marked = _read(_lines(("Voice\ue004", "2,000,000"), ("Equipment sales", "1,132,128")))
    assert marked == {"esef:products": {"Voice": 2_000_000, "Equipment sales": 1_132_128}}


def test_regions_are_geography_in_a_revenue_note() -> None:
    for names in (
        ("US", "China", "Other markets"),  # Volvo Cars
        ("Indien", "Mellanöstern och Afrika", "Övriga världen"),  # Truecaller
        ("Mercato Nazionale", "Paesi UE", "Altri Paesi"),  # Mondadori
        ("LARMEA", "APAC", "Peet's"),  # JDE Peet's
        ("The Netherlands", "Other EMEA countries", "North Asia"),  # Akzo Nobel
    ):
        rows = zip(names, ("2,000,000", "1,000,000", "132,128"), strict=True)
        assert set(_read(_lines(*rows))) == {"esef:geography"}, names


def test_a_table_of_one_year_is_read_whatever_its_corner_says() -> None:
    rows = [["Voice", "2,000,000"], ["Equipment sales", "1,132,128"], ["Total", "3,132,128"]]
    for corner in ("EUR 1,000", "In thousands of euros", "Year ended", "EUR '000", "€m", ""):
        assert set(_read(_table([[corner, "2025"], *rows], "Revenue"))) == {"esef:products"}, corner
    # A row that is no corner stays a figure: 2025 employees are nobody's year.
    assert _read(_table([["Employees", "2025"], *rows], "Revenue")) == {}


def test_a_subtotal_the_report_does_not_tag_does_not_stand_for_its_total() -> None:
    """Hydro's products come to 211,125 m before what its price hedges took off, and to the
    207,971 m it tags after: the first is no figure of its accounts, and read first it left the
    table with no split at all."""
    note = _table(
        [
            ["NOK millioner", "2025", "2024"],
            ["Pressbolt", "134.731", "130.632"],
            ["Aluminiumoksid", "76.394", "73.476"],
            ["Sum driftsinntekter fra kontrakter med kunder", "211.125", "204.108"],
            ["Andre driftsinntekter", "(3.154)", "(472)"],
            ["Sum driftsinntekter", "207.971", "203.636"],
        ]
    )
    assert _read(note, tagged=207_971_000_000) == {
        "esef:products": {
            "Pressbolt": 134_731_000.0,
            "Aluminiumoksid": 76_394_000.0,
            "Andre driftsinntekter": -3_154_000.0,
        }
    }


def test_countries_beside_regions_are_no_businesses() -> None:
    """OEM's segments are three regions; its customers' countries stand under the same heading.
    (Its tagged figure holds other income, so each table is read by its own total.)"""
    regions = _table(
        [
            ["MSEK", "Sverige", "Finland, Baltikum och Kina", "Övriga Europa", "Totalt"],
            ["Extern nettoomsättning", "3102", "978", "1238", "5318"],
        ],
        "Rörelsesegment 2025",
    )
    countries = _table(
        [
            ["MSEK", "2025"],
            ["Sverige", "3089"],
            ["Finland", "910"],
            ["Irland", "308"],
            ["Storbritannien", "232"],
            ["Polen", "779"],
            ["Nettoomsättning", "5318"],
        ],
        "Rörelsesegment",
    )
    splits = _read("", regions + countries, tagged=5_600_000_000)
    assert set(splits) == {"esef:geography"}, splits
    assert splits["esef:geography"]["Övriga Europa"] == 1_238_000.0


def test_how_long_leases_run_is_no_list_of_what_is_sold() -> None:
    """Its total is the revenue the report tags, and it is no split of it."""
    note = _table(
        [
            ["EUR 1.000", "2025"],
            ["Binnen één jaar", "2.100.000"],
            ["Tussen één en vijf jaar", "900.000"],
            ["Meer dan vijf jaar", "132.128"],
            ["Totaal", "3.132.128"],
        ]
    )
    assert _read(note) == {}
