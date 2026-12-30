"""ESEF: the index's answers, a filer's list, and a report's segment note read.

The report fixtures are nine real annual reports from filings.xbrl.org, captured 2026-11-28 and
trimmed to what `read_report` reads: the segment-note blocks and every non-dimensional monetary
fact (the anchors). Each exercises a European table shape the gate found:
  - L'Oréal (FR): divisions as rows, zones with an `of which` row, a product table under
    `par métier`, and zones under a column headed only `2025`;
  - LVMH (FR): external sales beside gross sales, and a quarterly table restating the year;
  - Schneider (FR): labels wrapped over three header rows, a corporate-costs column;
  - Iberdrola (ES): `sin dato` in every empty cell, segments stated before discontinued ops;
  - Inditex (ES, January year end): a year row over every column, segments before intersegment;
  - Atlas Copco (SE): the year in the label cell above the segment names;
  - Enel (IT, English): labels continued on the next row, a heading broken mid-word;
  - ASML (NL): regions as rows under a year row;
  - Airbus (NL): a note tagged as a converted page (`test_esef_own_totals`).
The `*_filings.json` are each filer's whole list as the index served it.
"""

from __future__ import annotations

import gzip
from collections import defaultdict
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
import respx

from muffin_ingest.facets import esef
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.providers import xbrl_org
from muffin_ingest.providers.documents import Document
from tests.unit import esef_rules

FIXTURES = Path(__file__).parent.parent / "fixtures" / "esef"
VOCABULARY = esef_rules.vocabulary()


def _report(name: str) -> esef.ReportRead:
    body = gzip.decompress((FIXTURES / name).read_bytes())
    return esef.read_report(body, VOCABULARY)


def _splits(
    read: esef.ReportRead, metric: str = "revenue"
) -> dict[tuple[str, str], dict[str, float]]:
    out: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
    for f in read.note.facts:
        if f.partition_id and f.metric_code == metric and f.parent_member is None:
            out[(f.axis, f.period_ending)][f.member_code.removeprefix("esef:")] = f.value
    return out


def _target(read: esef.ReportRead, axis: str, end: str) -> float | None:
    found = {
        f.reconciled_to
        for f in read.note.facts
        if f.partition_id
        and f.axis == axis
        and f.period_ending == end
        and f.metric_code == "revenue"
    }
    assert len(found) == 1, found
    return found.pop()


# ── Reports ────────────────────────────────────────────────────────────────────────────────────


def test_loreal_states_three_splits_each_adding_up_to_its_tagged_revenue() -> None:
    read = _report("loreal_2025-12-31.json.gz")
    splits = _splits(read)
    assert splits[("esef:segments", "2025-12-31")] == {
        "Produits Professionnels": 5_163_000_000.0,
        "Produits Grand Public": 16_089_700_000.0,
        "Luxe": 15_595_100_000.0,
        "Beauté Dermatologique": 7_204_100_000.0,
    }
    zones = splits[("esef:geography", "2025-12-31")]
    # `dont France` is an "of which" row: France is inside Europe, never beside it.
    assert set(zones) == {"Europe", "Amérique du Nord", "Asie du Nord", "SAPMENA \u2013 SSA",
                          "Amérique Latine"}  # fmt: skip
    assert set(splits[("esef:products", "2025-12-31")]) >= {"Maquillage", "Parfums", "Coloration"}
    for axis in ("esef:segments", "esef:geography", "esef:products"):
        assert _target(read, axis, "2025-12-31") == 44_052_000_000.0
    # Three years, each read from its own table.
    assert {end for _, end in splits} == {"2023-12-31", "2024-12-31", "2025-12-31"}


def test_a_wrapped_header_is_one_label_and_a_cost_centre_no_segment() -> None:
    read = _report("schneider_2025-12-31.json.gz")
    business = _splits(read)[("esef:segments", "2025-12-31")]
    assert business == {"Gestion de l'énergie": 33_130_000_000.0,
                        "Automatismes industriels": 7_022_000_000.0}  # fmt: skip
    # `dont France` under `Europe de l'Ouest` is a subset column, never a region of its own.
    assert set(_splits(read)[("esef:geography", "2025-12-31")]) == {
        "Europe de l'Ouest", "Asie Pacifique", "Amérique du Nord", "Reste du monde",
    }  # fmt: skip


def test_external_sales_are_the_split_and_a_restating_table_adds_nothing() -> None:
    read = _report("lvmh_2024-12-31.json.gz")
    business = _splits(read)[("esef:segments", "2024-12-31")]
    # `Ventes hors Groupe`, not `Total des ventes` (gross of intra-group sales): 40,990 m,
    # not 41,060.
    assert business["Mode et Maroquinerie"] == 40_990_000_000.0
    assert len(business) == 6
    per_member: defaultdict[str, int] = defaultdict(int)
    for f in read.note.facts:
        if (
            f.axis == "esef:segments"
            and f.metric_code == "revenue"
            and f.period_ending == "2024-12-31"
        ):
            per_member[f.member_code] += 1
    # The quarterly table's `Total 2024` row states the year again, gross: never a second split.
    assert set(per_member.values()) == {1}


def test_segments_stated_before_eliminations_reconcile_to_the_total_less_them() -> None:
    read = _report("inditex_2026-01-31.json.gz")
    business = _splits(read)[("esef:segments", "2026-01-31")]
    assert sum(business.values()) == 40_107_000_000.0
    # The tagged revenue is 39,864 m; the filing's own intersegment column is (243) m.
    assert _target(read, "esef:segments", "2026-01-31") == 40_107_000_000.0
    assert _target(read, "esef:geography", "2026-01-31") == 39_864_000_000.0
    assert set(_splits(read)[("esef:geography", "2026-01-31")]) == {
        "España", "Resto Europa", "América", "Asia y resto del Mundo",
    }  # fmt: skip


def test_a_business_table_after_a_geographic_sentence_stays_business() -> None:
    """Iberdrola introduces a table of assets "by geographic location" and follows it with its
    business segments under no sentence at all: a kind named in prose is local to its table."""
    read = _report("iberdrola_2025-12-31.json.gz")
    splits = _splits(read)
    assert set(splits[("esef:segments", "2025-12-31")]) == {
        "Redes", "Renovables y Generación Sostenible", "Clientes",
        "Otros negocios, Corporación y ajustes",
    }  # fmt: skip
    assert "México" in splits[("esef:geography", "2025-12-31")]  # `(Nota 18)` stripped
    # Before discontinued operations: 45,547 m against a tagged 44,076 m.
    assert _target(read, "esef:segments", "2025-12-31") == 45_547_000_000.0


def test_a_year_in_the_label_cell_is_a_header_not_a_figure() -> None:
    read = _report("atlas_copco_2025-12-31.json.gz")
    business = _splits(read)[("esef:segments", "2025-12-31")]
    assert business == {
        "Kompressorteknik": 76_513_000_000.0,
        "Vakuum teknik": 36_700_000_000.0,
        "Industriteknik": 26_313_000_000.0,
        "Energiteknik": 28_817_000_000.0,
    }
    assert {f.currency for f in read.note.facts} == {"SEK"}


def test_a_label_continued_on_the_next_row_is_one_label() -> None:
    read = _report("enel_2024-12-31.json.gz")
    business = _splits(read)[("esef:segments", "2024-12-31")]
    assert business["End-user Markets"] == 39_215_000_000.0
    assert business["Holding and Services"] == -12_000_000.0
    assert sum(business.values()) == 78_947_000_000.0
    assert "Italy" in _splits(read)[("esef:geography", "2024-12-31")]


def test_regions_as_rows_under_a_year_row() -> None:
    read = _report("asml_2025-12-31.json.gz")
    regions = _splits(read)[("esef:geography", "2025-12-31")]
    assert regions["Taiwan"] == 8_337_900_000.0
    assert len(regions) == 9
    assert _target(read, "esef:geography", "2025-12-31") == pytest.approx(32_667_300_000.0)


# ── The interpreter's European rules, each with the case its absence gets wrong ────────────────

SPACED = sn.NoteVocabulary(
    headings=(
        sn.Heading(r"(?i)clients", "skip"),
        sn.Heading(r"(?i)géograph", "geography"),
        sn.Heading(r"(?i)segment", "business"),
    ),
    labels=(
        sn.Label(r"(?i)^chiffre d.affaires$", "revenue"),
        sn.Label(r"(?i)^total$", "total"),
        sn.Label(r"(?i)^éliminations?\b", "adjustment"),
    ),
    members=(sn.Heading(r"(?i)^(france|europe|asie)\b", "geography"),),
    spaced=True,
)
AXES = {"business": "x:seg", "geography": "x:geo"}
ANCHORS = (sn.Anchor("ifrs-full:Revenue", 100e6, "2025-01-01", "2025-12-31", None, "EUR"),)

#: A year over two calendar ones, which its label names by the one it ends in: `2025/26`.
SPLIT_YEAR = (sn.Anchor("ifrs-full:Revenue", 100e6, "2025-04-01", "2026-03-31", None, "EUR"),)


def _read(html: str, anchors: tuple[sn.Anchor, ...] = ANCHORS) -> sn.NoteRead:
    return sn.read_note(html, anchors, SPACED, axis_prefix="x:", axes=AXES, detect_numbers=True,
                        infer_scale=True)  # fmt: skip


def _table(rows: list[list[str]], before: str = "Information par segment") -> str:
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return f"<p>{before}</p><table>{body}</table>"


def test_a_year_row_above_the_names_is_a_header() -> None:
    read = _read(
        _table([["2025", "Alpha", "Beta", "Total"], ["Chiffre d'affaires", "60", "40", "100"]])
    )
    assert {f.member_code: f.value for f in read.facts} == {"x:Alpha": 60e6, "x:Beta": 40e6}


def test_a_group_header_spanning_columns_is_no_part_of_a_name() -> None:
    html = (
        "<p>Information par segment</p><table>"
        "<tr><td></td><td colspan='2'>Activités</td><td></td></tr>"
        "<tr><td></td><td>Alpha</td><td>Beta</td><td>Total</td></tr>"
        "<tr><td>Chiffre d'affaires</td><td>60</td><td>40</td><td>100</td></tr></table>"
    )
    assert {f.member_code for f in _read(html).facts} == {"x:Alpha", "x:Beta"}


def test_a_wrapped_name_is_joined_in_its_own_column() -> None:
    read = _read(_table([["", "Gestion de", "Automatismes", ""],
                         ["", "l'énergie", "industriels", "Total"],
                         ["Chiffre d'affaires", "60", "40", "100"]]))  # fmt: skip
    assert {f.member_code for f in read.facts} == {"x:Gestion de l'énergie",
                                                   "x:Automatismes industriels"}  # fmt: skip


def test_a_lower_case_row_continues_the_label_above() -> None:
    read = _read(_table([["", "Alpha", "Beta", "Total"],
                         ["Chiffre", "60", "40", "100"],
                         ["d'affaires", "", "", ""]]))  # fmt: skip
    assert {f.metric_code for f in read.facts} == {"revenue"}


def test_a_derived_target_is_taken_only_when_the_members_add_up_to_it() -> None:
    gross = _read(_table([["", "Alpha", "Beta", "Éliminations", "Total"],
                          ["Chiffre d'affaires", "65", "40", "(5)", "100"]]))  # fmt: skip
    assert {f.reconciled_to for f in gross.facts if f.partition_id} == {105e6}
    # The same table with members that already reconcile keeps the tagged figure.
    net = _read(_table([["", "Alpha", "Beta", "Éliminations", "Total"],
                        ["Chiffre d'affaires", "60", "40", "-", "100"]]))  # fmt: skip
    assert {f.reconciled_to for f in net.facts if f.partition_id} == {100e6}


def test_a_kind_named_in_prose_is_local_to_its_table() -> None:
    first = _table([["", "France", "Europe", "Total"], ["Chiffre d'affaires", "60", "40", "100"]],
                   before="Ventilation géographique")  # fmt: skip
    second = (
        "<table><tr><td></td><td>Alpha</td><td>Beta</td><td>Total</td></tr>"
        "<tr><td>Chiffre d'affaires</td><td>70</td><td>30</td><td>100</td></tr></table>"
    )
    axes = {f.member_code: f.axis for f in _read(first + second).facts}
    assert axes == {"x:France": "x:geo", "x:Europe": "x:geo", "x:Alpha": "x:seg", "x:Beta": "x:seg"}


def test_the_kind_nearest_the_table_in_a_sentence_wins() -> None:
    """A skip pattern tried first would call this a customer table: Inditex's sentence names its
    customers' location and then the geographic table it introduces."""
    sentence = "Ventes selon la localisation des clients, par zone géographique"
    rows = [["", "Alpha", "Beta", "Total"], ["Chiffre d'affaires", "60", "40", "100"]]
    read = _read(_table(rows, before=sentence))
    # The kind is geography, not skip: refused for want of places, not skipped as customers.
    assert (read.no_kind, read.skipped_kind) == (1, 0)
    places = [["", "France", "Europe", "Total"], ["Chiffre d'affaires", "60", "40", "100"]]
    assert {f.axis for f in _read(_table(places, before=sentence)).facts} == {"x:geo"}


def test_a_geography_table_with_no_reading_of_places_reads_nothing() -> None:
    """Lagercrantz describes each division's "geografiska marknader" in the prose above its
    segment note, and its revenue by customer market (industries) against its divisions took the
    kind. With no reading of places, the reader fell back to the divisions and filed them as
    geography: 66 of 1,231 geography splits since FY2022 had not one place among their members."""
    rows = [["", "Alpha", "Beta", "Total"],
            ["Infrastructure", "35", "25", "60"],
            ["Transport", "25", "15", "40"],
            ["Total", "60", "40", "100"]]  # fmt: skip
    read = _earn(_table(rows, before="Information géographique"))
    assert not read.facts
    assert read.no_kind == 1
    # The same grid under a business heading still reads.
    assert {f.axis for f in _earn(_table(rows)).facts} == {"x:seg"}
    # One known place is enough: a list of countries the vocabulary mostly does not know (Swedish
    # `Tyskland`, `Kanada`) is still the geography it says it is.
    countries = [["", "France", "Tyskland", "Kanada", "Total"],
                 ["Chiffre d'affaires", "50", "30", "20", "100"]]  # fmt: skip
    read = _read(_table(countries, before="Information géographique"))
    assert {f.axis for f in read.facts} == {"x:geo"}


def test_a_footnote_marker_glued_to_a_place_still_names_a_place() -> None:
    """A Swedish filer marks its regions `EMEA1`, `Asien3`, `Amerika2`: no word boundary follows
    the place, so no pattern matched, and the table read as no geography at all."""
    rows = [["", "France1", "Europe2", "Total"], ["Chiffre d'affaires", "60", "40", "100"]]
    read = _read(_table(rows, before="Information géographique"))
    assert {f.member_code: f.value for f in read.facts} == {"x:France1": 60e6, "x:Europe2": 40e6}
    # Places make the table geography under a neutral heading too, and the name is kept as filed.
    assert {f.axis for f in _read(_table(rows)).facts} == {"x:geo"}


def test_the_first_table_to_state_a_split_keeps_it() -> None:
    once = _table([["", "Alpha", "Beta", "Total"], ["Chiffre d'affaires", "60", "40", "100"]])
    again = _table([["", "Alpha", "Beta", "Éliminations", "Total"],
                    ["Chiffre d'affaires", "62", "43", "(5)", "100"]])  # fmt: skip
    values = [f.value for f in _read(once + again).facts if f.member_code == "x:Alpha"]
    assert values == [60e6]


def test_a_reference_in_a_name_is_stripped() -> None:
    assert sn.member_name("México (Nota 18)", spaced=True) == "México"
    assert sn.member_name("Operación discontinuada (Notas 2.c y 18)", spaced=True) == (
        "Operación discontinuada"
    )
    assert sn.member_name("Activos no corrientes (*)", spaced=True) == "Activos no corrientes"
    # A Japanese name is untouched by the European rules.
    assert sn.member_name("日本 (注)2") == "日本"


# ── Rules the first drain found (2026-11-28: 207 reports since FY2022, 44 placing a split) ──────

#: The same vocabulary, able to earn a metric by arithmetic: a line labelled by its column header
#: (`1.1.` over `31.12.2025`) is revenue only because its members add up to a tagged Revenue.
EARNING = sn.NoteVocabulary(
    headings=SPACED.headings,
    labels=SPACED.labels,
    concepts=(("revenue", r"^Revenue$"),),
    members=SPACED.members,
    spaced=True,
)


def _earn(html: str) -> sn.NoteRead:
    return sn.read_note(html, ANCHORS, EARNING, axis_prefix="x:", axes=AXES, detect_numbers=True,
                        infer_scale=True)  # fmt: skip


def test_a_date_in_the_header_is_text_not_a_figure() -> None:
    """KONE heads its columns `1.1.` over `31.12.2025`. Read in the comma convention the date
    becomes the figure 31,122,025, the header ends a row early, and that row's label becomes a
    member worth thirty-one million that no total can match."""
    read = _earn(_table([["", "1.1.\u2013", "%"],
                         ["Liikevaihto", "31.12.2025", ""],
                         ["Alpha", "60,0", "60"],
                         ["Beta", "40,0", "40"],
                         ["Total", "100,0", ""]]))  # fmt: skip
    assert {f.member_code: f.value for f in read.facts} == {"x:Alpha": 60e6, "x:Beta": 40e6}
    # A date is never rewritten as a figure, and a figure beside it still is.
    table = sn.in_convention(sn.Table(rows=[["31.12.2025", "1.234,5", "1.1.2025"]]), "comma")
    assert table.rows == [["31.12.2025", "1234.5", "1.1.2025"]]


def test_a_list_of_note_numbers_is_no_figure_and_casts_no_vote() -> None:
    """Aker Solutions prints `10.11.12.17` beside a line. Its `.17` voted the whole table into the
    point convention, `46.105` read as 46.105 under an inferred billion, and every figure under a
    thousand came out a thousandfold too large: Life Cycle's operating income served as 931
    billion (the gate, 2026-12-13). Grouped by three, the points are thousands marks."""
    rows = [["", "Note", "Alpha", "Beta", "Total"],
            ["Revenue", "", "46.105", "15.007", "61.112"],
            ["Operating income", "10.11.12.17", "2.312", "931", "3.243"]]  # fmt: skip
    table = sn.Table(rows=rows)
    assert sn.convention_of(table) == "comma"
    assert sn.in_convention(table, "comma").rows[2][1:] == ["10.11.12.17", "2312", "931", "3243"]
    # Groups of three stay a figure, in either convention.
    assert sn.convention_of(sn.Table(rows=[["1.234.567"]])) == "comma"
    # A NOTES COLUMN casts no vote however its lists are written: Aker's FY2022 `10, 11` read as
    # `10,11` outvoted every `14,808` in the table. Its cells are left as printed.
    notes = [["", "Notes", "Alpha", "Total"],
             ["Revenue", "", "14,808", "15,281"],
             ["Depreciation", "10, 11", "-1,234", "-1,240"]]  # fmt: skip
    assert sn.convention_of(sn.Table(rows=notes)) == "point"
    assert sn.in_convention(sn.Table(rows=notes), "comma").rows[2][1] == "10, 11"
    # THE TAIL OF A SPLIT ENGLISH DATE is a date: Universal Music Group's `Year ended December`
    # over `31, 2025` read as `31,2025` and turned its tables to the comma decimal.
    dated = [["", "Note", "Alpha", "Total"],
             ["Year ended December", "", "", ""],
             ["31, 2025", "", "", ""],
             ["Revenues", "", "9,456", "12,507"]]  # fmt: skip
    assert sn.convention_of(sn.Table(rows=dated)) == "point"
    assert sn.in_convention(sn.Table(rows=dated), "comma").rows[2][0] == "31, 2025"
    # Outside a notes column the same cell still votes: a converted page prints `111, 0`.
    assert sn.convention_of(sn.Table(rows=[["", "Alpha"], ["Revenue", "111, 0"]])) == "comma"
    assert sn.in_convention(sn.Table(rows=[["1.234.567"]]), "comma").rows == [["1234567"]]


@pytest.mark.parametrize("total", ["Acme", "To t a l"])
def test_a_member_equal_to_the_sum_of_the_others_is_the_total(total: str) -> None:
    """Signify and MFE head their total column with the company's own name, and Johnson
    Matthey's converted page spaces `Total` into `To t a l`: no label names either, so the total
    was summed as a segment and every line came to twice the tagged figure."""
    read = _read(_table([["", "Alpha", "Beta", total],
                         ["Chiffre d'affaires", "60", "40", "100"]]))  # fmt: skip
    assert {f.member_code: f.value for f in read.facts} == {"x:Alpha": 60e6, "x:Beta": 40e6}


def test_a_total_found_by_value_allows_for_the_eliminations() -> None:
    read = _read(_table([["", "Alpha", "Beta", "Éliminations", "Acme"],
                         ["Chiffre d'affaires", "65", "40", "(5)", "100"]]))  # fmt: skip
    assert {f.member_code for f in read.facts if f.partition_id} == {"x:Alpha", "x:Beta"}
    assert {f.reconciled_to for f in read.facts if f.partition_id} == {105e6}


def test_a_line_that_already_reconciles_keeps_every_member() -> None:
    """Gamma happens to equal Alpha and Beta together. The members add up to the tagged figure as
    they stand, so none of them is the total: the rule applies only to a line that reconciles to
    nothing, and never between two members."""
    three = _read(_table([["", "Alpha", "Beta", "Gamma"],
                          ["Chiffre d'affaires", "30", "20", "50"]]))  # fmt: skip
    assert {f.member_code for f in three.facts} == {"x:Alpha", "x:Beta", "x:Gamma"}
    two = _read(_table([["", "Alpha", "Beta"], ["Chiffre d'affaires", "50", "50"]]))
    assert {f.member_code for f in two.facts} == {"x:Alpha", "x:Beta"}


#: A vocabulary that names two metrics by concept, so a total found by its tag can disagree with
#: the line's own label.
TAGGED = sn.NoteVocabulary(
    headings=SPACED.headings,
    labels=SPACED.labels,
    concepts=(
        ("revenue", r"^Revenue$"),
        ("operating_income", r"^ProfitLossFromOperatingActivities$"),
    ),
    members=SPACED.members,
    spaced=True,
)


def _tagged(html: str, *anchors: sn.Anchor) -> sn.NoteRead:
    return sn.read_note(html, list(anchors), TAGGED, axis_prefix="x:", axes=AXES,
                        detect_numbers=True, infer_scale=True)  # fmt: skip


def _tag(concept: str, value: float) -> sn.Anchor:
    return sn.Anchor(f"ifrs-full:{concept}", value, "2025-01-01", "2025-12-31", None, "EUR")


def test_a_total_beside_a_subtotal_is_found_by_its_tag() -> None:
    """Orkla sets its segments, a column for the portfolio companies they make up, Hydro Power,
    and the group headed only `Orkla`, under a Norwegian label no rule names. Every column read
    as a member came to twice the company or more, and its whole segment note was dropped. The
    last column holds exactly the tagged revenue: taken as the total, the members are partitioned
    against it, the segments are placed and the subtotal is kept unplaced."""
    read = _tagged(_table([["", "Alpha", "Beta", "Portfolio", "Power", "Acme"],
                           ["Salgsinntekter", "55", "40", "95", "5", "100"]]),
                   _tag("Revenue", 100e6))  # fmt: skip
    assert {f.member_code: f.partition_id for f in read.facts} == {
        "x:Alpha": 1,
        "x:Beta": 1,
        "x:Power": 1,
        "x:Portfolio": 0,
    }
    assert {f.metric_code for f in read.facts} == {"revenue"}
    assert {f.reconciled_to for f in read.facts if f.partition_id} == {100e6}


def test_a_total_found_by_its_tag_must_be_the_largest_member() -> None:
    """A segment that happens to equal the tagged figure is no total while a larger one stands
    beside it."""
    read = _tagged(_table([["", "Alpha", "Beta", "Gamma"],
                           ["Salgsinntekter", "150", "40", "100"]]),
                   _tag("Revenue", 100e6))  # fmt: skip
    assert read.facts == []


def test_a_total_found_by_its_tag_must_be_the_tag_of_the_line_s_own_metric() -> None:
    """A revenue line whose last column equals the tagged operating profit is not operating
    profit, and is not revenue either: nothing is read from it. Its members add up to that
    figure, so only the agreement of the label and the tag refuses them."""
    read = _tagged(_table([["", "Alpha", "Beta", "Portfolio", "Acme"],
                           ["Chiffre d'affaires", "60", "40", "100", "100"]]),
                   _tag("ProfitLossFromOperatingActivities", 100e6))  # fmt: skip
    assert read.facts == []


def test_a_split_read_by_its_tag_never_displaces_one_read_otherwise() -> None:
    """Veidekke states a cross-tab whose total is found only by its tag, then its revenue by
    country. Read in document order the cross-tab took the year's geography first, and the clean
    country split was dropped as a restatement. The tag is tried only after every table has been
    read the ordinary way."""
    cross = _table([["", "France", "Europe", "Sub", "Acme"],
                    ["Salgsinntekter", "60", "40", "100", "100"]],
                   before="Information géographique")  # fmt: skip
    clean = _table([["", "France", "Europe", "Asie"],
                    ["Chiffre d'affaires", "50", "30", "20"]],
                   before="Information géographique")  # fmt: skip
    read = _tagged(cross + clean, _tag("Revenue", 100e6))
    placed = {f.member_code: f.value for f in read.facts if f.partition_id}
    assert placed == {"x:France": 50e6, "x:Europe": 30e6, "x:Asie": 20e6}
    # Alone, the cross-tab is read by its tag.
    alone = _tagged(cross, _tag("Revenue", 100e6))
    assert {f.member_code for f in alone.facts if f.partition_id == 1} == {"x:France", "x:Europe"}


def test_every_table_is_kept_as_printed_with_what_the_reader_did_with_it() -> None:
    """The user's rule (2026-12-07): every table of the note is kept, read or not. Its cells are
    the ones printed, before the number convention: `60,0` stays `60,0`. A table read only by its
    tag is recorded as read."""
    clients = _table([["", "Client A"], ["Chiffre d'affaires", "12,0"]], before="Clients")
    split = _table([["", "Alpha", "Beta", "Total"],
                    ["Chiffre d'affaires", "60,0", "40,0", "100,0"]])  # fmt: skip
    tagged = _table([["", "France", "Europe", "Sub", "Acme"],
                     ["Salgsinntekter", "60", "40", "100", "100"]],
                    before="Information géographique")  # fmt: skip
    read = _tagged(clients + split + tagged, _tag("Revenue", 100e6))
    assert [(t.position, t.kind, t.outcome) for t in read.printed] == [
        (0, "skip", "skipped_kind"),
        (1, "business", "read"),
        (2, "geography", "read"),
    ]
    assert read.printed[1].rows[1] == ["Chiffre d'affaires", "60,0", "40,0", "100,0"]
    assert read.printed[0].heading == "Clients"


def test_two_columns_of_one_name_under_two_groups_are_two_members() -> None:
    """Bakkafrost sets `Faroe Islands` and `Scotland` under both `Freshwater` and `Farming`.
    Named by their own cells alone, the second pair merged into the first and the split fell
    DKK 5.2 m short of its total."""
    html = (
        "<p>Information par segment</p><table>"
        "<tr><td></td><td colspan='2'>Freshwater</td><td colspan='2'>Farming</td><td></td></tr>"
        "<tr><td></td><td>Faroe</td><td>Scotland</td><td>Faroe</td><td>Scotland</td>"
        "<td>Total</td></tr>"
        "<tr><td>Chiffre d'affaires</td><td>10</td><td>20</td><td>30</td><td>40</td>"
        "<td>100</td></tr></table>"
    )
    assert {f.member_code: f.value for f in _read(html).facts} == {
        "x:Freshwater Faroe": 10e6, "x:Freshwater Scotland": 20e6,
        "x:Farming Faroe": 30e6, "x:Farming Scotland": 40e6,
    }  # fmt: skip


def test_a_table_of_places_after_a_sentence_about_customers_is_geography() -> None:
    """Sartorius Stedim states that no customer exceeds 10% of revenue, then gives its revenue by
    region. The sentence names customers, a skipped kind, and the table of places that follows it
    reconciled exactly and was read as nothing."""
    rows = [["", "France", "Europe", "Total"], ["Chiffre d'affaires", "60", "40", "100"]]
    read = _read(_table(rows, before="Aucun des clients ne dépasse 10 % du chiffre d'affaires"))
    assert {f.axis for f in read.facts} == {"x:geo"}
    # A customer table proper stays skipped: its members are no places.
    customers = [["", "Client A", "Client B", "Total"], ["Chiffre d'affaires", "60", "40", "100"]]
    assert not _read(_table(customers, before="Principaux clients")).facts


def test_a_word_split_by_an_empty_span_is_one_word() -> None:
    """A page converted from PDF (pdf2htmlEX) splits words with empty kerning spans:
    `Clean A<span></span>ir`. Joined with a space, every name and label was letter-spaced
    (`Cle an A ir`, `To t a l`), so no pattern matched it, and the text before a table arrived in
    fragments (`Mar`, `ch 2026`) no heading could match either. Only a block ends a word."""
    html = (
        "<div>Information par seg<span class='_'></span>ment</div>"
        "<table><tr><td></td><td>Fra<span class='_'></span>nce</td><td>Eu<span></span>rope</td>"
        "<td>To<span></span>tal</td></tr>"
        "<tr><td><p>Chiffre</p><p>d'affaires</p></td><td>60</td><td>40</td><td>100</td></tr>"
        "</table>"
    )
    [table] = sn.tables(html, inline=True)
    assert table.before == ["Information par segment"]
    assert table.rows[0] == ["", "France", "Europe", "Total"]
    assert table.rows[1][0] == "Chiffre d'affaires"
    assert {f.member_code: f.axis for f in _read(html).facts} == {
        "x:France": "x:geo", "x:Europe": "x:geo"
    }  # fmt: skip
    # Japanese notes are read as they always were: a chunk is a word.
    [jp] = sn.tables(html)
    assert jp.rows[0][1] == "Fra nce"


def test_a_header_cell_holding_a_year_is_no_part_of_a_name() -> None:
    """A period label over the columns (`2025/26`, `52 weeks to 27 February 2025`,
    `Januari-december 2024`) is no part of a segment's name, whether it spans the columns or sits
    above one: Matas read as `KICKS 2025/26`, and a split for two years named its members by the
    year and never merged them."""
    html = (
        "<p>Information par segment</p><table>"
        "<tr><td></td><td colspan='3'>2025/26</td><td colspan='3'>2024/25</td></tr>"
        "<tr><td></td><td>Alpha</td><td>Beta</td><td>Total</td>"
        "<td>Alpha</td><td>Beta</td><td>Total</td></tr>"
        "<tr><td>Chiffre d'affaires</td><td>60</td><td>40</td><td>100</td>"
        "<td>55</td><td>35</td><td>90</td></tr></table>"
    )
    assert {f.member_code for f in _read(html, SPLIT_YEAR).facts} == {"x:Alpha", "x:Beta"}
    own = _read(_table([["", "52 weeks to 27 February 2025", "", ""],
                        ["", "Alpha", "Beta", "Total"],
                        ["Chiffre d'affaires", "60", "40", "100"]]))  # fmt: skip
    assert {f.member_code for f in own.facts} == {"x:Alpha", "x:Beta"}


def test_two_spans_meeting_letter_to_digit_are_two_words() -> None:
    """Matas's converter sets `KICKS` and `2025/26` as two spans on two lines of one cell with no
    space between them, where pdf2htmlEX splits inside a word. A letter meeting a digit, or a
    lower-case letter meeting a capital, is a boundary; letters meeting letters are one word."""
    html = (
        "<p>Information par segment</p><table>"
        "<tr><td></td><td><span>KICKS</span><span>2025/26</span></td>"
        "<td><span>Matas</span><span>2025/26</span></td><td>Total</td></tr>"
        "<tr><td><span>Chiffre d'</span><span>affaires</span></td><td>60</td><td>40</td>"
        "<td>100</td></tr></table>"
    )
    [table] = sn.tables(html, inline=True)
    assert table.rows[0][1:3] == ["KICKS 2025/26", "Matas 2025/26"]
    assert table.rows[1][0] == "Chiffre d'affaires"
    assert sn.tables("<table><tr><td><span>Asset</span><span>Management</span></td></tr></table>",
                     inline=True)[0].rows[0] == ["Asset Management"]  # fmt: skip


def test_a_skip_named_in_a_sentence_pointing_elsewhere_is_about_that_note() -> None:
    """Schroders closes the paragraph above its segment table with `A reconciliation … is
    included in note 1(b)`. That reconciliation is another table: the table below is the split."""
    rows = [["", "Alpha", "Beta", "Total"], ["Chiffre d'affaires", "60", "40", "100"]]
    prose = ("Le Groupe a deux segments, Alpha et Beta. La réconciliation au résultat "
             "figure dans la note 1(b).")  # fmt: skip
    rules = sn.NoteVocabulary(
        headings=(*SPACED.headings, sn.Heading(r"(?i)réconciliation", "skip")),
        labels=SPACED.labels, members=SPACED.members, spaced=True,
    )  # fmt: skip
    read = sn.read_note(_table(rows, before=prose), ANCHORS, rules, axis_prefix="x:", axes=AXES,
                        detect_numbers=True, infer_scale=True)  # fmt: skip
    assert {f.member_code for f in read.facts} == {"x:Alpha", "x:Beta"}
    # A reconciliation the sentence introduces is still skipped.
    here = _table(rows, before="La réconciliation au résultat est la suivante :")
    assert not sn.read_note(here, ANCHORS, rules, axis_prefix="x:", axes=AXES,
                            detect_numbers=True, infer_scale=True).facts  # fmt: skip


def test_a_date_casts_no_vote_on_the_number_convention() -> None:
    """A dotted date ends in four digits after a point, which reads as a decimal. Counted, one
    date outvotes three `6.000.000`s, which carry only the thousands evidence, and in the point
    convention those are no figures at all."""
    read = _read(_table([["", "31.12.2025", ""],
                         ["", "Alpha", "Beta"],
                         ["Chiffre d'affaires", "60.000.000", "40.000.000"]]))  # fmt: skip
    assert {f.member_code: f.value for f in read.facts} == {"x:Alpha": 60e6, "x:Beta": 40e6}


def test_two_members_are_never_a_member_and_its_total() -> None:
    """A two-member line that reconciles to nothing is not read as one segment and its total:
    a split of one member is no split."""
    assert not _read(_table([["", "Alpha", "Beta"], ["Chiffre d'affaires", "100", "100"]])).facts


def test_a_year_over_two_calendar_ones_is_the_one_it_ends_in() -> None:
    """Sectra heads its columns `25/26 | 24/25`; `24/26` is no year, and `2/3` none either."""
    assert sn._column_year("25/26") == "2026" and sn._column_year("2024/2025") == "2025"
    assert sn._column_year("2025/26") == "2026" and sn._column_year("99/00") == "2000"
    assert sn._column_year("24/26") is None and sn._column_year("2/3") is None


def test_a_name_spanning_its_year_columns_is_the_name() -> None:
    """Bonheur sets each segment over its two years (`2025/26 | 2024/25`). With no cell of its
    own, the column is named by the span above it, never by the period below."""
    html = (
        "<p>Information par segment</p><table>"
        "<tr><td></td><td colspan='2'>Alpha</td><td colspan='2'>Beta</td>"
        "<td colspan='2'>Total</td></tr>"
        "<tr><td></td>" + "<td>2025/26</td><td>2024/25</td>" * 3 + "</tr>"
        "<tr><td>Chiffre d'affaires</td><td>60</td><td>55</td><td>40</td><td>35</td>"
        "<td>100</td><td>90</td></tr></table>"
    )
    assert {f.member_code: f.value for f in _read(html, SPLIT_YEAR).facts} == {
        "x:Alpha": 60e6,
        "x:Beta": 40e6,
    }


def test_a_skip_in_a_sentence_about_another_table_is_ignored() -> None:
    rows = [["", "Alpha", "Beta", "Total"], ["Chiffre d'affaires", "60", "40", "100"]]
    rules = sn.NoteVocabulary(
        headings=(*SPACED.headings, sn.Heading(r"(?i)réconciliation", "skip")),
        labels=SPACED.labels, members=SPACED.members, spaced=True,
    )  # fmt: skip
    prose = "Deux segments. La réconciliation au résultat figure au compte de résultat."
    read = sn.read_note(_table(rows, before=prose), ANCHORS, rules, axis_prefix="x:", axes=AXES,
                        detect_numbers=True, infer_scale=True)  # fmt: skip
    assert {f.member_code for f in read.facts} == {"x:Alpha", "x:Beta"}
    heading = _table(rows, before="(b) Réconciliation au résultat opérationnel")
    assert not sn.read_note(heading, ANCHORS, rules, axis_prefix="x:", axes=AXES,
                            detect_numbers=True, infer_scale=True).facts  # fmt: skip


def test_the_total_column_of_a_cross_tab_is_the_company_split_along_the_other_axis() -> None:
    """VBG sets its countries as rows and its segments as columns. The `Total` column holds the
    company's revenue by country; labelled a total, it once earned no metric."""
    read = _earn(_table([["", "Alpha", "Beta", "Total"],
                         ["France", "40", "20", "60"],
                         ["Europe", "25", "15", "40"],
                         ["Total", "65", "35", "100"]]))  # fmt: skip
    # Both ways reconcile here, two members each: the places are the geography split.
    assert {f.member_code: f.value for f in read.facts} == {"x:France": 60e6, "x:Europe": 40e6}
    assert {f.axis for f in read.facts} == {"x:geo"}


def test_a_caption_over_one_of_two_same_named_columns_is_no_group() -> None:
    """Pharming's `Amounts in US$ '000` spans its label column and its first `RUCONEST®`, not the
    second. A group tells two columns of one name apart only when both sit under one."""
    html = (
        "<p>Information par segment</p><table>"
        "<tr><td colspan='2'>Amounts in US$ '000</td><td></td><td>2025</td><td></td><td></td>"
        "<td>2024</td></tr>"
        "<tr><td></td><td>Alpha</td><td>Beta</td><td>Total</td><td>Alpha</td><td>Beta</td>"
        "<td>Total</td></tr>"
        "<tr><td>Chiffre d'affaires</td><td>60</td><td>40</td><td>100</td><td>55</td><td>35</td>"
        "<td>90</td></tr></table>"
    )
    assert {f.member_code: f.value for f in _read(html).facts} == {"x:Alpha": 60e6, "x:Beta": 40e6}


def test_two_neighbours_of_equal_text_are_two_cells_not_a_span() -> None:
    """Schroders sets `Management` under both `Asset` and `Wealth`. Taken for a span, it named
    neither: the parser knows which cells a colspan repeated, and these are two cells."""
    read = _read(_table([["", "Asset", "Wealth", ""],
                         ["", "Management", "Management", "Total"],
                         ["Chiffre d'affaires", "60", "40", "100"]]))  # fmt: skip
    assert {f.member_code for f in read.facts} == {"x:Asset Management", "x:Wealth Management"}
    # A unit set over every column, cell by cell, is a caption and names no column.
    units = _read(_table([["", "Alpha", "Beta", "Total"],
                          ["", "€ million", "€ million", "€ million"],
                          ["Chiffre d'affaires", "60", "40", "100"]]))  # fmt: skip
    assert {f.member_code for f in units.facts} == {"x:Alpha", "x:Beta"}


def test_a_value_total_closes_its_line_and_is_its_largest_member() -> None:
    """An income statement read down a column has a line equal to the sum of every line below it
    (EQT's revenue against its costs and results). Only the last member, and the largest, is
    taken for a total no label names."""
    first = _read(_table([["", "Acme", "Alpha", "Beta"],
                          ["Chiffre d'affaires", "100", "60", "40"]]))  # fmt: skip
    assert not first.facts
    small = _read(_table([["", "Alpha", "Beta", "Gamma", "Delta"],
                          ["Chiffre d'affaires", "150", "-80", "30", "100"]]))  # fmt: skip
    assert not small.facts


def test_a_year_at_either_end_of_a_name_is_no_part_of_it() -> None:
    assert sn._member_text("KICKS 2025/26", True) == "KICKS"
    assert sn._member_text("2024 Healthcare Services", True) == "Healthcare Services"
    assert sn._member_text("2024", True) == ""
    assert sn._member_text("Vision Europe", True) == "Vision Europe"


def test_a_name_opening_with_a_total_word_is_the_total() -> None:
    """Rolls-Royce's reconciliation sets `Total underlying` beside `Underlying adjustments`; read
    as members they split statutory revenue into its own bridge. And SCA's last column is
    `Summa koncernen`: it closes the line, it is not dropped from it."""
    read = _read(_table([["", "Total underlying", "Adjustments to statutory", "Statutory"],
                         ["Chiffre d'affaires", "95", "5", "100"]]))  # fmt: skip
    assert not read.facts
    sca = _read(_table([["", "Skog", "Massa", "Éliminations", "Summa koncernen"],
                        ["Chiffre d'affaires", "70", "50", "(20)", "100"]]))  # fmt: skip
    assert {f.member_code for f in sca.facts if f.partition_id} == {"x:Skog", "x:Massa"}
    assert sn._member_text("TotalEnergies", True) == "TotalEnergies"


def test_a_unit_or_a_note_number_names_no_column() -> None:
    """Moonpig heads its columns `Note | £000 | £000 | £000 | £000`: the units joined every name
    and the `Group` column stopped reading as the total."""
    read = _read(_table([["", "", "Alpha", "Beta", "Total"],
                         ["", "Note", "£000", "£000", "£000"],
                         ["Chiffre d'affaires", "4", "60.000", "40.000", "100.000"]]))  # fmt: skip
    assert {f.member_code for f in read.facts} == {"x:Alpha", "x:Beta"}
    # A name spanning its value and share columns names both: the units under it name neither.
    html = (
        "<p>Information par segment</p><table>"
        "<tr><td></td><td colspan='2'>Alpha</td><td colspan='2'>Beta</td><td colspan='2'>Total</td>"
        "</tr><tr><td></td>" + "<td>€ million</td><td>%</td>" * 3 + "</tr>"
        "<tr><td>Chiffre d'affaires</td><td>60</td><td>60</td><td>40</td><td>40</td>"
        "<td>100</td><td>100</td></tr></table>"
    )
    assert {f.member_code: f.value for f in _read(html).facts} == {"x:Alpha": 60e6, "x:Beta": 40e6}
    # A caption repeated cell by cell over every column names none of them.
    caption = _read(_table([["", "Operating segments", "Operating segments", ""],
                            ["", "Alpha", "Beta", "Total"],
                            ["Chiffre d'affaires", "60", "40", "100"]]))  # fmt: skip
    assert {f.member_code for f in caption.facts} == {"x:Alpha", "x:Beta"}
    for unit in ("£m", "€ million", "US$000", "MSEK", "DKKm", "%", "(in € millions)"):
        assert sn._caption(unit), unit
    for name in ("USA", "Europe", "UK", "Mining"):
        assert not sn._caption(name), name


# ── A filer's list ─────────────────────────────────────────────────────────────────────────────


def test_interim_reports_are_not_annual_ones() -> None:
    listed = esef.parse_filings((FIXTURES / "novo_nordisk_filings.json").read_bytes())
    assert listed is not None and len(listed) > 12
    annual = esef.annual_reports(listed, (12, 31))
    assert annual and {f.period_end[5:] for f in annual} == {"12-31"}
    assert annual[0].period_end > annual[-1].period_end  # newest first


def test_a_january_year_end_comes_from_the_calendar_and_a_refiling_wins() -> None:
    listed = esef.parse_filings((FIXTURES / "inditex_filings.json").read_bytes())
    assert listed is not None
    annual = esef.annual_reports(listed, (1, 31))
    by_end = {f.period_end: f.fxo_id for f in annual}
    assert len(by_end) == len({f.period_end for f in listed})
    # Two filings for FY2024 (`-0` and `-1`): the one the index added last is the one read.
    pair = sorted((f for f in listed if f.period_end == "2025-01-31"), key=lambda f: f.added or "")
    assert by_end["2025-01-31"] == pair[-1].fxo_id
    # Without its calendar nothing of Inditex's is annual: 31 January is no 31 December.
    assert not esef.annual_reports(listed, None)


def test_a_report_dated_after_it_was_published_is_left_out() -> None:
    """The index holds a Greek company's 2022 report under the year 4172: newest for ever."""
    listed = [
        esef.Listed(f"L-{end}", end, "GR", filed, filed, f"/{end}.json")
        for end, filed in (("4172-12-31", "2026-10-22"), ("2025-12-31", "2026-10-23"))
    ]
    assert [f.period_end for f in esef.annual_reports(listed, None)] == ["2025-12-31"]


def test_a_list_names_period_country_filing_date_and_report() -> None:
    listed = esef.parse_filings((FIXTURES / "loreal_filings.json").read_bytes())
    assert listed is not None
    newest = listed[0]
    assert newest.period_end == "2025-12-31" and newest.country == "FR"
    assert newest.filed == "2026-03-18"  # published, not the day the index added it
    assert newest.json_url is not None and newest.json_url.endswith(".json")
    assert esef.parse_filings(b"<html>Bad gateway</html>") is None
    rows = esef.filing_rows(["s1", "s2"], esef.annual_reports(listed, None))
    assert {r["report_type"] for r in rows} == {esef.ANNUAL}
    assert len(rows) == 2 * 5 and "segments_parsed_at" not in rows[0]


# ── Raw and the provider ───────────────────────────────────────────────────────────────────────


def _answer(body: bytes, status: int = 200, too_large: bool = False) -> xbrl_org.Answer:
    document = Document(
        url="https://filings.xbrl.org/x.json",
        body=body,
        content_type="application/json",
        fetched_at=datetime(2026, 11, 28, tzinfo=UTC),
    )
    return xbrl_org.Answer(document=document, status=status, too_large=too_large)


def test_a_report_is_answered_only_when_it_opens_as_json() -> None:
    assert esef.report_outcome(_answer(b'{"facts": {}}')) == "answered"
    assert esef.report_outcome(_answer(b"<html>gateway</html>")) == "not_json"
    assert esef.report_outcome(_answer(b"", status=404)) == "absent"
    assert esef.report_outcome(_answer(b"", too_large=True)) == "too_large"
    assert esef.list_outcome(_answer(b"<html></html>")) == "not_json"


def test_the_newest_finished_fetch_of_a_report_decides() -> None:
    rows = [
        {"document": "report", "accession": "A", "outcome": "not_json", "fetched_at": "2026-11-01",
         "run_id": "r1", "body": b"<html>"},
        {"document": "report", "accession": "A", "outcome": "answered", "fetched_at": "2026-11-02",
         "run_id": "r2", "body": b"{}"},
    ]  # fmt: skip
    held = esef.held_report(rows, "A")
    assert held is not None and held.outcome == "answered" and held.run_id == "r2"
    assert esef.report_body(rows, held) == b"{}"
    assert esef.held_report(rows, "B") is None


@respx.mock
def test_a_429_is_a_refusal_and_a_404_an_absence(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MUFFIN_USER_AGENT", "muffin-test/1.0 (ops@example.com)")
    monkeypatch.delenv("HTTP_CACHE_URL", raising=False)
    monkeypatch.delenv("XBRL_ORG_BASE_URL", raising=False)
    route = respx.get(url__regex=r".*/api/filings.*").mock(
        return_value=httpx.Response(200, content=b'{"data": []}')
    )
    answer = xbrl_org.filings("529900JI1GG6F7RKVI53")
    assert answer.status == 200 and esef.parse_filings(answer.document.body) == []
    sent = route.calls.last.request
    assert "entity.identifier" in str(sent.url) and sent.headers["X-Muffin-Cache-Bypass"] == "1"
    respx.get(url__regex=r".*/gone\.json").mock(return_value=httpx.Response(404))
    assert xbrl_org.report("/gone.json").status == 404
    respx.get(url__regex=r".*/busy\.json").mock(return_value=httpx.Response(429))
    with pytest.raises(xbrl_org.XbrlOrgRefused) as refused:
        xbrl_org.report("/busy.json")
    assert refused.value.status == 429


@respx.mock
@pytest.mark.parametrize("status", [502, 503, 504])
def test_a_gateway_s_answer_is_no_answer_from_the_index(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    """Our cache answers 502 or 504 when the index does not finish connecting. It says nothing about
    us, so it must not end a run as a 429 does."""
    monkeypatch.setenv("MUFFIN_USER_AGENT", "muffin-test/1.0 (ops@example.com)")
    respx.get(url__regex=r".*/slow\.json").mock(return_value=httpx.Response(status))
    with pytest.raises(xbrl_org.XbrlOrgTransport):
        xbrl_org.report("/slow.json")


def test_the_cache_location_proxies_to_the_index() -> None:
    assert xbrl_org._base().endswith(("filings.xbrl.org", "/xbrl-org"))


# ── 2026-12-12: a split of a company whose revenue is negative ──────────────────────────────────


def test_a_revenue_split_of_a_negative_total_is_kept_and_not_placed() -> None:
    """Quilter's FY2022 revenue is a tagged -3,527 m (investment returns on policyholder funds
    included), and its three segments add up to it exactly. Placed, it was served as a split of a
    negative company and failed market-verify on 2026-12-10. The members are kept, unplaced, with
    no `reconciled_to`; operating profit, which may be a loss, still reconciles on its own."""
    read = _tagged(_table([["", "Affluent", "Head Office", "High Net Worth", "Total"],
                           ["Revenue", "(3,754)", "13", "214", "(3,527)"],
                           ["Operating profit", "60", "(30)", "20", "50"]]),
                   _tag("Revenue", -3_527e6),
                   _tag("ProfitLossFromOperatingActivities", 50e6))  # fmt: skip
    revenue = {f.member_code: (f.value, f.partition_id, f.reconciled_to)
               for f in read.facts if f.metric_code == "revenue"}  # fmt: skip
    assert revenue == {
        "x:Affluent": (-3_754e6, 0, None),
        "x:Head Office": (13e6, 0, None),
        "x:High Net Worth": (214e6, 0, None),
    }
    profit = {f.member_code: f.partition_id for f in read.facts
              if f.metric_code == "operating_income"}  # fmt: skip
    assert profit == {"x:Affluent": 1, "x:Head Office": 1, "x:High Net Worth": 1}
    assert [t.outcome for t in read.printed] == ["read"]


def test_a_negative_revenue_split_teaches_no_other_line_its_split() -> None:
    """Segment assets reconcile to nothing (corporate assets sit outside them) and take the split
    revenue learned. A revenue split that is not placed has none to teach; a positive one does,
    which is what makes the first assertion mean something."""
    assets_label = sn.Label(r"(?i)^segment assets$", "total_assets")
    vocabulary = replace(TAGGED, labels=(*TAGGED.labels, assets_label))

    def assets(revenue: list[str], total: float) -> set[int]:
        html = _table([["", "Affluent", "Head Office", "High Net Worth", "Total"],
                       ["Revenue", *revenue],
                       ["Segment assets", "500", "100", "300", "1,000"]])  # fmt: skip
        read = sn.read_note(html, [_tag("Revenue", total), _tag("Assets", 1_000e6)], vocabulary,
                            axis_prefix="x:", axes=AXES, detect_numbers=True,
                            infer_scale=True)  # fmt: skip
        return {f.partition_id for f in read.facts if f.metric_code == "total_assets"}

    # ESEF infers the unit from the scale that places a split, so a table placing nothing yields
    # no figures; it is still kept as printed.
    assert 1 not in assets(["(3,754)", "13", "214", "(3,527)"], -3_527e6)
    assert assets(["60", "20", "20", "100"], 100e6) == {1}


def test_a_line_of_two_periods_side_by_side_is_dated_by_its_members_not_its_last_total() -> None:
    """A UK filer sets 2024 and 2023 in one row, each block with its Total: the line's last total is
    2023's, close to 2024's tag. The members (the first block) add up to 2024's tag exactly."""
    fy2024 = ("2024-01-01", "2024-12-29", None, "GBP")
    fy2023 = ("2023-01-02", "2023-12-31", None, "GBP")
    read = _tagged(_table([["", "UK", "Europe", "Total", "UK", "Europe", "Total"],
                           ["Revenue", "6,000.0", "4,000.0", "10,000.0", "6,001.0", "4,001.0",
                            "10,002.0"]]),
                   sn.Anchor("ifrs-full:Revenue", 10_000e6, *fy2024),
                   sn.Anchor("ifrs-full:Revenue", 10_002e6, *fy2023))  # fmt: skip
    assert {f.period_ending for f in read.facts} == {"2024-12-29"}
    assert {f.member_code: f.value for f in read.facts} == {"x:UK": 6_000e6, "x:Europe": 4_000e6}


# ── Nordic totals, group items and eliminations (measured 2026-12-12) ──────────────────────────


@pytest.mark.parametrize(
    ("label", "role"),
    [
        # A line break inside a word, judged rejoined: these sat inside splits as segments.
        ("Elimi- neringer", "adjustment"),
        ("Elimine- ringar", "adjustment"),
        ("Koncern- justeringar", "adjustment"),
        ("Koncern\u2013 gemensamt", "adjustment"),
        ("Koncern \u2013 övrigt", "adjustment"),
        ("Intäkts- juste- ringar", "adjustment"),
        ("Övriga koncern- gemensam verksamhet", "adjustment"),
        ("Koncernelimineringar", "adjustment"),
        ("Koncern- gemensamt", "adjustment"),
        ("ELIMINATI- ONS AND RECONCILI -ATIONS 2)", "adjustment"),
        ("Skillnad redovisnings- principer", "adjustment"),
        # Any elimination, in any of the reports' languages.
        ("Eliminoinnit", "adjustment"),
        ("Øvrige aktiviteter og elimineringer", "adjustment"),
        ("Koncernintern försäljning, eliminering", "adjustment"),
        ("Unallocated items", "adjustment"),
        # An elimination column is no intersegment revenue row: kept as a figure, never skipped.
        ("Inter-segment eliminations", "adjustment"),
        ("Inter- segment eliminations", "adjustment"),
        ("Éliminations intra-groupe", "adjustment"),
        ("Inter-segment revenue", "skip"),
        ("Intäkter mellan segment", "skip"),
        ("Moderbolaget och koncernposter", "adjustment"),
        # Totals and subtotals read as one-member splits (Embracer, Kalmar, Terveystalo).
        ("Koncernen totalt", "total"),
        ("Yhteensä", "total"),
        ("Carlsberg Group, total", "total"),
        ("Segmentit yhteensä", "subtotal"),
        # EQT: the segments' sum before its adjustments, and items affecting comparability, set
        # beside a revenue-adjustment column and the IFRS figure (2026-12-12).
        ("Justerad total", "subtotal"),
        ("Jämförelse- störande poster", "adjustment"),
        ("Jäm- förelse - störande poster", "adjustment"),
        ("Sous- total", "subtotal"),
        # Members: a suspended compound, a real hyphen, a place naming the group, a residual.
        ("Övriga Nord- och Sydamerika", None),
        ("Asie- Pacifique", None),
        ("Sverige (koncernens hemland)", None),
        ("Other countries and unallocated", None),
        ("Preliminary", None),
    ],
)
def test_a_nordic_label_takes_its_role_and_a_broken_word_is_judged_whole(
    label: str, role: str | None
) -> None:
    assert sn.role_of(label, VOCABULARY.note) == role


def test_a_nordic_table_splits_into_its_segments_and_keeps_the_group_items_beside_them() -> None:
    """Shaped like the Swedish notes that served `Koncern- gemensamt` and `Elimine- ringar` as
    segments, and `Koncernen totalt` as a one-member split. The segments now add up to the total
    less the group items, and each group item is kept as a figure beside the split under the name
    the filing printed."""
    html = _table([["", "Bygg", "Fastighet", "Koncern- gemensamt", "Elimine- ringar",
                    "Koncernen totalt"],
                   ["Nettoomsättning", "70", "40", "5", "(15)", "100"]],
                  before="Rörelsesegment")  # fmt: skip
    read = sn.read_note(html, ANCHORS, VOCABULARY.note, axis_prefix="x:", axes=AXES,
                        detect_numbers=True, infer_scale=True)  # fmt: skip
    placed = {f.member_code: f.value for f in read.facts if f.partition_id}
    assert placed == {"x:Bygg": 70e6, "x:Fastighet": 40e6}
    assert {f.reconciled_to for f in read.facts if f.partition_id} == {110e6}
    kept = {f.member_code: f.value for f in read.facts if not f.partition_id}
    assert kept == {"x:Koncern- gemensamt": 5e6, "x:Elimine- ringar": -15e6}


def _nordic(html: str, *anchors: sn.Anchor) -> sn.NoteRead:
    return sn.read_note(html, list(anchors), VOCABULARY.note, axis_prefix="x:", axes=AXES,
                        detect_numbers=True, infer_scale=True)  # fmt: skip


def _flow(concept: str, value: float, year: int = 2023) -> sn.Anchor:
    return sn.Anchor(f"ifrs-full:{concept}", value, f"{year}-01-01", f"{year}-12-31", None, "SEK")


def test_segments_with_group_items_but_no_total_column_add_up_with_them() -> None:
    """Heineken prints no total column: its regions and `Head Office & Other/Eliminations` add up
    to its tagged revenue. With the group item beside the split, the regions are still matched by
    that figure, less the group item."""
    html = _table([["", "Europe", "Americas", "Head Office & Other/Eliminations"],
                   ["Revenue", "60", "35", "5"]], before="Operating segments")  # fmt: skip
    read = _nordic(html, _flow("Revenue", 100e6))
    assert {f.member_code: f.value for f in read.facts if f.partition_id} == {
        "x:Europe": 60e6, "x:Americas": 35e6}  # fmt: skip
    assert {f.reconciled_to for f in read.facts if f.partition_id} == {95e6}
    assert {f.member_code: f.value for f in read.facts if not f.partition_id} == {
        "x:Head Office & Other/Eliminations": 5e6}  # fmt: skip


def test_a_line_reconciling_on_its_own_figures_is_served_before_one_through_its_adjustments() -> (
    None
):
    """Mondi prints its segments' revenue before the intersegment elimination above its external
    revenue, both coming to the tagged total: the external split, which needs no adjustment to add
    up, is the one served (the gate, 2026-12-12)."""
    rows = [["", "Corrugated", "Flexible", "Intersegment elimination", "Total"],
            ["Segment revenue", "60", "45", "(5)", "100"],
            ["External revenue", "58", "42", "-", "100"]]  # fmt: skip
    html = _table(rows, before="Operating segments")
    read = _nordic(html, _flow("Revenue", 100e6))
    assert {f.member_code: f.value for f in read.facts if f.partition_id} == {
        "x:Corrugated": 58e6, "x:Flexible": 42e6}  # fmt: skip
    # The beaten line is kept too, as its own metric (the user, 2026-12-13), with its elimination,
    # unplaced and reconciled to nothing.
    total = [f for f in read.facts if f.metric_code == "revenue_including_intersegment"]
    assert {f.member_code: f.value for f in total} == {
        "x:Corrugated": 60e6, "x:Flexible": 45e6, "x:Intersegment elimination": -5e6}  # fmt: skip
    assert {(f.partition_id, f.reconciled_to) for f in total} == {(0, None)}
    assert {f.period_ending for f in total} == {
        f.period_ending for f in read.facts if f.partition_id
    }


def test_a_labelled_total_through_its_adjustments_does_not_beat_external_sales_on_their_own() -> (
    None
):
    """213800ED5AN2J56N6Z02 (2025) prints `Net sales to third-parties`, which adds up to the tagged
    revenue, above `Total net sales`, which is labelled revenue and adds up only with its
    eliminations. A labelled line wins only among lines that reconcile alike: ranked first, it
    served the gross line in 45 reports (the gate, 2026-12-13)."""
    rows = [["", "Americas", "EMEA", "Eliminations", "Total"],
            ["Net sales to third-parties", "58", "42", "-", "100"],
            ["Intersegment net sales", "2", "3", "(5)", "-"],
            ["Total net sales", "60", "45", "(5)", "100"]]  # fmt: skip
    read = _nordic(_table(rows, before="Operating segments"), _flow("Revenue", 100e6))
    assert {f.member_code: f.value for f in read.facts if f.partition_id} == {
        "x:Americas": 58e6, "x:EMEA": 42e6}  # fmt: skip


def test_between_lines_adding_up_only_through_their_adjustments_the_table_s_order_stands() -> None:
    """AFRY (2023) prints its sales to external customers, then `Nettoomsättning`, its segments'
    sales with the internal ones; each adds up to the tagged revenue only with its own adjustment
    column. The label preferred the second, the gross line (the gate, 2026-12-13)."""
    rows = [["", "Energy", "Industry", "Eliminations", "Total"],
            ["Sales to external customers", "58", "44", "(2)", "100"],
            ["Net sales", "60", "45", "(5)", "100"]]  # fmt: skip
    read = _nordic(_table(rows, before="Operating segments"), _flow("Revenue", 100e6))
    assert {f.member_code: f.value for f in read.facts if f.partition_id} == {
        "x:Energy": 58e6, "x:Industry": 44e6}  # fmt: skip


def test_a_european_total_labelled_revenue_does_not_beat_third_party_revenue() -> None:
    """8156002878BDF0EE4348 (2025) prints `Ricavi vs terzi`, then `Totale ricavi` with an
    eliminations column; both add up to the tagged revenue. Europe's label rule reads the total,
    and preferred it, so the eliminations were placed as a member (the gate, 2026-12-13)."""
    rows = [["", "Italia", "Europa", "Elisioni", "Totale"],
            ["Ricavi vs terzi", "40", "60", "0", "100"],
            ["Totale ricavi", "70", "65", "(35)", "100"]]  # fmt: skip
    read = _nordic(_table(rows, before="Settori operativi"), _flow("Revenue", 100e6))
    # `Elisioni` is a column the vocabulary does not know, read as a member, as in the filing.
    assert {f.member_code: f.value for f in read.facts if f.partition_id} == {
        "x:Italia": 40e6, "x:Europa": 60e6, "x:Elisioni": 0.0}  # fmt: skip


@pytest.mark.parametrize(
    "beaten",
    [
        ["Revenue", "50", "40", "-", "90"],  # smaller everywhere: some other figure
        ["Revenue", "60", "40", "-", "100"],  # smaller for one segment
        ["Revenue", "58", "42", "-", "100"],  # the same figures: nothing is added
    ],
)
def test_a_second_revenue_line_is_kept_as_the_total_only_when_it_adds_intersegment_sales(
    beaten: list[str],
) -> None:
    """Intersegment sales are never negative: the total with them added is no smaller than the
    external revenue for any segment, and larger for one at least. Nothing else is called it."""
    rows = [["", "Corrugated", "Flexible", "Intersegment elimination", "Total"],
            ["External revenue", "58", "42", "-", "100"], beaten]  # fmt: skip
    read = _nordic(_table(rows, before="Operating segments"), _flow("Revenue", 100e6))
    assert {f.member_code: f.value for f in read.facts if f.partition_id} == {
        "x:Corrugated": 58e6, "x:Flexible": 42e6}  # fmt: skip
    assert not [f for f in read.facts if f.metric_code == "revenue_including_intersegment"]


def test_a_period_keeps_one_second_line_the_one_its_own_lines_add_up_to() -> None:
    """A total row equal to the external revenue plus the intersegment line between them is the
    revenue with intersegment sales added. A later revenue line that is merely no smaller is weaker
    evidence; one period keeps one second line, or the upsert carries a key twice."""
    rows = [["", "Corrugated", "Flexible", "Total"],
            ["External revenue", "58", "42", "100"],
            ["Intersegment", "2", "3", "5"],
            ["Total segment revenue", "60", "45", "105"],
            ["Revenue", "61", "46", "107"]]  # fmt: skip
    # The last line matches a tagged figure of its own, so it is a revenue line the served one beat.
    read = _nordic(
        _table(rows, before="Operating segments"),
        _flow("Revenue", 100e6),
        _flow("OtherRevenue", 107e6),
    )
    assert {f.member_code: f.value for f in read.facts if f.partition_id} == {
        "x:Corrugated": 58e6, "x:Flexible": 42e6}  # fmt: skip
    total = [f for f in read.facts if f.metric_code == "revenue_including_intersegment"]
    assert sorted((f.member_code, f.value) for f in total) == [
        ("x:Corrugated", 60e6), ("x:Flexible", 45e6)]  # fmt: skip


def test_an_unmatched_revenue_line_after_the_total_is_kept_once_with_it() -> None:
    """The total row (external plus intersegment) is kept first; a later revenue line matching no
    tag, also no smaller, would be a second figure on the same key."""
    rows = [["", "Corrugated", "Flexible", "Total"],
            ["External revenue", "58", "42", "100"],
            ["Intersegment", "2", "3", "5"],
            ["Total segment revenue", "60", "45", "105"],
            ["Revenue", "61", "46", "107"]]  # fmt: skip
    read = _nordic(_table(rows, before="Operating segments"), _flow("Revenue", 100e6))
    total = [f for f in read.facts if f.metric_code == "revenue_including_intersegment"]
    assert sorted((f.member_code, f.value) for f in total) == [
        ("x:Corrugated", 60e6), ("x:Flexible", 45e6)]  # fmt: skip


def test_a_second_revenue_line_that_matched_no_tag_is_kept_as_the_total_too() -> None:
    """A revenue line adding up to no tagged figure was kept only while no revenue was known for
    the period; beside the served line it was dropped. No smaller anywhere, it is the total."""
    rows = [["", "Corrugated", "Flexible", "Total"],
            ["External revenue", "58", "42", "100"],
            ["Operating profit", "10", "8", "18"],
            ["Revenue", "60", "45", "105"]]  # fmt: skip
    read = _nordic(_table(rows, before="Operating segments"), _flow("Revenue", 100e6))
    total = [f for f in read.facts if f.metric_code == "revenue_including_intersegment"]
    assert sorted((f.member_code, f.value) for f in total) == [
        ("x:Corrugated", 60e6), ("x:Flexible", 45e6)]  # fmt: skip


def test_a_segment_subtotal_beside_the_group_total_is_neither_a_member_nor_the_total() -> None:
    """NCC sets `Koncernen Segment` (the group by segment reporting), then a reconciling column,
    then `Koncernen IFRS`, the tagged figure. Read as a member, the subtotal doubled the line."""
    html = _table([["", "Bygg", "Industri", "Koncern- gemensamt", "Koncernen Segment",
                    "Skillnader i redovisnings- principer", "Koncernen IFRS"],
                   ["Nettoomsättning", "60", "30", "2", "92", "8", "100"]],
                  before="Rörelsesegment")  # fmt: skip
    read = _nordic(html, _flow("Revenue", 100e6))
    assert {f.member_code for f in read.facts if f.partition_id} == {"x:Bygg", "x:Industri"}
    assert {f.member_code for f in read.facts if not f.partition_id} == {
        "x:Koncern- gemensamt", "x:Skillnader i redovisnings- principer"}  # fmt: skip


def test_two_years_side_by_side_keep_one_figure_per_group_item_and_a_flow_a_period() -> None:
    """AFRY prints 2023 and 2022 under each column group, `Koncern gemensamt` included. Each group
    item counts once, the year of the members beside it; and the segments' EBIT, which equals an
    unrelated figure tagged at a date, is the tagged EBIT less the group item, over the year."""
    html = (
        "<p>Rörelsesegment</p><table>"
        "<tr><td></td><td colspan='2'>Alpha</td><td colspan='2'>Beta</td>"
        "<td colspan='2'>Koncern gemensamt</td><td colspan='2'>Koncernen</td></tr>"
        "<tr><td></td><td>2023</td><td>2022</td><td>2023</td><td>2022</td>"
        "<td>2023</td><td>2022</td><td>2023</td><td>2022</td></tr>"
        "<tr><td>Rörelseresultat</td><td>12</td><td>10</td><td>8</td><td>7</td>"
        "<td>(6)</td><td>(5)</td><td>14</td><td>12</td></tr></table>"
    )
    contract_assets = sn.Anchor("ifrs-full:CurrentContractAssets", 20e6, None, None,
                                "2022-12-31", "SEK")  # fmt: skip
    ebit = "ProfitLossFromOperatingActivities"
    read = _nordic(html, _flow(ebit, 14e6), _flow(ebit, 12e6, 2022), contract_assets)
    placed = {(f.member_code, f.period_type, f.period_ending): f.value
              for f in read.facts if f.partition_id}  # fmt: skip
    # Each year's columns are read as a table of their own (`_year_tables`), so the prior year,
    # which once only cast its group item into the current year's adjustment, now reconciles too.
    assert placed == {("x:Alpha", "annual", "2023-12-31"): 12e6,
                      ("x:Beta", "annual", "2023-12-31"): 8e6,
                      ("x:Alpha", "annual", "2022-12-31"): 10e6,
                      ("x:Beta", "annual", "2022-12-31"): 7e6}  # fmt: skip
    kept = {(f.member_code, f.period_ending): f.value for f in read.facts if not f.partition_id}
    assert kept == {("x:Koncern gemensamt", "2023-12-31"): -6e6,
                    ("x:Koncern gemensamt", "2022-12-31"): -5e6}  # fmt: skip


def _report_of(html: str, **tags: float) -> bytes:
    """A report holding one segment-note block and the given undimensioned euro figures."""
    year = "2025-01-01T00:00:00/2026-01-01T00:00:00"
    facts: dict[str, object] = {
        "note": {
            "value": html,
            "dimensions": {
                "concept": "ifrs-full:DisclosureOfEntitysReportableSegmentsExplanatory",
                "entity": "x",
                "period": year,
            },
        }
    }
    for concept, value in tags.items():
        facts[concept] = {
            "value": str(value),
            "dimensions": {
                "concept": f"ifrs-full:{concept}",
                "entity": "x",
                "period": year,
                "unit": "iso4217:EUR",
            },
        }
    import json

    return json.dumps({"facts": facts}).encode()


def test_a_bank_s_total_income_is_read_by_its_tag_in_a_bank_s_report_only() -> None:
    """`Summa intäkter` tagged `RevenueAndOperatingIncome` is DNB's total income and SCA's
    revenue. Only a bank's report tags its net interest income, and only there is it total
    income (measured over seven reports, 2026-12-20)."""
    html = _table([["", "Alpha", "Beta", "Summa"], ["Summa intäkter", "60", "40", "100"]])
    bank = esef.read_report(
        _report_of(html, RevenueAndOperatingIncome=100e6, InterestRevenueExpense=55e6), VOCABULARY
    )
    assert {f.metric_code for f in bank.note.facts if f.partition_id} == {"total_income"}
    industrial = esef.read_report(_report_of(html, RevenueAndOperatingIncome=100e6), VOCABULARY)
    assert {f.metric_code for f in industrial.note.facts if f.partition_id} == {"revenue"}
    assert esef.is_bank([], VOCABULARY.bank_signals) is False


def test_a_line_s_tag_decides_between_revenue_and_total_income() -> None:
    """EQT's `Summa intäkter` adds up to its tagged `Revenue`: revenue, whatever the label."""
    html = _table([["", "Alpha", "Beta", "Summa"], ["Summa intäkter", "60", "40", "100"]])
    read = esef.read_report(_report_of(html, Revenue=100e6, InterestRevenueExpense=1e6), VOCABULARY)
    assert {f.metric_code for f in read.note.facts if f.partition_id} == {"revenue"}


def test_two_years_under_each_column_group_read_as_one_table_per_year() -> None:
    """Nordea prints each segment as two columns, `2024 | 2023 3` (a footnote after the prior
    year), its name set once over the pair. Read as one table, each name fell on whichever year's
    column it sat over, and the members of two years were added together (2026-12-20)."""
    rows = [["", "", "Alpha", "Beta", "", "", "Total"],
            ["EUR m", "2025", "2024 3", "2025", "2024 3", "2025", "2024 3"],
            ["Chiffre d'affaires", "60", "50", "40", "30", "100", "80"]]  # fmt: skip
    anchors = (
        *ANCHORS,
        sn.Anchor("ifrs-full:Revenue", 80e6, "2024-01-01", "2024-12-31", None, "EUR"),
    )
    read = sn.read_note(_table(rows), anchors, SPACED, axis_prefix="x:", axes=AXES,
                        detect_numbers=True, infer_scale=True)  # fmt: skip
    got = {(str(f.period_ending), f.member_code): f.value for f in read.facts if f.partition_id}
    assert got == {
        ("2025-12-31", "x:Alpha"): 60e6,
        ("2025-12-31", "x:Beta"): 40e6,
        ("2024-12-31", "x:Alpha"): 50e6,
        ("2024-12-31", "x:Beta"): 30e6,
    }
    # One group of three years is a table of years, not of pairs (ASML), and stays whole.
    whole = sn._year_tables(
        sn.Table(rows=[["", "2023", "2024", "2025"], ["Europe", "1", "2", "3"]])
    )
    assert len(whole) == 1


CROSS = replace(
    SPACED,
    headings=(*SPACED.headings, sn.Heading(r"(?i)(per|efter) produktgrupp", "product")),
    concepts=(("revenue", r"^Revenue$"),),
)
CROSS_AXES = {**AXES, "product": "x:prod"}


def _cross(html: str) -> sn.NoteRead:
    return sn.read_note(html, ANCHORS, CROSS, axis_prefix="x:", axes=CROSS_AXES,
                        detect_numbers=True, infer_scale=True)  # fmt: skip


def test_a_cross_tab_restating_the_segments_is_read_the_other_way() -> None:
    """ASSA ABLOY sets its product groups down and its divisions across (`Försäljning per
    produktgrupp`). Read as its divisions, the table restates the segment table before it and was
    lost as a duplicate; read the other way it is the product split. Countries down are geography,
    and rows that are neither stay unread (2026-12-20)."""
    segments = _table([["", "Alpha", "Beta", "Total"], ["Chiffre d'affaires", "60", "40", "100"]])
    products = _table(
        [["", "Alpha", "Beta", "Total"],
         ["Locks", "35", "15", "50"],
         ["Doors", "25", "25", "50"],
         ["Total", "60", "40", "100"]],
        before="Försäljning per produktgrupp",
    )  # fmt: skip
    read = _cross(segments + products)
    by_axis: dict[str, set[str]] = defaultdict(set)
    for f in read.facts:
        if f.partition_id:
            by_axis[f.axis].add(f.member_code)
    assert by_axis == {"x:seg": {"x:Alpha", "x:Beta"}, "x:prod": {"x:Locks", "x:Doors"}}
    countries = _table(
        [["", "Alpha", "Beta", "Total"],
         ["France", "35", "15", "50"],
         ["Europe", "25", "25", "50"],
         ["Total", "60", "40", "100"]],
    )  # fmt: skip
    placed = {(f.axis, f.member_code) for f in _cross(segments + countries).facts if f.partition_id}
    assert ("x:geo", "x:France") in placed and ("x:geo", "x:Europe") in placed
    channels = _table(
        [["", "Alpha", "Beta", "Total"],
         ["Online", "35", "15", "50"],
         ["Stores", "25", "25", "50"],
         ["Total", "60", "40", "100"]],
    )  # fmt: skip
    axes_placed = {f.axis for f in _cross(segments + channels).facts if f.partition_id}
    assert axes_placed == {"x:seg"}


def test_a_year_with_a_footnote_glued_on_heads_the_table() -> None:
    """Standard Chartered heads its 2022 tables `20221`: read as a figure, the row was data, the
    segment names beneath it were lost, and only the total column anchored (2026-12-21)."""
    rows = [
        ["", "20251", "20251", "20251"],
        ["", "Alpha", "Beta", "Total"],
        ["Chiffre d'affaires", "60", "40", "100"],
    ]
    read = _read(_table(rows))
    assert {f.member_code: f.value for f in read.facts if f.partition_id} == {
        "x:Alpha": 60e6,
        "x:Beta": 40e6,
    }
    # A figure in a labelled row is a figure.
    assert not sn._is_year_row(["Chiffre d'affaires", "20251"])


def test_a_skipped_table_s_twin_is_skipped() -> None:
    """Standard Chartered reconciles underlying to reported results in a 2023 table under a sentence
    naming the reconciliation, then a 2022 table with no heading of its own: read as business, its
    columns adding up to the reported figure were filed as segments (2026-12-21)."""
    header = ["", "Underlying", "Restructuring", "Reported"]

    def plain(rows: list[list[str]]) -> str:
        body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
        return f"<table>{body}</table>"

    first = _table(
        [["", "2025", "2025", "2025"], header, ["Chiffre d'affaires", "95", "5", "100"]],
        before="Nos clients",
    )
    twin = plain(
        [["", "20241", "20241", "20241"], header, ["Chiffre d'affaires", "92", "8", "100"]]
    )
    read = _read(first + twin)
    assert not [f for f in read.facts if f.partition_id]
    assert (read.skipped_kind, read.read) == (2, 0)
    # The same header for the SAME year is no twin: a segment table may repeat the members of a
    # skipped table beside it (a Spanish filer, the gate, 2026-12-21).
    same = plain([["", "2025", "2025", "2025"], header, ["Chiffre d'affaires", "92", "8", "100"]])
    assert _read(first + same).read == 1
    # A table with a header of its own after the skipped one is read as ever.
    other = plain([["", "Alpha", "Beta", "Total"], ["Chiffre d'affaires", "60", "40", "100"]])
    assert {f.member_code for f in _read(first + other).facts if f.partition_id} == {
        "x:Alpha",
        "x:Beta",
    }


def _report_of_blocks(*blocks: tuple[str, str], **tags: float) -> bytes:
    """A report holding the given (concept, html) note blocks and undimensioned euro figures."""
    year = "2025-01-01T00:00:00/2026-01-01T00:00:00"
    facts: dict[str, object] = {}
    for i, (concept, html) in enumerate(blocks):
        facts[f"note{i}"] = {
            "value": html,
            "dimensions": {"concept": f"ifrs-full:{concept}", "entity": "x", "period": year},
        }
    for concept, value in tags.items():
        facts[concept] = {
            "value": str(value),
            "dimensions": {
                "concept": f"ifrs-full:{concept}",
                "entity": "x",
                "period": year,
                "unit": "iso4217:EUR",
            },
        }
    import json

    return json.dumps({"facts": facts}).encode()


REPORTABLE = "DisclosureOfEntitysReportableSegmentsExplanatory"
OPERATING = "DisclosureOfOperatingSegmentsExplanatory"


def test_a_later_block_adds_the_split_the_first_block_does_not_state() -> None:
    """Husqvarna (2025) files its divisions in its reportable-segments block and its product
    categories in its operating-segments block. Once the first block placed a split the second was
    never opened, and the product split was lost (the gate, 2026-12-21)."""
    divisions = _table([["", "Alpha", "Beta", "Summa"], ["Nettoomsättning", "60", "40", "100"]])
    products = _table(
        [["", "Saws", "Mowers", "Summa"], ["Nettoomsättning", "70", "30", "100"]],
        before="Nettoomsättning per produktkategori",
    )
    read = esef.read_report(
        _report_of_blocks((REPORTABLE, divisions), (OPERATING, products), Revenue=100e6),
        VOCABULARY,
    )
    placed = {(f.axis, f.member_code): f.value for f in read.note.facts if f.partition_id}
    assert placed == {("esef:segments", "esef:Alpha"): 60e6, ("esef:segments", "esef:Beta"): 40e6,
                      ("esef:products", "esef:Saws"): 70e6,
                      ("esef:products", "esef:Mowers"): 30e6}  # fmt: skip
    assert [t.position for t in read.note.printed] == [0, 1]
    assert read.block == f"ifrs-full:{REPORTABLE}"


def test_a_later_block_restating_the_first_block_s_split_adds_nothing() -> None:
    """Schneider files the same table in two blocks: read twice, one split would arrive twice."""
    divisions = _table([["", "Alpha", "Beta", "Total"], ["Revenue", "60", "40", "100"]])
    read = esef.read_report(
        _report_of_blocks((REPORTABLE, divisions), (OPERATING, divisions), Revenue=100e6),
        VOCABULARY,
    )
    assert sorted((f.member_code, f.value) for f in read.note.facts if f.partition_id) == [
        ("esef:Alpha", 60e6), ("esef:Beta", 40e6)]  # fmt: skip
    assert len(read.note.printed) == 1
