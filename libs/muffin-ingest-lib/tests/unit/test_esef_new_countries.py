"""ESEF: Austria, Greece, Portugal and their wordings, and a table of countries beside the segments.

Eleven real reports from filings.xbrl.org, cut 2026-12-29 to what `read_report` reads: the
segment-note blocks and every non-dimensional monetary fact. Each split was compared with the
table the report prints.
"""

from __future__ import annotations

import gzip
import json
from collections import defaultdict
from dataclasses import replace
from pathlib import Path

import pytest

from muffin_ingest.facets import esef, segments
from muffin_ingest.facets import segment_note as sn
from tests.unit import esef_rules

FIXTURES = Path(__file__).parent.parent / "fixtures" / "esef"
VOCABULARY = esef_rules.vocabulary()
M = 1e6

Splits = dict[tuple[str, str, str], dict[str, float]]


def _splits(read: esef.ReportRead) -> Splits:
    """Every placed revenue or income split: (axis, year, metric) -> member -> millions."""
    out: Splits = defaultdict(dict)
    for f in read.note.facts:
        if f.partition_id == 1 and f.metric_code in sn.LEARNS_FROM and f.parent_member is None:
            key = (f.axis.removeprefix("esef:"), str(f.period_ending)[:4], f.metric_code)
            out[key][f.member_code.removeprefix("esef:")] = round(f.value / M, 1)
    return dict(out)


def _body(name: str) -> bytes:
    return gzip.decompress((FIXTURES / f"{name}.json.gz").read_bytes())


def _read(name: str) -> Splits:
    return _splits(esef.read_report(_body(name), VOCABULARY))


def _report(revenue: dict[int, float], segments: str = "", sold: str = "") -> bytes:
    """A report of millions of euros: its tagged revenue by year, and up to two notes' HTML."""
    facts: dict[str, object] = {
        f"r{year}": {
            "value": str(value * M),
            "decimals": -6,
            "dimensions": {
                "concept": "ifrs-full:Revenue",
                "entity": "scheme:x",
                "period": f"{year}-01-01T00:00:00/{year + 1}-01-01T00:00:00",
                "unit": "iso4217:EUR",
            },
        }
        for year, value in revenue.items()
    }
    for concept, text in (
        ("DisclosureOfEntitysReportableSegmentsExplanatory", segments),
        ("DisclosureOfRevenueFromContractsWithCustomersExplanatory", sold),
    ):
        if text:
            facts[concept] = {
                "value": text,
                "dimensions": {
                    "concept": f"ifrs-full:{concept}",
                    "entity": "scheme:x",
                    "period": "2025-01-01T00:00:00/2026-01-01T00:00:00",
                },
            }
    return json.dumps({"facts": facts}).encode()


def _table(*rows: tuple[str, ...]) -> str:
    cells = ("".join(f"<td>{c}</td>" for c in row) for row in rows)
    return "<table>" + "".join(f"<tr>{row}</tr>" for row in cells) + "</table>"


# ── German, Greek, Portuguese ─────────────────────────────────────────────────────────────────


def test_a_bank_s_segments_on_two_facing_pages_that_repeat_their_rows() -> None:
    """Raiffeisen Bank International words one of its rows another way on the facing page, and sets
    `2025` in a row of its own under the names."""
    splits = _read("raiffeisen_2025-12-31")
    assert splits[("segments", "2025", "total_income")] == {
        "Zentraleuropa": 2_414.0, "Südosteuropa": 2_026.0, "Osteuropa": 2_674.0,
        "Ukraine": 478.0, "Group Corporates & Markets": 1_649.0, "Corporate Center": 1_419.0,
    }  # fmt: skip
    assert splits[("segments", "2024", "total_income")]["Osteuropa"] == 2_471.0


def test_a_split_that_details_one_line_of_a_larger_one_is_not_the_company_s() -> None:
    """Erste sets its business in Austria, central Europe and elsewhere; a year is `1-12 24`. Its
    countries in central Europe are a table of their own, whose total is one line of that one."""
    splits = _read("erste_2025-12-31")
    assert splits == {
        ("segments", "2025", "total_income"): {
            "Österreich": 5_462.0, "Zentral- und Osteuropa": 5_874.0, "Sonstige": 324.0,
        },
        ("segments", "2024", "total_income"): {
            "Österreich": 5_427.0, "Zentral- und Osteuropa": 5_631.0, "Sonstige": 121.0,
        },
    }  # fmt: skip
    # The countries stay in the note's tables, kept as printed.
    read = esef.read_report(_body("erste_2025-12-31"), VOCABULARY)
    assert any("Tschechien" in cell for t in read.note.printed for row in t.rows for cell in row)


def test_divisions_and_countries_in_german() -> None:
    splits = _read("omv_2025-12-31")
    assert splits[("segments", "2025", "revenue")] == {
        "Energy": 7_685.0, "Fuels": 16_045.0, "Chemicals": 571.0, "Kb&S": 7.0,
    }  # fmt: skip
    countries = splits[("geography", "2025", "revenue")]
    assert countries["Rumänien"] == 5_977.0 and countries["Übriges Europa"] == 1_367.0


def test_letter_spaced_greek_is_read_by_its_words() -> None:
    """Public Power Corporation prints `Σύνολο πωλή σεων` and `προσαρμογ ές`; its lines are stated
    before 6.1 billion of eliminations."""
    splits = _read("ppc_2025-12-31")
    assert splits[("segments", "2025", "revenue")] == {
        "Παραγωγή/ Εμπορία": 13_739.8, "Δίκτυο Διανομής": 1_941.2, "Λοιπά": 133.5,
    }  # fmt: skip
    assert splits[("geography", "2025", "revenue")] == {
        "Ελλάδα": 8_084.3, "Ρουμανία": 2_367.1, "Λοιπές χώρες": 90.4,
    }  # fmt: skip


def test_a_label_with_a_space_inside_a_word_keeps_its_role() -> None:
    """Kerry's `T otal` and SEB's `Elimi neringar`, by patterns that name the whole label. A name
    that only holds such a word inside is still a name."""
    labels = {"T otal": "total", "Elimi neringar": "adjustment", "Metal Totalling": None}
    for label, role in labels.items():
        assert sn._role(label, VOCABULARY.note) == role, label
    assert sn._role("T otal", replace(VOCABULARY.note, split_words=False)) is None


def test_an_income_statement_by_line_is_no_split_of_the_business_in_greek() -> None:
    """Eurobank's 2024 column added up over its kinds of income and was read as its businesses."""
    splits = _read("eurobank_2025-12-31")
    for year, total in (("2025", 3_430.0), ("2024", 3_341.0)):
        split = splits[("segments", year, "revenue")]
        assert sum(split.values()) == total and len(split) == 4
        assert not any("τόκο" in name.lower() for name in split)


def test_countries_are_regions_where_the_note_also_states_divisions() -> None:
    """EDP's countries stood under its segments' heading, and kept the divisions out."""
    splits = _read("edp_2025-12-31")
    assert splits[("segments", "2025", "revenue")] == {
        "Renováveis, Clientes e Gestão de Energia": 10_428.0, "Redes": 2_906.8,
        "Outros Segmentos": 2_272.2,
    }  # fmt: skip
    assert splits[("geography", "2025", "revenue")]["Brasil"] == 3_289.7


def test_a_unit_set_before_the_first_column_s_name_is_not_part_of_it() -> None:
    """Galp's corner cell reads `Unit: €m` before a name."""
    splits = _read("galp_2025-12-31")
    assert splits[("segments", "2025", "revenue")] == {
        "Upstream": 2_639.0, "Industrial & Midstream": 7_446.0, "Commercial": 10_312.0,
        "Renewables & New businesses": 90.0, "Others": 236.0,
    }  # fmt: skip


def test_a_net_finance_cost_does_not_make_a_telecoms_company_a_bank() -> None:
    """NOS tags its net finance cost, below zero, as `InterestRevenueExpense`."""
    splits = _read("nos_2025-12-31")
    assert splits[("segments", "2025", "revenue")] == {"Telco": 1_592.5, "IT": 167.2, "Audio": 99.6}
    assert not any(metric == "total_income" for _, _, metric in splits)


def test_the_next_year_s_table_is_no_second_half() -> None:
    """Banco Comercial Português sets one table a year, the same columns in each."""
    splits = _read("bcp_2025-12-31")
    assert splits[("geography", "2025", "total_income")] == {
        "Portugal": 2_035.1, "Poland": 1_507.2, "Mozambique": 268.0, "Others": 4.8,
    }  # fmt: skip
    assert splits[("geography", "2024", "total_income")]["Poland"] == 1_346.9


def test_segments_and_markets_in_portuguese() -> None:
    """Corticeira Amorim's wordings, its table named only by the prose that also reconciles it."""
    note = (
        "<p>Indicadores por segmento, e a reconciliação para os consolidados:</p>"
        + _table(
            ("", "", "", "", "milhares de euros", ""),
            ("2025", "Amorim Florestal", "Amorim Cork", "Outros", "Ajusta mentos", "Consoli dado"),
            ("Vendas clientes exterior", "7 038", "141 562", "1 400", "-", "150 000"),
            ("Vendas outros segmentos", "215 230", "15 431", "974", "\u2212 231 635", "-"),
            ("Vendas totais", "222 268", "156 993", "2 374", "\u2212 231 635", "150 000"),
        )
        + "<p>Distribuição das vendas por mercado</p>"
        + _table(
            ("", "milhares de euros", ""), ("Mercados", "2025", "%"),
            ("União Europeia", "90 000", "60,0%"), ("dos quais: Portugal", "9 000", "6,0%"),
            ("Resto da Europa", "20 000", "13,3%"), ("EUA", "40 000", "26,7%"),
            ("Total", "150 000", "100%"),
        )
    )  # fmt: skip
    splits = _splits(esef.read_report(_report({2025: 150}, note), VOCABULARY))
    assert {k: {m: round(v, 1) for m, v in lines.items() if v} for k, lines in splits.items()} == {
        ("segments", "2025", "revenue"): {
            "Amorim Florestal": 7.0, "Amorim Cork": 141.6, "Outros": 1.4,
        },
        ("geography", "2025", "revenue"): {
            "União Europeia": 90.0, "Resto da Europa": 20.0, "EUA": 40.0,
        },
    }  # fmt: skip


def test_segments_in_icelandic() -> None:
    note = "<p>Starfsþættir (í þús. evra)</p>" + _table(
        ("2025", "Farsímaþjónusta", "Vörusala", "Samtals"),
        ("Rekstrartekjur ........", "100.000", "50.000", "150.000"),
        ("Rekstrarhagnaður ......", "20.000", "10.000", "30.000"),
    )
    splits = _splits(esef.read_report(_report({2025: 150}, note), VOCABULARY))
    assert splits[("segments", "2025", "revenue")] == {"Farsímaþjónusta": 100, "Vörusala": 50}


# ── A list of countries under the segments' heading ───────────────────────────────────────────


def test_countries_under_the_segments_heading_do_not_stand_for_the_businesses() -> None:
    """Sandvik was served as `USA`, `Australien`, `Kina`… and never as its three business areas."""
    splits = _read("sandvik_2024-12-31")
    assert splits[("segments", "2024", "revenue")] == {
        "SMR": 63_607.0, "SRP": 10_704.0, "SMM": 48_567.0,
    }  # fmt: skip
    assert splits[("geography", "2024", "revenue")]["Kina"] == 9_123.0


def test_businesses_stated_for_the_newest_year_alone_are_the_businesses() -> None:
    """Alleima's countries come for two years, its industries for one."""
    note = (
        "<p>Operating segments (EUR million)</p>"
        + _table(
            ("", "2025", "2024"), ("Kina", "90", "80"), ("Tyskland", "60", "40"),
            ("Total", "150", "120"),
        )
        + "<p>Revenue by segment (EUR million)</p>"
        + _table(("", "2025"), ("Coffee", "100"), ("Machines", "50"), ("Total", "150"))
    )  # fmt: skip
    splits = _splits(esef.read_report(_report({2025: 150, 2024: 120}, note), VOCABULARY))
    assert splits == {
        ("segments", "2025", "revenue"): {"Coffee": 100, "Machines": 50},
        ("geography", "2025", "revenue"): {"Kina": 90, "Tyskland": 60},
        ("geography", "2024", "revenue"): {"Kina": 80, "Tyskland": 40},
    }


def test_countries_that_are_the_segments_stay_segments() -> None:
    """Tele2 reports by country: with nothing else to call its segments, they are not regions."""
    splits = _read("tele2_2025-12-31")
    assert "Sverige" in splits[("segments", "2025", "revenue")]


def test_the_short_list_of_places_alone_reads_as_before() -> None:
    """A vocabulary without the long list reads the note once."""
    vocabulary = replace(VOCABULARY, revenue_members=())
    splits = _splits(esef.read_report(_body("sandvik_2024-12-31"), vocabulary))
    assert ("geography", "2024", "revenue") not in splits


# ── Halves of one table, and tables that only look like it ────────────────────────────────────


def test_two_rows_repeated_beside_new_columns_are_one_table() -> None:
    """Bonheur sets its regions in two tables of two rows, the year in a row under the names."""
    left = _table(
        ("", "Europe", "Europe", "Asia", "Asia"),
        ("Fully consolidated companies", "2025", "2024", "2025", "2024"),
        ("Operating income", "110", "90", "30", "20"),
        ("Capital expenditure", "19", "15", "5", "2"),
    )
    right = _table(
        ("", "Africa", "Africa", "Group total", "Group total"),
        ("Fully consolidated companies", "2025", "2024", "2025", "2024"),
        ("Operating income", "10", "10", "150", "120"),
        ("Capital expenditure", "1", "1", "25", "18"),
    )
    note = "<p>Geographical areas (EUR million)</p>" + left + right
    splits = _splits(esef.read_report(_report({2025: 150, 2024: 120}, note), VOCABULARY))
    assert splits[("geography", "2025", "revenue")] == {"Europe": 110, "Asia": 30, "Africa": 10}


def test_a_table_repeating_a_column_of_the_first_is_not_its_second_half() -> None:
    """Imerys details `PM` by region, then sets `PM` beside `RAC`, row for row."""
    detail = _table(
        ("(EUR million)", "PM Americas", "PM Other", "PM"),
        ("Revenue", "60", "40", "100"),
        ("Operating income", "6", "4", "10"),
        ("Assets", "50", "30", "80"),
    )
    whole = _table(
        ("(EUR million)", "PM", "RAC", "Total"),
        ("Revenue", "100", "50", "150"),
        ("Operating income", "10", "5", "15"),
        ("Assets", "80", "40", "120"),
    )
    note = "<p>Operating segments 2025</p>" + detail + whole
    splits = _splits(esef.read_report(_report({2025: 150}, note), VOCABULARY))
    assert splits[("segments", "2025", "revenue")] == {"PM": 100, "RAC": 50}


def test_the_labels_own_heading_is_no_column_both_halves_share() -> None:
    """Mapfre sets `CONCEPTO` over labels three cells wide, in each half."""

    def half(names: tuple[str, ...], *rows: tuple[str, ...]) -> str:
        labels = "<td>CONCEPT</td>" * 3 + "".join(f"<td>{n}</td>" for n in names)
        body = "".join(
            f"<tr><td>{row[0]}</td><td></td><td></td>"
            + "".join(f"<td>{c}</td>" for c in row[1:])
            + "</tr>"
            for row in rows
        )
        return f"<table><tr>{labels}</tr>{body}</table>"

    note = (
        "<p>Operating segments 2025 (EUR million)</p>"
        + half(("Iberia", "Brasil"), ("Revenue", "60", "40"), ("Assets", "50", "30"))
        + half(("Reinsurance", "Total"), ("Revenue", "50", "150"), ("Assets", "40", "120"))
    )
    splits = _splits(esef.read_report(_report({2025: 150}, note), VOCABULARY))
    assert splits[("segments", "2025", "revenue")] == {
        "Iberia": 60, "Brasil": 40, "Reinsurance": 50,
    }  # fmt: skip


# ── What the revenue note adds ────────────────────────────────────────────────────────────────

SEGMENTS = "<p>Operating segments (EUR million)</p>" + _table(
    ("", "2025"), ("Coffee", "100"), ("Machines", "50"), ("Total", "150")
)


def test_the_revenue_note_adds_the_kinds_the_segment_note_leaves_out() -> None:
    """JDE Peet's: its regions in the segment note, coffee and tea in the revenue note."""
    sold = "<p>Revenue by geographical area (EUR million)</p>" + _table(
        ("", "2025"), ("France", "90"), ("Germany", "60"), ("Total", "150")
    )
    splits = _splits(esef.read_report(_report({2025: 150}, SEGMENTS, sold), VOCABULARY))
    assert splits == {
        ("segments", "2025", "revenue"): {"Coffee": 100, "Machines": 50},
        ("geography", "2025", "revenue"): {"France": 90, "Germany": 60},
    }


def test_the_segments_own_table_again_is_not_a_split_by_product() -> None:
    sold = "<p>Revenue (EUR million)</p>" + _table(
        ("", "2025"), ("Coffee", "100"), ("Machines", "50"), ("Total", "150")
    )
    splits = _splits(esef.read_report(_report({2025: 150}, SEGMENTS, sold), VOCABULARY))
    assert list(splits) == [("segments", "2025", "revenue")]


@pytest.mark.parametrize("placed", ["segments", "geography"])
def test_a_kind_the_segment_note_states_is_not_taken_from_the_revenue_note(placed: str) -> None:
    """Its own split stands, even for a year it does not state."""
    heading = "Operating segments" if placed == "segments" else "Geographical areas"
    names = ("Coffee", "Machines") if placed == "segments" else ("France", "Germany")
    others = ("Beans", "Capsules") if placed == "segments" else ("Europe", "Asia")
    note = f"<p>{heading} (EUR million)</p>" + _table(
        ("", "2025"), (names[0], "100"), (names[1], "50"), ("Total", "150")
    )
    sold = f"<p>{heading} (EUR million)</p>" + _table(
        ("", "2025", "2024"), (others[0], "80", "70"), (others[1], "70", "50"),
        ("Total", "150", "120"),
    )  # fmt: skip
    splits = _splits(esef.read_report(_report({2025: 150, 2024: 120}, note, sold), VOCABULARY))
    assert splits == {(placed, "2025", "revenue"): {names[0]: 100, names[1]: 50}}


def test_the_same_figures_under_other_names_are_not_a_second_split() -> None:
    sold = "<p>Revenue (EUR million)</p>" + _table(
        ("", "2025"), ("Beans", "100"), ("Appliances", "50"), ("Total", "150")
    )
    splits = _splits(esef.read_report(_report({2025: 150}, SEGMENTS, sold), VOCABULARY))
    assert list(splits) == [("segments", "2025", "revenue")]


def test_the_segments_own_names_with_other_figures_are_not_a_split_by_product() -> None:
    """BAE Systems' sectors, before the sales between them in one note and after in the other."""
    note = "<p>Operating segments (EUR million)</p>" + _table(
        ("", "2025"), ("Air", "110"), ("Maritime", "60"), ("Total", "170"),
        ("Eliminations", "(20)"),
        ("Revenue", "150"),
    )  # fmt: skip
    sold = "<p>Revenue (EUR million)</p>" + _table(
        ("", "2025"), ("Air", "95"), ("Maritime", "55"), ("Total", "150")
    )
    splits = _splits(esef.read_report(_report({2025: 150}, note, sold), VOCABULARY))
    assert {axis for axis, _, _ in splits} == {"segments"}


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        # Dynavox heads its regions in a row of the table, under a note about its products.
        ((("Europa", "90"), ("Nordamerika", "50"), ("Övriga", "10")), "geography"),
        # Legrand's two groups of countries, beside its regions.
        ((("Pays matures", "110"), ("Nouvelles économies", "40")), "geography"),
        ((("Euros", "90"), ("Dólar USA", "50"), ("Otras monedas", "10")), None),
        ((("Contract assets", "50"), ("Contract liabilities", "100")), None),
        ((("Kund 1", "50"), ("Övriga kunder", "100")), None),
        # OMV's revenue under IFRS 15 and beside it; Athens Water's by time.
        ((("Umsätze aus Kundenverträgen", "140"), ("Umsätze aus anderen Quellen", "10")), None),
        ((("Σε βάθος χρόνου", "140"), ("Σε δεδομένη χρονική στιγμή", "10")), None),
        # Frequentis adds its small orders to its continents.
        ((("Europa", "90"), ("Amerikas", "40"), ("Australien/Pazifik", "15"),
          ("Kleinaufträge", "5")), "geography"),
        ((("Militära kunder", "140"), ("Civila kunder", "10")), "products"),
        ((("Tjänster överförda till kund över tid, jämnt", "90"),
          ("Tjänster överförda till kund över tid, i takt", "50"),
          ("Tjänster överförda till kund vid en given tidpunkt", "10")), None),
        # Two products, each at its own time, are products (Elekta).
        ((("Utrustning vid viss tidpunkt", "90"), ("Mjukvara vid viss tidpunkt", "50"),
          ("Över tid", "10")), "products"),
        ((("Varor", "90"), ("Tjänster", "50"), ("Royalty", "10")), "products"),
    ],
)  # fmt: skip
def test_what_a_revenue_note_s_lines_are_decides_the_kind_of_split(
    rows: tuple[tuple[str, str], ...], expected: str | None
) -> None:
    sold = "<p>Revenue (EUR million)</p>" + _table(("", "2025"), *rows, ("Total", "150"))
    read = esef.read_report(_report({2025: 150}, "", sold), VOCABULARY)
    assert [axis for axis, _, _ in _splits(read)] == ([expected] if expected else [])
    # Placed or not, every figure is kept.
    assert {round(f.value / M) for f in read.note.facts} == {int(value) for _, value in rows}


def test_places_among_products_are_products_where_the_heading_says_so() -> None:
    """Sopra Steria's divisions are three places and two businesses; Dynavox's list, two places
    and `Övriga`, is by region whatever stands over it."""

    def axes(*rows: tuple[str, str]) -> list[str]:
        sold = "<p>Revenue by product line (EUR million)</p>" + _table(
            ("", "2025"), *rows, ("Total chiffre d\u2019affaires", "150")
        )
        read = esef.read_report(_report({2025: 150}, "", sold), VOCABULARY)
        return [axis for axis, _, _ in _splits(read)]

    assert axes(("France", "60"), ("Royaume-Uni", "30"), ("Autre Europe", "20"),
                ("Banking Software", "25"), ("Autres Solutions", "15")) == ["products"]  # fmt: skip
    assert axes(("Europa", "90"), ("Nordamerika", "50"), ("Övriga", "10")) == ["geography"]


def test_a_table_repeating_the_segments_gives_its_other_way_and_the_year_they_lack() -> None:
    """Tomra repeats its divisions over what it earns from equipment and services, two years of it,
    where the segment note's own table gives one."""
    repeated = "".join(
        f"<p>Revenue {year} (EUR million)</p>"
        + _table(
            ("", "Coffee", "Machines", "Total"),
            ("Sale of equipment", a, b, c),
            ("Services", d, e, f),
            ("Revenue", g, h, total),
        )
        for year, a, b, c, d, e, f, g, h, total in (
            (2025, "60", "20", "80", "40", "30", "70", "100", "50", "150"),
            (2024, "50", "10", "60", "40", "20", "60", "90", "30", "120"),
        )
    )
    body = _report({2025: 150, 2024: 120}, SEGMENTS, repeated)
    assert _splits(esef.read_report(body, VOCABULARY)) == {
        ("segments", "2025", "revenue"): {"Coffee": 100, "Machines": 50},
        ("segments", "2024", "revenue"): {"Coffee": 90, "Machines": 30},
        ("products", "2025", "revenue"): {"Sale of equipment": 80, "Services": 70},
        ("products", "2024", "revenue"): {"Sale of equipment": 60, "Services": 60},
    }


def test_the_segments_repeated_do_not_take_the_place_of_what_is_sold() -> None:
    """Securitas prints `Summa intäkter` under the total of its services: only the table's own total
    reads them, and it is asked only where no other table of the note gives a split."""
    services = _table(
        ("EUR million", "2025"), ("Goods", "90"), ("Services", "60"), ("Total sales", "150"),
        ("Other operating income", "5"), ("Total income", "155"),
    )  # fmt: skip
    repeated = _table(
        ("Revenue", "2025"), ("Coffee", "100"), ("Machines", "50"), ("Total", "150")
    )  # fmt: skip
    sold = f"<p>(EUR million)</p>{services}{repeated}"
    body = _report({2025: 150}, SEGMENTS, sold)
    assert _splits(esef.read_report(body, VOCABULARY)) == {
        ("segments", "2025", "revenue"): {"Coffee": 100, "Machines": 50},
        ("products", "2025", "revenue"): {"Goods": 90, "Services": 60},
    }


def test_what_the_first_reading_found_does_not_keep_the_other_year_out() -> None:
    """Johnson Matthey's products of 2023 were read at once, those of 2024 only the second time."""
    sold = "".join(
        f"<p>Revenue {year} (EUR million)</p>" + _table(("", str(year)), *rows)
        for year, *rows in (
            (2025, ("Coffee", "100"), ("Machines", "50"), ("Total", "150")),
            (2025, ("Goods", "90"), ("Services", "60"), ("Total", "150")),
            (2024, ("Goods", "80"), ("Services", "40"), ("Total", "120")),
        )
    )
    body = _report({2025: 150, 2024: 120}, SEGMENTS, sold)
    assert _splits(esef.read_report(body, VOCABULARY)) == {
        ("segments", "2025", "revenue"): {"Coffee": 100, "Machines": 50},
        ("products", "2025", "revenue"): {"Goods": 90, "Services": 60},
        ("products", "2024", "revenue"): {"Goods": 80, "Services": 40},
    }


def test_an_older_year_s_names_do_not_hide_the_newer_list() -> None:
    """Swedbank's segment note gives its business areas for 2025 and, from another table, its
    product areas for 2024: the revenue note's product areas for 2025 are still another split."""
    note = (
        SEGMENTS
        + "<p>Operating segments (EUR million)</p>"
        + _table(("", "2024"), ("Lending", "80"), ("Cards", "40"), ("Total", "120"))
    )
    sold = "<p>Revenue (EUR million)</p>" + _table(
        ("", "2025"), ("Lending", "95"), ("Cards", "55"), ("Total", "150")
    )
    splits = _splits(esef.read_report(_report({2025: 150, 2024: 120}, note, sold), VOCABULARY))
    assert splits == {
        ("segments", "2025", "revenue"): {"Coffee": 100, "Machines": 50},
        ("segments", "2024", "revenue"): {"Lending": 80, "Cards": 40},
        ("products", "2025", "revenue"): {"Lending": 95, "Cards": 55},
    }


def test_a_bank_s_income_statement_is_no_split_of_its_income() -> None:
    lines = [("Räntenetto", 90.0), ("Provisionsnetto", 40.0), ("Övriga intäkter", 20.0)]
    for metric, placed in (("total_income", 0), ("revenue", 1)):
        facts = [
            segments.SegmentFact(
                axis="esef:products", member_code=f"esef:{name}", metric_code=metric,
                period_type="annual", period_start="2025-01-01", period_ending="2025-12-31",
                value=value * M, partition_id=1, currency="SEK", parent_axis=None,
                parent_member=None, reconciled_to=150 * M,
            )
            for name, value in lines
        ]  # fmt: skip
        read = esef._by_kind(facts, VOCABULARY.note, dict(VOCABULARY.axes))
        assert [f.partition_id for f in read] == [placed] * 3


def test_a_second_list_does_not_decide_what_the_first_is() -> None:
    """Borregaard sets its regions over its product groups; each list comes to its revenue."""
    lists = [("Europe", 1), ("North America", 1), ("Lignin", 2), ("Cellulose", 2), ("Ethanol", 2),
             ("Vanillin", 2)]  # fmt: skip
    facts = [
        segments.SegmentFact(
            axis="esef:products", member_code=f"esef:{name}", metric_code="revenue",
            period_type="annual", period_start="2025-01-01", period_ending="2025-12-31",
            value=M, partition_id=partition, currency="EUR", parent_axis=None,
            parent_member=None, reconciled_to=M,
        )
        for name, partition in lists
    ]  # fmt: skip
    read = esef._by_kind(facts, VOCABULARY.note, dict(VOCABULARY.axes))
    assert {f.axis for f in read if f.partition_id == 1} == {VOCABULARY.axes["geography"]}
    assert {f.axis for f in read if f.partition_id == 2} == {"esef:products"}


def test_a_unit_in_words_over_the_labels_is_no_member() -> None:
    assert sn._member_text("(Amounts in NOK million)", True) == ""
    assert sn._member_text("(en millions d\u2019euros) Énergie", True) == "Énergie"
    assert sn._member_text("(Capogruppo)", True) == "(Capogruppo)"


# ── Names ─────────────────────────────────────────────────────────────────────────────────────


def test_a_name_set_over_two_header_lines_is_joined_whatever_its_width() -> None:
    """Icelandair sets `Route` over `network`, each three columns wide; a group over two names stays
    a group."""
    note = (
        "<p>Operating segments (EUR million)</p><table>"
        "<tr><td>2025</td><td colspan='2'>Route</td><td colspan='2'>Leasing</td><td></td></tr>"
        "<tr><td></td><td colspan='2'>network</td><td colspan='2'>operation</td><td>Total</td></tr>"
        "<tr><td>Revenue</td><td></td><td>100</td><td></td><td>50</td><td>150</td></tr></table>"
    )
    splits = _splits(esef.read_report(_report({2025: 150}, note), VOCABULARY))
    assert splits[("segments", "2025", "revenue")] == {
        "Route network": 100, "Leasing operation": 50,
    }  # fmt: skip
    grouped = note.replace("colspan='2'>Route", "colspan='4'>Airline").replace(
        "<td colspan='2'>Leasing</td>", ""
    )
    splits = _splits(esef.read_report(_report({2025: 150}, grouped), VOCABULARY))
    assert splits[("segments", "2025", "revenue")] == {"network": 100, "operation": 50}


def test_a_caption_over_the_labels_is_no_line_of_the_first_column_s_name() -> None:
    """Pharming sets `Amounts in US$ '000` over its labels and its first product: joined to that
    name in one year's columns and not in the other's, it lost a year."""
    note = (
        "<p>Operating segments 2025</p><table>"
        "<tr><td colspan='2'>Amounts in US$ '000</td><td></td><td></td></tr>"
        "<tr><td></td><td>Coffee</td><td>Machines</td><td>Total</td></tr>"
        "<tr><td>Revenue</td><td>100,000</td><td>50,000</td><td>150,000</td></tr></table>"
    )
    splits = _splits(esef.read_report(_report({2025: 150}, note), VOCABULARY))
    assert splits == {("segments", "2025", "revenue"): {"Coffee": 100, "Machines": 50}}


def test_prose_beside_a_table_is_no_line_of_a_column_s_name() -> None:
    """Borregaard's page of two columns reads as one table, its text over the figures' columns."""
    (table,) = sn.tables(
        "<table><tr><td></td><td colspan='2'>customers. See Note 22 for terms</td>"
        "<td>2025</td></tr>"
        "<tr><td></td><td colspan='2'>Speciality</td><td>Total</td></tr>"
        "<tr><td></td><td colspan='2'>cellulose</td><td>group</td></tr>"
        "<tr><td>Norway</td><td></td><td>100</td><td>150</td></tr></table>",
        inline=True,
    )
    names = sn._column_names(table.rows, 3, True, table.copies)
    assert [parts[-1] for parts in names[2:]] == ["Speciality cellulose", "Total group"]


def test_the_dots_that_lead_to_a_figure_are_no_part_of_the_name() -> None:
    assert sn.member_name("Iceland ..........", True) == "Iceland"
    assert sn.member_name("Norway . . . . .", True) == "Norway"
    assert sn.member_name("Audi A.G.", True) == "Audi A.G."
