"""ESEF: splits a table adds up itself, and pages whose layout only their classes state.

Twenty real reports from filings.xbrl.org, cut 2026-12-24 to what `read_report` reads: the
segment-note blocks and every non-dimensional monetary fact. The reader placed none of the splits
asserted here before; each report is one shape the read over 3,697 held reports found.
"""

from __future__ import annotations

import gzip
import json
from collections import defaultdict
from pathlib import Path

import pytest

from muffin_ingest.facets import esef, lined
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.segments import SegmentFact
from tests.unit import esef_rules

FIXTURES = Path(__file__).parent.parent / "fixtures" / "esef"
VOCABULARY = esef_rules.vocabulary()
M = 1e6


def _splits(name: str) -> dict[tuple[str, str, str], dict[str, float]]:
    """Every placed revenue or income split: (axis, year, metric) -> member -> millions."""
    read = esef.read_report(gzip.decompress((FIXTURES / name).read_bytes()), VOCABULARY)
    out: dict[tuple[str, str, str], dict[str, float]] = defaultdict(dict)
    for f in read.note.facts:
        if f.partition_id and f.metric_code in sn.LEARNS_FROM and f.parent_member is None:
            key = (f.axis.removeprefix("esef:"), str(f.period_ending)[:4], f.metric_code)
            out[key][f.member_code.removeprefix("esef:")] = round(f.value / M, 1)
    return out


# ── A total only the table prints ─────────────────────────────────────────────────────────────


def test_a_bank_s_management_accounts_are_held_to_their_own_total() -> None:
    """BBVA tags no gross income and prints `Grupo BBVA` before its businesses, a year over each
    run of rows; the unit is the one its tags state (`decimals: -6`)."""
    splits = _splits("bbva_2025-12-31.json.gz")
    assert splits[("segments", "2025", "total_income")] == {
        "España": 10_027.0, "México": 15_198.0, "Turquía": 5_213.0, "América del Sur": 5_363.0,
        "Resto de negocios": 1_807.0, "Centro Corporativo y ajustes": -678.0,
    }  # fmt: skip
    assert splits[("segments", "2023", "total_income")]["México"] == 14_267.0


def test_rows_nested_under_a_subtotal_are_folded_into_it() -> None:
    """BNP sets `Global Banking` and its sisters under `Corporate & Institutional Banking`."""
    split = _splits("bnp_2025-12-31.json.gz")[("segments", "2025", "total_income")]
    assert split["Corporate & Institutional Banking"] == 18_997.0
    assert "Global Markets" not in split
    assert sum(split.values()) == pytest.approx(51_223.0)


def test_activities_repeated_over_each_brand_are_folded_into_the_brand_below_them() -> None:
    """Accor closes its column with `Chiffre d'affaires`, a name of the metric and not a total."""
    split = _splits("accor_2025-12-31.json.gz")[("segments", "2025", "revenue")]
    assert split["Premium, Mid. & Eco."] == 2_853.0 and split["Luxe & Lifestyle"] == 1_598.0
    assert sum(split.values()) == 5_639.0


def test_a_heading_names_what_columns_of_years_state() -> None:
    """UCB splits its net sales (5,613 of the 6,152 it tags as revenue) under `2024` and `2023`."""
    split = _splits("ucb_2024-12-31.json.gz")[("geography", "2024", "revenue")]
    assert split["États-Unis"] == 3_036.0 and split["Japon"] == 257.0


def test_a_group_s_own_name_closes_the_row_and_its_eliminations_count() -> None:
    """DNB ends each row in `DNB-konsernet`, after eliminations of -1,940, under prose that
    mentions its areas: the customer groups are no geography."""
    split = _splits("dnb_2025-12-31.json.gz")[("segments", "2025", "total_income")]
    assert split["Personkunder"] == 30_312.0 and split["Øvrig virksomhet"] == 8_153.0
    assert sum(split.values()) - 1_940 == pytest.approx(90_649, abs=2)


def test_a_printed_total_that_is_the_tagged_revenue_names_its_line() -> None:
    """Randstad's `third party` column holds countries nested in larger regions, and 23,077. Its
    `total` column (7,376 for Northern Europe) reaches the same figure less an elimination."""
    split = _splits("randstad_2025-12-31.json.gz")[("geography", "2025", "revenue")]
    assert split["Northern Europe"] == 7_356.0 and "Germany" not in split
    assert sum(split.values()) == pytest.approx(23_077.0, abs=1)


def test_a_split_that_meets_a_tag_in_a_later_block_comes_first() -> None:
    """Bekaert's first block holds its sales by country, whose total only the table prints; its
    second the split by industry, which adds up to the tagged revenue."""
    splits = _splits("bekaert_2025-12-31.json.gz")
    industries = splits[("segments", "2024", "revenue")]
    assert industries["Tire & Automotive"] == pytest.approx(1_914.1)
    assert "from Belgium" not in industries
    assert splits[("geography", "2025", "revenue")]["from Belgium"] == pytest.approx(408.2)


def test_no_block_s_own_total_displaces_a_split_another_block_ties_to_a_tag() -> None:
    """Two blocks split one year's revenue: the first by goods, up to 95 only its table prints, the
    second by division, up to the 100 the filing tags. No held report needs this today (all 3,697
    read alike without it, 2026-12-25); Bekaert did while the pass was being written."""

    def table(rows: list[tuple[str, str]]) -> str:
        cells = [("EUR million", "2025"), *rows]
        body = "".join(f"<tr><td>{name}</td><td>{figure}</td></tr>" for name, figure in cells)
        return f"<p>Revenue by segment</p><table>{body}</table>"

    period = {"entity": "x", "period": "2025-01-01T00:00:00/2026-01-01T00:00:00"}
    note = "ifrs-full:DisclosureOf{}Explanatory"
    goods = table([("Tyres", "50"), ("Belts", "30"), ("Hoses", "15"), ("Total revenue", "95")])
    divisions = table([("Alpha", "60"), ("Beta", "40"), ("Total revenue", "100")])
    blocks = {"EntitysReportableSegments": goods, "OperatingSegments": divisions}
    facts: dict[str, object] = {
        name: {"value": text, "dimensions": {"concept": note.format(name), **period}}
        for name, text in blocks.items()
    }
    facts["revenue"] = {
        "value": "100000000", "decimals": -6,
        "dimensions": {"concept": "ifrs-full:Revenue", "unit": "iso4217:EUR", **period},
    }  # fmt: skip

    def members(kept: dict[str, object]) -> set[str]:
        read = esef.read_report(json.dumps({"facts": kept}).encode(), VOCABULARY)
        return {f.member_code[5:] for f in read.note.facts if f.partition_id}

    # Alone, the first block's own total is read; beside the second, it is not.
    assert members({k: facts[k] for k in ("EntitysReportableSegments", "revenue")}) == {
        "Tyres", "Belts", "Hoses",
    }  # fmt: skip
    assert members(facts) == {"Alpha", "Beta"}


def test_a_sum_set_beside_the_next_region_s_name_is_not_read() -> None:
    """Epiroc sets `Nordamerika` over its three countries, and their 17,795 beside `Sydamerika`:
    read as printed, every region had its neighbour's revenue, and they added up."""
    splits = _splits("epiroc_2024-12-31.json.gz")
    assert ("geography", "2024", "revenue") not in splits
    assert splits[("segments", "2024", "revenue")]["Equipment & Service"] == 48_793.0


ROWS = [("Sydafrika", 4.0), ("Zambia", 3.0), ("Afrika", 7.0), ("Kina", 5.0), ("Asien", 5.0)]


def test_a_named_sum_is_the_only_one_read_under_a_heading() -> None:
    assert sn._folded(ROWS, 1.0, False)[0] == ("Afrika", 7.0)
    assert sn._folded(ROWS, 1.0, False, named=True) == ROWS
    named = [*ROWS[:2], ("Afrika total", 7.0), *ROWS[3:]]
    assert sn._folded(named, 1.0, False, named=True)[0] == ("Afrika total", 7.0)


def test_a_total_that_names_something_else_is_no_revenue() -> None:
    """GSK's `Total impairment` stands under `Turnover and segment information continued`."""
    splits = _splits("gsk_2024-12-31.json.gz")
    assert ("segments", "2024", "revenue") not in splits
    assert splits[("geography", "2024", "revenue")]["US"] == 16_384.0


@pytest.mark.parametrize(
    "members",
    [
        [("Net interest income", 7593.0), ("Net fees and commission", 3113.0), ("Trading", 5612.0)],
        [("Données des activités", 1116.6), ("Ajustements IFRS 11", 94.7)],
        [("Continued", 1288.0), ("Discontinued", 44.0)],
        [("Within five years", 14000.0), ("After five years", 3400.0)],
        [("Performance", 33374.0), ("Other", -6916.0)],
        [("Retail", 100.0), ("Wholesale", 0.0)],
    ],
)
def test_members_that_are_no_parts_of_a_company(members: list[tuple[str, float]]) -> None:
    assert sn._no_split(members)


def test_members_that_are_parts_of_a_company() -> None:
    assert not sn._no_split([("Retail", 100.0), ("Wholesale", 20.0), ("Adjustments", -5.0)])
    assert not sn._no_split([("Insurance", 60.0), ("Banking", 40.0)])


# ── Pages converted from PDF ──────────────────────────────────────────────────────────────────


def test_a_page_measured_from_its_foot() -> None:
    """Airbus states `bottom:calc(…px - var(…))`, a relative position by variable, and no width."""
    splits = _splits("airbus_2025-12-31.json.gz")
    assert splits[("segments", "2025", "revenue")] == {
        "Airbus": 51_466.0, "Helicopters": 8_619.0, "Defence and Space": 13_335.0,
    }  # fmt: skip
    assert splits[("geography", "2025", "revenue")]["Europe"] == 29_960.0


def test_lines_placed_side_by_side_with_no_page_around_them() -> None:
    """Ageas sets every line of thirty pages as a sibling, placed by its distances alone."""
    split = _splits("ageas_2022-12-31.json.gz")[("segments", "2022", "revenue")]
    assert split["Belgium"] == 6_917.0 and split["Asia"] == 413.0


def test_prose_in_two_columns_over_a_table_is_no_header() -> None:
    """Eiffage describes its segments in two bulleted columns over the table that splits them."""
    split = _splits("eiffage_2023-12-31.json.gz")[("segments", "2023", "revenue")]
    assert split["Construction"] == 4_233.0 and split["Énergie Systèmes"] == 5_879.0


def test_a_unit_and_a_year_over_the_names_is_a_header() -> None:
    """Tele2's first row is `Miljoner SEK | 2025`."""
    split = _splits("tele2_2025-12-31.json.gz")[("segments", "2025", "revenue")]
    assert split == {"Sverige": 22_881.0, "Litauen": 4_025.0, "Lettland": 2_008.0, "Estland": 975.0}


@pytest.mark.parametrize(
    ("name", "key", "member", "value"),
    [
        ("generali_2025-12-31", ("segments", "2025", "revenue"), "Gestione Danni", 35_475.0),
        ("generali_2025-12-31", ("segments", "2024", "revenue"), "Gestione Vita", 20_510.0),
        ("acciona_2025-12-31", ("geography", "2025", "revenue"), "España", 4_518.0),
        ("reply_2025-12-31", ("segments", "2024", "revenue"), "REGION 1", 1_483.0),
    ],
)
def test_a_page_placed_by_its_classes(
    name: str, key: tuple[str, str, str], member: str, value: float
) -> None:
    assert _splits(f"{name}.json.gz")[key][member] == value


def test_names_never_slip_a_column() -> None:
    """Storebrand names five columns over rows that leave the fourth empty: which figure is whose
    cannot be told, so nothing is read. Read as a caption, `Norge` gave `Sverige` its figures."""
    assert not _splits("storebrand_2025-12-31.json.gz")


def _lines(rows: list[list[str]]) -> str:
    """Rows as `po0` cells, one `t` class a row, each cell with a left class of its own."""
    n = 0
    out = []
    for t, row in enumerate(rows):
        for cell in row:
            n += 1
            out.append(f'<div class="po0 fs1 cl0 l{n} t{t}">{cell} </div>')
    return "".join(out)


def test_a_row_with_fewer_figures_is_kept_as_text_after_its_table() -> None:
    html = _lines(
        [["EUR million", "Alpha", "Beta", "Total"]]
        + [[f"Line {k}", "1,0", "2,0", "3,0"] for k in range(6)]
        + [["Goodwill", "4,0", "5,0"], ["Last", "6,0", "7,0", "13,0"]]
    )
    assert lined.is_lined(html)
    out = lined.rebuild(html)
    assert out.count("<table>") == 1 and out.count("<tr>") == 8
    assert out.endswith("<p>Goodwill 4,0 5,0</p>")


def test_a_table_whose_header_names_too_few_columns_is_not_built() -> None:
    html = _lines([["Alpha", "Total"]] + [[f"Line {k}", "1,0", "2,0", "3,0"] for k in range(7)])
    assert "<table>" not in lined.rebuild(html)


# ── The unit a report's own tags state ────────────────────────────────────────────────────────


def _tags(*decimals: int) -> dict[str, dict[str, object]]:
    unit = {"unit": "iso4217:EUR"}
    return {str(i): {"dimensions": unit, "decimals": d} for i, d in enumerate(decimals)}


def test_the_stated_precision_is_the_unit() -> None:
    assert esef.stated_unit(_tags(-6, -6, 2)) == 1e6
    assert esef.stated_unit(_tags(-5, -5, -6)) == 1e6
    assert esef.stated_unit(_tags(-3, -3)) == 1e3
    assert esef.stated_unit(_tags(-6, -3)) is None
    assert esef.stated_unit({}) is None


def test_segments_closed_by_a_sentence_that_says_total() -> None:
    """Sampo closes its four segments with `Reporting segments' total of insurance revenue, net`
    and goes on to the group's gross figure, by way of its reinsurance and `Other items`."""
    split = _splits("sampo_2025-12-31.json.gz")[("segments", "2025", "revenue")]
    assert split == {
        "Private Nordic": 3_995.0, "Private UK": 2_000.0, "Nordic Commercial": 2_201.0,
        "Nordic Industrial": 584.0,
    }  # fmt: skip


def test_a_sum_under_a_heading_is_read_where_it_says_it_is_one() -> None:
    """Mondi sets `Africa` over South Africa and the rest of it, and closes with `Africa total`."""
    split = _splits("mondi_2024-12-31.json.gz")[("geography", "2024", "revenue")]
    assert split["Africa total"] == 747.0 and split["Western Europe total"] == 2_454.0


def test_empty_rows_do_not_make_a_business_split_geography() -> None:
    """Tate & Lyle's 2024 column holds North America, Asia and Europe at nil, under a business it
    had not bought yet, beside its two product lines."""
    splits = _splits("tate_2025-03-31.json.gz")
    assert ("geography", "2024", "revenue") not in splits
    assert any(k[0] != "geography" and k[1] == "2024" for k in splits)


def test_segments_that_are_mostly_places_need_most_of_them_to_hold_a_figure() -> None:
    def kind(**members: float) -> str:
        line = sn.Line(label="", members=list(members.items()), total=None)
        return sn._kinds_of_line(line, "business", VOCABULARY.note)

    assert kind(France=5.0, Spain=3.0, Wholesale=1.0) == "geography"
    assert kind(France=0.0, Spain=0.0, Wholesale=1.0) == "business"
    assert kind(France=5.0, Spain=3.0, Wholesale=0.0, Retail=0.0) == "business"


def _placed(*members: tuple[str, float]) -> list[int]:
    facts = [
        SegmentFact(
            axis="esef:segments", member_code=f"esef:{name}", parent_axis=None, parent_member=None,
            metric_code="revenue", value=value, period_type="annual",
            period_start="2025-01-01", period_ending="2025-12-31", currency="GBP",
            partition_id=1, reconciled_to=40.0,
        )
        for name, value in members
    ]  # fmt: skip
    return [f.partition_id for f in sn._demoted(facts)]


def test_a_split_that_names_no_part_of_the_company_is_not_placed() -> None:
    """Hikma's three columns for its smallest division were served as 100% of its revenue."""
    assert _placed(("Core results", 40.0), ("Exceptional items", 0.0)) == [0, 0]
    assert _placed(("Core results", 21.0), ("Reported results", 21.0)) == [0, 0]


def test_one_real_part_keeps_the_split() -> None:
    """CMC Markets' two businesses are `Trading` and `Investing`."""
    assert _placed(("Trading", 286.0), ("Investing", 55.0)) == [1, 1]
    assert _placed(("Americas", 9.0), ("Adjustments", -1.0)) == [1, 1]
    # A split by kind of income is a lessor's own business lines.
    assert _placed(("Finance lease income", 260.9), ("Advisory fee income", 3.5)) == [1, 1]


def test_hikma_s_columns_from_core_to_reported_are_kept_and_not_placed() -> None:
    assert not _splits("hikma_2025-12-31.json.gz")
    body = gzip.decompress((FIXTURES / "hikma_2025-12-31.json.gz").read_bytes())
    facts = esef.read_report(body, VOCABULARY).note.facts
    assert ("esef:Core results", 40 * M, 0) in {
        (f.member_code, f.value, f.partition_id) for f in facts
    }


def test_the_bridge_rule_is_europe_s_alone() -> None:
    """A Hong Kong report names a place `The PRC (excluding Hong Kong and Taiwan)`."""
    table = "<p>Segment information</p><table>" + "".join(
        "<tr>" + "".join(f"<td>{c}</td>" for c in row) + "</tr>"
        for row in (["2025", "Core results", "Excluding one-offs", "Total"],
                    ["Revenue", "60", "40", "100"])
    ) + "</table>"  # fmt: skip
    anchor = sn.Anchor("ifrs-full:Revenue", 100e6, "2025-01-01", "2025-12-31", None, "EUR")
    note = VOCABULARY.note

    def partitions(parts_only: bool) -> set[int]:
        read = sn.read_note(
            table, [anchor], note, axis_prefix="x:", axes=dict(VOCABULARY.axes),
            detect_numbers=True, infer_scale=True, parts_only=parts_only,
        )  # fmt: skip
        return {f.partition_id for f in read.facts}

    assert partitions(False) == {1}
    assert partitions(True) == {0}
