"""ESEF: companies whose top line is called neither revenue nor income, and eight table shapes.

A landlord tags its rents and an insurer its premiums, so the split had nothing to be held to. On
2026-12-30, 350 European reports held a segment table and served no split; these eleven are among
the 60 that gained one. Real reports from filings.xbrl.org, cut to what `read_report` reads; each
split was compared with the table the report prints.
"""

from __future__ import annotations

import gzip
from collections import defaultdict
from dataclasses import replace
from pathlib import Path

import pytest

from muffin_ingest.facets import esef, segments
from muffin_ingest.facets import segment_note as sn
from tests.unit import esef_rules

FIXTURES = Path(__file__).parent.parent / "fixtures" / "esef"
VOCABULARY = esef_rules.vocabulary()


def _splits(name: str) -> dict[tuple[str, str], dict[str, float]]:
    """Every placed revenue or income split: (axis, period end) -> member -> millions."""
    body = gzip.decompress((FIXTURES / f"{name}.json.gz").read_bytes())
    out: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
    for f in esef.read_report(body, VOCABULARY).note.facts:
        if f.partition_id == 1 and f.metric_code in sn.LEARNS_FROM and f.parent_member is None:
            key = (f.axis.removeprefix("esef:"), str(f.period_ending))
            out[key][f.member_code.removeprefix("esef:")] = round(f.value / 1e6, 1)
    return dict(out)


def test_an_insurer_s_segments_are_held_to_its_premiums() -> None:
    """Legal & General tags insurance revenue and fees, and no figure for both together."""
    splits = _splits("legal_general_2025-12-31")
    assert splits[("segments", "2025-12-31")] == {
        "Institutional Retirement": 5643.0,
        "Asset Management 1": 879.0,
        "Insurance": 2147.0,
        "Retail Retirement": 1719.0,
        "Corporate Investments and other 2": 74.0,
    }
    assert splits[("geography", "2025-12-31")]["United Kingdom"] == 9056.0


def test_a_place_beside_a_trade_is_a_business() -> None:
    splits = _splits("nn_2025-12-31")
    assert splits == {
        ("segments", "2025-12-31"): {
            "Netherlands Life": 4575.0,
            "Netherlands Non-life": 4165.0,
            "Insurance Europe": 2226.0,
            "Japan Life": 531.0,
        },
        ("segments", "2024-12-31"): {
            "Netherlands Life": 4143.0,
            "Netherlands Non-life": 3952.0,
            "Insurance Europe": 2055.0,
            "Japan Life": 538.0,
        },
    }


def test_a_landlord_s_segments_are_held_to_its_rents() -> None:
    """Colonial's segments are cities and a flexible-office business: `Ingresos por rentas`."""
    splits = _splits("colonial_2025-12-31")
    assert splits[("segments", "2025-12-31")] == {
        "Barcelona": 51.6,
        "Madrid": 105.6,
        "Paris": 246.3,
        "Negocio flexible": 4.9,
        "Gestión activos": 0.0,
        "Unidad corporativa": 0.0,
    }


def test_a_revenue_row_over_its_parts_in_a_split_financial_year() -> None:
    """Clas Ohlson prints `Nettoomsättning`, then its four markets, then its two channels, under
    `2025/26`: the year that ends in April 2026."""
    splits = _splits("clas_ohlson_2026-04-30")
    assert splits == {
        ("geography", "2026-04-30"): {
            "Sverige": 5867.0,
            "Norge": 5116.2,
            "Finland": 1219.6,
            "Övriga marknader": 311.1,
        },
        ("geography", "2025-04-30"): {
            "Sverige": 5364.0,
            "Norge": 4678.3,
            "Finland": 1186.5,
            "Övriga marknader": 397.8,
        },
    }


def test_a_year_under_an_empty_row() -> None:
    """YIT sets `2025` alone in the second row, over its segments' names; the first is empty."""
    splits = _splits("yit_2025-12-31")
    assert splits[("segments", "2025-12-31")] == {
        "Asuminen Suomi": 317.0,
        "Asuminen CEE": 306.0,
        "Rakennus": 649.0,
        "Infra": 517.0,
        "Muut erät": -32.0,
    }


def test_a_sign_after_every_figure() -> None:
    """SpareBank 1 SMN's page sets a sign of its own font after each amount, so no cell was a
    number."""
    splits = _splits("smn_2024-12-31")
    assert splits[("segments", "2024-12-31")]["Næringsliv"] == 1936.0
    assert len(splits[("segments", "2024-12-31")]) == 8


def test_a_total_s_long_name_over_its_parts() -> None:
    """Thule prints `Nettoomsättning från externa kunder`, then its three regions; and its product
    groups by their share of the same total."""
    splits = _splits("thule_2025-12-31")
    regions = ["Region Europa", "Region Nordamerika", "Region Resten av världen"]
    assert splits[("geography", "2025-12-31")] == dict(
        zip(regions, [7044.0, 2475.0, 910.0], strict=True)
    )
    assert splits[("geography", "2024-12-31")] == dict(
        zip(regions, [6675.0, 2281.0, 585.0], strict=True)
    )
    assert splits[("segments", "2025-12-31")]["Bags & Mounts"] == 2221.0


def test_income_nobody_added_up_and_a_year_with_its_own_names() -> None:
    """Sparebanken Vest prints net interest and other income a division and goes on to its costs;
    their sum is the 12,004 m it tags. Its 2024 columns hold a `Treasury` its 2025 ones do not:
    under the names of 2025 it had been read as `Eiendomsmegling`."""
    splits = _splits("sparebanken_vest_2025-12-31")
    this_year = splits[("segments", "2025-12-31")]
    assert this_year["Privatmarked"] == 3965 + 639
    assert this_year["Eiendomsmegling"] == 4 + 533
    assert round(sum(this_year.values())) == 12_004
    last_year = splits[("segments", "2024-12-31")]
    assert last_year["Treasury"] == 1097 + 314
    assert last_year["Eiendomsmegling"] == 2 + 287


def test_two_years_side_by_side_under_the_same_names() -> None:
    splits = _splits("jyske_2024-12-31")
    names = ["Bankaktiviteter", "Realkreditaktiviteter", "Leasingaktiviteter"]
    assert splits == {
        ("segments", "2024-12-31"): dict(zip(names, [9517.0, 3521.0, 655.0], strict=True)),
        ("segments", "2023-12-31"): dict(zip(names, [10430.0, 3105.0, 821.0], strict=True)),
    }


def test_a_unit_from_elsewhere_in_the_note_is_not_the_table_s() -> None:
    """Credem states its accounts in thousands and its segments in millions, and says neither over
    the table."""
    splits = _splits("credem_2025-12-31")
    assert splits[("segments", "2025-12-31")] == {
        "BANKING": 1791.7,
        "Wealth Management": 222.3,
        "Elisioni, rettifiche e riclassifiche": -130.5,
    }


def test_a_landlord_s_rents_under_year_ended_and_a_unit() -> None:
    splits = _splits("landsec_2024-03-31")
    names = ["Central London", "Major retail", "Mixed-use urban", "Subscale sectors"]
    assert splits[("segments", "2024-03-31")] == dict(
        zip(names, [294.0, 188.0, 58.0, 113.0], strict=True)
    )


def _table(*rows: list[str]) -> sn.Table:
    return sn.Table(rows=list(rows), before=[])


def test_a_row_that_only_leads_to_the_date_or_states_the_unit() -> None:
    dated = sn._dated(
        _table(
            ["", "Year ended", "Year ended"],
            ["", "31 May 2024", "31 May 2023"],
            ["", "£m", "£m"],
            ["UK", "280.3", "322.0"],
        )
    )
    assert dated.rows == [["£m", "31 May 2024", "31 May 2023"], ["UK", "280.3", "322.0"]]
    # A name is no such row, nor one with a label, nor one that names two things.
    for row in (["", "Retail", "Retail"], ["In £m", "£m", "£m"], ["", "£m", "%"]):
        table = _table(row, ["", "2024", "2023"], ["UK", "1.0", "2.0"])
        assert sn._dated(table) is table


def test_halves_need_the_same_names_and_two_years() -> None:
    names = ["", "Bank", "Leasing", "Group", "Bank", "Leasing", "Group"]
    figures = ["Income", "5", "2", "7", "4", "1", "5"]
    halves = sn._halves(_table(["", "", "2024", "", "", "2023", ""], names, figures))
    assert [(t.year, t.rows[-1]) for t in halves] == [
        (2024, ["Income", "5", "2", "7"]),
        (2023, ["Income", "4", "1", "5"]),
    ]
    assert not sn._halves(_table(["", "", "2024", "", "", "2024", ""], names, figures))
    other = [*names[:5], "Cards", "Group"]
    assert not sn._halves(_table(["", "", "2024", "", "", "2023", ""], other, figures))


def _anchor(value: float) -> sn.Anchor:
    return sn.Anchor(
        concept="ifrs-full:Revenue", value=value, start="2025-01-01", end="2025-12-31",
        instant=None, currency="NOK",
    )  # fmt: skip


def test_the_first_rows_are_summed_only_to_the_tagged_figure() -> None:
    table = _table(
        ["NOK million", "Retail", "Corporate", "Total"],
        ["Net interest income", "1701", "2329", "4030"],
        ["Net fees", "798", "661", "1459"],
        ["Net trading", "1", "970", "971"],
        ["Costs", "-705", "-1395", "-2100"],
    )
    summed = sn._top_summed(table, [_anchor(6460e6)], VOCABULARY.note, None)
    assert summed is not None
    assert summed.rows == [table.rows[0], ["Total income", "2500", "3960", "6460"]]
    for tagged in (6470e6, 4030e6):  # near is not equal, and one row alone states its own total
        assert sn._top_summed(table, [_anchor(tagged)], VOCABULARY.note, None) is None


def test_the_first_rows_are_not_summed_past_a_heading_or_to_a_small_figure() -> None:
    head = ["NOK million", "Retail", "Corporate", "Total"]
    interest, fees = ["Net interest", "2701", "2329", "5030"], ["Net fees", "798", "632", "1430"]
    whole = _table(head, interest, fees)
    assert sn._top_summed(whole, [_anchor(6460e6)], VOCABULARY.note, None) is not None
    parted = _table(head, interest, ["Balance sheet", "", "", ""], fees)
    assert sn._top_summed(parted, [_anchor(6460e6)], VOCABULARY.note, None) is None
    # Three digits come to some tagged figure by chance.
    small = _table(head, ["Net interest", "40", "30", "70"], ["Net fees", "20", "10", "30"])
    assert sn._top_summed(small, [_anchor(100e6)], VOCABULARY.note, None) is None


def test_a_total_over_its_parts() -> None:
    head = ["SEK m", "2025", "2024"]
    total, retail, cards = ["Net sales", "10", "9"], ["Retail", "7", "5"], ["Cards", "3", "4"]
    last = sn._total_last(_table(head, total, retail, cards, ["Profit", "1", "1"]), VOCABULARY.note)
    assert last is not None
    assert last.rows == [head, retail, cards, ["Revenue", "10", "9"]]
    for rows in (
        [total, ["Retail", "10", "9"]],  # one part is the same figure again
        [total, ["Retail", "7", ""], ["Cards", "3", "9"]],  # a part states nothing for a year
        [["Costs", "10", "9"], retail, cards],
    ):
        assert sn._total_last(_table(head, *rows), VOCABULARY.note) is None
    one_year = _table(["SEK m", "2025"], *([c[0], c[1]] for c in (total, retail, cards)))
    assert sn._total_last(one_year, VOCABULARY.note) is None


def test_a_tagged_revenue_comes_before_what_stands_for_one() -> None:
    table = _table(
        ["SEK million", "Offices", "Shops", "Total"],
        ["Rental income", "5000", "4000", "9000"],
        ["Revenue", "5500", "4500", "10000"],
    )
    tags = [_tag("RentalIncome", 9000e6), _tag("Revenue", 10_000e6)]
    for order in (tags, tags[::-1]):
        ((line, _, _),) = sn._own_lines(table, order, VOCABULARY.note, 1e6)
        assert dict(line.members) == {"Offices": 5500.0, "Shops": 4500.0}


def test_a_bank_s_income_is_not_held_to_its_insurance_arm_s() -> None:
    table = _table(
        ["EUR million 2025", "Life", "Other", "Total"], ["Total income", "2000", "1100", "3100"]
    )
    tags = [_tag("Revenue", 10_000e6), _tag("InsuranceRevenue", 3000e6)]
    assert VOCABULARY.bank_note is not None
    assert VOCABULARY.bank_note.bank and not VOCABULARY.note.bank
    assert sn._own_lines(table, tags, VOCABULARY.note, 1e6)
    assert not sn._own_lines(table, tags, replace(VOCABULARY.note, bank=True), 1e6)


def test_a_year_down_a_table_keeps_the_names_set_over_it() -> None:
    first = ["", "Retail", "Cards"]
    rows = [first, ["2025", "", ""], ["Income", "5", "2"]]
    renamed = _table(*rows, ["", "Retail", "Treasury"], ["2024", "", ""], ["Income", "4", "1"])
    assert [t.rows[0] for t in sn._years_down(renamed)] == [first, ["", "Retail", "Treasury"]]
    assert [t.rows[1:] for t in sn._years_down(renamed)] == [
        [["Income", "5", "2"]],
        [["Income", "4", "1"]],
    ]
    plain = _table(*rows, ["2024", "", ""], ["Income", "4", "1"])
    assert [t.rows[0] for t in sn._years_down(plain)] == [first, first]
    # A heading over the year is no row of names.
    headed = _table(*rows, ["Group", "", ""], ["2024", "", ""], ["Income", "4", "1"])
    assert [t.rows[0] for t in sn._years_down(headed)] == [first, first]


def test_a_printed_total_may_miss_its_parts_by_what_rounding_explains() -> None:
    """Ten parts of a revenue of 500, each rounded, may miss it by two; the 0.05% a line may be
    from a figure tagged elsewhere refused one."""

    def whole(total: float, *parts: float) -> bool:
        members = [(f"Part {i}", v) for i, v in enumerate(parts)]
        line = sn.Line(label="2025", members=members, total=total, stated=members)
        return sn._whole_of(line, 1e6) is not None

    ten = [52.0, 49.0, 51.0, 48.0, 50.0, 53.0, 47.0, 50.0, 49.0, 51.0]
    assert whole(500.0, *ten)
    assert whole(502.0, *ten)
    assert not whole(504.0, *ten)
    # In the figures' own last decimal: three parts printed to a tenth miss by 0.2 at most.
    assert whole(500.1, 200.0, 199.8, 100.2)
    assert not whole(501.0, 200.0, 199.8, 100.2)
    # And never by more than one part in a hundred.
    assert not whole(41.0, 20.0, 12.0, 8.0)


@pytest.mark.parametrize(
    ("names", "kind"),
    [
        (["South Africa", "Egypt", "Ukraine"], "geography"),  # none among the short list of places
        (["Netherlands Life", "Japan Life"], "business"),
        (["Personkunder", "Store bedrifter"], "business"),
        (["Inland", "Ausland"], "geography"),
    ],
)
def test_a_table_headed_as_geography(names: list[str], kind: str) -> None:
    line = sn.Line(label="2025", members=[(n, 10.0) for n in names], total=None)
    assert sn._kinds_of_line(line, "geography", VOCABULARY.note) == kind


@pytest.mark.parametrize(
    ("label", "role"),
    [
        ("Produits des activités opérationnelles", "revenue"),
        ("Ingresos por rentas", "revenue"),
        ("Hyresintäkter", "revenue"),
        ("Loyers bruts", "revenue"),
        ("Gross rental income (a)", "revenue"),
        ("Basisindtægter", "total_income"),
        ("Margine della gestione finanziaria e assicurativa (1)", "total_income"),
        ("Autres produits des activités opérationnelles", None),
    ],
)
def test_what_a_top_line_is_called(label: str, role: str | None) -> None:
    assert sn._own_role(label, VOCABULARY.note) == role


def test_a_total_named_for_operations_in_the_north() -> None:
    assert sn._says("Summa rörelseintäkter") == "revenue"
    assert sn._says("Sum driftsinntekter") == "revenue"


def _tag(name: str, value: float) -> sn.Anchor:
    return replace(_anchor(value), concept=f"ifrs-full:{name}")


def test_what_stands_for_a_revenue() -> None:
    revenue, sold = _tag("Revenue", 5238e6), _tag("RevenueFromSaleOfElectricity", 3628e6)
    rents, premiums = _tag("RentalIncome", 900e6), _tag("InsuranceRevenue", 4000e6)

    def names(tags: list[sn.Anchor], revenues: list[sn.Anchor], bank: bool = False) -> list[str]:
        return [a.local_name for a in sn._stands_in(tags, revenues, bank)]

    everything = [revenue, sold, rents, premiums]
    assert names(everything, [revenue]) == ["RevenueFromSaleOfElectricity"]  # most of the revenue
    assert names([rents, premiums], []) == ["RentalIncome", "InsuranceRevenue"]
    assert names([rents, premiums], [], bank=True) == ["RentalIncome"]
    half = replace(rents, start="2025-07-01")
    assert names([half], []) == []


def test_a_split_of_no_size_of_the_company_s_is_not_placed() -> None:
    """Billerud breaks down 248 m of other income under a total it tags, beside 40,488 m of sales;
    a unit a thousand off stands as far from the tags on the other side."""

    def split(axis: str, total: float, end: str = "2025-12-31") -> list[segments.SegmentFact]:
        return [
            segments.SegmentFact(
                axis=axis,
                member_code=f"esef:{name}",
                metric_code="revenue",
                period_type="annual",
                period_start=f"{end[:4]}-01-01",
                period_ending=end,
                value=total / 2,
                currency="SEK",
                parent_axis=None,
                parent_member=None,
                reconciled_to=total,
                partition_id=1,
            )
            for name in ("One", "Other")
        ]

    def placed(facts: list[segments.SegmentFact], least: float = 0.15) -> set[str]:
        tags = [_tag("NetSales", 40_488e6), _tag("InterestRevenue", 900_000e6)]
        kept = esef._of_size(facts, tags, least)
        assert len(kept) == len(facts)  # every figure stays, placed or not
        return {f.axis for f in kept if f.partition_id}

    facts = [*split("other", 248e6), *split("one division", 10_000e6), *split("all", 40_488e6)]
    assert placed(facts) == {"one division", "all"}
    assert placed(facts, 0.3) == {"all"}
    assert placed(split("a unit off", 40_488e12)) == set()
    # A year the report tags nothing for is held to the nearest that it does; with none, to nothing.
    assert placed(split("other", 248e6, "2024-12-31")) == set()
    assert {f.partition_id for f in esef._of_size(split("other", 248e6), [], 0.15)} == {1}


def test_other_income_and_a_quarter_are_not_served_as_a_year_s_revenue() -> None:
    billerud = _splits("billerud_2025-12-31")
    assert {axis for axis, _ in billerud} == {"geography"}
    assert billerud[("geography", "2025-12-31")]["Region Europa"] == 25_640.0
    # NOS prints its fourth quarter beside its year, and two years of quarters.
    nos = _splits("nos_2023-12-31")
    services = "Receitas de serviços de comunicações i"
    assert {year: lines[services] for (_, year), lines in nos.items()} == {
        "2023-12-31": 1351.3,
        "2022-12-31": 1276.8,
    }


def test_a_subtotal_of_a_revenue_note_leaves_its_whole_table_to_be_read() -> None:
    """Ithaca's oil, gas and condensate come to 2,732 m, a figure it does not tag; its whole table
    comes to the 2,946.5 m that it does."""
    splits = _splits("ithaca_2025-12-31")
    assert set(splits) == {("products", "2025-12-31"), ("products", "2024-12-31")}
    this_year = splits[("products", "2025-12-31")]
    assert this_year["Oil sales"] == 1533.7
    assert this_year["Tariff income"] == 30.2
    assert len(this_year) == 10


@pytest.mark.parametrize(
    ("text", "years"),
    [
        ("Net sales 2025/26", {2026}),
        ("2024/2025", {2025}),
        ("2025\u201326", {2026}),
        ("2019/20 2020/21", {2020, 2021}),
        ("2025/2024", {2025, 2024}),  # two years side by side
        ("31/12/2025", {2025}),
        ("2025-12-31", {2025}),
        ("2024/27", {2024}),
    ],
)
def test_the_years_a_text_names(text: str, years: set[int]) -> None:
    assert sn._years_named(text) == years


@pytest.mark.parametrize(
    "members",
    [
        ["Binnen één jaar", "Tussen één en vijf jaar", "Meer dan vijf jaar"],
        ["Within one year", "Between one and five years", "Over five years"],
        ["À moins d'un an", "Plus de cinq ans"],
        ["Contractual service margin recognised", "Change in risk adjustment", "Other"],
        ["Fully retrospective approach", "Fair value at the date of transition"],
        ["Added value", "Raw materials, consumables and subcontracted work"],
        ["Loyers bruts", "Autres revenus locatifs"],
        ["Huur", "Huurkortingen"],
        ["Opening balance", "Income recognised in the year"],
        ["Revenue before specific items", "Specific items"],
        ["FY", "Changes"],
        ["Chiffre d'affaires SLN", "CHIFFRE D'AFFAIRES ajusté"],
        ["Hyresintäkter uthyrningsbara lokaler", "Övriga intäkter"],
        ["Kontrakterade intäkter", "Övriga förvaltningsintäkter"],
        ["United States", "Kingdom Rest of", "United world"],
        ["United Other", "Kingdom reconciling"],
        ["United Hong Kong", "Kingdom United States", "Rail"],  # nothing else gives these away
        ["Scandinavie (Norvège) ; Ibérie (Espagne)", "France", "Italie"],
        ["Freight Services", "Assets &"],  # Norden's header, broken off
    ],
)
def test_what_a_contract_or_a_figure_is_made_of_is_no_split(members: list[str]) -> None:
    assert sn._no_split([(m, 100.0 + i) for i, m in enumerate(members)])


@pytest.mark.parametrize(
    "members",
    [
        ["Bostäder", "Lokaler"],
        ["Hyresintäkter", "Omsättning bostadsutveckling"],
        ["Offices", "Hotels", "Gross rents"],  # one of three
        ["Rest of Europe", "Kingdom of Saudi Arabia"],
        ["Between seasons", "Over the counter"],
        ["Added value services", "Transport"],
    ],
)
def test_what_reads_like_one_of_those_and_is_a_part(members: list[str]) -> None:
    assert not sn._no_split([(m, 100.0 + i) for i, m in enumerate(members)])
