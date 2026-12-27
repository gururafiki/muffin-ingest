"""Which of the figures a filing states for one member takes part in the split.

A segment table has columns (external sales, intersegment sales, the reportable segments' total),
and a filing tags each one under a member's name with a qualifier. The parser took the first in
document order. Measured 2026-12-24 over 3,228 filers' newest annual reports, that left 62 of them
with a complete split unplaced: the first column was the eliminations, and the external figures were
not even kept. Every fixture is one filing's real figures.
"""

from __future__ import annotations

from typing import Any

from muffin_ingest.facets.segments import (
    AxisSpec,
    ConceptSpec,
    MemberRole,
    SegmentFact,
    Vocabulary,
    segment_facts,
    segment_facts_from,
)

from .test_segments import AXES, BIZ, CONCEPTS, PROD, REV, YEAR, fact, instance

CI = "srt:ConsolidationItemsAxis"
GEO = "srt:StatementGeographicalAxis"
OPS = "us-gaap:OperatingSegmentsMember"
ELIM = "us-gaap:IntersegmentEliminationMember"
CORPORATE = "us-gaap:CorporateAndEliminationsMember"
ALL_SEGMENTS = "us-gaap:ReportableSegmentAggregationBeforeOtherOperatingSegmentMember"
WITH_GEO = [*AXES, AxisSpec(GEO, "geography", 80)]
#: Revenue from contracts (100) outranks `Revenues` (80), as `market.xbrl_concept` has it.
TWO_CONCEPTS = [*CONCEPTS, ConceptSpec("revenue", "Revenues", 80)]


def year(concept: str, value: float, dims: dict[str, str] | None = None) -> dict[str, Any]:
    return fact(concept, value, dims, **YEAR)


def split(out: list[SegmentFact], axis: str) -> dict[str, float]:
    return {
        f.member_code: f.value
        for f in out
        if f.axis == axis and f.partition_id == 1 and f.parent_member is None
    }


def unplaced(out: list[SegmentFact], axis: str) -> set[tuple[str, str, float]]:
    return {
        (f.member_code, f.qualifiers, f.value)
        for f in out
        if f.axis == axis and f.partition_id == 0 and f.parent_member is None
    }


AON = {
    "country:US": (-16, 8279),
    "aon:AmericasOtherThanUnitedStatesMember": (0, 1633),
    "country:GB": (0, 2220),
    "country:IE": (0, 185),
    "aon:EuropeMiddleEastAndAfricaOtherThanUnitedKingdomAndIrelandMember": (0, 3153),
    "srt:AsiaPacificMember": (0, 1711),
}


def aon(eliminations_first: bool) -> str:
    rows = []
    for member, (elimination, external) in AON.items():
        pair = [
            year(REV, elimination, {CI: CORPORATE, GEO: member}),
            year(REV, external, {GEO: member}),
        ]
        rows += pair if eliminations_first else pair[::-1]
    return instance([year(REV, 17181), *rows])


def test_the_external_column_is_the_split_though_the_eliminations_come_first() -> None:
    # Aon FY2025 (0001628280-26-008116): its regions' eliminations are tagged just before them.
    out = segment_facts_from(aon(eliminations_first=True), WITH_GEO, CONCEPTS)
    assert split(out, GEO) == {m: external for m, (_, external) in AON.items()}
    assert {f.reconciled_to for f in out if f.partition_id == 1} == {17181}
    # The eliminations are kept, and say what they are. They were stored as the regions' revenue.
    assert unplaced(out, GEO) == {(m, f"{CI}={CORPORATE}", e) for m, (e, _) in AON.items()}


def test_the_order_of_the_columns_does_not_change_the_split() -> None:
    first = segment_facts_from(aon(eliminations_first=True), WITH_GEO, CONCEPTS)
    last = segment_facts_from(aon(eliminations_first=False), WITH_GEO, CONCEPTS)

    def rows(out: list[SegmentFact]) -> set[tuple[Any, ...]]:
        return {(f.member_code, f.qualifiers, f.value, f.partition_id) for f in out}

    assert rows(first) == rows(last)


def test_a_qualified_column_is_the_split_when_it_is_the_one_that_states_the_company() -> None:
    # MDU Resources FY2025 (0000067716-26-000014, USD m to one decimal): no plain figure at all.
    # The eliminations come first and sum to their own stated total.
    ops = {"mdu:ElectricMember": 444.0, "mdu:GasMember": 1264.9, "mdu:PipelineMember": 154.0}
    gone = {"mdu:ElectricMember": -0.6, "mdu:GasMember": -0.3, "mdu:PipelineMember": -75.0}
    out = segment_facts_from(
        instance(
            [
                *(year(REV, v, {CI: ELIM, BIZ: m}) for m, v in gone.items()),
                *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in ops.items()),
                year(REV, 1862.9),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == ops
    assert unplaced(out, BIZ) == {(m, f"{CI}={ELIM}", v) for m, v in gone.items()}


def test_an_intersegment_column_that_adds_up_to_itself_is_not_the_company() -> None:
    # The first column is positive here, and states its own total: it "reconciles", to 40 of 1,000.
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                year(REV, 40, {CI: ELIM}),
                year(REV, 30, {CI: ELIM, BIZ: "x:AMember"}),
                year(REV, 10, {CI: ELIM, BIZ: "x:BMember"}),
                year(REV, 600, {BIZ: "x:AMember"}),
                year(REV, 400, {BIZ: "x:BMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == {"x:AMember": 600, "x:BMember": 400}


def test_a_gross_column_that_reconciles_keeps_its_place_before_the_external_one() -> None:
    # Chevron's shape: segment revenue before eliminations comes first and adds up to the total the
    # filing states for that column, ABOVE the company's own. It is what the page serves today.
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                year(REV, 1200, {CI: OPS}),
                year(REV, 700, {CI: OPS, BIZ: "x:UpstreamMember"}),
                year(REV, 500, {CI: OPS, BIZ: "x:DownstreamMember"}),
                year(REV, 550, {BIZ: "x:UpstreamMember"}),
                year(REV, 450, {BIZ: "x:DownstreamMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == {"x:UpstreamMember": 700, "x:DownstreamMember": 500}


def test_total_revenue_by_segment_is_read_past_a_part_of_it_stated_first() -> None:
    # DaVita FY2025 (0000927066-26-000012): revenue from contracts by segment comes first, under a
    # concept that states no total for it, and total revenue by segment after it.
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 13643),
                year(REV, 61, {BIZ: "dva:USDialysisMember"}),
                year(REV, 11, {BIZ: "us-gaap:AllOtherSegmentsMember"}),
                year("Revenues", 11732, {BIZ: "dva:USDialysisMember"}),
                year("Revenues", 1911, {BIZ: "us-gaap:AllOtherSegmentsMember"}),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, BIZ) == {
        "dva:USDialysisMember": 11732,
        "us-gaap:AllOtherSegmentsMember": 1911,
    }


def test_a_column_that_states_only_part_of_the_company_never_replaces_the_first() -> None:
    # Nothing here adds up to the company, so nothing changes: the first figures stay unplaced.
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                year(REV, 5, {CI: ELIM, BIZ: "x:AMember"}),
                year(REV, 7, {CI: ELIM, BIZ: "x:BMember"}),
                year(REV, 300, {CI: OPS, BIZ: "x:AMember"}),
                year(REV, 200, {CI: OPS, BIZ: "x:BMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == {}


def test_products_of_the_only_reportable_segment_are_the_company_s_products() -> None:
    # ACADIA FY2025 (0001193125-26-072519): both products are tagged inside "all reportable
    # segments", which names no segment. Read as cells of a subtotal, they had no split.
    out = segment_facts_from(
        instance(
            [
                year(REV, 1071.5),
                year(REV, 680.1, {PROD: "acad:NuplazidMember", BIZ: ALL_SEGMENTS}),
                year(REV, 391.4, {PROD: "acad:DaybueMember", BIZ: ALL_SEGMENTS}),
            ]
        ),
        AXES,
        CONCEPTS,
        [MemberRole(ALL_SEGMENTS, "subtotal")],
    )
    assert split(out, PROD) == {"acad:NuplazidMember": 680.1, "acad:DaybueMember": 391.4}
    # One figure, one row: the cell of the subtotal it was read from is not stored beside it.
    assert not [f for f in out if f.parent_member == ALL_SEGMENTS]


#: Nu Holdings FY2025 (0001292814-26-002166), in thousands: its one IFRS table of segments.
NU = {
    "nu:CountryOfBrazilMember": 11_038_313,
    "nu:CountryOfMexicoMember": 808_113,
    "nu:OtherCountriesMember": 237_340,
}


def nu(
    revenue: float = 15_774_741, segments: float | None = 12_083_766, **plain: float
) -> list[SegmentFact]:
    facts = [year(REV, revenue)]
    if segments is not None:
        facts.append(year(REV, segments, {BIZ: ALL_SEGMENTS}))
    facts += [year(REV, v, {GEO: m, BIZ: ALL_SEGMENTS}) for m, v in NU.items()]
    facts += [year(REV, v, {GEO: f"nu:{m}Member"}) for m, v in plain.items()]
    return segment_facts_from(
        instance(facts), WITH_GEO, CONCEPTS, [MemberRole(ALL_SEGMENTS, "subtotal")]
    )


def test_the_countries_of_the_segments_are_a_split_of_the_segments_own_total() -> None:
    """Its revenue counts 3,691 m that no segment is given, so the countries add up to the total the
    filing states for all its segments, and to that exactly. They were kept in no split."""
    out = nu()
    assert split(out, GEO) == NU
    assert {f.reconciled_to for f in out if f.axis == GEO} == {12_083_766}
    assert not [f for f in out if f.parent_member]
    # The total itself is kept as it was, in no split.
    assert unplaced(out, BIZ) == {(ALL_SEGMENTS, "", 12_083_766)}


def test_lines_that_only_come_near_the_segments_total_or_to_a_small_one_are_no_split() -> None:
    for out in (
        nu(segments=12_100_000),  # 0.13% more than the lines come to
        nu(segments=None),  # never stated
        nu(revenue=24_500_000),  # less than half of the company
    ):
        assert split(out, GEO) == {}
        # Kept as the cells they are: "all segments" inside each country.
        assert {f.parent_member: f.value for f in out if f.parent_member} == NU


def test_lines_the_filing_states_plainly_are_not_replaced_by_the_segments_own() -> None:
    out = nu(Brazil=9_000_000, Abroad=1_000_000)
    assert split(out, GEO) == {}
    assert {f.parent_member: f.value for f in out if f.parent_member} == NU
    assert unplaced(out, GEO) == {
        ("nu:BrazilMember", "", 9_000_000),
        ("nu:AbroadMember", "", 1_000_000),
    }


def test_of_two_such_totals_the_fuller_is_split_and_one_country_alone_is_no_split() -> None:
    def of(rows: dict[str, tuple[float, float]]) -> dict[str, float]:
        totals = [sum(r[k] for r in rows.values()) for k in (0, 1)]
        facts = [year(REV, 15_000)]
        for concept, k in ((REV, 0), ("Revenues", 1)):
            facts.append(year(concept, totals[k], {BIZ: ALL_SEGMENTS}))
            facts += [year(concept, r[k], {GEO: m, BIZ: ALL_SEGMENTS}) for m, r in rows.items()]
        roles = [MemberRole(ALL_SEGMENTS, "subtotal")]
        return split(segment_facts_from(instance(facts), WITH_GEO, TWO_CONCEPTS, roles), GEO)

    # Revenue from contracts first, then all of it, and the other way round.
    fuller = {"country:BR": 11_000, "country:MX": 800}
    assert of({"country:BR": (9_000, 11_000), "country:MX": (700, 800)}) == fuller
    assert of({"country:BR": (11_000, 9_000), "country:MX": (800, 700)}) == fuller
    assert of({"country:BR": (9_000, 11_000), "country:MX": (0, 0)}) == {}


def test_products_of_the_reportable_segments_stay_cells_when_other_segments_hold_revenue() -> None:
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                year(REV, 500, {PROD: "x:PartsMember", BIZ: ALL_SEGMENTS}),
                year(REV, 200, {PROD: "x:LabourMember", BIZ: ALL_SEGMENTS}),
            ]
        ),
        AXES,
        CONCEPTS,
        [MemberRole(ALL_SEGMENTS, "subtotal")],
    )
    assert split(out, PROD) == {}
    assert {(f.member_code, f.parent_member) for f in out} == {
        ("x:PartsMember", ALL_SEGMENTS),
        ("x:LabourMember", ALL_SEGMENTS),
    }


def test_a_column_that_misses_the_total_is_not_read_by_leaving_members_out() -> None:
    # Vistra Q2 2020's shape: segment revenue gross of sales to each other, which without ERCOT and
    # MISO comes within half a percent of the company's. Those two are segments, not subtotals.
    members = {"x:RetailMember": 1956, "x:ErcotMember": 1010, "x:PjmMember": 412}
    members |= {"x:NyneMember": 131, "x:MisoMember": 70}
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 2509),
                *(year("Revenues", -1, {CI: ELIM, BIZ: m}) for m in members),
                *(year("Revenues", v, {BIZ: m}) for m, v in members.items()),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, BIZ) == {}


def test_a_column_holding_its_own_subtotal_is_read_without_it() -> None:
    # Becton Dickinson FY2026 (0000010795-26-000039): `NonUsMember` beside the regions inside it.
    regions = {"country:US": 12061, "srt:EuropeMember": 3577, "srt:AsiaMember": 2407}
    regions |= {"bdx:OthersCountryMember": 1412}
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 19457),
                year("Revenues", 0, {CI: ELIM, GEO: "country:US"}),
                year("Revenues", 0, {CI: ELIM, GEO: "us-gaap:NonUsMember"}),
                year("Revenues", 7396, {GEO: "us-gaap:NonUsMember"}),
                *(year("Revenues", v, {GEO: m}) for m, v in regions.items()),
            ]
        ),
        WITH_GEO,
        TWO_CONCEPTS,
    )
    assert split(out, GEO) == regions
    assert ("us-gaap:NonUsMember", "", 7396) in unplaced(out, GEO)


def test_a_split_another_metric_already_had_is_not_replaced_by_the_column() -> None:
    # CBRE Q2 2021: goodwill is stated under older segment names than revenue is, and adds up by
    # itself. Revenue's column, once read, places as many members and must not take its place.
    goodwill = {"cbre:AdvisoryMember": 2541, "cbre:WorkplaceMember": 724, "cbre:InvestMember": 489}
    revenue = {"cbre:AdvisorySegmentMember": 2438, "cbre:WorkplaceSegmentMember": 4908}
    revenue |= {"cbre:InvestSegmentMember": 277}
    end = "2025-12-31"
    out = segment_facts_from(
        instance(
            [
                fact("Goodwill", 3754, instant=end),
                *(fact("Goodwill", v, {BIZ: m}, instant=end) for m, v in goodwill.items()),
                year("Revenues", 7623),
                *(year("Revenues", 0, {CI: ELIM, BIZ: m}) for m in revenue),
                *(year("Revenues", v, {BIZ: m}) for m, v in revenue.items()),
                *(year("OperatingIncomeLoss", 5, {BIZ: m}) for m in revenue),
            ]
        ),
        AXES,
        [*TWO_CONCEPTS, ConceptSpec("goodwill", "Goodwill", 100)],
    )
    placed = {(f.metric_code, f.member_code) for f in out if f.partition_id == 1}
    assert placed == {
        *(("goodwill", m) for m in goodwill),
        *(("revenue", m) for m in revenue),
        # Segment profit reconciles to nothing, and goodwill's split names none of its members.
        *(("operating_income", m) for m in revenue),
    }


def test_a_cell_still_adds_up_to_the_figure_its_parent_was_first_stated_at() -> None:
    # CBRE again: services inside a segment are revenue from contracts, and the segment is now
    # read at its total revenue. They add up to the segment's revenue from contracts.
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 1000),
                year(REV, 500, {BIZ: "x:AdvisoryMember"}),
                year(REV, 300, {BIZ: "x:WorkplaceMember"}),
                year("Revenues", 650, {BIZ: "x:AdvisoryMember"}),
                year("Revenues", 350, {BIZ: "x:WorkplaceMember"}),
                year(REV, 320, {PROD: "x:LeasingMember", BIZ: "x:AdvisoryMember"}),
                year(REV, 180, {PROD: "x:ValuationMember", BIZ: "x:AdvisoryMember"}),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, BIZ) == {"x:AdvisoryMember": 650, "x:WorkplaceMember": 350}
    cells = {
        (f.member_code, f.value, f.reconciled_to)
        for f in out
        if f.parent_member == "x:AdvisoryMember" and f.partition_id == 1
    }
    assert cells == {("x:LeasingMember", 320, 500), ("x:ValuationMember", 180, 500)}


def test_a_figure_the_column_displaces_is_kept_under_its_concept() -> None:
    # MDU FY2021 (0000067716-24-000017): one segment's revenue from contracts (2,000.6) and its
    # total revenue (2,050.2) carry the same qualifiers, and one key holds one of them.
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 3450),
                year(REV, 2000, {CI: OPS, BIZ: "x:ConstructionMember"}),
                year(REV, 900, {CI: OPS, BIZ: "x:ElectricMember"}),
                year("Revenues", 2050, {CI: OPS, BIZ: "x:ConstructionMember"}),
                year("Revenues", 1400, {CI: OPS, BIZ: "x:ElectricMember"}),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, BIZ) == {"x:ConstructionMember": 2050, "x:ElectricMember": 1400}
    under = f"{CI}={OPS};concept={REV}"
    assert unplaced(out, BIZ) == {
        ("x:ConstructionMember", under, 2000),
        ("x:ElectricMember", under, 900),
    }


def test_revenue_keeps_its_own_regions_beside_assets_stated_by_country() -> None:
    # UiPath FY2026 (0001734722-26-000012): revenue by three regions, long-lived assets by more
    # countries. The assets place more members, and their split names none of the regions but one.
    revenue = {"srt:AmericasMember": 799, "us-gaap:EMEAMember": 528, "srt:AsiaPacificMember": 284}
    assets = {"country:US": 50, "country:RO": 20, "country:IN": 15, "country:JP": 10}
    assets |= {"srt:AsiaPacificMember": 5}
    out = segment_facts_from(
        instance(
            [
                year(REV, 1611),
                *(year(REV, v, {GEO: m}) for m, v in revenue.items()),
                fact("LongLivedAssets", 100, instant=YEAR["end"]),
                *(
                    fact("LongLivedAssets", v, {GEO: m}, instant=YEAR["end"])
                    for m, v in assets.items()
                ),
            ]
        ),
        WITH_GEO,
        [*CONCEPTS, ConceptSpec("long_lived_assets", "LongLivedAssets", 100)],
    )
    assert split([f for f in out if f.metric_code == "revenue"], GEO) == revenue
    assert split([f for f in out if f.metric_code == "long_lived_assets"], GEO) == assets


def test_a_finer_split_that_states_nearly_all_of_the_company_is_not_replaced() -> None:
    # Alico FY2025 (0000003545-26-000054): revenue from contracts by fruit reaches 98% of total
    # revenue. Total revenue is stated by two lines, and two lines are no better.
    fruit = {"x:ValenciasMember": 24100, "x:EarlyMember": 15600, "x:RockAndSandMember": 3500}
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 44000),
                year(REV, 43200),
                *(year(REV, v, {PROD: m}) for m, v in fruit.items()),
                year("Revenues", 41300, {PROD: "x:CitrusMember"}),
                year("Revenues", 2700, {PROD: "x:LandMember"}),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, PROD) == fruit


def test_the_company_s_total_is_the_figure_with_no_dimension() -> None:
    # Emerson Q2 2019 (0000032604-19-000027): the eliminations' own total comes first, under the
    # same concept, and was taken for the company's. Three segments, and a subtotal of two.
    lines = {"x:AutomationMember": 3025, "x:ClimateMember": 1199, "x:ToolsMember": 463}
    out = segment_facts_from(
        instance(
            [
                year(REV, -3, {CI: ELIM}),
                *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in lines.items()),
                year(REV, 1662, {CI: OPS, BIZ: "x:ClimateAndToolsMember"}),
                year(REV, 3025, {BIZ: "x:AutomationMember"}),
                year(REV, 1662, {BIZ: "x:ClimateAndToolsMember"}),
                year(REV, 4684),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == lines


def test_cells_take_the_figure_of_their_parent_that_all_of_them_reach() -> None:
    # Brunswick FY2020 (0000014930-22-000041): propulsion is 1,878 m with sales to the group's own
    # boats and 1,615 m without. Its three lines are the first, and two of them come near the
    # second.
    cells = {"x:OutboardMember": 1471, "x:SterndriveMember": 148, "x:RiggingMember": 259}
    out = segment_facts_from(
        instance(
            [
                year(REV, 4348),
                year(REV, 1615, {BIZ: "x:PropulsionMember"}),
                year(REV, 2733, {BIZ: "x:BoatMember"}),
                year(REV, 1878, {CI: OPS, BIZ: "x:PropulsionMember"}),
                *(year(REV, v, {PROD: m, BIZ: "x:PropulsionMember"}) for m, v in cells.items()),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    placed = {f.member_code: f.reconciled_to for f in out if f.parent_member and f.partition_id}
    assert placed == dict.fromkeys(cells, 1878)


def test_a_metric_the_shared_split_names_nothing_of_keeps_its_own() -> None:
    # Chemed Q1 2018 (0001157523-19-001041): a segment's costs by one line, its revenue by others.
    segment = {BIZ: "che:VitasMember"}
    revenue = {"x:RoutineMember": 240, "x:InpatientMember": 60}
    out = segment_facts_from(
        instance(
            [
                year(REV, 300, segment),
                *(year(REV, v, {PROD: m, **segment}) for m, v in revenue.items()),
                year("CostOfRevenue", 9, segment),
                year("CostOfRevenue", 9, {PROD: "x:RoomAndBoardMember", **segment}),
            ]
        ),
        AXES,
        [*CONCEPTS, ConceptSpec("cost_of_revenue", "CostOfRevenue", 100)],
    )
    cells = {(f.metric_code, f.member_code) for f in out if f.parent_member and f.partition_id}
    assert cells == {
        *(("revenue", m) for m in revenue),
        ("cost_of_revenue", "x:RoomAndBoardMember"),
    }


def test_revenue_from_contracts_alone_is_not_the_company() -> None:
    # Oscar Health's shape: 29 m of revenue from contracts, stated before the 11,701 m of revenue.
    # Its two lines add up to their own total, and they are not the company's lines.
    contracts = {"x:AdministrationMember": 20, "x:OtherMember": 9}
    out = segment_facts_from(
        instance(
            [
                year(REV, 29),
                year("Revenues", 11701),
                *(year("Revenues", 0, {CI: ELIM, BIZ: m}) for m in contracts),
                *(year(REV, v, {BIZ: m}) for m, v in contracts.items()),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, BIZ) == {}


def test_a_fuller_column_takes_the_place_of_most_of_the_company() -> None:
    # The first column adds up to 700 of 1,000, its own stated total; the second states it all.
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 1000),
                year(REV, 700),
                year(REV, 500, {BIZ: "x:AMember"}),
                year(REV, 200, {BIZ: "x:BMember"}),
                year("Revenues", 600, {BIZ: "x:AMember"}),
                year("Revenues", 400, {BIZ: "x:BMember"}),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, BIZ) == {"x:AMember": 600, "x:BMember": 400}


def test_of_two_columns_the_one_that_states_more_of_the_company_is_read() -> None:
    # Both follow the eliminations, the fuller one first: 1,000 of total revenue, then 800 of
    # revenue from contracts, which more lines state.
    contracts = {"x:AMember": 500, "x:BMember": 200, "x:CMember": 100}
    total = {"x:AMember": 600, "x:BMember": 400}
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 1000),
                year(REV, 800),
                *(year(REV, -1, {CI: ELIM, BIZ: m}) for m in contracts),
                *(year("Revenues", v, {BIZ: m}) for m, v in total.items()),
                *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in contracts.items()),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, BIZ) == total


def test_of_two_columns_with_one_total_the_one_with_more_lines_is_read() -> None:
    lines = {"x:AMember": 500, "x:BMember": 300, "x:CMember": 200}
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                *(year(REV, -1, {CI: ELIM, BIZ: m}) for m in lines),
                *(year(REV, v, {BIZ: m}) for m, v in lines.items()),
                year(REV, 700, {CI: OPS, BIZ: "x:AMember"}),
                year(REV, 300, {CI: OPS, BIZ: "x:BMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == lines


def test_of_two_equal_columns_the_plain_one_is_read_and_the_qualified_one_kept() -> None:
    lines = {"x:AMember": 600, "x:BMember": 400}
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                *(year(REV, -1, {CI: ELIM, BIZ: m}) for m in lines),
                *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in lines.items()),
                *(year(REV, v, {BIZ: m}) for m, v in lines.items()),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == lines
    assert unplaced(out, BIZ) == {
        *((m, f"{CI}={ELIM}", -1) for m in lines),
        *((m, f"{CI}={OPS}", v) for m, v in lines.items()),
    }


def test_one_line_that_states_the_company_is_not_a_column() -> None:
    # "All operations" at 1,000 of 1,000 says nothing the total does not.
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                year(REV, -50, {CI: ELIM, BIZ: "x:AMember"}),
                year(REV, -20, {CI: ELIM, BIZ: "x:AllOperationsMember"}),
                year(REV, 1000, {CI: OPS, BIZ: "x:AllOperationsMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == {}


def test_a_line_the_column_does_not_state_is_kept_under_its_qualifiers() -> None:
    # An eliminations-only line: it takes no part, and must not read as that line's revenue.
    lines = {"x:AMember": 600, "x:BMember": 400}
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                year(REV, -7, {CI: ELIM, BIZ: "x:CorporateMember"}),
                *(year(REV, -1, {CI: ELIM, BIZ: m}) for m in lines),
                *(year(REV, v, {BIZ: m}) for m, v in lines.items()),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == lines
    assert ("x:CorporateMember", f"{CI}={ELIM}", -7) in unplaced(out, BIZ)


def test_a_concentration_note_is_not_a_column_of_the_segment_table() -> None:
    # Two customers that happen to add up to the company, under a benchmark that yields.
    risk = "us-gaap:ConcentrationRiskByBenchmarkAxis"
    axes = [*AXES, AxisSpec(risk, "qualifier", -10)]
    note = {risk: "us-gaap:SalesRevenueNetMember"}
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                year(REV, -5, {CI: ELIM, BIZ: "x:AMember"}),
                year(REV, -3, {CI: ELIM, BIZ: "x:BMember"}),
                year(REV, 600, {**note, BIZ: "x:CustomerOneMember"}),
                year(REV, 400, {**note, BIZ: "x:CustomerTwoMember"}),
            ]
        ),
        axes,
        CONCEPTS,
    )
    assert split(out, BIZ) == {}


def test_a_cell_of_the_subtotal_under_an_unknown_dimension_is_not_read_as_a_line() -> None:
    # The same two products under a scenario this reader does not know: a forecast, say.
    scenario = {"srt:StatementScenarioAxis": "x:ForecastMember"}
    out = segment_facts_from(
        instance(
            [
                year(REV, 1000),
                year(REV, 600, {PROD: "x:OneMember", BIZ: ALL_SEGMENTS, **scenario}),
                year(REV, 400, {PROD: "x:TwoMember", BIZ: ALL_SEGMENTS, **scenario}),
            ]
        ),
        AXES,
        CONCEPTS,
        [MemberRole(ALL_SEGMENTS, "subtotal")],
    )
    assert split(out, PROD) == {}


def test_a_metric_that_follows_another_s_split_still_does_when_revenue_places_more_lines() -> None:
    # Depreciation adds up over three segments and profit follows it, as profit adds up to nothing.
    # Revenue's column names four other lines and is placed by its own split alone.
    segments_of = {"x:AMember": 50, "x:BMember": 30, "x:CMember": 20}
    lines = {"x:OneMember": 400, "x:TwoMember": 300, "x:ThreeMember": 200, "x:FourMember": 100}
    out = segment_facts_from(
        instance(
            [
                year("Depreciation", 100),
                *(year("Depreciation", v, {BIZ: m}) for m, v in segments_of.items()),
                *(year("OperatingIncomeLoss", 7, {BIZ: m}) for m in segments_of),
                year(REV, 1000),
                *(year(REV, -1, {CI: ELIM, BIZ: m}) for m in lines),
                *(year(REV, v, {BIZ: m}) for m, v in lines.items()),
            ]
        ),
        AXES,
        [*CONCEPTS, ConceptSpec("depreciation", "Depreciation", 100)],
    )
    placed = {(f.metric_code, f.member_code) for f in out if f.partition_id == 1}
    assert placed == {
        *(("depreciation", m) for m in segments_of),
        *(("operating_income", m) for m in segments_of),
        *(("revenue", m) for m in lines),
    }


def _cells(parent: list[float], cells: dict[str, float]) -> dict[str, float | None]:
    """The figure of their parent that each placed cell adds up to; `parent` in document order."""
    kinds = [{}, {CI: OPS}, {CI: ELIM}]
    out = segment_facts_from(
        instance(
            [
                year(REV, 5000),
                *(
                    year(REV, v, {**k, BIZ: "x:PMember"})
                    for v, k in zip(parent, kinds, strict=False)
                ),
                year(REV, 5000 - parent[0], {BIZ: "x:QMember"}),
                *(year(REV, v, {PROD: m, BIZ: "x:PMember"}) for m, v in cells.items()),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    return {f.member_code: f.reconciled_to for f in out if f.parent_member and f.partition_id}


def test_cells_take_another_figure_of_their_parent_only_where_the_first_reaches_none() -> None:
    # Two of three cells state the parent's second figure exactly, and none comes near the first.
    cells = {"x:OneMember": 700.0, "x:TwoMember": 200.0, "x:NestedMember": 150.0}
    assert _cells([1300, 900], cells) == {"x:OneMember": 900, "x:TwoMember": 900}
    # Here two come within 0.3% of the first, which keeps them: 150 is an accident.
    assert _cells([903, 150], cells) == {"x:OneMember": 903, "x:TwoMember": 903}


def test_of_two_totals_a_part_of_the_lines_reaches_the_one_more_of_them_state_is_read() -> None:
    # GE FY2019 (0000040545-22-000008): twelve products that make up its segments, "products" and
    # "services" beside them, and a company total that ten of the lines plus "products" come within
    # 0.05% of.
    lines = {"x:EnginesMember": 24769, "x:SystemsMember": 14648, "x:GasMember": 13122}
    lines |= {"x:WindMember": 10421, "x:MilitaryMember": 4389, "x:SteamMember": 4021}
    lines |= {"x:GridMember": 4016, "x:AviationMember": 3718, "x:BioMember": 3289}
    lines |= {"x:DiagnosticsMember": 2005, "x:OtherPowerMember": 1482, "x:HydroMember": 900}
    goods = {"us-gaap:ProductMember": 42811, "us-gaap:ServiceMember": 44608}
    out = segment_facts_from(
        instance(
            [
                year("Revenues", 86778, {CI: OPS}),
                year("Revenues", 90221),
                *(year(REV, v, {PROD: m}) for m, v in goods.items()),
                *(year("Revenues", v, {CI: OPS, PROD: m}) for m, v in lines.items()),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert split(out, PROD) == lines
    assert {f.reconciled_to for f in out if f.partition_id == 1} == {86778}


def test_a_total_taken_by_subtraction_does_not_hide_the_company_s() -> None:
    # Emerson again: beside the eliminations' total the filing states its regions' (4,687 m), and
    # the company's figure less both is nothing. Its segments carry the segments' qualifier.
    lines = {"x:AutomationMember": 3025, "x:ClimateMember": 1199, "x:ToolsMember": 463}
    out = segment_facts_from(
        instance(
            [
                year(REV, -3, {CI: ELIM}),
                *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in lines.items()),
                year(REV, 1662, {CI: OPS, BIZ: "x:ClimateAndToolsMember"}),
                year(REV, 4687, {CI: "srt:ReportableGeographicalComponentsMember"}),
                year(REV, 4684),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert split(out, BIZ) == lines


ASSETS = ConceptSpec("total_assets", "Assets", 100)


def assets(value: float, dims: dict[str, str] | None = None) -> dict[str, Any]:
    return fact("Assets", value, dims, instant=YEAR["end"])


def test_a_revenue_split_newly_read_moves_no_metric_that_has_one() -> None:
    # The eliminations' total is filed first, so revenue is newly read against the company's. It
    # places four lines; assets add up over three others, and profit follows assets as before.
    segments_of = {"x:AMember": 50, "x:BMember": 30, "x:CMember": 20}
    lines = {"x:OneMember": 400, "x:TwoMember": 300, "x:ThreeMember": 200, "x:FourMember": 100}
    out = segment_facts_from(
        instance(
            [
                assets(100),
                *(assets(v, {BIZ: m}) for m, v in segments_of.items()),
                *(year("OperatingIncomeLoss", 7, {BIZ: m}) for m in segments_of),
                year(REV, -3, {CI: ELIM}),
                year(REV, 1000),
                *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in lines.items()),
            ]
        ),
        AXES,
        [*CONCEPTS, ASSETS],
    )
    placed = {(f.metric_code, f.member_code) for f in out if f.partition_id == 1}
    assert placed == {
        *(("total_assets", m) for m in segments_of),
        *(("operating_income", m) for m in segments_of),
        *(("revenue", m) for m in lines),
    }


def test_a_metric_with_no_split_follows_the_revenue_split_newly_read() -> None:
    lines = {"x:OneMember": 600, "x:TwoMember": 400}
    out = segment_facts_from(
        instance(
            [
                year(REV, -3, {CI: ELIM}),
                year(REV, 1000),
                *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in lines.items()),
                *(year("OperatingIncomeLoss", 7, {BIZ: m}) for m in lines),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    placed = {(f.metric_code, f.member_code) for f in out if f.partition_id == 1}
    assert placed == {(metric, m) for metric in ("revenue", "operating_income") for m in lines}


def test_a_total_well_below_one_of_the_lines_is_not_the_company_s() -> None:
    # KeyCorp FY2018 (0000091576-20-000007): revenue by segment, and no total for it but its
    # revenue from contracts, which two older segment names make up exactly.
    segments_of = {"key:ConsumerMember": 3221, "key:CommercialMember": 2985}
    contracts = {"key:CommunityMember": 763, "key:CorporateMember": 553}
    split_of_assets = [assets(100), *(assets(50, {BIZ: m}) for m in segments_of)]
    out = segment_facts_from(
        instance(
            [
                *split_of_assets,
                year(REV, 1316),
                *(year("Revenues", v, {BIZ: m}) for m, v in segments_of.items()),
                *(year(REV, v, {BIZ: m}) for m, v in contracts.items()),
            ]
        ),
        AXES,
        [*TWO_CONCEPTS, ASSETS],
    )
    assert split([f for f in out if f.metric_code == "revenue"], BIZ) == segments_of
    # Nor does a second column of the same two segments take the place of their revenue.
    out = segment_facts_from(
        instance(
            [
                *split_of_assets,
                year(REV, 1316),
                *(year("Revenues", v, {BIZ: m}) for m, v in segments_of.items()),
                year(REV, 763, {BIZ: "key:ConsumerMember"}),
                year(REV, 553, {BIZ: "key:CommercialMember"}),
            ]
        ),
        AXES,
        [*TWO_CONCEPTS, ASSETS],
    )
    assert split([f for f in out if f.metric_code == "revenue"], BIZ) == segments_of


def test_a_part_that_only_comes_near_does_not_replace_the_shared_split() -> None:
    # Assets give the four segments, whose revenue is 3% over the company's before eliminations.
    # Three of them and a line of 55 come within half a percent, and are nobody's split.
    segments_of = {"x:AMember": 500, "x:BMember": 300, "x:CMember": 150, "x:DMember": 80}
    out = segment_facts_from(
        instance(
            [
                assets(100),
                *(assets(25, {BIZ: m}) for m in segments_of),
                year(REV, 1000),
                *(year(REV, v, {BIZ: m}) for m, v in segments_of.items()),
                year(REV, 55, {BIZ: "x:ServicesToOthersMember"}),
            ]
        ),
        AXES,
        [*CONCEPTS, ASSETS],
    )
    assert split([f for f in out if f.metric_code == "revenue"], BIZ) == segments_of


def test_a_shared_split_that_misses_most_of_the_company_gives_way_to_one_that_comes_near() -> None:
    # AIG FY2016 (0000005272-19-000023): the shared split names two of its lines, 15% of revenue.
    # Three lines come within 0.4% of it.
    lines = {"aig:LifeMember": 13778, "aig:GeneralMember": 33140, "aig:LegacyMember": 5250}
    out = segment_facts_from(
        instance(
            [
                assets(100),
                assets(60, {BIZ: "aig:CorporateMember"}),
                assets(40, {BIZ: "aig:LegacyMember"}),
                year(REV, -3, {CI: ELIM}),
                year(REV, 52367),
                *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in lines.items()),
                year(REV, 2517, {CI: OPS, BIZ: "aig:CorporateMember"}),
            ]
        ),
        AXES,
        [*CONCEPTS, ASSETS],
    )
    assert split([f for f in out if f.metric_code == "revenue"], BIZ) == lines


def test_the_fallback_gives_revenue_its_split_and_moves_no_other_metric() -> None:
    # Universal Corporation FY2023 (0000102037-23-000025): long-lived assets are complete in four
    # countries, and its sales of goods, a fallback concept, in five.
    held = {"country:US": 266, "country:BR": 135, "country:MZ": 44, "x:OtherMember": 149}
    sales = {"country:US": 500, "country:BE": 400, "country:PL": 300, "country:DE": 200}
    sales |= {"x:OtherMember": 1203}
    goods = "RevenueFromSaleOfGoods"
    document = instance(
        [
            assets(594),
            *(assets(v, {GEO: m}) for m, v in held.items()),
            year(goods, 2603),
            *(year(goods, v, {GEO: m}) for m, v in sales.items()),
        ]
    )
    vocabulary = Vocabulary(
        tuple(WITH_GEO), (*CONCEPTS, ASSETS), (), 21, (ConceptSpec("revenue", goods, 57),)
    )
    out = segment_facts(document, vocabulary)
    assert split([f for f in out if f.metric_code == "revenue"], GEO) == sales
    assert split([f for f in out if f.metric_code == "total_assets"], GEO) == held


def test_a_fallback_split_that_states_a_small_part_of_the_company_is_refused() -> None:
    # Nomura FY2024 (0001193125-26-277134, JPY bn): its regions add up to its revenue net of
    # interest, 38% of its revenue. First Citizens' rail lease income by segment is 11% of the bank.
    net = "RevenuesNetOfInterestExpense"
    vocabulary = Vocabulary(
        tuple(WITH_GEO), tuple(CONCEPTS), (), 21, (ConceptSpec("revenue", net, 57),)
    )

    def placed(company: float, regions: dict[str, float]) -> dict[str, float]:
        rows = [year(net, v, {GEO: m}) for m, v in regions.items()]
        # The segments' own total, before eliminations, is not the company's revenue.
        rows.append(year(REV, company * 3, {CI: OPS}))
        document = instance([year(REV, company), year(net, sum(regions.values())), *rows])
        return split(segment_facts(document, vocabulary), GEO)

    nomura: dict[str, float] = {
        "srt:AmericasMember": 453,
        "srt:EuropeMember": 269,
        "country:JP": 840,
    }
    assert placed(4157, nomura) == nomura
    assert placed(9541, {"country:US": 960, "country:CA": 90}) == {}
    # Kimco FY2026 Q3 (0001193125-26-437341): one line, and one that states nothing, are no split.
    assert placed(546, {"country:US": 540}) == {}
    assert placed(546, {"country:US": 540, "country:CA": 0}) == {}


def test_the_figures_of_a_refused_fallback_are_kept_unplaced() -> None:
    # NextEra FY2024 (0000753308-25-000011, USD m): one of its two segments is on the axis, and
    # nothing else says what it sold.
    sales = "RegulatedAndUnregulatedOperatingRevenue"
    vocabulary = Vocabulary(
        tuple(AXES), tuple(CONCEPTS), (), 21, (ConceptSpec("revenue", sales, 58),)
    )
    profit = {"nee:NEERSegmentMember": 2299, "nee:FPLMember": 4543}
    document = instance(
        [
            year(sales, 24753),
            year(sales, 7542, {BIZ: "nee:NEERSegmentMember"}),
            # Read without the fallback too, and kept once: two rows of one key fail the upsert.
            year(REV, 31, {BIZ: "nee:CorporateMember"}),
            year("OperatingIncomeLoss", 6842),
            *(year("OperatingIncomeLoss", v, {BIZ: m}) for m, v in profit.items()),
        ]
    )
    out = segment_facts(document, vocabulary)
    kept = [f for f in out if f.metric_code == "revenue"]
    assert [(f.member_code, f.value, f.partition_id, f.reconciled_to) for f in kept] == [
        ("nee:CorporateMember", 31, 0, None),
        ("nee:NEERSegmentMember", 7542, 0, None),
    ]
    assert split([f for f in out if f.metric_code == "operating_income"], BIZ) == profit


def test_a_fallback_split_is_measured_by_its_lines_not_by_the_total_it_was_given() -> None:
    # Aegon FY2024 (0001193125-25-037543, EUR m): premiums add up over its regions, and its
    # insurance revenue, which has two of them, was placed against the whole of 4,923 m.
    premiums = {"x:AmericasMember": 60, "x:CentralMember": 25, "x:EasternMember": 15}
    fallback = ConceptSpec("revenue", "InsuranceRevenue", 55)
    held = ConceptSpec("cost_of_revenue", "Premiums", 100)  # any metric but revenue
    vocabulary = Vocabulary(tuple(WITH_GEO), (*CONCEPTS, held), (), 21, (fallback,))
    document = instance(
        [
            year("Premiums", 100),
            *(year("Premiums", v, {GEO: m}) for m, v in premiums.items()),
            year(REV, 4923),
            year("InsuranceRevenue", 4923),
            year("InsuranceRevenue", 23, {GEO: "x:CentralMember"}),
            year("InsuranceRevenue", 8, {GEO: "x:EasternMember"}),
        ]
    )
    out = segment_facts(document, vocabulary)
    assert split([f for f in out if f.metric_code == "revenue"], GEO) == {}
    assert split([f for f in out if f.metric_code == "cost_of_revenue"], GEO) == premiums


def test_a_metric_whose_split_misses_a_figure_takes_the_company_s_column() -> None:
    # CNH FY2023 (0001628280-25-009007): goodwill is complete under older segment names, and cost
    # of sales shares only one of them with it. Revenue is newly read, under the names cost uses.
    older = {
        "x:AgriculturalEquipment": 3426,
        "x:ConstructionEquipment": 47,
        "x:FinancialMember": 141,
    }
    lines = {"x:AgricultureMember": 18148, "x:ConstructionMember": 3932, "x:FinancialMember": 2607}
    cost = {"x:AgricultureMember": 13521, "x:ConstructionMember": 3317, "x:FinancialMember": 0}
    document = instance(
        [
            fact("Goodwill", 3614, instant=YEAR["end"]),
            *(fact("Goodwill", v, {BIZ: m}, instant=YEAR["end"]) for m, v in older.items()),
            year(REV, -3, {CI: ELIM}),
            year(REV, 24687),
            *(year(REV, v, {CI: OPS, BIZ: m}) for m, v in lines.items()),
            *(year("CostOfRevenue", v, {BIZ: m}) for m, v in cost.items()),
        ]
    )
    concepts = [
        *CONCEPTS,
        ConceptSpec("goodwill", "Goodwill", 100),
        ConceptSpec("cost_of_revenue", "CostOfRevenue", 100),
    ]
    out = segment_facts_from(document, AXES, concepts)
    for metric, expected in (("goodwill", older), ("revenue", lines), ("cost_of_revenue", cost)):
        assert split([f for f in out if f.metric_code == metric], BIZ) == expected, metric


def test_a_second_concept_s_figure_for_one_line_is_kept_beside_the_first() -> None:
    # Tanger FY2025 (0001628280-26-012252): its one segment's total revenue and its lease income.
    # Revenue has one row a line, so the figure filed second was dropped.
    segment = {BIZ: "skt:TangerSingleReportingSegmentMember"}
    out = segment_facts_from(
        instance(
            [
                year(REV, 547, segment),
                year("Revenues", 571.79, segment),
                # The same figure at other decimals is one figure.
                year("Revenues", 547.2, {BIZ: "x:OtherMember"}),
                year(REV, 547, {BIZ: "x:OtherMember"}),
            ]
        ),
        AXES,
        TWO_CONCEPTS,
    )
    assert unplaced(out, BIZ) == {
        ("skt:TangerSingleReportingSegmentMember", "", 547),
        ("skt:TangerSingleReportingSegmentMember", "concept=Revenues", 571.79),
        ("x:OtherMember", "", 547.2),
    }
