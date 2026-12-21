"""Every dimensioned figure of a segment metric is kept, and only a split's figures are placed.

The user's rule (2026-12-06): a rule may decide the split; it never decides what is kept. So the
parser keeps a figure it cannot place (an unknown axis, a pinned qualifier on another member, three
segment axes, no segment axis at all, a second column for a member), at partition 0 and with its
other dimensions in `qualifiers`, and the split it places is exactly what it placed before.

Each fixture makes the candidate rules disagree: the figure would change the split if it took part,
or be lost if it were dropped. The one-kind preference is tested on Santander's real FY2025
figures, where the business lines reconcile exactly and the mixture the search finds does not.
"""

from __future__ import annotations

from typing import Any

from muffin_ingest.facets import segments
from muffin_ingest.facets.segments import (
    AxisSpec,
    ConceptSpec,
    SegmentFact,
    Vocabulary,
    assign_partitions,
    segment_facts_from,
)

from .test_segments import AXES, BIZ, CONCEPTS, PROD, Q_END, REV, YEAR, fact, instance

CI = "srt:ConsolidationItemsAxis"
OPS = "us-gaap:OperatingSegmentsMember"
ELIM = "us-gaap:IntersegmentEliminationMember"
GEO = "srt:StatementGeographicalAxis"
CUSTOMERS = "srt:MajorCustomersAxis"


def placed(out: list[SegmentFact]) -> dict[str, float]:
    return {f.member_code: f.value for f in out if f.partition_id == 1}


def kept(out: list[SegmentFact]) -> set[tuple[Any, ...]]:
    return {
        (f.axis, f.member_code, f.parent_member, f.qualifiers, f.value)
        for f in out
        if f.partition_id == 0
    }


# ── Santander FY2025, its real figures (20-F 0000891478-26-000030, EUR m) ───────────────────────

SEGMENTS = "ifrs-full:SegmentsAxis"
ITEMS = "san:SegmentItemsAxis"
UNDERLYING = "san:UnderlyingProfitItemsMember"
SAN_AXES = [AxisSpec(SEGMENTS, "business", 90), AxisSpec(ITEMS, "qualifier", 0, UNDERLYING)]
GROSS = [ConceptSpec("total_income", "GrossProfit", 61)]
BUSINESS = {
    "san:RetailAndCommercialBankingMember": 31216,
    "san:DigitalConsumerBankMember": 13015,
    "san:CorporateAndInvestmentBankingSegmentMember": 8488,
    "san:PaymentsSegmentMember": 6013,
    "san:WealthManagementAndInsuranceSegmentMember": 4239,
    "san:CorporateCenterMember": -581,
}
COUNTRIES = {
    "country:BR": 12602,
    "country:ES": 11990,
    "country:US": 7929,
    "country:MX": 6305,
    "country:GB": 5280,
    "country:PL": 3724,
    "country:CL": 2714,
    "country:AR": 2235,
    "country:PT": 1959,
}
UNITS = {"san:DigitalConsumerBankEuropeMember": 5925, "san:RestOfTheGroupMember": 2308}


def santander() -> str:
    on = {ITEMS: UNDERLYING}
    return instance(
        [
            fact("GrossProfit", 58670, **YEAR),
            fact("GrossProfit", 62390, on, **YEAR),
            fact("GrossProfit", 3720, {ITEMS: "san:AdjustmentDueToPolandDisposalMember"}, **YEAR),
            *(
                fact("GrossProfit", v, {SEGMENTS: m, **on}, **YEAR)
                for m, v in {**BUSINESS, **COUNTRIES, **UNITS}.items()
            ),
        ]
    )


def test_a_split_mixing_countries_with_business_lines_gives_way_to_the_lines_that_reconcile() -> (
    None
):
    members = [*BUSINESS.items(), *COUNTRIES.items(), *UNITS.items()]
    # THE RULES DISAGREE: without the preference, the largest subset within tolerance mixes
    # countries into the business lines and is not what the filing states.
    search = assign_partitions(members, 62390)
    first = {m for m, p in search.items() if p == 1}
    assert first & set(COUNTRIES) and first & set(BUSINESS) and first != set(BUSINESS)

    out = segment_facts_from(santander(), SAN_AXES, GROSS)
    assert placed(out) == BUSINESS, "the six lines sum to the 62,390 m stated, exactly"
    assert all(f.reconciled_to == 62390 for f in out if f.partition_id == 1)
    # The countries are KEPT beside the split, never placed, never lost.
    assert {f.member_code for f in out if f.partition_id == 0} >= set(COUNTRIES) | set(UNITS)
    # The adjustment carries a member the pin refuses: kept on its own axis, unqualified.
    assert (ITEMS, "san:AdjustmentDueToPolandDisposalMember", None, "", 3720) in kept(out)


def test_a_country_split_replaces_a_mixture_when_only_the_countries_state_the_total() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000_000),
                fact(REV, 700_000, {BIZ: "country:US"}),
                fact(REV, 300_000, {BIZ: "country:GB"}),
                fact(REV, 450_000, {BIZ: "x:AMember"}),
                fact(REV, 253_000, {BIZ: "x:BMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    # {GB, A, B} is the larger subset and 0.3% off; the countries alone state 1,000 exactly.
    assert placed(out) == {"country:US": 700_000, "country:GB": 300_000}


def test_an_exact_mixture_is_the_filer_s_own_split_and_stands() -> None:
    # Grainger Q2 2018, its real figures (USD m): the reportable segments are U.S., Canada and
    # Other businesses, and the filing also tags their "U.S. and Canada" subtotal on the same axis.
    # The business-line subset {U.S. and Canada, Other} also states the total exactly.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 2974),
                fact(REV, 2175, {BIZ: "country:US"}),
                fact(REV, 177, {BIZ: "country:CA"}),
                fact(REV, 622, {BIZ: "gww:OtherBusinessesMember"}),
                fact(REV, 2352, {BIZ: "gww:UnitedStatesAndCanadaSegmentsMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert placed(out) == {"country:US": 2175, "country:CA": 177, "gww:OtherBusinessesMember": 622}


def test_business_lines_come_first_when_both_kinds_state_the_total() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000_000),
                fact(REV, 450_000, {BIZ: "country:US"}),
                fact(REV, 300_000, {BIZ: "country:GB"}),
                fact(REV, 250_000, {BIZ: "country:FR"}),
                fact(REV, 700_000, {BIZ: "x:AMember"}),
                fact(REV, 300_000, {BIZ: "x:BMember"}),
                fact(REV, 254_000, {BIZ: "x:CMember"}),
                fact(REV, 148_000, {BIZ: "x:DMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    # {GB, FR, B, D} is the largest subset, mixed and 0.2% off. The countries state the total
    # exactly in three members and the lines in two: the lines, which the axis is for, win.
    assert placed(out) == {"x:AMember": 700_000, "x:BMember": 300_000}


def test_a_one_kind_subset_within_tolerance_but_not_exact_replaces_nothing() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000_000),
                fact(REV, 500_000, {BIZ: "country:US"}),
                fact(REV, 300_000, {BIZ: "x:AMember"}),
                fact(REV, 203_000, {BIZ: "x:BMember"}),
                fact(REV, 699_000, {BIZ: "x:CMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    # {US, A, B} is 0.3% off and mixed; {A, C} is 0.1% off and of one kind, but not exact.
    assert placed(out) == {"country:US": 500_000, "x:AMember": 300_000, "x:BMember": 203_000}


def on_business_axis(dims: dict[str, str]) -> dict[str, str]:
    """The same members, filed on the business axis instead."""
    [member] = dims.values() if dims else [None]
    return {BIZ: member} if member else {}


def test_a_resolved_place_counts_as_a_place_and_a_geography_axis_is_left_alone() -> None:
    facts = [
        fact(REV, 1_000_000),
        fact(REV, 500_000, {GEO: "country:US"}),
        fact(REV, 300_000, {GEO: "x:EuropeMember"}),
        fact(REV, 203_000, {GEO: "x:AsiaMember"}),
        fact(REV, 500_000, {GEO: "us-gaap:NonUsMember"}),
    ]
    axes = [*AXES, AxisSpec(GEO, "geography", 80)]
    # ON A GEOGRAPHY AXIS EVERY MEMBER IS A PLACE, resolved or not: the regional split stands.
    out = segment_facts_from(instance(facts), axes, CONCEPTS, geography={"us-gaap:NonUsMember"})
    regions = {"country:US": 500_000, "x:EuropeMember": 300_000, "x:AsiaMember": 203_000}
    assert placed(out) == regions
    # On a business axis the same members DO mix two kinds, the mixture misses by 0.3%, and the
    # resolved places state the total exactly.
    business = [{**f, "dims": on_business_axis(f["dims"])} for f in facts]
    out = segment_facts_from(instance(business), AXES, CONCEPTS, geography={"us-gaap:NonUsMember"})
    assert placed(out) == {"country:US": 500_000, "us-gaap:NonUsMember": 500_000}


# ── What the parser used to drop ────────────────────────────────────────────────────────────────


def test_a_second_column_for_a_member_is_kept_under_its_own_qualifiers() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 150),
                fact(REV, 100, {BIZ: "x:XMember", CI: OPS}),
                fact(REV, 50, {BIZ: "x:YMember", CI: OPS}),
                # The intersegment column: a different figure, same member.
                fact(REV, -10, {BIZ: "x:XMember", CI: ELIM}),
                # The same figure again (another `decimals`): one figure, kept once.
                fact(REV, 100, {BIZ: "x:XMember", CI: OPS}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert placed(out) == {"x:XMember": 100, "x:YMember": 50}
    assert kept(out) == {(BIZ, "x:XMember", None, f"{CI}={ELIM}", -10)}
    assert len(out) == 3


BENCH = "us-gaap:ConcentrationRiskByBenchmarkAxis"
CONTRACTS = "us-gaap:RevenueFromContractWithCustomerMember"


def test_a_plain_figure_takes_the_split_before_a_qualified_one_stated_first() -> None:
    """Markel's Q2-2018 10-Q states each segment's revenue plainly and again under an open
    concentration benchmark (revenue from contracts with customers), the qualified one FIRST. Each
    set reconciles to its own total, so only the rule decides: first in document order placed the
    benchmark figures and dropped the plain ones outright."""
    axes = [*AXES, AxisSpec(BENCH, "qualifier", -1)]
    out = segment_facts_from(
        instance(
            [
                fact(REV, 628_193),
                fact(REV, 581_432, {BENCH: CONTRACTS}),
                fact(REV, 555_042, {BIZ: "mkl:MarkelVenturesMember", BENCH: CONTRACTS}),
                fact(REV, 26_390, {BIZ: "us-gaap:AllOtherSegmentsMember", BENCH: CONTRACTS}),
                fact(REV, 578_756, {BIZ: "mkl:MarkelVenturesMember"}),
                fact(REV, 49_437, {BIZ: "us-gaap:AllOtherSegmentsMember"}),
            ]
        ),
        axes,
        CONCEPTS,
    )
    assert placed(out) == {
        "mkl:MarkelVenturesMember": 578_756,
        "us-gaap:AllOtherSegmentsMember": 49_437,
    }
    assert {
        (BIZ, "mkl:MarkelVenturesMember", None, f"{BENCH}={CONTRACTS}", 555_042),
        (BIZ, "us-gaap:AllOtherSegmentsMember", None, f"{BENCH}={CONTRACTS}", 26_390),
    } <= kept(out)
    # A yielding figure with no plain twin, on an axis with plain figures, takes no part: Markel
    # FY2024's `mkl:OtherMember` stated only under the benchmark.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000),
                fact(REV, 700, {BIZ: "mkl:InsuranceMember"}),
                fact(REV, 300, {BIZ: "mkl:MarkelVenturesMember"}),
                fact(REV, 107, {BIZ: "mkl:OtherMember", BENCH: CONTRACTS}),
                fact(REV, 193, {BIZ: "mkl:InvestingMember"}),
            ]
        ),
        axes,
        CONCEPTS,
    )
    assert placed(out) == {"mkl:InsuranceMember": 700, "mkl:MarkelVenturesMember": 300}
    assert (BIZ, "mkl:OtherMember", None, f"{BENCH}={CONTRACTS}", 107) in kept(out)
    # A cross-tab stated only under the benchmark is summed back by parent BEFORE that rule, or the
    # parent it adds up to looks unstated: Markel FY2024's product lines inside `mkl:OtherMember`
    # (97m + 10m) became a synthetic Other of 107m, and the split {MarkelVentures, Investing,
    # Other} won over Insurance and Reinsurance.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000),
                fact(REV, 700, {BIZ: "mkl:InsuranceMember"}),
                fact(REV, 300, {BIZ: "mkl:MarkelVenturesMember"}),
                fact(REV, 593, {BIZ: "mkl:InvestingMember"}),
                fact(REV, 107, {BIZ: "mkl:OtherMember", BENCH: CONTRACTS}),
                fact(
                    REV,
                    97,
                    {PROD: "mkl:ManagementFeesMember", BIZ: "mkl:OtherMember", BENCH: CONTRACTS},
                ),
                fact(
                    REV, 10, {PROD: "mkl:ServicesMember", BIZ: "mkl:OtherMember", BENCH: CONTRACTS}
                ),
            ]
        ),
        axes,
        CONCEPTS,
    )
    assert {f.member_code: f.value for f in out if f.axis == BIZ and f.partition_id} == {
        "mkl:InsuranceMember": 700,
        "mkl:MarkelVenturesMember": 300,
    }
    assert not any(
        f.axis == BIZ and f.member_code == "mkl:OtherMember" and not f.qualifiers for f in out
    )
    # Where an axis and period carry only yielding figures, they are the split (MSC's countries).
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000),
                fact(REV, 950, {GEO: "country:US", BENCH: CONTRACTS}),
                fact(REV, 50, {GEO: "country:CA", BENCH: CONTRACTS}),
            ]
        ),
        [*axes, AxisSpec(GEO, "geography", 50)],
        CONCEPTS,
    )
    assert placed(out) == {"country:US": 950, "country:CA": 50}
    # A split of yielding figures places only itself: Rayonier AM's concentration countries (five,
    # revenue) once set the axis's split, and its long-lived assets (Canada, France and the US,
    # reconciling on their own) kept the US alone.
    lla = "NoncurrentAssets"
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000),
                *(
                    fact(REV, v, {GEO: m, BENCH: CONTRACTS})
                    for m, v in (
                        ("country:US", 500),
                        ("country:CN", 200),
                        ("country:JP", 150),
                        ("country:KR", 100),
                        ("x:OtherMember", 50),
                    )
                ),
                fact(lla, 1_907, instant=Q_END),
                fact(lla, 906, {GEO: "country:CA"}, instant=Q_END),
                fact(lla, 209, {GEO: "country:FR"}, instant=Q_END),
                fact(lla, 792, {GEO: "country:US"}, instant=Q_END),
            ]
        ),
        [*axes, AxisSpec(GEO, "geography", 50)],
        [*CONCEPTS, ConceptSpec("long_lived_assets", lla, 100)],
    )
    assert {
        f.member_code for f in out if f.metric_code == "long_lived_assets" and f.partition_id
    } == {
        "country:CA",
        "country:FR",
        "country:US",
    }
    assert len([f for f in out if f.metric_code == "revenue" and f.partition_id]) == 5
    # A figure under a qualifier that does not yield is still plain: Trimble's regions are stated
    # under `ConsolidationItemsAxis` (3,132m gross, against 3,108m consolidated), and a
    # concentration country beside them broke the split until it was set aside.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 3_108),
                fact(REV, 3_132, {CI: OPS}),
                *(
                    fact(REV, v, {GEO: m, CI: OPS})
                    for m, v in (
                        ("srt:NorthAmericaMember", 1_670),
                        ("srt:EuropeMember", 873),
                        ("srt:AsiaPacificMember", 419),
                        ("x:RestOfWorldMember", 170),
                    )
                ),
                fact(REV, 2, {GEO: "x:OtherThanUsMember", BENCH: CONTRACTS}),
            ]
        ),
        [*axes, AxisSpec(GEO, "geography", 50)],
        CONCEPTS,
    )
    assert {f.member_code: f.value for f in out if f.axis == GEO and f.partition_id} == {
        "srt:NorthAmericaMember": 1_670,
        "srt:EuropeMember": 873,
        "srt:AsiaPacificMember": 419,
        "x:RestOfWorldMember": 170,
    }
    # Where only yielding figures fill an axis and they do not add up, they stay unplaced and keep
    # their qualifiers: Diodes' two largest customers, under the benchmark on its product axis.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000),
                fact(REV, 443, {PROD: "diod:CustomerOneMember", BENCH: CONTRACTS}),
                fact(REV, 446, {PROD: "diod:CustomerTwoMember", BENCH: CONTRACTS}),
            ]
        ),
        axes,
        CONCEPTS,
    )
    assert {(f.member_code, f.partition_id, f.qualifiers) for f in out if f.axis == PROD} == {
        ("diod:CustomerOneMember", 0, f"{BENCH}={CONTRACTS}"),
        ("diod:CustomerTwoMember", 0, f"{BENCH}={CONTRACTS}"),
    }
    # A cell sums back to its parent only with cells of its own kind: PTC states Emflaza's US
    # revenue plainly inside `country:US` and a concentration cell beside it, and the two summed
    # made a US total no plain figure reconciled to.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1_000),
                fact(REV, 546, {PROD: "ptct:EmflazaMember", GEO: "country:US"}),
                fact(REV, 300, {PROD: "x:RoyaltyMember", GEO: "country:US", BENCH: CONTRACTS}),
            ]
        ),
        [*axes, AxisSpec(GEO, "geography", 50)],
        CONCEPTS,
    )
    assert {
        (f.member_code, f.parent_member, f.value)
        for f in out
        if f.axis == PROD and f.partition_id and not f.qualifiers
    } == {("ptct:EmflazaMember", "country:US", 546)}
    # A qualifier that does not yield keeps document order (Chevron's gross segment revenue).
    out = segment_facts_from(
        instance(
            [
                fact(REV, 628_193),
                fact(REV, 581_432, {BENCH: CONTRACTS}),
                fact(REV, 555_042, {BIZ: "mkl:MarkelVenturesMember", BENCH: CONTRACTS}),
                fact(REV, 26_390, {BIZ: "us-gaap:AllOtherSegmentsMember", BENCH: CONTRACTS}),
                fact(REV, 578_756, {BIZ: "mkl:MarkelVenturesMember"}),
                fact(REV, 49_437, {BIZ: "us-gaap:AllOtherSegmentsMember"}),
            ]
        ),
        [*AXES, AxisSpec(BENCH, "qualifier", 0)],
        CONCEPTS,
    )
    assert placed(out) == {
        "mkl:MarkelVenturesMember": 555_042,
        "us-gaap:AllOtherSegmentsMember": 26_390,
    }


def test_three_segment_axes_keep_the_finest_two_and_the_rest_as_qualifiers() -> None:
    region = "x:RegionAxis"
    axes = [*AXES, AxisSpec(region, "geography", 10)]
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 100, {BIZ: "x:SMember"}),
                fact(REV, 7, {PROD: "x:PMember", BIZ: "x:SMember", region: "x:RMember"}),
            ]
        ),
        axes,
        CONCEPTS,
    )
    assert placed(out) == {"x:SMember": 100}
    assert kept(out) == {(PROD, "x:PMember", "x:SMember", f"{region}=x:RMember", 7)}


def test_a_figure_with_no_segment_axis_is_kept_on_the_dimension_that_sorts_first() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 100, {BIZ: "x:OnlyMember"}),
                fact(REV, 31, {CUSTOMERS: "x:CustomerMember"}),
                # XBRL promises no dimension order: the qualifiers are sorted, whatever the filing.
                fact(
                    REV,
                    5,
                    {
                        "x:ZAxis": "x:ZMember",
                        "dei:LegalEntityAxis": "x:OtherMember",
                        CUSTOMERS: "x:CustomerMember",
                    },
                ),
                fact(
                    REV, 12, {"dei:LegalEntityAxis": "x:SubMember", CUSTOMERS: "x:CustomerMember"}
                ),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert placed(out) == {"x:OnlyMember": 100}
    assert kept(out) == {
        (CUSTOMERS, "x:CustomerMember", None, "", 31),
        ("dei:LegalEntityAxis", "x:SubMember", None, f"{CUSTOMERS}=x:CustomerMember", 12),
        (
            "dei:LegalEntityAxis",
            "x:OtherMember",
            None,
            f"{CUSTOMERS}=x:CustomerMember;x:ZAxis=x:ZMember",
            5,
        ),
    }


def test_a_kept_figure_is_never_placed_and_never_carries_a_reconciliation() -> None:
    out = segment_facts_from(santander(), SAN_AXES, GROSS)
    for f in out:
        if f.qualifiers:
            assert f.partition_id == 0 and f.reconciled_to is None


# ── The industry-scoped fallback ────────────────────────────────────────────────────────────────


def vocabulary(*fallback: ConceptSpec) -> Vocabulary:
    return Vocabulary(
        axes=tuple(SAN_AXES),
        concepts=tuple(CONCEPTS),
        roles=(),
        parser_version=21,
        fallback_concepts=fallback,
    )


def test_a_bank_s_gross_profit_is_its_total_income_and_nobody_else_s() -> None:
    scoped = ConceptSpec("total_income", "GrossProfit", 61, 6000, 6099)
    voc = vocabulary(scoped)
    bank = segments.segment_facts(santander(), voc, 6029)
    assert {f.member_code for f in bank if f.partition_id == 1} == set(BUSINESS)
    assert {f.metric_code for f in bank if f.partition_id == 1} == {"total_income"}
    # The same filing from a drug maker, or a filer whose industry is unknown: GrossProfit is not
    # a total of the company, and is not read at all.
    for sic in (2834, None):
        assert segments.segment_facts(santander(), voc, sic) == []
    # An unscoped fallback applies to everyone, as it always has.
    unscoped = ConceptSpec("total_income", "GrossProfit", 61)
    assert segments.places_a_split(segments.segment_facts(santander(), vocabulary(unscoped)))
