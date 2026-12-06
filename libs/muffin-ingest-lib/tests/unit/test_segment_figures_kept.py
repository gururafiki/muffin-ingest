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

from .test_segments import AXES, BIZ, CONCEPTS, PROD, REV, YEAR, fact, instance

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


def test_a_country_split_replaces_a_mixture_when_only_the_countries_reconcile() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 70, {BIZ: "country:US"}),
                fact(REV, 30, {BIZ: "country:GB"}),
                fact(REV, 45, {BIZ: "x:AMember"}),
                fact(REV, 25, {BIZ: "x:BMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    # {GB, A, B} also sums to 100 and is the larger subset; only the countries alone do.
    assert placed(out) == {"country:US": 70, "country:GB": 30}


def test_a_tie_between_the_two_kinds_goes_to_the_business_lines() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 60, {BIZ: "country:US"}),
                fact(REV, 40, {BIZ: "country:GB"}),
                fact(REV, 70, {BIZ: "x:AMember"}),
                fact(REV, 30, {BIZ: "x:BMember"}),
                fact(REV, 30, {BIZ: "x:CMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    # {GB, B, C} is the largest subset and mixes; the countries and the lines each reconcile in two.
    lines = placed(out)
    assert len(lines) == 2 and not any(m.startswith("country:") for m in lines)
    assert sum(lines.values()) == 100


def on_business_axis(dims: dict[str, str]) -> dict[str, str]:
    """The same members, filed on the business axis instead."""
    [member] = dims.values() if dims else [None]
    return {BIZ: member} if member else {}


def test_a_resolved_place_counts_as_a_place_and_a_geography_axis_is_left_alone() -> None:
    facts = [
        fact(REV, 100),
        fact(REV, 50, {GEO: "country:US"}),
        fact(REV, 30, {GEO: "x:EuropeMember"}),
        fact(REV, 20, {GEO: "x:AsiaMember"}),
        fact(REV, 50, {GEO: "us-gaap:NonUsMember"}),
    ]
    axes = [*AXES, AxisSpec(GEO, "geography", 80)]
    # ON A GEOGRAPHY AXIS EVERY MEMBER IS A PLACE, resolved or not: the regional split stands.
    out = segment_facts_from(instance(facts), axes, CONCEPTS, geography={"us-gaap:NonUsMember"})
    assert placed(out) == {"country:US": 50, "x:EuropeMember": 30, "x:AsiaMember": 20}
    # On a business axis the same members DO mix two kinds, and the resolved places reconcile.
    business = [{**f, "dims": on_business_axis(f["dims"])} for f in facts]
    out = segment_facts_from(instance(business), AXES, CONCEPTS, geography={"us-gaap:NonUsMember"})
    assert placed(out) == {"country:US": 50, "us-gaap:NonUsMember": 50}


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
