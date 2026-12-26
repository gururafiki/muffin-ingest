"""The segment partitioner, ported from the edge with its checks (`segments-check.ts`).

Every defect this parser can have produces a plausible number rather than an error: a doubled
revenue, a subtotal counted beside its own children, nine months filed as a quarter, pounds labelled
dollars. So each fixture is built so that the CANDIDATE RULES DISAGREE, and the comments say which
wrong rule each one rules out. The figures are the real ones where the edge's check used them.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest

from muffin_ingest.facets import segments
from muffin_ingest.facets.segments import (
    AxisSpec,
    ConceptSpec,
    MemberRole,
    SegmentFact,
    _total_rows,
    assign_partitions,
    instance_is_too_large,
    period_type_for,
    segment_facts_from,
)

PROD = "srt:ProductOrServiceAxis"
BIZ = "us-gaap:StatementBusinessSegmentsAxis"
IPROD = "ifrs-full:ProductsAndServicesAxis"
REV = "RevenueFromContractWithCustomerExcludingAssessedTax"
FAIR_VALUE_AXIS = "us-gaap:FairValueByFairValueHierarchyLevelAxis"

AXES = [
    AxisSpec(PROD, "product", 100),
    AxisSpec(BIZ, "business", 90),
    AxisSpec(IPROD, "product", 100),
    AxisSpec("srt:ConsolidationItemsAxis", "qualifier", 0),
]
CONCEPTS = [
    ConceptSpec("revenue", REV, 100),
    ConceptSpec("revenue", "Revenue", 100),
    ConceptSpec("operating_income", "OperatingIncomeLoss", 100),
]
Q_START = "2025-04-01"
Q_END = "2025-06-30"
YEAR = {"start": "2025-01-01", "end": "2025-12-31"}


def fact(
    concept: str, value: float | None, dims: dict[str, str] | None = None, /, **kw: Any
) -> dict[str, Any]:
    return {"concept": concept, "value": value, "dims": dims or {}, **kw}


def prod(member: str) -> dict[str, str]:
    return {PROD: member}


def instance(facts: list[dict[str, Any]], units: dict[str, str] | None = None) -> str:
    """An instance document in the shape SEC serves, one context per distinct period and dims."""
    units = units or {"usd": "iso4217:USD"}
    ctx_ids: dict[str, str] = {}
    contexts: list[str] = []
    rows: list[str] = []
    for f in facts:
        start, end, instant = f.get("start", Q_START), f.get("end", Q_END), f.get("instant")
        key = json.dumps([instant or start, instant or end, instant or "", f["dims"]])
        ctx = ctx_ids.get(key)
        if ctx is None:
            ctx = f"c{len(ctx_ids)}"
            ctx_ids[key] = ctx
            members = "".join(
                f'<xbrldi:explicitMember dimension="{a}">{m}</xbrldi:explicitMember>'
                for a, m in f["dims"].items()
            )
            period = (
                f"<xbrli:instant>{instant}</xbrli:instant>"
                if instant
                else f"<xbrli:startDate>{start}</xbrli:startDate>"
                f"<xbrli:endDate>{end}</xbrli:endDate>"
            )
            contexts.append(
                f'<xbrli:context id="{ctx}"><xbrli:entity>'
                '<xbrli:identifier scheme="s">1</xbrli:identifier>'
                + (f"<xbrli:segment>{members}</xbrli:segment>" if members else "")
                + f"</xbrli:entity><xbrli:period>{period}</xbrli:period></xbrli:context>"
            )
        value = "" if f["value"] is None else _js(f["value"])
        rows.append(
            f'<us-gaap:{f["concept"]} contextRef="{ctx}" unitRef="{f.get("unit", "usd")}"'
            f"{f.get('attrs', '')}>{value}</us-gaap:{f['concept']}>"
        )
    unit_xml = "".join(
        f'<xbrli:unit id="{u}"><xbrli:measure>{m}</xbrli:measure></xbrli:unit>'
        for u, m in units.items()
    )
    body = f"{unit_xml}{''.join(contexts)}{''.join(rows)}"
    return f'<?xml version="1.0"?><xbrli:xbrl>{body}</xbrli:xbrl>'


def _js(value: float) -> str:
    """How JS interpolates a number into the fixture: no trailing `.0`."""
    return str(int(value)) if float(value).is_integer() else str(value)


def parts(out: list[SegmentFact], partition: int) -> list[SegmentFact]:
    return [f for f in out if f.partition_id == partition]


def total(rows: list[SegmentFact]) -> float:
    return sum(f.value for f in rows)


# 1. THE HEADLINE CASE. Amazon Q2-2025 discloses THREE splits each summing to 167,702: seven product
#    lines, Product+Service, and (elsewhere) three business segments. Summing the product axis gives
#    335,404; summing every member more. Both plausible, both wrong.
def test_overlapping_splits_on_one_axis_are_separate_partitions() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 167702),
                fact(REV, 61485, prod("amzn:OnlineStoresMember")),
                fact(REV, 40348, prod("amzn:ThirdPartySellerServicesMember")),
                fact(REV, 30873, prod("amzn:AmazonWebServicesMember")),
                fact(REV, 15694, prod("amzn:AdvertisingServicesMember")),
                fact(REV, 12208, prod("amzn:SubscriptionServicesMember")),
                fact(REV, 5595, prod("amzn:PhysicalStoresMember")),
                fact(REV, 1499, prod("amzn:OtherServicesMember")),
                fact(REV, 68246, prod("us-gaap:ProductMember")),
                fact(REV, 99456, prod("us-gaap:ServiceMember")),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert len(out) == 9
    assert len(parts(out, 1)) == 7 and total(parts(out, 1)) == 167702
    assert len(parts(out, 2)) == 2 and total(parts(out, 2)) == 167702
    assert parts(out, 0) == []
    # The mutation this defends against: aggregating the AXIS rather than the PARTITION.
    assert total(out) == 335404


# 1b. PARTITION 1 IS THE FINEST SPLIT WHATEVER ORDER THE FILING USED. With the coarse pair stated
#     first, "first subset found" gives {Product, Service} and "maximal" the seven lines.
def test_partition_one_is_the_finest_split_even_when_a_coarser_one_comes_first() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 167702),
                fact(REV, 68246, prod("us-gaap:ProductMember")),
                fact(REV, 99456, prod("us-gaap:ServiceMember")),
                fact(REV, 61485, prod("amzn:OnlineStoresMember")),
                fact(REV, 40348, prod("amzn:ThirdPartySellerServicesMember")),
                fact(REV, 30873, prod("amzn:AmazonWebServicesMember")),
                fact(REV, 15694, prod("amzn:AdvertisingServicesMember")),
                fact(REV, 12208, prod("amzn:SubscriptionServicesMember")),
                fact(REV, 5595, prod("amzn:PhysicalStoresMember")),
                fact(REV, 1499, prod("amzn:OtherServicesMember")),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    p1 = parts(out, 1)
    assert len(p1) == 7 and total(p1) == 167702
    assert any(f.member_code == "amzn:AmazonWebServicesMember" for f in p1)


# 2. A SUBTOTAL IS NOT A MEMBER OF THE SPLIT. Apple's reconciling split mixes extensions with a
#    standard member: "prefer extension members" drops Service, "every member" gives 160,649.
def test_a_subtotal_is_excluded_and_the_split_mixes_extensions_with_a_standard_member() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 94036),
                fact(REV, 44582, prod("aapl:IPhoneMember")),
                fact(REV, 8046, prod("aapl:MacMember")),
                fact(REV, 6581, prod("aapl:IPadMember")),
                fact(REV, 7404, prod("aapl:WearablesHomeandAccessoriesMember")),
                fact(REV, 27423, prod("us-gaap:ServiceMember")),
                fact(REV, 66613, prod("us-gaap:ProductMember")),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    p1 = parts(out, 1)
    assert len(p1) == 5 and total(p1) == 94036
    assert next(f for f in out if f.member_code == "us-gaap:ProductMember").partition_id == 0
    assert any(f.member_code == "us-gaap:ServiceMember" for f in p1)


# 3. SEGMENT PROFIT DOES NOT RECONCILE, BY DESIGN, AND MUST STILL BE PLACED. The profit members sum
#    to 38,949 against a consolidated 28,202, so a self-reconciling rule places none of them.
def test_segment_profit_inherits_the_split_from_revenue() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 94036),
                fact(REV, 41198, {BIZ: "aapl:AmericasSegmentMember"}),
                fact(REV, 52838, {BIZ: "aapl:EuropeSegmentMember"}),
                fact("OperatingIncomeLoss", 28202),
                fact("OperatingIncomeLoss", 16511, {BIZ: "aapl:AmericasSegmentMember"}),
                fact("OperatingIncomeLoss", 22438, {BIZ: "aapl:EuropeSegmentMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    profit = [f for f in out if f.metric_code == "operating_income"]
    assert len(profit) == 2 and all(f.partition_id == 1 for f in profit)
    assert total(profit) != 28202


# 4. A QUALIFIER AXIS NARROWS A FACT; AN UNKNOWN AXIS DISQUALIFIES IT. The rejected fact carries a
#    DISTINCT member, so only the unknown-axis rule can be what drops it.
def test_a_qualifier_is_kept_and_an_unknown_second_axis_rejects_the_fact() -> None:
    ops = {"srt:ConsolidationItemsAxis": "us-gaap:OperatingSegmentsMember"}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 60, {BIZ: "goog:GoogleCloudMember", **ops}),
                fact(REV, 40, {BIZ: "goog:GoogleServicesMember", **ops}),
                fact(
                    REV,
                    999,
                    {
                        BIZ: "goog:OtherBetsMember",
                        FAIR_VALUE_AXIS: "us-gaap:FairValueInputsLevel2Member",
                    },
                ),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    placed = [f for f in out if f.partition_id > 0]
    assert len(placed) == 2 and all(f.partition_id == 1 for f in placed)
    assert not any(f.value == 999 for f in placed)
    # KEPT, NEVER PLACED (2026-12-06): the unknown axis becomes the figure's qualifier.
    [other] = [f for f in out if f.value == 999]
    assert (other.axis, other.member_code, other.partition_id, other.reconciled_to) == (
        BIZ,
        "goog:OtherBetsMember",
        0,
        None,
    )
    assert other.qualifiers == f"{FAIR_VALUE_AXIS}=us-gaap:FairValueInputsLevel2Member"
    assert len(out) == 3, "the undimensioned total is the company's statement, not a figure kept"


# 5. A YEAR-TO-DATE FIGURE IS NOT A QUARTER.
def test_period_types_are_windows_and_anything_else_is_rejected() -> None:
    assert period_type_for("2025-03-30", "2025-06-28") == "quarter"
    assert period_type_for("2024-09-29", "2025-09-27") == "annual"
    assert period_type_for("2025-01-01", "2025-06-30") is None
    assert period_type_for("2024-10-01", "2025-06-28") is None
    assert period_type_for("not a date", "2025-06-28") is None


# 6. THE CURRENCY COMES FROM THE UNIT, never defaulted (Diageo files in USD despite being British).
def test_the_reporting_currency_is_read_from_the_unit() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100, unit="gbp"),
                fact(REV, 60, prod("x:AMember"), unit="gbp"),
                fact(REV, 40, prod("x:BMember"), unit="gbp"),
            ],
            {"gbp": "iso4217:GBP"},
        ),
        AXES,
        CONCEPTS,
    )
    assert len(out) == 2 and all(f.currency == "GBP" for f in out)


def test_a_ratio_or_share_unit_is_not_money() -> None:
    units = segments.parse_units(
        '<xbrli:unit id="u1"><xbrli:divide><xbrli:unitNumerator><xbrli:measure>iso4217:USD'
        "</xbrli:measure></xbrli:unitNumerator></xbrli:divide></xbrli:unit>"
        '<xbrli:unit id="u2"><xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unit>'
        '<xbrli:unit id="u3"><xbrli:measure> iso4217:EUR </xbrli:measure></xbrli:unit>'
    )
    assert units == {"u1": None, "u2": None, "u3": "EUR"}


# 7. AN EMPTY VALUE IS AN ABSENCE: `xsi:nil` read as 0 puts a fabricated zero beside real revenue.
def test_a_nil_fact_is_an_absence_not_a_zero() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 60, prod("x:AMember")),
                fact(REV, 40, prod("x:BMember")),
                fact(REV, None, prod("x:CMember"), attrs=' xsi:nil="true"'),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert len(out) == 2 and not any(f.member_code == "x:CMember" for f in out)


# 8. THE SAME FACT TWICE MUST COUNT ONCE, or the member's own partition stops reconciling.
def test_a_duplicated_fact_is_stored_once() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 60, prod("x:AMember")),
                fact(REV, 60, prod("x:AMember"), attrs=' decimals="-3"'),
                fact(REV, 40, prod("x:BMember")),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert len(out) == 2 and all(f.partition_id == 1 for f in out)


# 9. NO CONSOLIDATED FIGURE MEANS NO CLAIM: the members are stored, unplaced.
def test_without_a_consolidated_figure_members_are_stored_but_unplaced() -> None:
    out = segment_facts_from(
        instance([fact(REV, 60, prod("x:AMember")), fact(REV, 40, prod("x:BMember"))]),
        AXES,
        CONCEPTS,
    )
    assert len(out) == 2 and all(f.partition_id == 0 for f in out)


# 10. THE SUBSET SEARCH IS BOUNDED, and the common case still works at any width.
def test_the_subset_search_is_bounded() -> None:
    many = [(f"m{i}", 1.0) for i in range(24)]
    assert set(assign_partitions(many, 999).values()) == {0}
    assert set(assign_partitions(many, 24).values()) == {1}


# 11. THE TARGET IS CHOSEN BY CONCEPT PRIORITY, NOT DOCUMENT ORDER. The members' own concept has no
#     undimensioned fact, and the LOW-priority total is stated last, so "highest priority" and
#     "last seen" disagree.
def test_the_highest_priority_total_wins_not_the_last_seen() -> None:
    out = segment_facts_from(
        instance(
            [
                fact("Revenues", 100),
                fact(REV, 60, prod("x:AMember")),
                fact(REV, 40, prod("x:BMember")),
                fact("SalesRevenueNet", 137),
            ]
        ),
        AXES,
        [
            ConceptSpec("revenue", REV, 100),
            ConceptSpec("revenue", "Revenues", 120),
            ConceptSpec("revenue", "SalesRevenueNet", 70),
            ConceptSpec("operating_income", "OperatingIncomeLoss", 100),
        ],
    )
    members = [f for f in out if f.member_code.startswith("x:")]
    assert len(members) == 2 and all(f.partition_id == 1 for f in members)


# 12. A SPLIT NEED NOT SUM EXACTLY. Alphabet's real FY2025 segments are 0.03% over consolidated
#     revenue (hedging gains); under an exact rule Google Cloud disappears.
def test_a_small_reconciling_item_does_not_sink_the_split() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 402836000000),
                fact(REV, 342721000000, {BIZ: "goog:GoogleServicesMember"}),
                fact(REV, 58705000000, {BIZ: "goog:GoogleCloudMember"}),
                fact(REV, 1537000000, {BIZ: "goog:AllOtherSegmentsMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert len(out) == 3 and all(f.partition_id == 1 for f in out)


# 13. …BUT THE TOLERANCE STILL REJECTS A SUBTOTAL COUNTED BESIDE ITS CHILDREN (160%).
def test_the_tolerance_still_rejects_a_double_count() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100000000000),
                fact(REV, 60000000000, prod("x:AMember")),
                fact(REV, 40000000000, prod("x:BMember")),
                fact(REV, 60000000000, prod("x:SubtotalMember")),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    p1 = parts(out, 1)
    assert len(p1) == 2 and total(p1) == 100000000000


ASSET_CONCEPTS = [*CONCEPTS, ConceptSpec("total_assets", "Assets", 100)]


# 14. AN INSTANT INHERITS THE SPLIT, BECAUSE IT CAN NEVER EARN ONE: the assets sum to 900 against
#     1000, so a self-reconciling rule places neither.
def test_segment_assets_are_instants_and_inherit_the_split() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 60, {BIZ: "x:CloudMember"}),
                fact(REV, 40, {BIZ: "x:RetailMember"}),
                fact("Assets", 1000, instant=Q_END),
                fact("Assets", 500, {BIZ: "x:CloudMember"}, instant=Q_END),
                fact("Assets", 400, {BIZ: "x:RetailMember"}, instant=Q_END),
            ]
        ),
        AXES,
        ASSET_CONCEPTS,
    )
    assets = [f for f in out if f.metric_code == "total_assets"]
    assert len(assets) == 2 and all(f.period_type == "instant" for f in assets)
    assert all(f.partition_id == 1 for f in assets)


# 15. …BUT AN INSTANT WITH NO DURATION TO LEARN FROM STAYS UNPLACED (a balance-sheet comparative).
def test_an_instant_with_no_duration_bucket_is_unplaced() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 60, {BIZ: "x:CloudMember"}),
                fact(REV, 40, {BIZ: "x:RetailMember"}),
                fact("Assets", 500, {BIZ: "x:CloudMember"}, instant="2024-12-31"),
                fact("Assets", 400, {BIZ: "x:RetailMember"}, instant="2024-12-31"),
            ]
        ),
        AXES,
        ASSET_CONCEPTS,
    )
    assets = [f for f in out if f.metric_code == "total_assets"]
    assert len(assets) == 2 and all(f.partition_id == 0 for f in assets)


# 16. A CROSS-TAB CELL RECONCILES TO ITS PARENT, NOT TO THE COMPANY. Alphabet's real figures, with
#     `GoogleAdvertising` a subtotal of three cells that must land in partition 0.
def test_a_cross_tab_cell_reconciles_to_its_parent() -> None:
    gs = {BIZ: "goog:GoogleServicesMember"}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 402836000000),
                fact(REV, 342721000000, gs),
                fact(REV, 58705000000, {BIZ: "goog:GoogleCloudMember"}),
                fact(REV, 1537000000, {BIZ: "goog:AllOtherSegmentsMember"}),
                fact(REV, 224532000000, {**gs, PROD: "goog:GoogleSearchOtherMember"}),
                fact(
                    REV,
                    48030000000,
                    {**gs, PROD: "goog:SubscriptionsPlatformsAndDevicesRevenueMember"},
                ),
                fact(REV, 40367000000, {**gs, PROD: "goog:YouTubeAdvertisingRevenueMember"}),
                fact(REV, 29792000000, {**gs, PROD: "goog:GoogleNetworkMember"}),
                fact(REV, 294691000000, {**gs, PROD: "goog:GoogleAdvertisingRevenueMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    flat = [f for f in out if f.parent_member is None]
    nested = [f for f in out if f.parent_member is not None]
    assert len(flat) == 3 and all(f.partition_id == 1 for f in flat)
    assert len(nested) == 5
    p1 = parts(nested, 1)
    assert len(p1) == 4 and total(p1) == 342721000000
    assert next(f for f in nested if "GoogleAdvertising" in f.member_code).partition_id == 0
    assert any("YouTube" in f.member_code for f in p1)
    assert all(f.axis == PROD and f.parent_axis == BIZ for f in nested)
    assert all(f.reconciled_to == 342721000000 for f in p1)


# ── The four rules the Korean spike forced out, each measured on a real DART filing ────────────

CS = "ifrs-full:ConsolidatedAndSeparateFinancialStatementsAxis"
CONSOLIDATED = "ifrs-full:ConsolidatedMember"
KR_AXES = [*AXES, AxisSpec(IPROD, "product", 100), AxisSpec(CS, "qualifier", 0, CONSOLIDATED)]


# 17. A PINNED QUALIFIER REJECTS THE WRONG MEMBER. The parent-only fact is on a member the
#     consolidated split does not have, so the duplicate rule cannot be what discards it.
def test_a_pinned_qualifier_keeps_only_the_consolidated_split() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100, {CS: CONSOLIDATED}),
                fact(REV, 60, {CS: CONSOLIDATED, IPROD: "x:AMember"}),
                fact(REV, 40, {CS: CONSOLIDATED, IPROD: "x:BMember"}),
                fact(REV, 30, {CS: "ifrs-full:SeparateMember", IPROD: "x:ParentOnlyMember"}),
            ]
        ),
        KR_AXES,
        CONCEPTS,
    )
    placed = [f for f in out if f.partition_id > 0]
    assert len(placed) == 2 and all(f.partition_id == 1 for f in placed)
    assert not any(f.value == 30 for f in placed)
    # The parent-only figure is kept under its mismatched qualifier, and the consolidated total
    # (qualifier-only) is kept on its qualifier axis. Neither is placed.
    kept = {(f.axis, f.member_code, f.qualifiers, f.value) for f in out if f.partition_id == 0}
    assert kept == {
        (IPROD, "x:ParentOnlyMember", f"{CS}=ifrs-full:SeparateMember", 30),
        (CS, CONSOLIDATED, "", 100),
    }


# 18. "NO SEGMENT DIMENSIONS" IS THE TOTAL, NOT "NO DIMENSIONS AT ALL".
def test_a_fact_carrying_only_qualifiers_is_the_total() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100, {CS: CONSOLIDATED}),
                fact(REV, 60, {CS: CONSOLIDATED, IPROD: "x:AMember"}),
                fact(REV, 40, {CS: CONSOLIDATED, IPROD: "x:BMember"}),
            ]
        ),
        KR_AXES,
        CONCEPTS,
    )
    placed = [f for f in out if f.partition_id > 0]
    assert len(placed) == 2 and all(f.partition_id == 1 for f in placed)
    # The total itself is a figure too, kept on its qualifier axis and never placed.
    [total_row] = [f for f in out if f.partition_id == 0]
    assert (total_row.axis, total_row.member_code, total_row.qualifiers) == (CS, CONSOLIDATED, "")


# 19. THE TARGET IS THE MEMBERS' OWN CONCEPT FIRST. SK Gas's real FY2024 figures, with `Revenues`
#     at the higher priority, which is what makes the two rules disagree.
def test_a_split_reconciles_against_its_own_concept_first() -> None:
    out = segment_facts_from(
        instance(
            [
                fact("Revenues", 7095902060317),
                fact(REV, 7050068258000),
                fact(REV, 6517517172000, prod("x:LpgMember")),
                fact(REV, 347127843000, prod("x:OtherMember")),
                fact(REV, 185423243000, prod("x:ElectricityMember")),
            ]
        ),
        AXES,
        [*CONCEPTS, ConceptSpec("revenue", "Revenues", 120)],
    )
    p1 = parts(out, 1)
    assert len(p1) == 3 and total(p1) == 7050068258000


# 20. AMONG TIED SPLITS, THE ONE A HUMAN CAN READ WINS; the generated one is still stored.
def test_a_readable_split_beats_a_generated_one_of_equal_size() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 60, prod("x:udf_NOTE_20231114182510391Member")),
                fact(REV, 40, prod("x:udf_NOTE_20231114182516257Member")),
                fact(REV, 60, prod("x:LpgSalesMember")),
                fact(REV, 40, prod("x:OtherSalesMember")),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    p1 = parts(out, 1)
    assert len(p1) == 2 and all("udf_" not in f.member_code for f in p1)
    assert len(parts(out, 2)) == 2


# The size gate that unwedged the queue: both ends asserted, because a gate rejecting Diageo would
# lose the foreign private issuers this feature exists to reach.
def test_the_instance_size_gate() -> None:
    mb = 1024 * 1024
    assert instance_is_too_large(127.72 * mb)  # AEP 2015 10-K killed the worker
    assert not instance_is_too_large(10.92 * mb)  # Diageo 20-F
    assert not instance_is_too_large(54.7 * mb)  # HSBC's FY2024 20-F: 168 MB peak to parse
    assert instance_is_too_large(69 * mb)  # the smallest of the four still refused
    assert not instance_is_too_large(6.53 * mb)
    assert not instance_is_too_large(0.74 * mb)
    assert not instance_is_too_large(None)  # the HTML fallback carries no size


# A TARGET BELONGS TO ITS OWN BUCKET. The annual and quarterly splits share a period end and have
# different totals, so a target shared across the group is visibly the wrong one.
def test_each_bucket_carries_its_own_target() -> None:
    y = {"start": "2024-07-01", "end": Q_END}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1000, **y),
                fact(REV, 600, prod("x:AlphaMember"), **y),
                fact(REV, 400, prod("x:BetaMember"), **y),
                fact(REV, 250),
                fact(REV, 150, prod("x:AlphaMember")),
                fact(REV, 100, prod("x:BetaMember")),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    placed = [f for f in out if f.partition_id > 0]
    annual = [f for f in placed if f.period_type == "annual"]
    quarter = [f for f in placed if f.period_type == "quarter"]
    assert len(annual) == 2 and len(quarter) == 2
    assert all(f.reconciled_to == 1000 for f in annual)
    assert all(f.reconciled_to == 250 for f in quarter)
    for rows in (annual, quarter):
        assert total(rows) == rows[0].reconciled_to


# A TOTAL BELONGS TO A QUALIFIER CONTEXT. Samsung's FY2024 proportions: two splits in ONE filing
# must reach DIFFERENT targets, which no rule picking one "best" total per period can satisfy.
CONS_ITEMS = "ifrs-full:SegmentConsolidationItemsAxis"
SEGS = "ifrs-full:SegmentsAxis"
GEO = "ifrs-full:GeographicalAreasAxis"
OPS = "ifrs-full:OperatingSegmentsMember"
SAMSUNG_AXES = [
    *AXES,
    AxisSpec(CS, "qualifier", 0, CONSOLIDATED),
    AxisSpec(CONS_ITEMS, "qualifier", 0),
    AxisSpec(SEGS, "business", 90),
    AxisSpec(GEO, "geography", 80),
]


def test_each_split_reconciles_to_the_total_of_its_own_qualifier_context() -> None:
    c = CONSOLIDATED
    out = segment_facts_from(
        instance(
            [
                fact("Revenue", 300870, {CS: c}),
                # Dims in the OPPOSITE order to the divisions: the qualifier key has to be sorted.
                fact("Revenue", 329390, {CONS_ITEMS: OPS, CS: c}),
                fact(
                    "Revenue",
                    -28520,
                    {CS: c, CONS_ITEMS: "ifrs-full:MaterialReconcilingItemsMember"},
                ),
                fact("Revenue", 209050, {CS: "ifrs-full:SeparateMember"}),
                fact("Revenue", 174890, {CS: c, CONS_ITEMS: OPS, SEGS: "x:DxMember"}),
                fact("Revenue", 111070, {CS: c, CONS_ITEMS: OPS, SEGS: "x:DsMember"}),
                fact("Revenue", 29160, {CS: c, CONS_ITEMS: OPS, SEGS: "x:SdcMember"}),
                fact("Revenue", 14270, {CS: c, CONS_ITEMS: OPS, SEGS: "x:HarmanMember"}),
                fact("Revenue", 46640, {CS: c, GEO: "x:KoreaMember"}),
                fact("Revenue", 133270, {CS: c, GEO: "x:UsMember"}),
                fact("Revenue", 120960, {CS: c, GEO: "x:OtherMember"}),
            ]
        ),
        SAMSUNG_AXES,
        CONCEPTS,
    )
    placed = [f for f in out if f.partition_id > 0]
    seg = [f for f in placed if f.axis == SEGS]
    geo = [f for f in placed if f.axis == GEO]
    assert len(seg) == 4
    assert all(f.reconciled_to == 329390 for f in seg) and total(seg) == 329390
    assert len(geo) == 3
    assert all(f.reconciled_to == 300870 for f in geo) and total(geo) == 300870
    assert all(f.reconciled_to not in (209050, -28520) for f in placed)


def test_a_split_whose_members_disagree_about_their_qualifier_borrows_no_total() -> None:
    c = CONSOLIDATED
    out = segment_facts_from(
        instance(
            [
                fact("Revenue", 300870, {CS: c}),
                fact("Revenue", 329390, {CS: c, CONS_ITEMS: OPS}),
                fact("Revenue", 200000, {CS: c, CONS_ITEMS: OPS, SEGS: "x:AMember"}),
                fact("Revenue", 129390, {CS: c, SEGS: "x:BMember"}),
            ]
        ),
        SAMSUNG_AXES,
        CONCEPTS,
    )
    assert all(f.reconciled_to != 329390 for f in out if f.partition_id > 0)


# AN ELIMINATION COLUMN IS NOT A SEGMENT SPLIT. Hyundai Mobis's real figures, in millions, with
# production's pin (migration 173). The edge's check records that this fixture cannot reproduce the
# open-qualifier defect; the real document was verified both ways instead.
PINNED = [
    *AXES,
    AxisSpec(CS, "qualifier", 0, CONSOLIDATED),
    AxisSpec(CONS_ITEMS, "qualifier", 0, OPS),
    AxisSpec(SEGS, "business", 90),
]


def test_the_operating_column_is_the_split_and_the_elimination_column_is_rejected() -> None:
    c, elim = CONSOLIDATED, "ifrs-full:EliminationOfIntersegmentAmountsMember"
    placed = [
        f
        for f in segment_facts_from(
            instance(
                [
                    fact("Revenue", 61118127, {CS: c}),
                    fact("Revenue", 76544947, {CS: c, CONS_ITEMS: OPS}),
                    fact("Revenue", -15426820, {CS: c, CONS_ITEMS: elim}),
                    fact("Revenue", 58702105, {CS: c, CONS_ITEMS: OPS, SEGS: "x:AutoPartsMember"}),
                    fact("Revenue", 17842842, {CS: c, CONS_ITEMS: OPS, SEGS: "x:AfterSalesMember"}),
                    fact(
                        "Revenue", -10901986, {CS: c, CONS_ITEMS: elim, SEGS: "x:AutoPartsMember"}
                    ),
                    fact(
                        "Revenue", -4524834, {CS: c, CONS_ITEMS: elim, SEGS: "x:AfterSalesMember"}
                    ),
                    fact("Revenue", 0, {CS: c, CONS_ITEMS: OPS, SEGS: "x:CommonMember"}),
                    fact("Revenue", 0, {CS: c, CONS_ITEMS: elim, SEGS: "x:CommonMember"}),
                ]
            ),
            PINNED,
            CONCEPTS,
        )
        if f.partition_id > 0
    ]
    assert len(placed) == 3 and total(placed) == 76544947
    assert all(f.value >= 0 for f in placed)


def test_a_filer_that_omits_the_pinned_axis_is_untouched() -> None:
    c = CONSOLIDATED
    placed = [
        f
        for f in segment_facts_from(
            instance(
                [
                    fact("Revenue", 1000, {CS: c}),
                    fact("Revenue", 600, {CS: c, SEGS: "x:OneMember"}),
                    fact("Revenue", 400, {CS: c, SEGS: "x:TwoMember"}),
                ]
            ),
            PINNED,
            CONCEPTS,
        )
        if f.partition_id > 0
    ]
    assert len(placed) == 2 and total(placed) == 1000


# A RESIDUAL ALONE IS NOT A SPLIT (Chevron FY2025). Three plausible repairs each destroy correct
# data on this filing: dropping residuals breaks depreciation, demanding completeness breaks assets,
# demanding reconciliation breaks operating income. The shipped rule drops only revenue.
def test_a_residual_alone_is_not_served_and_beside_real_segments_it_is() -> None:
    seg, up, down, other = (
        BIZ,
        "cvx:UpstreamSegmentMember",
        "cvx:DownstreamSegmentMember",
        ("us-gaap:AllOtherSegmentsMember"),
    )
    d = "DepreciationDepletionAndAmortization"
    at = {"instant": "2025-12-31"}
    served = [
        f
        for f in segment_facts_from(
            instance(
                [
                    fact(d, 20132, **YEAR),
                    fact(d, 18445, {seg: up}, **YEAR),
                    fact(d, 1404, {seg: down}, **YEAR),
                    fact(d, 283, {seg: other}, **YEAR),
                    fact(REV, 231370, **YEAR),
                    fact(REV, 581, {seg: other}, **YEAR),
                    fact("Assets", 312218, **at),
                    fact("Assets", 256975, {seg: up}, **at),
                    fact("Assets", 55243, {seg: down}, **at),
                    fact("OperatingIncomeLoss", 120, **YEAR),
                    fact("OperatingIncomeLoss", 100, {seg: up}, **YEAR),
                    fact("OperatingIncomeLoss", 50, {seg: down}, **YEAR),
                ]
            ),
            AXES,
            [
                *CONCEPTS,
                ConceptSpec("depreciation", d, 100),
                ConceptSpec("total_assets", "Assets", 100),
            ],
            [MemberRole(other, "residual")],
        )
        if f.partition_id > 0
    ]

    def of(metric: str) -> list[SegmentFact]:
        return [f for f in served if f.metric_code == metric]

    assert of("revenue") == []
    assert len(of("depreciation")) == 3 and total(of("depreciation")) == 20132
    assert len(of("total_assets")) == 2 and total(of("total_assets")) == 312218
    assert len(of("operating_income")) == 2 and total(of("operating_income")) == 150


# A REVENUE TOTAL IS POSITIVE (2026-11-21). Univest's shape: revenue tagged with a total of -9.2 m
# while its segments' revenue sums to 337 m, and the split placed by operating income. The old
# parser stamped the inherited revenue split `reconciled_to=-9.2 m`. Operating income here
# reconciles to a LOSS and must stay placed against it, so "refuse every non-positive target" fails.
def test_a_revenue_split_is_never_reconciled_to_a_non_positive_total() -> None:
    up, down = "univ:BankingMember", "univ:WealthMember"
    out = segment_facts_from(
        instance(
            [
                fact(REV, -9, **YEAR),
                fact(REV, 200, {BIZ: up}, **YEAR),
                fact(REV, 137, {BIZ: down}, **YEAR),
                fact("OperatingIncomeLoss", -30, **YEAR),
                fact("OperatingIncomeLoss", -10, {BIZ: up}, **YEAR),
                fact("OperatingIncomeLoss", -20, {BIZ: down}, **YEAR),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    revenue = [f for f in out if f.metric_code == "revenue"]
    profit = [f for f in out if f.metric_code == "operating_income"]
    assert [f.partition_id for f in profit] == [1, 1]
    assert {f.reconciled_to for f in profit} == {-30}
    # Still placed (by operating income's map, with a positive total), but against no total.
    assert [f.partition_id for f in revenue] == [1, 1]
    assert {f.reconciled_to for f in revenue} == {None}


# A REVENUE SPLIT TOTALLING ZERO IS NOT A SPLIT (2026-11-21). Depreciation places the members;
# revenue has no total of its own and inherits the partition. Members summing to nothing are
# unplaced, and the control, the same instance with a positive revenue, stays placed: "revenue never
# inherits" fails it.
@pytest.mark.parametrize(("down_revenue", "placed"), [(-5, False), (3, True)])
def test_an_inherited_revenue_split_totalling_zero_or_less_is_unplaced(
    down_revenue: float, placed: bool
) -> None:
    up, down = "x:UpMember", "x:DownMember"
    d = "DepreciationDepletionAndAmortization"
    out = segment_facts_from(
        instance(
            [
                fact(d, 30, **YEAR),
                fact(d, 18, {BIZ: up}, **YEAR),
                fact(d, 12, {BIZ: down}, **YEAR),
                fact(REV, 5, {BIZ: up}, **YEAR),
                fact(REV, down_revenue, {BIZ: down}, **YEAR),
            ]
        ),
        AXES,
        [*CONCEPTS, ConceptSpec("depreciation", d, 100)],
    )
    revenue = [f for f in out if f.metric_code == "revenue"]
    depreciation = [f for f in out if f.metric_code == "depreciation"]
    assert [f.partition_id for f in depreciation] == [1, 1]
    assert [f.partition_id for f in revenue] == ([1, 1] if placed else [0, 0])


def test_a_subtotal_member_is_dropped_before_partitioning() -> None:
    # Chevron's "aggregation before other operating segments" reconciles exactly with AllOther and
    # would otherwise BE the chosen split.
    agg = "us-gaap:ReportableSegmentAggregationBeforeOtherOperatingSegmentMember"
    out = segment_facts_from(
        instance(
            [
                fact(REV, 231370, **YEAR),
                fact(REV, 230789, {BIZ: agg}, **YEAR),
                fact(REV, 581, {BIZ: "us-gaap:AllOtherSegmentsMember"}, **YEAR),
            ]
        ),
        AXES,
        CONCEPTS,
        [MemberRole(agg, "subtotal")],
    )
    # The residual is not placed: with the subtotal it would reconcile exactly. The subtotal's
    # figure is KEPT (2026-12-06), after the split and never placed.
    assert [(f.member_code, f.partition_id) for f in out] == [
        ("us-gaap:AllOtherSegmentsMember", 0),
        (agg, 0),
    ]
    assert out[1].qualifiers == "" and out[1].reconciled_to is None


# A SEGMENT COLUMN'S TOTAL, DERIVED FROM THE OTHER COLUMNS (Southern Copper FY2018): the segments
# carry no qualifier, and one elimination is stated under two member names, so only the
# distinct-VALUE sum matches.
def test_a_split_including_intersegment_sales_reconciles_to_consolidated_less_the_elimination() -> (
    None
):
    cons = "srt:ConsolidationItemsAxis"
    out = [
        f
        for f in segment_facts_from(
            instance(
                [
                    fact(REV, 7000, **YEAR),
                    fact(REV, -100, {cons: "us-gaap:IntersegmentEliminationMember"}, **YEAR),
                    fact(REV, -100, {cons: "x:CorporateAndEliminationsMember"}, **YEAR),
                    fact(REV, 4000, {BIZ: "x:NorthMember"}, **YEAR),
                    fact(REV, 3100, {BIZ: "x:SouthMember"}, **YEAR),
                ]
            ),
            AXES,
            CONCEPTS,
        )
        if f.partition_id > 0
    ]
    assert len(out) == 2 and total(out) == 7100
    assert out[0].reconciled_to == 7100


def test_an_offered_target_never_moves_a_split_that_already_reconciles() -> None:
    cons = "srt:ConsolidationItemsAxis"
    kept = [
        f
        for f in segment_facts_from(
            instance(
                [
                    fact(REV, 1000, **YEAR),
                    fact(REV, -50, {cons: "us-gaap:IntersegmentEliminationMember"}, **YEAR),
                    fact(REV, 600, {BIZ: "x:NorthMember"}, **YEAR),
                    fact(REV, 400, {BIZ: "x:SouthMember"}, **YEAR),
                ]
            ),
            AXES,
            CONCEPTS,
        )
        if f.partition_id > 0
    ]
    assert len(kept) == 2 and kept[0].reconciled_to == 1000


# A CROSS-TAB IS ALSO A FLAT SPLIT, SUMMED THE OTHER WAY. The cell axis is the product axis (100)
# and the parent the business axis (90), as in the Alphabet fixture.
GRID_PARENT = BIZ
GRID_CELL = PROD


def test_a_grid_with_no_stated_parent_total_is_summed_into_flat_splits() -> None:
    # Chevron: the grid carries a qualifier whose total (231,370) differs from the bare one
    # (184,432), so a marginal that dropped it would reconcile to nothing.
    opseg = {"srt:ConsolidationItemsAxis": "us-gaap:ReportableSegmentsMember"}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 184432, **YEAR),
                fact(REV, 231370, opseg, **YEAR),
                fact(REV, 581, {**opseg, GRID_CELL: "us-gaap:AllOtherSegmentsMember"}, **YEAR),
                fact(
                    REV,
                    45518,
                    {**opseg, GRID_PARENT: "country:US", GRID_CELL: "x:UpstreamMember"},
                    **YEAR,
                ),
                fact(
                    REV,
                    72485,
                    {**opseg, GRID_PARENT: "country:US", GRID_CELL: "x:DownstreamMember"},
                    **YEAR,
                ),
                fact(
                    REV,
                    42861,
                    {**opseg, GRID_PARENT: "srt:NonUsMember", GRID_CELL: "x:UpstreamMember"},
                    **YEAR,
                ),
                fact(
                    REV,
                    69925,
                    {**opseg, GRID_PARENT: "srt:NonUsMember", GRID_CELL: "x:DownstreamMember"},
                    **YEAR,
                ),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    flat = [f for f in out if f.parent_member is None and f.partition_id > 0]

    def on(axis: str) -> list[SegmentFact]:
        return [f for f in flat if f.axis == axis]

    assert len(on(GRID_CELL)) == 3 and total(on(GRID_CELL)) == 231370
    assert next(f for f in flat if f.member_code == "x:UpstreamMember").value == 88379
    # Summed BY parent: 0.25% short of the total because AllOther has no geography, inside
    # tolerance.
    assert len(on(GRID_PARENT)) == 2 and total(on(GRID_PARENT)) == 230789
    assert next(f for f in flat if f.member_code == "country:US").value == 118003
    assert any(f.parent_member is not None for f in out)


def test_a_nested_hierarchy_is_never_served_at_its_inflated_flat_sum() -> None:
    # Novo: International Operations contains the regions beneath it.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 310, **YEAR),
                fact(REV, 180, {GRID_PARENT: "x:USMember", GRID_CELL: "x:CareMember"}, **YEAR),
                fact(REV, 130, {GRID_PARENT: "x:IntlMember", GRID_CELL: "x:CareMember"}, **YEAR),
                fact(REV, 80, {GRID_PARENT: "x:EucanMember", GRID_CELL: "x:CareMember"}, **YEAR),
                fact(REV, 50, {GRID_PARENT: "x:ApacMember", GRID_CELL: "x:CareMember"}, **YEAR),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    served = [f for f in out if f.parent_member is None and f.partition_id == 1]
    assert {f.axis: total([x for x in served if x.axis == f.axis]) for f in served} == {
        GRID_PARENT: 310,
        GRID_CELL: 310,
    }
    # The parts of International, or International itself: never both.
    assert {f.member_code for f in served if f.axis == GRID_PARENT} == {
        "x:USMember",
        "x:EucanMember",
        "x:ApacMember",
    }


COST = "CostOfRevenue"
WITH_COST = [*CONCEPTS, ConceptSpec("cost_of_revenue", COST, 100)]


def test_a_line_is_summed_over_the_rows_that_make_up_the_total() -> None:
    # Suzano FY2025: pulp and paper for the total, for abroad and home, and for the parts of abroad.
    # Summed over every row, pulp came to 111,661 of a revenue of 50,116, and was served because the
    # cost of sales, stated flatly, adds up by the same two members.
    grid = {
        "suz:TotalNetSalesMember": (37816, 12300),
        "ifrs-full:CountryOfDomicileMember": (1787, 7463),
        "ifrs-full:ForeignCountriesMember": (36029, 4837),
        "srt:AsiaMember": (17988, 45),
        "srt:EuropeMember": (18041, 4792),
    }
    lines = ("suz:PulpSegmentMember", "suz:PaperSegmentMember")
    facts = [fact(REV, 50116, **YEAR), fact(COST, 33889, **YEAR)]
    facts += [fact(COST, v, {BIZ: m}, **YEAR) for m, v in zip(lines, (25321, 8568), strict=True)]
    facts += [
        fact(REV, v, {BIZ: m, PROD: row}, **YEAR)
        for row, values in grid.items()
        for m, v in zip(lines, values, strict=True)
    ]
    out = segment_facts_from(instance(facts), AXES, WITH_COST)
    served = {
        f.member_code: (f.value, f.reconciled_to)
        for f in out
        if (f.axis, f.metric_code, f.partition_id, f.parent_member) == (BIZ, "revenue", 1, None)
    }
    assert served == {lines[0]: (37816, 50116), lines[1]: (12300, 50116)}


@pytest.mark.parametrize(("revenue", "served"), [(300, {}), (500, {"x:Pulp": 300, "x:Paper": 70})])
def test_a_sum_of_ours_above_the_total_is_no_split_of_it(
    revenue: float, served: dict[str, float]
) -> None:
    # Two lines over rows that make up no total. The cost of sales, stated flatly, adds up by the
    # same two and brings them in: above the revenue they are not a split of it, and below it they
    # are the part of the company the filer states (Dine Brands without its rents).
    grid = {"x:Pulp": {"x:One": 90, "x:Two": 210}, "x:Paper": {"x:One": 40, "x:Two": 30}}
    facts = [
        fact(REV, revenue, **YEAR),
        fact(COST, 300, **YEAR),
        fact(COST, 200, {BIZ: "x:Pulp"}, **YEAR),
        fact(COST, 100, {BIZ: "x:Paper"}, **YEAR),
        *crossed(REV, BIZ, PROD, grid),
    ]
    out = segment_facts_from(instance(facts), AXES, WITH_COST)
    assert served_split(out, BIZ) == served
    assert len([f for f in out if f.metric_code == "revenue" and f.parent_member]) == 4


@pytest.mark.parametrize(
    ("column", "reconciled_to"),
    [
        (4237, 4237),  # what the filing states for that very row and column
        (4700, 4000),  # more than the three: one more line sells there, so each is counted once
        (None, 4000),  # nothing, and each is still one figure and no sum of ours
    ],
)
def test_segments_before_their_sales_to_each_other_may_exceed_the_revenue(
    column: float | None, reconciled_to: float | None
) -> None:
    """Snap-on FY2017: three segments sold 4,237 m of products, 550 m of it to each other, and the
    company's revenue is 4,000 m. The filing states the 4,237 as that column's total."""
    gross = "us-gaap:OperatingSegmentsMember"
    column_of = {PROD: "x:Products", "srt:ConsolidationItemsAxis": gross}
    segments = {"x:Commercial": 1265, "x:Repair": 1347, "x:Tools": 1625}
    facts = [
        fact(REV, 4000, **YEAR),
        fact(REV, 3687, {PROD: "x:Products"}, **YEAR),
        fact(COST, 300, **YEAR),
        *(fact(COST, 100, {BIZ: m}, **YEAR) for m in segments),
        *(fact(REV, v, {BIZ: m, **column_of}, **YEAR) for m, v in segments.items()),
    ]
    if column is not None:
        facts.append(fact(REV, column, column_of, **YEAR))
    out = segment_facts_from(instance(facts), AXES, WITH_COST)
    assert served_split(out, BIZ) == (segments if reconciled_to else {})
    assert {
        f.reconciled_to for f in out if f.member_code in segments and f.metric_code == "revenue"
        and f.parent_member is None
    } == ({reconciled_to} if reconciled_to else set())  # fmt: skip


GROSS = {"srt:ConsolidationItemsAxis": "us-gaap:OperatingSegmentsMember"}


def hl(revenue: float = 1587) -> list[dict[str, Any]]:
    """HL FY2024, in billions of won: its two segments by country before their sales to each other,
    and the same grid again after them."""
    before = {("x:Parts", "country:KR"): 992, ("x:Parts", "country:US"): 347,
              ("x:Building", "country:KR"): 322, ("x:Building", "country:US"): 254}  # fmt: skip
    after = {("x:Parts", "country:KR"): 666, ("x:Parts", "country:US"): 346,
             ("x:Building", "country:KR"): 265, ("x:Building", "country:US"): 310}  # fmt: skip
    cells = [
        fact(REV, v, {BIZ: line, PLACE: place, **column}, **YEAR)
        for column, grid in ((GROSS, before), ({}, after))
        for (line, place), v in grid.items()
    ]
    return [fact(REV, revenue, **YEAR), *cells]


def test_a_grid_filed_twice_is_read_by_the_column_that_adds_up() -> None:
    out = segment_facts_from(instance(hl()), THREE_AXES, CONCEPTS)
    assert served_split(out, BIZ) == {"x:Parts": 1012, "x:Building": 575}
    assert served_split(out, PLACE) == {"country:KR": 931, "country:US": 656}
    # What was filed first is kept, under its qualifiers.
    kept = {f.value for f in out if f.qualifiers and f.parent_member}
    assert kept == {992, 347, 322, 254}


@pytest.mark.parametrize("over", [{}, {PROD: "x:All"}], ids=["alone", "beside a product"])
def test_a_grid_filed_first_stands_where_the_filing_states_its_total(over: dict[str, str]) -> None:
    """Chevron's segments before their sales to each other come first, with that column's total: 1%
    over them, for its corporate line. It is stated alone, or for all products at once."""
    out = segment_facts_from(
        instance([*hl(), fact(REV, 1934, {**over, **GROSS}, **YEAR)]), THREE_AXES, CONCEPTS
    )
    assert not {1012, 575, 931, 656} & {f.value for f in out if f.partition_id}


def test_the_revenue_is_no_total_of_a_column_that_comes_near_it() -> None:
    """Sales between the segments can be 1% of the revenue: the column after them still adds up."""
    before = {"x:Parts": {"country:KR": 507, "country:US": 200}, "x:Building": {"country:KR": 303}}
    after = {"x:Parts": {"country:KR": 500, "country:US": 200}, "x:Building": {"country:KR": 300}}
    gross = [
        fact(REV, v, {BIZ: line, PLACE: place, **GROSS}, **YEAR)
        for line, places in before.items()
        for place, v in places.items()
    ]
    facts = [fact(REV, 1000, **YEAR), *gross, *crossed(REV, BIZ, PLACE, after)]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    assert served_split(out, BIZ) == {"x:Parts": 700, "x:Building": 300}


def test_a_grid_no_column_of_which_adds_up_is_read_as_it_comes() -> None:
    out = segment_facts_from(instance(hl(revenue=1200)), THREE_AXES, CONCEPTS)
    assert {f.value for f in out if f.parent_member and not f.qualifiers} == {992, 347, 322, 254}


def test_the_figure_of_one_row_proves_no_sum_over_several() -> None:
    """Suzano's rows contain one another: no single row's figure bears out a sum over them."""
    grid = {"x:Pulp": {"x:All": 300, "x:Abroad": 210}, "x:Paper": {"x:All": 70, "x:Abroad": 30}}
    facts = [
        fact(REV, 300, **YEAR),
        fact(REV, 900, {PROD: "x:All"}, **YEAR),
        fact(COST, 300, **YEAR),
        fact(COST, 200, {BIZ: "x:Pulp"}, **YEAR),
        fact(COST, 100, {BIZ: "x:Paper"}, **YEAR),
        *crossed(REV, BIZ, PROD, grid),
    ]
    assert served_split(segment_facts_from(instance(facts), AXES, WITH_COST), BIZ) == {}


def crossed(
    concept: str, axis: str, other: str, grid: Mapping[str, Mapping[str, float]]
) -> list[dict[str, Any]]:
    """The cells of one grid: {member of `axis`: {member of `other`: value}}."""
    return [
        fact(concept, value, {axis: line, other: row}, **YEAR)
        for line, rows in grid.items()
        for row, value in rows.items()
    ]


PLACE = "srt:StatementGeographicalAxis"
THREE_AXES = [*AXES, AxisSpec(PLACE, "geography", 50)]


def served_split(out: list[SegmentFact], axis: str, metric: str = "revenue") -> dict[str, float]:
    return {
        f.member_code: f.value
        for f in out
        if (f.axis, f.metric_code, f.partition_id, f.parent_member) == (axis, metric, 1, None)
    }


def test_an_axis_crossed_with_two_others_is_summed_over_one_of_them() -> None:
    # Gentex FY2023 crosses its places with its segments and with its products, and the US was
    # served at 1,421 m, once per grid, of the 733 m it is.
    by_segment = {
        "country:US": {"x:Cars": 60},
        "country:DE": {"x:Cars": 20, "x:Rest": 20},
    }
    by_product = {
        "country:US": {"x:Mirrors": 45, "x:Glass": 15},
        "country:DE": {"x:Mirrors": 30, "x:Glass": 10},
    }
    facts = [
        fact(REV, 100, **YEAR),
        *crossed(REV, PLACE, BIZ, by_segment),
        *crossed(REV, PLACE, PROD, by_product),
    ]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    assert served_split(out, PLACE) == {"country:US": 60, "country:DE": 40}


def test_the_sum_of_everything_stands_where_it_adds_up_exactly() -> None:
    # Loews FY2020: each product is stated inside its own subsidiary, all of them but the insurer's
    # make 2,820 m, and a part of the subsidiaries comes within half a percent of it.
    lines = {
        "x:Packaging": {"x:Altium": 1022},
        "x:Gas": {"x:Boardwalk": 1264},
        "x:Lodging": {"x:Hotels": 234},
        "x:Drilling": {"x:Diamond": 300},
    }
    warranty = {"x:Warranty": {"x:CNA": 1252}}
    facts = [fact(REV, 2820, **YEAR), *crossed(REV, PROD, BIZ, lines | warranty)]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, PROD) == {line: sum(rows.values()) for line, rows in lines.items()}


def test_a_grid_whose_rows_and_columns_both_hold_totals_is_read_by_its_total_row() -> None:
    grid = {
        "x:PulpMember": {"x:AllMember": 60, "x:HomeMember": 10, "x:AbroadMember": 50},
        "x:PaperMember": {"x:AllMember": 40, "x:HomeMember": 30, "x:AbroadMember": 10},
        "x:BothMember": {"x:AllMember": 100, "x:HomeMember": 40, "x:AbroadMember": 60},
    }
    out = segment_facts_from(
        instance([fact(REV, 100, **YEAR), *crossed(REV, BIZ, PROD, grid)]), AXES, CONCEPTS
    )
    assert served_split(out, BIZ) == {"x:PulpMember": 60, "x:PaperMember": 40}


def test_a_grid_with_a_total_among_its_lines_is_read_whole_beside_another() -> None:
    # The places hold their own total, so the segments' sums are twice the revenue and choose no
    # rows; the places over all of them still state it. The other grid counts the US twice.
    by_segment = {
        "country:US": {"x:Cars": 50, "x:Rest": 10},
        "country:DE": {"x:Cars": 27, "x:Rest": 13},
        "x:Everywhere": {"x:Cars": 77, "x:Rest": 23},
    }
    by_product = {"country:US": {"x:Mirrors": 60, "x:Everything": 60}}
    facts = [
        fact(REV, 100, **YEAR),
        *crossed(REV, PLACE, BIZ, by_segment),
        *crossed(REV, PLACE, PROD, by_product),
    ]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    assert served_split(out, PLACE) == {"country:US": 60, "country:DE": 40}


def test_one_row_that_only_comes_near_the_total_is_no_split_of_it() -> None:
    grid = {
        "x:One": {"x:Big": 600, "x:Small": 100},
        "x:Two": {"x:Big": 398, "x:Small": 100},
        "x:Three": {"x:Big": 50, "x:Small": 100},
    }
    facts = [fact(REV, 1000, **YEAR), *crossed(REV, BIZ, PROD, grid)]
    assert served_split(segment_facts_from(instance(facts), AXES, CONCEPTS), BIZ) == {}


def test_the_lines_stated_flatly_count_towards_the_total() -> None:
    grid = {
        "x:One": {"x:All": 400, "x:Home": 90, "x:Abroad": 310},
        "x:Two": {"x:All": 350, "x:Home": 200, "x:Abroad": 150},
    }
    facts = [
        fact(REV, 1000, **YEAR),
        fact(REV, 250, {BIZ: "x:Rest"}, **YEAR),
        *crossed(REV, BIZ, PROD, grid),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, BIZ) == {"x:Rest": 250, "x:One": 400, "x:Two": 350}


def test_lines_stated_flatly_say_nothing_of_the_sums_beside_them() -> None:
    """ADM FY2021 states two accounting categories, which add up, and seven products inside its
    three segments, 380 m short of the revenue for a segment with no product. One segment's
    products alone were kept, because the two categories added up beside them."""
    products = {
        "x:Grain": {"x:Oilseeds": 450}, "x:Crushing": {"x:Oilseeds": 114},
        "x:Starch": {"x:Carbohydrates": 170}, "x:Ethanol": {"x:Carbohydrates": 70},
        "x:Flavours": {"x:Nutrition": 100}, "x:Feed": {"x:Nutrition": 92},
    }  # fmt: skip
    facts = [
        fact(REV, 1000, **YEAR),
        fact(REV, 620, {PROD: "x:AtMarket"}, **YEAR),
        fact(REV, 380, {PROD: "x:NotAtMarket"}, **YEAR),
        *crossed(REV, PROD, BIZ, products),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert set(products) <= {f.member_code for f in out if f.partition_id and not f.parent_member}


def test_a_line_that_states_its_own_total_among_its_rows_is_counted_once() -> None:
    """Chemed FY2019: `Care services total` over the three kinds of care it is made of. Vitas was
    2,619 m, twice its size and more than the company's revenue. The two are 2.5% over it, before
    what they do not expect to be paid, and are one split by what they cost."""
    care = {"x:Total": 1309, "x:Routine": 1076, "x:Continuous": 133, "x:Inpatient": 100}
    work = {"x:All": 700, "x:Drains": 640, "x:Water": 60}
    facts = [
        fact(REV, 1960, **YEAR),
        *crossed(REV, BIZ, PROD, {"x:Vitas": care, "x:Plumbing": work}),
        fact(COST, 1400, **YEAR),
        fact(COST, 1000, {BIZ: "x:Vitas"}, **YEAR),
        fact(COST, 400, {BIZ: "x:Plumbing"}, **YEAR),
    ]
    out = segment_facts_from(instance(facts), AXES, WITH_COST)
    assert served_split(out, BIZ) == {"x:Vitas": 1309, "x:Plumbing": 700}
    # Two rows that are equal say nothing of the kind.
    grid = {"x:Vitas": {"x:Home": 700, "x:Ward": 700}, "x:Plumbing": {"x:Drains": 640, "x:W": 60}}
    facts = [fact(REV, 2100, **YEAR), *crossed(REV, BIZ, PROD, grid)]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, BIZ) == {"x:Vitas": 1400, "x:Plumbing": 700}


def test_lines_that_add_up_to_a_stated_total_row_are_the_split_of_that_row() -> None:
    """National Fuel Gas FY2022: three products in two segments, what the segments sell each other,
    and the total, whose 3,012 m the filing states. Its revenue is a third less, after hedges, and
    two of the products come within half a percent of it."""
    grid = {
        "x:Gas": {"x:Wells": 1731, "x:Homes": 0, "x:Between": 0, "x:All": 1731},
        "x:Services": {"x:Wells": 60, "x:Homes": 322, "x:Between": -90, "x:All": 292},
        "x:Sales": {"x:Wells": 0, "x:Homes": 989, "x:Between": 0, "x:All": 989},
    }
    facts = [fact(REV, 2030, **YEAR), *crossed(REV, PROD, BIZ, grid)]
    served = {"x:Gas": 1731, "x:Services": 292, "x:Sales": 989}
    stated = fact(REV, 3012, {BIZ: "x:All"}, **YEAR)
    out = segment_facts_from(instance([*facts, stated]), AXES, CONCEPTS)
    assert served_split(out, PROD) == served
    flat = [f for f in out if f.axis == PROD and f.partition_id and f.parent_member is None]
    assert {f.reconciled_to for f in flat} == {3012}
    # Not where the row is one part of the company.
    small = [fact(REV, 9000, **YEAR), *facts[1:], stated]
    assert served_split(segment_facts_from(instance(small), AXES, CONCEPTS), PROD) == {}


def test_a_total_row_is_told_from_chance_by_its_digits() -> None:
    rows = {"x:A": {"m": 113_975}, "x:B": {"m": 21_412}, "x:C": {"m": 9_003}}
    total = {"x:All": {"m": 144_390}}
    assert _total_rows({**rows, **total}) == {"x:All"}
    # Rounded to tens of thousands, one of a few sums comes to it by accident.
    coarse = {row: {"m": round(cells["m"], -4)} for row, cells in {**rows, **total}.items()}
    assert _total_rows(coarse) == set()
    # Its lines have to agree too, not only its sum.
    crossed_over = {"x:A": {"m": 113_975}, "x:B": {"n": 21_412}, "x:C": {"p": 9_003}}
    assert _total_rows({**crossed_over, "x:All": {"m": 113_975, "n": 9_003, "p": 21_412}}) == set()


def test_no_sum_of_ours_stands_beside_a_line_that_is_the_whole() -> None:
    """Packaging Corp states `Trade`, its whole revenue, flatly, and what its segments sell to each
    other only inside them. Summed over the packaging segment that is 5 m, near enough to its
    revenue to stand beside it."""
    lines = {
        "x:Trade": {"x:Packaging": 17935, "x:Paper": 1638, "x:Corporate": 222},
        "x:Intersegment": {"x:Packaging": 48, "x:Corporate": 394},
    }
    facts = [
        fact(REV, 19795, **YEAR),
        fact(REV, 19795, {PROD: "x:Trade"}, **YEAR),
        fact(REV, 17983, {BIZ: "x:Packaging"}, **YEAR),
        fact(REV, 1638, {BIZ: "x:Paper"}, **YEAR),
        fact(REV, 174, {BIZ: "x:Corporate"}, **YEAR),
        *crossed(REV, PROD, BIZ, lines),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, PROD) == {"x:Trade": 19795}
    assert served_split(out, BIZ) == {"x:Packaging": 17983, "x:Paper": 1638, "x:Corporate": 174}
    # A small business sold only inside the company comes to its eliminations: both are lines.
    facts = [
        fact(REV, 19795, **YEAR),
        fact(REV, 48, {BIZ: "x:Logistics"}, **YEAR),
        *crossed(REV, BIZ, PROD, {"x:Packaging": {"x:Boxes": 17983, "x:Board": 1812}}),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, BIZ) == {"x:Packaging": 19795, "x:Logistics": 48}


def test_our_sums_never_stand_in_for_a_line_they_are_no_part_of() -> None:
    """Teva FY2025 states its revenue in four lines, and three of its medicines in Europe happen to
    come to its licences."""
    stated = {"x:Product": 14605, "x:Distribution": 1551, "x:License": 678, "x:Other": 423}
    medicines = {
        "x:Generics": {"x:Europe": 4044, "x:US": 3657},
        "x:Ajovy": {"x:Europe": 270, "x:US": 295},
        "x:Respiratory": {"x:Europe": 227},
        "x:Copaxone": {"x:Europe": 181, "x:US": 255},
        "x:Austedo": {"x:US": 2217},
    }
    facts = [
        fact(REV, 17257, **YEAR),
        *(fact(REV, value, {PROD: line}, **YEAR) for line, value in stated.items()),
        *crossed(REV, PROD, BIZ, medicines),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, PROD) == stated


def test_what_stands_in_for_a_line_comes_to_it() -> None:
    """SSR Mining FY2023 states its four mines, 1,427 m, its revenue. Puna's concentrates, 270 m of
    its 282 m, make them its revenue from contracts, 1,415 m, and Puna lost its place."""
    mines = {"x:Copler": 4424, "x:Marigold": 5382, "x:Seabee": 1643, "x:Puna": 2819}
    sales = {
        "x:Puna mine": {"x:Concentrate": 2704, "x:Other": 115},
        "x:Copler mine": {"x:Other": 35},
    }
    facts = [
        fact(REV, 14153, **YEAR),
        fact("Revenues", 14268, **YEAR),
        *(fact("Revenues", value, {BIZ: mine}, **YEAR) for mine, value in mines.items()),
        *crossed(REV, BIZ, PROD, sales),
    ]
    concepts = [*CONCEPTS, ConceptSpec("revenue", "Revenues", 90)]
    out = segment_facts_from(instance(facts), AXES, concepts)
    assert served_split(out, BIZ) == mines


def test_a_sum_of_next_to_nothing_is_no_evidence_either() -> None:
    """POSCO Future M FY2024 (corp code 00155276) states its three businesses, 3,699,944 m won, its
    revenue, and again by country under other names. With what two of them sell to Europe, 133 m,
    they still added up, and each business was then what it sells to Europe."""

    def figure(line: str, value: float, country: str | None = None) -> segments._Candidate:
        over = None if country is None else PLACE
        year = "annual", "2024-01-01", "2024-12-31", value, "KRW", ""
        return segments._Candidate(BIZ, line, over, country, REV, "revenue", *year)

    def judged(
        lines: Sequence[segments._Candidate], strictly: bool = False
    ) -> tuple[tuple[bool, int], frozenset[str]]:
        """Every line where they all add up, else the three stated ones, where they are there."""
        stated = [c for c in lines if not c.member_code.endswith(" b")]
        for served in (lines, stated):
            if abs(sum(c.value for c in served) - 3_699_944) <= 370:
                return (True, len(served)), frozenset(c.member_code for c in served)
        return (False, 0), frozenset()

    plain = [figure("Energy", 2339854), figure("Lime", 852665), figure("Refractories", 507425)]
    cells = [
        figure("Lime b", 802732, "KR"), figure("Lime b", 80, "DE"),
        figure("Refractories b", 480242, "KR"), figure("Refractories b", 53, "DE"),
    ]  # fmt: skip
    sums = segments._marginals([*plain, *cells], judged=judged)
    assert {c.member_code: c.value for c in sums if c.axis == BIZ} == {
        "Lime b": 802812, "Refractories b": 480295,
    }  # fmt: skip


def test_one_row_that_nearly_fills_a_gap_is_no_reading() -> None:
    """A Korean steel maker's four lines (corp code 00172680, FY2024) miss its revenue by 4%, and
    are named once plainly and once inside its countries. Its sales to China filled the gap to
    within half a percent, and were served as its lines."""
    stated = {"x:Cold a": 374063, "x:Printed a": 219669, "x:Energy a": 96592, "x:Building a": 65255}
    by_country = {
        "x:Cold b": {"country:KR": 251445, "country:CN": 37134, "country:JP": 65120},
        "x:Printed b": {"country:KR": 83775, "country:CN": 3, "country:VN": 167123},
        "x:Energy b": {"country:KR": 32654, "country:US": 88984},
        "x:Building b": {"country:KR": 30234},
    }
    facts = [
        fact(REV, 788844, **YEAR),
        *(fact(REV, value, {BIZ: line}, **YEAR) for line, value in stated.items()),
        *crossed(REV, BIZ, PLACE, by_country),
    ]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    assert (
        not {"x:Cold b", "x:Printed b"} & set(served_split(out, BIZ))
        or served_split(out, BIZ)["x:Cold b"] == 251445 + 37134 + 65120
    )


def test_a_line_stated_only_in_parts_joins_the_lines_that_come_to_a_subtotal() -> None:
    """UPS FY2025 states its two package segments, what they come to, and its supply chain only by
    kind of service."""
    supply = {"x:Supply chain": {"x:Forwarding": 3000, "x:Logistics": 6500, "x:Other": 1066}}
    facts = [
        fact(REV, 88661, **YEAR),
        fact(REV, 78095, {"srt:ConsolidationItemsAxis": "x:Packages"}, **YEAR),
        *(
            fact(REV, value, {BIZ: line, "srt:ConsolidationItemsAxis": "x:Packages"}, **YEAR)
            for line, value in {"x:Domestic": 59519, "x:International": 18576}.items()
        ),
        *crossed(REV, BIZ, PROD, supply),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, BIZ) == {
        "x:Domestic": 59519, "x:International": 18576, "x:Supply chain": 10566,
    }  # fmt: skip


def test_a_line_s_parts_stand_in_for_it_beside_another_row_s() -> None:
    """Trinity FY2025 states manufacturing (952 m) and railcar leasing and services (1,205 m), and
    what the leasing segment's revenue is made of. The other segment's railcars, 1,303 m, are more
    than the leasing line and say nothing about its parts. H&R Block's row holds a line of its own
    beside them, less than the line they stand in for."""
    stated = {"x:Manufacturing": 9521, "x:Leasing and services": 12048}
    parts = {"x:Leasing": 9191, "x:Maintenance": 2466, "x:Digital": 391}
    facts = [
        fact(REV, 21569, **YEAR),
        *(fact(REV, value, {PROD: line}, **YEAR) for line, value in stated.items()),
        *crossed(REV, PROD, BIZ, {line: {"x:Leasing": value} for line, value in parts.items()}),
        *crossed(REV, PROD, BIZ, {"x:Railcars": {"x:Rail": 13025}, "x:Fees": {"x:Leasing": 3000}}),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, PROD) == {"x:Manufacturing": 9521, **parts}


def test_sums_that_only_come_near_never_replace_lines_that_add_up() -> None:
    """Light & Wonder FY2022 states services and products, its revenue. The machines and tables it
    sells inside its gaming segment come to 6 m less than its products."""
    lines = {
        "x:Operations": {"x:Gaming": 635},
        "x:Machines": {"x:Gaming": 522},
        "x:Systems": {"x:Gaming": 255},
        "x:Tables": {"x:Gaming": 189},
        "x:Platforms": {"x:SciPlay": 671},
        "x:Consumer": {"x:SciPlay": 0},
        "x:Progressive": {"x:Gaming": 23},
    }
    facts = [
        fact(REV, 2512, **YEAR),
        fact(REV, 1795, {PROD: "x:Service"}, **YEAR),
        fact(REV, 717, {PROD: "x:Product"}, **YEAR),
        *crossed(REV, PROD, BIZ, lines),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, PROD) == {"x:Service": 1795, "x:Product": 717}


def test_lines_short_of_the_total_are_not_made_up_with_some_of_another_list() -> None:
    """Buenaventura FY2024 states its six mines, 99% of its revenue, on the axis its metals are
    crossed with by country. Four mines with the US and Europe came to 99.9%."""
    mines = {"x:Colquijirca": 4379, "x:Julcani": 477, "x:Yumpag": 3264, "x:La Zanja": 387,
             "x:Tambomayo": 1224, "x:Orcopampa": 1695}  # fmt: skip
    metals = {
        "x:Metals": {"country:PE": 7929, "country:US": 2067, "x:Europe": 960, "x:Asia": 583},
        "x:Services": {"country:PE": 70},
    }
    facts = [
        fact(REV, 11546, **YEAR),
        *(fact(REV, value, {PLACE: mine}, **YEAR) for mine, value in mines.items()),
        *crossed(REV, PROD, PLACE, metals),
    ]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    served = set(served_split(out, PLACE))
    assert not (served & set(mines) and served & {"country:US", "x:Europe", "x:Asia"})


def test_lines_may_be_made_up_with_sums_of_ours_that_add_up() -> None:
    # The US is stated plainly, and Europe and Asia only by product, with what they come to.
    abroad = {"x:Metals": {"x:Europe": 300, "x:Asia": 200, "x:Abroad": 500}}
    facts = [
        fact(REV, 1000, **YEAR),
        fact(REV, 500, {PLACE: "country:US"}, **YEAR),
        *crossed(REV, PROD, PLACE, abroad),
    ]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    assert served_split(out, PLACE) == {"country:US": 500, "x:Europe": 300, "x:Asia": 200}


def test_lines_may_be_made_up_with_all_the_sums_there_are() -> None:
    # A line of another list, Texas, is what stands beside them, and nothing of ours is left out.
    abroad = {"x:Metals": {"x:Europe": 300, "x:Asia": 197}}
    facts = [
        fact(REV, 1000, **YEAR),
        fact(REV, 500, {PLACE: "country:US"}, **YEAR),
        fact(REV, 100, {PLACE: "x:Texas"}, **YEAR),
        *crossed(REV, PROD, PLACE, abroad),
    ]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    assert served_split(out, PLACE) == {"country:US": 500, "x:Europe": 300, "x:Asia": 197}


def test_sums_of_ours_that_come_near_by_themselves_mix_nothing() -> None:
    places = {"x:Metals": {"country:US": 600, "x:Europe": 397, "x:Germany": 150}}
    facts = [
        fact(REV, 1000, **YEAR),
        fact(REV, 100, {PLACE: "x:Texas"}, **YEAR),
        *crossed(REV, PROD, PLACE, places),
    ]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    assert served_split(out, PLACE) == {"country:US": 600, "x:Europe": 397}


def test_parts_that_miss_their_line_by_rounding_replace_it() -> None:
    # In tens: three kinds of service, 8,990, for the 9,000 the filing states.
    services = {"x:Repairs": {"x:Shops": 3330}, "x:Rental": {"x:Shops": 3330},
                "x:Advice": {"x:Shops": 2330}}  # fmt: skip
    facts = [
        fact(REV, 10000, **YEAR),
        fact(REV, 9000, {PROD: "x:Service"}, **YEAR),
        fact(REV, 1000, {PROD: "x:Product"}, **YEAR),
        *crossed(REV, PROD, BIZ, services),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    parts = {"x:Repairs": 3330, "x:Rental": 3330, "x:Advice": 2330}
    assert served_split(out, PROD) == {**parts, "x:Product": 1000}


def test_two_whole_splits_the_filing_states_are_never_mixed() -> None:
    """ACI Worldwide FY2023 states its revenue by product and by kind of fee. Its fees by segment
    carry other names for two of them, and lines of both splits with one came to 5 m less."""
    products = {"x:Bills": 685912, "x:Digital": 2792, "x:Fraud": 63503, "x:Issuing": 420799,
                "x:Merchants": 150616, "x:Real time": 128957}  # fmt: skip
    fees = {"x:Licences": 321224, "x:Upkeep": 205068, "x:Hosted": 849147, "x:Advice": 77140}
    by_segment = {
        "x:Services": {"x:Banks": 75049, "x:Merchants division": 2091},
        "x:Hosting": {"x:Banks": 39803, "x:Billers": 685816, "x:Merchants division": 123528},
    }
    facts = [
        fact(REV, 1452579, **YEAR),
        *(fact(REV, v, {PROD: line}, **YEAR) for line, v in {**products, **fees}.items()),
        *crossed(REV, PROD, BIZ, by_segment),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, PROD) == products
    second = {f.member_code: f.value for f in out if f.axis == PROD and f.partition_id == 2}
    assert second == fees


def test_a_small_line_beside_lines_that_add_up_does_not_undo_them() -> None:
    """Hasbro FY2023 states four groups of brands, its revenue, and 0.5 m beside them. Two of the
    four with three lines of its segments came to 14 m less, and were served. In
    tenths of a million."""
    brands = {"x:Franchise": 32565, "x:Partner": 6878, "x:Portfolio": 5218, "x:Films": 5372}
    lines = {
        "x:Tabletop": {"x:Wizards": 10725},
        "x:Digital": {"x:Wizards": 3851},
        "x:Television": {"x:Entertainment": 5755},
        "x:Family": {"x:Entertainment": 838},
        "x:Music": {"x:Entertainment": 0},
    }
    facts = [
        fact(REV, 50033, **YEAR),
        fact(REV, 5, {PROD: "x:Other films"}, **YEAR),
        *(fact(REV, value, {PROD: line}, **YEAR) for line, value in brands.items()),
        *crossed(REV, PROD, BIZ, lines),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, PROD) == brands


def test_a_line_that_comes_to_nothing_bears_no_split_out() -> None:
    """Kelly FY2022: its whole revenue stated as `Service`, and a line that is zero in one segment,
    were a split of two that added up exactly. Its businesses, 0.1% over, are the split."""
    lines = {
        "x:Staffing": {"x:Office": 2600, "x:School": 1000},
        "x:Outcome": {"x:Office": 817, "x:School": 0},
        "x:Talent": {"x:Office": 549, "x:School": 0},
    }
    facts = [
        fact(REV, 4960, **YEAR),
        fact(REV, 4960, {PROD: "x:Service"}, **YEAR),
        *crossed(REV, PROD, BIZ, lines),
        *crossed(REV, PROD, GEO, {"x:Talent": {"country:US": 0}, "x:Outcome": {"country:US": 0}}),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, PROD) == {"x:Staffing": 3600, "x:Outcome": 817, "x:Talent": 549}


def test_a_line_of_one_cell_may_carry_the_split_above_the_revenue() -> None:
    """Southern Company FY2019 states its two electric businesses inside its electricity revenue
    only. With its gas they are 2.7% over the revenue, by what they sell each other, and its
    goodwill, of which the largest has none, says the three are one split."""
    power = {"x:Utilities": {"x:Electricity": 15569}, "x:Wholesale": {"x:Electricity": 1938}}
    good = {"x:Utilities": {"x:Electricity": 0}, "x:Wholesale": {"x:Electricity": 200}}
    facts = [
        fact(REV, 20745, **YEAR),
        fact(REV, 3792, {BIZ: "x:Gas"}, **YEAR),
        *crossed(REV, BIZ, PROD, power),
        fact(COST, 5200, **YEAR),
        fact(COST, 5000, {BIZ: "x:Gas"}, **YEAR),
        *crossed(COST, BIZ, PROD, good),
    ]
    out = segment_facts_from(instance(facts), AXES, WITH_COST)
    assert served_split(out, BIZ) == {"x:Utilities": 15569, "x:Wholesale": 1938, "x:Gas": 3792}


def test_a_line_two_grids_state_is_counted_once_where_neither_adds_up() -> None:
    # Profit has no total. Pulp's is stated by place and by product, and paper's by product alone.
    by_place = {"x:Pulp": {"country:US": 30, "country:DE": 20}}
    by_product = {"x:Pulp": {"x:Hard": 44}, "x:Paper": {"x:Fine": 7, "x:Board": 5}}
    facts = [
        fact(REV, 100, **YEAR),
        fact(REV, 80, {BIZ: "x:Pulp"}, **YEAR),
        fact(REV, 20, {BIZ: "x:Paper"}, **YEAR),
        *crossed("OperatingIncomeLoss", BIZ, PLACE, by_place),
        *crossed("OperatingIncomeLoss", BIZ, PROD, by_product),
    ]
    out = segment_facts_from(instance(facts), THREE_AXES, CONCEPTS)
    assert served_split(out, BIZ, "operating_income") == {"x:Pulp": 50, "x:Paper": 12}


def test_a_metric_with_no_total_is_summed_over_the_rows_revenue_is() -> None:
    revenue = {
        "x:PulpMember": {"x:AllMember": 60, "x:HomeMember": 10, "x:AbroadMember": 50},
        "x:PaperMember": {"x:AllMember": 40, "x:HomeMember": 30, "x:AbroadMember": 10},
    }
    profit = {
        "x:PulpMember": {"x:AllMember": 9, "x:HomeMember": 2, "x:AbroadMember": 7},
        "x:PaperMember": {"x:AllMember": 4, "x:HomeMember": 3, "x:AbroadMember": 1},
    }
    facts = [
        fact(REV, 100, **YEAR),
        *crossed(REV, BIZ, PROD, revenue),
        *crossed("OperatingIncomeLoss", BIZ, PROD, profit),
    ]
    out = segment_facts_from(instance(facts), AXES, CONCEPTS)
    assert served_split(out, BIZ, "operating_income") == {"x:PulpMember": 9, "x:PaperMember": 4}


def test_a_marginal_that_reconciles_only_to_its_parent_is_dropped() -> None:
    # Alphabet: the cells sum to Google Services, not to the company.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 402836, **YEAR),
                fact(REV, 342721, {GRID_CELL: "x:ServicesMember"}, **YEAR),
                fact(REV, 58578, {GRID_CELL: "x:CloudMember"}, **YEAR),
                fact(REV, 1537, {GRID_CELL: "x:BetsMember"}, **YEAR),
                fact(
                    REV,
                    224532,
                    {GRID_CELL: "x:ServicesMember", GRID_PARENT: "x:SearchMember"},
                    **YEAR,
                ),
                fact(
                    REV,
                    118189,
                    {GRID_CELL: "x:ServicesMember", GRID_PARENT: "x:YouTubeMember"},
                    **YEAR,
                ),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert len([f for f in out if f.parent_member is None]) == 3
    assert len([f for f in out if f.parent_member is not None]) == 2


def test_a_filed_flat_member_keeps_its_filed_value() -> None:
    out = segment_facts_from(
        instance(
            [
                fact(REV, 150, **YEAR),
                fact(REV, 100, {GRID_CELL: "x:UpstreamMember"}, **YEAR),
                fact(REV, 50, {GRID_CELL: "x:DownstreamMember"}, **YEAR),
                fact(REV, 40, {GRID_PARENT: "country:US", GRID_CELL: "x:UpstreamMember"}, **YEAR),
                fact(
                    REV, 50, {GRID_PARENT: "srt:NonUsMember", GRID_CELL: "x:UpstreamMember"}, **YEAR
                ),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    up = [f for f in out if f.parent_member is None and f.member_code == "x:UpstreamMember"]
    assert len(up) == 1 and up[0].value == 100


# ── Port fidelity: the places where Python and JavaScript differ by default ────────────────────


def test_sums_add_left_to_right_like_javascript() -> None:
    # `sum()` compensates since Python 3.12; JS does not. 0.1 + 0.2 + 0.3 is 0.6000000000000001 in
    # JS and plain left-to-right addition, 0.6 under compensation.
    assert segments._add_up([0.1, 0.2, 0.3]) == 0.1 + 0.2 + 0.3 != 0.6


def test_the_subset_search_matches_brute_force_mask_order() -> None:
    # The edge enumerated masks from 1 upward and kept the first with the most members, then the
    # fewest generated codes. Compare against that enumeration on a case with ties.
    members = [("x:udf_a", 30.0), ("x:A", 30.0), ("x:B", 70.0), ("x:udf_b", 70.0), ("x:C", 100.0)]

    def brute(ms: list[tuple[str, float]], target: float) -> list[int] | None:
        best: list[int] | None = None
        best_gen = 0
        for mask in range(1, 1 << len(ms)):
            idx = [i for i in range(len(ms)) if mask >> i & 1]
            s = 0.0
            for i in idx:
                s += ms[i][1]
            if abs(s - target) > segments._tolerance(target):
                continue
            gen = sum(1 for i in idx if ":udf_" in ms[i][0])
            if best is None or len(idx) > len(best) or (len(idx) == len(best) and gen < best_gen):
                best, best_gen = idx, gen
        return best

    for target in (100.0, 130.0, 200.0, 300.0, 1.0):
        assert segments._max_subset_summing_to(members, target) == brute(members, target)


def test_the_parser_strips_like_javascript_trim() -> None:
    contexts = segments.parse_contexts(
        '<context id="c1"><entity><segment><xbrldi:explicitMember dimension="\ufeffa:Axis">'
        "\u00a0a:M\u00a0</xbrldi:explicitMember></segment></entity><period>"
        "<instant>\ufeff2025-06-30 </instant></period></context>"
    )
    assert contexts["c1"].dims == {"a:Axis": "a:M"} and contexts["c1"].instant == "2025-06-30"


def test_equal_priority_axes_are_ordered_as_locale_compare_orders_them() -> None:
    # Codepoint order puts "B" before "a"; ICU's root collation compares letters case-blind first
    # and punctuation before letters. The expected order is Node 20's `localeCompare`, checked
    # 2026-11-09.
    keys = sorted(
        ["x:bAxis", "x:Aaxis", "x:aAxis", "x:B-Axis", "x:1Axis"], key=segments._collation_key
    )
    assert keys == ["x:1Axis", "x:aAxis", "x:Aaxis", "x:B-Axis", "x:bAxis"]
    names = [
        "a_b",
        "a-b",
        "a:b",
        "a.b",
        "a0",
        "ab",
        "aB",
        "Ab",
        "AB",
        "ifrs_full:X",
        "ifrs-full:SegmentsAxis",
    ]
    assert sorted(reversed(names), key=segments._collation_key) == [
        *names[:9],
        "ifrs_full:X",
        names[10],
    ]


# ── Finding the instance ───────────────────────────────────────────────────────────────────────


def test_instance_names_cover_both_eras_and_no_linkbase() -> None:
    assert segments.is_instance_name("aapl-20250628_htm.xml")
    assert segments.is_instance_name("aapl-20150926.xml")
    for name in (
        "aapl-20150926_cal.xml",
        "aapl-20150926_lab.xml",
        "FilingSummary.xml",
        "x.xsd",
        "x.xml",
    ):
        assert not segments.is_instance_name(name)


def test_index_json_gives_the_shortest_instance_and_its_size() -> None:
    body = json.dumps(
        {
            "directory": {
                "item": [
                    {"name": "aep-20151231_cal.xml", "size": "100"},
                    {"name": "aep-20151231a-20151231.xml", "size": "5"},
                    {"name": "aep-20151231.xml", "size": "133922045"},
                    {"name": "FilingSummary.xml", "size": ""},
                ]
            }
        }
    )
    name, size = segments.instance_from_index_json(body) or ("", None)
    assert name == "aep-20151231.xml" and size == 133922045
    assert instance_is_too_large(size)


def test_an_incomplete_or_unreadable_index_json_falls_through_to_the_html() -> None:
    # Diageo's FY2025 20-F: `index.json` lists the zip and three empty index files, not the
    # instance.
    diageo = json.dumps(
        {"directory": {"item": [{"name": "0000835403-25-000026-xbrl.zip", "size": "9"}]}}
    )
    assert segments.instance_from_index_json(diageo) is None
    assert segments.instance_from_index_json("<html>") is None
    assert segments.instance_from_index_json(json.dumps({"directory": {"item": [None]}})) is None
    html = (
        '<a href="/Archives/edgar/data/835403/000083540325000026/deo-20250630_htm.xml">x</a>'
        '<a href="/Archives/edgar/data/835403/000083540325000026/deo-20250630_lab.xml">x</a>'
    )
    assert segments.instance_from_index_html(html) == "deo-20250630_htm.xml"
    assert segments.instance_from_index_html("<html></html>") is None


INDEX_PAGES = Path(__file__).parents[1] / "fixtures" / "sec"


@pytest.mark.parametrize(
    ("page", "filers", "instance"),
    [
        # Each page answered at the CIK the security holds now, and names the old one.
        ("index_0001493152-23-007836_at_2136387.htm", [1862461], "form40-f_htm.xml"),
        ("index_0001356576-21-000045_at_1625297.htm", [1356576], "supn-20210331_htm.xml"),
    ],
)
def test_the_html_index_names_the_cik_a_filing_was_filed_under(
    page: str, filers: list[int], instance: str
) -> None:
    html = (INDEX_PAGES / page).read_text()
    assert segments.filers_from_index_html(html) == filers
    assert segments.instance_from_index_html(html) == instance


def test_only_a_filer_holds_the_documents() -> None:
    """A `Subject` or `Filed by` company is on the page too, and its directory has no copy. A name
    carrying parentheses of its own must not end the match early."""

    def block(name: str, role: str, cik: str) -> str:
        return (
            f'<span class="companyName">{name} ({role})\n <acronym title="Central Index Key">'
            f'CIK</acronym>: <a href="/cgi-bin/browse-edgar?CIK={cik}&amp;action=getcompany">'
            f"{cik} (see all company filings)</a></span>"
        )

    html = (
        block("TARGET CO", "Subject", "0000000011")
        + block("AGENT LLC", "Filed by", "0000000022")
        + block("HOLDINGS CORP (DE)", "Filer", "0000000033")
        + block("HOLDINGS CORP (DE)", "Filer", "0000000033")
        + block("CO-REGISTRANT INC", "Filer", "0000000044")
    )
    assert segments.filers_from_index_html(html) == [33, 44]
    assert segments.filers_from_index_html("<html></html>") == []


#: Instance names filing agents gave, each from a filing the edge recorded as having no instance
#: (read on the Dagster lane's first wave, 2026-11-14).
AGENT_NAMED = [
    "scco-20260930x10q_htm.xml",  # Toppan Merrill
    "form10-q_htm.xml",  # M2 Compliance
    "bomn20260930_10q_htm.xml",  # RDG
    "desp20260930_10q_htm.xml",
    "lwg_10q-093026_htm.xml",
    "actuate_i10q-093026_htm.xml",
]


@pytest.mark.parametrize("name", AGENT_NAMED)
def test_an_instance_a_filing_agent_named_is_found_in_both_listings(name: str) -> None:
    """The edge's dated rule rejects every one of these, so the filing read as having no
    instance, permanently. 7 of the first 11 such filings read carried segments."""
    assert not segments.is_instance_name(name), "the edge's rule must stay as it was"
    stem = name.removesuffix("_htm.xml")
    body = json.dumps(
        {
            "directory": {
                "item": [
                    {"name": "0001104659-26-120639-xbrl.zip", "size": "900"},
                    {"name": "FilingSummary.xml", "size": "40"},
                    {"name": "scco-20260930.xsd", "size": "50"},
                    {"name": "scco-20260930_cal.xml", "size": "60"},
                    {"name": "scco-20260930_lab.xml", "size": "70"},
                    {"name": name, "size": "5010000"},
                    {"name": f"{stem}.htm", "size": "2000000"},
                ]
            }
        }
    )
    assert segments.instance_from_index_json(body) == (name, 5010000)
    html = (
        f'<a href="/Archives/edgar/data/1001838/000110465926120639/{name}">x</a>'
        '<a href="/Archives/edgar/data/1001838/000110465926120639/scco-20260930_def.xml">x</a>'
        '<a href="/Archives/edgar/data/1001838/000110465926120639/FilingSummary.xml">x</a>'
    )
    assert segments.instance_from_index_html(html) == name


def test_the_edge_s_dated_name_still_wins_when_both_kinds_are_listed() -> None:
    """Every filing the edge read must pick the same file. The agent-style name here is SHORTER
    than the dated one, so a rule ranking all candidates by length together would pick it."""
    body = json.dumps(
        {
            "directory": {
                "item": [
                    {"name": "q_htm.xml", "size": "10"},
                    {"name": "aapl-20250628_htm.xml", "size": "960000"},
                ]
            }
        }
    )
    assert segments.instance_from_index_json(body) == ("aapl-20250628_htm.xml", 960000)
    html = '<a href="/x/q_htm.xml">x</a><a href="/x/aapl-20250628_htm.xml">x</a>'
    assert segments.instance_from_index_html(html) == "aapl-20250628_htm.xml"


def test_two_extracted_instances_and_no_dated_one_are_no_instance() -> None:
    """SEC extracts one instance per inline XBRL filing; two would mean we cannot tell which is
    the company's, so the filing reads as it did before rather than as a guess."""
    body = json.dumps(
        {
            "directory": {
                "item": [
                    {"name": "a10q_htm.xml", "size": "1"},
                    {"name": "ex99_htm.xml", "size": "2"},
                ]
            }
        }
    )
    assert segments.instance_from_index_json(body) is None
    assert (
        segments.instance_from_index_html(
            '<a href="/x/a10q_htm.xml">x</a><a href="/x/ex99_htm.xml">x</a>'
        )
        is None
    )
    # A name listed twice is still one instance.
    twice = json.dumps(
        {
            "directory": {
                "item": [
                    {"name": "a10q_htm.xml", "size": "1"},
                    {"name": "a10q_htm.xml", "size": "9"},
                ]
            }
        }
    )
    assert segments.instance_from_index_json(twice) == ("a10q_htm.xml", 1)
    # A linkbase is never an instance, whatever it ends with.
    assert not segments.is_extracted_instance_name("form10-q_htm_cal.xml")


def test_an_unknown_size_is_not_a_zero_size() -> None:
    body = json.dumps({"directory": {"item": [{"name": "x-20250630_htm.xml", "size": ""}]}})
    assert segments.instance_from_index_json(body) == ("x-20250630_htm.xml", None)


# ── Rules the edge's checks never exercised, each found by mutating this port ──────────────────


def test_period_type_windows_are_inclusive_at_both_ends() -> None:
    def days(n: int) -> str | None:
        return period_type_for("2025-01-01", (date(2025, 1, 1) + timedelta(days=n)).isoformat())

    assert [days(n) for n in (83, 84, 98, 99)] == [None, "quarter", "quarter", None]
    assert [days(n) for n in (357, 358, 372, 373)] == [None, "annual", "annual", None]


def test_the_tolerance_is_half_a_percent_inclusive_with_a_floor_of_one() -> None:
    assert set(assign_partitions([("A", 600.0), ("B", 405.0)], 1000).values()) == {1}
    assert set(assign_partitions([("A", 600.0), ("B", 405.5)], 1000).values()) == {0}
    assert set(assign_partitions([("A", 6.0), ("B", 5.0)], 10).values()) == {1}
    assert set(assign_partitions([("A", 6.0), ("B", 5.5)], 10).values()) == {0}


def split(members: list[tuple[str, float]], total: float, number: int = 1) -> set[str]:
    return {code for code, n in assign_partitions(members, total).items() if n == number}


def test_a_split_that_adds_up_exactly_wins_over_one_that_comes_close() -> None:
    """HP FY2018: the US (20,602) is a country of the Americas, and near enough to EMEA to stand in
    for it. SpaceX Q3 2025: `Product` (430) for `Advertising` (454)."""
    hp = [("Americas", 25_644.0), ("US", 20_602.0), ("EMEA", 20_470.0), ("APJ", 12_358.0)]
    assert split([(c, v * 1e6) for c, v in hp], 58_472e6) == {"Americas", "EMEA", "APJ"}
    spacex = [
        ("Product", 430.0), ("Launch", 1_000.0), ("Development", 666.0), ("Consumer", 1_986.0),
        ("Enterprise", 1_111.0), ("Advertising", 454.0), ("Solutions", 359.0), ("Service", 5_146.0),
    ]  # fmt: skip
    millions = [(c, v * 1e6) for c, v in spacex]
    assert split(millions, 5_576e6) == {
        "Launch", "Development", "Consumer", "Enterprise", "Advertising", "Solutions",
    }  # fmt: skip
    assert split(millions, 5_576e6, 2) == {"Product", "Service"}


def test_a_line_too_many_is_left_out_of_a_split_that_adds_up_without_it() -> None:
    """Smithfield: the segments, and `Intersegment sales` (21) within half a percent of them."""
    lines = [("Packaged", 2_100e6), ("Fresh", 1_700e6), ("Hogs", 538e6), ("Intersegment", 21e6)]
    assert split(lines, 4_338e6) == {"Packaged", "Fresh", "Hogs"}


def test_a_line_that_rounding_explains_stays() -> None:
    """Three lines in tenths of a million that miss their total by 0.1: the third IS 0.1."""
    lines = [("A", 120.5e6), ("B", 81.4e6), ("Other", 0.1e6)]
    assert split(lines, 201.9e6) == {"A", "B", "Other"}
    # The same figures stated to the unit are not rounded, so the line is not one of them.
    exact = [("A", 120_500_001.0), ("B", 81_400_001.0), ("Other", 100_000.0)]
    assert split(exact, 201_900_002.0) == {"A", "B"}


def _millions(
    concept: str,
    axis: str,
    lines: Mapping[str, float],
    dims: dict[str, str] | None = None,
    **kw: Any,
) -> list[dict[str, Any]]:
    return [
        fact(concept, v * 1e6, {axis: f"x:{m}", **(dims or {})}, **kw) for m, v in lines.items()
    ]


def _served(out: list[SegmentFact], metric: str) -> dict[str, tuple[float, float | None]]:
    """The first split of a metric: each line, and the total it is held to, in millions."""
    return {
        f.member_code.split(":")[-1]: (f.value / 1e6, f.reconciled_to and f.reconciled_to / 1e6)
        for f in parts([f for f in out if f.metric_code == metric], 1)
    }


OTHERS = [
    ConceptSpec("goodwill", "Goodwill", 100),
    ConceptSpec("total_assets", "Assets", 100),
    ConceptSpec("cost_of_revenue", "CostOfRevenue", 100),
]


def test_a_split_is_held_to_the_total_its_lines_add_up_to() -> None:
    """Commercial Metals, Q3 FY2024: with `CorporateAndOther` the lines are its revenue exactly, and
    near the total of the three operating segments, which their qualifier offers first. Goodwill
    names two segments of old, so it places more lines and its split has no place for corporate."""
    ops = {"srt:ConsolidationItemsAxis": "us-gaap:OperatingSegmentsMember"}
    steel = {"NorthAmerica": 1_671.358, "Europe": 208.806, "Emerging": 188.593}
    goodwill = {"Recycling": 0.0, "Mills": 0.0, "NorthAmerica": 117.373, "Europe": 4.115}
    out = segment_facts_from(
        instance(
            [
                fact("Goodwill", 383.9e6, instant=Q_END),
                *_millions("Goodwill", BIZ, goodwill | {"Emerging": 262.412}, instant=Q_END),
                fact(REV, 2_078.485e6),
                fact(REV, 2_068.757e6, ops),
                *_millions(REV, BIZ, steel | {"CorporateAndOther": 9.728}, ops),
            ]
        ),
        AXES,
        [*CONCEPTS, *OTHERS],
    )
    served = _served(out, "revenue")
    assert set(served) == {"NorthAmerica", "Europe", "Emerging", "CorporateAndOther"}
    assert {total for _, total in served.values()} == {2_078.485}


def test_the_other_metrics_keep_a_line_revenue_adds_up_without() -> None:
    """Qualcomm, Q4 FY2012: revenue is exact without the 20 m of `MaterialReconcilingItems`, which
    are 39,118 m of its 43,012 m of assets."""
    revenue = {"QCT": 12_141, "QTL": 6_327, "QWI": 633, "Other": 24, "Elimination": -4}
    assets = {"QCT": 2_278, "QTL": 63, "QSI": 1_424, "QWI": 129, "Reconciling": 39_118}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 19_121e6),
                *_millions(REV, BIZ, revenue | {"Reconciling": 20}),
                fact("Assets", 43_012e6, instant=Q_END),
                *_millions("Assets", BIZ, assets, instant=Q_END),
            ]
        ),
        AXES,
        [*CONCEPTS, *OTHERS],
    )
    assert set(_served(out, "revenue")) == set(revenue)
    assert {"QCT", "QTL", "QWI", "Reconciling"} <= set(_served(out, "total_assets"))


def test_a_metric_with_no_total_takes_a_line_swapped_and_keeps_one_left_out() -> None:
    """HP's regions: where an exact sum puts EMEA in the US's place, everything else said of them
    follows, for the US is a country of the Americas there too. The results are ours."""
    hp = {"Americas": 25_644, "US": 20_602, "EMEA": 20_470, "APJ": 12_358}
    results = {"Americas": 900, "US": 700, "EMEA": 500, "APJ": 300}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 58_472e6),
                *_millions(REV, BIZ, hp),
                *_millions("OperatingIncomeLoss", BIZ, results),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert set(_served(out, "operating_income")) == {"Americas", "EMEA", "APJ"}
    # Smithfield's, with a result for the sales its segments make to each other.
    segments_ = {"Packaged": 2_100, "Fresh": 1_700, "Hogs": 538, "Intersegment": 21}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 4_338e6),
                *_millions(REV, BIZ, segments_),
                *_millions("OperatingIncomeLoss", BIZ, dict.fromkeys(segments_, 7)),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    assert set(_served(out, "revenue")) == {"Packaged", "Fresh", "Hogs"}
    assert set(_served(out, "operating_income")) == set(segments_)


def test_a_metric_an_exact_split_would_break_up_keeps_its_own() -> None:
    """Tesla, 2025: `Services and other` (12,530 m) had given way to a second count of its energy
    sales, a quarter of a percent off. Its cost has one line for energy, and adds up."""
    revenue = {
        "AutomotiveSales": 65_821, "RegulatoryCredits": 1_993, "Leasing": 1_712,
        "Automotive": 69_526, "Energy": 12_771, "ServicesAndOther": 12_530,
        "EnergySales": 12_270, "SalesAndServices": 92_614, "EnergyLeasing": 501,
    }  # fmt: skip
    cost = {
        "AutomotiveSales": 56_267, "Leasing": 898, "Automotive": 57_165, "Energy": 8_969,
        "ServicesAndOther": 11_599,
    }  # fmt: skip
    out = segment_facts_from(
        instance(
            [
                fact(REV, 94_827e6, **YEAR),
                *_millions(REV, PROD, revenue, None, **YEAR),
                fact("CostOfRevenue", 77_733e6, **YEAR),
                *_millions("CostOfRevenue", PROD, cost, None, **YEAR),
            ]
        ),
        AXES,
        [*CONCEPTS, *OTHERS],
    )
    assert set(_served(out, "revenue")) == {
        "AutomotiveSales", "RegulatoryCredits", "Leasing", "EnergySales", "EnergyLeasing",
        "ServicesAndOther",
    }  # fmt: skip
    assert set(_served(out, "cost_of_revenue")) == {
        "AutomotiveSales", "Leasing", "Energy", "ServicesAndOther",
    }  # fmt: skip


def test_a_metric_follows_revenue_s_split_where_exactness_did_not_decide_it() -> None:
    """Apple states its cost of sales by product and service, and its revenue by product line. Its
    cost adds up too, and stays with revenue's split all the same: only a split that changed because
    another adds up exactly gives way."""
    revenue = {
        "iPhone": 209,
        "Mac": 33,
        "iPad": 28,
        "Wearables": 35,
        "Product": 305,
        "Service": 109,
    }
    out = segment_facts_from(
        instance(
            [
                fact(REV, 414e6),
                *_millions(REV, PROD, revenue),
                fact("CostOfRevenue", 221e6),
                *_millions("CostOfRevenue", PROD, {"Product": 194, "Service": 27}),
            ]
        ),
        AXES,
        [*CONCEPTS, *OTHERS],
    )
    assert set(_served(out, "revenue")) == {"iPhone", "Mac", "iPad", "Wearables", "Service"}
    assert set(_served(out, "cost_of_revenue")) == {"Service"}


def test_a_near_split_of_more_lines_is_not_given_up_for_another_split() -> None:
    """Alphabet comes near its revenue in five lines, a hedging gain apart; two others that add up
    to it exactly are another split, numbered after."""
    lines = [("Search", 224e6), ("YouTube", 40e6), ("Cloud", 58e6), ("Subscriptions", 48e6),
             ("Network", 31.3e6), ("Domestic", 190e6), ("Foreign", 210e6)]  # fmt: skip
    assert split(lines, 400e6) == {"Search", "YouTube", "Cloud", "Subscriptions", "Network"}
    assert split(lines, 400e6, 2) == {"Domestic", "Foreign"}
    # Nor for one line that is the whole: one line is no split.
    assert split([("Company", 1_000e6), ("Other", 3e6)], 1_000e6) == {"Company", "Other"}
    # And more lines than the search takes on stay as they were.
    many = [(f"M{n}", 100e6) for n in range(20)]
    assert len(split(many, 2_004e6)) == 20


def test_among_equal_splits_the_first_in_document_order_is_partition_one() -> None:
    # {A,B}, {B,C}, {A,D} and {C,D} all sum to 100; the edge's mask order finds {A,B} first.
    out = assign_partitions([("A", 60.0), ("B", 40.0), ("C", 60.0), ("D", 40.0)], 100)
    assert out == {"A": 1, "B": 1, "C": 2, "D": 2}


def test_when_two_buckets_place_as_many_members_the_first_one_s_split_is_shared() -> None:
    # Revenue places {A, B}, operating income {B, C}: two members each. The first bucket in document
    # order decides, so revenue's split is served and operating income inherits it.
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 60, {BIZ: "x:AMember"}),
                fact(REV, 40, {BIZ: "x:BMember"}),
                fact(REV, 50, {BIZ: "x:CMember"}),
                fact("OperatingIncomeLoss", 50),
                fact("OperatingIncomeLoss", 10, {BIZ: "x:AMember"}),
                fact("OperatingIncomeLoss", 20, {BIZ: "x:BMember"}),
                fact("OperatingIncomeLoss", 30, {BIZ: "x:CMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    served = {(f.metric_code, f.member_code) for f in out if f.partition_id == 1}
    assert served == {
        ("revenue", "x:AMember"),
        ("revenue", "x:BMember"),
        ("operating_income", "x:AMember"),
        ("operating_income", "x:BMember"),
    }


def test_equal_priority_axes_in_a_cross_tab_follow_locale_order() -> None:
    lower, upper = "x:aSegmentAxis", "x:BSegmentAxis"
    axes = [*AXES, AxisSpec(lower, "business", 95), AxisSpec(upper, "business", 95)]
    out = segment_facts_from(
        instance(
            [
                fact(REV, 100),
                fact(REV, 100, {upper: "x:PMember"}),
                fact(REV, 70, {upper: "x:PMember", lower: "x:CMember"}),
                fact(REV, 30, {upper: "x:PMember", lower: "x:DMember"}),
            ]
        ),
        axes,
        CONCEPTS,
    )
    nested = [f for f in out if f.parent_member is not None]
    # `localeCompare` puts "x:a..." before "x:B...", so `lower` is the enumerated axis.
    assert nested and all(f.axis == lower and f.parent_axis == upper for f in nested)


def test_the_member_s_own_concept_beats_a_higher_priority_concept_under_the_same_qualifier() -> (
    None
):
    ops = {"srt:ConsolidationItemsAxis": "us-gaap:OperatingSegmentsMember"}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1000, ops),
                fact("Revenues", 1004, ops),
                fact(REV, 600, {**ops, BIZ: "x:AMember"}),
                fact(REV, 400, {**ops, BIZ: "x:BMember"}),
            ]
        ),
        AXES,
        [*CONCEPTS, ConceptSpec("revenue", "Revenues", 120)],
    )
    placed = [f for f in out if f.partition_id > 0]
    assert len(placed) == 2 and all(f.reconciled_to == 1000 for f in placed)


EQUINOR_AXES = [
    AxisSpec(PROD, "product", 100),
    AxisSpec(BIZ, "business", 90),
    AxisSpec("srt:ConsolidationItemsAxis", "qualifier", 0, "us-gaap:OperatingSegmentsMember"),
]


def test_a_pinned_elimination_is_still_arithmetic_for_the_segment_column_total() -> None:
    # Equinor states the consolidated 106,462m and an elimination of -42,421m, both on the pinned
    # axis, and its segments sum to the difference, 148,883m. The elimination can never be a member,
    # and must still be recorded before the pin rejects it.
    qual = "srt:ConsolidationItemsAxis"
    ops = {qual: "us-gaap:OperatingSegmentsMember"}
    out = segment_facts_from(
        instance(
            [
                fact("Revenue", 106462),
                fact("Revenue", -42421, {qual: "us-gaap:IntersegmentEliminationMember"}),
                fact("Revenue", 100000, {**ops, BIZ: "x:ExplorationMember"}),
                fact("Revenue", 48883, {**ops, BIZ: "x:MarketingMember"}),
            ]
        ),
        EQUINOR_AXES,
        CONCEPTS,
    )
    placed = [f for f in out if f.partition_id > 0]
    assert len(placed) == 2 and all(f.reconciled_to == 148883 for f in placed)
    # The elimination is kept as a figure of its own, never a member of the split.
    [elimination] = [f for f in out if f.partition_id == 0]
    assert (elimination.member_code, elimination.value) == (
        "us-gaap:IntersegmentEliminationMember",
        -42421,
    )


def test_when_nothing_reconciles_the_narrow_derived_total_is_the_target() -> None:
    # The members (700 + 500 + a 300 corporate line) sum to no stated or derived total, so
    # precedence decides: the derived 1,200 (1,000 less a -200 elimination) comes before the plain
    # 1,000, and the subset that sums to it is the split. Against 1,000 it would be {A, C}.
    qual = "srt:ConsolidationItemsAxis"
    ops = {qual: "us-gaap:OperatingSegmentsMember"}
    out = segment_facts_from(
        instance(
            [
                fact(REV, 1000),
                fact(REV, -200, {qual: "us-gaap:IntersegmentEliminationMember"}),
                fact(REV, 700, {**ops, BIZ: "x:AMember"}),
                fact(REV, 500, {**ops, BIZ: "x:BMember"}),
                fact(REV, 300, {**ops, BIZ: "x:CMember"}),
            ]
        ),
        AXES,
        CONCEPTS,
    )
    placed = {f.member_code: f.reconciled_to for f in out if f.partition_id == 1}
    assert placed == {"x:AMember": 1200, "x:BMember": 1200}


# A FALLBACK TOTAL IS CONSULTED ONLY WHERE THE VOCABULARY PLACES NO REVENUE SPLIT (2026-11-26).
# Bank and utility totals added as ordinary concepts changed 24 filings that already had a split
# (Equinor's FY2023 target 155.9 bn -> 106.8 bn); as fallbacks they only fill a filing with none.
NET = "RevenuesNetOfInterestExpense"


def _vocabulary(fallback: tuple[ConceptSpec, ...]) -> segments.Vocabulary:
    return segments.Vocabulary(tuple(AXES), tuple(CONCEPTS), (), 20, fallback)


def test_a_fallback_total_gives_a_filing_with_no_split_its_split() -> None:
    xml = instance(
        [
            fact(NET, 100, **YEAR),
            fact(NET, 70, {BIZ: "x:BankingMember"}, **YEAR),
            fact(NET, 30, {BIZ: "x:MarketsMember"}, **YEAR),
        ]
    )
    assert not segments.places_a_revenue_split(segments.segment_facts(xml, _vocabulary(())))
    got = segments.segment_facts(xml, _vocabulary((ConceptSpec("revenue", NET, 60),)))
    placed = [f for f in got if f.metric_code == "revenue" and f.partition_id > 0]
    assert sorted(f.member_code for f in placed) == ["x:BankingMember", "x:MarketsMember"]
    assert {f.reconciled_to for f in placed} == {100}


def test_a_filing_that_places_a_split_keeps_exactly_what_it_placed() -> None:
    """The fixture makes the rules disagree: with the fallback merged in, a second split appears on
    the business axis; as a fallback it does not, because the product split already placed."""
    xml = instance(
        [
            fact(REV, 100, **YEAR),
            fact(REV, 60, prod("x:AMember"), **YEAR),
            fact(REV, 40, prod("x:BMember"), **YEAR),
            fact(NET, 80, **YEAR),
            fact(NET, 50, {BIZ: "x:BankingMember"}, **YEAR),
            fact(NET, 30, {BIZ: "x:MarketsMember"}, **YEAR),
        ]
    )
    fallback = (ConceptSpec("revenue", NET, 60),)
    base = segment_facts_from(xml, AXES, CONCEPTS)
    merged = segment_facts_from(xml, AXES, [*CONCEPTS, *fallback])
    assert merged != base, "the fixture must make the two rules disagree"
    assert segments.segment_facts(xml, _vocabulary(fallback)) == base


def test_a_fallback_split_of_a_small_part_of_the_company_is_not_its_split() -> None:
    """First Citizens FY2025: rail lease income by segment adds up to its own total, 11% of the
    bank's revenue. Where the filing states no revenue at all, the fallback's total stands."""
    lease = "OperatingLeaseLeaseIncome"
    by_segment = [
        fact(lease, 680, {BIZ: "fcnca:RailMember"}, **YEAR),
        fact(lease, 370, {BIZ: "fcnca:CommercialBankMember"}, **YEAR),
        fact(lease, 1050, **YEAR),
    ]
    vocabulary = _vocabulary((ConceptSpec("revenue", lease, 50),))
    bank = instance([fact(REV, 9541, **YEAR), *by_segment])
    assert not segments.places_a_split(segments.segment_facts(bank, vocabulary))
    # Its lines are still what the filing states of those segments, and are kept unplaced.
    assert [
        (f.member_code, f.value, f.partition_id, f.reconciled_to)
        for f in segments.segment_facts(bank, vocabulary)
    ] == [("fcnca:RailMember", 680, 0, None), ("fcnca:CommercialBankMember", 370, 0, None)]
    # The company's revenue is the largest it states with no dimension: not a segment's, and not
    # its revenue from contracts, whichever is filed first or ranks higher.
    total = "Revenues"
    plural = replace(vocabulary, concepts=(*CONCEPTS, ConceptSpec("revenue", total, 80)))
    two = [
        fact(REV, 90, {PROD: "fcnca:CardMember"}, **YEAR),
        fact(REV, 1500, **YEAR),
        fact(total, 9541, **YEAR),
    ]
    assert not segments.places_a_split(
        segments.segment_facts(instance([*two, *by_segment]), plural)
    )
    landlord = instance([fact(REV, 1080, **YEAR), *by_segment])
    assert segments.places_a_split(segments.segment_facts(landlord, vocabulary))
    gross = fact(REV, 3000, {"srt:ConsolidationItemsAxis": "x:BeforeMember"}, **YEAR)
    beside = instance([fact(REV, 1080, **YEAR), gross, *by_segment])
    assert segments.places_a_split(segments.segment_facts(beside, vocabulary))
    assert segments.places_a_split(segments.segment_facts(instance(by_segment), vocabulary))


def test_a_filing_whose_only_split_is_nested_still_consults_the_fallback() -> None:
    """The stock page serves FLAT splits. Cross-tab cells reconciled to their parent are placed
    without one, so a filing holding only those has no split to serve and gets its fallback."""
    gs = {BIZ: "x:ServicesMember"}
    xml = instance(
        [
            fact(NET, 150, **YEAR),
            fact(REV, 100, gs, **YEAR),
            fact(REV, 50, {BIZ: "x:CloudMember"}, **YEAR),
            fact(REV, 70, {**gs, PROD: "x:SearchMember"}, **YEAR),
            fact(REV, 30, {**gs, PROD: "x:VideoMember"}, **YEAR),
        ]
    )
    base = segment_facts_from(xml, AXES, CONCEPTS)
    assert any(f.partition_id > 0 and f.parent_member for f in base), "a nested split is placed"
    assert not segments.places_a_revenue_split(base), "and no flat one"
    got = segments.segment_facts(xml, _vocabulary((ConceptSpec("revenue", NET, 60),)))
    flat = [f for f in got if f.partition_id > 0 and not f.parent_member]
    assert sorted(f.member_code for f in flat) == ["x:CloudMember", "x:ServicesMember"]


def test_a_cell_missing_a_pinned_qualifier_is_offered_the_column_last() -> None:
    """Woori's shape (2026-12-23): segment cells without `SegmentConsolidationItemsAxis`, the
    segment total on it. The column is OFFERED LAST: a split that reconciles to the company's own
    figure keeps it, and the column is taken only where nothing earlier reconciles."""
    axes = [
        *AXES,
        AxisSpec(
            "ifrs-full:SegmentConsolidationItemsAxis",
            "qualifier",
            0,
            "ifrs-full:OperatingSegmentsMember",
        ),
    ]
    column = {"ifrs-full:SegmentConsolidationItemsAxis": "ifrs-full:OperatingSegmentsMember"}
    cells = [
        fact("Revenue", 60.0, {BIZ: "x:AMember"}, **YEAR),
        fact("Revenue", 40.0, {BIZ: "x:BMember"}, **YEAR),
    ]

    def targets(consolidated: float) -> set[float | None]:
        xml = instance(
            [*cells, fact("Revenue", consolidated, **YEAR), fact("Revenue", 100.0, column, **YEAR)]
        )
        return {f.reconciled_to for f in segment_facts_from(xml, axes, CONCEPTS) if f.partition_id}

    # Both reconcile (100.3 is within half a percent): the consolidated figure stands.
    assert targets(100.3) == {100.3}
    # Only the column reconciles (the consolidated figure is after eliminations).
    assert targets(90.0) == {100.0}
