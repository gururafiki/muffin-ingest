"""An insurer's premiums are a split of their own (the user's decision, 2026-12-25).

They are not revenue, and are never served or measured as it. Measured over the 1,384 annual
reports of 118 insurers that raw held that day: 60 companies state premiums by segment that add up,
Progressive, Travelers, AIG, Arch, Everest and Chubb among them, and no other figure of any report
changes when premiums are read beside it. The figures are the filings' own, in millions.
"""

from __future__ import annotations

from dataclasses import replace

from muffin_ingest.facets.segments import ConceptSpec, SegmentFact, Vocabulary, segment_facts

from .test_segment_columns import GEO, WITH_GEO, split, unplaced, year
from .test_segments import BIZ, CONCEPTS, REV, instance

INSURER = 6331
EARNED = ConceptSpec("premiums", "PremiumsEarnedNet", 100, 6300, 6411)
VOCABULARY = Vocabulary(tuple(WITH_GEO), (*CONCEPTS, EARNED), (), 24)
NO_PREMIUMS = replace(VOCABULARY, concepts=tuple(CONCEPTS))
ARCH = {
    "us-gaap:ReinsuranceSegmentMember": 8122,
    "us-gaap:InsuranceSegmentMember": 7771,
    "acgl:MortgageSegmentMember": 1172,
}


def of(metric: str, facts: list[SegmentFact]) -> list[SegmentFact]:
    return [f for f in facts if f.metric_code == metric]


def test_an_insurer_that_states_no_segment_revenue_has_its_premiums_split() -> None:
    # Arch Capital FY2025 (0000947484-26-000017). Its revenue is stated for the company only.
    document = instance(
        [
            year(REV, 18_900),
            year("PremiumsEarnedNet", 17_065),
            *(year("PremiumsEarnedNet", v, {BIZ: m}) for m, v in ARCH.items()),
        ]
    )
    out = segment_facts(document, VOCABULARY, INSURER)
    assert split(of("premiums", out), BIZ) == ARCH
    assert {f.reconciled_to for f in of("premiums", out)} == {17_065}
    assert of("revenue", out) == []


def test_premiums_move_nothing_else_and_nothing_else_moves_them() -> None:
    # Travelers FY2025 (0000086312-26-000065): revenue by region, premiums by business. One
    # segment's revenue is stated too. Were the two read together, the split the premiums have
    # would place that one line as though it were the company's revenue by business.
    revenue = {"country:US": 45_300, "us-gaap:NonUsMember": 3_528}
    premiums = {
        "trv:BusinessAndInternationalInsuranceMember": 22_412,
        "trv:PersonalInsuranceMember": 17_395,
        "trv:BondAndSpecialtyInsuranceMember": 4_107,
    }
    document = instance(
        [
            year(REV, 48_828),
            *(year(REV, v, {GEO: m}) for m, v in revenue.items()),
            year(REV, 21, {BIZ: "trv:PersonalInsuranceMember"}),
            year("PremiumsEarnedNet", 43_914),
            *(year("PremiumsEarnedNet", v, {BIZ: m}) for m, v in premiums.items()),
        ]
    )
    out = segment_facts(document, VOCABULARY, INSURER)
    assert split(of("premiums", out), BIZ) == premiums
    assert split(of("revenue", out), GEO) == revenue
    assert split(of("revenue", out), BIZ) == {}
    rest = [f for f in out if f.metric_code != "premiums"]
    assert rest == segment_facts(document, NO_PREMIUMS, INSURER)


def test_one_line_of_premiums_is_kept_and_is_no_split() -> None:
    # Alone it would be drawn as 100% of the company.
    document = instance(
        [
            year("PremiumsEarnedNet", 5_476),
            year("PremiumsEarnedNet", 5_476, {BIZ: "mcy:PropertyandCasualtyLinesMember"}),
            year("PremiumsEarnedNet", 0, {BIZ: "us-gaap:AllOtherSegmentsMember"}),
        ]
    )
    out = segment_facts(document, VOCABULARY, INSURER)
    assert split(out, BIZ) == {}
    assert ("mcy:PropertyandCasualtyLinesMember", "", 5_476) in unplaced(out, BIZ)
    assert {f.reconciled_to for f in out} == {None}


def test_premiums_are_read_for_an_insurer_only() -> None:
    document = instance(
        [
            year("PremiumsEarnedNet", 17_065),
            *(year("PremiumsEarnedNet", v, {BIZ: m}) for m, v in ARCH.items()),
        ]
    )
    assert segment_facts(document, VOCABULARY, 6022) == []
    assert segment_facts(document, VOCABULARY, None) == []
