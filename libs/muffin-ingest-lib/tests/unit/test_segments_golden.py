"""The segment parser against the edge's own answers for five real SEC instances.

`fixtures/segments/` holds each filing's XBRL instance as SEC served it (gzipped; `manifest.json`
has the accession and the sha256 of the body), production's control tables as of 2026-11-09
(`vocabulary.json`), and the rows the edge's TypeScript parser produced for them
(`expected_<label>.json`: `market-refresh/segments.ts`, run under Deno).

THE EXPECTED ROWS CANNOT BE REGENERATED once the edge's handlers are deleted (Phase 6 step 8). They
are the frozen record of what the parser being replaced answered, so a change here that moves one
is a change of behaviour, to be decided and measured, never a fixture refresh. The instances can be
re-fetched: a filing is immutable, and the manifest's sha256 says whether SEC still serves the
same bytes.

Each filing is here for a rule: Apple's 10-Q (a subtotal beside its children), Alphabet's 10-Q
(cross-tab cells inside a segment), Chevron's 10-K (a grid summed both ways, a residual), Southern
Copper's FY2018 10-K (one elimination under two member names) and Equinor's 20-F (IFRS axes, a
segment column whose total is derived).
"""

from __future__ import annotations

import gzip
import hashlib
import json
from dataclasses import astuple
from pathlib import Path
from typing import Any

import pytest

from muffin_ingest.facets import segments
from muffin_ingest.facets.segments import AxisSpec, ConceptSpec, MemberRole

FIXTURES = Path(__file__).parents[1] / "fixtures" / "segments"
MANIFEST: dict[str, Any] = json.loads((FIXTURES / "manifest.json").read_bytes())
VOCABULARY: dict[str, Any] = json.loads((FIXTURES / "vocabulary.json").read_bytes())

AXES = [AxisSpec(**a) for a in VOCABULARY["axes"]]
CONCEPTS = [ConceptSpec(**c) for c in VOCABULARY["concepts"]]
ROLES = [MemberRole(r["member_code"], r["class"]) for r in VOCABULARY["member_roles"]]


@pytest.mark.parametrize("filing", MANIFEST["filings"], ids=lambda f: str(f["label"]))
def test_a_real_instance_parses_to_the_rows_the_edge_produced(filing: dict[str, Any]) -> None:
    body = gzip.decompress((FIXTURES / f"sec_{filing['label']}.xml.gz").read_bytes())
    assert hashlib.sha256(body).hexdigest() == filing["sha256"]
    expected = json.loads((FIXTURES / f"expected_{filing['label']}.json").read_bytes())
    fields = [f for f in segments.SegmentFact.__dataclass_fields__]
    assert expected["columns"] == fields[: fields.index("qualifiers")]

    facts = segments.segment_facts_from(segments.text_of(body), AXES, CONCEPTS, ROLES)

    # The same rows in the same order: the writer keeps the LAST row per key, so order is an answer.
    # EVERY FIGURE IS KEPT since 2026-12-06, and the figures the edge dropped come after the rows it
    # produced: the edge's rows are a prefix, unchanged, and every row after them is unplaced.
    edge = facts[: len(expected["rows"])]
    rows = [corrected(filing["label"], row) for row in expected["rows"]]
    assert [list(astuple(f))[: len(expected["columns"])] for f in edge] == rows
    assert all(f.qualifiers == "" for f in edge)
    assert len(edge) == filing["rows"] > 0
    assert sum(1 for f in facts if f.partition_id > 0) == filing["placed"] > 0
    kept = facts[len(edge) :]
    assert all(f.partition_id == 0 and f.reconciled_to is None for f in kept)
    assert len(kept) == KEPT[filing["label"]], "the figures kept beside the edge's rows moved"


#: What Chevron states for its operations outside the US, by (metric, year). The edge read their
#: Upstream and Downstream cells against the last figure filed for them, 10 m of 2025's 9,065 m of
#: depreciation; both cells together state the first (2026-12-24). The edge's file stays as it was.
OUTSIDE_THE_US: dict[tuple[str, str], float] = {
    ("depreciation", "2023-12-31"): 8_416e6,
    ("depreciation", "2024-12-31"): 8_301e6,
    ("depreciation", "2025-12-31"): 9_065e6,
    ("capital_expenditure", "2023-12-31"): 4_382e6,
    ("capital_expenditure", "2024-12-31"): 4_678e6,
    ("capital_expenditure", "2025-12-31"): 58_648e6,
}


#: What Equinor's six segments' results add up to. The edge took a total 4 m and 137 m from it, the
#: first within half a percent (2026-12-24).
EQUINOR_RESULT = {"2023-12-31": 35_907e6, "2024-12-31": 30_931e6}


def corrected(label: str, row: list[Any]) -> list[Any]:
    """The edge's row, with the total its cell is now read against."""
    metric, end, parent = row[2], row[5], row[9]
    if label == "eqnr_20f_2025" and metric == "operating_income" and parent is None and row[10]:
        return [*row[:10], EQUINOR_RESULT.get(end, row[10]), *row[11:]]
    if label != "cvx_10k_2025" or parent != "us-gaap:NonUsMember":
        return row
    return [*row[:10], OUTSIDE_THE_US.get((metric, end), row[10]), *row[11:]]


#: The figures each instance states that the edge dropped (2026-12-06): a moved count is a change
#: of what is kept, to be read, never a number to refresh.
KEPT: dict[str, int] = {
    # Corporate non-segment operating income, both years.
    "aapl_10q_2026q3": 2,
    # Goodwill by acquisition (Wiz 22.7 bn), revenue reclassified from cash-flow hedges.
    "googl_10q_2026q3": 6,
    # Chevron USA's revenue (a legal entity), Tengiz's (an equity investee), eliminations; and since
    # 2026-12-24 the segments' sales after those to each other, 15 figures under `Revenues`.
    "cvx_10k_2025": 82,
    # Corporate and eliminations, intersegment columns beside the segment ones.
    "scco_10k_2018": 58,
    # Intersegment eliminations, a joint venture.
    "eqnr_20f_2025": 16,
}


def _expected(label: str) -> list[dict[str, Any]]:
    stored = json.loads((FIXTURES / f"expected_{label}.json").read_bytes())
    return [dict(zip(stored["columns"], row, strict=True)) for row in stored["rows"]]


def _flat(label: str, axis: str, ending: str, metric: str = "revenue") -> list[dict[str, Any]]:
    return [
        r
        for r in _expected(label)
        if r["axis"].endswith(axis)
        and r["period_ending"] == ending
        and r["metric_code"] == metric
        and r["period_type"] == "annual"
        and r["parent_member"] is None
        and r["partition_id"] > 0
    ]


def test_each_fixture_still_carries_the_rule_it_is_here_for() -> None:
    """A fixture that stopped exercising its rule would pass for ever. Each figure below is the one
    the rule was written for, read off the expected rows."""
    assert any(r["partition_id"] == 0 for r in _expected("aapl_10q_2026q3"))
    assert any(r["parent_member"] is not None for r in _expected("googl_10q_2026q3"))

    # Chevron states no flat business-line revenue: the grid is summed across its parent axis, and
    # by parent. Upstream is 45,518m + 42,861m; the US is 45,518m + 72,485m.
    lines = {
        r["member_code"]: r
        for r in _flat("cvx_10k_2025", ":StatementBusinessSegmentsAxis", "2025-12-31")
    }
    assert lines["cvx:UpstreamSegmentMember"]["value"] == 88_379_000_000
    assert lines["us-gaap:AllOtherSegmentsMember"]["value"] == 581_000_000
    assert {r["reconciled_to"] for r in lines.values()} == {231_370_000_000}
    regions = {
        r["member_code"]: r
        for r in _flat("cvx_10k_2025", ":StatementGeographicalAxis", "2025-12-31")
    }
    assert regions["country:US"]["value"] == 118_003_000_000

    # Southern Copper FY2018: segments include intersegment sales, and the one elimination is
    # stated under two member names, so the target is 7,096.7m + 79.3m and not + 158.6m.
    scco = _flat("scco_10k_2018", ":StatementBusinessSegmentsAxis", "2018-12-31")
    assert sum(r["value"] for r in scco) == 7_176_000_000
    assert {r["reconciled_to"] for r in scco} == {7_176_000_000}
    products = _flat("scco_10k_2018", ":ProductOrServiceAxis", "2018-12-31")
    assert {r["reconciled_to"] for r in products} == {7_096_700_000}

    # Equinor: IFRS axes, and a segment column whose total is the consolidated 106,462m less the
    # elimination of -42,421m.
    eqnr = _flat("eqnr_20f_2025", "ifrs-full:SegmentsAxis", "2025-12-31")
    assert len(eqnr) == 6 and {r["reconciled_to"] for r in eqnr} == {148_883_000_000}
    assert {r["currency"] for r in _expected("eqnr_20f_2025")} == {"USD"}
