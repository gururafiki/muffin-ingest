"""SEC company facts to statement rows.

Two kinds of fixture. `fixtures/sec/companyfacts_trimmed.json` holds five filers' real company facts
(captured 2026-10-26, cut to a few concepts and years) for the cases that decided a rule, with each
filer's calendar built from `fiscal_inputs.json` exactly as `test_fiscal` builds it. The precise
rules use small synthetic bodies, where the right rule and the wrong one give different answers.
`fixtures/sec/xbrl_concept.json` is production's `market.xbrl_concept` and metric categories,
exported 2026-10-27.
"""

from __future__ import annotations

import json
from collections import Counter
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from functools import cache
from pathlib import Path
from typing import Any, cast

import pytest

from muffin_ingest.facets import fiscal, sec_facts
from muffin_ingest.facets.fiscal import Calendar, Period
from muffin_ingest.facets.sec_facts import Concept
from muffin_ingest.providers.documents import Document

FIXTURES = Path(__file__).parents[1] / "fixtures" / "sec"
TRIMMED = json.loads((FIXTURES / "companyfacts_trimmed.json").read_bytes())
INPUTS = json.loads((FIXTURES / "fiscal_inputs.json").read_bytes())
XBRL = json.loads((FIXTURES / "xbrl_concept.json").read_bytes())

CONCEPTS = [Concept(**c) for c in XBRL["concepts"]]
#: The mapping muffin-deployment#475 seeded into `metric_source_field` (`sec_facts.lines`).
STATEMENT_OF_CATEGORY = {
    "income_statement": "income",
    "balance_sheet": "balance",
    "cash_flow": "cash",
    "share": "income",
}
LINES = {m: STATEMENT_OF_CATEGORY[c] for m, c in XBRL["categories"].items()}
KNOWN = {"USD", "EUR", "DKK", "TWD"}


def _filed(rest: list[str]) -> date | None:
    """A report's filing date, held only for the filers captured with it (EQNR, FWRD)."""
    return date.fromisoformat(rest[0]) if rest else None


@cache
def calendar(filer: str) -> Calendar:
    x = INPUTS[filer]
    return fiscal.calendar_from_sec(
        [
            fiscal.Report(a, f, date.fromisoformat(r), role, _filed(rest))
            for a, f, r, role, *rest in x["reports"]
        ],
        {a: fiscal.FilingLabel(fy, fp) for a, (fy, fp) in x["labels"].items()},
        [
            fiscal.Span(a, f, date.fromisoformat(s), date.fromisoformat(e), n)
            for a, f, s, e, n in x["spans"]
        ],
    )


def rows_of(filer: str) -> sec_facts.Normalised:
    facts = sec_facts.read(json.dumps(TRIMMED[filer]).encode(), CONCEPTS).facts
    return sec_facts.statement_rows(
        facts, calendar(filer), CONCEPTS, LINES,
        security_ids=["s"], known_currencies=KNOWN, as_of="2026-10-26T12:00:00+00:00",
    )  # fmt: skip


def row(out: sec_facts.Normalised, statement: str, period_type: str, end: str) -> dict[str, Any]:
    [found] = [
        r
        for r in out.rows
        if (r["statement"], r["period_type"], r["period_ending"]) == (statement, period_type, end)
    ]
    data: dict[str, Any] = json.loads(found["data"])
    return {**found, "data": data}


def has(out: sec_facts.Normalised, statement: str, period_type: str, end: str) -> bool:
    return any(
        (r["statement"], r["period_type"], r["period_ending"]) == (statement, period_type, end)
        for r in out.rows
    )


# --- synthetic bodies ----------------------------------------------------------------------------


def fact(
    end: str, val: float | bool | str, *, start: str | None = None,
    accn: str = "0000000000-24-000001",
    filed: str = "2025-02-01", fy: int = 2024, fp: str = "FY", form: str = "10-K",
) -> dict[str, Any]:  # fmt: skip
    point: dict[str, Any] = {"end": end, "val": val, "accn": accn, "fy": fy, "fp": fp, "form": form}
    point["filed"] = filed
    if start is not None:
        point["start"] = start
    return point


def body(spec: dict[tuple[str, str], dict[str, list[dict[str, Any]]]]) -> bytes:
    facts: dict[str, dict[str, Any]] = {}
    for (taxonomy, concept), units in spec.items():
        facts.setdefault(taxonomy, {})[concept] = {"label": concept, "units": units}
    return json.dumps({"cik": 1, "entityName": "Synthetic", "facts": facts}).encode()


def period(label: str, start: str, end: str, **kw: Any) -> Period:
    return Period(
        regime=kw.get("regime", 1),
        fiscal_year=kw.get("fiscal_year", 2024),
        fiscal_period=label,  # type: ignore[arg-type]
        period_start=date.fromisoformat(start),
        period_end=date.fromisoformat(end),
        is_canonical=kw.get("is_canonical", True),
        is_observed=kw.get("is_observed", True),
    )


#: A calendar-year quarterly filer: 2024 and its four quarters.
QUARTERLY = Calendar(
    regimes=[],
    periods=[
        period("FY", "2024-01-01", "2024-12-31"),
        period("Q1", "2024-01-01", "2024-03-31"),
        period("Q2", "2024-04-01", "2024-06-30"),
        period("Q3", "2024-07-01", "2024-09-30"),
        period("Q4", "2024-10-01", "2024-12-31"),
    ],
)

#: The same year for a filer with no 10-Q: the calendar computes its halves and quarters.
SEMI_ANNUAL = Calendar(
    regimes=[],
    periods=[
        period("FY", "2024-01-01", "2024-12-31"),
        period("H1", "2024-01-01", "2024-06-30", is_observed=False),
        period("H2", "2024-07-01", "2024-12-31", is_observed=False),
        period("Q1", "2024-01-01", "2024-03-31", is_observed=False),
        period("Q2", "2024-04-01", "2024-06-30", is_observed=False),
        period("Q3", "2024-07-01", "2024-09-30", is_observed=False),
        period("Q4", "2024-10-01", "2024-12-31", is_observed=False),
    ],
)

REVENUE_HIGH = Concept(
    "revenue", "us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax", 100, "USD"
)
REVENUE_LOW = Concept("revenue", "us-gaap", "Revenues", 80, "USD")
REVENUE_IFRS = Concept("revenue", "ifrs-full", "Revenue", 100, "USD")
ASSETS = Concept("total_assets", "ifrs-full", "Assets", 100, "USD")
SHARES = Concept(
    "shares_diluted", "us-gaap", "WeightedAverageNumberOfDilutedSharesOutstanding", 100, "shares"
)
EPS = Concept("eps_diluted", "us-gaap", "EarningsPerShareDiluted", 100, "USD/shares")
SYNTHETIC = [REVENUE_HIGH, REVENUE_LOW, REVENUE_IFRS, ASSETS, SHARES, EPS]
SYNTHETIC_LINES = {"revenue": "income", "total_assets": "balance", "shares_diluted": "income",
                   "eps_diluted": "income"}  # fmt: skip


def run(
    raw: bytes, cal: Calendar = QUARTERLY, *, concepts: list[Concept] = SYNTHETIC,
    lines: dict[str, str] = SYNTHETIC_LINES, ids: list[str] | None = None,
    known: set[str] = KNOWN,
) -> sec_facts.Normalised:  # fmt: skip
    facts = sec_facts.read(raw, concepts).facts
    return sec_facts.statement_rows(
        facts, cal, concepts, lines,
        security_ids=ids or ["s"], known_currencies=known, as_of="2026-10-26T12:00:00+00:00",
    )  # fmt: skip


# --- the cases that decided a rule ---------------------------------------------------------------


def test_a_year_to_date_figure_is_not_a_quarter() -> None:
    """Apple's Q2 is 111.2bn. Its 10-Q also states the six months to the same date (254.9bn under
    the edge's first rule, which read `fp` and admitted anything under 200 days)."""
    out = rows_of("AAPL")
    assert row(out, "income", "quarter", "2026-03-28")["data"]["revenue"] == 111_184_000_000
    assert out.stats["ytd"] > 0
    six_months = 254_940_000_000
    assert all(json.loads(r["data"]).get("revenue") != six_months for r in out.rows)


def test_costco_s_sixteen_week_fourth_quarter_is_a_quarter() -> None:
    """112 days. The edge's 80-100 day band refused it; the four quarters then sum to the year."""
    out = rows_of("COST")
    quarters = [
        row(out, "income", "quarter", end)["data"]["revenue"]
        for end in ("2019-11-24", "2020-02-16", "2020-05-10", "2020-08-30")
    ]
    assert quarters[-1] == 53_383_000_000
    assert sum(quarters) == row(out, "income", "annual", "2020-08-30")["data"]["revenue"]


def test_an_instant_at_a_year_end_is_also_the_fourth_quarter_s_balance_sheet() -> None:
    out = rows_of("AAPL")
    annual = row(out, "balance", "annual", "2025-09-27")["data"]["cash_and_equivalents"]
    assert annual == row(out, "balance", "quarter", "2025-09-27")["data"]["cash_and_equivalents"]
    assert has(out, "balance", "quarter", "2025-12-27")
    assert not has(out, "balance", "annual", "2025-12-27")


def test_a_filer_reporting_in_kroner_is_labelled_in_kroner() -> None:
    """Novo Nordisk files under `ifrs-full` only, in DKK."""
    r = row(rows_of("NVO"), "income", "annual", "2025-12-31")
    assert (r["currency"], r["data"]["revenue"]) == ("DKK", 309_064_000_000)


def test_the_reporting_currency_is_the_unit_with_the_most_points() -> None:
    """TSMC states TWD and a USD convenience translation; picking USD would relabel its figures."""
    node = TRIMMED["TSM"]["facts"]["ifrs-full"]["Revenue"]["units"]
    assert set(node) == {"TWD", "USD"} and len(node["TWD"]) > len(node["USD"])
    r = row(rows_of("TSM"), "income", "annual", "2024-12-31")
    assert (r["currency"], r["data"]["revenue"]) == ("TWD", 2_894_307_700_000)


def test_superseded_and_transition_periods_are_counted_not_written() -> None:
    """Bristow (VTOL): Era's December years are superseded by Bristow's March years, and the 2022
    change to December is a transition. Only canonical years become annual rows."""
    out = rows_of("VTOL")
    assert out.stats["superseded"] > 0 and out.stats["transition"] > 0
    canonical = {
        p.period_end.isoformat()
        for p in calendar("VTOL").periods
        if p.is_canonical and p.fiscal_period == "FY"
    }
    annual = {r["period_ending"] for r in out.rows if r["period_type"] == "annual"}
    assert annual and annual <= canonical
    assert "2019-12-31" not in annual


# --- resolution ----------------------------------------------------------------------------------


def test_priority_beats_a_later_filing() -> None:
    raw = body({
        ("us-gaap", REVENUE_HIGH.concept): {"USD": [
            fact("2024-12-31", 100, start="2024-01-01", filed="2025-02-01")]},
        ("us-gaap", REVENUE_LOW.concept): {"USD": [
            fact("2024-12-31", 999, start="2024-01-01", filed="2026-02-01")]},
    })  # fmt: skip
    assert row(run(raw), "income", "annual", "2024-12-31")["data"]["revenue"] == 100


def test_within_a_concept_the_later_filing_is_the_answer() -> None:
    """A restatement: the later filing's figure for the same period wins, whatever the order."""
    points = [
        fact(
            "2024-12-31", 200, start="2024-01-01", filed="2026-02-01", accn="0000000000-26-000001"
        ),
        fact("2024-12-31", 100, start="2024-01-01", filed="2025-02-01"),
    ]
    for ordered in (points, points[::-1]):
        raw = body({("us-gaap", REVENUE_HIGH.concept): {"USD": ordered}})
        assert row(run(raw), "income", "annual", "2024-12-31")["data"]["revenue"] == 200


def test_a_tie_between_two_concepts_does_not_depend_on_their_order() -> None:
    raw = body({
        ("us-gaap", REVENUE_HIGH.concept): {"USD": [fact("2024-12-31", 100, start="2024-01-01")]},
        ("ifrs-full", REVENUE_IFRS.concept): {"USD": [fact("2024-12-31", 101, start="2024-01-01")]},
    })  # fmt: skip
    a = run(raw, concepts=SYNTHETIC)
    b = run(raw, concepts=SYNTHETIC[::-1])
    assert row(a, "income", "annual", "2024-12-31") == row(b, "income", "annual", "2024-12-31")
    assert a.stats["tie_disagrees"] == 1


def test_both_taxonomies_are_read() -> None:
    raw = body({("ifrs-full", ASSETS.concept): {"EUR": [fact("2024-12-31", 7)]}})
    r = row(run(raw), "balance", "annual", "2024-12-31")
    assert (r["currency"], r["data"]["total_assets"]) == ("EUR", 7)


# --- matching the calendar -----------------------------------------------------------------------


def test_a_start_a_few_days_off_still_matches_its_period() -> None:
    """52/53-week calendars move a start by up to a week between a report and a comparative."""
    raw = body({("us-gaap", REVENUE_HIGH.concept): {"USD": [
        fact("2024-06-30", 5, start="2024-03-26", fp="Q2", form="10-Q"),
        fact("2024-09-30", 6, start="2024-06-15", fp="Q3", form="10-Q"),
    ]}})  # fmt: skip
    out = run(raw)
    assert row(out, "income", "quarter", "2024-06-30")["data"]["revenue"] == 5
    assert not has(out, "income", "quarter", "2024-09-30")
    assert out.stats["ytd"] == 1


def test_a_period_with_no_canonical_match_is_counted_by_its_reason() -> None:
    cal = Calendar(
        regimes=[],
        periods=[
            *QUARTERLY.periods,
            period("FY", "2023-03-01", "2024-02-29", is_canonical=False),
            period("T", "2025-01-01", "2025-03-31"),
        ],
    )
    raw = body({("us-gaap", REVENUE_HIGH.concept): {"USD": [
        fact("2024-02-29", 1, start="2023-03-01"),
        fact("2025-03-31", 2, start="2025-01-01"),
        fact("2023-12-31", 3, start="2023-01-01"),
    ]}})  # fmt: skip
    out = run(raw, cal)
    assert (out.stats["superseded"], out.stats["transition"], out.stats["off_calendar"]) == (
        1,
        1,
        1,
    )
    assert out.rows == []


def test_an_instant_is_written_for_the_periods_that_end_on_it() -> None:
    raw = body({("ifrs-full", ASSETS.concept): {"USD": [
        fact("2024-12-31", 10), fact("2024-06-30", 6, fp="Q2", form="10-Q"),
        fact("2024-05-15", 5, fp="Q2", form="10-Q"),
    ]}})  # fmt: skip
    out = run(raw)
    assert {(r["period_type"], r["period_ending"]) for r in out.rows} == {
        ("annual", "2024-12-31"),
        ("quarter", "2024-12-31"),
        ("quarter", "2024-06-30"),
    }
    assert out.stats["instant_off_calendar"] == 1


def test_a_year_with_no_fourth_quarter_gets_no_quarter_balance_sheet() -> None:
    """Bristow's March years, stated under Era's CIK, are canonical years with no quarters. A
    `quarter` row at their end could never be labelled (1 of 2,489 rows in step 5's run)."""
    successor = Calendar(regimes=[], periods=[period("FY", "2018-04-01", "2019-03-31")])
    raw = body({("ifrs-full", ASSETS.concept): {"USD": [fact("2019-03-31", 10)]}})
    out = run(raw, successor)
    assert {(r["period_type"], r["period_ending"]) for r in out.rows} == {("annual", "2019-03-31")}


def test_a_quarterly_filer_has_no_half_years_and_a_semi_annual_filer_does() -> None:
    """The calendar computes H1/H2 for years before a filer's first 10-Q. For a quarterly filer
    those are predecessor years (Bristow's 2012 from Era's 10-Q), and a lone half row is noise."""
    raw = body({
        ("us-gaap", REVENUE_HIGH.concept): {"USD": [
            fact("2024-06-30", 50, start="2024-01-01", fp="Q2", form="10-Q")]},
        ("ifrs-full", ASSETS.concept): {"USD": [fact("2024-06-30", 9, fp="Q2", form="10-Q")]},
    })  # fmt: skip
    quarterly = Calendar(
        regimes=[],
        periods=[*QUARTERLY.periods, period("H1", "2024-01-01", "2024-06-30", is_observed=False)],
    )  # fmt: skip
    q = run(raw, quarterly)
    assert {r["period_type"] for r in q.rows} == {"quarter"}
    assert q.stats["half_of_a_quarterly_filer"] == 1
    semi = run(raw, SEMI_ANNUAL)
    assert {(r["statement"], r["period_type"]) for r in semi.rows} == {
        ("income", "half"),
        ("balance", "half"),
    }
    assert sec_facts.is_quarterly(QUARTERLY) and not sec_facts.is_quarterly(SEMI_ANNUAL)


# --- the rows ------------------------------------------------------------------------------------


def test_rows_fan_out_to_every_security_and_carry_their_metric_codes() -> None:
    """GOOG and GOOGL share a CIK, so one filer's rows are written for each of its equities."""
    raw = body({
        ("us-gaap", REVENUE_HIGH.concept): {"USD": [fact("2024-12-31", 100, start="2024-01-01")]},
        ("us-gaap", SHARES.concept): {"shares": [fact("2024-12-31", 3, start="2024-01-01")]},
        ("us-gaap", EPS.concept): {"USD/shares": [fact("2024-12-31", 1.5, start="2024-01-01")]},
    })  # fmt: skip
    out = run(raw, ids=["a", "b"])
    assert [r["security_id"] for r in out.rows] == ["a", "b"]
    first = {**out.rows[0], "data": json.loads(out.rows[0]["data"])}
    assert first == {
        "security_id": "a",
        "statement": "income",
        "period_ending": "2024-12-31",
        "period_type": "annual",
        "currency": "USD",
        "data": {
            "period_ending": "2024-12-31",
            "revenue": 100,
            "shares_diluted": 3,
            "eps_diluted": 1.5,
        },
        "source_code": "sec-xbrl",
        "as_of": "2026-10-26T12:00:00+00:00",
        "share_basis": "2025-02-01",
    }


def test_an_unknown_currency_is_withheld_and_counted() -> None:
    raw = body({("ifrs-full", ASSETS.concept): {"XTS": [fact("2024-12-31", 1)]}})
    out = run(raw)
    assert {r["currency"] for r in out.rows} == {None}
    assert out.stats["currency_withheld"] == 2


def test_a_row_takes_its_most_common_currency_and_counts_a_mix() -> None:
    concepts = [
        *SYNTHETIC,
        Concept("net_income", "us-gaap", "NetIncomeLoss", 100, "USD"),
        Concept("operating_income", "us-gaap", "OperatingIncomeLoss", 100, "USD"),
    ]
    lines = {**SYNTHETIC_LINES, "net_income": "income", "operating_income": "income"}
    raw = body({
        ("us-gaap", REVENUE_HIGH.concept): {"EUR": [fact("2024-12-31", 1, start="2024-01-01")]},
        ("us-gaap", "NetIncomeLoss"): {"EUR": [fact("2024-12-31", 2, start="2024-01-01")]},
        ("us-gaap", "OperatingIncomeLoss"): {"USD": [fact("2024-12-31", 3, start="2024-01-01")]},
    })  # fmt: skip
    out = run(raw, concepts=concepts, lines=lines)
    assert [r["currency"] for r in out.rows] == ["EUR"]
    assert out.stats["mixed_currency"] == 1


def test_a_metric_no_statement_is_mapped_for_is_counted() -> None:
    raw = body(
        {("us-gaap", REVENUE_HIGH.concept): {"USD": [fact("2024-12-31", 1, start="2024-01-01")]}}
    )
    out = run(raw, lines={"total_assets": "balance"})
    assert out.rows == [] and out.stats["unmapped_metric"] == 1


def test_every_category_production_holds_names_a_statement() -> None:
    assert set(XBRL["categories"].values()) <= set(STATEMENT_OF_CATEGORY)


def test_share_counts_are_read_beside_eps() -> None:
    """Production files share counts under category `share`; the income row carries them."""
    data = row(rows_of("AAPL"), "income", "annual", "2025-09-27")["data"]
    assert (data["eps_diluted"], data["shares_diluted"]) == (7.46, 15_004_697_000)


# --- reading -------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("units", "kind", "expected"),
    [
        ({"TWD": [1, 2, 3], "USD": [1, 2]}, "USD", "TWD"),
        ({"EUR": [1, 2], "DKK": [1, 2]}, "USD", "DKK"),
        ({"USD": [1], "USD/shares": [1, 2]}, "USD", "USD"),
        ({"USD": [1], "EUR/shares": [1, 2]}, "USD/shares", "EUR/shares"),
        ({"shares": [1], "USD": [1, 2]}, "shares", "shares"),
        ({"USD": [1]}, "shares", None),
        ({"pure": [1]}, "USD", None),
    ],
)
def test_pick_unit_key(units: dict[str, list[int]], kind: str, expected: str | None) -> None:
    assert sec_facts.pick_unit_key(units, kind) == expected


@pytest.mark.parametrize(
    "raw",
    [
        b'<?xml version="1.0"?><Error><Code>NoSuchKey</Code></Error>',
        b"[]",
        b'{"cik": 1}',
        b'{"facts": []}',
    ],
    ids=["s3-error", "not-an-object", "no-facts", "facts-not-an-object"],
)
def test_a_body_that_is_not_company_facts_raises(raw: bytes) -> None:
    with pytest.raises(fiscal.FactsUnreadable):
        sec_facts.read(raw, SYNTHETIC)


def test_a_proxy_statement_is_no_report() -> None:
    # Medtronic, fiscal 2024: the annual report, and the pay table of a proxy filed two years after.
    year = {"start": "2023-04-29", "end": "2024-04-26"}
    forms = ("DEF 14A", "DEFR14A", "PRE 14A", "PREC14A", "DEF 14C", "DEF 14A/A")
    points = [
        year | {"val": 3_676_000_000, "form": "10-K", "filed": "2024-06-20"},
        year | {"val": 3_676_000_000, "form": "10-K/A", "filed": "2024-07-01"},
        *(year | {"val": 3676, "form": form, "filed": "2026-08-17"} for form in forms),
        # A form that is not stated is not one of them.
        year | {"val": 3_676_000_000, "filed": "2024-08-01"},
    ]
    body = json.dumps(
        {"facts": {"us-gaap": {"NetIncomeLoss": {"units": {"USD": points}}}}}
    ).encode()
    read = sec_facts.read(
        body, [sec_facts.Concept("net_income", "us-gaap", "NetIncomeLoss", 100, "USD")]
    )
    assert [f.form for f in read.facts] == ["10-K", "10-K/A", None]
    assert read.stats["proxy"] == len(forms)


def test_a_value_that_is_not_a_finite_number_is_skipped() -> None:
    raw = body({("us-gaap", REVENUE_HIGH.concept): {"USD": [
        fact("2024-12-31", True, start="2024-01-01"), fact("2024-12-31", "7", start="2024-01-01"),
        fact("2024-12-31", 4, start="2024-01-01"),
    ]}})  # fmt: skip
    read = sec_facts.read(raw, SYNTHETIC)
    assert [f.value for f in read.facts] == [4] and read.stats["not_a_number"] == 2


def test_a_malformed_date_raises_rather_than_dropping_the_fact() -> None:
    raw = body({("us-gaap", REVENUE_HIGH.concept): {"USD": [fact("2024-13-31", 1)]}})
    with pytest.raises(fiscal.FactsUnreadable):
        sec_facts.read(raw, SYNTHETIC)


def test_stage_1_adds_only_its_context_columns() -> None:
    document = Document(
        url="https://data.sec.gov/api/xbrl/companyfacts/CIK0000320193.json",
        body=b"{}",
        content_type="application/json",
        fetched_at=datetime(2026, 10, 26, 12, tzinfo=UTC),
    )
    [stored] = sec_facts.raw_rows(document, http_status=404, run_id="r")
    assert set(stored) - set(document.as_row("r")) == sec_facts.CONTEXT_COLUMNS
    assert stored["http_status"] == 404


class _Conn:
    """A connection answering one query with fixed rows."""

    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows
        self.sql: list[tuple[str, Any]] = []

    def cursor(self) -> _Conn:
        return self

    def __enter__(self) -> _Conn:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: Any = ()) -> None:
        self.sql.append((sql, params))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows


def test_concepts_read_both_tables_and_refuse_a_concept_two_metrics_name() -> None:
    """`statement_rows` ranks facts by concept, so a concept two metrics named would be read for
    whichever came last. The loader fails rather than choose."""
    conn = _Conn([("total_assets", "us-gaap", "Assets", 100, "USD")])
    spec, *added = sec_facts.concepts(conn)
    assert spec == Concept("total_assets", "us-gaap", "Assets", 100, "USD")
    # Then what the sums read and what they are called. A bank's is added for a bank alone.
    lines = {
        "depreciation", "short_term_debt", "long_term_debt", "cost_of_revenue", "net_income",
        "sga_expense", "total_liabilities", "stock_based_comp", "revenue", "pretax_income",
        *sec_facts.STAND_BYS,
    }  # fmt: skip
    assert {c.metric_code for c in added} == lines | {sec_facts.PART}
    assert sec_facts.BANK_REVENUE not in {c.concept for c in added}
    assert "coalesce(fact_priority, priority)" in conn.sql[0][0]
    assert "xbrl_fact_concept" in conn.sql[0][0] and "xbrl_concept" in conn.sql[0][0]
    clash = _Conn(
        [
            ("total_assets", "us-gaap", "Assets", 100, "USD"),
            ("other", "us-gaap", "Assets", 90, "USD"),
        ]
    )
    with pytest.raises(ValueError, match="us-gaap:Assets names both"):
        sec_facts.concepts(clash)


def test_lines_are_this_source_s_rows_of_metric_source_field() -> None:
    conn = _Conn([("revenue", "income"), ("total_assets", "balance")])
    assert sec_facts.lines(conn) == {"revenue": "income", "total_assets": "balance"}
    assert conn.sql[0][1] == ("sec-xbrl",)


# --- quarters computed from year-to-date facts (decided by the user 2026-11-04) ------------------

OCF = Concept(
    "operating_cash_flow", "us-gaap", "NetCashProvidedByUsedInOperatingActivities", 100, "USD"
)
OCF_CONTINUING = Concept(
    "operating_cash_flow", "us-gaap",
    "NetCashProvidedByUsedInOperatingActivitiesContinuingOperations", 80, "USD",
)  # fmt: skip
DA = Concept("depreciation", "us-gaap", "DepreciationDepletionAndAmortization", 100, "USD")
CASH = [OCF, OCF_CONTINUING, DA, EPS, SHARES]
CASH_LINES = {"operating_cash_flow": "cash", "depreciation": "cash", "eps_diluted": "income",
              "shares_diluted": "income"}  # fmt: skip


def ytd(end: str, val: float, *, filed: str = "2024-11-01", **kw: Any) -> dict[str, Any]:
    """A figure from the fiscal year's start (2024-01-01) to `end`, in a 10-Q."""
    return fact(end, val, start="2024-01-01", filed=filed, form="10-Q", **kw)


def cash_rows(
    spec: dict[tuple[str, str], dict[str, list[dict[str, Any]]]], cal: Calendar = QUARTERLY
) -> sec_facts.Normalised:
    return run(body(spec), cal, concepts=CASH, lines=CASH_LINES)


def stated(out: sec_facts.Normalised, end: str) -> dict[str, Any]:
    """The stated cash quarter's data at `end`."""
    [found] = [
        r for r in out.rows
        if (r["source_code"], r["statement"], r["period_type"], r["period_ending"])
        == (sec_facts.SOURCE, "cash", "quarter", end)
    ]  # fmt: skip
    data: dict[str, Any] = json.loads(found["data"])
    return data


def computed(out: sec_facts.Normalised) -> dict[str, dict[str, Any]]:
    """The computed rows' data, by period end."""
    return {
        r["period_ending"]: json.loads(r["data"])
        for r in out.rows
        if r["source_code"] == sec_facts.SOURCE_YTD
    }


def test_q2_is_the_half_year_less_q1_and_q3_the_nine_months_less_the_half_year() -> None:
    """Operating cash flow is stated only year to date: 100, 250, 420. The quarters are 150 and 170
    (9M - Q1 would be 320, and the year-to-date figures themselves 250 and 420). Depreciation's Q2
    is stated, so it is not computed: the stated line wins, and the two are compared."""
    out = cash_rows({
        ("us-gaap", OCF.concept): {"USD": [
            ytd("2024-03-31", 100), ytd("2024-06-30", 250), ytd("2024-09-30", 420),
            fact("2024-12-31", 600, start="2024-01-01"),
        ]},
        ("us-gaap", DA.concept): {"USD": [
            ytd("2024-03-31", 25), ytd("2024-06-30", 55),
            fact("2024-06-30", 30, start="2024-04-01", form="10-Q"),
        ]},
    })  # fmt: skip
    assert computed(out) == {
        "2024-06-30": {"period_ending": "2024-06-30", "operating_cash_flow": 150},
        "2024-09-30": {"period_ending": "2024-09-30", "operating_cash_flow": 170},
    }
    assert stated(out, "2024-06-30") == {"period_ending": "2024-06-30", "depreciation": 30}
    assert (out.stats["ytd_computed"], out.stats["ytd_agrees"], out.stats["ytd_disagrees"]) == (
        2, 1, 0,
    )  # fmt: skip
    ytd_row = next(r for r in out.rows if r["source_code"] == sec_facts.SOURCE_YTD)
    assert (ytd_row["statement"], ytd_row["period_type"], ytd_row["currency"]) == (
        "cash", "quarter", "USD",
    )  # fmt: skip


def test_the_filer_s_own_line_worked_out_comes_before_one_put_together() -> None:
    """The cash flow states share-based pay year to date, 100 and 250; the note states the second
    quarter's as 149, rounded. The quarter is 150."""
    own = Concept("stock_based_comp", "us-gaap", "ShareBasedCompensation", 100, "USD")
    note = "AllocatedShareBasedCompensationExpense"
    known = [
        own,
        Concept(sec_facts.PART, "us-gaap", note, 0, "USD"),
        Concept("stock_based_comp", "computed", "share-based compensation allocated", 50, "USD"),
    ]
    quarter = fact("2024-06-30", 149, start="2024-04-01", form="10-Q")

    def read(*of_the_year: dict[str, Any]) -> tuple[Any, Any]:
        spec = {("us-gaap", note): {"USD": [quarter]}}
        if of_the_year:
            spec[("us-gaap", own.concept)] = {"USD": list(of_the_year)}
        out = run(body(spec), QUARTERLY, concepts=known, lines={"stock_based_comp": "cash"})
        rows = {r["source_code"]: json.loads(r["data"]) for r in out.rows
                if (r["period_type"], r["period_ending"]) == ("quarter", "2024-06-30")}  # fmt: skip
        return tuple(
            rows.get(s, {}).get("stock_based_comp")
            for s in (sec_facts.SOURCE, sec_facts.SOURCE_YTD)
        )

    assert read(ytd("2024-03-31", 100), ytd("2024-06-30", 250)) == (None, 150)
    # With nothing to work it out from, the note's figure is the quarter's; its own is first.
    assert read() == (149, None) == read(ytd("2024-06-30", 250))
    said = fact("2024-06-30", 151, start="2024-04-01", form="10-Q")
    assert read(ytd("2024-03-31", 100), ytd("2024-06-30", 250), said) == (151, None)


def test_both_terms_come_from_one_concept() -> None:
    """The high-priority concept states only the half year (250) and the continuing-operations one
    states both terms (240, 100). The quarter is 140, from one concept; mixing the best figure of
    each date would give 250 - 100 = 150."""
    out = cash_rows({
        ("us-gaap", OCF.concept): {"USD": [ytd("2024-06-30", 250)]},
        ("us-gaap", OCF_CONTINUING.concept): {
            "USD": [ytd("2024-03-31", 100), ytd("2024-06-30", 240)]
        },
    })  # fmt: skip
    assert computed(out)["2024-06-30"]["operating_cash_flow"] == 140


def test_each_term_is_its_latest_filing() -> None:
    """The half year is restated from 250 to 260 by the next year's 10-Q: the quarter is 160."""
    out = cash_rows({
        ("us-gaap", OCF.concept): {"USD": [
            ytd("2024-03-31", 100),
            ytd("2024-06-30", 250, filed="2024-08-01", accn="0000000000-24-000002"),
            ytd("2024-06-30", 260, filed="2025-08-01", accn="0000000000-25-000002"),
        ]},
    })  # fmt: skip
    assert computed(out)["2024-06-30"]["operating_cash_flow"] == 160


def test_the_subtrahend_is_the_figure_as_it_stood_when_the_minuend_was_filed() -> None:
    """Q1 is restated from 100 to 90 in 2025, after the half year (250) was filed and never
    restated. The quarter is 150, as the half year's filing saw it; each term's latest filing would
    pair a restated Q1 with an unrestated half year and give 160."""
    out = cash_rows({
        ("us-gaap", OCF.concept): {"USD": [
            ytd("2024-03-31", 100, filed="2024-05-01", accn="0000000000-24-000001"),
            ytd("2024-06-30", 250, filed="2024-08-01", accn="0000000000-24-000002"),
            ytd("2024-03-31", 90, filed="2025-03-01", accn="0000000000-25-000009"),
        ]},
    })  # fmt: skip
    assert computed(out)["2024-06-30"]["operating_cash_flow"] == 150


def test_a_per_share_figure_or_a_share_count_is_never_computed() -> None:
    """Neither adds: EPS for six months is not the sum of two quarters' EPS."""
    out = cash_rows({
        ("us-gaap", EPS.concept): {"USD/shares": [ytd("2024-03-31", 1.0), ytd("2024-06-30", 2.5)]},
        ("us-gaap", SHARES.concept): {"shares": [ytd("2024-03-31", 10), ytd("2024-06-30", 10)]},
    })  # fmt: skip
    assert computed(out) == {}
    assert out.stats["ytd_computed"] == 0


def test_a_semi_annual_filer_gets_no_computed_quarters() -> None:
    """Its quarters are the calendar's, not observed: it reports halves, and its H1 is written."""
    out = cash_rows(
        {("us-gaap", OCF.concept): {"USD": [ytd("2024-03-31", 100), ytd("2024-06-30", 250)]}},
        SEMI_ANNUAL,
    )
    assert computed(out) == {}
    assert row(out, "cash", "half", "2024-06-30")["data"]["operating_cash_flow"] == 250


def test_a_computed_quarter_that_disagrees_with_a_stated_one_is_counted_and_not_written() -> None:
    out = cash_rows({
        ("us-gaap", OCF.concept): {"USD": [
            ytd("2024-03-31", 100), ytd("2024-06-30", 263),
            fact("2024-06-30", 151, start="2024-04-01", form="10-Q"),
        ]},
    })  # fmt: skip
    assert computed(out) == {}
    assert (out.stats["ytd_agrees"], out.stats["ytd_disagrees"]) == (0, 1)
    assert stated(out, "2024-06-30")["operating_cash_flow"] == 151


def test_real_filers_computed_quarters_agree_with_the_ones_they_state() -> None:
    """Apple, Costco and Bristow state every captured quarter, so each computed one is checked.
    Bristow reports in thousands: its 2021 nine months less its six is -57,000 against a stated
    -56,000, one rounding unit, which agrees."""
    agrees = {f: rows_of(f).stats for f in ("AAPL", "COST", "VTOL")}
    assert {f: (s["ytd_agrees"], s["ytd_disagrees"]) for f, s in agrees.items()} == {
        "AAPL": (8, 0), "COST": (2, 0), "VTOL": (22, 0),
    }  # fmt: skip


# --- a successor's rows and its predecessor's (muffin-ingest#231) --------------------------------


def _row(
    end: str, period_type: str = "quarter", statement: str = "income", **kw: object
) -> dict[str, Any]:
    return {
        "security_id": "s",
        "statement": statement,
        "period_ending": end,
        "period_type": period_type,
        "source_code": "sec-xbrl",
        "data": "{}",
        **kw,
    }


def _periods(*ends: tuple[str, fiscal.Label]) -> Calendar:
    """A calendar holding a canonical period of each label ending on each date given."""
    periods = [
        Period(
            1,
            2000 + n,
            label,
            date.fromisoformat(end).replace(day=1),
            date.fromisoformat(end),
            True,
            True,
        )
        for n, (end, label) in enumerate(ends)
    ]
    regime = fiscal.Regime(1, 12, 31, False, None, date(2000, 12, 31), None, "initial")
    return Calendar([regime], periods)


def test_a_predecessor_adds_rows_and_never_takes_one() -> None:
    own = sec_facts.Normalised(rows=[_row("2019-03-31"), _row("2019-12-31", "annual")])
    chained = sec_facts.Normalised(
        rows=[
            _row("2017-03-31"),  # before the succession, nothing beside it: kept
            _row("2019-03-31", data='{"x": 1}'),  # the successor's own period, nothing alike
            _row("2018-12-29"),  # within 20 days of no own quarter: kept
            _row("2019-04-05", statement="balance"),  # another statement: kept
            _row("2018-06-30", "half"),  # another type: kept
            _row("2019-06-30"),  # after the succession: never the chain's
            _row("2016-09-30"),  # no period to label it: never written
        ]
    )
    calendar = _periods(
        ("2017-03-31", "Q1"), ("2018-12-31", "Q4"), ("2019-03-31", "Q1"),
        ("2018-06-30", "H1"), ("2019-06-30", "Q2"),
    )  # fmt: skip
    out = sec_facts.with_earlier_rows(
        own, chained, chained, CONCEPTS, before=date(2019, 5, 1), calendar=calendar
    )
    assert out.rows[:2] == own.rows
    assert [(r["statement"], r["period_ending"], r["period_type"]) for r in out.rows[2:]] == [
        ("income", "2017-03-31", "quarter"),
        ("income", "2018-12-29", "quarter"),
        ("balance", "2019-04-05", "quarter"),
        ("income", "2018-06-30", "half"),
    ]
    assert out.stats["chain_rows"] == 4
    assert out.stats["chain_row_of_another_company"] == 1
    assert out.stats["chain_row_off_calendar"] == 1


def test_one_quarter_under_two_dates_is_served_once() -> None:
    """A 52/53-week predecessor dates a quarter days from the successor's month end."""
    calendar = _periods(("2018-03-31", "Q1"), ("2018-03-10", "Q1"))
    own = sec_facts.Normalised(rows=[_row("2018-03-31")])
    near = sec_facts.Normalised(rows=[_row("2018-03-24"), _row("2018-04-20")])
    far = sec_facts.Normalised(rows=[_row("2018-03-10")])
    before = date(2019, 1, 1)

    def rows(theirs: sec_facts.Normalised) -> list[dict[str, Any]]:
        return sec_facts.with_earlier_rows(
            own, theirs, theirs, CONCEPTS, before=before, calendar=calendar
        ).rows

    assert rows(near) == own.rows
    assert len(rows(far)) == 2


# --- a line the successor leaves out -------------------------------------------------------------

Lines = dict[str, float]


def _of(end: str, lines: Lines, period_type: str = "quarter", **kw: Any) -> dict[str, Any]:
    data: dict[str, Any] = {"period_ending": end, **lines}
    if names := kw.pop("computed", None):
        data["computed"] = names
    return _row(end, period_type, data=json.dumps(data, sort_keys=True), share_basis=None) | kw


def _joined(
    own: list[dict[str, Any]],
    earlier: list[dict[str, Any]],
    chained: list[dict[str, Any]] | None = None,
) -> sec_facts.Normalised:
    """`own` completed by `earlier`; the chained reading is the earlier one unless it is given."""
    return sec_facts.with_earlier_rows(
        sec_facts.Normalised(rows=own),
        sec_facts.Normalised(rows=earlier if chained is None else chained),
        sec_facts.Normalised(rows=earlier),
        CONCEPTS,
        before=date(2019, 1, 1),
        calendar=_periods(("2018-03-31", "Q1")),
    )


def _said(out: sec_facts.Normalised, n: int = 0) -> Lines:
    return {k: v for k, v in json.loads(out.rows[n]["data"]).items() if k != "period_ending"}


def test_a_line_the_successor_leaves_out_is_its_predecessor_s() -> None:
    """Broadcom's first reports give 2016 its cash; the rest of that balance sheet is filed under
    its former registration."""
    out = _joined(
        [_of("2018-03-31", {"cash_and_equivalents": 100.0}, statement="balance")],
        [
            _of(
                "2018-03-31",
                {"cash_and_equivalents": 101.0, "total_assets": 5000.0, "total_debt": 9.0},
                statement="balance",
                computed=["total_debt"],
            )
        ],
    )
    [row] = out.rows
    assert json.loads(row["data"]) == {
        "period_ending": "2018-03-31",
        "cash_and_equivalents": 100.0,  # its own figure, never the other's
        "total_assets": 5000.0,
        "total_debt": 9.0,
        "computed": ["total_debt"],
    }
    assert out.stats["chain_lines"] == 2


@pytest.mark.parametrize(
    ("own", "earlier", "one"),
    [
        # Its size where both give it, whatever else agrees: Liberty Global restated its revenue.
        (
            {"revenue": 91.0, "net_income": 5.0, "income_tax": 1.0},
            {"revenue": 95.0, "net_income": 5.0, "income_tax": 1.0},
            False,
        ),
        ({"revenue": 94.0, "net_income": 5.0}, {"revenue": 95.0, "net_income": 5.0}, True),
        # Half of the lines they share, and no fewer.
        ({"net_income": 5.0, "income_tax": 1.0}, {"net_income": 5.0, "income_tax": 2.0}, True),
        (
            {"net_income": 5.0, "income_tax": 1.0, "rd_expense": 1.0},
            {"net_income": 5.0, "income_tax": 2.0, "rd_expense": 2.0},
            False,
        ),
    ],
)
def test_two_companies_figures_are_never_put_together(
    own: Lines, earlier: Lines, one: bool
) -> None:
    """Baker Hughes's new registration states GE's oil business for the years before the merger."""
    out = _joined([_of("2018-03-31", own)], [_of("2018-03-31", {**earlier, "sga_expense": 3.0})])
    assert _said(out) == ({**own, "sga_expense": 3.0} if one else own)
    assert out.stats["chain_row_of_another_company"] == (not one)


@pytest.mark.parametrize("nearest_agrees", [True, False])
def test_where_no_line_is_shared_the_nearest_period_decides(nearest_agrees: bool) -> None:
    """Medtronic plc states one line of its first quarter's cash flow, its predecessor none of
    that quarter: whose figures they are is read off the periods both state, of any statement."""
    near, far = (10.0, 99.0) if nearest_agrees else (99.0, 10.0)
    own = [
        _of("2018-03-31", {"depreciation": 1.0}, statement="cash"),
        _of("2017-12-31", {"revenue": 10.0}, "annual"),
        _of("2012-12-31", {"revenue": 10.0}, "annual"),
    ]
    earlier = [
        _of("2017-12-31", {"revenue": near}, "annual"),
        _of("2012-12-31", {"revenue": far}, "annual"),
    ]
    late = _of("2018-03-31", {"capital_expenditure": 7.0}, statement="cash")
    out = _joined(own, earlier, [*earlier, late | {"source_code": "sec-xbrl-ytd"}])
    cash = [r for r in out.rows if r["statement"] == "cash"]
    assert [r["source_code"] for r in cash] == ["sec-xbrl", "sec-xbrl-ytd"][: 1 + nearest_agrees]
    # So it is where both state the period, each another line of it.
    another = _of("2018-03-31", {"stock_based_comp": 4.0}, statement="cash")
    both = _joined(own, [*earlier, another])
    added = {"stock_based_comp": 4.0} if nearest_agrees else {}
    assert _said(both) == {"depreciation": 1.0, **added}
    # With nothing at all to go by, nothing is put together.
    alone = _joined(own[:1], [], [late])
    assert _said(alone) == {"depreciation": 1.0}


def test_a_quarter_worked_out_for_the_chain_gets_a_row_of_its_own() -> None:
    """It is another source's figure, and only the lines the successor leaves out are its."""
    own = [_of("2018-03-31", {"depreciation": 7.0, "buyback": 2.0}, statement="cash")]
    earlier = [_of("2018-03-24", {"depreciation": 7.0}, statement="cash")]
    worked_out = _of("2018-03-24", {"operating_cash_flow": 9.0, "buyback": 3.0}, statement="cash")
    worked_out["source_code"] = "sec-xbrl-ytd"
    out = _joined(own, earlier, [*earlier, worked_out])
    assert [(r["source_code"], r["period_ending"]) for r in out.rows] == [
        ("sec-xbrl", "2018-03-31"),
        ("sec-xbrl-ytd", "2018-03-31"),  # the successor's day, so the two rows are one quarter
    ]
    assert json.loads(out.rows[1]["data"]) == {
        "period_ending": "2018-03-31",
        "operating_cash_flow": 9.0,
    }


def test_a_shell_s_empty_lines_give_way_and_its_others_stay() -> None:
    """Qorvo was registered a year before RF Micro became it. Its first report gives the quarter a
    revenue of 0 beside the quarter's own cost, and earnings per share restated for a one-for-four
    consolidation that the predecessor's are not."""
    own = _of(
        "2018-03-31",
        {"revenue": 0.0, "cost_of_revenue": 195.0, "gross_profit": -195.0, "eps_basic": 0.54},
        computed=["gross_profit"],
        share_basis="2018-11-07",
    )
    earlier = _of(
        "2018-03-31",
        {
            "revenue": 362.0, "cost_of_revenue": 195.0, "gross_profit": 167.0,
            "eps_basic": 0.14, "shares_basic": 286.0,
        },
        share_basis="2018-05-10",
    )  # fmt: skip
    out = _joined([own], [earlier])
    assert _said(out) == {
        "revenue": 362.0,
        "cost_of_revenue": 195.0,
        "gross_profit": 167.0,
        "eps_basic": 0.54,
    }
    assert out.rows[0]["share_basis"] == "2018-11-07"
    assert out.stats["chain_shells"] == 1


@pytest.mark.parametrize(
    ("own", "gives_way"),
    [
        ({"total_assets": 4.7, "cash_and_equivalents": 425.0}, True),  # Eaton plc, its own day one
        ({"total_equity": 0.0, "cash_and_equivalents": 0.0}, True),  # Paramount: no size, two lines
        ({"total_equity": 0.0}, False),  # one line of nothing can be what it says
        ({"total_equity": 0.0, "total_liabilities": 0.0, "cash_and_equivalents": 425.0}, False),
        ({"total_assets": 18000.0, "total_equity": 0.0}, False),  # its size is the company's
    ],
)
def test_what_makes_a_shell(own: Lines, gives_way: bool) -> None:
    whole = {
        "total_assets": 18800.0, "total_equity": 8220.0, "total_liabilities": 10558.0,
        "cash_and_equivalents": 425.0,
    }  # fmt: skip
    out = _joined(
        [_of("2018-03-31", own, statement="balance")],
        [_of("2018-03-31", whole, statement="balance")],
    )
    assert out.stats["chain_shells"] == gives_way
    if gives_way:
        assert _said(out) == whole


@pytest.mark.parametrize("basis", [None, "2018-05-10", "2018-11-07"])
def test_one_row_s_per_share_figures_are_stated_for_one_day(basis: str | None) -> None:
    own = _of("2018-03-31", {"net_income": 5.0}, share_basis=basis)
    earlier = _of(
        "2018-03-31",
        {"net_income": 5.0, "shares_basic": 286.0, "income_tax": 1.0},
        share_basis="2018-05-10",
    )
    out = _joined([own], [earlier])
    another_day = basis == "2018-11-07"
    shares = {} if another_day else {"shares_basic": 286.0}
    assert _said(out) == {"net_income": 5.0, "income_tax": 1.0, **shares}
    assert out.rows[0]["share_basis"] == ("2018-11-07" if another_day else "2018-05-10")


def test_a_period_after_the_succession_is_the_successor_s_alone() -> None:
    own = _of("2019-03-31", {"revenue": 10.0})
    theirs = _of("2019-03-31", {"revenue": 10.0, "income_tax": 1.0})
    assert _said(_joined([own], [theirs])) == {"revenue": 10.0}
    nothing = _of("2019-03-31", {"revenue": 0.0})
    assert _said(_joined([nothing], [theirs])) == {"revenue": 0.0}


# --- one company, one revenue --------------------------------------------------------------------

SAYS_WHOLE = Concept("revenue", "us-gaap", "Revenues", 80, "USD")
SAYS_NET = Concept("revenue", "us-gaap", "RevenuesNetOfInterestExpense", 60, "USD")
SAYS_CONTRACT = Concept(
    "revenue", "us-gaap", "RevenueFromContractWithCustomerExcludingAssessedTax", 100, "USD"
)
SAYS_CASH = Concept("cash_and_equivalents", "us-gaap", "Cash", 60, "USD")
SAYS_CASH_AND_EQUIVALENTS = Concept(
    "cash_and_equivalents", "us-gaap", "CashAndCashEquivalentsAtCarryingValue", 100, "USD"
)
WORDS = [SAYS_CONTRACT, SAYS_WHOLE, SAYS_NET, SAYS_CASH, SAYS_CASH_AND_EQUIVALENTS]


def tagged(concept: Concept, end: str, value: float, *, year: bool = True) -> sec_facts.Fact:
    last = date.fromisoformat(end)
    start = last - timedelta(days=364) if year else None
    return sec_facts.Fact(
        "us-gaap", concept.concept, "USD", start, last, value, "a", last.year, "FY", "10-K",
        date(last.year + 1, 2, 1), None,
    )  # fmt: skip


def first_choice(
    facts: list[sec_facts.Fact], yahoo: dict[tuple[str, date], float]
) -> tuple[str, Counter[str]]:
    stats: Counter[str] = Counter()
    named = sec_facts.for_company(WORDS, facts, {"revenue": yahoo}, stats)
    used = {f.concept for f in facts}
    top = max(
        (c for c in named if c.metric_code == "revenue" and c.concept in used),
        key=lambda c: c.priority,
    )
    return top.concept, stats


def test_a_landlord_s_rent_is_revenue_though_no_contract_states_it() -> None:
    """Its contract revenue is the services around the lease, a tenth of what it earns."""
    facts = [tagged(SAYS_CONTRACT, "2023-12-31", 40.0), tagged(SAYS_WHOLE, "2023-12-31", 400.0)]
    top, stats = first_choice(facts, {})
    assert top == "Revenues"
    assert stats["revenue_is_whole"] == 1


def test_a_lender_s_word_for_the_whole_is_net_of_interest() -> None:
    """American Express: fees of 24,780m in 2017 beside 33,471m of revenues net of interest."""
    facts = [
        tagged(SAYS_CONTRACT, "2017-12-31", 24_780.0),
        tagged(SAYS_NET, "2017-12-31", 33_471.0),
    ]
    assert first_choice(facts, {})[0] == "RevenuesNetOfInterestExpense"


def test_a_whole_smaller_than_its_part_is_another_line() -> None:
    """General Mills states 1,957m under `Revenues` and 20,094m of sales to customers."""
    facts = [
        tagged(SAYS_CONTRACT, "2023-05-28", 20_094.0),
        tagged(SAYS_WHOLE, "2023-05-28", 1_957.0),
    ]
    top, stats = first_choice(facts, {})
    assert top == SAYS_CONTRACT.concept
    assert stats["revenue_is_contract"] == 1


def test_yahoo_s_figure_settles_it_for_the_years_yahoo_does_not_cover() -> None:
    """Hasbro's `Revenues` counts sales between its segments. One covered year out of three says so,
    and the answer holds for the other two."""
    facts = [
        tagged(c, f"{y}-12-25", v)
        for y in (2018, 2019, 2022)
        for c, v in ((SAYS_CONTRACT, 5_857.0), (SAYS_WHOLE, 6_666.0))
    ]
    assert first_choice(facts, {})[0] == "Revenues"
    covered = {("annual", date(2022, 12, 31)): 5_857.0}
    assert first_choice(facts, covered)[0] == SAYS_CONTRACT.concept
    # A quarter's figure at the same end says nothing about the year.
    assert first_choice(facts, {("quarter", date(2022, 12, 31)): 5_857.0})[0] == "Revenues"


def test_two_words_for_one_number_leave_the_order_alone() -> None:
    facts = [tagged(SAYS_CONTRACT, "2023-12-31", 400.0), tagged(SAYS_WHOLE, "2023-12-31", 401.0)]
    top, stats = first_choice(facts, {})
    assert top == SAYS_CONTRACT.concept
    assert not stats


def test_the_latest_filing_of_each_figure_is_the_one_compared() -> None:
    """A year first filed as one number under both names, whose contract revenue a later filing
    states at a tenth of it. In whichever order SEC lists the two."""
    first = tagged(SAYS_CONTRACT, "2023-12-31", 400.0)
    later = replace(first, value=40.0, accession="b", filed=date(2025, 2, 1))
    whole = tagged(SAYS_WHOLE, "2023-12-31", 400.0)
    for facts in ([first, later, whole], [later, first, whole]):
        assert first_choice(facts, {})[0] == "Revenues"


def test_cash_is_not_read_where_it_is_something_else_for_the_filer() -> None:
    """Its cash alone, beside cash and equivalents: a hole filled with it would show a fall that
    never happened. Where the two agree it is the same line, and fills the hole."""

    def reads_cash(cash: float) -> bool:
        facts = [
            tagged(c, "2023-12-31", v, year=False)
            for c, v in ((SAYS_CASH, cash), (SAYS_CASH_AND_EQUIVALENTS, 900.0))
        ]
        named = sec_facts.for_company(WORDS, facts, {}, Counter())
        return any(c.concept == "Cash" for c in named)

    assert not reads_cash(12.0)
    assert reads_cash(900.0)
    assert any(c.concept == "Cash" for c in sec_facts.for_company(WORDS, [], {}, Counter()))


def test_a_whole_that_states_less_than_another_name_is_read_last() -> None:
    """Illinois Tool Works: 7,556m under the name of the whole, 8,969m under the goods sold."""
    whole = Concept("cost_of_revenue", "us-gaap", "CostOfRevenue", 110, "USD")
    goods = Concept("cost_of_revenue", "us-gaap", "CostOfGoodsAndServicesSold", 100, "USD")

    def order(*years: tuple[float | None, float | None]) -> list[str]:
        facts = [
            tagged(c, f"{2020 + i}-12-31", v)
            for i, year in enumerate(years)
            for c, v in zip((whole, goods), year, strict=True)
            if v is not None
        ]
        named = sec_facts.for_company([whole, goods], facts, {}, Counter())
        return [c.concept for c in sorted(named, key=lambda c: -c.priority)]

    usual = ["CostOfRevenue", "CostOfGoodsAndServicesSold"]
    # A year stated only under the first name is still read, after the other.
    assert order((7_604.0, 8_858.0), (7_556.0, 8_969.0), (7_900.0, None)) == usual[::-1]
    # One year of three is a restatement or a slip, and a rounding is no difference.
    assert order((90.0, 100.0), (120.0, 100.0), (130.0, 100.0)) == usual
    assert order((99.5, 100.0), (99.5, 100.0)) == usual
    assert order((120.0, None), (None, 100.0)) == usual


def test_yahoo_s_figures_are_read_per_security_and_line() -> None:
    end = date(2022, 12, 31)
    conn = _Conn(
        [
            ("s", "revenue", "annual", end, "5857000000", 1),
            ("s", "sga_expense", "annual", end, "-7", -1),
        ]
    )
    assert sec_facts.yahoo_figures(conn, ["s"]) == {
        "s": {"revenue": {("annual", end): 5_857_000_000.0}, "sga_expense": {("annual", end): 7.0}}
    }
    assert conn.sql[0][1] == (["s"], list(sec_facts.JUDGED))
    assert set(sec_facts.JUDGED) == {
        "revenue", "gross_profit", "sga_expense", "total_liabilities", "stock_based_comp",
        "pretax_income", "net_income", "total_equity", *sec_facts.STAND_BYS, *sec_facts.SETTLED,
    }  # fmt: skip
    # An outflow comes in the filing's own sign, so the two can be held against each other.
    assert "f.sign * coalesce(own.sign, 1)" in conn.sql[0][0]


# --- a bank's revenue ----------------------------------------------------------------------------

SAYS_INTEREST = Concept("net_interest_income", "us-gaap", "InterestIncomeExpenseNet", 100, "USD")
SAYS_OTHER = Concept("noninterest_income", "us-gaap", "NoninterestIncome", 100, "USD")
BANK_WORDS = [*WORDS, SAYS_INTEREST, SAYS_OTHER]
BANK_LINES = {
    "revenue": "income", "net_interest_income": "income", "noninterest_income": "income",
    "cash_and_equivalents": "balance",
}  # fmt: skip


def lender(end: str, interest: float, other: float, **words: float) -> list[sec_facts.Fact]:
    """A year of the two bank lines, with whatever else it states."""
    named = {"contract": SAYS_CONTRACT, "whole": SAYS_WHOLE}
    return [
        tagged(SAYS_INTEREST, end, interest),
        tagged(SAYS_OTHER, end, other),
        *(tagged(named[w], end, v) for w, v in words.items()),
    ]


def bank_rows(
    facts: list[sec_facts.Fact], stats: Counter[str] | None = None
) -> dict[str, dict[str, Any]]:
    years = sorted({f.end.year for f in facts})
    named = sec_facts.for_company(BANK_WORDS, facts, {}, Counter() if stats is None else stats)
    out = sec_facts.statement_rows(
        facts, yearly(*years), named, BANK_LINES,
        security_ids=["s"], known_currencies=KNOWN, as_of="2026-12-27T12:00:00+00:00",
    )  # fmt: skip
    return {r["period_ending"][:4]: json.loads(r["data"]) for r in out.rows}


def yearly(*years: int) -> Calendar:
    return fiscal.calendar_from_sec(
        [
            fiscal.Report(f"a{y}", "10-K", date(y, 12, 31), "annual", date(y + 1, 2, 1))
            for y in years
        ],
        {f"a{y}": fiscal.FilingLabel(y, "FY") for y in years},
        [fiscal.Span(f"a{y}", "10-K", date(y, 1, 1), date(y, 12, 31), 5) for y in years],
    )


def test_a_bank_s_fees_are_not_its_revenue() -> None:
    """Fifth Third tags 577m of contract revenue for 2023 and no total. Its two lines are 8,708m."""
    stats: Counter[str] = Counter()
    facts = [
        *lender("2023-12-31", 5_827.0, 2_881.0, contract=577.0),
        *lender("2022-12-31", 5_609.0, 2_766.0, contract=560.0),
    ]
    rows = bank_rows(facts, stats)
    assert rows["2023"]["revenue"] == 8_708.0
    assert rows["2023"]["computed"] == ["revenue"]
    assert (rows["2023"]["net_interest_income"], rows["2023"]["noninterest_income"]) == (
        5_827.0, 2_881.0,
    )  # fmt: skip
    assert stats["revenue_is_bank"] == 1


def test_a_total_the_bank_states_itself_is_not_marked_as_computed() -> None:
    """JPMorgan's `Revenues` is the sum, so the year it states no total is the only computed one."""
    rows = bank_rows(
        [
            *lender("2024-12-31", 92_583.0, 84_973.0, whole=177_556.0),
            *lender("2023-12-31", 89_267.0, 68_837.0),
        ]
    )
    assert rows["2024"]["revenue"] == 177_556.0
    assert "computed" not in rows["2024"]
    assert rows["2023"]["revenue"] == 158_104.0
    assert rows["2023"]["computed"] == ["revenue"]


def test_a_total_before_the_interest_a_bank_pays_is_not_read() -> None:
    """Mitsubishi UFJ's `Revenues` is gross: 11.9tn yen, of which it keeps 6.9tn. In a year with no
    second line to add, the gross figure is no stand-in."""
    rows = bank_rows(
        [
            *lender("2024-12-31", 3_000.0, 3_938.0, whole=11_867.0),
            tagged(SAYS_WHOLE, "2023-12-31", 10_000.0),
            tagged(SAYS_INTEREST, "2023-12-31", 2_900.0),
        ]
    )
    assert rows["2024"]["revenue"] == 6_938.0
    assert "revenue" not in rows["2023"]


def test_a_shop_with_a_lending_arm_is_not_a_bank() -> None:
    stats: Counter[str] = Counter()
    rows = bank_rows(lender("2023-12-31", 40.0, 10.0, contract=2_000.0), stats)
    assert rows["2023"]["revenue"] == 2_000.0
    assert not stats["revenue_is_bank"]


def test_two_filings_figures_are_never_added_together() -> None:
    """The later filing restates one line alone; the sum stays the one a filing states whole."""
    facts = lender("2023-12-31", 100.0, 50.0)
    restated = replace(facts[0], value=70.0, accession="b", filed=date(2025, 2, 1))
    for given in ([*facts, restated], [restated, *facts]):
        assert bank_rows(given)["2023"]["revenue"] == 150.0


# --- a line added up from its parts --------------------------------------------------------------

DEPRECIATION = Concept("depreciation", "us-gaap", "Depreciation", 60, "USD")
FULL_DEPRECIATION = Concept(
    "depreciation", "us-gaap", "DepreciationDepletionAndAmortization", 95, "USD"
)
CURRENT_LONG = Concept("short_term_debt", "us-gaap", "LongTermDebtCurrent", 100, "USD")
LOANS = Concept("short_term_debt", "us-gaap", "ShortTermBorrowings", 90, "USD")
PAPER = Concept("short_term_debt", "us-gaap", "CommercialPaper", 80, "USD")
OTHER_LOANS = Concept("short_term_debt", "us-gaap", "OtherShortTermBorrowings", 75, "USD")
ALL_CURRENT = Concept("short_term_debt", "us-gaap", "DebtCurrent", 110, "USD")
AMORTISATION = Concept("", "us-gaap", "AmortizationOfIntangibleAssets", 0, "USD")
GOODS = Concept("cost_of_revenue", "us-gaap", "CostOfGoodsAndServicesSold", 100, "USD")
ALL_COST = Concept("cost_of_revenue", "us-gaap", "CostOfRevenue", 110, "USD")
CARE = Concept("", "us-gaap", "PolicyholderBenefitsAndClaimsIncurredNet", 0, "USD")
LONG_TERM = Concept("long_term_debt", "us-gaap", "LongTermDebt", 90, "USD")
CONVERTIBLE = Concept("", "us-gaap", "ConvertibleDebtNoncurrent", 0, "USD")
CREDIT_LINE = Concept("", "us-gaap", "LongTermLineOfCredit", 0, "USD")
BORROWINGS = Concept("long_term_debt", "ifrs-full", "LongtermBorrowings", 80, "USD")
BONDS = Concept("", "ifrs-full", "NoncurrentPortionOfNoncurrentBondsIssued", 0, "USD")
BANK_LOANS = Concept("", "ifrs-full", "NoncurrentPortionOfNoncurrentLoansReceived", 0, "USD")
OWN_PROFIT = Concept("net_income", "us-gaap", "NetIncomeLoss", 100, "USD")
SHARED_PROFIT = Concept("net_income", "us-gaap", "ProfitLoss", 70, "USD")
MINORITY = Concept("", "us-gaap", "NetIncomeLossAttributableToNoncontrollingInterest", 0, "USD")


def parts_read(
    *stated: tuple[Concept, float], yahoo: dict[str, dict[tuple[str, date], float]] | None = None
) -> dict[str, Any]:
    """One year's lines for a filer that states these figures, the sums read as in production."""
    known = [
        DEPRECIATION, FULL_DEPRECIATION, CURRENT_LONG, LOANS, PAPER, OTHER_LOANS, ALL_CURRENT,
        GOODS, ALL_COST, LONG_TERM, BORROWINGS, OWN_PROFIT, SHARED_PROFIT,
    ]  # fmt: skip
    conn = _Conn([(c.metric_code, c.taxonomy, c.concept, c.priority, c.unit) for c in known])
    over_a_year = ("Dep", "Amort", "Cost", "Pol", "NetIncome", "ProfitLoss")
    facts = [
        replace(
            tagged(c, "2023-12-31", v, year=c.concept.startswith(over_a_year)),
            taxonomy=c.taxonomy,
        )
        for c, v in stated
    ]
    # As the lane reads them: a line only Yahoo's figures can confirm is not read without them.
    named = sec_facts.for_company(sec_facts.concepts(conn), facts, yahoo or {}, Counter())
    out = sec_facts.statement_rows(
        facts,
        yearly(2023), named,
        {
            "depreciation": "cash", "short_term_debt": "balance", "long_term_debt": "balance",
            "cost_of_revenue": "income", "net_income": "income", "pretax_income": "income",
        },
        security_ids=["s"], known_currencies=KNOWN, as_of="2026-12-27T12:00:00+00:00",
        yahoo=yahoo or {},
    )  # fmt: skip
    # A tag only a sum reads is not one nobody mapped.
    assert out.stats["unmapped_metric"] == 0
    # A balance at a year end is the fourth quarter's too; the year's rows are the ones read here.
    return {
        k: v
        for r in out.rows
        if r["period_type"] == "annual"
        for k, v in json.loads(r["data"]).items()
        if k != "period_ending"
    }


def test_depreciation_alone_is_completed_with_the_amortisation_beside_it() -> None:
    assert parts_read((DEPRECIATION, 100.0), (AMORTISATION, 40.0)) == {
        "depreciation": 140.0,
        "computed": ["depreciation"],
    }
    # The filer's own full figure is not the sum of two of its parts.
    full = parts_read((DEPRECIATION, 100.0), (AMORTISATION, 40.0), (FULL_DEPRECIATION, 155.0))
    assert full == {"depreciation": 155.0}
    # Amortisation by itself is no depreciation figure, and depreciation by itself is what it is.
    assert parts_read((AMORTISATION, 40.0)) == {}
    assert parts_read((DEPRECIATION, 100.0)) == {"depreciation": 100.0}


def test_profit_is_the_company_s_own_after_its_minority_owners_share() -> None:
    """Texas Roadhouse files 414.3m of shared profit and 8.8m of it for others, and no line of its
    own outside its pay table."""
    assert parts_read((SHARED_PROFIT, 414.0), (MINORITY, 9.0)) == {
        "net_income": 405.0,
        "computed": ["net_income"],
    }
    # The others' share of a loss is taken away too: Stratus made 2.0m where all of it lost 1.9m.
    assert parts_read((SHARED_PROFIT, -2.0), (MINORITY, -4.0))["net_income"] == 2.0
    # Its own word for it comes first, and without the others' share the shared profit is all.
    assert parts_read((SHARED_PROFIT, 414.0), (MINORITY, 9.0), (OWN_PROFIT, 404.0)) == {
        "net_income": 404.0
    }
    assert parts_read((SHARED_PROFIT, 414.0)) == {"net_income": 414.0}


def test_one_debt_under_two_names_is_counted_once() -> None:
    """T-Mobile, Devon, AMD: the current part of long-term debt is also filed as borrowings."""
    assert parts_read((CURRENT_LONG, 5_164.0), (LOANS, 5_164.0))["short_term_debt"] == 5_164.0
    notes = parts_read((CONVERTIBLE, 151.0), (CREDIT_LINE, 151.0))
    assert notes["long_term_debt"] == 151.0
    # Two different debts are both owed, however close.
    assert parts_read((CURRENT_LONG, 126.0), (PAPER, 125.0))["short_term_debt"] == 251.0
    # A cost of goods and a cost of care of one size are two costs.
    assert parts_read((GOODS, 50.0), (CARE, 50.0))["cost_of_revenue"] == 100.0


# --- a line put together, as Yahoo's figures for the company judge it ----------------------------

OWN_SGA = Concept("sga_expense", "us-gaap", "SellingGeneralAndAdministrativeExpense", 100, "USD")
ADMIN = Concept("", "us-gaap", "GeneralAndAdministrativeExpense", 0, "USD")
SELLING = Concept("", "us-gaap", "SellingAndMarketingExpense", 0, "USD")
MARKETING = Concept("", "us-gaap", "MarketingExpense", 0, "USD")
OWN_LIABILITIES = Concept("total_liabilities", "us-gaap", "Liabilities", 100, "USD")
ASSETS = Concept("total_assets", "us-gaap", "Assets", 100, "USD")
EQUITY = Concept("total_equity", "us-gaap", "StockholdersEquity", 100, "USD")
MINORITY_EQUITY = Concept("", "us-gaap", "MinorityInterest", 0, "USD")
ALL_EQUITY = Concept(
    "total_equity", "us-gaap",
    "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest", 90, "USD",
)  # fmt: skip
REDEEMABLE = Concept(
    "", "us-gaap",
    "TemporaryEquityCarryingAmountIncludingPortionAttributableToNoncontrollingInterests", 0, "USD",
)  # fmt: skip
PARENT_REDEEMABLE = Concept(
    "", "us-gaap", "TemporaryEquityCarryingAmountAttributableToParent", 0, "USD"
)
OTHERS_REDEEMABLE = Concept(
    "", "us-gaap", "RedeemableNoncontrollingInterestEquityCarryingAmount", 0, "USD"
)
OWN_GROSS = Concept("gross_profit", "us-gaap", "GrossProfit", 100, "USD")
SALES = Concept("revenue", "us-gaap", "SalesRevenueNet", 70, "USD")
GOODS_SOLD = Concept("", "us-gaap", "SalesRevenueGoodsNet", 0, "USD")
SERVICES_SOLD = Concept("", "us-gaap", "SalesRevenueServicesNet", 0, "USD")
OLD_COST = Concept("", "us-gaap", "CostOfGoodsSold", 0, "USD")
OLD_SERVICE_COST = Concept("", "us-gaap", "CostOfServices", 0, "USD")
NOTE_PAY = Concept("", "us-gaap", "AllocatedShareBasedCompensationExpense", 0, "USD")
OWN_CASH = Concept(
    "cash_and_equivalents", "us-gaap", "CashAndCashEquivalentsAtCarryingValue", 100, "USD"
)
ALL_CASH = Concept(
    "", "us-gaap", "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents", 0, "USD"
)
BANK_CASH = Concept("", "us-gaap", "CashAndDueFromBanks", 0, "USD")
TAX = Concept("income_tax", "us-gaap", "IncomeTaxExpenseBenefit", 100, "USD")
BASIC = Concept("eps_basic", "us-gaap", "EarningsPerShareBasic", 100, "USD/shares")
JUDGED_LINES = {
    "sga_expense": "income", "gross_profit": "income", "revenue": "income",
    "cost_of_revenue": "income", "total_liabilities": "balance", "total_assets": "balance",
    "total_equity": "balance", "stock_based_comp": "cash", "cash_and_equivalents": "balance",
    "pretax_income": "income", "net_income": "income", "income_tax": "income",
    "eps_diluted": "income", "eps_basic": "income", "short_term_debt": "balance",
}  # fmt: skip


def years_read(
    years: dict[int, list[tuple[Concept, float]]],
    yahoo: dict[str, dict[int, float]] | None = None,
    stats: Counter[str] | None = None,
) -> dict[int, dict[str, Any]]:
    """Each year's lines for a filer that states these figures, beside Yahoo's for the company."""
    known = [
        OWN_SGA, OWN_LIABILITIES, ASSETS, EQUITY, ALL_EQUITY, OWN_GROSS, SALES, GOODS, ALL_COST,
        OWN_CASH, OWN_PROFIT, SHARED_PROFIT, TAX, BASIC, CURRENT_LONG, LOANS,
    ]  # fmt: skip
    concepts = sec_facts.concepts(
        _Conn([(c.metric_code, c.taxonomy, c.concept, c.priority, c.unit) for c in known])
    )
    balance = {
        c.concept
        for c in (
            OWN_LIABILITIES, ASSETS, EQUITY, ALL_EQUITY, MINORITY_EQUITY, REDEEMABLE,
            PARENT_REDEEMABLE, OTHERS_REDEEMABLE, OWN_CASH, ALL_CASH, BANK_CASH, CURRENT_LONG,
            LOANS,
        )
    }  # fmt: skip
    facts = [
        tagged(c, f"{y}-12-31", v, year=c.concept not in balance)
        for y, stated in years.items()
        for c, v in stated
    ]
    theirs = {
        line: {("annual", date(y, 12, 31)): v for y, v in of_line.items()}
        for line, of_line in (yahoo or {}).items()
    }
    counted: Counter[str] = Counter() if stats is None else stats
    named = sec_facts.for_company(concepts, facts, theirs, counted)
    out = sec_facts.statement_rows(
        facts, yearly(*years), named, JUDGED_LINES, security_ids=["s"], known_currencies=KNOWN,
        as_of="2026-12-27T12:00:00+00:00", yahoo=theirs,
    )  # fmt: skip
    counted.update(out.stats)
    read: dict[int, dict[str, Any]] = {y: {} for y in years}
    for r in out.rows:
        if r["period_type"] == "annual":
            read[int(r["period_ending"][:4])].update(json.loads(r["data"]))
    return read


def test_selling_and_administrative_cost_is_its_two_parts() -> None:
    """Read for the years nobody else covers too, unless Yahoo's figures refute it."""
    parts = {y: [(ADMIN, 60.0), (SELLING, 40.0)] for y in (2012, 2022, 2023)}
    assert years_read(parts)[2012]["sga_expense"] == 100.0
    agreed = years_read(parts, {"sga_expense": {2022: 100.0, 2023: 101.0}})
    assert agreed[2012]["sga_expense"] == 100.0 and "sga_expense" in agreed[2012]["computed"]
    refuted = years_read(parts, {"sga_expense": {2022: 160.0, 2023: 170.0}})
    assert not any("sga_expense" in year for year in refuted.values())
    # One year each way settles nothing, and the parts stand.
    split = years_read(parts, {"sga_expense": {2022: 160.0, 2023: 100.0}})
    assert split[2012]["sga_expense"] == 100.0
    # The filer's own total comes first.
    own = years_read({2023: [(ADMIN, 60.0), (SELLING, 40.0), (OWN_SGA, 103.0)]})
    assert own[2023]["sga_expense"] == 103.0


def test_a_part_alone_is_the_line_only_where_yahoo_says_so() -> None:
    """A biotech's administrative cost is all it has. An asset manager's is a fraction, and with
    nobody to say which it is, it is not read."""
    alone = {y: [(ADMIN, 60.0)] for y in (2012, 2023)}
    assert "sga_expense" not in years_read(alone)[2012]
    assert years_read(alone, {"sga_expense": {2023: 60.0}})[2012]["sga_expense"] == 60.0
    assert "sga_expense" not in years_read(alone, {"sga_expense": {2023: 400.0}})[2012]
    three = {y: [(ADMIN, 60.0)] for y in (2012, 2021, 2022, 2023)}
    mostly_not = {"sga_expense": {2021: 60.0, 2022: 300.0, 2023: 400.0}}
    assert "sga_expense" not in years_read(three, mostly_not)[2012]
    with_ads = {y: [(ADMIN, 60.0), (MARKETING, 5.0)] for y in (2012, 2023)}
    assert "sga_expense" not in years_read(with_ads)[2012]
    assert years_read(with_ads, {"sga_expense": {2023: 65.0}})[2012]["sga_expense"] == 65.0
    assert years_read(with_ads, {"sga_expense": {2023: 60.0}})[2012]["sga_expense"] == 60.0
    pay = {y: [(NOTE_PAY, 9.0)] for y in (2012, 2023)}
    assert "stock_based_comp" not in years_read(pay)[2012]
    assert years_read(pay, {"stock_based_comp": {2023: 9.0}})[2012]["stock_based_comp"] == 9.0


def test_the_name_the_company_s_own_years_confirm_goes_first() -> None:
    """GE HealthCare states the debt due within a year twice, 1,002m as borrowings and 1,006m as the
    current part of its long-term debt, and the two added up were served as 2,008m."""
    stats: Counter[str] = Counter()
    twice = {
        2012: [(CURRENT_LONG, 710.0), (LOANS, 700.0)],
        2022: [(CURRENT_LONG, 1_006.0), (LOANS, 1_002.0)],
        2023: [(CURRENT_LONG, 1_530.0), (LOANS, 1_502.0)],
    }
    theirs = {"short_term_debt": {2022: 1_006.0, 2023: 1_530.0}}
    # The two names were a percent or more apart in 2012, where nobody else has a figure.
    read = years_read(twice, theirs, stats)
    assert [read[y]["short_term_debt"] for y in twice] == [710.0, 1_006.0, 1_530.0]
    assert stats["name_refuted"] == 1
    # Two different debts are added up, as for most filers, and where nobody says anything.
    both = {y: [(CURRENT_LONG, 40.0), (LOANS, 30.0)] for y in (2012, 2023)}
    assert years_read(both, {"short_term_debt": {2023: 70.0}})[2012]["short_term_debt"] == 70.0
    assert years_read(both)[2012]["short_term_debt"] == 70.0
    # Refuted, and no other name confirmed: the ranking stands.
    assert years_read(both, {"short_term_debt": {2023: 95.0}})[2012]["short_term_debt"] == 70.0


def test_a_refuted_name_still_states_the_years_the_other_leaves_out() -> None:
    """A part of the line is better than none, and no figure a filing states is dropped."""
    years = {
        2012: [(CURRENT_LONG, 30.0)],
        2022: [(CURRENT_LONG, 30.0), (LOANS, 40.0)],
        2023: [(CURRENT_LONG, 30.0), (LOANS, 45.0)],
    }
    read = years_read(years, {"short_term_debt": {2022: 40.0, 2023: 45.0}})
    assert [read[y]["short_term_debt"] for y in years] == [30.0, 40.0, 45.0]


def test_the_figure_yahoo_states_for_the_very_year_is_the_one_read() -> None:
    """The company's years go both ways, so the vote says nothing and the ranking stands. Where one
    of the figures it states for a year is Yahoo's for that year, that one is the line."""
    years = {
        2012: [(CURRENT_LONG, 40.0), (LOANS, 30.0)],
        2022: [(CURRENT_LONG, 41.0), (LOANS, 30.0)],
        2023: [(CURRENT_LONG, 45.0), (LOANS, 40.0)],
    }
    read = years_read(years, {"short_term_debt": {2022: 71.0, 2023: 45.0}})
    assert [read[y]["short_term_debt"] for y in years] == [70.0, 71.0, 45.0]


def test_a_figure_since_restated_does_not_come_back() -> None:
    """Yahoo still has the 60m of the first report. The later one is the company's word."""
    end = "2023-12-31"
    first = tagged(OWN_LIABILITIES, end, 60.0, year=False)
    later = replace(first, value=75.0, filed=date(2025, 2, 1), accession="b")
    assert slips_read([first, later], "total_liabilities", 60.0) == ({"total_liabilities": 75.0}, 0)


def slips_read(
    facts: list[sec_facts.Fact], metric: str, theirs: float
) -> tuple[dict[str, float], int]:
    """2023's lines beside one figure of Yahoo's, and how many facts were not read as slips."""
    known = [OWN_PROFIT, SHARED_PROFIT, OWN_LIABILITIES, EQUITY, TAX]
    concepts = sec_facts.concepts(
        _Conn([(c.metric_code, c.taxonomy, c.concept, c.priority, c.unit) for c in known])
    )
    yahoo = {metric: {("annual", date(2023, 12, 31)): theirs}}
    out = sec_facts.statement_rows(
        facts, yearly(2023), sec_facts.for_company(concepts, facts, yahoo, Counter()), JUDGED_LINES,
        security_ids=["s"], known_currencies=KNOWN, as_of="2026-12-27T12:00:00+00:00", yahoo=yahoo,
    )  # fmt: skip
    read: dict[str, float] = {}
    for r in out.rows:
        if r["period_type"] == "annual":
            data = json.loads(r["data"])
            read.update({k: v for k, v in data.items() if isinstance(v, float)})
    return read, out.stats["slip_not_read"]


# --- an empty line of a table --------------------------------------------------------------------

OTHER_NAME = {
    "revenue": "SalesRevenueNet",
    "capital_expenditure": "PaymentsToAcquireProductiveAssets",
    "net_income": "ProfitLoss",
    "total_equity": "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
}


def beside_a_blank(metric: str, *, filing: str = "a", blank: float = 0.0) -> float | None:
    """What is read of a line whose first name states `blank` for the year, and another name 70
    in filing "a", a year before "b"."""
    other = Concept(metric, "us-gaap", OTHER_NAME[metric], 1, "USD")
    first = Concept(metric, "us-gaap", "TheFirstName", 99, "USD")
    year = metric != "total_equity"
    empty = replace(
        tagged(first, "2023-12-31", blank, year=year), accession=filing, filed=date(2025, 2, 1)
    )
    figure = replace(
        tagged(other, "2023-12-31", 70.0, year=year), accession="a", filed=date(2024, 2, 1)
    )
    out = sec_facts.statement_rows(
        [empty, figure], yearly(2023), [first, other], LINES,
        security_ids=["s"], known_currencies=KNOWN, as_of="2027-01-02T12:00:00+00:00",
    )  # fmt: skip
    [read] = [r for r in out.rows if r["period_type"] == "annual"]
    value = json.loads(read["data"]).get(metric)
    return None if value is None else float(value)


def test_an_empty_line_beside_a_figure_is_not_the_figure() -> None:
    """Eaton's 10-Ks state `Revenues` 0 beside `SalesRevenueNet` 16,049m, and it was served 0."""
    assert beside_a_blank("revenue") == 70.0
    assert beside_a_blank("capital_expenditure") == 70.0  # Xcel's
    assert beside_a_blank("total_equity") == 70.0  # Liberty Energy's, the year before it was listed
    # A figure under the first name is the line, as it always was.
    assert beside_a_blank("revenue", blank=90.0) == 90.0


def test_a_zero_that_can_be_meant_is_kept() -> None:
    """Coty earned 9.8m in a quarter and 0.0 of it was its owners'. And what a later report states
    as nothing is nothing, whatever an earlier one said."""
    assert beside_a_blank("net_income") == 0.0
    assert beside_a_blank("revenue", filing="b") == 0.0


def test_a_loss_filed_without_its_sign_is_a_slip() -> None:
    """DBV's amended report states 72.7m for a loss of 72.7m."""
    end = "2023-12-31"
    loss = tagged(OWN_PROFIT, end, -72.7)
    unsigned = replace(loss, value=72.7, filed=date(2025, 4, 28), accession="b")
    assert slips_read([loss, unsigned], "net_income", -72.7) == ({"net_income": -72.7}, 1)
    # Alone, it is not read at all, and Yahoo's own figure stands.
    assert slips_read([unsigned], "net_income", -72.7) == ({}, 1)
    # A liability is no gain or loss: with the other sign it is another figure.
    owed = tagged(OWN_LIABILITIES, end, 72.7, year=False)
    assert slips_read([owed], "total_liabilities", -72.7) == ({"total_liabilities": 72.7}, 0)


def test_a_figure_far_from_the_company_s_own_and_yahoo_s_is_a_slip() -> None:
    """Nutanix's 2026 report gives 1,507m for the year it lost 255m."""
    end = "2023-12-31"
    first = tagged(OWN_PROFIT, end, -254.6)
    typed = replace(first, value=1_506.8, filed=date(2026, 9, 18), accession="b")
    assert slips_read([first, typed], "net_income", -254.6) == ({"net_income": -254.6}, 1)
    # A restatement is no slip, however Yahoo has it.
    restated = replace(typed, value=-301.0)
    assert slips_read([first, restated], "net_income", -254.6) == ({"net_income": -301.0}, 0)
    # Nor is a figure nobody else contradicts but Yahoo.
    assert slips_read([typed], "net_income", -254.6) == ({"net_income": 1_506.8}, 0)


def test_revenue_restated_after_a_sale_is_the_later_filing_s() -> None:
    """The Joint sold its clinics. Its 2023 was 118m in the first report, under its word for the
    whole, and is 47m in the next, under the other."""
    end = "2023-12-31"
    whole = tagged(SAYS_WHOLE, end, 117.7)
    since = replace(tagged(SAYS_CONTRACT, end, 47.0), filed=date(2025, 8, 12), accession="b")

    def read(*facts: sec_facts.Fact, theirs: float) -> float:
        yahoo = {"revenue": {("annual", date(2023, 12, 31)): theirs}}
        # The company's word for its revenue is the whole, by its other years.
        out = sec_facts.statement_rows(
            facts, yearly(2023), [replace(SAYS_WHOLE, priority=200), SAYS_CONTRACT],
            {"revenue": "income"}, security_ids=["s"], known_currencies=KNOWN,
            as_of="2026-12-27T12:00:00+00:00", yahoo=yahoo,
        )  # fmt: skip
        (annual,) = [r for r in out.rows if r["period_type"] == "annual"]
        return float(json.loads(annual["data"])["revenue"])

    assert read(whole, since, theirs=47.0) == 47.0
    # From one filing, the whole stays the whole, whatever Yahoo has for the year.
    assert read(whole, replace(since, filed=whole.filed), theirs=47.0) == 117.7
    assert read(whole, since, theirs=300.0) == 117.7


def test_a_company_s_own_loss_is_not_the_one_it_shares() -> None:
    """NextDecade states 277m under both names, and 339m of it its partners'."""
    end = "2023-12-31"
    facts = [
        tagged(OWN_PROFIT, end, 277.4), tagged(SHARED_PROFIT, end, 277.4),
        tagged(MINORITY, end, 339.2),
    ]  # fmt: skip
    read, _ = slips_read(facts, "net_income", -61.8)
    assert read["net_income"] == pytest.approx(-61.8)
    assert slips_read(facts, "net_income", 277.4)[0]["net_income"] == 277.4


def test_depreciation_that_is_already_the_whole_gets_nothing_added() -> None:
    """Carter's states 57.9m as its depreciation, 54.2m under the name for the whole and 3.7m of
    amortisation, which is the difference. The three made 61.6m."""
    whole = (FULL_DEPRECIATION, 54.2)
    parts = [(DEPRECIATION, 57.9), (AMORTISATION, 3.7)]
    assert parts_read(whole, *parts)["depreciation"] == 57.9
    assert parts_read(*parts)["depreciation"] == pytest.approx(61.6)
    # Intel's depreciation is more than the other name's too, and nothing adds up to it.
    intel = [(DEPRECIATION, 11_128.0), (AMORTISATION, 1_907.0)]
    yahoo = {"depreciation": {("annual", date(2023, 12, 31)): 13_035.0}}
    smaller = (FULL_DEPRECIATION, 6_000.0)
    assert parts_read(smaller, *intel, yahoo=yahoo)["depreciation"] == 13_035.0


def test_the_owners_share_of_a_profit_is_not_a_slip() -> None:
    """Kinetik earned 526m with its partners and 178m for itself, and Yahoo states the first."""
    end = "2023-12-31"
    facts = [tagged(OWN_PROFIT, end, 178.0), tagged(SHARED_PROFIT, end, 526.0)]
    assert slips_read(facts, "net_income", 526.0) == ({"net_income": 178.0}, 0)


def test_depreciation_is_never_the_smaller_of_two_names() -> None:
    """DTE's cash flow states 1,468m of depreciation and amortisation, and Yahoo the 1,164m of
    depreciation alone. The line is all of it. Marsh's smaller name does give way to its larger."""
    whole = Concept("depreciation", "us-gaap", "DepreciationDepletionAndAmortization", 100, "USD")
    other = Concept("depreciation", "us-gaap", "DepreciationAndAmortization", 90, "USD")

    def read(first: float, second: float, theirs: float) -> float:
        ends = ("2012-12-31", "2022-12-31", "2023-12-31")
        facts = [tagged(c, e, v) for e in ends for c, v in ((whole, first), (other, second))]
        yahoo = {"depreciation": {("annual", date(y, 12, 31)): theirs for y in (2022, 2023)}}
        named = sec_facts.for_company([whole, other], facts, yahoo, Counter())
        out = sec_facts.statement_rows(
            facts, yearly(2012, 2022, 2023), named, {"depreciation": "cash"}, security_ids=["s"],
            known_currencies=KNOWN, as_of="2026-12-27T12:00:00+00:00", yahoo=yahoo,
        )  # fmt: skip
        years = {r["period_ending"]: json.loads(r["data"])["depreciation"] for r in out.rows}
        assert len(set(years.values())) == 1
        return float(years["2012-12-31"])

    assert read(1_468.0, 1_164.0, 1_164.0) == 1_468.0
    assert read(381.0, 719.0, 719.0) == 719.0


def test_a_name_that_is_the_line_for_some_is_read_only_for_them() -> None:
    """Cash with what is restricted, for a company that names no other. A bank's is what it has at
    other banks. Yahoo's figures say which, and the filer's own line comes before either."""
    years = {y: [(ALL_CASH, 50.0), (BANK_CASH, 9.0)] for y in (2012, 2023)}
    assert "cash_and_equivalents" not in years_read(years)[2012]

    def cash(yahoo: float) -> float | None:
        read = years_read(years, {"cash_and_equivalents": {2023: yahoo}})[2012]
        return cast("float | None", read.get("cash_and_equivalents"))

    assert (cash(50.0), cash(9.0), cash(47.0)) == (50.0, 9.0, None)
    years[2012].append((OWN_CASH, 48.0))
    assert cash(50.0) == 48.0


def test_a_company_that_owes_no_tax_has_a_profit_before_it() -> None:
    years = {y: [(OWN_PROFIT, -80.0)] for y in (2012, 2022, 2023)}
    years[2012].append((TAX, 5.0))
    assert "pretax_income" not in years_read(years)[2012]
    read = years_read(years, {"pretax_income": {2022: -80.0, 2023: -80.0}})
    assert (read[2012]["pretax_income"], read[2023]["pretax_income"]) == (-75.0, -80.0)
    # The others' share of a profit is before tax too.
    shared = {y: [(SHARED_PROFIT, 90.0), (OWN_PROFIT, 80.0), (TAX, 10.0)] for y in (2012, 2023)}
    read = years_read(shared, {"pretax_income": {2023: 100.0}})
    assert read[2012]["pretax_income"] == 100.0


def test_a_stand_by_keeps_the_unit_of_its_line() -> None:
    """A loss is the same per share diluted or not, and a filer may state it once. The figure is one
    per share, so its row says when it was stated and a split restates it."""
    named = {(c.metric_code, c.concept): c.unit for c in sec_facts.concepts(_Conn([]))}
    assert named[("eps_diluted", "EarningsPerShareBasic as eps_diluted")] == "USD/shares"
    assert named[("cash_and_equivalents", "CashAndDueFromBanks as cash_and_equivalents")] == "USD"
    assert named[(sec_facts.PART, "WeightedAverageNumberOfShareOutstandingBasicAndDiluted")] == (
        "shares"
    )
    loss = {y: [(BASIC, -2.5)] for y in (2012, 2023)}
    assert "eps_diluted" not in years_read(loss)[2012]
    assert years_read(loss, {"eps_diluted": {2023: -2.5}})[2012]["eps_diluted"] == -2.5


def test_liabilities_are_the_assets_the_owners_do_not_own() -> None:
    def owed(*stated: tuple[Concept, float]) -> float | None:
        lines = years_read({2023: [(ASSETS, 1_000.0), *stated]})[2023]
        return cast("float | None", lines.get("total_liabilities"))

    assert owed((EQUITY, 300.0)) == 700.0
    # The others' share of a subsidiary is no debt, whichever way it is stated.
    assert owed((EQUITY, 300.0), (MINORITY_EQUITY, 50.0)) == 650.0
    assert owed((EQUITY, 300.0), (MINORITY_EQUITY, 50.0), (ALL_EQUITY, 350.0)) == 650.0
    # Shares a company may have to buy back are neither, once for all or in two parts.
    assert owed((ALL_EQUITY, 350.0), (REDEEMABLE, 20.0)) == 630.0
    assert owed((ALL_EQUITY, 350.0), (REDEEMABLE, 20.0), (OTHERS_REDEEMABLE, 12.0)) == 630.0
    assert owed((EQUITY, 300.0), (PARENT_REDEEMABLE, 20.0), (OTHERS_REDEEMABLE, 12.0)) == 668.0
    # One figure under two names is one.
    assert owed((EQUITY, 300.0), (PARENT_REDEEMABLE, 20.0), (OTHERS_REDEEMABLE, 20.0)) == 680.0
    assert owed((EQUITY, 300.0), (OWN_LIABILITIES, 690.0)) == 690.0
    assert owed() is None
    # A balance is judged by the year's figure too.
    years = {y: [(ASSETS, 1_000.0), (EQUITY, 300.0)] for y in (2012, 2023)}
    refuted = years_read(years, {"total_liabilities": {2023: 900.0}})
    assert "total_liabilities" not in refuted[2012]


def test_a_gross_profit_no_filing_states_is_revenue_less_cost_where_yahoo_agrees() -> None:
    years = {y: [(SALES, 100.0), (GOODS, 70.0)] for y in (2012, 2022, 2023)}
    assert "gross_profit" not in years_read(years)[2012]
    stats: Counter[str] = Counter()
    agreed = years_read(years, {"gross_profit": {2022: 30.0, 2023: 30.0}}, stats)
    assert agreed[2012]["gross_profit"] == 30.0 and agreed[2012]["computed"] == ["gross_profit"]
    assert stats["gross_profit_put_together"] == 3
    # A cost that leaves depreciation out is not all of it.
    assert "gross_profit" not in years_read(years, {"gross_profit": {2023: 22.0}})[2012]
    # What the filer states stays, and its years count in the vote.
    years[2023].append((OWN_GROSS, 29.0))
    kept = years_read(years, {"gross_profit": {2022: 22.0, 2023: 30.0}})
    assert kept[2023]["gross_profit"] == 29.0 and "gross_profit" not in kept[2012]
    agreed = years_read(years, {"gross_profit": {2022: 30.0, 2023: 30.0}})
    assert agreed[2023]["gross_profit"] == 29.0 and agreed[2012]["gross_profit"] == 30.0
    years[2012].append((OWN_GROSS, 25.0))
    years[2021] = [(SALES, 100.0), (GOODS, 70.0)]
    stated_years_refute = {"gross_profit": {2012: 25.0, 2022: 30.0, 2023: 29.0}}
    assert "gross_profit" not in years_read(years, stated_years_refute)[2021]


def test_names_retired_in_2018_are_read_where_no_other_is_stated() -> None:
    old = years_read({2014: [(GOODS_SOLD, 80.0), (OLD_COST, 50.0)]})[2014]
    assert (old["revenue"], old["cost_of_revenue"]) == (80.0, 50.0)
    both = years_read(
        {
            2014: [
                (GOODS_SOLD, 80.0), (SERVICES_SOLD, 15.0), (OLD_COST, 50.0), (OLD_SERVICE_COST, 9.0)
            ]
        }
    )[2014]  # fmt: skip
    assert (both["revenue"], both["cost_of_revenue"]) == (95.0, 59.0)
    # A total under another name is the total: the goods are a part of it.
    total = years_read({2014: [(GOODS_SOLD, 80.0), (SALES, 95.0), (OLD_COST, 50.0), (GOODS, 59.0)]})
    assert (total[2014]["revenue"], total[2014]["cost_of_revenue"]) == (95.0, 59.0)


def test_current_debt_is_every_part_of_it_that_is_stated() -> None:
    """Commercial paper stands in for the short-term line only where that line is not stated."""
    assert parts_read((CURRENT_LONG, 10.0), (LOANS, 5.0), (PAPER, 4.0)) == {
        "short_term_debt": 15.0,
        "computed": ["short_term_debt"],
    }
    assert parts_read((CURRENT_LONG, 10.0), (PAPER, 4.0), (OTHER_LOANS, 1.0)) == {
        "short_term_debt": 15.0,
        "computed": ["short_term_debt"],
    }
    assert parts_read((CURRENT_LONG, 10.0), (LOANS, 5.0), (ALL_CURRENT, 17.0)) == {
        "short_term_debt": 17.0
    }
    assert parts_read((LOANS, 5.0)) == {"short_term_debt": 5.0}


def test_a_health_insurer_s_cost_is_the_goods_and_the_care() -> None:
    """UnitedHealth, 2025, in billions: 50.7 of products beside 314 of care."""
    assert parts_read((GOODS, 50.7), (CARE, 314.0)) == {
        "cost_of_revenue": 364.7,
        "computed": ["cost_of_revenue"],
    }
    assert parts_read((GOODS, 50.7)) == {"cost_of_revenue": 50.7}
    assert parts_read((CARE, 314.0)) == {}
    # Evolent's own whole counts the care already.
    assert parts_read((ALL_COST, 1.5), (GOODS, 1.0), (CARE, 0.9)) == {"cost_of_revenue": 1.5}


def test_long_term_debt_is_what_a_filer_names_where_it_names_no_whole() -> None:
    debt = {"computed": ["long_term_debt"]}
    assert parts_read((CONVERTIBLE, 60.0), (CREDIT_LINE, 5.0)) == {"long_term_debt": 65.0} | debt
    assert parts_read((CREDIT_LINE, 5.0)) == {"long_term_debt": 5.0} | debt
    assert parts_read((CONVERTIBLE, 60.0), (LONG_TERM, 90.0)) == {"long_term_debt": 90.0}
    # An unused credit line is not a company without debt.
    assert parts_read((CREDIT_LINE, 0.0)) == {}


def test_bonds_are_added_to_the_loans_of_a_foreign_filer() -> None:
    debt = {"computed": ["long_term_debt"]}
    assert parts_read((BONDS, 900.0), (BANK_LOANS, 30.0)) == {"long_term_debt": 930.0} | debt
    assert parts_read((BANK_LOANS, 30.0)) == {}
    # TSMC's borrowings are its bank loans: a whole would not be less than the bonds.
    assert parts_read((BORROWINGS, 31.8), (BONDS, 926.6)) == {"long_term_debt": 958.4} | debt
    # Wipro's is the whole, and one no smaller than the bonds may be.
    assert parts_read((BORROWINGS, 940.0), (BONDS, 900.0)) == {"long_term_debt": 940.0}
    assert parts_read((BORROWINGS, 900.0), (BONDS, 900.0)) == {"long_term_debt": 900.0}


# --- the shares a figure stands on ----------------------------------------------------------------


def per_share(filed: str, value: float, concept: Concept = EPS) -> sec_facts.Fact:
    unit = concept.unit
    return replace(
        tagged(concept, "2019-12-31", value), unit=unit, filed=date.fromisoformat(filed)
    )  # fmt: skip


def basis_of(*facts: sec_facts.Fact, splits: list[tuple[date, float]]) -> dict[str, Any]:
    out = sec_facts.statement_rows(
        list(facts), yearly(2019), [EPS, SHARES, REVENUE_HIGH], SYNTHETIC_LINES,
        security_ids=["s"], known_currencies=KNOWN, as_of="2026-12-27T12:00:00+00:00",
        splits=splits,
    )  # fmt: skip
    [r] = out.rows
    data = json.loads(r["data"])
    return {k: v for k, v in data.items() if k != "period_ending"} | {"on": r["share_basis"]}


def test_a_row_says_when_its_figures_per_share_were_stated() -> None:
    """The figure stays as filed: the derivation restates it for the splits since that day."""
    split = [(date(2021, 7, 20), 4.0)]
    assert basis_of(per_share("2021-02-26", 6.63), splits=split) == {
        "eps_diluted": 6.63,
        "on": "2021-02-26",
    }
    revenue = replace(tagged(REVENUE_HIGH, "2019-12-31", 100.0), filed=date(2022, 2, 1))
    # Revenue's later filing says nothing about the shares.
    assert basis_of(per_share("2021-02-26", 6.63), revenue, splits=split)["on"] == "2021-02-26"
    assert basis_of(revenue, splits=split) == {"revenue": 100.0, "on": None}


def test_figures_from_filings_a_split_apart_stand_on_the_later_one() -> None:
    """Shares restated after a split of four, earnings per share last stated before it."""
    split = [(date(2020, 1, 2), 2.0), (date(2021, 7, 20), 4.0), (date(2024, 6, 10), 10.0)]
    got = basis_of(
        per_share("2021-02-26", 6.0), per_share("2022-02-25", 2_500.0, SHARES), splits=split
    )
    assert got == {"eps_diluted": 1.5, "shares_diluted": 2_500.0, "on": "2022-02-25"}


def test_splits_are_read_per_security() -> None:
    conn = _Conn([("s", date(2021, 7, 20), "4"), ("s", date(2024, 6, 10), "10")])
    assert sec_facts.share_splits(conn, ["s"]) == {
        "s": [(date(2021, 7, 20), 4.0), (date(2024, 6, 10), 10.0)]
    }
