"""Yearly accounts read from Japanese, Korean and Indian reports: one test per rule.

The figures of the real reports are the companies' published ones: Samsung's 206.2 trillion won of
2014, Reliance's profit of 69,621 crore and 102.90 a share of FY2024, Makita's 764.7 billion yen.
"""

import gzip
import json
from collections.abc import Collection, Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal

import pytest

from muffin_ingest.facets import dart, segments
from muffin_ingest.facets import filed_accounts as fa
from muffin_ingest.facets.filed_accounts import Accounts, Figure, Filer, Report, Way

FIXTURES = Path(__file__).parent.parent / "fixtures"
SID = "11111111-1111-1111-1111-111111111111"

STATEMENTS = {
    "revenue": "income",
    "net_income": "income",
    "eps_basic": "income",
    "sga_expense": "income",
    "depreciation": "cash",
    "operating_cash_flow": "cash",
    "total_assets": "balance",
    "total_equity": "balance",
    "long_term_debt": "balance",
}
SIMPLE = [
    Way("revenue", 100, ("Sales",)),
    Way("net_income", 100, ("Profit",)),
    Way("eps_basic", 100, ("Eps",)),
    Way("total_assets", 100, ("Assets",)),
    Way("total_equity", 100, ("Equity",)),
]


def _year(end: int, *, own: bool = False, currency: str = "JPY", **values: float) -> list[Figure]:
    """A calendar year's figures. Balances are `Assets`, `Equity` and `Loans…`/`Bonds…`."""
    day = date(end, 12, 31)
    out = []
    for name, value in values.items():
        balance = name.startswith(("Assets", "Equity", "Loans", "Bonds"))
        unit: Literal["money", "per_share"] = "per_share" if name.startswith("Eps") else "money"
        start = None if balance else date(end, 1, 1)
        out.append(Figure(name, start, day, value, unit, currency, not own))
    return out


def _report(filed: int, *years: list[Figure], accession: str | None = None) -> Report:
    """A report of the year before `filed`, filed on 31 March."""
    return Report(accession or f"R{filed}", date(filed, 3, 31), [f for y in years for f in y])


def _read(reports: Sequence[Report], ways: Sequence[Way] = SIMPLE, **kwargs: Any) -> Accounts:
    return fa.accounts(
        reports,
        ways,
        STATEMENTS,
        source="edinet",
        security_ids=kwargs.pop("security_ids", [SID]),
        known_currencies={"JPY", "KRW", "INR"},
        as_of="2026-12-31T00:00:00+00:00",
        **kwargs,
    )


def _lines(read: Accounts) -> dict[int, dict[str, float]]:
    """Year -> line -> figure, across the statements of one security."""
    out: dict[int, dict[str, float]] = {}
    for row in read.rows:
        data = json.loads(row["data"])
        year = int(data.pop("period_ending")[:4])
        out.setdefault(year, {}).update(data)
    return out


def _yahoo(**lines: Mapping[int, float]) -> dict[str, dict[date, tuple[float, str | None]]]:
    return {
        metric: {date(y, 12, 31): (v, "JPY") for y, v in years.items()}
        for metric, years in lines.items()
    }


# --- the three regulators' reports ----------------------------------------------------------------


def _edinet(name: str, names: Collection[str]) -> list[Figure]:
    body = gzip.decompress((FIXTURES / "edinet" / f"edinet_{name}.xbrl.gz").read_bytes())
    return fa.figures_of_edinet(segments.text_of(body), names)


def _nse(name: str, names: Collection[str]) -> list[Figure]:
    return fa.figures_of_nse(segments.text_of((FIXTURES / "nse" / name).read_bytes()), names)


def test_a_japanese_report_states_five_years_of_the_group() -> None:
    names = {"RevenueIFRSSummaryOfBusinessResults", "BasicEarningsLossPerShareIFRS"}
    figures = _edinet("makita-S100YH4M", names)
    sales = {f.end: f.value for f in figures if f.name.startswith("Revenue") and f.consolidated}
    assert sales == {
        date(2022, 3, 31): 739260e6,
        date(2023, 3, 31): 764702e6,
        date(2024, 3, 31): 741391e6,
        date(2025, 3, 31): 753130e6,
        date(2026, 3, 31): 777600e6,
    }
    per_share = [f for f in figures if f.name.startswith("Basic")]
    assert {(f.unit, f.currency) for f in per_share} <= {("per_share", "JPY")}


def test_a_japanese_company_without_a_group_states_its_own() -> None:
    figures = _edinet("kanesou-S100YGWS", {"NetSalesSummaryOfBusinessResults"})
    assert [f.consolidated for f in figures] == [False] * 5
    assert figures[-1].value == 8373153000


def test_a_korean_report_states_both_and_says_which() -> None:
    body = dart.instance_of((FIXTURES / "dart" / "samsung_20150331002915.zip").read_bytes())
    assert body is not None
    figures = fa.figures_of_dart(segments.text_of(body), {"Revenue", "Assets"})
    of_2014 = {(f.name, f.consolidated): f.value for f in figures if f.end == date(2014, 12, 31)}
    assert of_2014["Revenue", True] == 206205987e6
    assert of_2014["Assets", True] == 230422958e6
    assert of_2014["Revenue", False] < of_2014["Revenue", True]


def test_an_indian_file_is_one_statement_and_its_year_is_the_year() -> None:
    names = {"RevenueFromOperations", "ProfitOrLossAttributableToOwnersOfParent", "Assets"}
    group = _nse("INDAS_104634_1106038_22042024074704.xml", names)
    own = _nse("INDAS_104633_1106029_22042024074028.xml", names)
    assert {f.consolidated for f in group} == {True}
    assert {f.consolidated for f in own} == {False}
    year = {f.name: f.value for f in group if f.start == date(2023, 4, 1)}
    assert year["ProfitOrLossAttributableToOwnersOfParent"] == 696210e6
    # The quarter stands beside it and is not a year.
    assert {f.start for f in group if f.name == "RevenueFromOperations"} == {
        date(2023, 4, 1),
        date(2024, 1, 1),
    }
    assert [f.end for f in group if f.name == "Assets"] == [date(2024, 3, 31)]


NSE_2021 = """
<xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
<in:DateOfStartOfReportingPeriod contextRef="OneD">2021-01-01</in:DateOfStartOfReportingPeriod>
<in:DateOfEndOfReportingPeriod contextRef="OneD">2021-03-31</in:DateOfEndOfReportingPeriod>
<in:DateOfStartOfReportingPeriod contextRef="FourD">2020-04-01</in:DateOfStartOfReportingPeriod>
<in:DateOfEndOfReportingPeriod contextRef="FourD">2021-03-31</in:DateOfEndOfReportingPeriod>
<in:NatureOfReportStandaloneConsolidated contextRef="OneD">Consolidated</in:NatureOfReportStandaloneConsolidated>
<in:RevenueFromOperations contextRef="OneD" unitRef="INR" decimals="0">25</in:RevenueFromOperations>
<in:RevenueFromOperations contextRef="FourD" unitRef="INR" decimals="0">100</in:RevenueFromOperations>
<in:CashFlowsFromUsedInOperatingActivities contextRef="OneD" unitRef="INR" decimals="0">40</in:CashFlowsFromUsedInOperatingActivities>
<in:OtherIncome contextRef="OneD" unitRef="INR" decimals="0">3</in:OtherIncome>
<in:Goodwill contextRef="OneI" unitRef="INR" decimals="0">0.00</in:Goodwill>
<in:Assets contextRef="OneI" unitRef="INR" decimals="0">900</in:Assets>
"""  # noqa: E501


def test_an_indian_file_without_contexts_is_read_by_its_reporting_period() -> None:
    names = {
        "RevenueFromOperations",
        "CashFlowsFromUsedInOperatingActivities",
        "Assets",
        "Goodwill",
        "OtherIncome",
    }
    figures = {(f.name, f.start): f for f in fa.figures_of_nse(NSE_2021, names)}
    year = date(2020, 4, 1)
    assert figures["RevenueFromOperations", year].value == 100
    # The quarter's sales stay the quarter's; the cash flow under it is the year's.
    assert figures["RevenueFromOperations", date(2021, 1, 1)].value == 25
    assert figures["CashFlowsFromUsedInOperatingActivities", year].value == 40
    assert ("OtherIncome", year) not in figures
    assert figures["Assets", None].end == date(2021, 3, 31)
    # A box nobody filled.
    assert ("Goodwill", None) not in figures


def test_a_cash_flow_stated_for_the_year_leaves_the_quarter_s_alone() -> None:
    both = NSE_2021 + (
        '<in:CashFlowsFromUsedInOperatingActivities contextRef="FourD" unitRef="INR" '
        'decimals="0">70</in:CashFlowsFromUsedInOperatingActivities>'
    )
    figures = fa.figures_of_nse(both, {"CashFlowsFromUsedInOperatingActivities"})
    assert {(f.start, f.value) for f in figures} == {
        (date(2021, 1, 1), 40),
        (date(2020, 4, 1), 70),
    }


CONTEXTS = """
<xbrli:unit id="JPY"><xbrli:measure>iso4217:JPY</xbrli:measure></xbrli:unit>
<xbrli:unit id="Per"><xbrli:divide><xbrli:unitNumerator><xbrli:measure>iso4217:JPY</xbrli:measure>
</xbrli:unitNumerator><xbrli:unitDenominator><xbrli:measure>xbrli:shares</xbrli:measure>
</xbrli:unitDenominator></xbrli:divide></xbrli:unit>
<xbrli:unit id="pure"><xbrli:measure>xbrli:pure</xbrli:measure></xbrli:unit>
<xbrli:context id="Y"><xbrli:entity><xbrli:identifier scheme="s">E</xbrli:identifier></xbrli:entity>
<xbrli:period><xbrli:startDate>2024-01-01</xbrli:startDate><xbrli:endDate>2024-12-31</xbrli:endDate>
</xbrli:period></xbrli:context>
<xbrli:context id="S"><xbrli:entity><xbrli:identifier scheme="s">E</xbrli:identifier></xbrli:entity>
<xbrli:period><xbrli:startDate>2024-01-01</xbrli:startDate><xbrli:endDate>2024-12-31</xbrli:endDate>
</xbrli:period><xbrli:scenario><xbrldi:explicitMember dimension="jpcrp:OperatingSegmentsAxis">
x:TyresMember</xbrldi:explicitMember></xbrli:scenario></xbrli:context>
<j:Sales contextRef="Y" unitRef="JPY" decimals="0">-100</j:Sales>
<j:Sales contextRef="S" unitRef="JPY" decimals="0">60</j:Sales>
<j:Eps contextRef="Y" unitRef="Per" decimals="2">1.5</j:Eps>
<j:Ratio contextRef="Y" unitRef="pure" decimals="2">0.4</j:Ratio>
<j:Sales contextRef="gone" unitRef="JPY" decimals="0">7</j:Sales>
<j:Other contextRef="Y" unitRef="JPY" decimals="0">8</j:Other>
"""


def test_only_plain_figures_of_the_names_asked_are_read() -> None:
    """Not a segment's, not a ratio, not one whose context is missing, not another name."""
    figures = fa.figures_of_edinet(CONTEXTS, {"Sales", "Eps", "Ratio"})
    assert [(f.name, f.value, f.unit, f.currency) for f in figures] == [
        ("Sales", -100, "money", "JPY"),
        ("Eps", 1.5, "per_share", "JPY"),
    ]


# --- one basis a year -----------------------------------------------------------------------------


def test_the_group_s_figures_stand_where_a_report_states_both() -> None:
    report = _report(2025, _year(2024, Sales=100, Assets=50), _year(2024, own=True, Sales=70))
    assert _lines(_read([report])) == {2024: {"revenue": 100, "total_assets": 50}}


def test_a_group_year_never_borrows_a_line_from_the_company_s_own_accounts() -> None:
    report = _report(2025, _year(2024, Sales=100), _year(2024, own=True, Sales=70, Assets=40))
    assert _lines(_read([report])) == {2024: {"revenue": 100}}


def test_the_company_s_own_are_its_accounts_before_and_after_the_group() -> None:
    reports = [
        _report(2021, _year(2020, own=True, Sales=10)),
        _report(2023, _year(2022, Sales=100), _year(2022, own=True, Sales=70)),
        _report(2024, _year(2023, own=True, Sales=80)),
    ]
    read = _lines(_read(reports))
    assert {y: v["revenue"] for y, v in read.items()} == {2020: 10, 2022: 100, 2023: 80}


def test_a_year_between_group_years_without_the_group_s_is_left_out() -> None:
    reports = [
        _report(2022, _year(2021, Sales=100)),
        _report(2023, _year(2022, own=True, Sales=70)),
        _report(2024, _year(2023, Sales=120)),
    ]
    read = _read(reports)
    assert sorted(_lines(read)) == [2021, 2023]
    assert read.stats["years_lacking_the_group"] == 1


def test_a_year_known_to_be_a_group_s_is_left_out_without_its_report() -> None:
    """Reliance's list names a group result whose file is not there."""
    reports = [_report(2025, _year(2024, own=True, Sales=70))]
    assert sorted(_lines(_read(reports))) == [2024]
    assert _read(reports, group_years={2024}).rows == []


# --- which way, which report ----------------------------------------------------------------------


def test_a_later_report_restates_a_year() -> None:
    reports = [
        _report(2024, _year(2023, Sales=100)),
        _report(2025, _year(2023, Sales=95), _year(2024, Sales=110)),
    ]
    assert {y: v["revenue"] for y, v in _lines(_read(reports)).items()} == {2023: 95, 2024: 110}


def test_the_better_name_goes_before_the_newer_report() -> None:
    ways = [Way("revenue", 100, ("Net",)), Way("revenue", 90, ("Gross",))]
    reports = [_report(2024, _year(2023, Net=80)), _report(2025, _year(2023, Gross=100))]
    assert _lines(_read(reports, ways)) == {2023: {"revenue": 80}}


DEBT = [Way("long_term_debt", 100, adds=("Loans", "Bonds"), refuted_by="any")]


def test_parts_are_added_up_from_one_report() -> None:
    """The newer report states the loans alone: the older one's bonds are not added to them."""
    reports = [
        _report(2024, _year(2023, Loans=60, Bonds=40, Sales=1)),
        _report(2025, _year(2023, Loans=55, Sales=1)),
    ]
    assert _lines(_read(reports[:1], DEBT)) == {2023: {"long_term_debt": 100}}
    assert _lines(_read(reports, DEBT)) == {2023: {"long_term_debt": 55}}


def test_a_way_needs_every_name_it_needs_and_takes_off_what_it_is_less() -> None:
    ways = [Way("revenue", 100, ("Interest", "Fees"), ("Other",), ("Paid",))]
    whole = _year(2023, Interest=100, Fees=20, Other=5, Paid=60)
    assert _lines(_read([_report(2024, whole)], ways)) == {2023: {"revenue": 65}}
    without = _year(2023, Interest=100, Other=5, Paid=60)
    assert _read([_report(2024, without)], ways).rows == []


def test_figures_in_two_currencies_are_not_added() -> None:
    year = [*_year(2023, Loans=60, Sales=1), *_year(2023, currency="KRW", Bonds=40)]
    assert _read([_report(2024, year)], DEBT).rows == []


# --- what Yahoo's years say of a name -------------------------------------------------------------


def _five(name: str, factor: float) -> Report:
    years = [
        [
            Figure(name, date(y, 1, 1), date(y, 12, 31), factor * y, "money", "JPY", True),
            *_year(y, Assets=9000),
        ]
        for y in range(2019, 2024)
    ]
    return _report(2024, *years, accession=name)


YAHOO = _yahoo(revenue={y: float(y) for y in range(2021, 2024)})
TWO = [Way("revenue", 100, ("Gross",)), Way("revenue", 90, ("Net",))]


def test_a_company_s_own_years_put_the_name_they_confirm_first() -> None:
    reports = [_five("Gross", 1.3), _five("Net", 1)]
    assert _lines(_read(reports, TWO))[2019]["revenue"] == pytest.approx(1.3 * 2019)
    assert _lines(_read(reports, TWO, yahoo=YAHOO))[2019]["revenue"] == 2019


def test_a_name_yahoo_confirms_goes_before_one_it_says_nothing_of() -> None:
    """The better name is stated only for the years before Yahoo's."""
    older = _report(2021, *(_year(y, Gross=1.3 * y) for y in (2019, 2020)))
    read = _lines(_read([older, _five("Net", 1)], TWO, yahoo=YAHOO))
    assert read[2019]["revenue"] == 2019


def test_a_name_far_from_yahoo_s_line_is_another_line() -> None:
    """A Korean bank's gross income is five times its revenue. One a tenth above stays."""
    assert _read([_five("Gross", 5)], TWO, yahoo=YAHOO).rows == []
    near = _lines(_read([_five("Gross", 1.1)], TWO, yahoo=YAHOO))
    assert near[2023]["revenue"] == pytest.approx(1.1 * 2023)


def test_a_line_added_up_from_parts_is_not_read_once_refuted() -> None:
    ways = [Way("depreciation", 100, ("Net",), refuted_by="any")]
    yahoo = _yahoo(depreciation={y: float(y) for y in range(2021, 2024)})
    assert _read([_five("Net", 1.1)], ways, yahoo=yahoo).rows == []
    assert len(_read([_five("Net", 1)], ways, yahoo=yahoo).rows) == 5


def test_a_line_yahoo_shows_a_part_of_is_never_refuted() -> None:
    ways = [Way("sga_expense", 100, ("Gross",), refuted_by="never")]
    yahoo = _yahoo(sga_expense={y: float(y) for y in range(2021, 2024)})
    assert len(_read([_five("Gross", 5)], ways, yahoo=yahoo).rows) == 5


def test_yahoo_s_figure_in_another_currency_says_nothing() -> None:
    dollars = {"revenue": {d: (v, "USD") for d, (v, _) in YAHOO["revenue"].items()}}
    assert len(_read([_five("Gross", 5)], TWO, yahoo=dollars).rows) == 5


def test_yahoo_dates_a_year_closing_on_the_20th_by_the_month_s_end() -> None:
    day = date(2023, 3, 20)
    figures = [
        Figure(name, start, day, value, "money", "JPY", True)
        for name, start, value in (("Sales", date(2022, 3, 21), 500.0), ("Assets", None, 9.0))
    ]
    stated: dict[str, dict[date, tuple[float, str | None]]] = {
        "revenue": {date(2023, 3, 31): (100.0, "JPY")}
    }
    read = _read([Report("a", date(2023, 6, 20), figures)], yahoo=stated)
    assert _lines(read) == {2023: {"total_assets": 9}}


# --- figures per share ----------------------------------------------------------------------------


def test_a_figure_per_share_is_read_from_the_year_s_own_report_or_the_next() -> None:
    """Japan's five-year table leaves the older years as they were before a split."""
    reports = [
        _report(2021, _year(2020, Sales=1, Eps=100)),
        _report(2022, _year(2020, Sales=1, Eps=50)),
        _report(2024, _year(2020, Sales=1, Eps=999)),
    ]
    read = _read(reports, splits=[date(2021, 6, 1)])
    assert _lines(read)[2020]["eps_basic"] == 50
    income = next(r for r in read.rows if r["statement"] == "income")
    assert income["share_basis"] == "2022-03-31"


def test_an_older_year_s_is_read_only_where_no_split_lies_between() -> None:
    reports = [_report(2025, _year(2020, Sales=1, Eps=100), _year(2024, Sales=1, Eps=80))]
    assert _lines(_read(reports))[2020]["eps_basic"] == 100
    split = _read(reports, splits=[date(2023, 4, 1)])
    assert "eps_basic" not in _lines(split)[2020]
    assert _lines(split)[2024]["eps_basic"] == 80
    assert split.stats["per_share_before_a_split"] == 1


# --- slips ----------------------------------------------------------------------------------------


def _stated(**lines: float) -> dict[str, dict[date, tuple[float, str | None]]]:
    return _yahoo(**{metric: {2023: value} for metric, value in lines.items()})


def test_a_line_ten_times_off_in_a_year_that_agrees_is_a_slip() -> None:
    reports = [_report(2024, _year(2023, Sales=100, Profit=80, Assets=300, Equity=200))]
    agreeing = _stated(revenue=100, net_income=8, total_assets=300, total_equity=200)
    ways = [*SIMPLE[:1], Way("net_income", 100, ("Profit",), refuted_by="never"), *SIMPLE[2:]]
    read = _read(reports, ways, yahoo=agreeing)
    assert _lines(read) == {2023: {"revenue": 100, "total_assets": 300, "total_equity": 200}}
    assert read.stats["slip_not_read"] == 1


def test_a_small_line_far_from_yahoo_s_is_kept() -> None:
    """A debt of nearly nothing is easily ten times another."""
    ways = [*SIMPLE, Way("long_term_debt", 100, ("Loans",), refuted_by="never")]
    year = _year(2023, Sales=1e6, Assets=3e6, Equity=2e6, Loans=20)
    agreeing = _stated(revenue=1e6, total_assets=3e6, total_equity=2e6, long_term_debt=2)
    assert _lines(_read([_report(2024, year)], ways, yahoo=agreeing))[2023]["long_term_debt"] == 20


def test_a_whole_report_off_by_one_factor_is_not_read() -> None:
    """VISL typed its rupees in crores; the report before it stated the year rightly."""
    right = _year(2023, Sales=100e7, Profit=8e7, Assets=300e7)
    slipped = _year(2023, Sales=100, Profit=8, Assets=300)
    more = [_year(y, Sales=100e7, Profit=8e7, Assets=300e7) for y in (2020, 2021, 2022)]
    reports = [_report(2024, right, *more), _report(2025, slipped)]
    years = {y: 1.0 for y in range(2020, 2024)}
    yahoo = _yahoo(
        revenue={y: 100e7 * v for y, v in years.items()},
        net_income={y: 8e7 * v for y, v in years.items()},
        total_assets={y: 300e7 * v for y, v in years.items()},
    )
    read = _read(reports, yahoo=yahoo)
    assert _lines(read)[2023] == {"revenue": 100e7, "net_income": 8e7, "total_assets": 300e7}
    assert read.stats["reports_off_by_a_factor"] == 1


def test_a_report_s_other_years_are_read_where_one_is_off() -> None:
    small = _year(2022, Sales=100, Profit=8, Assets=300)
    right = _year(2023, Sales=100e7, Profit=8e7, Assets=300e7)
    yahoo = _yahoo(
        revenue={y: 100e7 for y in (2022, 2023)},
        net_income={y: 8e7 for y in (2022, 2023)},
        total_assets={y: 300e7 for y in (2022, 2023)},
    )
    assert sorted(_lines(_read([_report(2024, small, right)], yahoo=yahoo))) == [2023]


def test_a_line_far_from_yahoo_s_is_kept_where_the_year_does_not_agree() -> None:
    """One line that agrees does not say which of the other two is right."""
    ways = [Way(w.metric_code, 100, w.needs, refuted_by="never") for w in SIMPLE]
    report = _report(2024, _year(2023, Sales=100, Profit=80, Assets=300))
    read = _read([report], ways, yahoo=_stated(net_income=8, total_assets=300))
    assert _lines(read)[2023]["net_income"] == 80


def test_a_profit_a_share_in_a_year_of_loss_is_a_slip() -> None:
    reports = [_report(2024, _year(2023, Sales=100, Profit=-8, Eps=153))]
    assert _lines(_read(reports)) == {2023: {"revenue": 100, "net_income": -8}}


def test_a_year_fifty_times_its_neighbour_is_left_out_where_yahoo_is_silent() -> None:
    reports = [
        _report(2020, _year(2019, Sales=1e9, Assets=3e9)),
        _report(2021, _year(2020, Sales=1, Assets=3)),
        _report(2024, _year(2023, Sales=2e9, Assets=4e9)),
    ]
    read = _read(reports, yahoo=_stated(total_assets=4e9))
    assert sorted(_lines(read)) == [2019, 2023]
    assert read.stats["year_off_by_a_factor"] == 1


# --- the rows -------------------------------------------------------------------------------------


def test_every_security_of_the_company_gets_its_statements() -> None:
    other = "22222222-2222-2222-2222-222222222222"
    report = _report(2025, _year(2024, Sales=100, Assets=50))
    read = _read([report], security_ids=[SID, other])
    assert [(r["security_id"], r["statement"]) for r in read.rows] == [
        (SID, "balance"),
        (other, "balance"),
        (SID, "income"),
        (other, "income"),
    ]
    row = read.rows[0]
    assert (row["period_ending"], row["period_type"]) == ("2024-12-31", "annual")
    assert (row["source_code"], row["currency"], row["share_basis"]) == ("edinet", "JPY", None)


def test_a_currency_the_database_does_not_know_is_not_named() -> None:
    read = _read([_report(2025, _year(2024, currency="XXX", Sales=100))])
    assert [r["currency"] for r in read.rows] == [None]


def test_a_quarter_is_not_a_year() -> None:
    quarter = Figure("Sales", date(2024, 10, 1), date(2024, 12, 31), 25, "money", "JPY", True)
    assert _read([Report("a", date(2025, 3, 31), [quarter])]).rows == []
    beside = Report("a", date(2025, 3, 31), [quarter, *_year(2024, Sales=100)])
    assert _lines(_read([beside])) == {2024: {"revenue": 100}}


# --- when a filer is due --------------------------------------------------------------------------


def _at(day: int) -> datetime:
    return datetime.fromisoformat(f"2026-12-{day:02d}T00:00:00+00:00")


def test_a_filer_is_due_for_a_new_report_a_new_version_or_a_first_reading() -> None:
    read = Filer((SID,), 2, _at(10))
    assert not read.is_due(2, _at(9))
    assert read.is_due(2, _at(11))
    assert read.is_due(3, _at(9))
    assert Filer((SID,), None, None).is_due(2, _at(9))


class _Rows:
    """A connection whose every query answers the same rows."""

    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows

    def cursor(self) -> "_Rows":
        return self

    def __enter__(self) -> "_Rows":
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, *_: object) -> None:
        return None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self.rows


def test_a_security_added_since_makes_its_filer_due() -> None:
    held = fa.filers(_Rows([("E1", "a", 2, _at(10)), ("E1", "b", None, None)]), "edinet", ["E1"])
    assert held["E1"] == Filer(("a", "b"), None, None)
    both = fa.filers(_Rows([("E1", "a", 2, _at(10)), ("E1", "b", 1, _at(9))]), "edinet", ["E1"])
    assert both["E1"] == Filer(("a", "b"), 1, _at(9))
