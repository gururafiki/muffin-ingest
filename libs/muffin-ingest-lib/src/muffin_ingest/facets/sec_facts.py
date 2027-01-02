"""Stage 2 of SEC's company facts: a filer's statement rows, one per statement and fiscal period.

DECIDED 2026-10-24 (Phase 5 decisions 5 and 9). Company facts feed SEC's statement rows, quarterly
and annual, and our own reader does it: edgartools' standard map has no `ifrs-full` concept, and its
facts parser returns `None` on any exception, which would make a failure look like a filer with no
facts. A line is a `market.metric` code, resolved per period through `market.xbrl_concept`, in both
taxonomies. A new line is a `metric` row plus an `xbrl_concept` row.

PORTED FROM THE EDGE (`market-refresh/xbrl.ts::factsFromCompanyFacts`, which wrote `security_metric`
directly), with the same resolution rules:
  * PER PERIOD, NOT PER COMPANY. Caterpillar tags `NetIncomeLoss` for 2009-2011 and another concept
    since, so taking the first concept with any data gives three years of seventeen.
  * Within a period the highest-priority concept wins, then the LATEST filing: a period is restated
    by amendments and repeated by later filings, and the newest is the company's current answer.
  * BOTH TAXONOMIES. AB InBev's company facts have no `us-gaap` node at all, only `ifrs-full`.
  * The unit key IS the reporting currency (`pick_unit_key`).

ONE RULE IS NEW, and it replaces the edge's day bands. A fact is written only for a CANONICAL period
of the filer's fiscal calendar (`facets.fiscal`): a duration whose end is the period's end and whose
start is within `START_DAYS` of its start, or an instant on a period end. The edge classified a
duration as a quarter at 80-100 days, which refuses Costco's 16-week fourth quarter (112 days) and
lets nothing tell a superseded year from the one that replaced it. Matching the calendar refuses a
year-to-date figure for the same reason the bands did (its start is a quarter or two too early), and
the reason a fact is refused is counted: `ytd`, `superseded`, `transition`, `off_calendar`,
`instant_off_calendar`, `half_of_a_quarterly_filer`. Measured 2026-10-27 over 19 filers with their
complete submissions history: 30,216 durations and 11,548 instants written, 10,654 year-to-date
facts refused, 666 durations off the calendar (Google Inc's 2015 quarters, filed under another
CIK; NVO's monthly 6-K facts; ESCO's off-cycle comparatives).

AN INSTANT AT A FISCAL-YEAR END IS WRITTEN TWICE, as `annual` and as `quarter` (the fourth quarter's
balance sheet), where the calendar has a fourth quarter ending there. The ratio views take a stock
metric from its latest `quarter` row, so an annual-only filer (20-F, 40-F) would otherwise have no
balance sheet for them at all; its calendar computes the quarters, so it has one.

A QUARTER STATED ONLY YEAR TO DATE IS COMPUTED, and its row says so (decided by the user
2026-11-04). A 10-Q states the cash-flow statement year to date, so SEC's quarterly cash flow was
mostly Q1: measured on production 2026-11-02, `cash` rows Q1 37,780, Q2 17,247, Q3 16,420, and the
Q2/Q3 rows that exist average 1.4 lines (operating cash flow in 956 of 17,247). So Q2 = H1 - Q1
and Q3 = 9M - H1, for a quarterly filer, a money line (never a per-share figure or a share count,
which do not add), and only where the filer states no three-month figure for that line. Both terms
come from ONE concept, each its latest filing, so a concept change between filings cannot be
subtracted from another. The rows carry `SOURCE_YTD`, ranked below a provider's stated figure as
`derived-q4` is, so a stated line always wins at the metric level. Where a stated figure does
exist the computed one is compared with it and counted (`ytd_agrees`, `ytd_disagrees`): the guard.
The fourth quarter is not computed here; `derive_ttm` already derives it from the year
(`derived-q4`).

THE LABEL IS NOT WRITTEN HERE. `market.label_fiscal_periods` is the one labeller (decision 7): two
lanes writing labels would be two rules free to disagree.

NO NETWORK. `providers.sec_edgar.fetch` is stage 1's.
"""

from __future__ import annotations

import json
import math
import re
from collections import Counter
from collections.abc import Callable, Collection, Hashable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from types import MappingProxyType
from typing import Any, Literal, cast

from muffin_ingest.facets import fiscal
from muffin_ingest.facets.fiscal import Calendar, FactsUnreadable, Period
from muffin_ingest.providers.documents import Document

#: What stage 1 adds to a stored body: how SEC answered. A 404 is an absence, filed beside the
#: answer, and the body cannot say which it is.
CONTEXT_COLUMNS = frozenset({"http_status"})

#: The source these rows are written under. The edge wrote the same code into `security_metric`.
SOURCE = "sec-xbrl"

#: A quarter computed from two year-to-date facts (the module docstring). Its own source, so the
#: row says it was computed and a stated figure outranks it.
SOURCE_YTD = "sec-xbrl-ytd"

#: How far a computed quarter may sit from a stated one before it counts as a disagreement: a
#: thousandth, or the ROUNDING UNIT the figures share, whichever is larger. A filer reporting in
#: thousands rounds each figure separately, so a difference of two can miss the third by one unit:
#: Bristow's 2021 nine months less its six is -57,000 against a stated -56,000 (captured facts).
YTD_TOLERANCE = 0.001

#: How far a duration's start may sit from its period's. 52/53-week calendars move a start by up to
#: a week between the year a period is first reported and a later filing's comparative.
START_DAYS = 7

PeriodType = Literal["annual", "quarter", "half"]

#: EVERY CONCEPT THE READER READS: `market.xbrl_concept` (shared with the edge's readers) and
#: `market.xbrl_fact_concept`, which only this reader reads (decision 14: xbrl_concept's key carries
#: no taxonomy, so us-gaap `Assets` cannot sit beside ifrs-full `Assets` for one metric there).
#: `fact_priority` is this reader's own rank for a tag both read, where they mean different lines.
CONCEPTS_SQL = """
select metric_code, taxonomy, concept, coalesce(fact_priority, priority), unit
  from market.xbrl_concept
union all
select metric_code, taxonomy, concept, priority, unit from market.xbrl_fact_concept
order by 1, 2, 3
"""

#: WHICH STATEMENT EACH METRIC IS A LINE OF: `market.metric_source_field` for this source, seeded
#: by muffin-deployment#475 from `metric.category` (share counts beside EPS). The field IS the
#: metric code, so the derivation reads these rows back with the same table.
LINES_SQL = """
select metric_code, statement from market.metric_source_field where source_code = %s
"""

#: The splits that changed a company's share count, oldest first (`market.is_share_split` leaves
#: out a spin-off's price adjustment, which Yahoo files under the same kind).
SPLITS_SQL = """
select a.security_id::text, a.ex_date, a.value
from market.security_corporate_action a
where a.security_id = any(%s::uuid[]) and a.kind = 'split' and a.ex_date <= current_date
  and market.is_share_split(a.value)
order by 1, 2
"""

#: YAHOO'S FIGURES for the same companies, which settle what a filer means by its two names for
#: revenue, and whether a line this reader puts together is the line (`for_company`). Text, because
#: a jsonb number is cast by the caller, not by a filter Postgres may evaluate second.
#: AN OUTFLOW IN THE SEC'S OWN SIGN: Yahoo states capital spending as a negative figure, a filing
#: as a payment.
YAHOO_SQL = """
select st.security_id::text, f.metric_code, st.period_type, st.period_ending,
       st.data ->> f.field, f.sign * coalesce(own.sign, 1)
from market.security_statement st
join market.metric_source_field f on f.source_code = st.source_code and f.statement = st.statement
left join lateral (select max(o.sign) as sign from market.metric_source_field o
                    where o.source_code = 'sec-xbrl' and o.metric_code = f.metric_code) own on true
where st.security_id = any(%s::uuid[]) and st.source_code = 'yfinance' and f.metric_code = any(%s)
  and st.period_type in ('annual', 'quarter') and jsonb_typeof(st.data -> f.field) = 'number'
"""

#: One line's figures as Yahoo states them, by period type and period end; and every line's.
Stated = Mapping[tuple[str, date], float]
Yahoo = Mapping[str, Stated]

#: A FILER'S WORDS FOR ITS WHOLE REVENUE, and for the part that comes from contracts with customers.
#: Rent, interest and leases are no contract revenue, so a landlord's or a lender's contract figure
#: is a fraction of its revenue; for a manufacturer the two are one number.
WHOLE_REVENUE = (
    "Revenues",
    "RevenuesNetOfInterestExpense",
    "RegulatedAndUnregulatedOperatingRevenue",
)
CONTRACT_REVENUE = (
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "RevenueFromContractWithCustomerIncludingAssessedTax",
)

#: A BANK'S REVENUE is the interest it keeps and everything else it earns. Most banks tag the two
#: and no total, so the reader adds them, per filing (`bank_revenue`).
BANK_LINES = ("InterestIncomeExpenseNet", "NoninterestIncome")
COMPUTED = "computed"
BANK_REVENUE = "net interest income plus noninterest income"


@dataclass(frozen=True)
class Sum:
    """A line this reader adds up from the parts one filing states, where it states no whole.

    Each part is a list of ways to state it, best first; a way naming two concepts takes the ones
    stated. The sum needs EVERY part: one part alone is that part, and ranks as its own tag does.
    Unless `every` is false: then the parts are the only names a filer has for the line, and those
    it states are the line.
    """

    metric_code: str
    name: str
    taxonomy: str
    parts: tuple[tuple[tuple[str, ...], ...], ...]
    #: Between the names of the whole and of a part (`market.xbrl_fact_concept`).
    priority: int
    every: bool = True
    #: Only where the first part is larger than the second, whose name some filers use for both: a
    #: whole is not smaller than its part.
    first_larger: bool = False
    #: A figure the filing states apart that is taken away; without it there is no sum.
    less: str | None = None
    #: Where adding up is not enough: the line, from the figures one filing states under `parts`.
    how: Callable[[Mapping[str, float]], float | None] | None = None
    #: WHAT YAHOO'S FIGURES FOR THE COMPANY SAY ABOUT IT (`_judged`). A line put together well for
    #: nearly every filer is read unless they refute it, and one that is right for four filers in
    #: five only where they confirm it.
    judged: Literal["unless_refuted", "if_confirmed"] | None = None
    unit: str = "USD"


def _before_tax(stated: Mapping[str, float]) -> float | None:
    """A company that owes no tax states its loss and no line above it."""
    profit = stated.get("ProfitLoss", stated.get("NetIncomeLoss"))
    return None if profit is None else profit + stated.get("IncomeTaxExpenseBenefit", 0.0)


#: NAMES THAT ARE THE LINE FOR SOME FILERS ONLY, best first: read where Yahoo's figures for the
#: company confirm it, and for no other. Found 2026-12-27 by looking up, in 789 filers' own
#: answers, every figure Yahoo states and this reader did not: 9% of them name their cash only
#: together with what is restricted.
STAND_BYS: dict[str, tuple[str, ...]] = {
    "cash_and_equivalents": (
        "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents",
        "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsIncludingDisposalGroupAndDiscontinuedOperations",
        "CashAndDueFromBanks",
        "CashCashEquivalentsAndFederalFundsSold",
        "CashEquivalentsAtCarryingValue",
    ),
    "rd_expense": (
        "ResearchAndDevelopmentExpenseExcludingAcquiredInProcessCost",
        "ResearchAndDevelopmentExpenseSoftwareExcludingAcquiredInProcessCost",
    ),
    "eps_basic": (
        "EarningsPerShareBasicAndDiluted",
        "IncomeLossFromContinuingOperationsPerBasicShare",
    ),
    "eps_diluted": (
        "EarningsPerShareBasicAndDiluted",
        "IncomeLossFromContinuingOperationsPerDilutedShare",
        "EarningsPerShareBasic",
    ),
    "shares_basic": ("WeightedAverageNumberOfShareOutstandingBasicAndDiluted",),
    "shares_diluted": (
        "WeightedAverageNumberOfShareOutstandingBasicAndDiluted",
        "WeightedAverageNumberOfSharesOutstandingBasic",
    ),
    "capital_expenditure": (
        "PaymentsForProceedsFromProductiveAssets",
        "PaymentsForCapitalImprovements",
        "PaymentsToAcquireOtherProductiveAssets",
        "PaymentsToAcquireOtherPropertyPlantAndEquipment",
        "PaymentsToAcquireMachineryAndEquipment",
    ),
    "short_term_debt": (
        "ConvertibleDebtCurrent",
        "ConvertibleNotesPayableCurrent",
        "NotesAndLoansPayableCurrent",
        "LoansPayableCurrent",
        "LineOfCredit",
    ),
    "long_term_debt": ("SubordinatedDebt", "NotesPayable", "OtherBorrowings"),
    "dividends_paid": ("PaymentsOfDividendsPreferredStockAndPreferenceStock",),
    "stock_based_comp": ("RestrictedStockExpense", "StockOptionPlanExpense"),
}
_UNITS = {
    "eps_basic": "USD/shares",
    "eps_diluted": "USD/shares",
    "shares_basic": "shares",
    "shares_diluted": "shares",
}


def _total_liabilities(stated: Mapping[str, float]) -> float | None:
    """What a company owes: its assets less what belongs to its owners.

    SHARES IT MAY HAVE TO BUY BACK STAND BETWEEN THE TWO, and are neither. A filing names them once
    for all owners, or the parent's and the others' apart, and may file one figure under two names.
    """
    assets = stated.get("Assets", stated.get("LiabilitiesAndStockholdersEquity"))
    equity = stated.get("StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest")
    if equity is None and "StockholdersEquity" in stated:
        equity = stated["StockholdersEquity"] + stated.get("MinorityInterest", 0.0)
    if assets is None or equity is None:
        return None
    everyone, *parents, others = _REDEEMABLE
    between = (
        {stated[everyone]}
        if everyone in stated
        else {stated[n] for n in (*[p for p in parents if p in stated][:1], others) if n in stated}
    )
    return assets - equity - sum(between)


_REDEEMABLE = (
    "TemporaryEquityCarryingAmountIncludingPortionAttributableToNoncontrollingInterests",
    "TemporaryEquityCarryingAmountAttributableToParent",
    "TemporaryEquityCarryingAmount",
    "RedeemableNoncontrollingInterestEquityCarryingAmount",
)


_NONCURRENT_BONDS = (
    ("NoncurrentPortionOfNoncurrentBondsIssued",),
    ("NoncurrentPortionOfNoncurrentNotesAndDebenturesIssued",),
)
_NONCURRENT_LOANS = (
    ("NoncurrentPortionOfNoncurrentLoansReceived",),
    (
        "NoncurrentPortionOfNoncurrentSecuredBankLoansReceived",
        "NoncurrentPortionOfNoncurrentUnsecuredBankLoansReceived",
    ),
)

#: Not read for a filer whose `Depreciation` has the amortisation in it already
#: (`_holds_amortization`): Carter's 57.9m, which became 61.6m.
WITH_AMORTIZATION = "depreciation plus amortization of intangibles"

#: MEASURED 2026-12-27 against Yahoo's figure for the same company and year. Depreciation with the
#: amortisation of intangibles is right 329 times where depreciation alone is 19. Current debt as
#: the sum of its parts is right 3,278 times of 4,193, for 1,581 read as the current part of
#: long-term debt alone, which leaves out commercial paper and bank loans.
SUMS = (
    # A COMPANY WITH MINORITY OWNERS may state only the profit it shares with them, and their share.
    # Its own is the difference: Yahoo's figure 140 times where the shared profit is 3 (2026-12-27).
    # Texas Roadhouse, Welltower. Its own word for it, where it has one, comes first.
    Sum(
        "net_income",
        "profit less the share of minority owners",
        "us-gaap",
        ((("ProfitLoss",),),),
        75,
        less="NetIncomeLossAttributableToNoncontrollingInterest",
    ),
    Sum(
        "depreciation",
        WITH_AMORTIZATION,
        "us-gaap",
        ((("Depreciation",),), (("AmortizationOfIntangibleAssets",),)),
        80,
    ),
    Sum(
        "short_term_debt",
        "current long-term debt plus short-term borrowings",
        "us-gaap",
        (
            (("LongTermDebtCurrent",), ("LongTermDebtAndCapitalLeaseObligationsCurrent",)),
            (("ShortTermBorrowings",), ("CommercialPaper", "OtherShortTermBorrowings")),
        ),
        105,
    ),
    Sum(
        "short_term_debt",
        "current part of borrowings plus short-term borrowings",
        "ifrs-full",
        ((("CurrentPortionOfNoncurrentBorrowings",),), (("ShorttermBorrowings",),)),
        105,
    ),
    # A HEALTH INSURER SELLS DRUGS AND PAYS FOR CARE, and tags the two costs apart: UnitedHealth's
    # 50.7bn of products beside 314bn of care read as its whole cost. The two are Yahoo's figure in
    # every year of UnitedHealth and CVS.
    Sum(
        "cost_of_revenue",
        "cost of goods and services plus policyholder benefits",
        "us-gaap",
        (
            (("CostOfGoodsAndServicesSold",),),
            (
                ("PolicyholderBenefitsAndClaimsIncurredNet",),
                ("PolicyholderBenefitsAndClaimsIncurredHealthCare",),
            ),
        ),
        105,
    ),
    # A FILER WITH NO NAME FOR ITS LONG-TERM DEBT names what it owes: convertible notes, a credit
    # line, senior notes. Those stated are its debt 326 times of 400, where none was read.
    Sum(
        "long_term_debt",
        "the long-term notes, loans and credit lines stated",
        "us-gaap",
        (
            (("ConvertibleDebtNoncurrent",), ("ConvertibleLongTermNotesPayable",)),
            (("LongTermLineOfCredit",),),
            (("SeniorLongTermNotes",),),
            (("SecuredLongTermDebt",),),
            (("UnsecuredLongTermDebt",),),
            (("OtherLongTermDebtNoncurrent",),),
            (("LongTermLoansPayable",), ("LongTermLoansFromBank",)),
        ),
        60,
        every=False,
    ),
    # THE SAME UNDER IFRS: bonds and bank loans, no total. Right 16 times of 16.
    Sum(
        "long_term_debt",
        "noncurrent bonds plus noncurrent loans",
        "ifrs-full",
        (_NONCURRENT_BONDS, _NONCURRENT_LOANS),
        70,
    ),
    # `LongtermBorrowings` is the whole for most filers and the bank loans alone for some: TSMC's
    # 32bn beside 927bn of bonds. It is the loans where it is less than the bonds.
    Sum(
        "long_term_debt",
        "noncurrent bonds plus long-term borrowings",
        "ifrs-full",
        (_NONCURRENT_BONDS, (("LongtermBorrowings",),)),
        85,
        first_larger=True,
    ),
    Sum("revenue", BANK_REVENUE, "us-gaap", tuple(((c,),) for c in BANK_LINES), 0),
    # TWO THOUSAND FILERS NAME NO SELLING, GENERAL AND ADMINISTRATIVE EXPENSE; most of them name its
    # two parts. The parts added up are Yahoo's figure 1,832 times of 1,970, and 1,811 of 1,826
    # where the company's other years say so. All measured 2026-12-27 over 3,241 filers.
    Sum(
        "sga_expense",
        "general and administrative plus selling and marketing",
        "us-gaap",
        (
            (("GeneralAndAdministrativeExpense",),),
            (("SellingAndMarketingExpense",), ("SellingExpense",)),
        ),
        60,
        judged="unless_refuted",
    ),
    Sum(
        "sga_expense",
        "general and administrative plus marketing",
        "us-gaap",
        (
            (("GeneralAndAdministrativeExpense",),),
            (("MarketingExpense",), ("MarketingAndAdvertisingExpense",)),
        ),
        55,
        judged="if_confirmed",
    ),
    # A COMPANY THAT SELLS NOTHING HAS ONE LINE: a biotech's, a landlord's. For an asset manager or
    # a bank it is a fraction. Right 1,925 times of 2,389, and 1,918 of 1,955 where confirmed.
    Sum(
        "sga_expense",
        "general and administrative alone",
        "us-gaap",
        ((("GeneralAndAdministrativeExpense",),),),
        50,
        judged="if_confirmed",
    ),
    # A QUARTER OF ALL BALANCE SHEETS STATE NO TOTAL OF LIABILITIES. The difference is Yahoo's
    # figure 1,715 times of 1,746.
    Sum(
        "total_liabilities",
        "assets less equity",
        "us-gaap",
        tuple(
            ((c,),)
            for c in (
                "Assets",
                "LiabilitiesAndStockholdersEquity",
                "StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest",
                "StockholdersEquity",
                "MinorityInterest",
                *_REDEEMABLE,
            )
        ),
        60,
        how=_total_liabilities,
        judged="unless_refuted",
    ),
    # Share-based pay of the income statement's note, for a filer whose cash flow names none:
    # 373 of 470, and 352 of 361 where confirmed.
    Sum(
        "stock_based_comp",
        "share-based compensation allocated",
        "us-gaap",
        ((("AllocatedShareBasedCompensationExpense",),),),
        50,
        judged="if_confirmed",
    ),
    # NAMES THE TAXONOMY RETIRED IN 2018, before Yahoo's figures begin. A filer that states no other
    # revenue under them states its revenue: the next year, under a name read, is a median 1.05
    # times it and within 0.7 to 1.5 for 84%, where two ordinary years are 1.07 and 86%. The cost
    # the same: 1.02 and 87%, for 1.07 and 88%.
    Sum(
        "revenue",
        "sales of goods plus sales of services",
        "us-gaap",
        ((("SalesRevenueGoodsNet",),), (("SalesRevenueServicesNet",),)),
        40,
        every=False,
    ),
    Sum(
        "cost_of_revenue",
        "cost of goods sold plus cost of services",
        "us-gaap",
        ((("CostOfGoodsSold",),), (("CostOfServices",),)),
        70,
        every=False,
    ),
    Sum(
        "pretax_income",
        "profit before the tax stated",
        "us-gaap",
        ((("ProfitLoss",),), (("NetIncomeLoss",),), (("IncomeTaxExpenseBenefit",),)),
        45,
        how=_before_tax,
        judged="if_confirmed",
    ),
    *(
        Sum(
            metric,
            f"{name} as {metric}",
            "us-gaap",
            (((name,),),),
            45 - place,
            judged="if_confirmed",
            unit=_UNITS.get(metric, "USD"),
        )
        for metric, names in STAND_BYS.items()
        for place, name in enumerate(names)
    ),
)

#: A gross profit no filing states is its revenue less its cost, as this reader reads the two
#: (`statement_rows`): right 1,234 times of 1,266 for a company whose other years confirm it.
GROSS = "gross_profit"

#: LINES A FILER MAY NAME IN MORE THAN ONE WAY, where the ranking that is right for most is wrong
#: for some, and the company's own years say which (`_settled`, `_confirmed`). Left out:
#: - revenue, which has a rule of its own;
#: - operating income, which Yahoo states after items of its own choosing;
#: - figures per share, which Yahoo restates for every split;
#: - net income and equity, whose names are two things, the owners' share and all of it: Yahoo gives
#:   Kinetik the 526m it shares with its partners, where 178m is its own.
SETTLED = (
    "buyback",
    "capital_expenditure",
    "cash_and_equivalents",
    "cost_of_revenue",
    "depreciation",
    "dividends_paid",
    "goodwill",
    "income_tax",
    "long_term_debt",
    "operating_cash_flow",
    "pretax_income",
    "rd_expense",
    "sga_expense",
    "short_term_debt",
    "stock_based_comp",
    "total_assets",
    "total_liabilities",
)

#: THE LINE IS ALL OF IT, so a name that states less never goes before one that states more,
#: whatever Yahoo says: DTE's 1,468m of depreciation and amortisation is its own cash flow's line,
#: and Yahoo gives the 1,164m of depreciation alone.
ALL_OF_IT = "depreciation"

#: Lines whose slips Yahoo's figures give away (`_without_slips`), beside those of `SETTLED`.
OWN_NAMES = ("net_income", "total_equity")

#: The lines that are a gain or a loss, so that a figure with the other sign is another figure.
GAIN_OR_LOSS = ("net_income", "operating_cash_flow", "pretax_income")

#: The lines Yahoo's figures are read for.
JUDGED = tuple(
    sorted(
        {
            "revenue",
            GROSS,
            *SETTLED,
            *OWN_NAMES,
            *(line.metric_code for line in SUMS if line.judged),
        }
    )
)

#: What a concept is that only a sum reads: no line of its own.
PART = "part of a sum"

#: Two statements of one figure: equal but for rounding and a small reclassification.
SAME_FIGURE = 0.01

#: A name read only for want of the line's own, and the line's own. Where a filer states both and
#: they seldom agree, the stand-in is something else for that filer and is not read for it: `Cash`
#: beside cash and equivalents agreed with Yahoo in 24 of 66 such figures, against 364 of 390 where
#: the two agree elsewhere (measured 2026-12-27).
STAND_INS = {"Cash": "CashAndCashEquivalentsAtCarryingValue"}
SELDOM = 0.3

#: THE NAMES OF ONE WHOLE LINE, in the order they are read. A whole is not less than its part, so a
#: name whose figure mostly is less than a later one's is a part for that filer, and goes last.
#: Illinois Tool Works states 7,556m under `CostOfRevenue` and 8,969m under the other. Where the
#: first states less, the larger is Yahoo's figure 14 times of 14 for cost and 117 times against 41
#: for depreciation (measured 2026-12-27).
WHOLES = {
    "cost_of_revenue": ("CostOfRevenue", "CostOfGoodsAndServicesSold"),
    "depreciation": (
        "DepreciationAmortizationAndAccretionNet",
        "DepreciationDepletionAndAmortization",
        "DepreciationAndAmortization",
    ),
}

_PERIOD_TYPE: dict[str, PeriodType] = {
    "FY": "annual",
    "Q1": "quarter",
    "Q2": "quarter",
    "Q3": "quarter",
    "Q4": "quarter",
    "H1": "half",
    "H2": "half",
}

_CURRENCY = re.compile(r"^[A-Z]{3}$")
_PER_SHARE = re.compile(r"^[A-Z]{3}/shares$")


@dataclass(frozen=True)
class Concept:
    """A `market.xbrl_concept` row: which concept states a metric, and how much to trust it."""

    metric_code: str
    taxonomy: str
    concept: str
    priority: int
    #: A KIND, not a literal: `USD` is "whichever currency this filer reports in", `USD/shares` a
    #: per-share figure in it, `shares` a count.
    unit: str


@dataclass(frozen=True)
class Fact:
    taxonomy: str
    concept: str
    #: The unit key the value sits under (`USD`, `DKK`, `USD/shares`, `shares`).
    unit: str
    start: date | None
    end: date
    value: float
    accession: str | None
    fiscal_year: int | None
    fiscal_period: str | None
    form: str | None
    filed: date | None
    #: SEC's own calendar frame (`CY2023Q3I`), kept for parity checks; nothing here decides on it.
    frame: str | None

    @property
    def currency(self) -> str | None:
        """The reporting currency the unit key names, or None for a count."""
        code = self.unit.split("/", 1)[0]
        return code if _CURRENCY.match(code) else None


@dataclass
class Read:
    facts: list[Fact]
    stats: Counter[str] = field(default_factory=Counter)


@dataclass
class Normalised:
    """`market.security_statement` rows, and what was decided on the way."""

    rows: list[dict[str, Any]]
    stats: Counter[str] = field(default_factory=Counter)


#: A PROXY STATEMENT IS NO REPORT. Its pay-versus-performance table repeats five years of net
#: income beside the executives' pay, tagged by hand: Medtronic's 3,676 m as 3676, Kymera's loss of
#: 311 m without its sign. Filed after the annual report, it was the newest statement of the figure
#: and won, for about 90 filers (FedEx, Schwab, PG&E) by a thousand times or more. DEF 14A, PREC14A,
#: DEFR14A and the rest all end this way, and over 280 filers they hold nothing else this reads.
_PROXY = re.compile(r"14[AC](/A)?$")


def _names(line: Sum) -> list[str]:
    """Every concept a sum reads."""
    return [
        *(c for part in line.parts for way in part for c in way),
        *([line.less] if line.less else []),
    ]


def concepts(conn: Any) -> list[Concept]:
    """Every concept read, refusing one that two metrics name.

    ONE METRIC PER CONCEPT is what `statement_rows` assumes when it ranks facts by concept: a
    concept two metrics named would count for whichever was read last. None does (62 rows measured
    2026-10-27), and a row that would must fail the run rather than be read for one of them.
    """
    with conn.cursor() as cur:
        cur.execute(CONCEPTS_SQL)
        found = [
            Concept(str(m), str(t), str(c), int(p), str(u)) for m, t, c, p, u in cur.fetchall()
        ]
    held_already = {(c.taxonomy, c.concept) for c in found}
    for line in SUMS:
        # A bank's revenue is read as a sum only for a bank (`for_company`).
        if line.name != BANK_REVENUE:
            found.append(Concept(line.metric_code, COMPUTED, line.name, line.priority, line.unit))
        for concept in dict.fromkeys(_names(line)):
            if (line.taxonomy, concept) not in held_already and line.name != BANK_REVENUE:
                held_already.add((line.taxonomy, concept))
                found.append(Concept(PART, line.taxonomy, concept, 0, line.unit))
    named: dict[tuple[str, str], str] = {}
    for spec in found:
        held = named.setdefault((spec.taxonomy, spec.concept), spec.metric_code)
        if held != spec.metric_code:
            raise ValueError(
                f"{spec.taxonomy}:{spec.concept} names both {held} and {spec.metric_code}"
            )
    return found


def lines(conn: Any) -> dict[str, str]:
    """Each metric this source writes, with the statement it is a line of."""
    with conn.cursor() as cur:
        cur.execute(LINES_SQL, (SOURCE,))
        return {str(metric): str(statement) for metric, statement in cur.fetchall()}


def raw_rows(document: Document, *, http_status: int, run_id: str) -> list[dict[str, Any]]:
    """The stored row: the body whole, and how SEC answered."""
    return [{**document.as_row(run_id), "http_status": http_status}]


def pick_unit_key(units: Mapping[str, Any], kind: str) -> str | None:
    """Which unit key inside a concept holds the filer's own figures.

    A filer may publish several: TSMC reports in TWD and USD, the second being a convenience
    translation. The reporting currency carries the full history, so the key with the most data
    points wins; choosing USD by habit would relabel Novo Nordisk's kroner as dollars. Ties break on
    the key, so the answer does not depend on the order SEC sends them in.
    """
    if kind == "shares":
        return "shares" if "shares" in units else None
    pattern = _PER_SHARE if "/shares" in kind else _CURRENCY
    best: str | None = None
    best_len = -1
    for key, points in units.items():
        if not pattern.match(key):
            continue
        n = len(points) if isinstance(points, list) else 0
        if n > best_len or (n == best_len and best is not None and key < best):
            best, best_len = key, n
    return best


def _date(value: Any, what: str) -> date:
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError as exc:
        raise FactsUnreadable(f"{what} is not a date: {value!r}") from exc


def read(body: bytes, concepts: Iterable[Concept]) -> Read:
    """The facts of every concept named, each under the unit key `pick_unit_key` chooses.

    A body that is not a company facts document raises `FactsUnreadable`: a parse failure must never
    read as a filer with no facts. A fact whose value is not a finite number is skipped and counted.
    """
    try:
        payload = json.loads(body)
        taxonomies = payload["facts"]
    except (ValueError, KeyError, TypeError) as exc:
        raise FactsUnreadable(f"not a company facts document: {exc}") from exc
    if not isinstance(taxonomies, dict):
        raise FactsUnreadable("`facts` is not an object")
    out = Read(facts=[])
    seen: set[tuple[str, str]] = set()
    for spec in concepts:
        if (spec.taxonomy, spec.concept) in seen:
            continue
        seen.add((spec.taxonomy, spec.concept))
        node = (taxonomies.get(spec.taxonomy) or {}).get(spec.concept)
        if not isinstance(node, dict) or not isinstance(node.get("units"), dict):
            continue
        unit = pick_unit_key(node["units"], spec.unit)
        if unit is None:
            out.stats["no_unit"] += 1
            continue
        out.stats["concepts"] += 1
        for point in node["units"][unit]:
            if _PROXY.search(point.get("form") or ""):
                out.stats["proxy"] += 1
                continue
            value = point.get("val")
            if (
                isinstance(value, bool)
                or not isinstance(value, int | float)
                or not math.isfinite(value)
            ):
                out.stats["not_a_number"] += 1
                continue
            fy = point.get("fy")
            out.facts.append(
                Fact(
                    taxonomy=spec.taxonomy,
                    concept=spec.concept,
                    unit=unit,
                    start=_date(point["start"], "start") if point.get("start") else None,
                    end=_date(point.get("end"), "end"),
                    value=float(value),
                    accession=point.get("accn"),
                    fiscal_year=int(fy) if fy is not None else None,
                    fiscal_period=point.get("fp"),
                    form=point.get("form"),
                    filed=_date(point["filed"], "filed") if point.get("filed") else None,
                    frame=point.get("frame"),
                )
            )
    out.stats["facts"] = len(out.facts)
    return out


def is_quarterly(calendar: Calendar) -> bool:
    """Whether the filer reports quarterly: any 10-Q, i.e. an OBSERVED first-to-third quarter.

    A filer that does not (20-F, 40-F) gets half-years; one that does gets none. The calendar
    computes H1/H2 for every year before a filer's first quarterly report, so Yahoo's half rows can
    be labelled, and a quarterly filer's predecessor years fall there: measured 2026-10-27,
    Bristow's 2012 six months from Era's 10-Q would otherwise be a quarterly company's one half row.
    """
    return any(p.is_observed and p.fiscal_period in ("Q1", "Q2", "Q3") for p in calendar.periods)


def _targets(
    fact: Fact, by_end: Mapping[date, Sequence[Period]], *, quarterly: bool
) -> tuple[list[PeriodType], str]:
    """The period types a fact is written as, or the reason it is not written."""
    periods = by_end.get(fact.end, ())
    canonical = [p for p in periods if p.is_canonical]
    if fact.start is None:
        labels = {p.fiscal_period for p in canonical}
        if "FY" in labels:
            # THE FOURTH QUARTER'S BALANCE SHEET ONLY WHERE A FOURTH QUARTER ENDS: a successor's
            # older years (Bristow's March years, stated under Era's CIK) host no quarters, and a
            # quarter row there could never be labelled (measured in Phase 5 step 5).
            return (["annual", "quarter"] if "Q4" in labels else ["annual"]), "instant"
        if quarterly and labels & {"Q1", "Q2", "Q3"}:
            return ["quarter"], "instant"
        if not quarterly and "H1" in labels:
            return ["half"], "instant"
        if any(p.fiscal_period == "T" for p in periods):
            return [], "transition"
        return [], "instant_off_calendar"
    window = timedelta(days=START_DAYS)
    near = [p for p in periods if abs(p.period_start - fact.start) <= window]
    matched = {
        _PERIOD_TYPE[p.fiscal_period]
        for p in near
        if p.is_canonical and p.fiscal_period in _PERIOD_TYPE
    }
    if quarterly and "half" in matched:
        matched.discard("half")
        if not matched:
            return [], "half_of_a_quarterly_filer"
    if matched:
        return sorted(matched), "duration"
    if any(p.fiscal_period == "T" for p in near):
        return [], "transition"
    if near:
        return [], "superseded"
    if canonical:
        return [], "ytd"
    return [], "off_calendar"


def yahoo_figures(
    conn: Any, security_ids: Sequence[str]
) -> dict[str, dict[str, dict[tuple[str, date], float]]]:
    """Yahoo's stated figures for the lines `JUDGED` names, per security and line."""
    out: dict[str, dict[str, dict[tuple[str, date], float]]] = {}
    with conn.cursor() as cur:
        cur.execute(YAHOO_SQL, (list(security_ids), list(JUDGED)))
        for sid, metric, period_type, end, value, sign in cur.fetchall():
            of_line = out.setdefault(str(sid), {}).setdefault(str(metric), {})
            of_line[(str(period_type), end)] = float(value) * float(sign)
    return out


def _nearest(yahoo: Stated, period_type: str, end: date) -> float | None:
    """Yahoo dates a 52/53-week period by its month end, so the nearest within a week."""
    near = min(
        (d for (n, d) in yahoo if n == period_type and abs((d - end).days) <= 7),
        key=lambda d: abs((d - end).days),
        default=None,
    )
    return None if near is None else yahoo[(period_type, near)]


def _judged(facts: Iterable[Fact], yahoo: Stated) -> bool | None:
    """Whether Yahoo's figures say these facts are this company's line: None where the two never
    meet, or meet as often as they miss."""
    latest: dict[tuple[str, date], Fact] = {}
    for fact in facts:
        # A balance at a day is a year's end or a quarter's.
        for period_type in ("annual", "quarter") if fact.start is None else (_length(fact),):
            if period_type is not None:
                key = (period_type, fact.end)
                if key not in latest or _vintage(fact) >= _vintage(latest[key]):
                    latest[key] = fact
    votes = [
        _same(fact.value, theirs)
        for (period_type, end), fact in latest.items()
        if (theirs := _nearest(yahoo, period_type, end)) is not None
    ]
    agree = sum(votes)
    return None if 2 * agree == len(votes) else 2 * agree > len(votes)


def _period(fact: Fact) -> tuple[str, date] | None:
    """The period as Yahoo keys it. A balance at a day is a year's end or a quarter's, and Yahoo
    states the same figure for both."""
    if fact.start is None:
        return ("annual", fact.end)
    length = _length(fact)
    return None if length is None else (length, fact.end)


def _theirs(fact: Fact, yahoo: Stated) -> float | None:
    """Yahoo's figure for a fact's period, None where it has none."""
    period = _period(fact)
    if period is None:
        return None
    found = _nearest(yahoo, *period)
    return _nearest(yahoo, "quarter", fact.end) if found is None and fact.start is None else found


def _states_less(one: Sequence[Fact], other: Sequence[Fact]) -> bool:
    """Whether the first name mostly states less than the second for the same periods."""
    first, second = (
        {(f.start, f.end): f.value for f in sorted(facts, key=_vintage)} for facts in (one, other)
    )
    both = [(first[p], second[p]) for p in first.keys() & second.keys()]
    return 2 * sum(a < b * (1 - SAME_FIGURE) for a, b in both) > len(both)


def _settled(
    concepts: Sequence[Concept], facts: Sequence[Fact], yahoo: Yahoo, stats: Counter[str]
) -> list[Concept]:
    """THE NAME THE COMPANY'S OWN YEARS CONFIRM GOES BEFORE ONE THEY REFUTE.

    One ranking of names serves every filer, and is wrong for some. GE HealthCare states the 1,002m
    due within a year as borrowings and 1,006m as the current part of its long-term debt, so the
    two added up are its debt twice. Found 2026-12-27 among 3,346 filers: 214 yearly figures had
    stopped being Yahoo's while 7,700 became them.

    A refuted name goes last, not away: a year the confirmed one does not state still has a figure.
    Where Yahoo confirms none of a line's names, the ranking stands.
    """
    out = list(concepts)
    by_name: dict[tuple[str, str], list[Fact]] = {}
    for fact in facts:
        by_name.setdefault((fact.taxonomy, fact.concept), []).append(fact)
    for metric in SETTLED:
        theirs = yahoo.get(metric)
        names = [c for c in out if c.metric_code == metric]
        if not theirs or len(names) < 2:
            continue
        for line in SUMS:
            if line.metric_code == metric:
                by_name[(COMPUTED, line.name)] = summed(line, facts)
        held = {c: by_name.get((c.taxonomy, c.concept), []) for c in names}
        verdicts = {c: _judged(stated, theirs) for c, stated in held.items()}
        best = max(
            (c for c, said in verdicts.items() if said), key=lambda c: c.priority, default=None
        )
        if best is None:
            continue
        last = min(c.priority for c in names) - 1
        moved = {
            c
            for c, said in verdicts.items()
            if said is False
            and c.priority > best.priority
            and (metric != ALL_OF_IT or _states_less(held[c], held[best]))
        }
        if moved:
            out = [replace(c, priority=last) if c in moved else c for c in out]
            stats["name_refuted"] += len(moved)
    return out


#: THE LINES WHOSE NAMES ALL MEAN ONE THING, so a zero under one and a figure under another cannot
#: both be it. Not net income: Coty earned 9.8m in a quarter, 0.0 of it its owners', and says both.
#: Nor debt, dividends and buybacks, where nothing of one kind beside some of another is common.
#: Equity is one: the zero is the new parent's empty column, for a day before it was listed (Liberty
#: Energy, ARKO). Read by name over every filer, 2027-01-02.
ONE_THING = ("revenue", "cost_of_revenue", "pretax_income", "capital_expenditure", "total_equity")


def _without_blanks(
    facts: Iterable[Fact], rank: Mapping[tuple[str, str], Concept], stats: Counter[str]
) -> list[Fact]:
    """The facts without a zero where the same filing states a figure for that line and period.

    A table's empty line is tagged like any other. Eaton's 10-Ks state `Revenues` 0 beside
    `SalesRevenueNet` 16,049m, and the first name ranks higher: its revenue for 2010 to 2015 was 0
    and its gross profit minus 11,261m. Alaska Air, Flowserve, Dentsply, TETRA and PriceSmart did
    the same. FROM ONE FILING, so a line a later report states as nothing stays nothing.
    """
    facts = list(facts)

    def line(fact: Fact) -> tuple[str, date | None, date, str | None] | None:
        spec = rank.get((fact.taxonomy, fact.concept))
        if spec is None or spec.metric_code not in ONE_THING:
            return None
        return spec.metric_code, fact.start, fact.end, fact.accession

    stated = {line(fact) for fact in facts if fact.value} - {None}
    kept = [fact for fact in facts if fact.value or line(fact) not in stated]
    if len(kept) < len(facts):
        stats["blank_not_read"] += len(facts) - len(kept)
    return kept


def _without_slips(
    facts: Iterable[Fact],
    rank: Mapping[tuple[str, str], Concept],
    yahoo: Yahoo,
    stats: Counter[str],
) -> list[Fact]:
    """The facts without those a filing got wrong, as another filing and Yahoo together show.

    Two kinds, both found 2026-12-27. A LOSS WITHOUT ITS SIGN: DBV's amended report states 72.7m
    for a loss of 72.7m. And A FIGURE FAR FROM WHAT THE COMPANY STATED BEFORE, AND YAHOO STATES:
    Nutanix's 2026 report gives 1,507m for the year it lost 255m. Far is another sign, or more than
    twice or less than half: a restatement is not a slip, and the later filing keeps its word.
    """
    facts = list(facts)
    periods: dict[tuple[str, date | None, date], list[Fact]] = {}
    for fact in facts:
        spec = rank.get((fact.taxonomy, fact.concept))
        if spec is not None and spec.metric_code in (*SETTLED, *OWN_NAMES):
            periods.setdefault((spec.metric_code, fact.start, fact.end), []).append(fact)
    slips: set[int] = set()
    for (metric, _, _), stated in periods.items():
        theirs = _theirs(stated[0], yahoo.get(metric, {}))
        if not theirs:
            continue
        agree = {(f.taxonomy, f.concept) for f in stated if _same(f.value, theirs)}
        for fact in stated:
            far = fact.value * theirs <= 0 or not 0.5 <= fact.value / theirs <= 2
            # The owners' share of a profit and all of it can lie far apart, and neither is a slip.
            witnessed = (
                (fact.taxonomy, fact.concept) in agree if metric == "net_income" else bool(agree)
            )
            unsigned = metric in GAIN_OR_LOSS and _same(-fact.value, theirs)
            if unsigned or (far and witnessed and fact.value != 0):
                slips.add(id(fact))
    if slips:
        stats["slip_not_read"] += len(slips)
    return [f for f in facts if id(f) not in slips]


def _confirmed(
    facts: Iterable[Fact], rank: Mapping[tuple[str, str], Concept], yahoo: Yahoo
) -> set[int]:
    """The facts Yahoo states for that very period, by identity: of the names a filer states a line
    under, the one that is the line there. Only a name's latest filing is asked, so a figure since
    restated does not come back.

    NET INCOME ONLY UNDER A NAME FOR THE OWNERS' SHARE. NextDecade states 277m under both its own
    name and the shared one, with 339m of it its partners': the difference is its own loss of 62m.
    REVENUE ONLY WHERE THE LATER FILING STATES IT, once a business is sold: the Joint's 2023 was
    118m in its first report and is 47m in the next, under its other name.
    """
    latest: dict[tuple[str, date | None, date, str, str], Fact] = {}
    for fact in facts:
        spec = rank.get((fact.taxonomy, fact.concept))
        if spec is None or spec.metric_code not in (*SETTLED, "net_income", "revenue"):
            continue
        if spec.metric_code == "net_income" and fact.concept == "ProfitLoss":
            continue
        key = (spec.metric_code, fact.start, fact.end, fact.taxonomy, fact.concept)
        if key not in latest or _vintage(fact) >= _vintage(latest[key]):
            latest[key] = fact
    most: dict[tuple[date | None, date], float] = {}
    sales: dict[tuple[date | None, date], list[Fact]] = {}
    for (metric, start, end, *_), fact in latest.items():
        at = (start, end)
        if metric == ALL_OF_IT:
            most[at] = max(fact.value, most.get(at, fact.value))
        if metric == "revenue":
            sales.setdefault(at, []).append(fact)
    return {
        id(fact)
        for (metric, start, end, *_), fact in latest.items()
        if (theirs := _theirs(fact, yahoo.get(metric, {}))) is not None
        and _same(fact.value, theirs)
        and (metric != ALL_OF_IT or _same(fact.value, most[(start, end)]))
        and (
            metric != "revenue"
            or all(o is fact or _vintage(o)[0] < _vintage(fact)[0] for o in sales[(start, end)])
        )
    }


def share_splits(conn: Any, security_ids: Sequence[str]) -> dict[str, list[tuple[date, float]]]:
    """Each security's changes of share count, oldest first: the day, and shares after per one."""
    out: dict[str, list[tuple[date, float]]] = {}
    with conn.cursor() as cur:
        cur.execute(SPLITS_SQL, (list(security_ids),))
        for sid, day, ratio in cur.fetchall():
            out.setdefault(str(sid), []).append((day, float(ratio)))
    return out


def _per_share(spec: Concept) -> int | None:
    """How a figure moves with the share count: 1 a count of shares, -1 a figure per share."""
    if spec.unit == "shares":
        return 1
    return -1 if spec.unit.endswith("/shares") else None


def _same(a: float, b: float) -> bool:
    return abs(a - b) <= SAME_FIGURE * max(abs(a), abs(b))


def _length(fact: Fact) -> str | None:
    """`annual` or `quarter` by a duration's own length, which needs no calendar."""
    if fact.start is None:
        return None
    days = (fact.end - fact.start).days
    return "quarter" if 80 <= days <= 120 else "annual" if 345 <= days <= 385 else None


def _latest(
    facts: Iterable[Fact], names: Collection[str], key: Callable[[Fact], Hashable | None]
) -> dict[Hashable, dict[str, float]]:
    """Each named concept's figure per period, as its latest filing states it."""
    held: dict[Hashable, dict[str, Fact]] = {}
    for fact in facts:
        if fact.taxonomy != "us-gaap" or fact.concept not in names:
            continue
        period = key(fact)
        if period is None:
            continue
        at = held.setdefault(period, {})
        if fact.concept not in at or _vintage(fact) >= _vintage(at[fact.concept]):
            at[fact.concept] = fact
    return {p: {c: f.value for c, f in at.items()} for p, at in held.items()}


def revenue_is_whole(facts: Iterable[Fact], yahoo: Stated) -> bool | None:
    """Whether this filer's revenue is its word for the whole, where its two words disagree.

    ONE ANSWER PER COMPANY. Of 307 filers whose two figures differ and whom Yahoo covers, 249 agree
    with Yahoo only through the whole and 56 only through contract revenue; two do both (measured
    2026-12-27). So the periods vote, and the answer holds for the years no one else states.

    YAHOO'S FIGURE DECIDES WHERE IT CAN. Hasbro tags `Revenues` before intersegment sales (6,666m in
    2022, for 5,857m) and Chevron with its other income. Without it, contract revenue is a part and
    cannot exceed the whole: where it mostly does, `Revenues` is a line of its own (General Mills
    states 1,957m under it and 20,094m of sales).
    """
    stated = _latest(
        facts, {*WHOLE_REVENUE, *CONTRACT_REVENUE},
        lambda f: None if (n := _length(f)) is None else (n, f.end),
    )  # fmt: skip
    differ = above = whole_right = part_right = 0
    for period, by_name in stated.items():
        whole = next((by_name[c] for c in WHOLE_REVENUE if c in by_name), None)
        part = next((by_name[c] for c in CONTRACT_REVENUE if c in by_name), None)
        if whole is None or part is None or _same(whole, part):
            continue
        differ += 1
        above += abs(part) > abs(whole)
        length, end = cast("tuple[str, date]", period)
        theirs = _nearest(yahoo, length, end)
        if theirs is not None:
            whole_right += _same(whole, theirs)
            part_right += _same(part, theirs)
    if not differ:
        return None
    if whole_right != part_right:
        return whole_right > part_right
    return above * 2 <= differ


def summed(line: Sum, facts: Iterable[Fact]) -> list[Fact]:
    """A line's parts added up, for every filing and period that states each of them (`Sum`).

    FROM ONE FILING, so a figure restated in a later one is never added to one that was not.

    ONE DEBT UNDER TWO NAMES IS ONE DEBT. T-Mobile states the 5,164m due in 2023 both as the
    current part of its long-term debt and as short-term borrowings. Where the two are the same
    figure, Yahoo's is that figure 27 times and twice it never (2026-12-27).
    """
    wanted = set(_names(line))
    held: dict[tuple[str | None, date | None, date, str], dict[str, Fact]] = {}
    for fact in facts:
        if fact.taxonomy == line.taxonomy and fact.concept in wanted:
            held.setdefault((fact.accession, fact.start, fact.end, fact.unit), {})[fact.concept] = (
                fact
            )
    out: list[Fact] = []
    for stated in held.values():
        if line.how is not None:
            put_together = line.how({c: fact.value for c, fact in stated.items()})
            if put_together is not None:
                any_part = next(iter(stated.values()))
                out.append(
                    replace(any_part, taxonomy=COMPUTED, concept=line.name, value=put_together)
                )
            continue
        values: list[float] = []
        for part in line.parts:
            way = next((w for w in part if any(c in stated for c in w)), None)
            if way is not None:
                values.append(sum(stated[c].value for c in way if c in stated))
            elif line.every:
                break
        else:
            if line.first_larger and values[0] <= values[1]:
                continue
            if line.less is not None:
                if line.less not in stated:
                    continue
                values.append(-stated[line.less].value)
            if line.metric_code.endswith("_debt"):
                values = list(dict.fromkeys(values))
            # A line of zeros says only that nothing of these is owed.
            if not line.every and not any(values):
                continue
            any_part = next(iter(stated.values()))
            out.append(replace(any_part, taxonomy=COMPUTED, concept=line.name, value=sum(values)))
    return out


def bank_revenue(facts: Iterable[Fact]) -> list[Fact]:
    """The sum of the two bank lines, for every filing and period that states both."""
    return summed(next(line for line in SUMS if line.name == BANK_REVENUE), facts)


def _bank_reading(concepts: Sequence[Concept], facts: Sequence[Fact]) -> list[Concept] | None:
    """How a bank's revenue is read, or None for a company that is not one.

    A BANK is a filer whose contract revenue, where it states any, is less than the two bank lines
    together: a retailer with a lending arm states both lines and sells far more. Its contract
    revenue is its fees, and was served as its revenue: Fifth Third's 577m for 2023, of 8.7bn. Of
    499 yearly figures like it, none agreed with Yahoo; the sum is a median 2% away from Yahoo's
    figure, which leaves some gains out (measured 2026-12-27, 302 banks).

    ITS OWN WORD FOR THE WHOLE GOES FIRST WHERE IT IS THE SUM (JPMorgan), so a stated figure is not
    marked as computed. Where the two differ the sum is right or closer in 123 of 130 figures,
    because `Revenues` is then a bank's gross interest (Mitsubishi UFJ, 11.9tn yen for 6.9tn) or one
    division's (Zions, 662m for 3,385m): it is not read for that bank.
    """
    sums = [f for f in bank_revenue(facts)]
    if not sums:
        return None

    def period(fact: Fact) -> Hashable:
        return (fact.start, fact.end)

    whole_and_part = _latest(facts, {*WHOLE_REVENUE, *CONTRACT_REVENUE}, period)
    latest: dict[Hashable, Fact] = {}
    for fact in sums:
        if period(fact) not in latest or _vintage(fact) >= _vintage(latest[period(fact)]):
            latest[period(fact)] = fact
    banking = both = agree = 0
    for at, fact in latest.items():
        stated = whole_and_part.get(at, {})
        part = next((stated[c] for c in CONTRACT_REVENUE if c in stated), None)
        whole = next((stated[c] for c in WHOLE_REVENUE if c in stated), None)
        banking += part is None or part < fact.value * (1 - SAME_FIGURE)
        if whole is not None:
            both += 1
            agree += _same(whole, fact.value)
    if banking * 2 <= len(latest):
        return None
    top = max(c.priority for c in concepts) + 1
    kept = [c for c in concepts if c.metric_code != "revenue" or c.taxonomy != "us-gaap"]
    words = [c for c in concepts if c.metric_code == "revenue" and c.concept in WHOLE_REVENUE]
    order = {name: i for i, name in enumerate(reversed(WHOLE_REVENUE))}
    if both and agree * 2 >= both:
        kept += [replace(c, priority=top + 1 + order[c.concept]) for c in words]
    elif not both:
        kept += words
    return [*kept, Concept("revenue", COMPUTED, BANK_REVENUE, top, "USD")]


def for_company(
    concepts: Iterable[Concept],
    facts: Sequence[Fact],
    yahoo: Yahoo,
    stats: Counter[str],
) -> list[Concept]:
    """The concepts as this filer uses them, so one line of one company is one thing throughout.

    The list ranks contract revenue first, which is right for a company that sells things. For one
    whose word for the whole is larger, the whole goes first (`revenue_is_whole`): 2,111 yearly and
    5,490 quarterly figures of about 450 filers were a part of revenue served as all of it. And a
    stand-in that is something else for this filer is not read (`STAND_INS`), nor a line put
    together that Yahoo's figures for the company refute (`Sum.judged`).
    """
    out = list(concepts)
    bank = _bank_reading(out, facts)
    whole = None if bank else revenue_is_whole(facts, yahoo.get("revenue", {}))
    if bank:
        stats["revenue_is_bank"] += 1
        out = bank
    if whole is not None:
        stats["revenue_is_whole" if whole else "revenue_is_contract"] += 1
    if whole:
        top = max((c.priority for c in out if c.metric_code == "revenue"), default=0)
        lift = {name: top + len(WHOLE_REVENUE) - i for i, name in enumerate(WHOLE_REVENUE)}
        out = [
            replace(c, priority=lift[c.concept])
            if c.metric_code == "revenue" and c.taxonomy == "us-gaap" and c.concept in lift
            else c
            for c in out
        ]
    for name, own in STAND_INS.items():
        both = [
            v
            for v in _latest(facts, {name, own}, lambda f: (f.start, f.end)).values()
            if len(v) == 2
        ]
        if both and sum(_same(v[name], v[own]) for v in both) < SELDOM * len(both):
            out = [c for c in out if (c.taxonomy, c.concept) != ("us-gaap", name)]
            stats["stand_in_not_read"] += 1
    for line in SUMS:
        if line.judged is None:
            continue
        verdict = _judged(summed(line, facts), yahoo.get(line.metric_code, {}))
        if verdict is False or (verdict is None and line.judged == "if_confirmed"):
            out = [c for c in out if (c.taxonomy, c.concept) != (COMPUTED, line.name)]
            if verdict is False:
                stats["put_together_refuted"] += 1
    for names in WHOLES.values():
        stated = _latest(facts, names, lambda f: (f.start, f.end)).values()
        for i, name in enumerate(names[:-1]):
            beside = [
                (v[name], max(v[n] for n in names[i + 1 :] if n in v))
                for v in stated
                if name in v and any(n in v for n in names[i + 1 :])
            ]
            if 2 * sum(a < b * (1 - SAME_FIGURE) for a, b in beside) > len(beside):
                last = min((c.priority for c in out if c.concept in names), default=0) - 1
                out = [replace(c, priority=last) if c.concept == name else c for c in out]
                stats["whole_is_a_part"] += 1
    if _holds_amortization(facts):
        last = min((c.priority for c in out if c.metric_code == "depreciation"), default=0) - 1
        out = [
            replace(c, priority=last) if c.concept in WHOLES["depreciation"] else c
            for c in out
            if (c.taxonomy, c.concept) != (COMPUTED, WITH_AMORTIZATION)
        ]
        stats["depreciation_is_the_whole"] += 1
    return _settled(out, facts, yahoo, stats)


def _holds_amortization(facts: Iterable[Fact]) -> bool:
    """Whether a filer's `Depreciation` is what it states under a name for the whole, plus its
    amortisation: 54.2m and 3.7m under Carter's 57.9m. Only where the three add up: Intel names a
    smaller whole too, and its depreciation still wants the amortisation beside it."""
    wholes = WHOLES["depreciation"]
    amortisation = "AmortizationOfIntangibleAssets"
    names = {*wholes, "Depreciation", amortisation}
    beside = [
        any(_same(v[n] + v[amortisation], v["Depreciation"]) for n in wholes if n in v)
        for v in _latest(facts, names, lambda f: (f.start, f.end)).values()
        if v.get(amortisation) and "Depreciation" in v and any(n in v for n in wholes)
    ]
    return 2 * sum(beside) > len(beside)


def statement_rows(
    facts: Sequence[Fact],
    calendar: Calendar,
    concepts: Iterable[Concept],
    lines: Mapping[str, str],
    *,
    security_ids: Sequence[str],
    known_currencies: Collection[str],
    as_of: str,
    splits: Sequence[tuple[date, float]] = (),
    yahoo: Yahoo = MappingProxyType({}),
) -> Normalised:
    """Statement rows for every security the CIK maps to.

    `lines` maps a metric code to its statement (`lines()`, from `metric_source_field`). A
    row's data holds `period_ending` and one key per metric code with a value; its currency is the
    most common one its lines are in (`mixed_currency` counted), withheld when `known_currencies`
    lacks it so a row can never carry a code the metrics cannot reference.

    A ROW SAYS WHEN ITS PER-SHARE FIGURES WERE STATED (`share_basis`, the filing's date): a filing
    counts every split up to its day and none after, and the derivation restates the figures for the
    splits since (`market.share_split_factor`). Where a row's figures come from filings a split
    apart, the older ones are restated here to the newest filing's day, by `splits`.
    """
    out = Normalised(rows=[])
    stats = out.stats
    rank = {(c.taxonomy, c.concept): c for c in concepts}
    facts = [
        *facts,
        *(f for line in SUMS if (COMPUTED, line.name) in rank for f in summed(line, facts)),
    ]
    facts = _without_slips(_without_blanks(facts, rank, stats), rank, yahoo, stats)
    confirmed = _confirmed(facts, rank, yahoo)
    by_end: dict[date, list[Period]] = {}
    for period in calendar.periods:
        by_end.setdefault(period.period_end, []).append(period)
    quarterly = is_quarterly(calendar)
    year_starts = _year_starts(calendar) if quarterly else {}

    # (metric, period type, end) -> (confirmed, priority, filed, tie-break) and the fact
    best: dict[tuple[str, PeriodType, date], tuple[tuple[bool, int, date, str], Fact]] = {}
    # (metric, taxonomy, concept, end) -> every year-to-date fact ending there, each filing's
    cumulative: dict[tuple[str, str, str, date], list[Fact]] = {}
    for fact in facts:
        spec = rank.get((fact.taxonomy, fact.concept))
        if spec is None or spec.metric_code == PART:
            continue
        if spec.metric_code not in lines:
            stats["unmapped_metric"] += 1
            continue
        if _is_year_to_date(fact, year_starts):
            cumulative.setdefault(
                (spec.metric_code, fact.taxonomy, fact.concept, fact.end), []
            ).append(fact)
        types, why = _targets(fact, by_end, quarterly=quarterly)
        stats[why] += 1
        if not types:
            continue
        score = (
            id(fact) in confirmed,
            spec.priority,
            fact.filed or date.min,
            f"{fact.taxonomy}:{fact.concept}",
        )
        for period_type in types:
            key = (spec.metric_code, period_type, fact.end)
            held = best.get(key)
            if held is not None and held[0][:3] == score[:3] and held[1].value != fact.value:
                stats["tie_disagrees"] += 1
            # The figure Yahoo states for the period, then the higher priority, then the later
            # filing; then the concept name, so a tie in one filing between two concepts does not
            # depend on the order SEC lists them in.
            if (
                held is None
                or score[:3] > held[0][:3]
                or (score[:3] == held[0][:3] and score[3] < held[0][3])
            ):
                best[key] = (score, fact)

    worked_out = _computed_quarters(cumulative, year_starts, rank, best, stats)
    for metric, end in worked_out:
        best.pop((metric, "quarter", end), None)
    grouped: dict[tuple[str, PeriodType, date], dict[str, tuple[float, str | None]]] = {}
    added_up: dict[tuple[str, PeriodType, date], list[str]] = {}
    basis: dict[tuple[str, PeriodType, date], date] = {}
    for (metric, period_type, end), (_, fact) in best.items():
        if _per_share(rank[(fact.taxonomy, fact.concept)]) is not None and fact.filed is not None:
            at = (lines[metric], period_type, end)
            basis[at] = max(basis.get(at, fact.filed), fact.filed)
    for (metric, period_type, end), (_, fact) in best.items():
        at = (lines[metric], period_type, end)
        value = fact.value
        power = _per_share(rank[(fact.taxonomy, fact.concept)])
        if power is not None and fact.filed is not None:
            for day, ratio in splits:
                if fact.filed < day <= basis[at]:
                    value *= ratio**power
                    stats["restated_for_a_split"] += 1
        grouped.setdefault(at, {})[metric] = (value, fact.currency)
        if fact.taxonomy == COMPUTED:
            added_up.setdefault(at, []).append(metric)
    _add_gross_profit(grouped, added_up, lines, yahoo.get(GROSS, {}), stats)
    computed: dict[tuple[str, PeriodType, date], dict[str, tuple[float, str | None]]] = {}
    for (metric, end), (value, currency) in worked_out.items():
        computed.setdefault((lines[metric], "quarter", end), {})[metric] = (value, currency)

    rows = _rows(grouped, SOURCE, known_currencies, as_of, stats, added_up, basis)
    rows += _rows(computed, SOURCE_YTD, known_currencies, as_of, stats)
    stats["statements"] = len(rows)
    out.rows = [{"security_id": sid, **row} for sid in security_ids for row in rows]
    return out


def _add_gross_profit(
    grouped: Mapping[tuple[str, PeriodType, date], dict[str, tuple[float, str | None]]],
    added_up: dict[tuple[str, PeriodType, date], list[str]],
    lines: Mapping[str, str],
    yahoo: Stated,
    stats: Counter[str],
) -> None:
    """Revenue less its cost, for the periods that state no gross profit, where Yahoo's figures for
    the company say that is what it is: a cost that leaves depreciation out, or a lender's, is not.
    """
    found: dict[tuple[str, PeriodType, date], tuple[float, str | None]] = {}
    votes: list[bool] = []
    for at, held in grouped.items():
        if at[0] != lines.get(GROSS) or not {"revenue", "cost_of_revenue"} <= held.keys():
            continue
        (revenue, currency), (cost, other) = held["revenue"], held["cost_of_revenue"]
        if currency != other:
            continue
        theirs = _nearest(yahoo, at[1], at[2])
        if theirs is not None:
            votes.append(_same(revenue - cost, theirs))
        if GROSS not in held:
            found[at] = (revenue - cost, currency)
    if 2 * sum(votes) > len(votes):
        for at, figure in found.items():
            grouped[at][GROSS] = figure
            added_up.setdefault(at, []).append(GROSS)
            stats["gross_profit_put_together"] += 1


#: Two rows of one statement and period type this close are one period: a successor's own quarter
#: and its predecessor's, dated days apart when one calendar has 52/53-week years. Periods of one
#: type are at least ~84 days apart (Costco's 12-week quarters), so nothing else is this close.
SAME_PERIOD = timedelta(days=20)


#: Two registrations' figures this close are one figure: a successor rounds, and reclassifies.
AGREES = 0.02
#: The line that says how large a company a statement is about.
SIZE = {"income": "revenue", "balance": "total_assets", "cash": "operating_cash_flow"}
#: A registration this much smaller than the one before it was still a shell.
SHELL = 0.001

_Kind = tuple[str, str, str]


def _by_end(rows: Iterable[dict[str, Any]]) -> dict[_Kind, dict[date, list[dict[str, Any]]]]:
    """Statement rows by company, statement and period type, then by the day the period ends."""
    out: dict[_Kind, dict[date, list[dict[str, Any]]]] = {}
    for row in rows:
        kind = (row["security_id"], row["statement"], row["period_type"])
        end = date.fromisoformat(row["period_ending"])
        out.setdefault(kind, {}).setdefault(end, []).append(row)
    return out


def _same_period(ends: Iterable[date], end: date) -> date | None:
    """The day nearest `end` that closes the same period, if one does."""
    near = [other for other in ends if abs(end - other) <= SAME_PERIOD]
    return min(near, key=lambda other: abs(end - other), default=None)


def _stated(rows: Iterable[Mapping[str, Any]]) -> dict[str, float]:
    """Every line one period's rows hold, whichever source states it."""
    return {
        name: value
        for row in rows
        for name, value in json.loads(row["data"]).items()
        if name not in ("period_ending", COMPUTED)
    }


def _one_company(own: Mapping[str, float], earlier: Mapping[str, float], size: str) -> bool | None:
    """Whether two registrations state one company's figures for a period: its size where both give
    it, and at least half of the lines they share. None where they share no line."""
    shared = [name for name in own if name in earlier]
    if not shared:
        return None
    agree = [
        name
        for name in shared
        if abs(own[name] - earlier[name]) <= AGREES * max(abs(own[name]), abs(earlier[name]))
    ]
    return (size not in shared or size in agree) and 2 * len(agree) >= len(shared)


def _a_shell_s(own: Mapping[str, float], earlier: Mapping[str, float], size: str) -> set[str]:
    """The lines that are next to nothing because the successor was still an empty company, if it
    was: its size is, or, where the two do not both state it, every line of two or more is."""
    empty = {n for n in own if earlier.get(n) and abs(own[n]) <= SHELL * abs(earlier[n])}
    if size in own and size in earlier:
        return empty if size in empty else set()
    return empty if len(empty) > 1 and empty == {n for n in own if earlier.get(n)} else set()


def _with_lines(
    row: Mapping[str, Any], end: date, lines: Mapping[str, float], added_up: Iterable[str]
) -> dict[str, Any]:
    """`row` dated `end` and holding `lines`, of which this reader `added_up` some."""
    data: dict[str, Any] = {"period_ending": end.isoformat(), **lines}
    if names := sorted(set(added_up) & lines.keys()):
        data[COMPUTED] = names
    return {**row, "period_ending": end.isoformat(), "data": json.dumps(data, sort_keys=True)}


def _complete(
    held: list[dict[str, Any]], end: date, row: Mapping[str, Any], per_share: Collection[str]
) -> int:
    """Add to one period's rows the lines `row` states and they do not, and say how many.

    They go in the row of the same source, or in one of their own. One row's per-share figures are
    stated for one day's share count (`share_basis`), so a row that has some takes none of another
    day's: Qorvo's 2014 earnings per share count its shares after a one-for-four consolidation,
    its predecessor's before it."""
    stated = _stated(held)
    more = {name: value for name, value in _stated([row]).items() if name not in stated}
    place = next((n for n, r in enumerate(held) if r["source_code"] == row["source_code"]), None)
    ours = {**row, "data": "{}", "share_basis": None} if place is None else held[place]
    if ours["share_basis"] not in (None, row["share_basis"]):
        more = {name: value for name, value in more.items() if name not in per_share}
    if not more:
        return 0
    added_up = [name for r in (ours, row) for name in json.loads(r["data"]).get(COMPUTED, ())]
    whole = _with_lines(ours, end, {**_stated([ours]), **more}, added_up)
    if more.keys() & set(per_share):
        whole["share_basis"] = row["share_basis"]
    if place is None:
        held.append(whole)
    else:
        held[place] = whole
    return len(more)


def with_earlier_rows(
    own: Normalised,
    chained: Normalised,
    earlier: Normalised,
    concepts: Iterable[Concept],
    *,
    before: date,
    calendar: Calendar,
) -> Normalised:
    """A successor's own statement rows, completed by its predecessor's before its succession.

    `own` is what the successor's facts give on its own calendar, exactly what it wrote before it
    had a predecessor: measured 2026-12-05, reading both companies' facts on one calendar retracted
    57 statements in six successors (`fiscal.preceded_by`). `chained` is every fact of the chain on
    the chained calendar, and `earlier` the predecessor's facts alone on it. Only periods that end
    before `before`, the successor's own succession, are touched.

    A PERIOD THE SUCCESSOR DOES NOT STATE is added, where `calendar` (the merged one written for the
    successor) holds a period to label it by. One within `SAME_PERIOD` is the same period, so one
    quarter is never served twice under two dates.

    A LINE THE SUCCESSOR DOES NOT STATE for a period it does is added too, where the two state one
    company's figures (`_one_company`). A new registration repeats a few lines of the years before
    it: Broadcom's first reports give 2016 little of a balance sheet but its cash, and until
    2027-01-02 that row hid the whole one filed under its former registration, at 43 of 52
    companies. Where the two state no line in common, the company's nearest period decides. Baker
    Hughes's two registrations are two companies until 2017, and nothing of one is put under the
    other.

    A SHELL'S EMPTY LINES GIVE WAY. Qorvo, Eaton and Paramount were registered months before the
    company moved in, and state assets of nothing for a quarter it was worth billions.
    """
    out = Normalised(rows=[], stats=Counter(own.stats))
    per_share = {c.metric_code for c in concepts if _per_share(c) is not None}
    mine, theirs = _by_end(own.rows), _by_end(earlier.rows)
    agreed: dict[tuple[_Kind, date], bool] = {}
    votes: dict[str, dict[date, list[bool]]] = {}
    shells: set[tuple[_Kind, date]] = set()
    for kind, periods in mine.items():
        size = SIZE.get(kind[1], "")
        for end, held in periods.items():
            other = _same_period(theirs.get(kind, ()), end) if end < before else None
            if other is None:
                continue
            ours, before_us = _stated(held), _stated(theirs[kind][other])
            if empty := _a_shell_s(ours, before_us, size):
                shells.add((kind, end))
                out.stats["chain_shells"] += 1
                # What this reader worked out of an empty line goes with it.
                periods[end] = [
                    _with_lines(row, end, {n: v for n, v in lines.items() if n not in gone}, ())
                    for row in held
                    for lines in [_stated([row])]
                    for gone in [empty | set(json.loads(row["data"]).get(COMPUTED, ()))]
                ]
                for row in theirs[kind][other]:
                    out.stats["chain_lines"] += _complete(periods[end], end, row, per_share)
                continue
            verdict = _one_company(ours, before_us, size)
            if verdict is not None:
                agreed[kind, end] = verdict
                votes.setdefault(kind[0], {}).setdefault(end, []).append(verdict)

    def one_company(kind: _Kind, end: date) -> bool:
        if (kind, end) in agreed:
            return agreed[kind, end]
        days = votes.get(kind[0], {})
        nearest = days[min(days, key=lambda day: abs(day - end))] if days else [False]
        return 2 * sum(nearest) >= len(nearest)

    added: list[dict[str, Any]] = []
    for row in chained.rows:
        end = date.fromisoformat(row["period_ending"])
        if end >= before:
            continue
        kind = (row["security_id"], row["statement"], row["period_type"])
        at = _same_period(mine.get(kind, ()), end)
        if at is None:
            if not fiscal.labels_a_row(calendar, end, row["period_type"]):
                out.stats["chain_row_off_calendar"] += 1
                continue
            added.append(row)
            out.stats["chain_rows"] += 1
        elif (kind, at) in shells or not _stated([row]).keys() - _stated(mine[kind][at]).keys():
            out.stats["chain_row_held_by_successor"] += 1
        elif one_company(kind, at):
            out.stats["chain_lines"] += _complete(mine[kind][at], at, row, per_share)
        else:
            out.stats["chain_row_of_another_company"] += 1
    out.rows = [row for periods in mine.values() for held in periods.values() for row in held]
    out.rows += added
    return out


def _rows(
    grouped: Mapping[tuple[str, PeriodType, date], Mapping[str, tuple[float, str | None]]],
    source: str,
    known_currencies: Collection[str],
    as_of: str,
    stats: Counter[str],
    added_up: Mapping[tuple[str, PeriodType, date], Sequence[str]] = MappingProxyType({}),
    basis: Mapping[tuple[str, PeriodType, date], date] = MappingProxyType({}),
) -> list[dict[str, Any]]:
    """One row per statement and period, labelled with its lines' most common currency.

    `added_up` names the lines this reader added up from parts the filer states, and the row says
    so under `computed`. `basis` is the day the row's per-share figures were stated."""
    rows: list[dict[str, Any]] = []
    for (statement, period_type, end), carried in sorted(grouped.items()):
        codes = Counter(code for _, code in carried.values() if code)
        currency: str | None = None
        if codes:
            if len(codes) > 1:
                stats["mixed_currency"] += 1
            chosen = sorted(codes.items(), key=lambda item: (-item[1], item[0]))[0][0]
            if chosen in known_currencies:
                currency = chosen
            else:
                stats["currency_withheld"] += 1
        data: dict[str, Any] = {"period_ending": end.isoformat()}
        for metric in sorted(carried):
            data[metric] = carried[metric][0]
        if names := added_up.get((statement, period_type, end)):
            data[COMPUTED] = sorted(names)
        stated = basis.get((statement, period_type, end))
        rows.append(
            {
                "statement": statement,
                "period_ending": end.isoformat(),
                "period_type": period_type,
                "currency": currency,
                "data": json.dumps(data, sort_keys=True),
                "source_code": source,
                "as_of": as_of,
                "share_basis": None if stated is None else stated.isoformat(),
            }
        )
    return rows


#: A canonical quarter's end -> (its year's start, the quarter before it ends on, or None for Q1).
YearStarts = Mapping[date, Sequence[tuple[date, date | None]]]


def _year_starts(calendar: Calendar) -> dict[date, list[tuple[date, date | None]]]:
    """For every canonical Q1-Q3 end: where its fiscal year starts, and the previous quarter's end.

    The year starts where its canonical Q1 starts. A year with no canonical Q1 has no year-to-date
    figure that can be split, so its quarters are absent here.
    """
    quarters: dict[tuple[int, int], dict[str, Period]] = {}
    for p in calendar.periods:
        if p.is_canonical and p.fiscal_period in ("Q1", "Q2", "Q3"):
            quarters.setdefault((p.regime, p.fiscal_year), {})[p.fiscal_period] = p
    out: dict[date, list[tuple[date, date | None]]] = {}
    for year in quarters.values():
        q1 = year.get("Q1")
        if q1 is None:
            continue
        previous: date | None = None
        for label in ("Q1", "Q2", "Q3"):
            quarter = year.get(label)
            if quarter is None:
                break
            out.setdefault(quarter.period_end, []).append((q1.period_start, previous))
            previous = quarter.period_end
    return out


def _is_year_to_date(fact: Fact, year_starts: YearStarts) -> bool:
    """A money duration from its fiscal year's start to a canonical Q1-Q3 end.

    Q1's own figure is one: three months, and the year to date. Per-share figures and share counts
    are not, because they do not add.
    """
    if fact.start is None or fact.currency is None or "/" in fact.unit:
        return False
    window = timedelta(days=START_DAYS)
    return any(abs(fact.start - start) <= window for start, _ in year_starts.get(fact.end, ()))


def _vintage(fact: Fact) -> tuple[date, str]:
    """When a figure was filed; within a day the accession breaks the tie, not the input order."""
    return (fact.filed or date.min, fact.accession or "")


def _rounding_unit(*values: float) -> float:
    """The largest power of ten up to a million that divides every value: what a filer rounds to."""
    for k in range(6, 0, -1):
        unit = 10.0**k
        if all(v == int(v) and int(v) % int(unit) == 0 for v in values):
            return unit
    return 1.0


def _computed_quarters(
    cumulative: Mapping[tuple[str, str, str, date], Sequence[Fact]],
    year_starts: YearStarts,
    rank: Mapping[tuple[str, str], Concept],
    best: Mapping[tuple[str, PeriodType, date], tuple[tuple[bool, int, date, str], Fact]],
    stats: Counter[str],
) -> dict[tuple[str, date], tuple[float, str | None]]:
    """Q2 = H1 - Q1 and Q3 = 9M - H1, where the filer states no three-month figure for the line.

    A LINE THIS READER PUT TOGETHER IS NOT STATED. The filer's own line comes first, worked out
    from its year to date: the note on share-based pay gives the quarter rounded, or 72.2m for 2.6m.

    The minuend and the subtrahend come from one concept: the highest-priority concept holding
    both, then the later filing of the minuend, then the concept name.

    AND FROM ONE VINTAGE. The minuend is the latest filing's figure; the subtrahend is the figure as
    it stood at that filing, the latest filed on or before it. Taking each term's latest filing
    pairs a restated term with one never restated: measured over 250 production filers, that put a
    2021 second quarter's net income at +7.0m against a restated -0.5m, Q1 from a 2023
    restatement less a half year from the original 2022 10-Q.
    """
    by_metric_end: dict[tuple[str, date], list[tuple[str, str]]] = {}
    for metric, taxonomy, concept, end in cumulative:
        by_metric_end.setdefault((metric, end), []).append((taxonomy, concept))
    out: dict[tuple[str, date], tuple[float, str | None]] = {}
    for (metric, end), held in sorted(by_metric_end.items()):
        previous_ends = {prev for _, prev in year_starts.get(end, ()) if prev is not None}
        candidates: list[tuple[tuple[int, date, str], float, str | None]] = []
        for prev in previous_ends:
            for taxonomy, concept in held:
                later = max(cumulative[(metric, taxonomy, concept, end)], key=_vintage)
                earlier_ones = [
                    f
                    for f in cumulative.get((metric, taxonomy, concept, prev), ())
                    if _vintage(f) <= _vintage(later)
                ]
                if not earlier_ones:
                    continue
                earlier = max(earlier_ones, key=_vintage)
                score = (rank[(taxonomy, concept)].priority, later.filed or date.min,
                         f"{taxonomy}:{concept}")  # fmt: skip
                candidates.append((score, later.value - earlier.value, later.currency))
        if not candidates:
            continue
        # Highest priority, then the later filing; then the SMALLER name, as the stated rule does.
        top = max(candidates, key=lambda c: c[0][:2])
        tied = [c for c in candidates if c[0][:2] == top[0][:2]]
        _, value, currency = min(tied, key=lambda c: c[0][2])
        stated = best.get((metric, "quarter", end))
        if stated is not None and (
            stated[1].taxonomy != COMPUTED
            or stated[0][1] >= top[0][0]
            or (stated[0][0] and not _same(stated[1].value, value))
        ):
            reported = stated[1].value
            unit = _rounding_unit(reported, value)
            if abs(value - reported) <= max(unit, abs(reported) * YTD_TOLERANCE):
                stats["ytd_agrees"] += 1
            else:
                stats["ytd_disagrees"] += 1
            continue
        stats["ytd_computed"] += 1
        out[(metric, end)] = (value, currency)
    return out
