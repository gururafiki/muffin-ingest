"""A company's yearly accounts, from the tagged reports of Japan, Korea and India.

DECIDED 2026-12-31 (the umbrella's docs/specs/2026-12-31-accounts-from-asian-reports.md). Outside
the SEC every company's accounts came from Yahoo, four or five years of them. The yearly reports the
business-lines lanes hold state the whole accounts: 14 years for a Japanese company (each report
restates five), 11 for a Korean one, 8 for an Indian one. Nothing is asked of a provider for them.

WHAT A REPORT STATES IS A LIST OF PLAIN FIGURES (`Figure`): a name, a period, an amount, and whether
it is the group's or the company's own. Each regulator writes them its own way, and the three
`figures_of_*` functions are all that knows how.

THE NAMES ARE DATA (`market.accounts_line`). A line is stated in one of several WAYS, best first:
one name, or several added up, as Japanese debt is loans plus bonds plus commercial paper. A way's
parts all come from one report, so a restated part is never added to an old one.

THE RULES, per company:
  * ONE BASIS A YEAR: the group's figures where any report states them for that year. The company's
    own are its accounts only before its first year as a group or after the last. In between, a year
    without the group's is a report we lack: Reliance's 2022 filing is not in India's list, and the
    parent's own figures would show it without Jio and Reliance Retail.
  * THE BEST WAY, THEN THE NEWEST REPORT, as for the SEC: a later report restates the year.
  * A COMPANY'S OWN YEARS SETTLE A NAME: a way Yahoo's figures confirm goes before one they refute.
  * A FIGURE PER SHARE is read from the year's own report or the next one, which restate it for a
    split. Japan's five-year table leaves the older years as they were, so from there it is read
    only where no split lies between the year's end and the report.
  * A SLIP IS NOT READ: a figure ten times off Yahoo's while the report's other lines agree, or a
    whole report off by one factor. VISL (India) typed rupees in crores.

YEARLY ONLY: the reports held are annual. PURE down to `accounts`; what follows it reads the control
tables and what the database holds of a company, and writes only when a filer was last read.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta
from statistics import median
from types import MappingProxyType
from typing import Any, Literal

from muffin_ingest.facets import segments

Unit = Literal["money", "per_share", "count"]

#: A year, in days. A 52/53-week year runs 363 to 371, and a first year may be a little short.
YEAR_DAYS = (330, 400)
#: Two amounts this close are one figure: a report rounds to the thousand, million or crore.
SAME = 0.005
#: A figure this many times off Yahoo's is a slip, not another definition of the line. Under ten,
#: because a decimal point in the wrong place makes it ten exactly.
SLIP = 8.0
#: A report whose size is this far from the company's nearest year, where Yahoo states neither.
JUMP = 50.0


@dataclass(frozen=True, slots=True)
class Figure:
    name: str
    #: None for a balance at a day.
    start: date | None
    end: date
    value: float
    unit: Unit
    currency: str | None
    #: The group's, or the company's own.
    consolidated: bool


@dataclass(frozen=True, slots=True)
class Report:
    accession: str
    filed: date
    figures: Sequence[Figure]


@dataclass(frozen=True)
class Way:
    """One way a regulator's reports state a line (`market.accounts_line`).

    It applies where a report states every name in `needs`, and, where `needs` is empty, at least
    one in `adds`. Its figure is the sum of both less `less`.
    """

    metric_code: str
    priority: int
    needs: tuple[str, ...] = ()
    adds: tuple[str, ...] = ()
    less: tuple[str, ...] = ()
    #: WHEN YAHOO'S FIGURES FOR THE COMPANY SAY IT IS NOT THE LINE, and Yahoo's are kept instead.
    #:   `any`   mostly another figure. A line put together from parts can lack one (Korean
    #:           depreciation without the leases'), and Yahoo's whole one is then better than ours;
    #:   `far`   mostly under half of Yahoo's or over twice: a Korean bank's gross income is not its
    #:           revenue. Nearer than that the filing's word stands (Indian revenue is Yahoo's plus
    #:           about 1% of "other operating income");
    #:   `never` the filing's own line whatever Yahoo shows: its selling and administrative costs
    #:           are a part of them.
    refuted_by: Literal["any", "far", "never"] = "far"

    @property
    def names(self) -> tuple[str, ...]:
        return (*self.needs, *self.adds, *self.less)


#: Yahoo's figures for a company: line -> year end -> (amount, currency).
Stated = Mapping[str, Mapping[date, tuple[float, str | None]]]


@dataclass
class Accounts:
    """`market.security_statement` rows, and what was decided on the way."""

    rows: list[dict[str, Any]] = field(default_factory=list)
    stats: Counter[str] = field(default_factory=Counter)


# --- what a report states -------------------------------------------------------------------------

_ELEMENT = re.compile(r"<[\w-]+:([\w.-]+)\b([^>]*)>([^<]*)</[\w-]+:\1>", re.A)
_CONTEXT_REF = re.compile(r'\bcontextRef="([^"]+)"', re.A)
_UNIT_REF = re.compile(r'\bunitRef="([^"]+)"', re.A)
_NUMBER = re.compile(r"-?\d+(\.\d+)?", re.A)
_UNIT = re.compile(r'<[\w-]*:?unit\b[^>]*\bid="([^"]+)"[^>]*>([\s\S]*?)</[\w-]*:?unit>', re.A)
_CURRENCY = re.compile(r"iso4217:([A-Z]{3})", re.A)
_CONTEXT = re.compile(
    r'<[\w-]*:?context\b[^>]*\bid="([^"]+)"[^>]*>([\s\S]*?)</[\w-]*:?context>', re.A
)

#: A report's context: (start, end or day, the group's or the company's own).
_Period = tuple[date | None, date, bool]


def _day(text: str | None) -> date | None:
    try:
        return date.fromisoformat((text or "").strip()[:10])
    except ValueError:
        return None


def _units(xml: str) -> dict[str, tuple[Unit, str | None]]:
    """What each unit counts. A unit of anything else (a percentage, an employee) is left out."""
    out: dict[str, tuple[Unit, str | None]] = {}
    for m in _UNIT.finditer(xml):
        body = m.group(2)
        money = _CURRENCY.search(body)
        shares = re.search(r":shares\b", body) is not None
        if money and shares:
            out[m.group(1)] = ("per_share", money.group(1))
        elif money and "divide" not in body:
            out[m.group(1)] = ("money", money.group(1))
        elif shares:
            out[m.group(1)] = ("count", None)
    return out


def _periods(xml: str, axis: str, own: str) -> dict[str, _Period]:
    """The contexts of plain figures: no dimension but `axis`, whose member `own` marks the
    company's own."""
    out: dict[str, _Period] = {}
    for m in _CONTEXT.finditer(xml):
        body = m.group(2)
        if "typedMember" in body:
            continue
        context = segments.parse_contexts(m.group(0))[m.group(1)]
        dims = {a.split(":")[-1]: v.split(":")[-1] for a, v in context.dims.items()}
        member = dims.pop(axis, None)
        if dims:
            continue
        end = _day(context.end or context.instant)
        if end is not None:
            out[m.group(1)] = (_day(context.start), end, member != own)
    return out


def _figures(
    xml: str, periods: Mapping[str, _Period], names: Collection[str], *, zero_is_stated: bool = True
) -> list[Figure]:
    """Every figure under one of `names` in one of `periods`."""
    units = _units(xml)
    out: list[Figure] = []
    for m in _ELEMENT.finditer(xml):
        name, attributes, text = m.group(1), m.group(2), m.group(3).strip()
        if name not in names or not _NUMBER.fullmatch(text):
            continue
        context, unit = _CONTEXT_REF.search(attributes), _UNIT_REF.search(attributes)
        if context is None or unit is None:
            continue
        period, counted = periods.get(context.group(1)), units.get(unit.group(1))
        value = float(text)
        if period is None or counted is None or (value == 0 and not zero_is_stated):
            continue
        out.append(Figure(name, period[0], period[1], value, *counted, period[2]))
    return out


def figures_of_edinet(xml: str, names: Collection[str]) -> list[Figure]:
    """Japan: the group's figures carry no dimension, the company's own `NonConsolidatedMember`."""
    periods = _periods(xml, "ConsolidatedOrNonConsolidatedAxis", "NonConsolidatedMember")
    return _figures(xml, periods, names)


def figures_of_dart(xml: str, names: Collection[str]) -> list[Figure]:
    """Korea: every figure says which it is."""
    periods = _periods(xml, "ConsolidatedAndSeparateFinancialStatementsAxis", "SeparateMember")
    return _figures(xml, periods, names)


_REPORTING = {
    side: re.compile(
        rf"<[\w-]+:DateOf{side}OfReportingPeriod\b[^>]*\bcontextRef=\"(\w+)\"[^>]*>([^<]+)<", re.A
    )
    for side in ("Start", "End")
}
#: The lines of the cash-flow statement, by the start of their names.
_OF_CASH_FLOW = re.compile(
    r"(CashFlows|Purchase|AdjustmentsFor|DividendsPaid|PaymentsTo|CashAndCashEquivalentsCashFlow)"
)
_NATURE = re.compile(r"<[\w-]+:NatureOfReportStandaloneConsolidated\b[^>]*>([^<]+)<", re.A)


def figures_of_nse(xml: str, names: Collection[str]) -> list[Figure]:
    """India: the periods are read from the figures `DateOf…OfReportingPeriod`, never the contexts.

    Half the files (every one before 2023) refer to `OneD`, the last quarter, and `FourD`, the year,
    without defining either, and the newer ones define `FourD` with the quarter's start. THE FORM
    FILLS A BOX NOBODY FILLED WITH 0.00, so a zero states nothing. Each file is one statement, the
    group's or the company's own.

    THE CASH FLOWS OF 2020 AND 2021 STAND UNDER THE LAST QUARTER AND ARE THE YEAR'S: their
    depreciation is the year's in 808 files of 872, and no file since states them for a quarter.
    """
    nature = _NATURE.search(xml)
    consolidated = nature is not None and nature.group(1).strip().lower() == "consolidated"
    starts, ends = (
        {m.group(1): _day(m.group(2)) for m in _REPORTING[side].finditer(xml)}
        for side in ("Start", "End")
    )
    periods: dict[str, _Period] = {}
    for context, end in ends.items():
        if end is not None and starts.get(context) is not None:
            periods[context] = (starts[context], end, consolidated)
    # The balance sheet is the last quarter's end, which is the year's.
    last = ends.get("OneD") or ends.get("FourD")
    if last is not None:
        periods["OneI"] = (None, last, consolidated)
    out = _figures(xml, periods, names, zero_is_stated=False)
    year = periods.get("FourD")
    if year is None:
        return out
    of_the_year = {f.name for f in out if f.start == year[0]}
    return [
        replace(f, start=year[0])
        if f.start not in (None, year[0])
        and f.name not in of_the_year
        and _OF_CASH_FLOW.match(f.name)
        else f
        for f in out
    ]


# --- a company's years ----------------------------------------------------------------------------


def _is_year(figure: Figure) -> bool:
    if figure.start is None:
        return False
    return YEAR_DAYS[0] <= (figure.end - figure.start).days <= YEAR_DAYS[1]


def _same(a: float, b: float) -> bool:
    return abs(a - b) <= SAME * max(abs(a), abs(b))


@dataclass(frozen=True, slots=True)
class _Found:
    """A line's figure for a year, as one way of stating it on one report."""

    way: Way
    report: Report
    value: float
    unit: Unit
    currency: str | None


#: (year end, the group's) -> name -> figure, of one report.
_Page = Mapping[tuple[date, bool], Mapping[str, Figure]]


def _page(report: Report, ends: Collection[date]) -> _Page:
    """A report's figures by year: a year's flows, and the balances of the day it ended."""
    out: dict[tuple[date, bool], dict[str, Figure]] = {}
    for f in report.figures:
        if f.end not in ends or not (f.start is None or _is_year(f)):
            continue
        # The first stated stands: a name twice under one period is the same figure twice.
        out.setdefault((f.end, f.consolidated), {}).setdefault(f.name, f)
    return out


def _worked_out(way: Way, stated: Mapping[str, Figure], report: Report) -> _Found | None:
    needs = [stated[n] for n in way.needs if n in stated]
    adds = [stated[n] for n in way.adds if n in stated]
    if len(needs) < len(way.needs) or not (needs or adds):
        return None
    parts = [*needs, *adds]
    less = [stated[n] for n in way.less if n in stated]
    if len({(f.unit, f.currency) for f in (*parts, *less)}) > 1:
        return None
    value = sum(f.value for f in parts) - sum(f.value for f in less)
    return _Found(way, report, value, parts[0].unit, parts[0].currency)


def _of_yahoo(yahoo: Stated, metric: str, end: date, currency: str | None) -> float | None:
    """Yahoo's figure for the year, in the same currency. It dates a year by its month's end."""
    near = [
        (abs((day - end).days), amount)
        for day, (amount, stated_in) in yahoo.get(metric, {}).items()
        if abs((day - end).days) <= 20 and amount and (currency is None or stated_in == currency)
    ]
    return min(near)[1] if near else None


def _verdict(way: Way, found: Iterable[tuple[date, _Found]], yahoo: Stated) -> int | None:
    """What Yahoo's years say of a way for this company: 1 where they mostly confirm it, -1 where
    they mostly do not, 0 where they do not say, and None where it is not to be read at all."""
    pairs = [
        (abs(f.value), abs(theirs))
        for end, f in found
        if (theirs := _of_yahoo(yahoo, way.metric_code, end, f.currency)) is not None
        # A split since the report makes a figure per share another number, and no other line.
        and f.unit == "money"
    ]
    agree = 2 * sum(_same(a, b) for a, b in pairs) - len(pairs)
    if agree >= 0:
        return int(agree > 0)
    far = not 0.5 <= median(a / b for a, b in pairs) <= 2
    return None if way.refuted_by == "any" or (way.refuted_by == "far" and far) else -1


def _mis_scaled(found: Sequence[tuple[date, _Found]], yahoo: Stated) -> set[tuple[str, date]]:
    """The reports whose lines for a year are, together, a factor off Yahoo's."""
    ratios: dict[tuple[str, date], list[float]] = {}
    for end, f in found:
        theirs = _of_yahoo(yahoo, f.way.metric_code, end, f.currency) if f.unit == "money" else None
        if theirs and f.value:
            ratios.setdefault((f.report.accession, end), []).append(abs(f.value / theirs))
    return {key for key, r in ratios.items() if len(r) >= 3 and not 1 / SLIP <= median(r) <= SLIP}


def accounts(
    reports: Sequence[Report],
    ways: Sequence[Way],
    statements: Mapping[str, str],
    *,
    source: str,
    security_ids: Sequence[str],
    known_currencies: Collection[str],
    as_of: str,
    yahoo: Stated = MappingProxyType({}),
    splits: Sequence[date] = (),
    group_years: Collection[int] = (),
) -> Accounts:
    """The company's yearly statements, for every security it has.

    `statements` maps a line to its statement (`metric_source_field`), `splits` holds the days its
    shares were split or merged, and `group_years` the years it is known to have reported as a
    group, whether or not that report is held.
    """
    out = Accounts()
    stats = out.stats
    stats["reports"] = len(reports)
    newest = sorted(reports, key=lambda r: (r.filed, r.accession), reverse=True)
    ends = {f.end for r in newest for f in r.figures if _is_year(f)}
    pages = [(r, _page(r, ends)) for r in newest]
    # ONE BASIS A YEAR.
    group = {end for _, page in pages for (end, consolidated) in page if consolidated}
    lacking = {
        end
        for end in ends - group
        if end.year in group_years or (group and min(group) < end < max(group))
    }
    stats["years_lacking_the_group"] = len(lacking)
    ends -= lacking

    by_way: dict[Way, list[tuple[date, _Found]]] = {}
    for way in ways:
        for report, page in pages:
            for end in ends:
                stated = page.get((end, end in group))
                hit = _worked_out(way, stated, report) if stated else None
                if hit is not None:
                    by_way.setdefault(way, []).append((end, hit))
    refused = _mis_scaled([x for found in by_way.values() for x in found], yahoo)
    stats["reports_off_by_a_factor"] = len(refused)

    chosen: dict[date, dict[str, _Found]] = {}
    for metric in {w.metric_code for w in by_way}:
        verdicts = {
            w: said
            for w in by_way
            if w.metric_code == metric and (said := _verdict(w, by_way[w], yahoo)) is not None
        }
        order = sorted(verdicts, key=lambda w: (verdicts[w], w.priority), reverse=True)
        stats["line_refuted"] += not order
        for end in ends:
            for way in order:
                held = [
                    f
                    for e, f in by_way[way]
                    if e == end and (f.report.accession, end) not in refused
                ]
                best = _best(held, end, splits, stats)
                if best is not None:
                    chosen.setdefault(end, {})[metric] = best
                    break
    _drop_slips(chosen, yahoo, stats)
    _drop_jumps(chosen, yahoo, stats)
    out.rows = _rows(chosen, statements, source, security_ids, known_currencies, as_of, stats)
    for end, held_lines in chosen.items():
        for metric, f in held_lines.items():
            theirs = _of_yahoo(yahoo, metric, end, f.currency)
            if theirs is not None:
                stats[
                    f"yahoo_{'same' if _same(abs(f.value), abs(theirs)) else 'other'}:{metric}"
                ] += 1
    return out


def _best(
    held: Sequence[_Found], end: date, splits: Sequence[date], stats: Counter[str]
) -> _Found | None:
    """The newest report's figure; for one per share, the newest that is on a known basis."""
    if not held or held[0].unit != "per_share":
        return held[0] if held else None
    # The year's own report comes within the year after it, the next one within two.
    near = [f for f in held if (f.report.filed - end) <= timedelta(days=2 * 365)]
    if near:
        return near[0]
    unsplit = [f for f in held if not any(end < day <= f.report.filed for day in splits)]
    if not unsplit:
        stats["per_share_before_a_split"] += 1
    return unsplit[0] if unsplit else None


def _drop_slips(
    chosen: Mapping[date, dict[str, _Found]], yahoo: Stated, stats: Counter[str]
) -> None:
    """A line many times off Yahoo's in a year whose other lines agree is a slip. So is a profit a
    share in a year of loss: India Cements stated 153 for its loss of 4.64."""
    for end, held in chosen.items():
        profit = held.get("net_income")
        for metric in ("eps_basic", "eps_diluted"):
            if profit and metric in held and profit.value * held[metric].value < 0:
                del held[metric]
                stats["slip_not_read"] += 1
        off: list[str] = []
        agree = 0
        for metric, f in held.items():
            theirs = _of_yahoo(yahoo, metric, end, f.currency) if f.unit == "money" else None
            if theirs is None:
                continue
            agree += _same(abs(f.value), abs(theirs))
            # A SMALL FIGURE IS EASILY TEN TIMES ANOTHER: a debt of nearly nothing, an odd buyback.
            size = max(abs(x.value) for x in held.values())
            if f.value and max(abs(f.value), abs(theirs)) > size / 1000:
                ratio = abs(f.value / theirs)
                if not 1 / SLIP <= ratio <= SLIP:
                    off.append(metric)
        if agree >= 2:
            for metric in off:
                del held[metric]
                stats["slip_not_read"] += 1


def _drop_jumps(chosen: dict[date, dict[str, _Found]], yahoo: Stated, stats: Counter[str]) -> None:
    """A year Yahoo does not cover, whose size is fifty times the nearest year's or a fiftieth."""

    def size(end: date) -> float | None:
        held = chosen[end].get("total_assets") or chosen[end].get("total_equity")
        return abs(held.value) if held and held.value else None

    covered = [
        e
        for e in chosen
        if any(e == d or abs((d - e).days) <= 20 for d in yahoo.get("total_assets", {}))
    ]
    sound = covered or sorted(chosen)[-1:]
    for end in sorted(set(chosen) - set(sound), reverse=True):
        mine = size(end)
        near = min(sound, key=lambda e: abs((e - end).days))
        other = size(near)
        if mine and other and not 1 / JUMP <= mine / other <= JUMP:
            del chosen[end]
            stats["year_off_by_a_factor"] += 1
        else:
            sound = [*sound, end]


def _rows(
    chosen: Mapping[date, Mapping[str, _Found]],
    statements: Mapping[str, str],
    source: str,
    security_ids: Sequence[str],
    known_currencies: Collection[str],
    as_of: str,
    stats: Counter[str],
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    stats["years"] = len(chosen)
    for end in sorted(chosen):
        by_statement: dict[str, dict[str, _Found]] = {}
        for metric, f in chosen[end].items():
            if metric in statements:
                by_statement.setdefault(statements[metric], {})[metric] = f
        for statement, held in sorted(by_statement.items()):
            codes = Counter(f.currency for f in held.values() if f.currency)
            currency = codes.most_common(1)[0][0] if codes else None
            if len(codes) > 1:
                stats["mixed_currency"] += 1
            data: dict[str, Any] = {"period_ending": end.isoformat()}
            data.update({m: held[m].value for m in sorted(held)})
            basis = [f.report.filed for f in held.values() if f.unit == "per_share"]
            rows.extend(
                {
                    "security_id": sid,
                    "statement": statement,
                    "period_ending": end.isoformat(),
                    "period_type": "annual",
                    "currency": currency if currency in known_currencies else None,
                    "data": json.dumps(data, sort_keys=True),
                    "source_code": source,
                    "as_of": as_of,
                    "share_basis": max(basis).isoformat() if basis else None,
                }
                for sid in security_ids
            )
    return rows


# --- the control tables, and what the database holds of a company ---------------------------------

WAYS = """
select metric_code, priority, needs, adds, less, refuted_by from market.accounts_line
 where source_code = %s order by metric_code, priority desc
"""
STATEMENTS = "select metric_code, statement from market.metric_source_field where source_code = %s"
VERSION = "select version from market.accounts_reader where source_code = %s"
#: When each filer's accounts were last read, and by which version, per security it has.
FILERS = """
select filer_id, security_id::text, accounts_version, accounts_read_at
  from market.security_filer where source_code = %s and filer_id = any(%s)
 order by 1, 2
"""
MARK_READ = """
update market.security_filer set accounts_version = %s, accounts_read_at = %s
 where source_code = %s and filer_id = %s
"""
#: NSE'S INTEGRATED LIST DATES NO FILING (199 of 8,033, 2026-12-31, most of them a company's newest
#: year). India allows sixty days after the year's end, so that is the day taken.
FILED = """
select accession_number, min(coalesce(filing_date, report_date + 60)) from market.security_filing
 where source_code = %s and security_id = any(%s::uuid[])
   and coalesce(filing_date, report_date) is not null
 group by 1
"""
#: Yahoo's yearly figures in the signs this source states them in (an outflow is a payment to one
#: regulator and a negative figure to another).
YAHOO = """
select f.metric_code, st.period_ending, (st.data ->> f.field)::numeric * f.sign * own.sign,
       st.currency
  from market.security_statement st
  join market.metric_source_field f
    on f.source_code = st.source_code and f.statement = st.statement
  join market.metric_source_field own
    on own.source_code = %s and own.metric_code = f.metric_code
 where st.security_id = any(%s::uuid[]) and st.source_code = 'yfinance'
   and st.period_type = 'annual' and jsonb_typeof(st.data -> f.field) = 'number'
 order by st.security_id
"""
SPLITS = """
select distinct a.ex_date from market.security_corporate_action a
 where a.security_id = any(%s::uuid[]) and a.kind = 'split' and market.is_share_split(a.value)
"""


@dataclass(frozen=True)
class Filer:
    security_ids: tuple[str, ...]
    #: The oldest reading of its securities', so a security added since is read too.
    version: int | None
    read_at: datetime | None

    def is_due(self, version: int, newest_fetch: datetime | None) -> bool:
        """Whether a report came since the last reading, or the reader has changed."""
        if self.version is None or self.read_at is None or self.version < version:
            return True
        return newest_fetch is not None and newest_fetch > self.read_at


def ways(conn: Any, source: str) -> list[Way]:
    """Every way the regulator's reports state a line."""
    with conn.cursor() as cur:
        cur.execute(WAYS, (source,))
        return [
            Way(str(m), int(p), tuple(n), tuple(a), tuple(x), judged)
            for m, p, n, a, x, judged in cur.fetchall()
        ]


def statements(conn: Any, source: str) -> dict[str, str]:
    """Each line this source writes, with its statement."""
    with conn.cursor() as cur:
        cur.execute(STATEMENTS, (source,))
        return {str(m): str(s) for m, s in cur.fetchall()}


def version(conn: Any, source: str) -> int:
    with conn.cursor() as cur:
        cur.execute(VERSION, (source,))
        row = cur.fetchone()
    if row is None:
        raise ValueError(f"no accounts reader version for {source}")
    return int(row[0])


def filers(conn: Any, source: str, keys: Sequence[str]) -> dict[str, Filer]:
    held: dict[str, list[tuple[str, int | None, datetime | None]]] = {}
    with conn.cursor() as cur:
        cur.execute(FILERS, (source, list(keys)))
        for filer, sid, read_by, read_at in cur.fetchall():
            held.setdefault(str(filer), []).append((str(sid), read_by, read_at))
    out: dict[str, Filer] = {}
    for filer, rows in held.items():
        unread = any(v is None or at is None for _, v, at in rows)
        out[filer] = Filer(
            tuple(sid for sid, _, _ in rows),
            None if unread else min(v for _, v, _ in rows if v is not None),
            None if unread else min(at for _, _, at in rows if at is not None),
        )
    return out


def filed_on(conn: Any, source: str, security_ids: Sequence[str]) -> dict[str, date]:
    """The day each of the company's catalogued reports was filed. One the catalogue dropped (a
    withdrawn report) is absent, and is not read."""
    with conn.cursor() as cur:
        cur.execute(FILED, (source, list(security_ids)))
        return {str(accession): day for accession, day in cur.fetchall()}


def yahoo_stated(conn: Any, source: str, security_ids: Sequence[str]) -> Stated:
    out: dict[str, dict[date, tuple[float, str | None]]] = {}
    with conn.cursor() as cur:
        cur.execute(YAHOO, (source, list(security_ids)))
        for metric, end, value, currency in cur.fetchall():
            out.setdefault(str(metric), {}).setdefault(end, (float(value), currency))
    return out


def split_days(conn: Any, security_ids: Sequence[str]) -> list[date]:
    with conn.cursor() as cur:
        cur.execute(SPLITS, (list(security_ids),))
        return [day for (day,) in cur.fetchall()]


UNREAD = """
select f.source_code, count(distinct f.filer_id)
  from market.security_filer f
  join lateral (select max(g.filing_date) as filed from market.security_filing g
                 where g.security_id = f.security_id and g.source_code = f.source_code
                   and g.segments_parsed_at is not null
                   and g.filing_date < current_date - %s) newest on newest.filed is not null
 where f.source_code in (select source_code from market.accounts_reader)
   and (f.accounts_read_at is null or f.accounts_read_at::date < newest.filed)
 group by 1
"""
#: The last week's readings beside Yahoo's figures for the same company, line and year.
AGREEMENT = """
select st.source_code, own.metric_code,
       count(*) filter (where abs(abs((st.data ->> own.field)::numeric)
                                  - abs((y.data ->> f.field)::numeric))
                              <= 0.005 * abs((y.data ->> f.field)::numeric)),
       count(*)
  from market.security_statement st
  join market.metric_source_field own
    on own.source_code = st.source_code and own.statement = st.statement
   and own.metric_code in ('total_assets', 'net_income', 'operating_cash_flow')
  join market.metric_source_field f
    on f.source_code = 'yfinance' and f.metric_code = own.metric_code
  join market.security_statement y
    on y.security_id = st.security_id and y.source_code = 'yfinance' and y.statement = f.statement
   and y.period_type = 'annual' and y.currency = st.currency
   and y.period_ending between st.period_ending - 20 and st.period_ending + 20
 where st.source_code in (select source_code from market.accounts_reader)
   and st.as_of > now() - interval '7 days'
   and jsonb_typeof(st.data -> own.field) = 'number' and jsonb_typeof(y.data -> f.field) = 'number'
 group by 1, 2 order by 1, 2
"""


def unread(conn: Any, days: int) -> dict[str, int]:
    """Per regulator, the filers with a report filed over `days` ago whose accounts were last read
    before it."""
    with conn.cursor() as cur:
        cur.execute(UNREAD, (days,))
        return {str(source): int(n) for source, n in cur.fetchall()}


def agreement(conn: Any) -> dict[tuple[str, str], tuple[int, int]]:
    """Per regulator and core line, how many of the week's figures equal Yahoo's, of how many."""
    with conn.cursor() as cur:
        cur.execute(AGREEMENT)
        return {(str(s), str(m)): (int(same), int(of)) for s, m, same, of in cur.fetchall()}
