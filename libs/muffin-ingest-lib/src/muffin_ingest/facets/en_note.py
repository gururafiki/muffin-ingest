"""An English annual report's segment note, read from its PDF (Hong Kong's HKEXnews reports first).

NOTHING HERE IS TAGGED. Europe's and Japan's readers place a split where it adds up to a figure the
filing tags; an HKEXnews report is a PDF, so the figure comes from the same document's audited
statement instead: the income statement prints the group's revenue for both years, and the note's
segments have to add up to it. The statement and the note are set apart by a hundred pages and were
typed separately, so agreement is evidence.

What this module does, in order:
  1. page texts find the audited income statement, the fiscal year end and the note's pages
     (only those are itemised, ~0.2 s of a report);
  2. the statement's revenue (or a bank's total income) for both years becomes `Anchor`s, in the
     unit printed over its columns;
  3. `pdf_tables` rebuilds each note page's tables from its words. What names no column is taken
     off first: Chinese beside an English label, the running header, the unit and the period;
  4. a table of several years under each name becomes one a year, and lists stacked in one table are
     cut apart (`pdf_tables.by_year`, `by_section`);
  5. `segment_note.read_note` reads them with the regulator's vocabulary, as it reads a European
     report. A table that does not reach the statement's figure is read against the total it
     prints itself (`printed_totals`): Hisense's segments state the revenue of its main business,
     83.3 of 87.9 billion.
"""

from __future__ import annotations

import calendar
import re
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Sequence
from dataclasses import dataclass, field, replace
from itertools import pairwise

from muffin_ingest.facets import pdf_tables as pt
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.facets.segments import SegmentFact

# ── Text ───────────────────────────────────────────────────────────────────────────────────────

_FIGURE = re.compile(r"\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+\.\d+")
_MONTHS = {name.lower(): n for n, name in enumerate(calendar.month_name) if name}
_MONTH = "|".join(_MONTHS)
#: `31 December 2025`, `December 31, 2025`.
_DATE = re.compile(
    rf"(?i)\b(?:(\d{{1,2}})(?:st|nd|rd|th)?\s+({_MONTH}),?\s+((?:19|20)\d\d)"
    rf"|({_MONTH})\s+(\d{{1,2}})(?:st|nd|rd|th)?,?\s+((?:19|20)\d\d))\b"
)


_AND_YEAR = re.compile(r"(?i)(?:,\s*(?:(?:and|&)\s+)?|\s+(?:and|&)\s+)((?:19|20)\d\d)\b")


def english(text: str) -> str:
    """The text without its Chinese, spaces collapsed."""
    return re.sub(r"[ \t\u00a0\u3000]+", " ", pt.CJK.sub(" ", text)).strip()


def _day(year: int, month: int, day: int) -> tuple[int, int, int]:
    """That day, or the month's last: `29 February 2024 and 2025` (Topsports)."""
    return year, month, min(day, calendar.monthrange(year, month)[1])


def dates(text: str) -> list[tuple[int, int, int]]:
    """Every (year, month, day) the text writes out."""
    out = []
    for m in _DATE.finditer(text):
        day, month, year = (
            (m.group(1), m.group(2), m.group(3))
            if m.group(1)
            else (m.group(5), m.group(4), m.group(6))
        )
        out.append(_day(int(year), _MONTHS[month.lower()], int(day)))
        # `DECEMBER 31, 2024 AND 2025`: the same day of each (KE Holdings).
        end = m.end()
        while more := _AND_YEAR.match(text, end):
            out.append(_day(int(more.group(1)), _MONTHS[month.lower()], int(day)))
            end = more.end()
    return out


#: `For the year ended 31 March 2016`, `Year ended 31 December HK$'000`: the day and the years after
#: it, older first where the statement is (`31 December 2018 2019`).
_ENDED = re.compile(
    rf"(?i)\bend(?:ed|ing)\s+(?:on\s+)?(?:(\d{{1,2}})(?:st|nd|rd|th)?\s+({_MONTH})"
    rf"|({_MONTH})\s+(\d{{1,2}})(?:st|nd|rd|th)?)\b"
    r"((?:(?:\s*,\s*(?:and\s+)?|\s+(?:and\s+|&\s+)?)(?:19|20)\d\d\b)*)"
)


def _ended(text: str) -> tuple[list[tuple[int, int, int]], set[tuple[int, int]]]:
    """The dates a period is said to have ended on, and the (month, day) of those whose year is
    printed elsewhere."""
    whole: list[tuple[int, int, int]] = []
    bare: set[tuple[int, int]] = set()
    for m in _ENDED.finditer(text):
        month = _MONTHS[(m.group(2) or m.group(3)).lower()]
        day = int(m.group(1) or m.group(4))
        years = [int(y) for y in re.findall(r"\d{4}", m.group(5))]
        if not years:
            bare.add((month, day))
        for k, year in enumerate(years):
            if k and abs(year - years[k - 1]) != 1:
                break
            whole.append(_day(year, month, day))
    return whole, bare


# ── Units ──────────────────────────────────────────────────────────────────────────────────────

_CURRENCY = {
    "HK$": "HKD", "HKD": "HKD", "RMB": "CNY", "CNY": "CNY", "RENMINBI": "CNY", "US$": "USD",
    "USD": "USD", "S$": "SGD", "SGD": "SGD", "A$": "AUD", "EUR": "EUR", "€": "EUR", "GBP": "GBP",
    "£": "GBP", "JPY": "JPY", "MOP": "MOP", "CAD": "CAD", "C$": "CAD", "HONG KONG DOLLARS": "HKD",
    "UNITED STATES DOLLARS": "USD", "US DOLLARS": "USD", "$": None,
    # `(All amounts in Hong Kong dollar thousands unless otherwise stated)`: said once over the
    # statement, with nothing over its columns (Xinyi Glass FY2007-FY2019).
    "HONG KONG DOLLAR": "HKD", "UNITED STATES DOLLAR": "USD", "US DOLLAR": "USD",
}  # fmt: skip
_MONEY = "|".join(re.escape(c) for c in sorted(_CURRENCY, key=len, reverse=True))
#: Dah Sing sets a modifier letter (`HK$\u02bc000`), and the prime is another apostrophe.
_TICK = r"['\u2019\u2018`\u00b4\u02bc\u2032]?"
_THOUSAND = rf"{_TICK}\s*000s?\b|{_TICK}\s*thousands?\b|\s+in\s+thousands?\b"
_MILLION = rf"{_TICK}\s*(?:millions?|mn|m|mil)\b\.?|\s+in\s+millions?\b"
#: `RMB'000`, `HK$ Million`, `US$m`, `(RMB in millions)`, `$M`; and a bare currency over
#: a column of full amounts (`RMB`, `Unit: RMB`).
#: `RMB Yuan thousands` (Guangzhou R&F) says the currency twice.
_UNIT = re.compile(
    rf"(?i)(?<![A-Za-z$])({_MONEY})(?:\s+yuan\b)?\s*(?:({_THOUSAND})|({_MILLION}))?(?![A-Za-z])"
)


_SPELT = {
    "hong kong dollar": "HKD",
    "renminbi": "CNY",
    "united states dollar": "USD",
    "us dollar": "USD",
    "euro": "EUR",
}


@dataclass(frozen=True, slots=True)
class Unit:
    currency: str | None
    scale: float


def unit_in(text: str) -> Unit | None:
    """The unit most of the text's columns print, or None. A bare currency counts as full amounts
    only when nothing states a multiple: prose is full of `HK$` beside figures."""
    stated: Counter[Unit] = Counter()
    bare: Counter[Unit] = Counter()
    for m in _UNIT.finditer(text):
        currency = _CURRENCY[m.group(1).upper()]
        if m.group(2):
            stated[Unit(currency, 1e3)] += 1
        elif m.group(3):
            stated[Unit(currency, 1e6)] += 1
        else:
            bare[Unit(currency, 1.0)] += 1
    if stated:
        return stated.most_common(1)[0][0]
    # `(amounts in thousands of Euro)` (Prada).
    if of := re.search(rf"(?i)\b(thousand|million)s?\s+of\s+({'|'.join(_SPELT)})", text):
        return Unit(_SPELT[of.group(2).lower()], {"t": 1e3, "m": 1e6}[of.group(1)[0].lower()])
    if not bare:
        return None
    unit = bare.most_common(1)[0][0]
    # `(in thousands, except per share data)` over columns headed `HK$` (Wynn Macau).
    said = re.search(r"(?i)\(?(?:expressed\s+|amounts\s+)?in\s+(thousand|million)s?\b", text)
    return Unit(unit.currency, {"t": 1e3, "m": 1e6}[said.group(1)[0].lower()]) if said else unit


# ── Pages ──────────────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class Report:
    """A PDF as the reader sees it: every page's text, and a page's lines when asked."""

    texts: list[str]
    columns_of: Callable[[int], list[list[pt.Line]]]
    #: Lines printed at the head or foot of many pages, digits blanked.
    running: frozenset[str] = frozenset()
    #: The report's own sections, listed at the head of most pages.
    tabs: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        texts = _forwards(self.texts)
        self.texts = ["\n".join(english(ln) for ln in t.splitlines()) for t in texts]
        self.running = _running(self.texts)
        heads = Counter(
            shape for t in self.texts for shape in {_shape(ln) for ln in t.splitlines()[:12]}
        )
        most = max(10.0, 0.4 * len(self.texts))
        self.tabs = frozenset(s for s, n in heads.items() if s and n > most)

    def without_tabs(self, index: int) -> str:
        """The page's text without the report's list of its own sections, printed over every page
        (`Management Discussion and Analysis | Directors' Report | Financial Summary`): it names
        every page a summary. `Notes to the Financial Statements` over half the report does say
        what its pages are, and stays."""
        return "\n".join(
            ln for ln in self.texts[index].splitlines()
            if _shape(ln) not in self.tabs or re.search(r"(?i)notes\s+to\s+the", ln)
        )  # fmt: skip

    def blocks(self, index: int) -> list[pt.Block]:
        """The page's paragraphs and grids, without its running header and footer."""
        out: list[pt.Block] = []
        for lines in self.columns_of(index):
            edge = {*range(6), *range(len(lines) - 3, len(lines))}
            out.extend(pt.page_blocks([
                ln for n, ln in enumerate(lines)
                if not (n in edge and (
                    _shape(ln.text) in self.running or re.fullmatch(r"\W*\d{1,3}\W*", ln.text)
                ))
            ]))  # fmt: skip
        return [b for b in out if isinstance(b, str) or not _of_equity(b)]


#: A part of a company's equity, in English and Portuguese.
_EQUITY = re.compile(
    r"(?i)\breserves?\b|\bretained\s+(?:profits?|earnings)|\bshare\s+(?:capital|premium)"
    r"|\baccumulated\s+loss|\breservas?\s+(?:de\s+(?:capital|lucro)|legal)|\bcapital\s+social\b"
    r"|\blucros\s+(?:ou\s+preju[íi]zos\s+)?acumulados"
)


def _of_equity(grid: pt.Grid) -> bool:
    """A statement of changes in equity: MTR's total comprehensive income of 2010, by share capital,
    reserves and retained profits, came within half a percent of a revenue its note prints."""
    return sum(1 for name in grid.names if _EQUITY.search(name)) >= 2


def _forwards(texts: list[str]) -> list[str]:
    """The pages' text, each line turned round where the report's reads right to left: pdfium hands
    out some PDFs' words last first (`2025 December 31 ended year the For`, China Conch Venture)."""
    whole = "\n".join(texts).lower()
    if whole.count(" the of ") <= whole.count(" of the "):
        return texts
    return ["\n".join(" ".join(reversed(ln.split())) for ln in t.splitlines()) for t in texts]


def _shape(line: str) -> str:
    """A line with its page numbers blanked and its years kept: `For the year ended 31 December
    2025` heads every page, and the same line of 2024 only the page holding last year's table."""
    text = re.sub(r"\s+", " ", line).strip().lower()
    return re.sub(r"\b(?!(?:19|20)\d\d\b)\d+", "#", text)


_OVER_COLUMNS = re.compile(r"['\u2019\u2018]#|\b(?:million|thousand|rmb|hk\$|us\$|usd|note)")


def _running(texts: Sequence[str]) -> frozenset[str]:
    """RUNNING HEADERS: a line among the first or last few of many pages. `Notes to the
    Consolidated Financial Statements`, `For the year ended 31 December 2025` and the company's
    name are printed over the note's tables, and read as part of the first column's name."""
    seen: Counter[str] = Counter()
    for text in texts:
        lines = [ln for ln in (_shape(x) for x in text.splitlines()) if ln]
        # A unit or a period over the columns repeats too, and says what the figures are.
        seen.update({ln for ln in lines[:5] + lines[-3:] if not _OVER_COLUMNS.search(ln)})
    # A segment table heading four pages running has the same names over it: not a running header.
    least = max(5, len(texts) // 12)
    return frozenset(
        ln for ln, n in seen.items() if n >= least and not re.fullmatch(r"[\d#\W]*", ln)
    )


_SAID = re.compile(
    r"(?i)(?:expressed|stated|presented)\s+in\s+(?:(?:million|thousand)s?\s+of\s+)?"
    rf"({'|'.join(_SPELT)})"
)


def _currency_of(report: Report) -> str | None:
    """The currency the report's columns print, for a statement headed `$ million` alone, and
    `(Expressed in Hong Kong dollars)` once."""
    said = Counter(
        _SPELT[m.group(1).lower()]
        for t in report.texts
        for m in _SAID.finditer(t)
    )  # fmt: skip
    printed = Counter(
        c for t in report.texts for m in _UNIT.finditer(t) if (c := _CURRENCY[m.group(1).upper()])
    )
    ranked = said.most_common(1) or printed.most_common(1)
    return ranked[0][0] if ranked else None


# ── The income statement ───────────────────────────────────────────────────────────────────────

_TITLE = re.compile(
    r"(?i)(?:consolidat(?:ed|ion)|group|combined)\s+(?:(?:income|profit\s+(?:and|or|&)\s+loss)\s+"
    r"(?:statement|account)|statements?\s+of\s+(?:comprehensive\s+income|profit\s+(?:or|and|&)\s+loss"
    r"|profit|income|operations|earnings))"
)
_OWN_TITLE = re.compile(
    r"(?im)^(?:income\s+statement|statement\s+of\s+(?:comprehensive\s+income|profit\s+(?:or|and)\s+loss))"
    r"(?!.*continued)"
)
_NOT_STATEMENT = re.compile(
    r"(?i)(?:five|ten|four|three|5|10)[- ]?years?\s+(?:financial|summary|consolidated|group)"
    r"|summari[sz]ed\s+(?:consolidated\s+)?(?:statement|financial|income|profit)"
    r"|financial\s+(?:summary|highlights)|(?<!accompanying )notes\s+to\s+the|quarter"
    r"|parent\s+company(?:.s)?\s+(?:income|statement|profit)"
    # not `translation of financial statements of the Company`, a line of it (China Lilang)
    r"|(?<!financial\s)statements?\s+of\s+the\s+(?:parent\s+)?company"
    r"|^\s*\d{1,2}\.?\s+segment\s+information",
    re.M,
)
#: A page of the management's review, unless a statement is titled first: TVB prints the names of
#: the report's sections, this one among them, under the title of its income statement. Not with an
#: `&`, which is how MMG prints the section names OVER its title.
_REVIEW = re.compile(r"(?i)discussion\s+and\s+analysis")


@dataclass(slots=True)
class Statement:
    page: int
    #: None where the report states none: nothing is read then, because a figure in thousands read
    #: as full amounts still adds up (Xinyi Glass was stored 1,000 times too small, 2026-12-24).
    unit: Unit | None
    #: (metric, value in the statement's unit, how many years before the report's)
    figures: list[tuple[str, float, int]] = field(default_factory=list)
    #: Its revenue from contracts with customers, where that is one line of the revenue.
    customers: list[tuple[str, float, int]] = field(default_factory=list)
    #: It states no figure the note splits (a Brazilian bank's opens with gross interest): a split
    #: is held to the total its own table prints.
    unmeasured: bool = False


#: Concepts the anchors are given. The vocabulary's `concept` rows name the metric of each.
REVENUE, TOTAL_INCOME = "Revenue", "TotalIncome"
#: What a Chinese statement sets before a line's name: `I.`, `1.`, `Including:`.
#: Shenzhen International sets last year's figures in renminbi left of the names, for reference.
_LEAD = re.compile(
    r"(?i)^(?:(?:[ivx]{1,5}|\d{1,2}|[a-z])[.)]|(?:including|incl\.?|of which):?"
    r"|\(?\d{1,3}(?:,\d{3})+\)?)\s+"
)
#: `Revenue V(II)1, XV(II)1`: the notes a mainland company's line refers to.
#: The notes a line refers to, where they do not stand in a column of their own: `V(I)1, XV(I)1`,
#: `5/6` (China Modern Dairy), `6&14` (CIMC Enric), `4(33), 16(5)` (Hainan Meilan Airport).
_NOTES = re.compile(
    r"(?:\s+[IVX]+(?:\([IVX\d]+\))+\d*,?)+$|\s+\d{1,2}(?:\((?:[a-z]|\d{1,2})\))?(?:\s*[&/,]\s*\d{1,2}(?:\((?:[a-z]|\d{1,2})\))?)+$"
)
_REVENUE = re.compile(
    r"^(?:total\s+|group\s+)?(?:net\s+)?(?:operating\s+)?(?:revenues?|turnover|sales)"
    r"(?:\s*/\s*(?:revenues?|turnover))?(?:\s+from\s+(?:contracts\s+with\s+customers|operations))?"
    r"(?:\s*,?\s*net)?\s*(?:\(.*\))?$",
    re.I,
)
_TOTAL_REVENUE = re.compile(r"^total\s+(?:operating\s+)?(?:revenues?|turnover)$", re.I)
_INSURANCE = re.compile(r"^insurance\s+(?:contract\s+)?revenue$", re.I)
_TOTAL_INCOME = re.compile(
    r"^(?:total\s+(?:net\s+)?(?:operating\s+)?income|net\s+operating\s+income"
    r"|total\s+revenues?\s+and\s+other\s+income|operating\s+income)"
    r"(?:\s+before\s+.*)?$",
    re.I,
)


def _stripped(lead: re.Pattern[str], text: str) -> str:
    """The text without every `lead` it opens with. A loop, not a repeated group: a pattern that
    repeats a repetition can take exponential time over a long run of marks."""
    while (m := lead.match(text)) and m.end():
        text = text[m.end() :]
    return text


_GROUP_S = re.compile(r"(?i)\b(?:consolidated|group)\b")
_COMPANY_S = re.compile(r"(?i)\b(?:company|parent)\b")


def _reported(grid: pt.Grid) -> list[int]:
    """The statement's columns in the group's own currency, the one most of its lines are printed
    in: Cathay prints US dollars beside its Hong Kong dollars, and Shenzhen International renminbi
    left of its line names, for information only. The first printed, where two are as full."""
    units = [unit_in(n) for n in grid.names]
    used = [any(r.cells and r.cells[k] for r in grid.rows) for k in range(len(units))]
    # The group's own columns beside the company's (Hainan Meilan's `Consolidated | Company`).
    if any(_GROUP_S.search(n) for n in grid.names):
        used = [u and not _COMPANY_S.search(n) for u, n in zip(used, grid.names, strict=True)]
    lines = Counter(
        c
        for r in grid.rows
        if r.cells
        for c in dict.fromkeys(u.currency for u, x in zip(units, r.cells, strict=True) if u and x)
    )
    own = lines.most_common(1)[0][0] if lines else None
    return [k for k, u in enumerate(units) if used[k] and (u is None or u.currency == own)]


def _pair(grid: pt.Grid, row: pt.Row, *, company: bool = False) -> tuple[float, float] | None:
    """The row's figures for this year and the last. A statement of several columns a year (WH
    Group's results before and after fair value) states the year's total in its last one; one of the
    group AND the `company` prints the group's two years first (Hainan Meilan)."""
    at = _reported(grid)
    # A dash is a year without the figure (a business bought or begun since).
    # A `Note` column has no year where the two years' columns do.
    dated = [k for k in at if grid.years[k] is not None]
    if len({grid.years[k] for k in dated}) == 2 and all(row.cells[k] for k in dated):
        at = dated  # not where the figures stand beside the years' columns (Rusal's)
    values = [
        0.0 if re.fullmatch(r"[-\u2013\u2014\u2212]", row.cells[k]) else pt.amount(row.cells[k])
        for k in at
    ]
    over = [grid.years[k] for k in at]
    years = sorted({y for y in over if y is not None}, reverse=True)
    if len(years) == 2 and None not in over:
        picked = [
            next((v for v, y in reversed(list(zip(values, over, strict=True)))
                  if y == year and v is not None), None)
            for year in years
        ]  # fmt: skip
        if picked[0] is not None and picked[1] is not None:
            return picked[0], picked[1]
    printed = [v for v in values if v is not None]
    if len(printed) < 2:
        return None
    # Its notes' numbers, one for the group's and one for the company's (`1 1 2,170,988,338`).
    while (
        len(printed) > 3
        and printed[0] < 100
        and printed[0] == int(printed[0])
        and min(printed[-2:]) > 1e5
    ):
        printed = printed[1:]
    if (
        len(printed) == 3 and printed[0] < 100 <= min(printed[1:])
        and (printed[0] == int(printed[0]) or min(printed[1:]) > 1e5)
    ):  # fmt: skip
        printed = printed[1:]  # its note number (`5`; TravelSky's `17.4`)
    if company and len(printed) == 4:
        return printed[0], printed[1]
    if len(printed) % 2 == 0:
        return printed[len(printed) // 2 - 1], printed[-1]
    return printed[0], printed[1]


#: What the first line of a statement calls its revenue: `Gaming, hotel, catering, retail and
#: related services revenues` (SJM), `Sales of milk produced` (China Modern Dairy), `Income from
#: digital assets and blockchain platform business` (OSL), `Fee income` (Value Partners),
#: `Revenue and income from principal activities` (Linklogis), `Revenue — Goods` (China Power).
_OPENS = re.compile(
    r"(?i)\b(?:revenues?|turnover)$|^fee\s+income$"
    r"|^(?:sales|revenue|income)(?:\s+and\s+\w+)?\s+(?:of|from)\b|^revenue\s+[\u2013\u2014-]\s"
)
#: `CONSOLIDATED AND COMPANY INCOME STATEMENTS`: the group's columns, then the parent's.
_WITH_THE_COMPANY = re.compile(r"(?i)consolidated\s+and\s+(?:the\s+)?company")
#: A line of revenue that names only its own part of it.
_PART_OF_REVENUE = re.compile(r"(?i)^revenue\s+(?:from|on)\b")
#: Where the lines a statement opens with stop being revenue.
_AFTER_REVENUE = re.compile(
    r"(?i)\b(?:costs?|expenses?|tax(?:es)?|surcharges?|other|gross|gains?|loss(?:es)?|profit|total)\b"
)


def _opening_revenue(
    lines: list[tuple[str, tuple[float, float]]],
) -> tuple[float, float] | None:
    """The revenue of a statement that prints only its parts (Far East Horizon: interest income,
    `Revenue from operating leases`, `Revenue from contracts with customers`, then its costs), or
    adds one more below their total (MTR's property development)."""
    parts: list[tuple[str, tuple[float, float]]] = []
    for label, pair in lines:
        if min(pair) < 0 or (_AFTER_REVENUE.search(label) and not _PART_OF_REVENUE.match(label)):
            break
        so_far = [sum(p[n] for _, p in parts) - pair[n] for n in (0, 1)]
        if not label and len(parts) > 1 and any(_PART_OF_REVENUE.match(name) for name, _ in parts):
            if max(map(abs, so_far)) <= len(parts) + 1:
                continue  # their total so far
            # A line between them was not read: the total is the revenue all the same.
            return pair if pair[0] > max(p[0] for _, p in parts) else None
        if not label or (_REVENUE.match(label) and not _PART_OF_REVENUE.match(label)):
            return None  # the statement prints its total
        parts.append((label, pair))
    if not any(_PART_OF_REVENUE.match(label) for label, _ in parts):
        return None
    return sum(p[0] for _, p in parts), sum(p[1] for _, p in parts)


#: `Revenue 2 92,073 79,434`: a name, its notes, and two years of it.
_TWO_YEARS = re.compile(
    r"^(?P<name>[A-Za-z][A-Za-z ,&()-]*?)(?:\s+\d{1,2}(?:\([a-z]\))?(?:\s*[&,/]\s*\d{1,2})*)?"
    r"\s+(?P<now>\d[\d,]*(?:\.\d+)?)\s+(?P<before>\d[\d,]*(?:\.\d+)?)$"
)


def _figures_in_text(text: str) -> list[tuple[str, float, int]]:
    """The revenue line of a page two statements share side by side (CLP FY2017, VTech): its rows
    hold a line of each and no column is one statement's, and its TEXT runs down one at a time."""
    years = [int(y) for y in re.findall(r"\b(?:19|20)\d\d\b", text[:400])]
    pairs = [(a, b) for a, b in pairwise(years) if abs(a - b) == 1]
    found: dict[str, tuple[float, float]] = {}
    for line in text.splitlines():
        m = _TWO_YEARS.match(line.strip())
        if m is None:
            continue
        for concept, pattern in (
            (REVENUE, _TOTAL_REVENUE), (REVENUE, _REVENUE), (TOTAL_INCOME, _TOTAL_INCOME),
        ):  # fmt: skip
            now, before = pt.amount(m["now"]), pt.amount(m["before"])
            if pattern.match(m["name"]) and concept not in found and now and before:
                found[concept] = (now, before) if not pairs or pairs[0][0] > pairs[0][1] else (
                    before, now)  # fmt: skip
    return [(c, v, n) for c, pair in found.items() for n, v in enumerate(pair)]


def _statement_figures(
    grids: Iterable[pt.Grid], *, company: bool = False
) -> list[tuple[str, float, int]]:
    """Revenue and total income of both years. A `Total revenue` line wins over a `Revenue` one,
    which can head only part of it (AIA's premiums, then its investment return)."""
    found: dict[str, tuple[int, tuple[float, float]]] = {}

    def add(concept: str, rank: int, pair: tuple[float, float]) -> None:
        if max(pair) > 0 and min(pair) >= 0 and rank > found.get(concept, (0, pair))[0]:
            found[concept] = (rank, pair)

    for grid in grids:
        #: Under a `Revenues` heading, its parts, then their total on a row of its own with no name
        #: (Tencent, MGM China).
        parts: list[tuple[float, float]] | None = None
        first = next((r for r in grid.rows if r.cells), None)
        above = {r.label.lower() for r in grid.rows}
        lines: list[tuple[str, tuple[float, float]]] = []
        for row in grid.rows:
            # A name whose note numbers part it from its figures is left over the names' column, and
            # the row may keep a second line of them, `(33)(5)` (Hainan Meilan Airport).
            wordless = not re.search(r"[A-Za-z]", row.label)
            named = grid.stub if row is first and wordless and grid.stub else row.label
            label = _NOTES.sub("", _stripped(_LEAD, english(named))).rstrip(": ")
            pair = _pair(grid, row, company=company) if row.cells else None
            if pair is None:
                if _REVENUE.match(label):
                    parts = []
                continue
            lines.append((label, pair))
            if parts is not None:
                summed = [sum(p[n] for p in parts) for n in (0, 1)]
                if len(parts) > 1 and all(
                    abs(summed[n] - pair[n]) <= max(len(parts) + 1, abs(pair[n]) * 5e-4)
                    for n in (0, 1)
                ):
                    add(REVENUE, 2, pair)
                    parts = None
                    continue
                parts.append(pair)
            if label.replace(" ", "").lower() in ("revenue", "revenues"):
                label = "Revenue"  # `REVENU E` (Fosun Pharma FY2023)
            if _TOTAL_REVENUE.match(label):
                add(REVENUE, 4, pair)
            elif _REVENUE.match(label):
                add(REVENUE, 3, pair)
            elif _INSURANCE.match(label) or (row is first and _OPENS.search(label)):
                add(REVENUE, 1, pair)
            if _TOTAL_INCOME.match(label):
                add(TOTAL_INCOME, 1, pair)
            elif (
                label == "Total"
                and "interest income" in above
                and pt.adds_up([r for r in grid.rows[: grid.rows.index(row)] if r.cells], row)
            ):
                add(TOTAL_INCOME, 1, pair)  # an asset manager's (China Cinda)
        if (whole := _opening_revenue(lines)) is not None and found.get(REVENUE, (0,))[0] < 4:
            found[REVENUE] = (4, whole)
    return [
        (concept, value, n)
        for concept, (_, pair) in found.items()
        for n, value in enumerate(pair)
        if value
    ]


#: What an income statement prints below its revenue, each worth one point (`find_statement`).
_LINES = tuple(
    re.compile(p, re.I | re.M)
    for p in (
        r"^.{0,6}(?:gross\s+(?:profit|loss)|(?:profit|loss|result)[^\n]{0,30}(?:from\s+operations|before)"
        r"|(?:total\s+)?operating\s+(?:profit|loss|expenses|costs?)|total\s+costs?|cost\s+of)",
        r"(?:income\s+tax|taxation|tax\s+(?:expense|charge|credit))",
        r"(?:per\s+share|attributable\s+to|(?:profit|loss|income)[^\n]{0,20}for\s+the\s+(?:year|period))",
    )
)
#: A line of the page printing two amounts: how the revenue line looks before the page is itemised.
_REVENUE_LINE = re.compile(
    r"(?im)^.{0,24}(?:revenues?|turnover|(?:net\s+)?sales|(?:operating|total|fee)\s+income"
    r"|income\s+from)\b[^\n]*$"
)


_NUMBERED_NOTE = re.compile(r"(?m)^\s*\d{1,2}\.\s+[A-Z][A-Za-z,&\- ]{8,}")


def _statement_rank(text: str) -> int | None:
    """How a page looks like an income statement: 0 titled so at its top, 1 further down (Prada's
    financial review names the statement it discusses), 2 and 3 built so with no title in its text
    (a TITLE CAN BE A PICTURE: Shui On Land, Sinotrans and Medlive set theirs so), None not one."""
    head = text[:900]
    if _NOT_STATEMENT.search(head) or not _REVENUE_LINE.search(text):
        return None
    if len(set(re.findall(r"\b(?:19|20)\d\d\b", head))) > 4:
        return None
    if len(re.findall(r"(?m)\d[\d,.]*\)?%?\s+[(-]?\d[\d,.]*\)?%?\s*$", text)) < 5:
        return None  # fewer than five lines ending in two figures
    points = sum(1 for p in _LINES if p.search(text))
    title = _TITLE.search(head)
    if _REVIEW.search(head[: title.start()] if title else head):
        return None
    if title:
        # `16. PRINCIPAL SUBSIDIARIES …` over a subsidiary's summarised statement is a note.
        if _NUMBERED_NOTE.search(head[: title.start()]):
            return None
        return int(title.start() > 300) if points else None
    if _OWN_TITLE.search(head[:300]) and points:
        return 3  # a company without subsidiaries (Beijing Capital International Airport)
    return {3: 2, 2: 3}.get(points)


_AMOUNTS_IN = re.compile(r"(?i)\(?(?:all\s+)?amounts?[^\n()]{0,30}\s(?:in|as)\s[^\n)]{0,60}")


def _unit_over(text: str) -> Unit | None:
    """The unit the sentence over a report's statements gives them all, where it is a multiple."""
    for m in _AMOUNTS_IN.finditer(text):
        unit = unit_in(m.group())
        if unit is not None and unit.scale > 1.0:
            return unit
    return None


_CUSTOMERS = re.compile(r"(?i)^revenue\s+from\s+contracts?\s+with\s+customers$")


def _customers(
    grids: Iterable[pt.Grid], figures: list[tuple[str, float, int]], *, company: bool
) -> list[tuple[str, float, int]]:
    """`Revenue from contracts with customers` where it is one line of the revenue among others: a
    list of what is sold may split that line alone (Far East Horizon, beside its interest)."""
    revenue = {n: v for c, v, n in figures if c == REVENUE}
    for grid in grids:
        for row in grid.rows:
            if row.cells and _CUSTOMERS.match(_NOTES.sub("", _stripped(_LEAD, row.label))):
                pair = _pair(grid, row, company=company)
                if pair and 0 < pair[0] < revenue.get(0, 0):
                    return [(REVENUE, v, n) for n, v in enumerate(pair) if v]
    return []


def _of_one_kind(
    figures: list[tuple[str, float, int]], *, bank: bool, insurance: bool
) -> list[tuple[str, float, int]]:
    """The figures a split can add up to. A bank's is its total income, and the insurance revenue it
    prints among its lines is no revenue of the group (BOC Hong Kong's 3,389 of 77,019). Anyone
    else's is the revenue: `Operating income` under it is a profit (Melco International), and alone
    it is a Chinese statement's revenue, translated so (Sinotrans)."""
    kinds = {c for c, _, _ in figures}
    if bank:
        return [f for f in figures if not (insurance and kinds == {REVENUE, TOTAL_INCOME}
                                           and f[0] == REVENUE)]  # fmt: skip
    if REVENUE in kinds:
        return [f for f in figures if f[0] == REVENUE]
    return [(REVENUE, v, n) for _, v, n in figures]


def _unit_of_the_notes(texts: Sequence[str]) -> Unit | None:
    """The multiple the most of the notes' pages state, for a statement that states none. None on a
    tie, and a bare currency is no statement of a multiple."""
    pages = Counter(u for t in texts if (u := unit_in(t)) is not None and u.scale != 1.0)
    ranked = pages.most_common(2)
    if not ranked or (len(ranked) == 2 and ranked[0][1] == ranked[1][1]):
        return None
    return ranked[0][0]


def find_statement(report: Report) -> Statement | None:
    """The audited consolidated income statement: titled so or built so, not a multi-year summary,
    not a note, and holding a revenue (or a bank's total income) line of two years. Pages after the
    auditor's report first, since an unaudited copy sits in the management discussion."""
    audit = next(
        (
            i
            for i, t in enumerate(report.texts)
            if i > len(report.texts) // 6 and _AUDITOR.search(t[:900])
            and not re.search(r"(?i)contents", t[:200])
        ),
        0,
    )  # fmt: skip
    ranked = [
        (i < audit, rank, i)
        for i in range(len(report.texts))
        if (rank := _statement_rank(report.without_tabs(i))) is not None
    ]
    for _, _, i in sorted(ranked)[:8]:
        grids = [b for b in report.blocks(i) if isinstance(b, pt.Grid)]
        company = _WITH_THE_COMPANY.search(report.texts[i][:900]) is not None
        figures = _statement_figures(grids, company=company)
        if not figures and _TITLE.search(report.texts[i][:900]):
            figures = _figures_in_text(report.texts[i])
        figures = _of_one_kind(
            figures,
            bank=_is_a_bank_s(report.texts[i]),
            insurance=any(
                _INSURANCE.match(_stripped(_LEAD, r.label)) for g in grids for r in g.rows
            ),
        )
        if figures:
            printed = " ".join(
                n for g in grids for n in [*(g.names[k] for k in _reported(g)), g.stub, *g.groups]
            )
            unit = unit_in(printed)
            if unit is not None and unit.scale == 1.0:
                # `RMB` over the columns, `(All amounts in thousands …)` over the statement (KE
                # Holdings: read as full amounts, its splits were 1,000 times too small).
                unit = unit_in(f"{printed}\n{report.texts[i][:900]}")
            near = "\n".join(report.texts[max(0, i - 3) : i + 4])
            unit = (
                unit
                # `(All amounts in RMB'000 unless otherwise stated)` may head only the facing page,
                # and the statement's own only name a currency (CIMC, per share in `RMB`).
                or _unit_over(near)
                or unit_in(report.texts[i])
                or unit_in(near)
                or _unit_of_the_notes(report.texts[i + 1 :])
            )
            return Statement(i, unit, figures, _customers(grids, figures, company=company))
    return None


_INTEREST = re.compile(r"(?i)interest\s+income")
_COMMISSION = re.compile(r"(?i)fees?\s+and\s+commission|commission\s+and\s+fee")


def _is_a_bank_s(text: str) -> bool:
    """A statement of a bank's or a broker's income, whose total is not a revenue: it prints
    interest and commission, WITH FIGURES. The Chinese form lists both under every company's
    operating income and leaves them empty (TravelSky)."""

    def prints(line: re.Pattern[str], start: int) -> int | None:
        for m in line.finditer(text, start):
            if re.match(r"[^\n]{0,80}(?:\d|\n\s{0,4}\(?\d)", text[m.end() : m.end() + 90]):
                return m.end()
        return None

    interest = prints(_INTEREST, 0)
    return interest is not None and prints(_COMMISSION, interest) is not None


_AUDITOR = re.compile(
    r"(?i)independent\s+auditor|report\s+of\s+the\s+auditors?|auditor.?s.?\s+report"
)


def fiscal_year_end(
    report: Report, statement: Statement | None, published: tuple[int, int, int] | None = None
) -> tuple[int, int, int] | None:
    """The report's year end: the day its statement says the period ended, else, of the month ends
    the report writes, the one it writes most. Before the day it was published, when that is known.

    A STATEMENT PRINTS OTHER DATES. CK Infrastructure's says `for the year ended 31st December` over
    `2025 2024` and is signed on `18th March, 2026`, and Link's names the day a distribution is
    paid: read as the year end, they filed 2025 under 2026 and 31 March under 7 July."""

    def past(d: tuple[int, int, int]) -> bool:
        return published is None or d < published

    written: Counter[tuple[int, int, int]] = Counter(d for t in report.texts for d in dates(t))

    def most_written(of: Callable[[tuple[int, int, int]], bool]) -> list[tuple[int, int, int]]:
        counted = {d: n for d, n in written.items() if past(d) and of(d)}
        most = max(counted.values(), default=0)
        return [max(d for d, n in counted.items() if n * 4 >= most)] if counted else []

    if statement is not None:
        page = report.texts[statement.page]
        whole, bare = _ended(page)
        # Meitu's says `Year ended December 31,` over `2019 2018*`, and only its footnote a year.
        ended = [d for d in whole if past(d)]
        ended += most_written(lambda d: any(d == _day(d[0], *day) for day in bare))
        ended = ended or [d for d in dates(page) if past(d) and _ends_a_month(d)]
        if ended:
            return max(ended)
    found = most_written(_ends_a_month) or most_written(lambda _: True)
    return found[0] if found else None


def _ends_a_month(d: tuple[int, int, int]) -> bool:
    return d == _day(d[0], d[1], 31)


# ── The note's pages ───────────────────────────────────────────────────────────────────────────

_SEGMENT = re.compile(
    r"(?i)segment(?:al)?\s+(?:information|reporting|revenue|results|analysis|assets)"
    r"|(?:operating|reportable|business|geographical)\s+segments?"
    r"|geographical\s+(?:information|locations?|markets?|areas?|regions?)"
    r"|(?:revenue|turnover)\s+(?:and|by)\s+segment|disaggregat\w+\s+of\s+revenue"
    r"|revenue\s+from\s+contracts\s+with\s+customers|contributions?\s+by"
    r"|(?:turnover|revenue)[^\n]{0,40}by\s+operating\s+activit"
    r"|analys\w+\s+(?:of|by)[^\n]{0,40}(?:turnover|revenue)|(?:turnover|revenue)[^\n]{0,30}analys"
    # Portuguese (`br_note`).
    r"|(?:por|dos?|sobre|os)\s+segmentos?\b"
    r"|segmentos?\s+(?:operaciona|report|divulg|de\s+neg|consolid)"
    r"|por\s+(?:[\w]+\s+)?(?:geogr[\u00e1a]fic|regi(?:[\u00e3a]o|[\u00f5o]es)|pa[\u00edi]s\b)"
    r"|receita\s+(?:operacional\s+)?(?:bruta|l[\u00edi]quida)"
)
MAX_NOTE_PAGES = 30


def note_pages(report: Report, statement: Statement | None) -> list[int]:
    """Pages of the notes that speak of segments and print figures. After the statement only: the
    management discussion restates the segments rounded, and its tables are not audited."""
    first = statement.page + 1 if statement is not None else len(report.texts) // 3
    return [
        i
        for i in range(first, len(report.texts))
        if _SEGMENT.search(report.texts[i]) and len(_FIGURE.findall(report.texts[i])) >= 4
    ][:MAX_NOTE_PAGES]


def revenue_pages(report: Report, statement: Statement) -> list[int]:
    """Pages of the notes that print the statement's revenue, whatever they are called: China
    Communications Services splits it under `4. Revenues` and never says `segment`. A summary of
    several years prints it too."""
    printed = {
        text
        for concept, value, back in statement.figures
        if concept == REVENUE and back == 0 and value >= 1000
        for text in (f"{value:,.0f}", f"{value:,.1f}", f"{value:,.2f}")
        if pt.amount(text) == value
    }
    return [
        i
        for i in range(statement.page + 1, len(report.texts))
        if any(text in report.texts[i] for text in printed)
        and not _SUMMARY.search(report.without_tabs(i)[:900])
        and len(set(re.findall(r"\b(?:19|20)\d\d\b", report.texts[i][:900]))) <= 4
    ][:MAX_NOTE_PAGES]


_SUMMARY = re.compile(r"(?i)financial\s+(?:summary|highlights)|(?:five|ten|four)[- ]years?")


#: What stands over a column and is no part of its name: a unit, a period, a remark.
_REMARK = re.compile(
    rf"(?i)\(?(?:re-?stated|(?:un)?audited|continued|note\s*\(?\w{{0,4}}\)?)\)"
    rf"|(?:for\s+the\s+)?(?:financial\s+)?(?:years?|periods?|twelve\s+months)\s+ended"
    rf"(?:\s+(?:\d{{1,2}}\s+)?(?:{_MONTH})?(?:\s+\d{{1,2}},?)?(?:\s+(?:19|20)\d\d)?)?"
    rf"|(?:as\s+)?at\s+\d{{1,2}}\s+(?:{_MONTH})(?:\s+(?:19|20)\d\d)?|^notes?$"
)


def _named(name: str) -> str:
    """A column's name without the unit, the period and the remarks printed over it."""
    text = re.sub(
        # A list's letter, a note's number, and the last figure of a line the header ran into.
        r"^\(?(?:[a-z]|[ivx]+)\)\s*|^(?:[A-Z]{5,}\s+)?\d{1,2}\.\s+|^\(?\d{1,3}(?:,\d{3})+\)?\s+",
        "",
        _REMARK.sub(" ", _UNIT.sub(" ", name)),
    )
    text = re.sub(
        r"(?i)^\s*(?:(?:dis)?continu(?:ing|ed)\s+operations?|reportable\s+segments?)\s+(?=\w)",
        "",
        text,
    )
    text = re.sub(r"\s(?:19|20)\d\d\s*$|(?i:\bmillions?\b)|\s*\((?:[a-z]|[ivx]+)\)\s*$", "", text)
    return re.sub(r"\s+", " ", text).strip(" -\u2013\u2014*#^,'\u2019\u2018:")


#: A piece of `For the year ended 31 December 2020` set wide over the columns.
_PERIOD_PIECE = re.compile(
    rf"^(?:For|the|year|ended|for the year(?: ended)?|\d{{1,2}} (?:{_MONTH.title()}))\s+(?=[A-Z])"
)


def _without_period(names: list[str]) -> list[str]:
    """The names without a period spread over them: `For Packaged meats`, `the Pork`, `31 December
    Others` (WH Group). One name alone may begin so (`For ADAS`)."""
    if sum(1 for n in names if _PERIOD_PIECE.match(n)) < 2:
        return names
    return [_PERIOD_PIECE.sub("", n) for n in names]


def _years_down(grid: pt.Grid) -> list[pt.Grid]:
    """A table stacked by year down its rows (`As at 31 December 2025` over the same lines as `As at
    31 December 2024`), one grid a year: read whole, the second year's lines repeat the first's.
    The first year may stand in the header instead, among the units (Wharf's `For the year ended
    2010`): its lines were then stored under 2009, the only year the rows name."""
    if any(grid.years):
        return [grid]
    over = {int(y) for y in re.findall(r"\b(?:19|20)\d\d\b", " ".join([*grid.groups, grid.stub]))}
    first = over.pop() if len(over) == 1 else None
    parts: list[tuple[int | None, list[pt.Row]]] = [(first, [])]
    for row in grid.rows:
        named = (
            set() if row.cells else {int(y) for y in re.findall(r"\b(?:19|20)\d\d\b", row.label)}
        )
        if len(named) == 1 and named != {parts[-1][0]}:
            parts.append((named.pop(), []))
        parts[-1][1].append(row)
    blocks = [(year, rows) for year, rows in parts if any(r.cells for r in rows)]
    lines = [{r.label for r in rows if r.cells} for _, rows in blocks]
    if len(blocks) != 2 or any(year is None for year, _ in blocks) or not lines[0] & lines[1]:
        return [grid]
    if blocks[0][1] is parts[0][1]:
        # Its columns are figures (`Turnover`, `Operating profit`), which a year set on each would
        # hide (`Turnover 2010`), so each half has the year for its heading.
        return [
            pt.Grid(list(grid.names), rows, list(grid.years), "", [f"For the year {year}"])
            for year, rows in blocks
        ]
    return [
        pt.Grid(list(grid.names), rows, [year] * len(grid.names), grid.stub, list(grid.groups))
        for year, rows in blocks
    ]


def _without_shares(grid: pt.Grid) -> pt.Grid:
    """The table without its columns of percentages (IGG's `% of total revenues` beside each
    amount): a share of the total is no segment's figure, and its header runs into the next."""
    kept = [
        k for k in range(len(grid.names))
        if not any("%" in r.cells[k] for r in grid.rows if r.cells)
        or not all(re.search(r"%|^[-\u2013\u2014]?$", r.cells[k]) for r in grid.rows if r.cells)
    ]  # fmt: skip
    if not kept or len(kept) == len(grid.names):
        return grid
    rows = [pt.Row(r.label, [r.cells[k] for k in kept] if r.cells else []) for r in grid.rows]
    return pt.Grid(
        [grid.names[k] for k in kept],
        rows,
        [grid.years[k] for k in kept],
        grid.stub,
        grid.groups,
    )


#: A column that states a figure, whatever stands over it: `Revenue` under `The Company` and under
#: `Associates` are two figures of one segment.
_STATES_A_FIGURE = re.compile(
    r"(?i)revenue|turnover|sales|results?\b|profit|loss|income|assets|liabilit|expen|depreciation"
    r"|amorti|total|amount|external|note|%|\d"
)


def _under_titles(grid: pt.Grid) -> pt.Grid:
    """COLUMNS NAMED ALIKE UNDER TWO TITLES are told apart by them: Hopson sets `SC`, `EC` and `NC`
    under `Property development` and again under `Commercial properties investment`."""
    names = [_named(n) for n in grid.names]
    keys = list(zip(names, grid.years, strict=True))
    alike = [k for k, key in enumerate(keys) if keys.count(key) > 1]
    if (
        not grid.titles
        or not alike
        or any(not names[k] or _STATES_A_FIGURE.search(names[k]) for k in alike)
    ):
        return grid
    for k in alike:
        names[k] = f"{grid.titles[k]} \u2013 {names[k]}"
    if len({(names[k], grid.years[k]) for k in alike}) == len(alike):
        grid.names = names
    return grid


def note_blocks(
    report: Report, pages: Iterable[int], year: int, *, totals_first: bool = False
) -> list[pt.Block]:
    """The note's pages as paragraphs and grids, each grid one list of one kind of figure. With
    `totals_first`, a total may stand over its parts (`pt.totals_below`)."""
    out: list[pt.Block] = []
    for index in pages:
        for block in report.blocks(index):
            if isinstance(block, str):
                out.append(block)
                continue
            for grid in [
                part
                for g in pt.by_year(_without_shares(_under_titles(block)))
                for part in _years_down(g)
            ]:
                grid.names = _without_period([_named(n) for n in grid.names])
                if all(re.fullmatch(r"(?i)(?:the\s+)?group|consolidated|", n) for n in grid.names):
                    grid.names = [""] * len(grid.names)  # `Group` over two years names no column
                grid.rows = [pt.Row(_labelled(r.label), r.cells) for r in grid.rows]
                # `4 OPERATING SEGMENT INFORMATION` over the table leaves the note's number above
                # the labels, where it reads as a figure and the header as a row of them.
                grid.stub = re.sub(r"^\W*\d{1,2}\W*$", "", grid.stub)
                _years_in_words(grid, year)
                if any(grid.names):
                    out.append(grid)
                else:
                    out.extend(pt.by_section(pt.totals_below(grid) if totals_first else grid))
    return [b for b in out if isinstance(b, str) or not _of_recognition(b, some=totals_first)]


#: The concept a printed total of each metric is given (`REVENUE`'s is the statement's own).
_CONCEPTS = {
    "revenue": REVENUE,
    "total_income": TOTAL_INCOME,
    "operating_income": "SegmentResult",
    "total_assets": "SegmentAssets",
    "capital_expenditure": "CapitalExpenditure",
    "depreciation": "Depreciation",
    "long_lived_assets": "NonCurrentAssets",
}
_LEARNT = ("revenue", "total_income")


_TOTAL_NAME = re.compile(r"(?i)^(?:total|consolidated|group)\b")


#: Heads a list found down a segment table's rows: what it lists is not segments, those being the
#: columns. Its own heading, after it, may still name places. Never kept as printed: it is not.
DOWN_THE_ROWS = "Down a table's rows: revenue by type"
#: Heads a table read without some of its rows (`_read_as`), numbered so that it is kept with them.
AS_READ = re.compile(r"^(?:As read|Across the columns, segments), of table (\d+)$")


def _lists_within(
    grid: pt.Grid, year: int, revenues: Collection[float], vocabulary: sn.NoteVocabulary
) -> list[tuple[str, pt.Grid]]:
    """The lists of the group's revenue a table of segments holds down its rows (`Type of goods`,
    `Geographical markets`), each with its heading, from the total column, or the only one.

    Only a list that adds up to the statement's revenue is one: AIA's segment table also adds up
    its assets, and China Merchants Port's its results with its associates'. Read after every
    table of the note, so a list the note sets on its own is the one kept, and no table takes its
    kind from this one's heading."""
    at = _total_column(grid)
    if at is None:
        return []
    column = pt.Grid(
        [""], [pt.Row(r.label, [r.cells[at]] if r.cells else []) for r in grid.rows], [year]
    )
    out: list[tuple[str, pt.Grid]] = []
    heading = ""
    for block in pt.by_section(column):
        if isinstance(block, str):
            heading = block
            continue
        # A subtotal part of the way is no line of it (XD's `Subtotal` of its two kinds of game).
        lines = [r for r in block.rows if sn.role_of(r.label, vocabulary) != "subtotal"]
        if len(lines) < 3:
            heading = ""
            continue
        *members, total = lines
        stated = pt.amount(total.cells[0]) or 0
        if (
            total.label == "Total"
            and any(abs(stated - v) <= 0.005 * v for v in revenues)
            and all(sn.role_of(r.label, vocabulary) is None for r in members)
            and not _of_recognition(block)
        ):
            out.append((heading, block))
        heading = ""
    return out


def _total_column(grid: pt.Grid) -> int | None:
    return next(
        (k for k in reversed(range(len(grid.names)))
         if len(grid.names) == 1 or _TOTAL_NAME.match(grid.names[k])),
        None,
    )  # fmt: skip


def _states(grid: pt.Grid, revenues: Collection[float]) -> bool:
    """Whether the last row, the list's total, prints one of the company's revenues."""
    return any(pt.amount(c) in revenues for c in grid.rows[-1].cells)


def _lines_over_their_parts(
    grid: pt.Grid, revenues: Collection[float], vocabulary: sn.NoteVocabulary
) -> list[tuple[pt.Row, list[pt.Row]]]:
    """The segments of a table that prints each over the parts it is made of, with those parts.

    Wharf states `Property investment` over Hong Kong, Mainland China and Hotels, and `Logistics`
    over its terminals, in one list: no choice of all of them adds up to the revenue but a chance
    one, half a line counted beside its own parts. A line stands over its parts where it is their
    sum in every column that prints all of them, two at least with a figure. Only down a table whose
    columns are figures (`Turnover`), only over lines that are no figure themselves (`External
    sales`), and not for the revenue of the whole, whose parts are the split."""
    if not _figures_across(grid, vocabulary):
        return []
    out: list[tuple[pt.Row, list[pt.Row]]] = []
    n = 0
    while n < len(grid.rows):
        whole = grid.rows[n]
        n += 1
        cells = [pt.amount(c) or 0.0 for c in whole.cells]
        if not whole.label or _is_total(whole.label, vocabulary) or _ADDED_UP.match(whole.label):
            continue
        if any(abs(v - total) <= 1 for v in cells for total in revenues):
            continue
        parts: list[pt.Row] = []
        off = float("inf")
        for k, row in enumerate(grid.rows[n:], 1):
            if not row.cells or not row.label or sn.role_of(row.label, vocabulary) is not None:
                break
            under = grid.rows[n : n + k]
            full = [
                c for c, cell in enumerate(whole.cells) if cell and all(p.cells[c] for p in under)
            ]
            far = [abs(cells[c] - sum(pt.amount(p.cells[c]) or 0.0 for p in under)) for c in full]
            told = sum(1 for c in full if cells[c]) > 1
            if k > 1 and told and max(far) <= k and sum(far) < off:
                # The run nearest to the line: CME's third part is all dashes but a result of (1).
                parts, off = under, sum(far)
            elif parts:
                break
        if parts:
            out.append((whole, parts))
            n += len(parts)
    return out


#: A column that adds up those before it: `Total net revenues`.
_IN_ALL = re.compile(r"(?i)^total\b")
#: `Subtotal from main operation` (AK Medical) says what it is.
_ADDED_UP = re.compile(r"(?i)^sub-?\s?totals?\b")


def _figures_across(grid: pt.Grid, vocabulary: sn.NoteVocabulary) -> bool:
    """Whether the columns are figures (`Revenue`, `Operating profit`) and so the rows segments.
    `Total net revenues` alone, after Sands China's casinos, rooms and malls, is their total."""
    return any(
        sn.role_of(n, vocabulary) not in (None, *sn.STRUCTURAL) and not _IN_ALL.match(n)
        for n in grid.names
        if n
    )


def _taken_out(row: pt.Row, vocabulary: sn.NoteVocabulary) -> pt.Row:
    """A row among the segments that takes their sales to each other out of them, named so.

    Wharf prints `Inter-segment revenue (298)` under its segments. Over segments as columns, a row
    of that name is a line of its own and is passed over; here the segments add up to the revenue
    only with it."""
    values = [v for c in row.cells if (v := pt.amount(c))]
    if sn.role_of(row.label, vocabulary) != "skip" or not values or max(values) > 0:
        return row
    named = f"{row.label} elimination"
    return pt.Row(named, row.cells) if sn.role_of(named, vocabulary) == "adjustment" else row


def _is_total(label: str, vocabulary: sn.NoteVocabulary) -> bool:
    return sn.role_of(label, vocabulary) in sn.STRUCTURAL


def _parts_of(
    blocks: Sequence[pt.Block],
    latest: int,
    revenues: Collection[float],
    vocabulary: sn.NoteVocabulary,
    note: sn.NoteRead,
    prefix: str,
    scale: float,
) -> list[SegmentFact]:
    """The parts of the lines the note was read by (`_lines_over_their_parts`), named by both and in
    no split: what the company says of them is kept.

    A line's cell is found again by its value, and where several hold it by its year and its
    figure: Wharf's depreciation of CME is 890 in both years, of parts that differ. Where that still
    leaves two different lists of parts, neither is stored."""
    found = [
        (whole, parts, k, grid.years[k] or year, sn.role_of(grid.names[k], vocabulary))
        for grid, _, year in _dated(blocks, latest)
        if any(grid.names)
        for whole, parts in _lines_over_their_parts(grid, revenues, vocabulary)
        for k in range(len(whole.cells))
    ]
    out: dict[tuple[str, str, str], SegmentFact] = {}
    for fact in note.facts:
        cells = [
            (
                (str(year) == str(fact.period_ending)[:4], role == fact.metric_code),
                [(sn.clean(p.label), pt.amount(p.cells[k])) for p in parts],
            )
            for whole, parts, k, year, role in found
            if fact.value
            and fact.member_code == f"{prefix}{sn.clean(whole.label)}"
            and (pt.amount(whole.cells[k]) or 0.0) * scale == fact.value
        ]
        nearest = max((told for told, _ in cells), default=None)
        lists = [parts for told, parts in cells if told == nearest]
        if not lists or any(parts != lists[0] for parts in lists):
            continue
        for label, value in lists[0]:
            if value is None:
                continue
            name = f"{fact.member_code} \u2013 {label}"
            out.setdefault(
                (name, fact.metric_code, str(fact.period_ending)),
                replace(
                    fact, member_code=name, value=value * scale, partition_id=0, reconciled_to=None
                ),
            )
    return list(out.values())


def _read_as(
    blocks: Sequence[pt.Block],
    latest: int,
    revenues: Collection[float],
    vocabulary: sn.NoteVocabulary,
    *,
    folded: bool = False,
    scale: float | None = None,
) -> tuple[list[pt.Block], list[pt.Grid]]:
    """The blocks as they are read, and the tables read without part of what they print.

    A table can run on past the group's own total (`_columns_of_the_group`). And two kinds of rows
    add up to the revenue and are not segments, so a table is read by its columns without them:
    `at a point in time` and `over time` say when revenue is recognised (Greentown's 147,326 and
    10,936), and a list of goods or places is a split of its own, read by itself after the note's
    tables (Meituan's delivery, commission and marketing revenue across its three segments). One
    timing line alone is the revenue itself (Chervon's `Point in time`)."""
    out: list[pt.Block] = []
    after: list[pt.Block] = []
    changed: list[pt.Grid] = []
    years = {id(grid): year for grid, _, year in _dated(blocks, latest)}
    over: list[str] = []
    # What stands over each printed table: its sections share their `groups`, and their titles push
    # the table's own heading out of `over`.
    headed: dict[int, list[str]] = {}
    for n, block in enumerate(blocks):
        if block == pt.ONE_LIST or (n and blocks[n - 1] == pt.ONE_LIST):
            if folded and isinstance(block, pt.Grid):
                above = headed.get(id(block.groups), over)
                # `An analysis of the Group's revenue is as follows` ends what is said before it
                # (SY Holdings' `Information about major customers`).
                said = [n for n, t in enumerate(above) if _OF_REVENUE.search(t)]
                above = above[said[-1] :] if said else above
                if sn.kind_of_headings(above, vocabulary) == "skip" and not any(
                    _HOW.search(t) or _TIMING.search(t) for t in above
                ):
                    # Swire's `Expenses by Nature`. A list under `Timing of revenue recognition` is
                    # of what is recognised (TravelSky's services, Poly Property's).
                    continue
                after.extend([DOWN_THE_ROWS, block])
                if _states(block, revenues):
                    # It reaches the company's revenue, and the lists of its own table only parts
                    # of it (Conch Venture's contracts with customers, without finance income).
                    out = [b for b in out if isinstance(b, str) or b.groups is not block.groups]
            continue
        if isinstance(block, str):
            over = [*over[-5:], block]
            out.append(block)
            continue
        headed.setdefault(id(block.groups), over)
        if not any(block.names) and scale is None:
            out.append(block)
            continue
        printed = block
        if scale is not None:
            block = _in_the_statement_s_unit(block, over, scale)
        if folded:
            block = _folded(block, vocabulary)
        figures = [r for r in block.rows if r.cells]
        when = _only_when([r.label for r in figures])
        timing = [r for r in figures if r.label in when]
        if len(timing) < 2 or len(timing) == len(figures):
            timing = []
        within = [p for _, ps in _lines_over_their_parts(block, revenues, vocabulary) for p in ps]
        rows = [r for r in block.rows if not any(r is t for t in (*timing, *within))]
        taken = 0
        if _figures_across(block, vocabulary):
            without = [_taken_out(r, vocabulary) for r in rows]
            taken = sum(1 for a, b in zip(rows, without, strict=True) if a is not b)
            rows = without
        kept = _columns_of_the_group(block, revenues)
        grid = pt.Grid(
            block.names[:kept],
            [pt.Row(r.label, r.cells[:kept]) for r in rows],
            block.years[:kept],
        )
        if kept < len(block.names):
            grid.names[-1] = "Total"  # `Total for continuing operations`
        lists = _lists_within(grid, years[id(printed)], revenues, vocabulary)
        if (
            not any((timing, lists, within, taken))
            and kept == len(block.names)
            and block is printed
        ):
            out.append(block)
            continue
        across = lists and not any(re.search(r"(?i)\bcontinuing\b", n) for n in grid.names)
        marker = "Across the columns, segments" if across else "As read"
        # What stands over the table is read first, so that the marker is the nearest to it.
        out.extend(
            [*filter(None, [*block.groups, block.stub]), f"{marker}, of table {len(changed)}"]
        )
        out.append(_without(grid, [g for _, g in lists], vocabulary))
        changed.append(printed)
        for heading, listed in lists:
            named = [] if re.search(r"(?i)segment|division", heading) else [heading]
            after.extend([DOWN_THE_ROWS, *filter(None, named), listed])
    if folded:
        for grid in _side_by_side(blocks, revenues, vocabulary):
            after.extend([DOWN_THE_ROWS, "Segments", grid])
    return [*out, *after], changed


def _side_by_side(
    blocks: Sequence[pt.Block], revenues: Collection[float], vocabulary: sn.NoteVocabulary
) -> list[pt.Grid]:
    """A table that stacks its segments, each a heading over the same lines, as one table a year
    with the segments across (KE Holdings: `Existing home transaction services` over its net
    revenues, its costs and its contribution, five times). Only where the revenue lines come to
    the company's own: a heading over a list of anything else has a revenue line too."""
    tables: dict[int, list[tuple[str, pt.Grid]]] = {}
    for heading, grid in pairwise(blocks):
        if isinstance(heading, str) and isinstance(grid, pt.Grid) and not any(grid.names):
            tables.setdefault(id(grid.groups), []).append((heading, grid))
    out: list[pt.Grid] = []
    for sections in tables.values():
        lines: dict[str, list[tuple[str, pt.Row]]] = {}
        for heading, grid in sections:
            for row in grid.rows:
                if sn.role_of(row.label, vocabulary) == "revenue":
                    lines.setdefault(row.label, []).append((heading, row))
        members = max(lines.values(), key=len, default=[])
        if len({h for h, _ in members}) < max(2, len(members)):
            continue
        years = sections[0][1].years
        for k, year in enumerate(years):
            cells = [row.cells[k] for _, row in members]
            total = sum(pt.amount(c) or 0.0 for c in cells)
            if year and any(abs(total - r) <= len(cells) for r in revenues):
                names = [h for h, _ in members]
                out.append(
                    pt.Grid(names, [pt.Row(members[0][1].label, cells)], [year] * len(cells))
                )
    return out


def _in_the_statement_s_unit(grid: pt.Grid, over: Sequence[str], scale: float) -> pt.Grid:
    """The table's figures in the statement's unit, where the table states another: Shangri-La's
    note is in US$ million and its statement in US$ thousand."""
    own = unit_in(" ".join([*over, *grid.groups, grid.stub, *grid.names]))
    if own is None or own.scale in (1.0, scale):
        return grid
    times = own.scale / scale

    def restated(cell: str) -> str:
        value = pt.amount(cell)
        return (
            cell
            if value is None or "%" in cell
            else f"{value * times:,.6f}".rstrip("0").rstrip(".")
        )

    rows = [pt.Row(r.label, [restated(c) for c in r.cells]) for r in grid.rows]
    return pt.Grid(grid.names, rows, grid.years, grid.stub, grid.groups)


def _folded(grid: pt.Grid, vocabulary: sn.NoteVocabulary) -> pt.Grid:
    """The table with each group of rows as its one line, ending at the segments' total; the table
    itself where it has no group.

    A GROUP IS A NAME, ITS LINES, AND A ROW WITH NO NAME that adds them up. Sun Hung Kai's segment
    `Property development` stands over Hong Kong and Mainland, Hang Lung's `Revenue` over the same
    two under its segments' columns: read row by row, the lines of two groups share their names and
    count twice beside their sum. The nameless row is the group's own line and takes its name.
    Lines that are themselves a metric's (`External sales`, `Inter-segment sales`) are read as they
    are: their sum is the measure before eliminations.

    A SECOND READING ONLY (`read`): where the lines have names of their own (Sun Hung Kai's
    `Property sales` and `Rental income` of 2008), they are the finer split and add up as they
    stand."""
    rows: list[pt.Row] = []
    names: list[str] = []
    since = 0
    for row in grid.rows:
        if not row.cells:
            names = [*names, row.label] if len(rows) == since else [row.label]
            rows.append(row)
            since = len(rows)
            continue
        if re.match(r"(?i)sub[- ]?total\b", row.label) and any(
            pt.adds_up(rows[n:], row)
            for n in range(len(rows) - 1)
            if all(r.cells for r in rows[n:])
        ):
            continue  # of groups already folded (Shangri-La's hotels and their management)
        lines = rows[since:]
        if (
            not row.label and len(lines) > 1 and pt.adds_up(lines, row)
            and all(sn.role_of(r.label, vocabulary) is None or _HOW.search(r.label) for r in lines)
        ):  # fmt: skip
            name = _group_name(names)
            metric = sn.role_of(name, vocabulary) in _CONCEPTS
            if name and (not metric or all(_is_place(r.label, vocabulary) for r in lines)):
                del rows[since - len(names) :]
                rows.append(pt.Row(name, row.cells))
                names, since = [], len(rows)
                continue
        rows.append(row)
    if len(rows) == len(grid.rows):
        return grid
    out = pt.Grid(grid.names, rows, grid.years, grid.stub, grid.groups)
    # What follows the segments' total reconciles it to the profit: it is no segment.
    end, _ = _totals_down(out, vocabulary).get("revenue", (len(rows), 0.0))
    out.rows = rows[: end + 1]
    return out


#: `For the year ended 31 December 2019` over a table's rows says when, and names no group of them.
_A_PERIOD = re.compile(
    r"(?i)^(?:for\s+the\s+)?(?:financial\s+)?(?:years?|period)\s+ended\b|^as\s+at\b"
)


def _group_name(names: Sequence[str]) -> str:
    """The first name over a group, with its wrapped end: `Hotel properties`, over `The People's
    Republic of China`, names the group; `Change in fair value of` goes on in the next line."""
    names = [n for n in names if not _A_PERIOD.match(n)]
    if not names:
        return ""
    out = names[0]
    for more in names[1:]:
        if not (more[:1].islower() or re.search(r"(?i)\b(?:of|and|from|in|for|the|before)$", out)):
            break
        out = f"{out} {more}"
    return out


def _is_place(label: str, vocabulary: sn.NoteVocabulary) -> bool:
    return sn.kind_of_member(label, vocabulary) == "geography"


def _columns_of_the_group(grid: pt.Grid, revenues: Collection[float]) -> int:
    """How many of the columns state the group: all of them, or up to the first total when that is
    the statement's revenue and the last is not. Shenzhen Investment sets its discontinued
    operations, their own total and a grand total after its continuing segments."""
    totals = [k for k, n in enumerate(grid.names) if _TOTAL_NAME.match(n)]
    if len(totals) < 2 or totals[0] < 2:
        return len(grid.names)
    first, last = totals[0], totals[-1]
    for row in grid.rows:
        if row.cells and pt.amount(row.cells[first]) in revenues:
            return len(grid.names) if pt.amount(row.cells[last]) in revenues else first + 1
    return len(grid.names)


def _without(grid: pt.Grid, lists: Sequence[pt.Grid], vocabulary: sn.NoteVocabulary) -> pt.Grid:
    """The table without the lists' members. Their total, where no line is named revenue, is it."""
    at = _total_column(grid)
    if at is None or not lists:
        return grid
    members = {(r.label, r.cells[0]) for listed in lists for r in listed.rows[:-1]}
    totals = {listed.rows[-1].cells[0] for listed in lists}
    rows = [r for r in grid.rows if not r.cells or (r.label, r.cells[at]) not in members]
    if not any(r.cells and sn.role_of(r.label, vocabulary) == "revenue" for r in rows):
        for n, row in enumerate(rows):
            if row.cells and row.cells[at] in totals:
                rows[n] = pt.Row(REVENUE, row.cells)
                break
    return pt.Grid(grid.names, rows, grid.years)


def _as_printed(tables: Iterable[sn.NoteTable], changed: Sequence[pt.Grid]) -> list[sn.NoteTable]:
    """The tables to keep: every row a page prints, and no list this reader set apart."""
    out: list[sn.NoteTable] = []
    for table in tables:
        heading = [h for h in table.heading.splitlines() if h not in (SEGMENT_NOTE, REVENUE_NOTE)]
        table = replace(table, heading="\n".join(heading))
        if DOWN_THE_ROWS in heading:
            continue
        marks = [m for h in heading if (m := AS_READ.match(h))]
        if marks:
            table = replace(
                table,
                heading="\n".join(h for h in heading if not AS_READ.match(h)),
                rows=pt.to_rows(changed[int(marks[-1].group(1))]),
            )
        out.append(table)
    return out


def _totals_of_a_part(blocks: Sequence[pt.Block]) -> set[str]:
    """What the lists of one table come to where the table goes on to add them up: Yongda's cars
    (61,438 m) and its after-sales services (10,095 m) are parts of one list of 71,532 m, and read
    without it the cars came near enough to the revenue to stand for all of it."""
    whole = [b for h, b in pairwise(blocks) if h == pt.ONE_LIST and isinstance(b, pt.Grid)]
    tables = {id(b.groups) for b in whole}
    return {
        cell
        for b in blocks
        if isinstance(b, pt.Grid) and b.rows and id(b.groups) in tables
        and b.rows[-1].label == "Total" and not any(b is w for w in whole)
        for cell in b.rows[-1].cells
    }  # fmt: skip


def printed_totals(
    blocks: Sequence[pt.Block],
    vocabulary: sn.NoteVocabulary,
    statement: Statement,
    unit: Unit,
    year_end: tuple[int, int, int],
    parts: Collection[str] = (),
) -> tuple[list[sn.Anchor], list[sn.Anchor]]:
    """The totals the note's own tables print, as anchors: (for every table, for one that reaches
    no figure of the statement).

    A SEGMENT'S RESULT AND ASSETS HAVE NO FIGURE IN THE STATEMENT to add up to (segment results are
    stated before what is not allocated), so the total column of their own row is what their split
    is held to. Revenue is held to the statement first. Its printed total serves only a table the
    statement's figure does not reach, and only one of the same order: China Merchants Port's
    revenue with its associates' is five times the group's, another measure."""
    revenue = {back: v for c, v, back in statement.figures if c == REVENUE}
    every: list[sn.Anchor] = []
    last_resort: list[sn.Anchor] = []

    def add(metric: str, value: float | None, year: int, concept: str = "") -> None:
        if not value or year_end[0] - year not in (0, 1):
            return
        anchor = _anchor(
            concept or _CONCEPTS[metric], value, unit, year, year_end, instant=metric in sn.STOCKS
        )
        if metric not in _LEARNT:
            every.append(anchor)
            return
        stated = revenue.get(year_end[0] - year)
        if statement.unmeasured:
            every.append(anchor)
        elif stated and 0.8 < value / stated < 1.25:
            last_resort.append(anchor)

    for block, context, year in _dated(blocks, year_end[0]):
        if any(block.names):
            total = next(
                (k for k in reversed(range(len(block.names)))
                 if sn.role_of(block.names[k], vocabulary) == "total"), None,
            )  # fmt: skip
            for line, printed in _metric_totals(block, total, vocabulary) if total else []:
                add(line, printed, year)
            down = _totals_down(block, vocabulary, revenue.get(year_end[0] - year))
            for line, (_, printed) in down.items():
                # NAMES NO METRIC: two columns can come to one total (CITIC's `Group total` and
                # its `Segment profit`, 12,367 each), and the one that carries the name is it.
                add(line, printed, year, concept="" if line in _LEARNT else "ColumnTotal")
            continue
        metric = next((m for t in reversed(context[-3:]) if (m := _listed(t, vocabulary))), None)
        if statement.unmeasured and metric in _LEARNT:
            continue  # with no figure to hold it to, any list is revenue (a bank's receivables)
        if metric and block.rows and block.rows[-1].label == "Total":
            for cell, own in zip(block.rows[-1].cells, block.years, strict=True):
                if cell not in parts:
                    add(metric, pt.amount(cell), own or year)
    return every, last_resort


def _metric_totals(
    grid: pt.Grid, total: int, vocabulary: sn.NoteVocabulary
) -> Iterable[tuple[str, float]]:
    """What the total column prints on each metric's line.

    A METRIC STATED SECTION BY SECTION (WH Group's profit for China, the U.S. and Europe, then
    `Total`) adds up across in every section, so only the group's own is a total: the section named
    so, or the line the ones before it add up to. Where neither is there, the metric has none."""
    lines: dict[str, list[tuple[str, str, float]]] = {}
    section = ""
    for row in grid.rows:
        if not row.cells:
            section = row.label
            continue
        role, value = sn.role_of(row.label, vocabulary), pt.amount(row.cells[total])
        if role in _CONCEPTS and value is not None:
            lines.setdefault(str(role), []).append((section, row.label.lower(), value))
    for metric, found in lines.items():
        own = [line for line in found if _TOTAL_NAME.match(line[0])]
        labels = list(dict.fromkeys(label for _, label, _ in own or found))
        for label in labels:
            *before, last = [v for _, name, v in own or found if name == label]
            if all(v == last for v in before) or abs(sum(before) - last) <= len(before) + 1:
                yield metric, last


def _totals_down(
    grid: pt.Grid, vocabulary: sn.NoteVocabulary, revenue: float | None = None
) -> dict[str, tuple[int, float]]:
    """For each metric that is a column (`Revenue`, `Results`), what the segments down the rows
    come to, and at which row: the last total that adds up the members above it, or the table's
    last line where that alone has no label and is the company's by its `revenue`. A subtotal part
    of the way adds up too, and what follows the last is not segments (`Taxation`)."""
    out: dict[str, tuple[int, float]] = {}
    # Kerry's results by market have such a line under each kind of property, and Hong Kong and
    # China Gas's table of what a new standard adds to its segments' assets has one of 306 m.
    unnamed = [n for n, row in enumerate(grid.rows) if row.cells and not row.label.strip()]
    closing = unnamed == [len(grid.rows) - 1] and any(
        sn.role_of(name, vocabulary) == "revenue"
        and revenue
        and (value := pt.amount(grid.rows[-1].cells[k])) is not None
        and abs(value - revenue) <= max(2.0, 0.001 * revenue)
        for k, name in enumerate(grid.names)
    )
    for k, name in enumerate(grid.names):
        metric = sn.role_of(name, vocabulary)
        if metric not in _CONCEPTS or metric in out:
            continue
        parts: list[float] = []
        for n, row in enumerate(grid.rows):
            value = pt.amount(row.cells[k]) if row.cells else None
            if value is None:
                continue
            role = sn.role_of(row.label, vocabulary)
            adds_up = len(parts) > 1 and abs(sum(parts) - value) <= len(parts) + 1
            if role in ("total", "subtotal") or (adds_up and closing and n == unnamed[0]):
                if adds_up:
                    out[str(metric)] = n, value
            elif role != "adjustment":
                parts.append(value)
    return out


#: Head a table of the last readings that has no heading of its own saying what it lists: on a page
#: of the segment note its segments (`An analysis of the Group's revenue is as follows`, C&D), on
#: one read for the revenue it prints what that is earned from.
#: Never kept with the table: the page does not print it.
SEGMENT_NOTE, REVENUE_NOTE = "Supplied: segment information", "Supplied: revenue by nature"


def _printed_rows(rows: Sequence[Sequence[str]]) -> tuple[tuple[str, ...], ...]:
    """What a table prints under its header, to know it again."""
    return tuple(tuple(r) for r in rows[1:])


#: The title of the note about revenue, a subject of its own: the segment note before it
#: ends on `Information about major customers`, and read as a heading over this note's list, that
#: skipped it (Tianli International).
_REVENUE_TITLE = re.compile(
    r"(?i)^\s*(?:note\s+)?\d{1,2}[.)]?\s+(?:total\s+|analysis\s+of\s+)?(?:revenues?|turnover|sales)\b"
)


#: A line that calls itself a business: `Pharmaceutical direct sales business` (Alibaba Health).
_A_BUSINESS = re.compile(r"(?i)\b(?:business(?:es)?|segments?|divisions?)\W*$")


def _names_businesses(grid: pt.Grid) -> bool:
    lines = [r.label for r in grid.rows if r.cells and r.label != "Total"]
    return 2 * sum(1 for line in lines if _A_BUSINESS.search(line)) > len(lines)


def _headed(
    blocks: Sequence[pt.Block],
    heading: str,
    vocabulary: sn.NoteVocabulary,
    unnamed: Collection[tuple[tuple[str, ...], ...]] = (),
    of_revenue: str = REVENUE_NOTE,
) -> Iterable[pt.Block]:
    """A page's blocks, each table with no kind named over it under `heading`, and each of
    `unnamed`: the reader found none, though a sentence near the table names one in passing (C&D's
    `no geographical information is presented`, over its list of revenues). A list of the revenue
    note's own goes under `of_revenue`."""
    over: list[str] = []
    for block in blocks:
        if isinstance(block, str):
            over.append(block)
        else:
            titled = [n for n, t in enumerate(over) if len(t) <= 90 and _REVENUE_TITLE.match(t)]
            under = over[titled[-1] + 1 :] if titled else over
            # A list still here says more than when: Ocumension's three kinds of sale stand under
            # `Timing of revenue recognition`, `At a point in time`.
            timed = bool(over) and _HOW.search(over[-1]) is not None
            named = [*under[-8:], *block.groups, block.stub]
            if over[-1:] != [pt.ONE_LIST] and (
                timed
                or sn.kind_of_headings(named, vocabulary) is None
                or _printed_rows(pt.to_rows(block)) in unnamed
            ):
                own = SEGMENT_NOTE if _names_businesses(block) else of_revenue
                yield own if titled or timed else heading
            over = []
        yield block


def _listed(heading: str, vocabulary: sn.NoteVocabulary) -> str | None:
    """What a list of places or products lists, from the heading over it: a heading, not a
    sentence that happens to say `sales`."""
    if len(heading) > 90 or heading.rstrip().endswith("."):
        return None
    if re.search(r"(?i)non-?\s?current\s+assets", heading):
        return "long_lived_assets"
    if re.search(r"(?i)\b(?:revenues?|turnover|sales|external\s+customers)\b", heading):
        return "revenue"
    return None


_BEFORE = re.compile(
    r"(?i)\b(?:previous|prior|last|preceding|corresponding)\s+(?:year|period)|comparative"
)


def _dated(blocks: Sequence[pt.Block], latest: int) -> Iterable[tuple[pt.Grid, list[str], int]]:
    """Each grid with the text above it and its year: the one its own period line names, else the
    nearest text's. A TABLE WITH NO YEAR AT ALL that repeats the one before it, names and all, is
    the year before's: this year's is printed first."""
    context: list[str] = []
    before: tuple[tuple[str, ...], int] | None = None
    for block in blocks:
        if isinstance(block, str):
            context = [*context[-7:], block]
            continue
        over = {y for y in block.years if y is not None}
        own = [str(y) for y in over] if len(over) == 1 else []
        own += [*block.groups, block.stub, *(r.label for r in block.rows[:4] if not r.cells)]
        year = _year_of(own, latest) or _year_of(reversed(context[-4:]), latest)
        names = tuple(block.names)
        if year is None:
            year = latest - 1 if before == (names, latest) and any(names) else latest
        before = (names, year)
        yield block, context, year


def _year_of(texts: Iterable[str], latest: int) -> int | None:
    """The year the first text naming exactly one names."""
    for text in texts:
        if _BEFORE.search(text):
            return latest - 1
        named = {int(y) for y in re.findall(r"\b(?:19|20)\d\d\b", text)}
        if len(named) == 1:
            return named.pop()
    return None


_THIS = re.compile(r"(?i)\b(?:current\s+(?:year|period)|(?<!last )(?<!previous )(?<!prior )year)\b")
_LAST = re.compile(r"(?i)\b(?:previous|prior|last|preceding)\s+(?:year|period)")


#: `31/12/2019` alone over a column.
_DATE_IN_FIGURES = re.compile(r"^\d{1,2}[/.-]\d{1,2}[/.-]((?:19|20)\d\d)$")


def _years_in_words(grid: pt.Grid, year: int) -> None:
    """`Amount for the year` beside `Amount of previous year` (Hisense) are years, not names, and so
    are `31/12/2019` and `31/12/2018` (China Foods)."""
    if len(grid.names) != 2 or any(grid.years):
        return
    days = [_DATE_IN_FIGURES.match(n) for n in grid.names]
    if all(days):
        grid.names, grid.years = ["", ""], [int(d[1]) for d in days if d]
        return
    if (
        _LAST.search(grid.names[1])
        and _THIS.search(grid.names[0])
        and not _LAST.search(grid.names[0])
    ):
        grid.names, grid.years = ["", ""], [year, year - 1]


#: Lists of how or under which standard revenue is recognised, not of what earns it.
_RECOGNITION = re.compile(
    r"(?i)at\s+a\s+point\s+in\s+time|over\s+time|point\s+in\s+time|other\s+sources"
    r"|contracts?\s+with\s+customers|(?:recognised|recognized)\s+(?:at|over)|\binter-?segment\b"
    r"|^(?:on\s+)?(?:a\s+)?(?:gross|net)(?:\s+basis)?$|\blease\s+components?|^customer\s+[a-z]\b|^share\s+of\s+(?:the\s+)?(?:revenues?|turnover)"
)


#: The group with and without a business it merged with, `The Group before acquired business` and
#: `Acquired subsidiary`: how accounts were restated (Tong Ren Tang), not what earns the revenue.
_MERGED = re.compile(r"(?i)\bbefore\s+(?:the\s+)?acquired\s+business")


def _of_recognition(grid: pt.Grid, *, some: bool = False) -> bool:
    """Whether the list says how or when revenue is recognised, and not what earns it. With `some`,
    for a note with no other split, a list may hold a few such lines: `Revenue recognised over
    time` is one of the eight kinds of income Kingboard lists beside its segments."""
    members = [r.label for r in grid.rows if r.cells and r.label != "Total"]
    if any(_MERGED.search(n) for n in [*members, *grid.names]):
        return True
    if any(grid.names):
        return any(_HOW.search(n) for n in grid.names)
    others = [m for m in members if not _HOW.search(m)]
    # One such line among eight is a line of the list: Haichang's sales of 2017 are listed under its
    # `Revenue from contracts with customers` of 2018.
    how = sum(1 for m in others if _RECOGNITION.search(m))
    return (
        bool(_only_when(members))
        or (how > 0 and (not some or 2 * how >= len(others)))
        or (sum(1 for m in members if _BALANCE.search(m)) >= 2)
    )


#: The words of a line that says only when: `Goods transferred at a point in time`.
_WHEN = re.compile(
    r"(?i)\b(?:revenues?|income|sales?|goods|services?|products?|contracts?|customers?"
    r"|recogni[sz]\w+|transferred|rendered|provided|satisfied|timing|performance|obligations?"
    r"|point\s+in\s+time|over\s+time|at|a|an|the|of|from|with|in|and|or|on|by|for|within|scope"
    r"|hkfrs|ifrs|basis)\b|[^a-z]+"
)
#: `Recognised under IFRS 15` and `under IFRS 16` are IMAX China's columns beside its segments.
_HOW = re.compile(
    r"(?i)\b(?:point\s+in\s+time|over\s+time)\b|^customer\s+[a-z]\b"
    r"|\b(?:HK)?(?:IFRS|IAS|FRS|AS)s?\s*\d+\b"
)
#: Lines of a balance sheet: a list of them is no split of a revenue, whatever it adds up to.
_BALANCE = re.compile(
    r"(?i)^(?:inventories|property,\s+plant|right-of-use|goodwill|trade\s+(?:and\s+other\s+)?"
    r"(?:receivables|payables)|prepayments?|cash\s+and|bank\s+balances|investment\s+properties"
    r"|intangible|other\s+(?:receivables|intangible)|borrowings|deferred\s+tax)"
)


_TIMING = re.compile(r"(?i)\btiming\s+of\s+(?:revenue\s+)?recognition\b")
_OF_REVENUE = re.compile(
    r"(?i)\b(?:analysis|breakdown|disaggregation)\s+of\s+(?:the\s+)?(?:group\W{0,2}s\s+)?revenue\b"
    r".*\bfollows\b"
)


def _only_when(labels: Sequence[str]) -> list[str]:
    """The lines that say when revenue is recognised, or none where they also say what is sold:
    Hansoh ends each line of its products so (`Sales of goods \u2013 at a point in time`, then
    `Collaboration revenue \u2013 at a point in time`)."""
    when = [x for x in labels if _HOW.search(x)]
    named = [x for x in when if not x.lower().startswith("customer ") and _WHEN.sub("", x.lower())]
    return [] if named else when


def _labelled(label: str) -> str:
    """`- Hong Kong`, `Freight forwarding**`, `1. Revenue from external sales`: the name alone, and
    once (Giordano's brands have one name in its Chinese column and its English one)."""
    text = _stripped(_BULLET, label.strip())
    text = re.sub(r"(?:[*#^†]+|\((?:[a-z]|[ivx]+|\d)\)|\(note.*)$", "", text).strip()
    return re.sub(r"^(\S.*?)\s+\1$", r"\1", text)


_BULLET = re.compile(r"[-\u2013\u2014\u2022\u25aa*]\s*|(?:[IVX]{1,5}|\d{1,2})[.)]\s+")


# ── Reading ────────────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class Stated:
    """What a filing gives apart from the document (Brazil's DFP): its statement, its year end, and
    pages of the segment note that do not say so themselves."""

    statement: Statement
    year_end: tuple[int, int, int]
    pages: tuple[int, ...] = ()


@dataclass(slots=True)
class Read:
    note: sn.NoteRead
    statement: Statement | None
    year_end: tuple[int, int, int] | None
    pages: list[int]
    unit: Unit | None = None


def _anchor(
    concept: str,
    value: float,
    unit: Unit,
    year: int,
    year_end: tuple[int, int, int],
    *,
    instant: bool = False,
) -> sn.Anchor:
    _, month, day = year_end
    end = f"{year}-{month:02d}-{day:02d}"
    amount = value * unit.scale
    if instant:
        return sn.Anchor(f"stated:{concept}", amount, None, None, end, unit.currency)
    start = f"{year - 1}-{month:02d}-{day:02d}"
    return sn.Anchor(f"stated:{concept}", amount, start, end, None, unit.currency)


def _once(facts: Sequence[SegmentFact], axes: dict[str, str]) -> list[SegmentFact]:
    """The facts without a product split that repeats the segments, member for member: a revenue
    note restating the segment table (Weimob) says nothing about products."""

    def split(axis: str, metric: str, period: str) -> dict[tuple[str, str | None], float]:
        return {
            (f.member_code, f.parent_member): f.value
            for f in facts
            if (f.axis, f.metric_code, str(f.period_ending)) == (axis, metric, period)
            and f.partition_id
        }

    business, product = axes.get("business", ""), axes.get("product", "")
    repeated = {
        key
        for key in {(f.metric_code, str(f.period_ending)) for f in facts if f.axis == product}
        if split(product, *key) and split(product, *key) == split(business, *key)
    }
    return [
        f for f in facts
        if f.axis != product or (f.metric_code, str(f.period_ending)) not in repeated
    ]  # fmt: skip


def _places_a_split(note: sn.NoteRead, axis: str) -> bool:
    return any(f.axis == axis and f.partition_id and f.metric_code in _LEARNT for f in note.facts)


def _lines(note: sn.NoteRead, axis: str, year: int, totals: Collection[float] | None = None) -> int:
    """How many lines with a figure the axis's split of the report's own year has, or 0 where it has
    none or (given `totals`) adds up to none of them. The year before is no answer: MicroPort's
    2018 products read at once, and its 2019 ones only with the table's parts as one list."""
    return sum(
        totals is None or any(abs((f.reconciled_to or 0.0) - t) <= 5e-4 * t for t in totals)
        for f in note.facts
        if f.axis == axis
        and f.partition_id
        and f.metric_code in _LEARNT
        and f.value
        and str(f.period_ending)[:4] == str(year)
    )


def _take(note: sn.NoteRead, again: sn.NoteRead, axes: Collection[str]) -> None:
    """`again`'s splits on `axes`, and the ones `note` has of a period `again` places none of."""
    placed = {(f.axis, f.period_ending) for f in again.facts if f.partition_id}
    kept = [
        f
        for f in note.facts
        if f.axis not in axes or (f.partition_id and (f.axis, f.period_ending) not in placed)
    ]
    held = {(f.axis, f.period_ending) for f in kept}
    note.facts = kept + [
        f for f in again.facts if f.axis in axes and (f.axis, f.period_ending) not in held
    ]
    note.read = max(note.read, again.read)


def add_missing(note: sn.NoteRead, again: sn.NoteRead, axes: dict[str, str]) -> None:
    """`again`'s splits on the axes where `note` placed none."""
    _take(note, again, {a for a in axes.values() if not _places_a_split(note, a)})


def _read_blocks(
    blocks: Sequence[pt.Block],
    vocabulary: sn.NoteVocabulary,
    statement: Statement,
    unit: Unit | None,
    year_end: tuple[int, int, int],
    axis_prefix: str,
    axes: dict[str, str],
    *,
    folded: bool = False,
    own_units: bool = False,
    of_a_part: bool = False,
) -> sn.NoteRead:
    """The note read once, its tables as printed or with their groups folded (`_folded`), and with
    `of_a_part` the total of a part of a list as good as another (`_totals_of_a_part`)."""
    latest = year_end[0]
    revenues = {v for _, v, _ in statement.figures}
    read_as, changed = _read_as(
        blocks, latest, revenues, vocabulary,
        folded=folded, scale=unit.scale if own_units and unit is not None else None,
    )  # fmt: skip
    stated: list[sn.Anchor] = []
    every: list[sn.Anchor] = []
    last_resort: list[sn.Anchor] = []
    if unit is not None:
        stated = [_anchor(c, v, unit, latest - back, year_end) for c, v, back in statement.figures]
        parts = set() if of_a_part else _totals_of_a_part(blocks)
        every, last_resort = printed_totals(read_as, vocabulary, statement, unit, year_end, parts)
    note = sn.read_note(
        pt.to_html(read_as),
        [*stated, *every],
        vocabulary,
        axis_prefix=axis_prefix,
        axes=axes,
        default_scale=unit.scale if unit is not None else None,
        detect_numbers=True,
        fallback=[*every, *last_resort],
    )
    note.printed = _as_printed(note.printed, changed)
    if unit is not None:
        note.facts += _parts_of(blocks, latest, revenues, vocabulary, note, axis_prefix, unit.scale)
    return note


def read(
    report: Report,
    vocabulary: sn.NoteVocabulary,
    *,
    axis_prefix: str,
    axes: dict[str, str],
    published: tuple[int, int, int] | None = None,
    stated: Stated | None = None,
) -> Read:
    """The report's splits. With `stated`, nothing is looked for in the pages but the note."""
    if stated is None:
        statement = find_statement(report)
        year_end = fiscal_year_end(report, statement, published)
        pages = note_pages(report, statement)
    else:
        statement, year_end = stated.statement, stated.year_end
        pages = sorted({*note_pages(report, statement), *stated.pages})
    unit = statement.unit if statement is not None else None
    if statement is not None and unit is not None and unit.currency is None:
        unit = statement.unit = Unit(_currency_of(report), unit.scale)
    more = [i for i in revenue_pages(report, statement) if i not in pages] if statement else []
    if statement is None or year_end is None or not [*pages, *more]:
        return Read(sn.NoteRead(), statement, year_end, pages)
    blocks = note_blocks(report, pages, year_end[0])
    note = _read_blocks(blocks, vocabulary, statement, unit, year_end, axis_prefix, axes)
    # A KIND OF SPLIT STILL MISSING IS LOOKED FOR AGAIN, less and less as the note prints it: with
    # its groups folded, then on every page that prints the revenue and in the unit each table
    # states. A split a reading placed stands, unless it stops at a part of the revenue and a later
    # one reaches the whole in as many lines (Sinopec Oilfield Service's before a disposal). So an
    # attempt can only add.
    marked = False
    scale = unit.scale if unit is not None else 1.0
    revenue = {v * scale for _, v, _ in statement.figures}
    unnamed = {_printed_rows(t.rows) for t in note.printed if t.outcome == "no_kind"}
    for folded, wider in ((True, False), (False, True), (True, True)):
        short = [axis for axis in axes.values() if not _lines(note, axis, year_end[0], revenue)]
        if not short:
            break
        if wider and not marked:
            blocks, marked = [], True
            # The revenue note's list is by nature, unless the note already gave one: Alibaba
            # Health's four businesses stand beside `Type of goods or services`.
            by_nature = REVENUE_NOTE if axes.get("product") in short else SEGMENT_NOTE
            for page in [*pages, *more]:
                kind = SEGMENT_NOTE if page in pages else REVENUE_NOTE
                page_s = note_blocks(report, [page], year_end[0], totals_first=True)
                blocks.extend(_headed(page_s, kind, vocabulary, unnamed, by_nature))
            pages = [*pages, *more]
        again = _read_blocks(
            blocks, vocabulary, statement, unit, year_end, axis_prefix, axes,
            folded=folded, own_units=wider,
        )  # fmt: skip
        found = {
            axis
            for axis in short
            if (
                _places_a_split(again, axis)
                if not _places_a_split(note, axis)
                else _lines(again, axis, year_end[0]) > 0
                if not (lines := _lines(note, axis, year_end[0]))
                else _lines(again, axis, year_end[0], revenue) >= lines
            )
        }
        if found:
            _take(note, again, found)
            if len(again.printed) > len(note.printed):
                note.printed = again.printed
    # WHAT IS STILL MISSING MAY SPLIT ONE LINE OF THE REVENUE, its contracts with customers, or one
    # part of a list (Xinyi Solar's glass by place, 3,911 m of 4,750 m).
    of_customers = replace(statement, figures=statement.customers) if statement.customers else None
    for part in (of_customers, statement):
        missing = [axis for axis in axes.values() if not _lines(note, axis, year_end[0])]
        if part is None or not missing:
            continue
        again = _read_blocks(
            blocks, vocabulary, part, unit, year_end, axis_prefix, axes, of_a_part=part is statement
        )
        found = {
            axis
            for axis in missing
            if _lines(again, axis, year_end[0])
            or (_places_a_split(again, axis) and not _places_a_split(note, axis))
        }
        _take(note, again, found)
    note.facts = _once(note.facts, axes)
    return Read(note, statement, year_end, pages, unit)


def open_report(document: object) -> Report:
    """A pdfium document as a `Report`."""
    texts = []
    for i in range(len(document)):  # type: ignore[arg-type]
        page = document[i]  # type: ignore[index]
        textpage = page.get_textpage()
        texts.append(str(textpage.get_text_bounded()).replace("\r", ""))
        textpage.close()
        page.close()
    return Report(
        texts, lambda i: [pt.page_lines(c) for c in pt.page_columns(pt.page_words(document, i))]
    )


def _iso(day: str | None) -> tuple[int, int, int] | None:
    if day is None:
        return None
    year, month, of_month = (int(part) for part in day.split("-"))
    return year, month, of_month


def segment_facts_from_pdf(
    body: bytes,
    vocabulary: sn.NoteVocabulary,
    *,
    axis_prefix: str,
    axes: dict[str, str],
    published: str | None = None,
) -> CnParseResult:
    """One annual report's segment note, as `cn_child` returns every report it reads. `published` is
    the day the exchange lists for it (`2026-04-16`)."""
    import pypdfium2 as pdfium

    document = pdfium.PdfDocument(body)
    try:
        found = read(
            open_report(document),
            vocabulary,
            axis_prefix=axis_prefix,
            axes=axes,
            published=_iso(published),
        )
    finally:
        document.close()
    ending = "{:04d}-{:02d}-{:02d}".format(*found.year_end) if found.year_end else None
    return CnParseResult(
        found.note.facts,
        found.pages[0] + 1 if found.pages else None,
        ending,
        "note",
        tuple(found.note.printed),
    )
