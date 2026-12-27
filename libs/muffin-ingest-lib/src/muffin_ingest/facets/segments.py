"""Revenue and profit per business line, from a filing's own XBRL instance.

PORTED AS-IS FROM THE EDGE (`market-refresh/segments.ts`, decided 2026-11-09, Phase 6 decision 2).
Same rules, same output, so the lanes that replace the edge's four segment resources can be checked
row for row against what `security_segment` already holds. Widening any rule comes after the
switch, measured.

WHY A FILING'S INSTANCE. SEC's company facts API strips dimensions: measured 2026-08-28,
`companyconcept` for AAPL revenue returns one value per period and no iPhone. Every filing
publishes its XBRL instance as a separate file (AAPL's 10-Q 0.74 MB, Diageo's 20-F 10.92 MB), and
its contexts carry the dimensions the API drops. DART and NSE publish the same kind of instance;
CNINFO's PDFs are read into the same `SegmentFact` rows by their own reader.

THE AXIS NAME IS DATA. Diageo's split is `ifrs-full:ProductsAndServicesAxis` where Apple's is
`srt:ProductOrServiceAxis`, so the allowlist is `market.segment_axis` (`AxisSpec`) and the concepts
are `market.xbrl_concept` (`ConceptSpec`). Adding a taxonomy is rows.

FAITHFUL TO JAVASCRIPT WHERE IT DECIDES AN ANSWER. Values are floats added in the edge's order, and
never with `sum()`, which compensates since Python 3.12 and can differ from JS in the last place.
The tag regexes are the edge's, ASCII-only, as `\\w` is in JS. Maps iterate in insertion order, as
JS `Map` does. Two axes of equal priority are ordered as ICU's root collation orders ASCII names
(`localeCompare`), approximated by `_collation_key`.

NO NETWORK. Stage 1 fetches; this reads text it is given. The readers at the end are the control
tables every regulator's lane parses with, and the rows every one of them writes.
"""

from __future__ import annotations

import json
import math
import re
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

QUALIFIER = "qualifier"
SUBTOTAL = "subtotal"
RESIDUAL = "residual"


@dataclass(frozen=True, slots=True)
class AxisSpec:
    """One axis worth keeping, from `market.segment_axis`.

    `kind` is `product`, `business` or `geography` for an axis that segments the company, and
    `qualifier` for one that narrows a fact without sub-dividing it
    (`srt:ConsolidationItemsAxis = OperatingSegmentsMember`; Alphabet tags every segment figure with
    one). A fact carrying a qualifier beside its segment axis is still a segment fact; a fact
    carrying an unknown second axis is not.

    `required_member` is a member the axis MUST carry for the fact to be kept, or None for any.
    Korean filings tag every fact with `ConsolidatedAndSeparateFinancialStatementsAxis`, and
    `SeparateMember` is parent-company-only accounts (1,538 consolidated against 1,213 separate
    facts on one DART filing): an open qualifier would reconcile one set against the other.
    """

    axis: str
    kind: str
    priority: int
    required_member: str | None = None


@dataclass(frozen=True, slots=True)
class ConceptSpec:
    """Which concept expresses which metric, from `market.xbrl_concept`.

    `sic_from`/`sic_to` scope a `segment_total_concept` row to an SEC industry range (inclusive);
    None on both applies to every filer. Santander states its business lines as segment
    `GrossProfit`, which for a bank is its total income and for any other company is gross profit,
    not a total of the company.
    """

    metric_code: str
    concept: str
    priority: int
    sic_from: int | None = None
    sic_to: int | None = None

    def applies_to(self, sic: int | None) -> bool:
        """Whether this concept may be read for a filer of SEC industry `sic`."""
        if self.sic_from is None or self.sic_to is None:
            return True
        return sic is not None and self.sic_from <= sic <= self.sic_to


@dataclass(frozen=True, slots=True)
class MemberRole:
    """A member that cannot be a business line, from `market.segment_member_class`.

    The two roles need OPPOSITE treatment. A `subtotal` is dropped outright: a split containing one
    double-counts by construction (Chevron's "aggregation before other operating segments"
    reconciles exactly with `AllOtherSegments` and was served as its business breakdown). A
    `residual` is KEPT, because Chevron's own `depreciation` split needs it to reconcile, but may
    never be the whole of a split (the residual-only rule in `segment_facts_from`).
    """

    member_code: str
    role: str


@dataclass(frozen=True, slots=True)
class SegmentFact:
    """One member's value for one metric and period, with the split it belongs to.

    `parent_axis` / `parent_member` are set for a cell of a cross-tab: Alphabet tags Search,
    YouTube, Network and Subscriptions with the product axis AND `StatementBusinessSegmentsAxis =
    GoogleServices`, and the four sum to Google Services (342,721,000,000), not to the company. A
    reader must never mix the two levels, as it must never mix partitions.

    `reconciled_to` is the figure the split was accepted against: the filing's consolidated value
    for a flat split, the parent member's for a nested one. Without it a guard can only compare
    against a second derivation of the total, and cannot tell a double count from two sources
    disagreeing.

    `partition_id` 1..n numbers the disclosed splits that reconcile; 0 means a subtotal or a member
    that could not be placed, which nothing may aggregate (`assign_partitions`).

    `qualifiers` is the figure's dimensions beyond its axis and parent, as sorted `axis=member`
    pairs joined by `;`, and empty for a figure of a split. A QUALIFIED FIGURE IS KEPT AND NEVER
    PLACED (the user's rule, 2026-12-06: a rule may decide the split, never what is kept): Toyota's
    external and intersegment revenue, a major customer's revenue, a figure on a filer's own axis.
    """

    axis: str
    member_code: str
    metric_code: str
    period_type: str
    period_start: str
    period_ending: str
    value: float
    currency: str | None
    parent_axis: str | None
    parent_member: str | None
    reconciled_to: float | None
    partition_id: int
    qualifiers: str = ""
    #: A figure the reader COMPUTED from figures the filing prints rather than read as printed: a
    #: Chinese bank's segment revenue summed from the components its note lists (the user's
    #: decision, 2026-12-20). Its provider is still the filing's; the parts stay printed.
    computed: bool = False


@dataclass(frozen=True, slots=True)
class Context:
    """A `contextRef`'s explicit dimensions (axis -> member, in document order) and period."""

    dims: dict[str, str]
    start: str | None
    end: str | None
    instant: str | None


@dataclass(frozen=True, slots=True)
class RawFact:
    concept: str
    metric_code: str
    ctx_ref: str
    unit_ref: str | None
    value: float


# ── JavaScript semantics this port depends on ──────────────────────────────────────────────────

#: What JS `String.prototype.trim` removes. Python's `str.strip()` keeps U+FEFF and removes
#: U+001C..U+001F, which JS does not.
_JS_WHITESPACE = "".join(
    map(chr, [0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x20, 0xA0, 0x1680, *range(0x2000, 0x200B)])
) + "".join(map(chr, [0x2028, 0x2029, 0x202F, 0x205F, 0x3000, 0xFEFF]))


def _trim(s: str) -> str:
    return s.strip(_JS_WHITESPACE)


def _add_up(values: Iterable[float]) -> float:
    """`values.reduce((a, v) => a + v, 0)`: left to right, uncompensated."""
    total = 0.0
    for v in values:
        total += v
    return total


#: ICU's root order for ASCII punctuation, which sorts before digits, which sort before letters.
_PUNCTUATION_ORDER = "_-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$"


def _collation_key(s: str) -> tuple[list[tuple[int, int]], list[int]]:
    """`a.localeCompare(b)` for ASCII names: letters case-blind first, lower before upper after."""
    primary: list[tuple[int, int]] = []
    tertiary: list[int] = []
    for ch in s:
        if ch.isascii() and ch.isalpha():
            primary.append((2, ord(ch.lower())))
            tertiary.append(1 if ch.isupper() else 0)
        elif ch.isascii() and ch.isdigit():
            primary.append((1, ord(ch)))
            tertiary.append(0)
        else:
            at = _PUNCTUATION_ORDER.find(ch)
            primary.append((0, at if at >= 0 else len(_PUNCTUATION_ORDER) + ord(ch)))
            tertiary.append(0)
    return primary, tertiary


def text_of(body: bytes) -> str:
    """An instance's bytes as the edge read them (`Response.text()`: UTF-8, BOM dropped)."""
    return body.decode("utf-8-sig", errors="replace")


# ── Reading the instance ───────────────────────────────────────────────────────────────────────

_UNIT = re.compile(r'<[\w-]*:?unit\b[^>]*\bid="([^"]+)"[^>]*>([\s\S]*?)</[\w-]*:?unit>', re.A)
_DIVIDE = re.compile(r"<[\w-]*:?divide\b", re.A)
_MEASURE = re.compile(r"<[\w-]*:?measure\b[^>]*>([\s\S]*?)</[\w-]*:?measure>", re.A)
_ISO_CURRENCY = re.compile(r"iso4217:([A-Z]{3})", re.A)
_CONTEXT = re.compile(
    r'<[\w-]*:?context\b[^>]*\bid="([^"]+)"[^>]*>([\s\S]*?)</[\w-]*:?context>', re.A
)
_EXPLICIT_MEMBER = re.compile(
    r'<[\w-]*:?explicitMember\b[^>]*\bdimension="([^"]+)"[^>]*>([\s\S]*?)</[\w-]*:?explicitMember>',
    re.A,
)
_START = re.compile(r"<[\w-]*:?startDate\b[^>]*>([\s\S]*?)</", re.A)
_END = re.compile(r"<[\w-]*:?endDate\b[^>]*>([\s\S]*?)</", re.A)
_INSTANT = re.compile(r"<[\w-]*:?instant\b[^>]*>([\s\S]*?)</", re.A)
_FACT = re.compile(r"<([\w-]+:[\w.-]+)\b([^>]*)>([^<]*)</\1>", re.A)
_CONTEXT_REF = re.compile(r'\bcontextRef="([^"]+)"', re.A)
_UNIT_REF = re.compile(r'\bunitRef="([^"]+)"', re.A)
_NUMBER = re.compile(r"-?\d+(\.\d+)?", re.A)
_DATE_ONLY = re.compile(r"\d{4}-\d{2}-\d{2}", re.A)


def _local(tag: str) -> str:
    """Strip any namespace prefix: `xbrli:context` and `context` are the same element."""
    return tag.split(":", 1)[1] if ":" in tag else tag


def _first(pattern: re.Pattern[str], text: str) -> str | None:
    m = pattern.search(text)
    return None if m is None else _trim(m.group(1))


def parse_units(xml: str) -> dict[str, str | None]:
    """`unitRef` -> ISO currency, or None for anything that is not money.

    A filer reports in its own currency and the unit is where it arrives (Diageo in USD, Novo
    Nordisk in DKK), so it is never defaulted. A `divide` unit (a ratio) and `shares` are not money,
    so a per-share figure can never be stored as an amount.
    """
    out: dict[str, str | None] = {}
    for m in _UNIT.finditer(xml):
        unit_id, body = m.group(1), m.group(2)
        if _DIVIDE.search(body):
            out[unit_id] = None
            continue
        measure = _first(_MEASURE, body)
        iso = None if measure is None else _ISO_CURRENCY.fullmatch(measure)
        out[unit_id] = None if iso is None else iso.group(1)
    return out


def parse_contexts(xml: str) -> dict[str, Context]:
    """`contextRef` -> its explicit dimensions and period.

    A `typedMember` is ignored: its value is an arbitrary XML fragment, not a member this schema
    could ever map to a concept.
    """
    out: dict[str, Context] = {}
    for m in _CONTEXT.finditer(xml):
        ctx_id, body = m.group(1), m.group(2)
        dims: dict[str, str] = {}
        for d in _EXPLICIT_MEMBER.finditer(body):
            dims[_trim(d.group(1))] = _trim(d.group(2))
        out[ctx_id] = Context(
            dims=dims,
            start=_first(_START, body),
            end=_first(_END, body),
            instant=_first(_INSTANT, body),
        )
    return out


_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()


def _days_since_epoch(value: str) -> float | None:
    """`Date.parse(value) / 86_400_000`. A date is UTC midnight; so is a time with no offset,
    because the edge's container ran in UTC."""
    try:
        if _DATE_ONLY.fullmatch(value):
            return float(date.fromisoformat(value).toordinal() - _EPOCH_ORDINAL)
        moment = datetime.fromisoformat(value)
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.timestamp() / 86_400


def period_type_for(start: str, end: str) -> str | None:
    """A duration -> `quarter` (84-98 days) or `annual` (358-372), else None.

    A window, because a 52/53-week calendar makes a quarter 84-98 days and a year 358-372. Anything
    else, a nine-month year-to-date figure above all, is REJECTED rather than rounded: storing nine
    months as a quarter is the 4x error `security_statement`'s key exists to prevent.
    """
    a, b = _days_since_epoch(start), _days_since_epoch(end)
    if a is None or b is None:
        return None
    days = b - a
    if 84 <= days <= 98:
        return "quarter"
    if 358 <= days <= 372:
        return "annual"
    return None


def parse_facts(xml: str, concepts: Iterable[ConceptSpec]) -> list[RawFact]:
    """Every numeric fact whose concept maps to a metric.

    A fact with no value, or a non-numeric one, is DROPPED rather than coerced. That is what handles
    `xsi:nil`, which asserts an absence and would put a fabricated zero beside real revenue if read
    as 0.
    """
    by_concept: dict[str, ConceptSpec] = {}
    for c in concepts:
        prev = by_concept.get(c.concept)
        if prev is None or c.priority > prev.priority:
            by_concept[c.concept] = c
    out: list[RawFact] = []
    for m in _FACT.finditer(xml):
        tag, attrs, text = m.group(1), m.group(2), m.group(3)
        spec = by_concept.get(_local(tag))
        if spec is None:
            continue
        ctx_ref = _CONTEXT_REF.search(attrs)
        if ctx_ref is None:
            continue
        raw = _trim(text)
        if raw == "" or not _NUMBER.fullmatch(raw):
            continue
        unit_ref = _UNIT_REF.search(attrs)
        out.append(
            RawFact(
                concept=_local(tag),
                metric_code=spec.metric_code,
                ctx_ref=ctx_ref.group(1),
                unit_ref=None if unit_ref is None else unit_ref.group(1),
                value=float(raw),
            )
        )
    return out


def numeric_facts(xml: str) -> list[tuple[str, str, str | None, float]]:
    """Every numeric fact as (concept local name, contextRef, unitRef, value), WHATEVER ITS
    CONCEPT, dropped as `parse_facts` drops. For a reader that must see concepts no vocabulary
    names: a Korean bank tags each line of its segment table on its own filer extension
    (`facets.dart.bank_total_income`)."""
    out: list[tuple[str, str, str | None, float]] = []
    for m in _FACT.finditer(xml):
        tag, attrs, text = m.group(1), m.group(2), m.group(3)
        ctx_ref = _CONTEXT_REF.search(attrs)
        raw = _trim(text)
        if ctx_ref is None or raw == "" or not _NUMBER.fullmatch(raw):
            continue
        unit_ref = _UNIT_REF.search(attrs)
        out.append(
            (
                _local(tag),
                ctx_ref.group(1),
                None if unit_ref is None else unit_ref.group(1),
                float(raw),
            )
        )
    return out


# ── Which members form one disclosed split ─────────────────────────────────────────────────────

#: Beyond this many members the subset search is abandoned and every member is left unplaced. That
#: is the honest failure: the facts are still stored, only not claimed to reconcile.
MAX_MEMBERS = 18
#: How close a split must come to its total, RELATIVELY. Alphabet's FY2025 segments sum to
#: 402,963,000,000 against a consolidated 402,836,000,000 (a 0.032% reconciling item), while the
#: errors guarded against are integer multiples: a doubled split is 100% out, a subtotal beside its
#: children ~70%. Half a percent separates them by two orders of magnitude.
TOLERANCE_FRACTION = 0.005
#: A floor, so a tiny total is not matched by anything.
TOLERANCE_FLOOR = 1.0


def _tolerance(total: float, fraction: float = TOLERANCE_FRACTION) -> float:
    """`Math.max(1, Math.abs(total) * 0.005)`, which is NaN for a NaN total, as in JS."""
    if math.isnan(total):
        return math.nan
    return max(TOLERANCE_FLOOR, abs(total) * fraction)


def assign_partitions(
    members: Sequence[tuple[str, float]],
    total: float,
    fraction: float = TOLERANCE_FRACTION,
    *,
    exact_first: bool = True,
) -> dict[str, int]:
    """(member code, value) pairs -> partition per member: 1..n for each maximal split that sums to
    `total`, 0 for whatever is left.

    MEASURED, Amazon H1-2025: the product axis carries a seven-member split AND a Product/Service
    split each summing to 323,369, and the business axis a three-member one. Summing an axis doubles
    the company's revenue and summing every member triples it, silently. Apple's product members
    decompose `ProductMember` only, so the split that reconciles mixes extensions with a standard
    member ({iPhone, iPad, Mac, Wearables, Service}): neither "prefer extension members" nor "take
    the deepest" survives it. The filing states its own consolidated figure, so the answer is local:
    a partition is a maximal set of members summing to it, numbered in the order found.

    `fraction` is how close is close enough. XBRL facts are rounded to millions, hence 0.5%; a
    CNINFO table is stated to the fen, and passes its own (`cn_pdf.TOLERANCE_FRACTION`).

    `exact_first` off is the largest set that comes near, whether or not another adds up exactly.
    """
    out = {code: 0 for code, _ in members}
    if not members or not math.isfinite(total):
        return out
    # The common case by far: one clean split and no subtotals.
    tol = _tolerance(total, fraction)
    sum_all = _add_up(value for _, value in members)
    near = tol if len(members) > MAX_MEMBERS else min(tol, TOLERANCE_FLOOR)
    if abs(sum_all - total) <= near:
        for code, _ in members:
            out[code] = 1
        return out
    if len(members) > MAX_MEMBERS:
        return out

    remaining = list(members)
    partition = 0
    while remaining:
        best = _max_subset_summing_to(remaining, total, fraction, exact_first=exact_first)
        if best is None:
            break
        partition += 1
        for i in best:
            out[remaining[i][0]] = partition
        chosen = set(best)
        remaining = [m for i, m in enumerate(remaining) if i not in chosen]
    return out


_GENERATED = re.compile(r":udf_", re.I)


def _is_generated(member_code: str) -> bool:
    """A member code a filing generated rather than named.

    Korean filers emit `entity00144164:udf_NOTE_20231114182510391Member` beside
    `entity00144164:LpgSalesMemberOfProductsAndServices` for the same line and value: two complete,
    equally valid splits. Both are stored; this only decides which tied split is partition 1, and
    "LPG sales" is worth more than a timestamp. A preference among equals, never a rewrite.
    """
    return _GENERATED.search(member_code) is not None


def _rounded_to(members: Sequence[tuple[str, float]], total: float) -> float:
    """The power of ten every figure is stated to: 1e6 for a table in millions, 1 otherwise."""
    unit = 1
    figures = [abs(v) for v in (total, *(v for _, v in members)) if v]
    while figures and all(v % (unit * 10) == 0 for v in figures):
        unit *= 10
    return float(unit)


def _max_subset_summing_to(
    members: Sequence[tuple[str, float]],
    target: float,
    fraction: float = TOLERANCE_FRACTION,
    *,
    exact_first: bool = True,
) -> list[int] | None:
    """Indices of the largest subset summing to `target`, or None. Bounded by `MAX_MEMBERS`.

    WHERE A SET ADDS UP EXACTLY, ONE THAT ONLY COMES CLOSE GIVES WAY TO IT. Half a percent of a
    large total is a whole line of it, so the largest set within the tolerance can hold the wrong
    one of two lines (HP's FY2018 regions took the US's 20,602 for EMEA's 20,470; SpaceX's products
    took `Product`, 430, for `Advertising`, 454) or one too many (Smithfield's intersegment sales).
    An exact set of FEWER lines, not all of them in the largest one, is another split of the total
    (`Product` and `Service`) and never takes its place. And a line is dropped only where rounding
    cannot explain the difference: three lines in tenths of a million may miss their total by 0.1,
    and the third may be 0.1.

    The edge enumerated every mask from 1 upwards and kept the first with the most members, then the
    fewest generated codes. The sums are built per mask in one pass, `sums[m] = sums[m without its
    highest bit] + that member's value`, which adds the members in ascending index order exactly as
    the edge's inner loop did, so a float sum lands on the same bits.
    """
    n = len(members)
    sums = [0.0]
    generated = [0]
    for code, value in members:
        g = 1 if _is_generated(code) else 0
        sums += [s + value for s in sums]
        generated += [x + g for x in generated]
    tol = _tolerance(target, fraction)
    qualifying = [mask for mask in range(1, 1 << n) if not abs(sums[mask] - target) > tol]
    if not qualifying:
        return None
    exact = {mask for mask in qualifying if abs(sums[mask] - target) <= TOLERANCE_FLOOR}

    # More members wins, then an exact sum; among equals the split a human can read wins; among
    # those, the first found.
    def rank(mask: int) -> tuple[int, bool, int, int]:
        return -mask.bit_count(), exact_first and mask not in exact, generated[mask], mask

    best = min(qualifying, key=rank)
    apart = abs(sums[best] - target)
    unexplained = apart > best.bit_count() / 2 * _rounded_to(members, target)
    if best not in exact and unexplained and exact_first:
        within = [mask for mask in exact if mask & best == mask and mask.bit_count() > 1]
        best = min(within, key=rank, default=best)
    return [i for i in range(n) if best >> i & 1]


# ── The whole pipeline for one filing ──────────────────────────────────────────────────────────


@dataclass(slots=True, eq=False)
class _Candidate:
    """A segment fact before it is placed. Identity matters: a marginal is recognised by object."""

    axis: str
    member_code: str
    parent_axis: str | None
    parent_member: str | None
    concept: str
    metric_code: str
    period_type: str
    period_start: str
    period_ending: str
    value: float
    currency: str | None
    #: The qualifier axes this fact carries, sorted and joined (`qualifier_key`).
    qualifier: str
    #: Every dimension beyond the axis and parent, as `SegmentFact.qualifiers` spells them: what
    #: the fact is stored under when another fact of the same member takes its place in the split.
    rest: str = ""
    #: A sum of ours over cells of ONE row or column of a grid: that row, as (axis, member).
    within: tuple[str, str] | None = None
    #: How many cells it adds up that may count one another.
    cells: int = 1


def _member_key(c: _Candidate, axis: str | None, member: str) -> str:
    """One flat member's figure for the metric and period of `c`."""
    return f"{axis}|{member}|{c.metric_code}|{c.period_type}|{c.period_start}|{c.period_ending}"


def _key(metric: str, period_type: str, start: str, end: str) -> str:
    return f"{metric}|{period_type}|{start}|{end}"


def _first_defined(*values: float | None) -> float | None:
    """JS `a ?? b ?? c`: the first that is not None, zero included."""
    for v in values:
        if v is not None:
            return v
    return None


def segment_facts_from(
    xml: str,
    axes: Iterable[AxisSpec],
    concepts: Iterable[ConceptSpec],
    member_roles: Iterable[MemberRole] = (),
    geography: Collection[str] = (),
    extra_facts: Sequence[RawFact] = (),
) -> list[SegmentFact]:
    """Instance text -> segment facts, partitioned, and every other dimensioned figure kept.

    `extra_facts` are figures a caller derived from the same instance, read as if the filing had
    tagged them (a Korean bank's total income, `facets.dart.bank_total_income`).

    A fact takes part in a split only when, after removing qualifier axes, one or two allowlisted
    segment axes remain, no unknown axis does, and every pinned qualifier carries its member. That
    keeps `FairValueByFairValueHierarchyLevelAxis` and `StatementEquityComponentsAxis` out of a
    split: Apple's instance carries 206 dimensioned facts of which 44 are segmentations.

    EVERY OTHER DIMENSIONED FIGURE OF A SEGMENT METRIC IS KEPT, at partition 0 and with its other
    dimensions in `qualifiers` (the user's rule, 2026-12-06). Measured over each SEC filer's newest
    annual instance, about 66,000 such figures were dropped against ~96,500 stored: a major
    customer's revenue, an intersegment column, a figure on a filer's own axis. They never take part
    in partitioning, so no split this function places changes because of them:
      * a segment axis (or two) plus an unknown or mismatched qualifier dimension: the segment axes
        are the axis and parent, every other dimension a qualifier;
      * three or more segment axes: the finest is the axis, the next the parent, the rest
        qualifiers;
      * a subtotal member: kept as it is, at partition 0 (a split containing one double-counts);
      * no segment axis at all (major customers, acquisitions, legal entities, a qualifier-only
        total such as an elimination): the dimension that sorts first is the axis, the rest
        qualifiers;
      * a second fact for a member that differs only in its qualifiers (an intersegment column
        beside the external one): the first in document order takes part, unless another column
        states the company and that one does not (`_company_columns`), and the other is kept under
        its qualifiers.

    `geography` names the members that are places (`segment_member` rows of kind geography; a
    `country:` member always is). A split that mixes places with business lines on one axis and
    misses its total is replaced by a one-kind subset that states it exactly (`_one_kind`).
    """
    axes = list(axes)
    concepts = list(concepts)
    roles = list(member_roles)
    places = frozenset(geography)
    subtotals = {r.member_code for r in roles if r.role == SUBTOTAL}
    residuals = {r.member_code for r in roles if r.role == RESIDUAL}
    units = parse_units(xml)
    contexts = parse_contexts(xml)
    facts = [*parse_facts(xml, concepts), *extra_facts]

    kind_of = {a.axis: a.kind for a in axes}
    pinned = tuple(
        (a.axis, a.required_member) for a in axes if a.kind == QUALIFIER and a.required_member
    )
    priority_of_axis = {a.axis: a.priority for a in axes}
    required_member_of = {a.axis: a.required_member for a in axes}
    priority_of: dict[str, int] = {}
    for spec in concepts:
        prev = priority_of.get(spec.concept)
        if prev is None or spec.priority > prev:
            priority_of[spec.concept] = spec.priority

    def is_segment(axis: str) -> bool:
        kind = kind_of.get(axis)
        return kind is not None and kind != QUALIFIER

    def qualifier_key(dims: Iterable[tuple[str, str]]) -> str:
        """A fact's qualifier context, sorted (XBRL promises no dimension order) and joined.

        Ignored when deciding WHETHER a fact is a segment fact, and essential to what it reconciles
        TO. Samsung's FY2024 filing states four Revenue facts with no segment axis: Consolidated
        300.87T, Consolidated + OperatingSegments 329.39T (what the divisions sum to), Consolidated
        + MaterialReconcilingItems -28.52T and Separate 209.05T. Keyed on (metric, period) alone
        they share a slot, and the winner was the elimination.
        """
        return "|".join(sorted(f"{a}={m}" for a, m in dims if kind_of.get(a) == QUALIFIER))

    # key -> (the undimensioned figure, the priority of its concept). Priority, not document order:
    # `Revenues` and `RevenueFromContractWithCustomerExcludingAssessedTax` can both be stated and
    # differ, and `security-xbrl` resolves that by `xbrl_concept.priority`.
    totals: dict[str, tuple[float, int]] = {}
    # The same totals by the concept that stated them, so a split reconciles against its OWN concept
    # first. SK Gas states `Revenue` 7,095,902,060,317 and `RevenueFromContractsWithCustomers`
    # 7,050,068,258,000 for FY2024 and splits the second; against the first it is 0.65% short.
    totals_by_concept: dict[str, float] = {}
    # (concept, metric, period) keys stated more than once with different values, so the concept
    # alone cannot name a target. Refusing beats handing a split whichever fact was parsed last.
    ambiguous_concept: set[str] = set()
    totals_by_qualifier: dict[str, tuple[float, int]] = {}
    totals_by_concept_qualifier: dict[str, float] = {}
    # `axis|metric|periodType|start|end` -> (qualifier member -> value), for facts with no segment
    # dimension and exactly one qualifier: the columns a segment column's total is derived from.
    qualifier_member_totals: dict[str, dict[str, float]] = {}
    # What the filing states with no dimension at all: by concept, the highest-priority concept's,
    # and the largest, which is the company's (total revenue is never less than revenue from
    # contracts). A column is measured against these (`_company_columns`).
    undimensioned: dict[str, float] = {}
    #: Every total stated, whatever its qualifiers: no figure of a segment.
    every_total: dict[str, list[float]] = {}
    stated_plainly: dict[str, tuple[float, int]] = {}
    whole: dict[str, float] = {}
    candidates: list[_Candidate] = []
    # Figures no split may use, stored as the filing states them (the docstring's list).
    kept: list[SegmentFact] = []
    # Cells of "all reportable segments", read as members of their other axis, each with the kept
    # row it would replace (`_company_columns`).
    through_subtotal: list[tuple[_Candidate, SegmentFact]] = []
    # What the filing states for such a total by itself, by concept, period and its dimensions.
    of_subtotal: dict[tuple[str, str, str], float] = {}

    def order_segments(segs: list[tuple[str, str]]) -> list[tuple[str, str]]:
        """Finest axis first (higher `segment_axis.priority`), then by name."""
        return sorted(segs, key=lambda am: (-priority_of_axis.get(am[0], 0), _collation_key(am[0])))

    def keep(
        f: RawFact,
        dims: list[tuple[str, str]],
        segs: list[tuple[str, str]],
        period_type: str,
        start: str,
        end: str,
        currency: str,
    ) -> None:
        if segs:
            ordered = order_segments(segs)
            axis, member = ordered[0]
            parent = ordered[1] if len(ordered) > 1 else None
        else:
            axis, member = sorted(dims, key=lambda am: _collation_key(am[0]))[0]
            parent = None
        used = {axis} | ({parent[0]} if parent else set())
        kept.append(
            SegmentFact(
                axis=axis,
                member_code=member,
                metric_code=f.metric_code,
                period_type=period_type,
                period_start=start,
                period_ending=end,
                value=f.value,
                currency=currency,
                parent_axis=parent[0] if parent else None,
                parent_member=parent[1] if parent else None,
                reconciled_to=None,
                partition_id=0,
                qualifiers=qualifiers_of(d for d in dims if d[0] not in used),
            )
        )

    for f in facts:
        ctx = contexts.get(f.ctx_ref)
        if ctx is None:
            continue
        # AN INSTANT IS A STOCK and belongs here too: rejecting instants drops every balance-sheet
        # segmentation.
        is_instant = ctx.instant is not None
        start = ctx.instant if is_instant else ctx.start
        end = ctx.instant if is_instant else ctx.end
        if not start or not end:
            continue
        period_type = "instant" if is_instant else period_type_for(start, end)
        if period_type is None:
            continue
        currency = None if f.unit_ref is None else units.get(f.unit_ref)
        if currency is None:
            continue

        dims = list(ctx.dims.items())
        segs = [(a, m) for a, m in dims if is_segment(a)]
        # A SUBTOTAL IS NOT A SEGMENT, kept out of partitioning: a subtotal plus a residual can
        # reconcile perfectly and would then BE the chosen partition. Its figure is still kept.
        unknown = [a for a, _ in dims if a not in kind_of]
        wrong_member = any(
            (req := required_member_of.get(a)) is not None and req != m for a, m in dims
        )
        if any(m in subtotals for _, m in segs):
            keep(f, dims, segs, period_type, start, end, currency)
            named = [(a, m) for a, m in segs if m not in subtotals]
            if len(segs) == 1 and not unknown and not wrong_member:
                stated_for = f.concept, _key(f.metric_code, period_type, start, end)
                of_subtotal.setdefault((*stated_for, qualifiers_of(dims)), f.value)
            if len(segs) == 2 and len(named) == 1 and not unknown and not wrong_member:
                axis, member = named[0]
                through_subtotal.append(
                    (
                        _Candidate(
                            axis=axis,
                            member_code=member,
                            parent_axis=None,
                            parent_member=None,
                            concept=f.concept,
                            metric_code=f.metric_code,
                            period_type=period_type,
                            period_start=start,
                            period_ending=end,
                            value=f.value,
                            currency=currency,
                            qualifier=qualifier_key(dims),
                            rest=qualifiers_of(d for d in dims if d[0] != axis),
                        ),
                        kept[-1],
                    )
                )
            continue
        # RECORDED BEFORE THE PIN REJECTS IT: an elimination must never be a segment MEMBER, and
        # must stay available as arithmetic. Equinor states the consolidated 106,462m and an
        # elimination of -42,421m, and 106,462 - (-42,421) = 148,883m is what its segments sum to.
        if not segs and len(dims) == 1 and kind_of.get(dims[0][0]) == QUALIFIER:
            axis, member = dims[0]
            bucket_key = f"{axis}|{_key(f.metric_code, period_type, start, end)}"
            qualifier_member_totals.setdefault(bucket_key, {})[member] = f.value

        if wrong_member:
            keep(f, dims, segs, period_type, start, end, currency)
            continue
        # AN UNKNOWN AXIS DISQUALIFIES THE FACT FROM A SPLIT, before it can be mistaken for a total
        # below. The figure is kept.
        if unknown:
            keep(f, dims, segs, period_type, start, end, currency)
            continue

        if not segs:
            # The filing's own figure: "no SEGMENT dimension", not "no dimension". A Korean filing
            # tags every fact with a qualifier, so nothing in it is literally undimensioned.
            k = _key(f.metric_code, period_type, start, end)
            priority = priority_of.get(f.concept, 0)
            held = totals.get(k)
            if held is None or priority > held[1]:
                totals[k] = (f.value, priority)
            ck = f"{f.concept}|{k}"
            every_total.setdefault(k, []).append(f.value)
            # THE COMPANY'S FIGURE IS THE ONE WITH NO DIMENSION, when the filing states one: Emerson
            # states its eliminations' total (-3 m) first and under the same concept.
            if not dims:
                undimensioned.setdefault(ck, f.value)
                whole[k] = max(f.value, whole.get(k, f.value))
                plainly = stated_plainly.get(k)
                if plainly is None or priority > plainly[1]:
                    stated_plainly[k] = (f.value, priority)
            prior = totals_by_concept.get(ck)
            if prior is not None and prior != f.value:
                ambiguous_concept.add(ck)
            totals_by_concept[ck] = f.value
            qual = qualifier_key(dims)
            qk = f"{qual}|{k}"
            held_q = totals_by_qualifier.get(qk)
            if held_q is None or priority > held_q[1]:
                totals_by_qualifier[qk] = (f.value, priority)
            totals_by_concept_qualifier[f"{f.concept}|{qual}|{k}"] = f.value
            # A QUALIFIER-ONLY TOTAL IS A FIGURE TOO (an elimination, a gross segment total, a
            # parent-only figure). An undimensioned one is the company's statement, not a segment.
            if dims:
                keep(f, dims, segs, period_type, start, end, currency)
            continue
        if len(segs) > 2:
            keep(f, dims, segs, period_type, start, end, currency)
            continue

        # TWO SEGMENT AXES IS A CROSS-TAB CELL. The finer axis (higher `segment_axis.priority`) is
        # the member and the coarser its parent: Alphabet lists product lines WITHIN Google
        # Services.
        ordered = order_segments(segs) if len(segs) == 2 else segs
        used = {am[0] for am in ordered}
        candidates.append(
            _Candidate(
                axis=ordered[0][0],
                member_code=ordered[0][1],
                parent_axis=ordered[1][0] if len(ordered) > 1 else None,
                parent_member=ordered[1][1] if len(ordered) > 1 else None,
                concept=f.concept,
                metric_code=f.metric_code,
                period_type=period_type,
                period_start=start,
                period_ending=end,
                value=f.value,
                currency=currency,
                qualifier=qualifier_key(dims),
                rest=qualifiers_of(d for d in dims if d[0] not in used),
            )
        )

    def yields(rest: str) -> bool:
        """A figure yields when ANY of its qualifiers is a yielding axis: Trimble states its
        regions under `ConsolidationItemsAxis` (gross of intersegment sales), a qualifier that
        does not yield, and they are still the plain figures a concentration country yields to."""
        return bool(rest) and any(
            priority_of_axis.get(pair.split("=", 1)[0], 0) < 0 for pair in rest.split(";")
        )

    company_totals = totals | stated_plainly

    def total_for(
        cands: Sequence[_Candidate],
        held: dict[str, tuple[float, int]],
        flat_value: dict[str, float] | None = None,
    ) -> float | None:
        return _target(
            cands,
            totals=held,
            totals_by_concept=totals_by_concept,
            ambiguous_concept=ambiguous_concept,
            totals_by_qualifier=totals_by_qualifier,
            totals_by_concept_qualifier=totals_by_concept_qualifier,
            qualifier_member_totals=qualifier_member_totals,
            flat_value=flat_value or {},
            pinned=pinned,
        )

    def split_against(
        cands: Sequence[_Candidate], target: float | None
    ) -> tuple[float, dict[str, int]] | None:
        """`target` and the split of it these figures state, or None where it is no total."""
        # A REVENUE TOTAL IS POSITIVE. A filing can tag a contra or adjustment line with a revenue
        # concept and a negative or zero value, and a split "reconciling" to it is not a split of
        # the company: measured 2026-11-21, 3,576 revenue splits were stored against a total <= 0
        # (Radiant Logistics, -103,000; Univest, a 337 m split against -9.2 m). Revenue only:
        # segment operating income legitimately reconciles to a loss.
        if target is None or (cands[0].metric_code == "revenue" and not target > 0):
            return None
        placement = assign_partitions([(c.member_code, c.value) for c in cands], target)
        # ONLY ON AN AXIS THAT IS NOT GEOGRAPHY. There every member is a place whether or not
        # `segment_member` resolves it, so partial resolution would make a regional split look
        # mixed, and a US / non-US pair could replace it.
        if kind_of.get(cands[0].axis) != "geography":
            placement = _one_kind(cands, target, placement, places)
        return target, placement

    def of_the_company(
        cands: Sequence[_Candidate], first: tuple[float, dict[str, int]] | None
    ) -> tuple[float, dict[str, int]] | None:
        """The split these figures state of the company's own figure, the one with no dimension,
        unless they bear out `first` better, the total filed first (`_evidence`).

        Emerson files its eliminations' total (-3 m) first, and the total its segments' column would
        have by subtraction is nothing. GE files its segments' (86,778 m for FY2019): twelve
        products state it, and only a chance mix of them and "products" comes near the company's
        90,221 m."""
        c = cands[0]
        plain = company_totals.get(
            _key(c.metric_code, c.period_type, c.period_start, c.period_ending)
        )
        best: tuple[float, dict[str, int]] | None = None
        for found in (
            split_against(cands, total_for(cands, company_totals)),
            split_against(cands, None if plain is None else plain[0]),
            first,
        ):
            if found is not None and (
                best is None or _evidence(cands, found) > _evidence(cands, best)
            ):
                best = found
        return best

    def reconciles_to(cands: Sequence[_Candidate]) -> float | None:
        """The total a flat bucket reaches as it stands, or None when it reaches none."""
        found = of_the_company(cands, split_against(cands, total_for(cands, totals)))
        return found[0] if found is not None and _placed_figures(cands, found[1]) >= 2 else None

    def own_row(cands: Sequence[_Candidate]) -> tuple[float, dict[str, int]] | None:
        """The split of what the filing states for the row that adds up all these sums of ours,
        where that is the company or nearly: National Fuel Gas's products come to 3,012 m for 2022,
        the total of its segments, and its revenue of 2,186 m is after 826 m lost on hedges."""
        c = cands[0]
        plain = company_totals.get(
            _key(c.metric_code, c.period_type, c.period_start, c.period_ending)
        )
        if plain is None or c.parent_member is not None or c.metric_code not in _ADDS_UP:
            return None
        for v in _figures_of_its_row(cands, stated_at):
            if _NEARLY_THE_COMPANY * plain[0] < v < 2 * plain[0]:
                found = split_against(cands, v)
                if found is not None and _split(found[1]):
                    return found
        return None

    # EVERY FIGURE A FLAT MEMBER IS STATED AT, in document order: a cell adds up to its parent in
    # one of the parent's columns, and which of them takes part in the split says nothing about it.
    stated_at: dict[str, list[float]] = {}
    for c in candidates:
        if c.parent_member is None:
            stated_at.setdefault(_member_key(c, c.axis, c.member_code), []).append(c.value)

    # The columns that state the company where the first one does not, and the total each states.
    company: dict[tuple[str, str], tuple[float, dict[str, int]]] = {}
    for column, total, column_placement, replaced in _company_columns(
        candidates, through_subtotal, undimensioned, whole, yields, reconciles_to, of_subtotal
    ):
        first = column[0]
        bucket = _key(first.metric_code, first.period_type, first.period_start, first.period_ending)
        company[first.axis, bucket] = (total, column_placement)
        chosen_ids = {id(c) for c in column}
        members = {c.member_code: c for c in column}
        # The column goes first, so the rule below takes it and keeps every other figure of its
        # members under its qualifiers. A member the column does not state takes no part.
        # A FIGURE WHOSE KEY THE COLUMN TAKES IS KEPT UNDER ITS CONCEPT: MDU states a segment's
        # revenue from contracts and its total revenue under the same qualifiers.
        rest_of: list[_Candidate] = []
        for c in candidates:
            if id(c) in chosen_ids:
                continue
            same_bucket = (
                c.axis == first.axis
                and c.parent_member is None
                and _key(c.metric_code, c.period_type, c.period_start, c.period_ending) == bucket
            )
            taken_by = members.get(c.member_code)
            if not same_bucket:
                rest_of.append(c)
            elif taken_by is None:
                kept.append(_kept_row(c))
            elif c.rest and c.rest != taken_by.rest:
                rest_of.append(c)
            elif c.value != taken_by.value:
                kept.append(replace(_kept_row(c), qualifiers=_under_concept(c)))
        candidates = [*column, *rest_of]
        gone = {id(row) for row in replaced}
        kept = [row for row in kept if id(row) not in gone]
    # The same for a grid: its cells go first, and the ones filed before them are kept under their
    # qualifiers.
    ahead = _company_grids(candidates, company_totals, every_total, yields)
    moved = {id(c) for c in ahead}
    candidates = [*ahead, *(c for c in candidates if id(c) not in moved)]

    # A filing can state one fact twice at different `decimals`; keep the first, or the member is
    # counted twice inside its own partition. A SECOND FACT THAT DIFFERS IN ITS QUALIFIERS is a
    # different figure (an intersegment column beside the external one): the first in document
    # order takes part in the split, as it always has, and the other is kept under its qualifiers.
    # One that differs in its CONCEPT alone is kept under that: a segment's revenue from contracts
    # beside its total revenue.
    # A QUALIFIER AXIS AT NEGATIVE PRIORITY YIELDS to a plain figure, whatever the order: a
    # concentration benchmark is the concentration note's device, and Markel states its Markel
    # Ventures revenue plainly (578,756k) and again under `RevenueFromContractWithCustomerMember`
    # (555,042k), the qualified one first. Taking the first placed the narrower figure and dropped
    # the plain one outright (measured 2026-12-20). Other qualifiers keep document order: Chevron's
    # `ConsolidationItemsAxis` segment revenue is gross of intersegment sales, comes first, and is
    # the split the stock page labels as the filing's own total. The yielding one is kept under
    # its qualifiers.
    seen: dict[str, int] = {}
    unique: list[_Candidate] = []

    def keep_qualified(c: _Candidate) -> None:
        kept.append(_kept_row(c))

    for c in candidates:
        k = (
            f"{c.axis}|{c.member_code}|{c.parent_member or ''}|{c.metric_code}|"
            f"{c.period_type}|{c.period_ending}"
        )
        at = seen.get(k)
        if at is None:
            seen[k] = len(unique)
            unique.append(c)
            continue
        first = unique[at]
        if yields(first.rest) and not yields(c.rest):
            unique[at] = c
            keep_qualified(first)
            continue
        if c.rest and c.rest != first.rest:
            keep_qualified(c)
        elif c.concept != first.concept and abs(c.value - first.value) > _tolerance(first.value):
            kept.append(replace(_kept_row(c), qualifiers=_under_concept(c)))

    # A cross-tab summed both ways (below) is built from EVERY figure, the yielding ones included:
    # built after they are set aside, a parent stated only under a benchmark looks unstated and is
    # summed back in under that benchmark. Markel FY2024 then gained a synthetic `mkl:OtherMember`
    # of 107m beside its six plain business lines, and the split lost Insurance and Reinsurance.
    def judged(cands: Sequence[_Candidate], strictly: bool = False) -> _Judged:
        """How well these figures bear out the filing's total, and which of them make it up.

        `strictly`: only where they add up to it, and not where they merely all come near."""
        found = (
            of_the_company(cands, split_against(cands, total_for(cands, totals))) if cands else None
        )
        if found is None or not _split(found[1]):
            return (False, 0), frozenset()
        served = [c for c in cands if c.value and found[1].get(c.member_code) == 1]
        off = abs(_add_up(c.value for c in served) - found[0])
        if strictly and off > _tolerance(found[0], ONE_KIND_EXACT):
            return (False, 0), frozenset()
        return _evidence(cands, found), frozenset(_split(found[1]))

    marginals = _marginals(unique, yields, judged)
    synthetic = set(marginals)
    unique.extend(marginals)

    # …AND ON AN AXIS AND PERIOD WITH PLAIN FIGURES, A YIELDING ONE TAKES NO PART AT ALL: it
    # measures something else (revenue from contracts with customers, a concentration country).
    # Markel FY2024 adds `mkl:OtherMember` (107m, stated only under the benchmark) to its six plain
    # business lines, and the search then found a subset leaving out Insurance and Reinsurance;
    # IBM's concentration countries displaced its three regions (measured 2026-12-20). Where an
    # axis and period carry only yielding figures (MSC's countries) they are the split. A yielding
    # MARGINAL set aside here is ours, not the filing's, so it is dropped rather than kept.
    plain = {
        (c.axis, c.parent_member, c.metric_code, c.period_type, c.period_ending)
        for c in unique
        if not yields(c.rest)
    }
    taking_part: list[_Candidate] = []
    for c in unique:
        if yields(c.rest) and (
            (c.axis, c.parent_member, c.metric_code, c.period_type, c.period_ending) in plain
        ):
            if c not in synthetic:
                keep_qualified(c)
        else:
            taking_part.append(c)
    unique = taking_part

    # THE SPLIT IS A PROPERTY OF (AXIS, PERIOD END): learned from whichever bucket reconciles, and
    # applied to every bucket on that axis and date, which is what makes segment ASSETS usable at
    # all (they never sum to consolidated assets). A cross-tab cell is grouped within its parent.
    groups: dict[str, list[_Candidate]] = {}
    for c in unique:
        g = (
            f"{c.axis}|{c.period_ending}"
            if c.parent_member is None
            else f"{c.parent_axis}={c.parent_member}|{c.axis}|{c.period_ending}"
        )
        groups.setdefault(g, []).append(c)

    # What each flat member is worth, so a cross-tab group knows the total it reconciles to.
    flat_value: dict[str, float] = {}
    for c in unique:
        if c.parent_member is not None:
            continue
        flat_value[_member_key(c, c.axis, c.member_code)] = c.value

    out: list[SegmentFact] = []
    for group in groups.values():
        # Learned per (metric, period type, span): a quarter is never reconciled against a year.
        # Segment PROFIT never reconciles (ASC 280 and IFRS 8 require a reconciliation, not an
        # identity), so the split is inferred from the metric that does and applied to the rest.
        by_bucket: dict[str, list[_Candidate]] = {}
        for c in group:
            by_bucket.setdefault(
                _key(c.metric_code, c.period_type, c.period_start, c.period_ending), []
            ).append(c)

        best_map: dict[str, int] | None = None
        best_placed = 0
        # The bucket that split was learned from, and its total.
        learned_from: tuple[Sequence[_Candidate], float] | None = None
        own_map: dict[str, dict[str, int]] = {}
        # The split of a column chosen for the company, for the metrics no other split names.
        company_map: dict[str, int] | None = None
        # The split each bucket reaches by its own figures.
        by_itself: dict[str, dict[str, int]] = {}
        # THE SPLIT IS SHARED ACROSS THE GROUP; THE TARGET IS NOT. A fiscal-year end is also Q4's
        # end, and stamping one bucket's target on the group handed quarters the year's revenue
        # (3,021 of 11,211 flat revenue splits, measured 2026-09-04).
        target_by_bucket: dict[str, float] = {}
        for bucket_key, cands in by_bucket.items():
            # A COLUMN CHOSEN BECAUSE IT STATES THE COMPANY IS PLACED BY ITS OWN SPLIT, whatever
            # other metric places more members. The others inherit it only where the split they
            # had names none of their members, so choosing it unplaces nothing (CBRE's goodwill).
            chosen = (
                company.get((cands[0].axis, bucket_key)) if cands[0].parent_member is None else None
            )
            if chosen is not None:
                target_by_bucket[bucket_key], own_map[bucket_key] = chosen
                if company_map is None or _count(chosen[1]) > _count(company_map):
                    company_map = chosen[1]
                continue
            first_total = total_for(cands, totals, flat_value)
            if cands[0].parent_member is not None:
                first_total = _parent_figure(cands, first_total, stated_at)
            found = split_against(cands, first_total)
            if found is None or not _evidence(cands, found)[0]:
                found = own_row(cands) or found
            yielding = all(yields(c.rest) for c in cands)
            if found is not None:
                target_by_bucket[bucket_key], by_itself[bucket_key] = found
                # A BUCKET OF YIELDING FIGURES PLACES ONLY ITSELF. A concentration note's countries
                # measure revenue only, and as the axis's shared split they were applied to its
                # plain figures: Rayonier AM's long-lived assets (Canada, France, US and other,
                # 1,907m, reconciling) were left with the US alone (the gate, 2026-12-20).
                if yielding:
                    own_map[bucket_key] = found[1]
                    continue
                if _count(found[1]) > best_placed:
                    best_placed = _count(found[1])
                    best_map = found[1]
                    learned_from = cands, found[0]
            if yielding or cands[0].parent_member is not None:
                continue
            if cands[0].metric_code in _ADDS_UP:
                stated = of_the_company(cands, found)
                if stated is not None and stated != found:
                    # NEWLY READ, SO NO OTHER METRIC IS MOVED BY IT: they follow the split they had,
                    # and this one only where that names none of their members, as a column does.
                    target_by_bucket[bucket_key], by_itself[bucket_key] = stated
                    if company_map is None or _count(stated[1]) > _count(company_map):
                        company_map = stated[1]

        # AN EXACT SUM SAYS NOTHING ABOUT THE OTHER METRICS. They keep a line it leaves out
        # (Qualcomm's assets, 39,118 m of them `MaterialReconcilingItems`), and where the split it
        # gives them no longer adds up to their own total, the one they had or their own does:
        # Tesla's cost of revenue has four lines, and its energy revenue finer ones.
        for_the_others = best_map
        nearest: dict[str, int] = {}
        if best_map is not None and learned_from is not None:
            figures = [(c.member_code, c.value) for c in learned_from[0]]
            nearest = assign_partitions(figures, learned_from[1], exact_first=False)
            if _split(best_map) < _split(nearest):
                for_the_others = nearest

        split_of: dict[str, dict[str, int]] = {}
        for bucket_key, cands in by_bucket.items():
            shared = (best_map if cands[0].metric_code in _ADDS_UP else for_the_others) or {}
            itself = by_itself.get(bucket_key, {})
            own_total = target_by_bucket.get(bucket_key)
            kept_whole = None
            if _split(nearest) != _split(best_map or {}) and not _adds_up(cands, shared, own_total):
                kept_whole = next(
                    (m for m in (nearest, itself) if _adds_up(cands, m, own_total)), None
                )
            if not any(shared.get(c.member_code, 0) > 0 for c in cands):
                # The shared split names none of these members: its own, else the company column's.
                shared = itself if _count(itself) > 0 else company_map or {}
            # REVENUE KEEPS ITS OWN SPLIT WHERE THE SHARED ONE DOES NOT REACH ITS TOTAL: UiPath
            # states revenue by three regions and long-lived assets by more countries, and the
            # assets' split left the regions unplaced. It has to be exact and to place as many
            # lines, or the shared one has to miss most of the company: a part that only comes near
            # dropped Intel's foundry (4,369 m) to reach its consolidated revenue. Profit follows:
            # a part of it that adds up is an accident.
            elif cands[0].metric_code in _ADDS_UP and bucket_key in target_by_bucket:
                total = target_by_bucket[bucket_key]
                served = _add_up(c.value for c in cands if shared.get(c.member_code) == 1)
                exact = _whole_or_exact(cands, total)
                near = abs(served - total) <= _tolerance(total)
                if (
                    near
                    and _adds_up(cands, itself, total)
                    and not _adds_up(cands, shared, total)
                    and _placed_figures(cands, itself) >= _placed_figures(cands, shared)
                ):
                    # Near is not enough where its own lines add up: Commercial Metals' corporate
                    # revenue (9.7 m) is no part of the split its goodwill has.
                    shared = itself
                elif near or _is_below_a_line(total, cands):
                    pass
                elif _placed_figures(cands, exact) >= max(2, _placed_figures(cands, shared)):
                    shared = exact
                elif served < total * _MOST_OF_THE_COMPANY and _placed_figures(cands, itself) >= 2:
                    shared = itself
            elif kept_whole is not None:
                shared = kept_whole
            # ANOTHER METRIC FOLLOWS REVENUE'S COLUMN WHERE THAT NAMES MORE OF ITS FIGURES: CNH's
            # goodwill is split under older segment names, and its cost of sales shares one of them.
            elif company_map is not None and (
                _placed_figures(cands, company_map) > _placed_figures(cands, shared)
            ):
                shared = company_map
            split_of[bucket_key] = own_map.get(bucket_key, shared)

        def mapped(c: _Candidate, split_of: dict[str, dict[str, int]] = split_of) -> int:
            """The candidate's partition: its own bucket's where that bucket has one, else the
            axis's shared split."""
            key = _key(c.metric_code, c.period_type, c.period_start, c.period_ending)
            return split_of[key].get(c.member_code, 0)

        # A RESIDUAL ALONE IS NOT A SPLIT. A bucket holding only some of `best_map`'s members
        # inherits the partition anyway, and when those are all residual the leftovers wear the
        # company's name: Chevron served `AllOtherSegments 581m` as its FY2025 revenue breakdown.
        # Completeness cannot be the rule (Chevron's assets reconcile without the residual), nor can
        # reconciliation (segment profit never does): a partition needs one non-residual member.
        real_members: set[str] = set()
        for c in group:
            p = mapped(c)
            if p > 0 and c.member_code not in residuals:
                real_members.add(
                    f"{_key(c.metric_code, c.period_type, c.period_start, c.period_ending)}|{p}"
                )

        # A REVENUE SPLIT TOTALLING ZERO OR LESS IS NOT A SPLIT, however its members were placed.
        # A bucket inherits `best_map` from whichever bucket placed the most members, so revenue
        # rows can carry a partition they never reconciled; when those rows add up to nothing or
        # less (eliminations alone, a sign-flipped line), serving them as the company's revenue
        # split is wrong. Measured 2026-11-21: 5,194 stored revenue splits totalled <= 0. Revenue
        # only, for the same reason as the target rule above.
        revenue_sums: dict[str, list[float]] = {}
        for c in group:
            p = mapped(c)
            if p > 0 and c.metric_code == "revenue":
                revenue_sums.setdefault(
                    f"{_key(c.metric_code, c.period_type, c.period_start, c.period_ending)}|{p}", []
                ).append(c.value)
        non_positive = {k for k, values in revenue_sums.items() if not _add_up(values) > 0}

        # A SUM OF OURS THAT EXCEEDS THE TOTAL IS NO SPLIT OF IT, whichever metric brought it in.
        # Suzano's cost of sales adds up by pulp and paper, and the shared split carried in a
        # revenue of 111,661 m for pulp, added up over regions that contain one another, against
        # 50,116 m in all (served until 2026-12-26). One that falls short is a part of the company
        # the filer chose to state (Dine Brands' franchises and restaurants, without its rents).
        #
        # UNLESS THE FILING STATES AS MUCH FOR THE ROW THE SUM WAS TAKEN OVER: then it counts each
        # cell once, and exceeds the company's revenue by what the segments sell each other.
        # Snap-on's three segments sold 4,237.3 m of products in 2017, which is the total of their
        # own column, against a revenue of 4,000.3 m.
        unproven: set[str] = set()
        for key, cands in by_bucket.items():
            of_all = target_by_bucket.get(key)
            if cands[0].metric_code not in _ADDS_UP or of_all is None:
                continue
            of_ours = [c for c in cands if mapped(c) == 1]
            # ONE CELL IS NO SUM: Southern Company states its two electric businesses inside its
            # electricity revenue and nowhere else, and they exceed the revenue by what they sell
            # each other.
            sums = any(c.cells > 1 for c in of_ours)
            ours = _add_up(c.value for c in of_ours)
            if ours - of_all <= _tolerance(of_all):
                continue
            row_figures = _figures_of_its_row(of_ours, stated_at)
            if sums and not any(ours - v <= _tolerance(v) for v in row_figures):
                unproven.add(key)
            for v in row_figures:
                if abs(ours - v) <= _tolerance(v):
                    target_by_bucket[key] = v
                    break

        for c in group:
            inherited = mapped(c)
            bucket_key = _key(c.metric_code, c.period_type, c.period_start, c.period_ending)
            partition_id = (
                0
                if inherited > 0
                and (
                    f"{bucket_key}|{inherited}" not in real_members
                    or f"{bucket_key}|{inherited}" in non_positive
                )
                else inherited
            )
            # A MARGINAL THAT EARNS NO PARTITION IS DROPPED, NOT STORED AT 0: it is ours, and
            # unplaced it duplicates the cells it was summed from.
            if c in synthetic and (partition_id == 0 or bucket_key in unproven):
                continue
            # Its own bucket's target, or nothing: a borrowed target is how 3,021 false
            # disagreements arose.
            own = target_by_bucket.get(bucket_key)
            out.append(
                SegmentFact(
                    axis=c.axis,
                    member_code=c.member_code,
                    metric_code=c.metric_code,
                    period_type=c.period_type,
                    period_start=c.period_start,
                    period_ending=c.period_ending,
                    value=c.value,
                    currency=c.currency,
                    parent_axis=c.parent_axis,
                    parent_member=c.parent_member,
                    reconciled_to=own if partition_id > 0 else None,
                    partition_id=partition_id,
                    # A YIELDING FIGURE LEFT UNPLACED KEEPS ITS QUALIFIERS: Diodes states only two
                    # customers under the concentration benchmark on its product axis, and stored
                    # plain they read as two product lines (the gate, 2026-12-21). Placed, they are
                    # the split and are served as one (MSC's countries).
                    qualifiers=c.rest if partition_id == 0 and yields(c.rest) else "",
                )
            )
    # ONE ROW PER KEY. A kept figure never shares a placed one's key (it is qualified, or on an axis
    # no split uses, or a subtotal member), but two kept figures can: a fact stated twice.
    taken = {_fact_key(o) for o in out}
    for k_fact in kept:
        fk = _fact_key(k_fact)
        if fk in taken:
            continue
        taken.add(fk)
        out.append(k_fact)
    return out


def _kept_row(c: _Candidate) -> SegmentFact:
    """A figure that takes no part in a split, stored under its own qualifiers."""
    return SegmentFact(
        axis=c.axis,
        member_code=c.member_code,
        metric_code=c.metric_code,
        period_type=c.period_type,
        period_start=c.period_start,
        period_ending=c.period_ending,
        value=c.value,
        currency=c.currency,
        parent_axis=c.parent_axis,
        parent_member=c.parent_member,
        reconciled_to=None,
        partition_id=0,
        qualifiers=c.rest,
    )


def _under_concept(c: _Candidate) -> str:
    """The qualifiers of a figure whose key another concept's figure takes."""
    return f"{c.rest};concept={c.concept}" if c.rest else f"concept={c.concept}"


def _figures_of_its_row(
    split: Sequence[_Candidate], stated_at: Mapping[str, Sequence[float]]
) -> Sequence[float]:
    """What the filing states, in each of its columns, for the one row these sums were taken over;
    nothing where they are not all sums of ours over one and the same."""
    rows = {c.within for c in split}
    row = next(iter(rows)) if len(rows) == 1 else None
    return stated_at.get(_member_key(split[0], *row), ()) if row else ()


def _adds_up(cands: Sequence[_Candidate], split: dict[str, int], total: float | None) -> bool:
    """Whether the lines of the split a reader is shown state the total exactly."""
    lines = [c.value for c in cands if split.get(c.member_code) == 1]
    return total is not None and abs(_add_up(lines) - total) <= TOLERANCE_FLOOR


def _split(placement: dict[str, int]) -> set[str]:
    """The members of the split a reader is shown."""
    return {member for member, partition in placement.items() if partition == 1}


def _count(placement: dict[str, int]) -> int:
    return sum(1 for p in placement.values() if p > 0)


def _parent_figure(
    cells: Sequence[_Candidate], first: float | None, stated_at: dict[str, list[float]]
) -> float | None:
    """The parent's figure these cells add up to: one that all of them reach, else the one that
    takes part in the parent's own split when some of them do, else another they state exactly in
    part, else the first as before.

    A FILING STATES A PARENT AT SEVERAL FIGURES: Brunswick's propulsion segment is 1,878 m with
    sales to the group's own boats and 1,615 m without, and its three lines are the first."""
    members = [(c.member_code, c.value) for c in cells]
    parent = cells[0].parent_member
    assert parent is not None
    others = stated_at.get(_member_key(cells[0], cells[0].parent_axis, parent), [])
    offered = [v for v in ([] if first is None else [first]) + others if v > 0]
    every = _add_up(v for _, v in members)
    for value in offered:
        if abs(every - value) <= _tolerance(value):
            return value
    if first is not None and _count(assign_partitions(members, first)) > 0:
        return first
    for value in offered:
        if _count(_whole_or_exact(cells, value)) > 0:
            return value
    return first


def _evidence(cands: Sequence[_Candidate], found: tuple[float, dict[str, int]]) -> tuple[bool, int]:
    """How well a split bears out its total: whether it states it exactly, or with every figure
    there is, and then how many lines it places. A part that only comes near, half a percent off, is
    easily an accident: among Santander's eighteen countries and business lines one always is.

    A LINE OF ZERO IS NO EVIDENCE. Beside Kelly's `Service`, its whole revenue, `Talent solutions`
    summed to 0 over some rows and made a split of two that added up exactly, and its four
    businesses, 0.02% over, were left out."""
    total, placement = found
    served = [c.value for c in cands if c.value and placement.get(c.member_code) == 1]
    exact = len(served) >= 2 and (
        len(served) == sum(1 for c in cands if c.value)
        or abs(_add_up(served) - total) <= _tolerance(total, ONE_KIND_EXACT)
    )
    return exact, _placed_figures(cands, placement)


def _is_below_a_line(total: float, cands: Sequence[_Candidate]) -> bool:
    """Whether one line alone is well over the total, which is then not the company's: KeyCorp
    states its revenue by segment (3,221 m and 2,985 m) and no total for it but its revenue from
    contracts, 1,316 m."""
    return max(c.value for c in cands) * _NEARLY_THE_COMPANY > total


def _placed_figures(cands: Sequence[_Candidate], placement: dict[str, int]) -> int:
    """How many of these figures, none of them zero, the placement puts in a split."""
    return sum(1 for c in cands if c.value != 0 and placement.get(c.member_code, 0) > 0)


def _whole_or_exact(cands: Sequence[_Candidate], total: float) -> dict[str, int]:
    """The placement of a column that states `total`: all of it, or a part that states it exactly.

    Leaving a member out has to be the filing's own arithmetic (Becton Dickinson's `NonUsMember`
    beside the regions it is made of), so the rest must reach the total to a hundredth of a percent.
    Vistra's Q2 2020 segments, gross of sales to each other, came within 0.4% of its revenue without
    ERCOT and MISO.
    """
    members = [(c.member_code, c.value) for c in cands]
    if abs(_add_up(v for _, v in members) - total) <= _tolerance(total):
        return {m: 1 for m, _ in members}
    return assign_partitions(members, total, ONE_KIND_EXACT)


#: A bank's income before its costs, which its business lines are stated in (the user's decision,
#: 2026-11-27: a bank is read by its total income where another company is read by its revenue).
TOTAL_INCOME = "total_income"
#: An insurer's premiums, a measure of their own (the user's decision, 2026-12-25: shown as
#: "Premiums", never mixed with or compared to revenue). Arch, Everest and RenaissanceRe state them
#: by segment and no revenue; Travelers and AIG state their revenue by region and only these by
#: business.
PREMIUMS = "premiums"
#: The concept a rebuilt figure is filed under. It names no taxonomy: the figure is ours.
REBUILT_CONCEPT = "muffin:BankTotalIncomeRebuilt"


def rebuilt_that_adds_up(facts: Sequence[SegmentFact]) -> list[SegmentFact]:
    """`facts` with every rebuilt total-income figure dropped except those in a placed flat group
    of two lines or more whose members sum to its target, and those marked computed.

    A REBUILT FIGURE STANDS ONLY WHERE ITS OWN SPLIT ADDS UP: it is ours and not the filing's, and
    the reader would let it inherit another metric's split with a segment missing."""
    sums: dict[tuple[str, str, str, int], float] = {}
    lines: dict[tuple[str, str, str, int], int] = {}
    targets: dict[tuple[str, str, str, int], float | None] = {}
    for f in facts:
        if f.metric_code == TOTAL_INCOME and f.partition_id and not f.parent_member:
            key = (f.axis, f.period_type, f.period_ending, f.partition_id)
            sums[key] = sums.get(key, 0.0) + f.value
            lines[key] = lines.get(key, 0) + (f.value != 0)
            targets[key] = f.reconciled_to
    adds_up = {
        key
        for key, total in sums.items()
        if lines[key] >= 2
        and (target := targets[key]) is not None
        and abs(total - target) <= _tolerance(target)
    }
    out: list[SegmentFact] = []
    for f in facts:
        if f.metric_code != TOTAL_INCOME:
            out.append(f)
        elif (
            f.partition_id
            and not f.parent_member
            and (f.axis, f.period_type, f.period_ending, f.partition_id) in adds_up
        ):
            out.append(replace(f, computed=True))
    return out


#: The metrics whose segments make up the company. Segment profit never does: ASC 280 asks for a
#: reconciliation, not an identity.
_ADDS_UP = ("revenue", TOTAL_INCOME, PREMIUMS)
#: A split keeps its column when it reaches at least this much of the company: Alico's revenue from
#: contracts by fruit is 98% of its total revenue, which it states by two lines only.
_NEARLY_THE_COMPANY = 0.9
#: A column stands for the company when the total it states is at least this much of it: Oscar
#: Health's revenue from contracts is 29 m of 11,701 m, and its split is not the company's.
_MOST_OF_THE_COMPANY = 0.5
#: A fallback's split of less than this is a part of the company's revenue (`_splits_the_company`).
_A_PART_OF_THE_COMPANY = 0.25


def _company_columns(
    candidates: Sequence[_Candidate],
    through_subtotal: Sequence[tuple[_Candidate, SegmentFact]],
    undimensioned: dict[str, float],
    whole: dict[str, float],
    yields: Callable[[str], bool],
    reconciles_to: Callable[[Sequence[_Candidate]], float | None],
    of_subtotal: Mapping[tuple[str, str, str], float],
) -> list[tuple[list[_Candidate], float, dict[str, int], list[SegmentFact]]]:
    """For each revenue bucket whose first figures do not state the company, the column that does:
    `(its figures, the total it states, their placement, the kept rows it replaces)`.

    A COLUMN IS A CONCEPT UNDER ONE SET OF QUALIFIERS, as a table's column is. A filing tags several
    for the same members, and the first in document order took part whatever it measured. Aon tags
    each region's eliminations (-16, 0, 0) just before its revenue, so its eliminations were stored
    as its regions' revenue and the 17,181 m its regions add up to was dropped. Over 3,228 filers'
    newest annual reports, 62 state a complete split this rule reads (measured 2026-12-24).

    THE FIRST COLUMN KEEPS ITS PLACE WHEN IT REACHES NEARLY THE COMPANY'S TOTAL OR MORE: Chevron's
    segment revenue, gross of intersegment sales, comes first and is what the page serves. Reaching
    a small total is not enough: an intersegment column adds up to its own.

    A CELL OF "ALL REPORTABLE SEGMENTS" IS A COLUMN TOO: ACADIA states its two products only inside
    that subtotal, which names no segment.

    AND WHERE NOTHING ELSE TAKES PART, THAT SUBTOTAL'S OWN FIGURE IS A TOTAL: Nu Holdings splits its
    segments' 12,084 m of FY2025 by country (Brazil 11,038, Mexico 808, others 237), and its
    revenue, 15,775 m, also counts what no segment is given. The lines have to come to it exactly.

    Only against the figure the filing states with NO dimension, so a filing that qualifies
    everything (a Korean one) is never touched.
    """
    buckets: dict[tuple[str, str], list[_Candidate]] = {}
    for c in [*candidates, *(c for c, _ in through_subtotal)]:
        if c.parent_member is None and c.metric_code in _ADDS_UP:
            key = _key(c.metric_code, c.period_type, c.period_start, c.period_ending)
            buckets.setdefault((c.axis, key), []).append(c)
    row_of = {id(c): row for c, row in through_subtotal}
    out: list[tuple[list[_Candidate], float, dict[str, int], list[SegmentFact]]] = []
    for (_, key), cands in buckets.items():
        columns: dict[tuple[str, str], dict[str, _Candidate]] = {}
        for c in cands:
            if not yields(c.rest):
                columns.setdefault((c.concept, c.rest), {}).setdefault(c.member_code, c)
        stated = whole.get(key)
        if stated is None or not stated > 0:
            continue
        # What takes part today: each member's first figure, a yielding one only where no other is.
        first: dict[str, _Candidate] = {}
        for c in cands:
            if id(c) not in row_of and not yields(c.rest):
                first.setdefault(c.member_code, c)
        today = list(first.values())
        reached = reconciles_to(today) if today else None
        if reached is not None and reached >= stated * _NEARLY_THE_COMPANY:
            continue
        floor = max(stated * _MOST_OF_THE_COMPANY, reached or 0.0)
        if _is_below_a_line(stated, cands):
            continue
        best: tuple[list[_Candidate], float, dict[str, int]] | None = None
        # The fullest total, then the most lines, then the unqualified column, then document order.
        for (concept, _), column in sorted(columns.items(), key=lambda kv: kv[0][1] != ""):
            total = undimensioned.get(f"{concept}|{key}")
            if total is None or not total > floor or (best is not None and total < best[1]):
                continue
            figures = list(column.values())
            placement = _whole_or_exact(figures, total)
            lines = _placed_figures(figures, placement)
            if lines < 2 or (
                best is not None and total == best[1] and lines <= _placed_figures(best[0], best[2])
            ):
                continue
            best = (figures, total, placement)
        for (concept, rest), column in columns.items() if best is None and not today else ():
            total = of_subtotal.get((concept, key, rest))
            figures = list(column.values())
            if (
                total is None
                or not total > floor
                or abs(_add_up(c.value for c in figures) - total)
                > _tolerance(total, ONE_KIND_EXACT)
                or sum(1 for c in figures if c.value) < 2
                or (best is not None and total <= best[1])
            ):
                continue
            best = (figures, total, {c.member_code: 1 for c in figures})
        if best is not None:
            out.append((*best, [row_of[id(c)] for c in best[0] if id(c) in row_of]))
    return out


#: How far a grid may stand from the total of its column: the corporate line no cell holds.
_WITH_CORPORATE = 0.02


def _company_grids(
    candidates: Sequence[_Candidate],
    totals: Mapping[str, tuple[float, int]],
    every_total: Mapping[str, Sequence[float]],
    yields: Callable[[str], bool],
) -> list[_Candidate]:
    """The cells of each grid that states the company, where the cells filed first exceed it.

    HL files its two segments by country before their sales to each other (1,914,286 m won for
    2024) and again after them, which adds up to its revenue, 1,587,354 m. The first in document
    order took part, and neither its segments nor its countries were a split of the company.

    Only where what comes first is more than the revenue and the filing states no such total: a
    column stated gross, with its own total, is the filing's split (Snap-on, and Chevron, whose
    corporate line is in the total and not in the grid)."""
    grids: dict[tuple[str, str, str], list[_Candidate]] = {}
    stated: dict[str, list[float]] = {key: list(values) for key, values in every_total.items()}
    for c in candidates:
        if c.metric_code not in _ADDS_UP:
            continue
        key = _key(c.metric_code, c.period_type, c.period_start, c.period_ending)
        if c.parent_axis is None:
            stated.setdefault(key, []).append(c.value)
        elif not yields(c.rest):
            grids.setdefault((c.axis, c.parent_axis, key), []).append(c)
    out: list[_Candidate] = []
    for (_, _, key), cells in grids.items():
        held = totals.get(key)
        if held is None or not held[0] > 0:
            continue
        total = held[0]
        first: dict[tuple[str, str | None], _Candidate] = {}
        columns: dict[tuple[str, str], dict[tuple[str, str | None], _Candidate]] = {}
        for c in cells:
            at = c.member_code, c.parent_member
            first.setdefault(at, c)
            columns.setdefault((c.concept, c.rest), {}).setdefault(at, c)
        reached = _add_up(c.value for c in first.values())
        if reached - total <= _tolerance(total) or any(
            v - total > _tolerance(total) and abs(v - reached) <= _tolerance(v, _WITH_CORPORATE)
            for v in stated.get(key, [])
        ):
            continue
        sums = [
            (abs(_add_up(c.value for c in column.values()) - total), column)
            for column in columns.values()
            if len(column) > 1
        ]
        off, nearest = min(sums, key=lambda found: found[0], default=(math.inf, {}))
        if off <= _tolerance(total):
            out.extend(nearest.values())
    return out


def qualifiers_of(dims: Iterable[tuple[str, str]]) -> str:
    """`SegmentFact.qualifiers`: sorted `axis=member` pairs joined by `;`. XBRL promises no
    dimension order, so the same figure must always spell its qualifiers the same way."""
    return ";".join(sorted(f"{a}={m}" for a, m in dims))


def _fact_key(f: SegmentFact) -> tuple[str, ...]:
    """`market.security_segment`'s key, less the security."""
    return (
        f.axis,
        f.member_code,
        f.parent_member or "",
        f.metric_code,
        f.period_type,
        f.period_ending,
        f.qualifiers,
    )


#: How close a split must come to state its total exactly, for `_one_kind`: a hundredth of a
#: percent, the rounding of a table stated in units (`cn_pdf.TOLERANCE_FRACTION`).
ONE_KIND_EXACT = 0.0001


def _is_place(member_code: str, places: Collection[str]) -> bool:
    return member_code.startswith("country:") or member_code in places


def _one_kind(
    cands: Sequence[_Candidate],
    target: float,
    placement: dict[str, int],
    places: Collection[str],
) -> dict[str, int]:
    """A split mixing places with business lines that misses its total, replaced by a one-kind
    subset that states it exactly.

    Santander FY2025 tags its countries and its business lines on one axis. The six business lines
    sum EXACTLY to the 62,390 m it states, while the largest subset within tolerance is a mixture
    of seven countries, five business lines and three others, 0.27% off: a split no filing made.

    AN EXACT MIXTURE IS THE FILER'S OWN SPLIT, and stands. Measured over every held SEC instance
    (2026-12-06), the first version of this rule changed 42 filings, 35 of them by replacing an
    exact mixture: Grainger's reportable segments (U.S., Canada and Other businesses, the first two
    resolving to countries) became "U.S. and Canada" and Other, and Hyster-Yale's regional
    segments became its business lines. Only a mixture that misses is in doubt.

    EXACT ONLY, AND BUSINESS LINES FIRST. Within half a percent a subset of one kind can reconcile
    by accident (ConocoPhillips' Lower 48 without Alaska), so the replacement must state the total
    to a hundredth of a percent. On a non-geography axis a business-line split is the one the axis
    is for, and the one other metrics follow: Zebra's two segments carry its operating income, while
    its four regions, also exact, carry revenue alone. Places are tried only when no business-line
    subset is exact.
    """
    first = [c for c in cands if placement.get(c.member_code) == 1]
    if len({_is_place(c.member_code, places) for c in first}) < 2:
        return placement
    if abs(_add_up(c.value for c in first) - target) <= _tolerance(target, ONE_KIND_EXACT):
        return placement
    for geo in (False, True):
        members = [
            (c.member_code, c.value) for c in cands if _is_place(c.member_code, places) == geo
        ]
        if len(members) < 2:
            continue
        found = assign_partitions(members, target, ONE_KIND_EXACT)
        if sum(1 for p in found.values() if p == 1) >= 2:
            return {c.member_code: found.get(c.member_code, 0) for c in cands}
    return placement


#: How well some figures bear out their total (`_evidence`), and which of them make it up.
_Judged = tuple[tuple[bool, int], frozenset[str]]


@dataclass(frozen=True)
class _Reading:
    """One way to sum a grid to an axis: over which other axis, and over which of its members."""

    over: str | None = None
    members: frozenset[str] | None = None
    #: Each line from the one grid that states most of it, never two grids' statements added up.
    largest: bool = False
    #: Over the rows left when every row that adds up others is set aside (`_total_rows`).
    leaves: bool = False
    #: The row that adds up all of those.
    whole: str | None = None

    def takes(self, over: str, member: str) -> bool:
        return self.over in (None, over) and (self.members is None or member in self.members)


#: Every line as the grid that states most of it does, and every cell there is.
_EACH_ONCE, _EVERYTHING = _Reading(largest=True), _Reading()


def _total_rows(grid: Mapping[str, Mapping[str, float]]) -> set[str]:
    """The rows of a grid that add up others of its rows, line by line.

    National Fuel Gas states each product for four segments, for `total reportable segments`, for
    the rest and for the company; Chemed its hospices for three kinds of care and for `care services
    total`.

    BEYOND CHANCE: some mixture of a dozen rows comes to almost any figure of three digits, so the
    digits that agree have to outnumber the mixtures there are, sixteen to one."""
    sums = {row: _add_up(cells.values()) for row, cells in grid.items() if any(cells.values())}
    unit = _rounded_to([(row, v) for row, cells in grid.items() for v in cells.values()], 0.0)
    lines = {line for cells in grid.values() for line in cells}
    totals: set[str] = set()
    for row in sorted(sums, key=lambda r: -abs(sums[r])):
        others = [(o, v) for o, v in sums.items() if o != row and o not in totals]
        slack = max(TOLERANCE_FLOOR, unit * len(others) / 2)
        if not others or not sums[row]:
            continue
        found: list[int] | None = list(range(len(others)))
        if len(others) <= _MOST_ROWS:
            found = _max_subset_summing_to(others, sums[row], slack / abs(sums[row]))
        parts = [others[i][0] for i in found or ()]
        digits = sum(math.log2(abs(v) / unit) for v in grid[row].values() if v)
        if (
            parts
            and digits - len(others) >= 4
            and all(
                abs(_add_up(grid[p].get(m, 0.0) for p in parts) - grid[row].get(m, 0.0)) <= slack
                for m in lines
            )
        ):
            totals.add(row)
    return totals


#: Rows of a grid whose every mixture is tried: past it, only all of them together.
_MOST_ROWS = 14


def _marginals(
    unique: Sequence[_Candidate],
    yields: Callable[[str], bool] = lambda rest: False,
    judged: Callable[..., _Judged] = lambda cands, strictly=False: ((False, 0), frozenset()),
) -> list[_Candidate]:
    """A cross-tab summed both ways, as flat candidates the partition search must still accept.

    A cell reconciles to its parent, so a filer publishing the grid without the parent's total
    leaves every cell unplaceable: Chevron FY2025 discloses US/non-US x upstream/downstream revenue
    and no flat business-line revenue (19,990 such cells in 153 securities, measured 2026-09-05).
    Summing across the parent axis gives the cell dimension and summing by parent the parent
    dimension.

    Three guards keep it honest. A member the filer states flatly is never replaced by our sum. The
    marginal is an ordinary candidate, so it survives only if it reconciles: Novo's members NEST
    (Ozempic inside TotalGLP1), and flat its cells reach 4.2x revenue. One that earns no partition
    is dropped by the caller. The QUALIFIER is kept: Chevron tags its grid with
    `ConsolidationItemsAxis = OperatingSegmentsMember`, whose total (231,370m) differs from the bare
    one (184,432m).

    WHICH CELLS TO SUM IS THE FILING'S TO SAY, by what adds up to its total. A grid can hold its own
    totals as rows: Suzano states pulp and paper for `total net sales`, for `abroad` and for each
    region abroad, and pulp summed over every row was 111,661 m of a revenue of 50,116 m. And a
    filing can cross one axis with two others, National Fuel Gas its products with its segments and
    with its customers, so that every sum counted each product more than once. So each grid is
    summed whole, over the rows that make up the total, and (where none of that is the total) row by
    row, and the sum that bears out the total best is taken. Where none does, each line is what one
    grid states of it.
    """
    # A CELL SUMS ONLY WITH CELLS OF ITS OWN KIND: plain with plain, yielding (a concentration
    # note's) with yielding. PTC states Emflaza's US revenue plainly inside `country:US` and its
    # concentration countries beside it; summed together, the US total no longer equalled the plain
    # cell it was built to place (the gate, 2026-12-21).
    Bucket = tuple[str, str, str, str, bool]

    def bucket(c: _Candidate, axis: str) -> Bucket:
        return axis, c.metric_code, c.period_type, c.period_ending, yields(c.rest)

    flat: dict[Bucket, list[_Candidate]] = {}
    # What each axis is stated by: (the member, the other axis, its member, the cell).
    crossed: dict[Bucket, list[tuple[str, str, str, _Candidate]]] = {}
    for c in unique:
        if c.parent_member is None:
            flat.setdefault(bucket(c, c.axis), []).append(c)
        elif c.parent_axis is not None:
            cell, parent = (c.axis, c.member_code), (c.parent_axis, c.parent_member)
            for (axis, member), (over, other) in ((cell, parent), (parent, cell)):
                crossed.setdefault(bucket(c, axis), []).append((member, over, other, c))

    def summed(key: Bucket, reading: _Reading, *, by_other: bool = False) -> list[_Candidate]:
        """The members of an axis by one reading, or the other axis's by the same cells."""
        stated = {f.member_code for f in flat.get(key, [])} if not by_other else set()
        out: dict[tuple[str, str | None], _Candidate] = {}
        cells: dict[tuple[str, str | None], list[float]] = {}
        rows: set[tuple[str, str]] = set()
        for member, over, other, c in crossed[key]:
            name, axis = (other, over) if by_other else (member, key[0])
            if name in stated or not reading.takes(over, other):
                continue
            rows.add((over, other))
            line = name, over if reading.largest else None
            cells.setdefault(line, []).append(c.value)
            if line not in out:
                out[line] = replace(
                    c, axis=axis, member_code=name, parent_axis=None, parent_member=None
                )
        for line, values in cells.items():
            out[line].value = _add_up(values)
            out[line].cells = 1 if reading.leaves else sum(1 for v in values if v)
        most: dict[str, _Candidate] = {}
        for (name, _), c in out.items():
            if name not in most or abs(c.value) > abs(most[name].value):
                most[name] = c
        for c in most.values():
            c.within = next(iter(rows)) if len(rows) == 1 else None
            if reading.over and reading.whole:
                c.within = reading.over, reading.whole
        return list(most.values())

    def bears_out(key: Bucket, reading: _Reading, strictly: bool = False) -> tuple[bool, int]:
        # Only by a split our sums are in: ADM's two accounting categories, stated flatly, add up
        # with whatever is summed beside them. AND ONE THAT DOES NOT ADD UP WITHOUT THEM: a line of
        # zero is in every split (Light & Wonder's consumer platforms), and so is a next to nothing
        # (a Korean clip maker's goods, 7 m won of 83,599 m; corp code 01144028).
        ours = summed(key, reading)
        if not ours:
            return False, 0
        lines = [*flat.get(key, []), *ours]
        score, members = judged(lines, strictly)
        whole = _add_up(c.value for c in lines if c.member_code in members)
        part = _add_up(abs(c.value) for c in ours if c.member_code in members)
        return score if part > _tolerance(whole, ONE_KIND_EXACT) else (False, 0)

    def best(key: Bucket) -> _Reading:
        grids = list(dict.fromkeys(over for _, over, _, _ in crossed[key]))
        readings = [_EACH_ONCE]
        near: set[_Reading] = set()
        if len(grids) > 1:
            readings += [_EVERYTHING, *(_Reading(over) for over in grids)]
        for over in grids:
            grid: dict[str, dict[str, float]] = {}
            for member, axis, other, c in crossed[key]:
                if axis == over:
                    grid.setdefault(other, {})[member] = c.value
            if totals := _total_rows(grid):
                rows_left = frozenset(grid) - totals
                sums = {row: _add_up(cells.values()) for row, cells in grid.items()}
                left = _add_up(sums[row] for row in rows_left)
                whole = min(totals, key=lambda row: abs(sums[row] - left))
                readings.append(
                    _Reading(
                        over,
                        rows_left,
                        leaves=True,
                        whole=whole if abs(sums[whole] - left) <= _tolerance(left, 1e-4) else None,
                    )
                )
            (exactly, _), rows = judged(summed(key, _Reading(over), by_other=True))
            if rows:
                readings.append(_Reading(over, rows))
                if not exactly:
                    near.add(readings[-1])
        scores = {reading: bears_out(key, reading) for reading in dict.fromkeys(readings)}
        if not any(exact for exact, _ in scores.values()):
            # One row alone, where the lines add up with it. Among a grid's rows one easily fills a
            # gap nearly: a Korean steel maker's lines (corp code 00172680) miss its revenue by 4%,
            # and its sales to China are that.
            for member, over in dict.fromkeys((other, o) for _, o, other, _ in crossed[key]):
                row = _Reading(over, frozenset({member}))
                if (score := bears_out(key, row, strictly=True))[0]:
                    scores[row] = score
        # What the grid itself says of its rows goes before a mixture of them that comes near the
        # total: of Chemed's three kinds of care and their total, some mixture always does.
        return max(scores, key=lambda r: (scores[r][0] and r not in near, r.leaves, scores[r][1]))

    def mixed_by_chance(key: Bucket, ours: Sequence[_Candidate], reading: _Reading) -> bool:
        """Whether some of our sums stand in for a line the filing states without being its parts,
        where its own lines are the whole split. Teva FY2025 states products, distribution, licences
        and other, 17,257 m, its revenue; and Ajovy, respiratory and Copaxone in Europe happen to
        come to its licences, 678 m. Or they come to something else: SSR Mining states 282 m for
        Puna, and Puna's concentrates, 270 m, made the four mines another total, its contracts.

        WHAT THE SAME ROW STATES AND IS LEFT OUT SAYS SO, where it is more than the line replaced:
        Teva's generics in Europe, 4,044 m. H&R Block's nine services stand in for `Service`, and
        what is left out of their row is less than it; Trinity's three kinds of leasing for
        `Railcar leasing and services`, and its railcars are in another row.

        NOT WHERE THE SUMS REACH MORE than its own lines do: UPS states its two package segments and
        what they come to, and its supply chain only in parts.

        AND SUMS THAT ONLY COME NEAR NEVER REPLACE LINES THAT ADD UP. Hasbro FY2023 states four
        groups of brands, 5,003.3 m, its revenue, and a line of 0.5 m beside them; two of the four
        with its digital games, films and toys by segment came to 4,989 m, and were served. ACI
        FY2023 states two whole splits, by product and by kind of fee, and lines of both were. Nor
        do they join lines that do not add up, with others of their rows left out: Buenaventura's
        mines come to 99% of its FY2024 revenue, four of the six with the US and Europe to 99.9%,
        and its sales in Peru, 800 m, were in no split."""
        own = [c for c in flat.get(key, []) if c.value]
        if not own:
            return False
        (complete, _), members = judged(own)
        (exactly, _), mixture = judged([*flat[key], *ours])
        rows: dict[str, set[tuple[str, str]]] = {}
        for member, over, other, c in crossed[key]:
            if c.value and reading.takes(over, other):
                rows.setdefault(member, set()).add((over, other))
        used: set[tuple[str, str]] = set()
        used = used.union(
            *(rows.get(c.member_code, used) for c in ours if c.member_code in mixture)
        )
        left_out = [
            c.value
            for c in ours
            if c.member_code not in mixture and not used.isdisjoint(rows.get(c.member_code, ()))
        ]
        mixed = [(c.member_code, c.value) for c in (*own, *ours) if c.member_code in mixture]
        if not complete:
            joined = _add_up(v for _, v in mixed)
            return (
                not exactly
                and any(c.member_code in mixture for c in own)
                and any(value > _tolerance(joined) for value in left_out)
            )
        whole = _add_up(c.value for c in own if c.member_code in members)
        replaced = _add_up(c.value for c in own if c.member_code in members - mixture)
        stand_in = _add_up(c.value for c in ours if c.member_code in mixture)
        if stand_in - replaced > _tolerance(whole):
            return False
        rounding = len(mixed) / 2 * _rounded_to(mixed, whole)
        off = abs(_add_up(v for _, v in mixed) - whole)
        if members & mixture and off > max(rounding, _tolerance(whole, ONE_KIND_EXACT)):
            return True
        return replaced - stand_in > _tolerance(whole) or any(
            replaced + _tolerance(whole) < value < whole - _tolerance(whole) for value in left_out
        )

    chosen: dict[Bucket, _Reading] = {}
    for key in crossed:
        chosen[key] = best(key)
    out: list[_Candidate] = []
    for key, reading in chosen.items():
        # A METRIC WITH NO TOTAL OF ITS OWN IS SUMMED AS THE REVENUE BESIDE IT IS, where its cells
        # stand in the same rows.
        if reading == _EACH_ONCE and key[1] not in _ADDS_UP:
            beside = chosen.get((key[0], "revenue", *key[2:]), _EACH_ONCE)
            if bears_out(key, reading) == (False, 0) and summed(key, beside):
                reading = beside
        ours = summed(key, reading)
        if not mixed_by_chance(key, ours, reading):
            out.extend(ours)
    return out


def _target(
    cands: Sequence[_Candidate],
    *,
    totals: dict[str, tuple[float, int]],
    totals_by_concept: dict[str, float],
    ambiguous_concept: set[str],
    totals_by_qualifier: dict[str, tuple[float, int]],
    totals_by_concept_qualifier: dict[str, float],
    qualifier_member_totals: dict[str, dict[str, float]],
    flat_value: dict[str, float],
    pinned: Sequence[tuple[str, str]] = (),
) -> float | None:
    """The figure one bucket's members are reconciled against, or None.

    For a cross-tab it is the parent member's own value. For a flat split it is the stated total the
    members actually add up to, tried most specific first (concept and qualifier, concept,
    qualifier, the derived segment-column totals, then the plain total); if none reconciles,
    precedence decides unchanged, which is what keeps a split that reconciles to nothing described
    as before.
    """
    g0 = cands[0]
    flat_key = _key(g0.metric_code, g0.period_type, g0.period_start, g0.period_ending)
    if g0.parent_member is not None:
        return flat_value.get(_member_key(g0, g0.parent_axis, g0.parent_member))

    own_concept = list(dict.fromkeys(c.concept for c in cands))
    same_concept = (
        None
        if len(own_concept) != 1 or f"{own_concept[0]}|{flat_key}" in ambiguous_concept
        else totals_by_concept.get(f"{own_concept[0]}|{flat_key}")
    )
    own_qualifier = list(dict.fromkeys(c.qualifier for c in cands))
    one_qualifier = own_qualifier[0] if len(own_qualifier) == 1 else None
    concept_qualified = (
        totals_by_concept_qualifier.get(f"{own_concept[0]}|{one_qualifier}|{flat_key}")
        if len(own_concept) == 1 and one_qualifier is not None
        else None
    )
    held_q = (
        None if one_qualifier is None else totals_by_qualifier.get(f"{one_qualifier}|{flat_key}")
    )
    qualified = None if held_q is None else held_q[0]
    plain_held = totals.get(flat_key)
    plain = None if plain_held is None else plain_held[0]

    candidate_sum = _add_up(c.value for c in cands)
    offered = [
        concept_qualified,
        same_concept,
        qualified,
        *_derived_targets(plain, one_qualifier, flat_key, qualifier_member_totals),
        plain,
        *_pinned_columns(one_qualifier, flat_key, totals_by_qualifier, pinned),
    ]
    # EXACTLY FIRST: Commercial Metals' four lines are its revenue (2,078 m) to the thousand, and
    # come within half a percent of its three operating segments' total, which is offered before it.
    reconciling = next(
        (
            t
            for near in (lambda _: TOLERANCE_FLOOR, _tolerance)
            for t in offered
            if t is not None and abs(candidate_sum - t) <= near(t)
        ),
        None,
    )
    return _first_defined(
        reconciling,
        concept_qualified,
        same_concept,
        qualified,
        _derived_fallback(plain, one_qualifier, flat_key, qualifier_member_totals),
        plain,
    )


def _pinned_columns(
    qualifier: str | None,
    flat_key: str,
    totals_by_qualifier: dict[str, tuple[float, int]],
    pinned: Sequence[tuple[str, str]],
) -> list[float]:
    """The column a filing states at a pinned qualifier its segment cells do not carry.

    WOORI TAGS ITS SEGMENT CELLS WITHOUT `SegmentConsolidationItemsAxis` AND ITS SEGMENT TOTAL ON
    IT, at `OperatingSegmentsMember` (FY2025, measured 2026-12-23): seven segments summing to that
    12.67 T won column, offered only the consolidated 10.96 T, placed nothing, so neither its
    operating profit nor its total income was served. Each pinned qualifier a cell lacks is tried
    alone, added to the cell's own. OFFERED LAST, never chosen: a split that reconciled before keeps
    its target, and this one is taken only where the members already sum to it."""
    if qualifier is None:
        return []
    own = [part for part in qualifier.split("|") if part]
    present = {part.split("=", 1)[0] for part in own}
    out: list[float] = []
    for axis, member in pinned:
        if axis in present:
            continue
        held = totals_by_qualifier.get(f"{'|'.join(sorted([*own, f'{axis}={member}']))}|{flat_key}")
        if held is not None:
            out.append(held[0])
    return out


def _derived_targets(
    plain: float | None,
    one_qualifier: str | None,
    flat_key: str,
    qualifier_member_totals: dict[str, dict[str, float]],
) -> list[float]:
    """A segment column's total, derived from the other columns, offered and never imposed.

    Segment revenue includes intersegment sales that consolidation removes, so a correct split
    exceeds the consolidated figure by the elimination. Southern Copper's FY2018 10-K states
    7,096,700,000 consolidated and -79,300,000 eliminated, under TWO member names (once in the
    segment table, once in the geography table), and its segments carry no qualifier at all. So
    every qualifier axis with totals for this metric and period is walked, and both the every-member
    and the distinct-VALUE sums are offered. A candidate is accepted only if the members already sum
    to it, so an extra one can rescue a split and never select a wrong target.
    """
    if plain is None:
        return []
    own_axis: str | None = None
    own_member: str | None = None
    if one_qualifier and "|" not in one_qualifier and "=" in one_qualifier:
        own_axis, own_member = one_qualifier.split("=", 1)
    out: list[float] = []
    suffix = f"|{flat_key}"
    for k, bucket in qualifier_member_totals.items():
        if not k.endswith(suffix):
            continue
        axis = k[: len(k) - len(suffix)]
        others = [v for m, v in bucket.items() if not (axis == own_axis and m == own_member)]
        if not others:
            continue
        every = _add_up(others)
        distinct = _add_up(dict.fromkeys(others))
        out.append(plain - every)
        if distinct != every:
            out.append(plain - distinct)
    return out


def _derived_fallback(
    plain: float | None,
    one_qualifier: str | None,
    flat_key: str,
    qualifier_member_totals: dict[str, dict[str, float]],
) -> float | None:
    """The narrower derivation the edge used before `_derived_targets`, kept as the fallback so a
    split that reconciles to nothing is described exactly as it was."""
    if one_qualifier is None or plain is None:
        return None
    if "=" not in one_qualifier or "|" in one_qualifier:
        return None
    axis, member = one_qualifier.split("=", 1)
    bucket = qualifier_member_totals.get(f"{axis}|{flat_key}")
    if bucket is None:
        return None
    others = [v for m, v in bucket.items() if m != member]
    return plain - _add_up(others) if others else None


# ── Finding the instance in a filing ───────────────────────────────────────────────────────────

#: The largest instance read. AEP's 2015 10-K (`aep-20151231.xml`, 127.72 MB) killed the edge
#: worker on every firing for two days, and a killed worker stamps nothing, so the same filing
#: headed the queue for ever.
#:
#: 64 MB SINCE 2026-11-26 (it was 32). Measured in a 2 GB container on the production image: HSBC's
#: FY2024 20-F instance (54.7 MB) peaks at 168 MB and parses in 0.5 s, Santander's FY2022 (35.7
#: MB) at 124 MB. At 32 MB, 60 filings of 28 filers were refused, HSBC's and Santander's every
#: annual report among them; 56 of the 60 fit under 64 MB. The four that do not are 69-91 MB.
MAX_INSTANCE_BYTES = 64 * 1024 * 1024

_LINKBASE = re.compile(r"_(cal|def|lab|pre|ref)\.xml\Z", re.A)
_FILING_SUMMARY = re.compile(r"FilingSummary\.xml\Z", re.A | re.I)
_INSTANCE_NAME = re.compile(r"-\d{8}(_htm)?\.xml\Z", re.A)
_INDEX_HREF = re.compile(r'href="[^"]*/([A-Za-z0-9_-]+\.xml)"', re.A)


def is_instance_name(name: str) -> bool:
    """The instance, not a linkbase or `FilingSummary.xml`, in both eras: `aapl-20250628_htm.xml`
    (inline XBRL, 2019+) and `aapl-20150926.xml` (the standalone instance before it). The edge's
    rule, unchanged: a name it accepts is always chosen first (`_pick_instance`)."""
    if not name.endswith(".xml"):
        return False
    if _LINKBASE.search(name):
        return False
    if _FILING_SUMMARY.match(name):
        return False
    return _INSTANCE_NAME.search(name) is not None


def is_extracted_instance_name(name: str) -> bool:
    """Any instance SEC extracted from an inline XBRL document: `<primary document>_htm.xml`.

    WIDENED 2026-11-14 (the user's decision; umbrella docs/deferred/2026-11-14-an-agent-named-
    instance-is-read-as-no-instance.md). Filing agents name the primary document their own way, so
    the edge's dated rule rejected `scco-20260930x10q_htm.xml`, `form10-q_htm.xml` and
    `desp20260930_10q_htm.xml`, and recorded each filing as having no instance for good. Measured on
    the lane's first wave: 10 of 29 filings, 7 of the 11 read carrying segments; since 2019, 64.7%
    of agent-filed filings had no segment rows against 24.2% self-filed.
    """
    return name.endswith("_htm.xml") and not _LINKBASE.search(name)


def _pick_instance(names: Sequence[str]) -> str | None:
    """The instance among a filing's file names, or None.

    THE EDGE'S RULE FIRST, so every filing it read picks the same file and parity holds: shortest
    of the names it accepts. Only when it accepts none, the one `*_htm.xml` SEC extracted; two or
    more with no dated name are ambiguous and read as no instance, as before.
    """
    dated = [n for n in names if is_instance_name(n)]
    if dated:
        return sorted(dated, key=len)[0]
    extracted = [n for n in names if is_extracted_instance_name(n)]
    return extracted[0] if len(set(extracted)) == 1 else None


def _js_number(value: object) -> float:
    """`Number(value)` for what `index.json` puts in `size`: a numeric string, '' or a number."""
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, int | float):
        return float(value)
    text = _trim(str(value))
    if text == "":
        return 0.0
    try:
        return float(text)
    except ValueError:
        return math.nan


def instance_from_index_json(body: str) -> tuple[str, float | None] | None:
    """(instance file name, its size) from a filing's `index.json`, or None to try the HTML index.

    None covers both an unreadable listing and one naming no instance: `index.json` is INCOMPLETE
    for some filings (Diageo's and Infosys's FY2025 20-Fs list 4 items where the HTML index lists
    the instance), so "no instance here" is not trusted from it. The size it carries is what gates
    `MAX_INSTANCE_BYTES` before the body is fetched. Shortest name wins: a filing occasionally
    carries an amended companion.
    """
    try:
        parsed = json.loads(body)
    except ValueError:
        return None
    directory = parsed.get("directory") if isinstance(parsed, dict) else None
    items = directory.get("item") if isinstance(directory, dict) else None
    if items is None:
        return None
    if not isinstance(items, list):
        return None
    sizes: dict[str, float | None] = {}
    for item in items:
        if item is None:
            return None  # `i.name` of null throws in the edge, which fell through to the HTML
        if not isinstance(item, dict):
            continue
        raw_name = item.get("name")
        name = "" if raw_name is None else str(raw_name)
        if not (is_instance_name(name) or is_extracted_instance_name(name)):
            continue
        size = item.get("size")
        n = _js_number(0 if size is None else size)
        sizes.setdefault(name, None if n == 0 or math.isnan(n) else n)
    picked = _pick_instance(list(sizes))
    return None if picked is None else (picked, sizes[picked])


def instance_from_index_html(html: str) -> str | None:
    """The instance file name from a filing's `<accession>-index.htm`, which carries no size."""
    return _pick_instance([str(m.group(1)) for m in _INDEX_HREF.finditer(html)])


#: One company block of a filing's HTML index: its role in parentheses (`Filer`, `Filed by`,
#: `Subject`, `Reporting`), then its CIK. A name may carry parentheses of its own ("X CORP (DE)"),
#: which the lazy match steps past.
_INDEX_COMPANY = re.compile(
    r'<span class="companyName">[^<]*?\(([^()<]+)\)\s*<acronym[^>]*>CIK</acronym>:\s*'
    r'<a href="[^"]*\bCIK=(\d+)',
    re.A,
)


def filers_from_index_html(html: str) -> list[int]:
    """The CIKs a filing was filed under, from its `<accession>-index.htm`, in page order.

    EDGAR SERVES A FILING'S DOCUMENTS ONLY UNDER A FILER'S CIK, but answers `index.json` and this
    page under whatever CIK the path names. A company that moves to a new CIK (a reorganisation,
    a new holding company, a redomicile) keeps its old filings under the old one, while SEC's map
    and sometimes its submissions name the new one. Measured 2026-11-22 on the three filers this
    happened to: Supernus (1356576, now 1625297), Navient (1593538, now 2152623) and Real Brokerage
    (1862461, listed under Real REMAX Group's 2136387). In each, the instance answered 404 under
    the CIK we asked with and 200 under the filer this page names. Only `Filer` counts: a `Subject`
    or a `Filed by` company does not hold the filing's documents.
    """
    return list(
        dict.fromkeys(int(cik) for role, cik in _INDEX_COMPANY.findall(html) if role == "Filer")
    )


def instance_is_too_large(size: float | None) -> bool:
    """An unknown size is NOT too large: the HTML fallback has none, and refusing it would drop
    every foreign private issuer whose `index.json` is incomplete."""
    return size is not None and size > MAX_INSTANCE_BYTES


# ── The control tables, and the rows a parsed filing becomes ───────────────────────────────────

#: The metrics a segment is read for, as `market.metric` codes (the edge's `SEGMENT_METRICS`).
#: `total_assets`, `long_lived_assets` and `goodwill` are instants.
SEGMENT_METRICS = (
    "revenue",
    "operating_income",
    "capital_expenditure",
    "total_assets",
    "depreciation",
    "cost_of_revenue",
    "long_lived_assets",
    "goodwill",
    # A bank's business lines are stated as its total income (the user's decision, 2026-11-27).
    # No `xbrl_concept` row reads it: only a `segment_total_concept` row does, scoped by industry.
    "total_income",
    # An insurer's, the same way (`_premium_facts`).
    PREMIUMS,
)


@dataclass(frozen=True)
class Vocabulary:
    """The control tables one parse reads, for every regulator: a new axis, concept or member role
    is a row, never a release.

    `parser_version` is the regulator's row of `market.segment_parser` (one per regulator since
    2026-11-26). Every filing read is stamped with it (`security_filing.segments_parser_version`),
    and raising it makes that regulator's filings due again, and no other's. It is a row and not a
    `code_version` because the unit of work is the FILING, and a filer's partition holds many:
    226,000 SEC accounts filings cannot be a partition each.
    """

    axes: tuple[AxisSpec, ...]
    concepts: tuple[ConceptSpec, ...]
    roles: tuple[MemberRole, ...]
    parser_version: int
    #: Totals consulted only when `concepts` place no revenue split in a filing
    #: (`segment_total_concept.fallback`): see `segment_facts`.
    fallback_concepts: tuple[ConceptSpec, ...] = ()
    #: Members that are places (`segment_member` rows of kind geography), for `_one_kind`.
    geography: frozenset[str] = frozenset()


class VocabularyEmpty(RuntimeError):
    """A control table has no rows. Parsing would read every filing as disclosing nothing, and
    stamp it as read."""


def unread_sql(regulator: str) -> str:
    """The SQL predicate over `market.security_filing f`: not yet read at `regulator`'s parser
    version. Every queue, sensor and check of a regulator's lane builds on this one piece of SQL,
    so they cannot disagree about what is left.

    `regulator` is a module constant (`REGULATOR`), never input. A regulator with no
    `segment_parser` row compares against NULL, so only never-read filings would be due; the
    deployment's guard test keeps a row for every enabled regulator.
    """
    return f"""
       (f.segments_parsed_at is null
        or coalesce(f.segments_parser_version, 0)
           < (select p.version from market.segment_parser p where p.regulator = '{regulator}'))
"""


def vocabulary(conn: Any, regulator: str) -> Vocabulary:
    """`segment_axis`, the segment metrics' `xbrl_concept` rows plus `regulator`'s own
    `segment_total_concept` rows, `segment_member_class`, and `regulator`'s parser version.
    Ordered, so two runs read them identically.

    THE TOTAL CONCEPTS ARE SCOPED PER REGULATOR because `xbrl_concept` is read by every
    regulator's segment parser and by the SEC statement lane: `RevenueFromSaleOfGoods` is a
    component of revenue in DART instances, so a concept added for one regulator must not reach the
    others. A concept in both tables takes the higher priority. A `fallback` row is kept apart in
    `fallback_concepts` (`segment_facts`).
    """
    with conn.cursor() as cur:
        cur.execute(
            "select axis, kind, priority, required_member from market.segment_axis order by axis"
        )
        axes = tuple(AxisSpec(str(a), str(k), int(p), r) for a, k, p, r in cur.fetchall())
        # A ROW SCOPED TO AN INDUSTRY STAYS ITS OWN ROW, never merged into an unscoped one: merged,
        # its scope would be lost and it would apply to every filer.
        cur.execute(
            "select metric_code, concept, max(priority), null::int, null::int from ("
            "  select metric_code, concept, priority from market.xbrl_concept"
            "   where metric_code = any(%s)"
            "  union all"
            "  select metric_code, concept, priority from market.segment_total_concept"
            "   where regulator = %s and metric_code = any(%s) and not fallback"
            "     and sic_from is null"
            ") c group by metric_code, concept"
            " union all"
            " select metric_code, concept, priority, sic_from, sic_to"
            "   from market.segment_total_concept"
            "  where regulator = %s and metric_code = any(%s) and not fallback"
            "    and sic_from is not null"
            " order by 1, 2, 4 nulls first, 5",
            (
                list(SEGMENT_METRICS),
                regulator,
                list(SEGMENT_METRICS),
                regulator,
                list(SEGMENT_METRICS),
            ),
        )
        concepts = tuple(
            ConceptSpec(str(m), str(c), int(p), _int_or_none(lo), _int_or_none(hi))
            for m, c, p, lo, hi in cur.fetchall()
        )
        cur.execute(
            "select metric_code, concept, priority, sic_from, sic_to"
            "  from market.segment_total_concept"
            " where regulator = %s and metric_code = any(%s) and fallback"
            " order by metric_code, concept, sic_from nulls first, sic_to",
            (regulator, list(SEGMENT_METRICS)),
        )
        fallback = tuple(
            ConceptSpec(str(m), str(c), int(p), _int_or_none(lo), _int_or_none(hi))
            for m, c, p, lo, hi in cur.fetchall()
        )
        cur.execute(
            "select member_code from market.segment_member where kind = 'geography'"
            " order by member_code"
        )
        geography = frozenset(str(m) for (m,) in cur.fetchall())
        cur.execute(
            "select member_code, class from market.segment_member_class order by member_code"
        )
        roles = tuple(MemberRole(str(m), str(c)) for m, c in cur.fetchall())
        cur.execute("select version from market.segment_parser where regulator = %s", (regulator,))
        found = cur.fetchone()
    if not axes:
        raise VocabularyEmpty("market.segment_axis is empty: every filing would yield nothing")
    if not concepts:
        raise VocabularyEmpty("market.xbrl_concept has no segment metric: nothing would be read")
    if found is None or found[0] is None:
        raise VocabularyEmpty(
            f"market.segment_parser has no row for {regulator}: its filings would be stamped with "
            "a version nothing compares against"
        )
    return Vocabulary(axes, concepts, roles, int(found[0]), fallback, geography)


def _int_or_none(value: object) -> int | None:
    return None if value is None else int(str(value))


def segment_facts(
    xml: str,
    vocabulary: Vocabulary,
    sic: int | None = None,
    extra_facts: Sequence[RawFact] = (),
) -> list[SegmentFact]:
    """`segment_facts_from` with the vocabulary's own concepts, and with its fallback totals added
    only when those place no revenue split in this filing.

    WHY A FALLBACK AND NOT ONE MORE CONCEPT. Measured 2026-11-26 over every held SEC annual filing
    of FY2023+: adding bank and utility revenue totals (`RevenuesNetOfInterestExpense`,
    `RevenueAndOperatingIncome`, `RegulatedAndUnregulatedOperatingRevenue`) to the vocabulary gave
    15 filings of 6 companies their first split (Goldman, Nomura, NextEra, DTE, XP, Community
    Financial), and also changed 24 filings of 13 companies that already had one. A second total
    the members sum to competes with the first: Equinor's served FY2023 split moved from
    155.9 bn to 106.8 bn and NatWest's from 16.6 bn to 13.2 bn, and Enel Chile lost a year. As a
    fallback, a filing that places a revenue split keeps exactly what it placed.

    `sic` is the filer's SEC industry: a concept scoped to an industry (`ConceptSpec.applies_to`) is
    read only for a filer inside it, and never when the industry is unknown. A fallback may place a
    bank's TOTAL INCOME split instead of a revenue split (Santander's segment `GrossProfit`).

    An insurer's premiums are read apart, and added (`_premium_facts`).
    """
    mine = tuple(c for c in vocabulary.concepts if c.applies_to(sic))
    premiums = tuple(c for c in mine if c.metric_code == PREMIUMS)
    concepts = tuple(c for c in mine if c.metric_code != PREMIUMS)
    facts = _company_facts(xml, vocabulary, concepts, sic, extra_facts)
    return [*facts, *_premium_facts(xml, vocabulary, premiums)] if premiums else facts


def _premium_facts(
    xml: str, vocabulary: Vocabulary, premiums: Sequence[ConceptSpec]
) -> list[SegmentFact]:
    """The filing's premiums by segment, read as though it stated nothing else.

    APART, SO THAT NEITHER MOVES THE OTHER. One split is shared by every metric on an axis, and a
    split learned from premiums would place an insurer's stray segment revenue as if it were the
    company's. A split needs two lines that state something, as a fallback's does; every other
    figure is kept, unplaced."""
    facts = segment_facts_from(
        xml, vocabulary.axes, premiums, vocabulary.roles, vocabulary.geography
    )
    lines: Counter[tuple[object, ...]] = Counter(
        (_bucket(f), f.partition_id) for f in facts if f.partition_id > 0 and f.value
    )
    return [
        replace(f, partition_id=0, reconciled_to=None)
        if f.partition_id > 0 and lines[_bucket(f), f.partition_id] < 2
        else f
        for f in facts
    ]


def _company_facts(
    xml: str,
    vocabulary: Vocabulary,
    concepts: Sequence[ConceptSpec],
    sic: int | None,
    extra_facts: Sequence[RawFact],
) -> list[SegmentFact]:
    """`segment_facts` for everything but premiums, `concepts` being the filer's own."""
    fallback = tuple(c for c in vocabulary.fallback_concepts if c.applies_to(sic))
    facts = segment_facts_from(
        xml, vocabulary.axes, concepts, vocabulary.roles, vocabulary.geography, extra_facts
    )
    if not fallback or places_a_split(facts):
        return facts
    widened = segment_facts_from(
        xml,
        vocabulary.axes,
        (*concepts, *fallback),
        vocabulary.roles,
        vocabulary.geography,
        extra_facts,
    )
    if not _splits_the_company(widened, xml, concepts):
        return _with_the_figures_of(facts, widened)
    return beside(facts, widened)


def _with_the_figures_of(
    facts: Sequence[SegmentFact], refused: Sequence[SegmentFact]
) -> list[SegmentFact]:
    """`facts`, and unplaced beside them the figures only a refused reading holds.

    A RULE DECIDES THE SPLIT, NEVER WHAT IS KEPT (the user, 2026-12-06): NextEra states one
    segment's revenue on the axis, 7,542 m of 24,753 m. That is no split of the company, and it is
    still what the filing says of that segment."""

    def key(f: SegmentFact) -> tuple[object, ...]:
        return (*_bucket(f), f.member_code, f.qualifiers)

    held = {key(f) for f in facts}
    return [
        *facts,
        *(
            replace(f, partition_id=0, reconciled_to=None)
            for f in refused
            if f.metric_code in _ADDS_UP and key(f) not in held
        ),
    ]


def beside(facts: Sequence[SegmentFact], widened: Sequence[SegmentFact]) -> list[SegmentFact]:
    """`widened`, a second reading made to give a filing its split, with every split another metric
    had in `facts` left as it was.

    Universal Corporation's long-lived assets are complete in four countries, and followed the
    fallback's revenue into two; Capital One's goodwill is complete in three segments, and followed
    its computed income into one."""
    split = {_bucket(f) for f in facts if f.partition_id > 0 and f.metric_code not in _ADDS_UP}
    return [
        *(f for f in widened if _bucket(f) not in split),
        *(f for f in facts if _bucket(f) in split),
    ]


def _bucket(f: SegmentFact) -> tuple[str, str | None, str | None, str, str, str]:
    """What one split is of: a metric over one period, on an axis or inside a parent."""
    return (f.axis, f.parent_axis, f.parent_member, f.metric_code, f.period_type, f.period_ending)


def _splits_the_company(
    widened: Sequence[SegmentFact], xml: str, concepts: Sequence[ConceptSpec]
) -> bool:
    """Whether one of the splits the fallback placed is a split of the company: two lines or more
    that state something, and together a quarter or more of the revenue the filing states for it.

    ONE LINE IS NOT A SPLIT: Kimco's lease income is one line, `RealEstateRentalOperations`, and a
    page would show it as 100% of itself. FIRST CITIZENS' RAIL LEASE INCOME by segment is 11% of the
    bank. Not half: a bank's net revenue is what is left of its revenue after interest, 38% of
    Nomura's for FY2024. The lines are summed, since a split another metric placed can hold one line
    of 23 m against a total of 4,923 m (Aegon's insurance revenue by region).

    The company's revenue is the largest it states, as in `segment_facts_from`. A filing that states
    no revenue has nothing to be measured by."""
    contexts = parse_contexts(xml)
    company: dict[tuple[str, str], float] = {}
    for f in parse_facts(xml, [c for c in concepts if c.metric_code == "revenue"]):
        ctx = contexts.get(f.ctx_ref)
        if ctx is None or ctx.dims or not ctx.start or not ctx.end:
            continue
        period = (ctx.start, ctx.end)
        company[period] = max(f.value, company.get(period, f.value))
    lines: dict[tuple[str, int, str, str | None, str], list[float]] = {}
    for row in widened:
        if row.partition_id > 0 and not row.parent_member and row.metric_code in _ADDS_UP:
            key = (row.axis, row.partition_id, row.metric_code, row.period_start, row.period_ending)
            lines.setdefault(key, []).extend([row.value] if row.value else [])
    return any(
        len(values) >= 2
        and (
            metric != "revenue"
            or (stated := company.get((start or "", end))) is None
            or sum(values) >= stated * _A_PART_OF_THE_COMPANY
        )
        for (_, _, metric, start, end), values in lines.items()
    )


def places_a_revenue_split(facts: Sequence[SegmentFact]) -> bool:
    """A flat revenue member placed in a partition: what the stock page serves."""
    return any(
        f.metric_code == "revenue" and f.partition_id > 0 and not f.parent_member for f in facts
    )


def places_a_split(facts: Sequence[SegmentFact]) -> bool:
    """A flat revenue or total-income member placed in a partition. A bank's business lines are
    its total income, and the page serves them as it serves a revenue split."""
    return any(
        f.metric_code in ("revenue", "total_income") and f.partition_id > 0 and not f.parent_member
        for f in facts
    )


#: Periods for which a security holds placed revenue splits from more than one regulator (Phase 6c
#: decision 2: one regulator per security). The home lanes skip a company the SEC covers and the
#: sibling extension fills holes only, so this must stay empty; if it is not, the stock page shows
#: two splits for one year. Measured 2026-11-26: 0 periods, 6.9 s over 2.28 M rows, which is why
#: the check runs with the daily classification and not with every SEC wave.
#: THE SMALLEST AND THE LARGEST SOURCE, NOT A COUNT OF DISTINCT ONES, which sorts every row, and in
#: a CTE of its own, or the order wanted outside turns it into 1.3 M index lookups. The count passed
#: the worker's two minutes at 5.4 M rows (2026-12-26).
TWO_REGULATORS = """
with two as materialized (
  select g.security_id, g.period_type, g.period_ending,
         min(g.source_code) || '+' || max(g.source_code) sources
    from market.security_segment g
   where g.metric_code = 'revenue' and g.partition_id > 0 and g.parent_member is null
   group by 1, 2, 3
  having min(g.source_code) <> max(g.source_code))
select count(*), count(distinct security_id),
       (array_agg(security_id::text || ' ' || period_type || ' ' || period_ending || ' '
                  || sources order by period_ending desc))[1:10]
  from two
"""


@dataclass(frozen=True)
class TwoRegulators:
    """Periods holding placed revenue splits from two regulators, with up to ten examples."""

    periods: int
    securities: int
    sample: tuple[str, ...]


def two_regulators(conn: Any) -> TwoRegulators:
    """What `TWO_REGULATORS` finds."""
    with conn.cursor() as cur:
        cur.execute(TWO_REGULATORS)
        found = cur.fetchone()
    if found is None:
        return TwoRegulators(0, 0, ())
    periods, securities, sample = found
    return TwoRegulators(int(periods or 0), int(securities or 0), tuple(sample or ()))


#: `market.security_segment`'s key. `parent_key` is generated (`coalesce(parent_member, '')`): it
#: is carried by every row for the dedupe and never inserted (`writers.upsert(computed=...)`).
#: THE ACCESSION IS NOT IN IT, on purpose: a newer filing restating a period takes the row over.
SEGMENT_KEY = (
    "security_id",
    "axis",
    "member_code",
    "parent_key",
    "metric_code",
    "period_type",
    "period_ending",
    # The figure's other dimensions (2026-12-06): `''` for a figure of a split.
    "qualifiers",
)
#: What a parse may change. `as_of` is last and is left out of the comparison: it says when the
#: document was read, and a re-read that changes nothing must not rewrite the row.
SEGMENT_UPDATE = (
    "period_start",
    "value",
    "currency_code",
    "partition_id",
    "parent_axis",
    "parent_member",
    "reconciled_to",
    "accession_number",
    "source_code",
    "computed",
    "as_of",
)
SEGMENT_COMPARE = SEGMENT_UPDATE[:-1]
#: The key a filing's own rows are retracted on, within (security, accession).
SEGMENT_RETRACT_KEY = SEGMENT_KEY[1:]
SEGMENT_RETRACT_TYPES = {
    "axis": "text",
    "member_code": "text",
    "parent_key": "text",
    "metric_code": "text",
    "period_type": "text",
    "period_ending": "date",
    "qualifiers": "text",
}

#: A filing read is stamped whether or not it had segments: "this filing discloses none" is a
#: permanent fact about an immutable document. Never stamped for a document that was not read.
STAMP_PARSED = """
update market.security_filing
   set segments_parsed_at = %s, segments_parser_version = %s
 where accession_number = %s and security_id = any(%s::uuid[])
"""


def _numeric(value: float) -> int | Decimal:
    """A parsed figure as the number the edge stored: JS serialised a float by its shortest
    round-trip digits, and Postgres read that text exactly. Passing the float itself would have
    Postgres round it to 15 significant digits on the way into `numeric`."""
    if value.is_integer():
        return int(value)
    return Decimal(repr(value))


def segment_rows(
    facts: Iterable[SegmentFact],
    *,
    security_id: str,
    accession: str,
    source: str,
    as_of: str,
    known_currencies: Collection[str],
) -> tuple[list[dict[str, Any]], Counter[str]]:
    """One filing's facts as `market.security_segment` rows for one security.

    A ROW IN A CURRENCY `market.currency` DOES NOT HOLD IS WITHHELD AND COUNTED: the column
    references that table, so one such row would fail the filing's whole write. The edge inserted
    the code instead; a lane does not mint reference data.
    """
    rows: list[dict[str, Any]] = []
    stats: Counter[str] = Counter()
    for f in facts:
        if f.currency not in known_currencies:
            stats["currency_unknown"] += 1
            continue
        rows.append(
            {
                "security_id": security_id,
                "axis": f.axis,
                "member_code": f.member_code,
                "parent_key": f.parent_member or "",
                "metric_code": f.metric_code,
                "period_type": f.period_type,
                "period_ending": f.period_ending,
                "period_start": f.period_start,
                "value": _numeric(f.value),
                "currency_code": f.currency,
                "partition_id": f.partition_id,
                "parent_axis": f.parent_axis,
                "parent_member": f.parent_member,
                "reconciled_to": None if f.reconciled_to is None else _numeric(f.reconciled_to),
                "accession_number": accession,
                "source_code": source,
                "as_of": as_of,
                "qualifiers": f.qualifiers,
                "computed": f.computed,
            }
        )
        stats["placed" if f.partition_id > 0 else "unplaced"] += 1
        if f.qualifiers:
            stats["qualified"] += 1
    return rows, stats
