"""ESEF annual reports, as filings.xbrl.org serves them in xBRL-JSON: their segment note read
against their own tagged figures (Phase 6c step 7).

WHY THE TEXT BLOCK. ESEF mandates detailed tagging of the primary statements only; the IFRS 8 note
is block-tagged (`ifrs-full:DisclosureOfEntitysReportableSegmentsExplanatory`), so its numbers are
in the block's own HTML tables, not in facts. Measured 2026-11-28: L'Oréal's four divisions sum
in that table to the 44 052,0 €m the report tags as `ifrs-full:Revenue`.

THE TABLES ARE IN EACH COUNTRY'S OWN CONVENTIONS. `5 163,0` (French), `16.845` (Spanish),
`76 513`, with an en dash for a minus (Swedish), `21,622.4` (English).
`segment_note.read_note(detect_numbers=True)`
reads each table's convention from its own cells, and `infer_scale=True` takes the table's unit
from the one scale under which a line adds up to a tagged figure: Iberdrola, Inditex and Atlas
Copco state their unit in prose or not at all.

xBRL-JSON's periods END EXCLUSIVE: `2025-01-01T00:00:00/2026-01-01T00:00:00` is calendar 2025,
and an instant at `2026-01-01T00:00:00` is the close of 2025-12-31.
"""

from __future__ import annotations

import datetime as dt
import json
import re
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from dataclasses import dataclass, replace
from typing import Any, Literal

from muffin_ingest.facets import lined, positioned, segments
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.providers import xbrl_org

#: The regulator: `disclosure_source`, `security_filer`, `filing_form` and `segment_parser` rows.
REGULATOR = "esef"
#: The provider: `market.data_source` of every filing and segment row this lane writes.
SOURCE = xbrl_org.PROVIDER
PREFIX = "esef:"
#: `filing_form` code: the annual financial report, the only report ESEF mandates.
ANNUAL = "AFR"

#: How far a printed total may be from the tagged figure it is: half of its fifth digit.
_SAME_TOTAL = 5e-5
#: The dimensions every fact carries; a fact with any other is dimensional, and never an anchor.
_PLAIN = frozenset({"concept", "entity", "period", "unit", "language"})


# ── The vocabulary ─────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Vocabulary:
    note: sn.NoteVocabulary
    #: Local-name patterns of the blocks holding the note, in priority order.
    blocks: tuple[str, ...]
    axes: Mapping[str, str]
    parser_version: int
    #: The note vocabulary for a BANK's report (`bank_concept` rules first), and the concepts whose
    #: presence makes a report a bank's (`bank_signal`). `RevenueAndOperatingIncome` is DNB's total
    #: income and SCA's and De'Longhi's revenue; only DNB tags its net interest income
    #: (`InterestRevenueExpense`) and net fee income, measured over seven reports 2026-12-20.
    bank_note: sn.NoteVocabulary | None = None
    bank_signals: tuple[str, ...] = ()
    #: Patterns of the blocks holding the REVENUE note (`block` rows of the role `revenue`), read
    #: only where the segment note places nothing: a company of one segment states its regions and
    #: its products there, and tags no segment note, or one that says it has one segment.
    revenue_blocks: tuple[str, ...] = ()
    #: The names of places a revenue note is read with besides `member`'s (`revenue_member` rows):
    #: every country in the languages these reports are in. In a segment note BBVA's and Sagax's
    #: countries ARE their segments, and there the wider list made them geography.
    revenue_members: tuple[sn.Heading, ...] = ()


def build_vocabulary(
    rules: Sequence[tuple[str, str, str]], axes: Sequence[tuple[str, str]], parser_version: int
) -> Vocabulary:
    """The reader's vocabulary from its control rows, in the order given (priority, highest
    first). A vocabulary with no block, heading or label is refused: it would read every report as
    empty."""
    by_rule: dict[str, list[tuple[str, str]]] = {}
    for rule, pattern, role in rules:
        by_rule.setdefault(rule, []).append((pattern, role))
    for needed in ("block", "heading", "label"):
        if not by_rule.get(needed):
            raise segments.VocabularyEmpty(f"no `{needed}` rule for {REGULATOR}")
    axis_by_kind: dict[str, str] = {}
    for kind, axis in axes:
        if kind in axis_by_kind:
            raise ValueError(f"two {REGULATOR} axes of kind {kind}: {axis_by_kind[kind]}, {axis}")
        axis_by_kind[kind] = axis
    note = sn.NoteVocabulary(
        headings=tuple(sn.Heading(p, r) for p, r in by_rule["heading"]),
        labels=tuple(sn.Label(p, r) for p, r in by_rule["label"]),
        members=tuple(sn.Heading(p, r) for p, r in by_rule.get("member", [])),
        concepts=tuple((r, p) for p, r in by_rule.get("concept", [])),
        spaced=True,
        split_words=True,
        concept_decides=True,
        countries=tuple(sn.Heading(p, r) for p, r in by_rule.get("revenue_member", [])),
    )
    bank_concepts = tuple((r, p) for p, r in by_rule.get("bank_concept", []))
    signals = tuple(p for p, _ in by_rule.get("bank_signal", []))
    return Vocabulary(
        note=note,
        blocks=tuple(p for p, role in by_rule["block"] if role != "revenue"),
        revenue_blocks=tuple(p for p, role in by_rule["block"] if role == "revenue"),
        revenue_members=note.countries,
        axes=axis_by_kind,
        parser_version=parser_version,
        bank_note=(
            replace(note, concepts=bank_concepts + note.concepts, bank=True)
            if bank_concepts and signals
            else None
        ),
        bank_signals=signals,
    )


# ── Reading a report ───────────────────────────────────────────────────────────────────────────


def _local(concept: str) -> str:
    return concept.split(":", 1)[-1]


def _day_before(stamp: str) -> str:
    """`2026-01-01T00:00:00` -> `2025-12-31`: the last day a period ending exclusive covers. A
    stamp with a time of day (rare) is that day."""
    day = dt.date.fromisoformat(stamp[:10])
    if stamp[11:19] in ("", "00:00:00"):
        day -= dt.timedelta(days=1)
    return day.isoformat()


def period_of(period: str) -> tuple[str | None, str | None, str | None]:
    """(start, end, instant) of an xBRL-JSON period, ends made inclusive."""
    if "/" in period:
        start, end = period.split("/", 1)
        return start[:10], _day_before(end), None
    return None, None, _day_before(period)


def anchors_of(facts: Mapping[str, Mapping[str, Any]]) -> list[sn.Anchor]:
    """Every non-dimensional monetary fact, as the figure a line may total to."""
    out: list[sn.Anchor] = []
    for fact in facts.values():
        dims = fact.get("dimensions") or {}
        unit = str(dims.get("unit") or "")
        if not unit.startswith("iso4217:") or set(dims) - _PLAIN:
            continue
        try:
            value = float(fact["value"])
        except (TypeError, ValueError, KeyError):
            continue
        start, end, instant = period_of(str(dims.get("period") or ""))
        out.append(
            sn.Anchor(str(dims["concept"]), value, start, end, instant, unit.split(":", 1)[1])
        )
    return out


def stated_unit(facts: Mapping[str, Mapping[str, Any]]) -> float | None:
    """The unit the report states its figures in, from the precision its tags carry: a report in
    millions tags `decimals: -6`, or -5 where it prints one decimal. None where no precision holds
    for most of its figures."""
    found: Counter[int] = Counter()
    for fact in facts.values():
        dims = fact.get("dimensions") or {}
        decimals = fact.get("decimals")
        if str(dims.get("unit") or "").startswith("iso4217:") and isinstance(decimals, int):
            found[decimals] += 1
    if not found:
        return None
    decimals, n = found.most_common(1)[0]
    unit = {-6: 1e6, -5: 1e6, -3: 1e3, -2: 1e3, 0: 1.0}.get(decimals)
    return unit if 2 * n > sum(found.values()) else None


def blocks_of(
    facts: Mapping[str, Mapping[str, Any]], patterns: Sequence[str]
) -> list[tuple[str, str]]:
    """The note's blocks as (concept, HTML), in the vocabulary's order; a concept the report
    states twice (two languages) is read once, the longest text."""
    found: dict[str, str] = {}
    for fact in facts.values():
        dims = fact.get("dimensions") or {}
        concept = str(dims.get("concept") or "")
        value = fact.get("value")
        if not isinstance(value, str) or set(dims) - _PLAIN:
            continue
        matches = any(re.search(p, _local(concept)) for p in patterns)
        if matches and len(value) > len(found.get(concept, "")):
            found[concept] = value
    ordered: list[tuple[str, str]] = []
    for pattern in patterns:
        for concept in sorted(found):
            if re.search(pattern, _local(concept)) and all(c != concept for c, _ in ordered):
                ordered.append((concept, found[concept]))
    return ordered


@dataclass(frozen=True)
class ReportRead:
    """What a report came to: the block read (None when it files none of the vocabulary's), the
    period it covers, and the note's read."""

    block: str | None
    note: sn.NoteRead


def load(body: bytes) -> Mapping[str, Mapping[str, Any]]:
    """The report's facts."""
    data = json.loads(body)
    facts = data.get("facts") if isinstance(data, dict) else None
    return facts if isinstance(facts, dict) else {}


def is_bank(anchors: Sequence[sn.Anchor], signals: Sequence[str]) -> bool:
    """Whether the report states a bank's figures: an undimensioned fact above zero under a
    `bank_signal` concept. NOS, a telecoms company, tags its net finance cost as
    `InterestRevenueExpense`, and its revenue read as a bank's total income."""
    return any(a.value > 0 and any(re.search(p, a.local_name) for p in signals) for a in anchors)


def read_report(body: bytes, vocabulary: Vocabulary) -> ReportRead:
    """A report's segment note read against its own figures, and its revenue note for the kinds of
    split the segment note does not state.

    THE SEGMENT NOTE IS READ TWICE, with the short list of places and with every country's name.
    Sandvik, Holmen and OMV print a table of countries under the heading of their segments: with the
    short list it was served as their businesses, and kept their real ones out. Telia's and Tele2's
    countries ARE their segments, and with the long list they were regions. So the long list counts
    only where the note still states a split by business without that table (`_with_every_place`).

    THE REVENUE NOTE gives what the segment note leaves out (`_with_revenue_note`): JDE Peet's
    regions are in one and its coffee and tea in the other."""
    facts = load(body)
    anchors = anchors_of(facts)
    names = (
        vocabulary.bank_note
        if vocabulary.bank_note is not None and is_bank(anchors, vocabulary.bank_signals)
        else vocabulary.note
    )
    unit = stated_unit(facts)
    # A NOTE TAGGED AS A CONVERTED PAGE holds no table, only positioned spans (Novo Nordisk, most
    # of Denmark and Norway): rebuilt as tables, it is read like any other.
    blocks = [(concept, _as_tables(text)) for concept, text in blocks_of(facts, vocabulary.blocks)]
    every_place = replace(names, members=names.members + vocabulary.revenue_members)
    axes = dict(vocabulary.axes)
    head, first = _segment_blocks(blocks, anchors, names, axes, unit)
    if vocabulary.revenue_members:
        head = _with_every_place(
            head, _segment_blocks(blocks, anchors, every_place, axes, unit)[0], axes
        )
        if head is None or any(t.outcome == "no_kind" for t in head.note.printed):
            # A TABLE TAKEN FOR REGIONS, OF WHICH NOTHING CAME, is read as what the note is about:
            # Hexpol's two divisions stand over its markets. It adds a kind or a year the note does
            # not state otherwise: Sandvik's countries took its divisions' place when it went first,
            # and SSP's `Air` and `Rail` its regions'.
            last, _ = _segment_blocks(blocks, anchors, every_place, axes, unit, by_subject=True)
            business = axes["business"]
            lines = [f for f in last.note.facts if f.partition_id] if last is not None else []
            lines = [f for f in lines if f.axis == business]
            if last is not None and lines:
                if head is not None and business in _newest_names(head.note.facts):
                    more = ReportRead(last.block, sn.NoteRead(facts=lines, read=1))
                    head, _ = _with_revenue_note(head, more)
                else:
                    head = _with_every_place(head, last, axes)
    revenue = _revenue_note(facts, vocabulary, anchors, every_place, axes, unit)
    if head is None:
        return revenue or first or ReportRead(None, sn.NoteRead())
    if revenue is None:
        return head
    out, again = _with_revenue_note(head, revenue)
    if again:
        # THE SEGMENTS' TABLE CAME FIRST THERE, and the first table to state a split keeps it:
        # Tomra repeats its divisions over what it earns from equipment, service and leases. Only
        # the SEGMENT note's lines are known: Johnson Matthey's products of one year, just read
        # from this note, kept its other year's out.
        known = frozenset().union(*_newest_names(head.note.facts).values())
        rest = _revenue_note(facts, vocabulary, anchors, every_place, axes, unit, known=known)
        if rest is not None:
            out, _ = _with_revenue_note(out, rest)
    return out


def _revenue_note(
    facts: Mapping[str, Mapping[str, Any]],
    vocabulary: Vocabulary,
    anchors: Sequence[sn.Anchor],
    names: sn.NoteVocabulary,
    axes: dict[str, str],
    unit: float | None,
    known: Set[str] = frozenset(),
) -> ReportRead | None:
    """What the revenue note's blocks place: H&M's countries, Moncler's two brands. Its tables also
    hold contract balances and customers, so only what adds up to a tagged figure counts, and a
    table that names no kind lists what was sold. A total the table adds up itself (Moncler prints
    it over its brands) is taken where the report tags the same figure."""
    # Evolution's total is rounded to a tenth of a million.
    tagged = sorted(a.value for a in anchors if a.value)

    def is_tagged(total: float | None) -> bool:
        return any(abs(v - (total or 0.0)) <= abs(v) * _SAME_TOTAL for v in tagged)

    revenue: ReportRead | None = None
    for concept, text in blocks_of(facts, vocabulary.revenue_blocks):
        tables = _as_tables(text)
        for own in (False, True):
            note = _note_of(
                tables, anchors, names, axes, unit,
                own=own, unnamed="product", known=known, by_subject=own,
                is_total=is_tagged if own else None, least=_LEAST_OF_REVENUE,
            )  # fmt: skip
            if own:
                # (Each split on its own: Ithaca's note also adds up a year's barrels, and with one
                # total untagged its products were dropped.)
                facts_kept = [
                    f if is_tagged(f.reconciled_to) else replace(f, partition_id=0)
                    for f in note.facts
                ]
                note = replace(note, facts=facts_kept)
            if any(f.partition_id for f in note.facts):
                break
        else:
            continue
        note = replace(note, facts=_by_kind(note.facts, names, axes))
        read = ReportRead(concept, note)
        revenue = (
            read
            if revenue is None
            else ReportRead(revenue.block, _with_later_block(revenue.note, note))
        )
    return revenue


#: When a sale counts as revenue, spaces taken out: `at a point in time`, `över tid`.
_TIMING = re.compile(
    r"(?i)pointintime|overtime|overaperiod|övertid|overtid|tidpunkt|tidspunkt|tillfälle"
    r"|unmoment|progressivement|ajankulu|ajanhetk|momentodeltiempo|alolargodeltiempo"
    r"|zeitpunkt|zeitraum|χρονικ[ήη]στιγμ|β[άα]θοςχρ[όο]νου|π[άα]ροδοτουχρ[όο]νου|aolongodotempo"  # noqa: RUF001
)
#: A currency's name, spaces taken out.
_CURRENCY = re.compile(
    r"(?i)^(euros?|eur|usd|gbp|sek|nok|dkk|chf|d[óo]lar\w*|\w*dollars?|pesos?\w*|realbrasil\w*"
    r"|\w*sterling|liraturca|\w*(krona|kronor|kroner|krone)|\w*monedas?|\w*currenc(y|ies)"
    r"|\w*devises|\w*valut[ae]r?|sol(es)?peruanos?|bolivar\w*|yen\w*)$"
)


#: A line about contracts or about one customer, spaces taken out: nothing that is sold.
_CONTRACT = re.compile(
    r"(?i)contract(assets?|liabilit)|performanceobligation|obligationsdeperformance"
    r"|previouslyincluded|^(kund|customer|client|cliente|kunde)\d"
    # What IFRS 15 covers beside what it does not: Viohalco's sales and its rents, OMV's `Umsätze
    # aus Kundenverträgen` and `aus anderen Quellen`.
    r"|contractswithcustomers|kundenvertr[äa]g|vertr[äa]genmitkund|avtalmedkunder"
    r"|contrats(aveclesclients|conclusavec)|contrato?scom?clientes|contratticoni?clienti"
    r"|συμβ[άα]σειςμεπελ[άα]τες"
)


def _by_kind(
    facts: Sequence[segments.SegmentFact], names: sn.NoteVocabulary, axes: Mapping[str, str]
) -> list[segments.SegmentFact]:
    """The revenue note's splits under what their members are.

    A list of places, two in three or more, is by region, whatever stands over it: Dynavox heads
    `Europa, Nordamerika, Övriga` in a row of the table, and it read as three products. A list of
    currencies (Mapfre) or of the times a sale counts at (`Tjänster överförda över tid`, twice, and
    `vid en given tidpunkt`) is no split of what is sold, nor are contract balances, customers
    (`Kund 1`) or the lines of a bank's income statement (Swedbank's `Räntenetto`): its figures
    stay, unplaced.

    ONE LIST IS JUDGED, the first a table states: Borregaard sets its regions over its product
    groups, two lists that each come to its revenue."""
    geography = axes["geography"]
    splits: dict[sn.SplitKey, list[segments.SegmentFact]] = {}
    for f in facts:
        if f.partition_id == 1:
            splits.setdefault(sn.split_key(f), []).append(f)
    regions: set[sn.SplitKey] = set()
    none: set[sn.SplitKey] = set()
    for key, lines in splits.items():
        members = [re.sub(r"\s", "", f.member_code.removeprefix(PREFIX)) for f in lines]
        if key[0] == geography:
            continue
        if 3 * sn.count_places(lines, PREFIX, names) >= 2 * len(set(members)):
            # Its own split by region stands where the note states one.
            (none if (geography, *key[1:]) in splits else regions).add(key)
        elif (
            key[1] == "total_income" and 2 * sn.income_lines(lines, PREFIX) >= len(lines)
        ) or 2 * sum(bool(_CURRENCY.match(m) or _CONTRACT.search(m)) for m in members) >= len(
            members
        ):
            none.add(key)
        elif all(_TIMING.search(m) for m in members):
            sold = [f.member_code.removeprefix(PREFIX).split()[0] for f, m in
                    zip(lines, members, strict=True) if not _TIMING.match(m)]  # fmt: skip
            # Elekta's `Utrustning` and `Mjukvara`, each `vid viss tidpunkt`, are two products.
            if len(set(sold)) < 2:
                none.add(key)
    return [
        replace(f, axis=geography) if f.partition_id == 1 and sn.split_key(f) in regions
        else replace(f, partition_id=0) if sn.split_key(f) in none
        else f
        for f in facts
    ]  # fmt: skip


def _newest_names(facts: Sequence[segments.SegmentFact]) -> dict[str, set[str]]:
    """axis -> the names its split of the newest period holds. An older year may come from another
    table: Swedbank's segments are its business areas in 2024 and its product areas in 2023."""
    placed = [f for f in facts if f.partition_id == 1]
    newest: dict[str, str] = {}
    for f in placed:
        newest[f.axis] = max(newest.get(f.axis, ""), str(f.period_ending))
    out: dict[str, set[str]] = {}
    for f in placed:
        if str(f.period_ending) == newest[f.axis]:
            out.setdefault(f.axis, set()).add(sn.plain_name(f, PREFIX))
    return out


def _with_revenue_note(head: ReportRead, revenue: ReportRead) -> tuple[ReportRead, bool]:
    """(`head` with what the revenue note adds, whether that note repeats lines of `head`).

    A KIND THE SEGMENT NOTE DOES NOT STATE is added: JDE Peet's coffee and tea beside its regions.

    THE SAME LINES ARE NOT A SECOND SPLIT, by name (BAE Systems' sectors, before and after the
    sales between them) or by figure: a revenue note often repeats the segments' own table, and one
    that names no kind would file it under products. They add only a year the segment note does not
    hold, under the segments' own kind."""
    names = _newest_names(head.note.facts)
    stated: dict[tuple[str, str], set[float]] = {}
    for f in head.note.facts:
        if f.partition_id:
            stated.setdefault((f.metric_code, str(f.period_ending)), set()).add(f.value)
    splits: dict[sn.SplitKey, list[segments.SegmentFact]] = {}
    for f in revenue.note.facts:
        if f.partition_id == 1:
            splits.setdefault(sn.split_key(f), []).append(f)
    axis_of: dict[sn.SplitKey, str] = {}
    again = False
    for key, lines in splits.items():
        held = {axis: sum(sn.plain_name(f, PREFIX) in known for f in lines)
                for axis, known in names.items()}  # fmt: skip
        home = max(held, key=lambda axis: held[axis], default=None)
        if home is not None and 2 * held[home] > len(lines):
            again = True
            axis_of[key] = home
        elif key[0] not in names and 2 * sum(
            f.value in stated.get((f.metric_code, str(f.period_ending)), ()) for f in lines
        ) <= len(lines):
            axis_of[key] = key[0]
    added = [replace(f, axis=axis_of[sn.split_key(f)]) for f in revenue.note.facts
             if sn.split_key(f) in axis_of]  # fmt: skip
    if not added:
        return head, again
    note = _with_later_block(head.note, replace(revenue.note, facts=added))
    return ReportRead(head.block, note), again


#: A tag that states a year's top line, or most of one: revenue, sales, a landlord's rents, a
#: broker's fees, a bank's income.
_TOP_LINE = re.compile(
    r"^(?!.*(Interest|Comprehensive|Cost|Expense|Adjust|Receipt|Tax|Proceeds|Profit|Percent|Deferred"
    r"|Investing|Loss|Payment|PerShare))(\w*(Revenue|Sales|SaleOf|Turnover)\w*|RentalIncome\w*"
    r"|FeeAndCommissionIncome|\w*OperatingIncome|GrossIncome)$"
)
#: What a split's total may be of the largest such tag. Measured over 6,800 splits on 2026-12-30:
#: every one under a tenth was wrong (PostNL's other income, Billerud's, a unit a thousand off),
#: and the smallest right one stood at 0.17; Mapfre's, at 130, is right too, for it tags little.
_LEAST, _MOST = 0.15, 1000.0
#: In the revenue note, which holds tables of every small thing sold.
_LEAST_OF_REVENUE = 0.3


def _of_size(
    facts: Sequence[segments.SegmentFact], anchors: Sequence[sn.Anchor], least: float
) -> list[segments.SegmentFact]:
    """The facts, with a split of revenue or income unplaced where its total is no size of the
    company's for that year, or for the nearest year it tags. Its figures stay."""
    top: dict[str, float] = {}
    for a in anchors:
        if a.start and a.end and _TOP_LINE.match(a.local_name) and sn.is_year(a.start, a.end):
            top[a.end] = max(top.get(a.end, 0.0), a.value)

    def of_year(end: str) -> float:
        # (NOS states a quarter of 2021 beside 2022 and 2023, and tags nothing for 2021.)
        near = min(top, key=lambda e: abs(int(e[:4]) - int(end[:4])), default="")
        return top.get(end, top.get(near, 0.0))

    refused = {
        sn.split_key(f)
        for f in facts
        if f.partition_id and f.metric_code in sn.LEARNS_FROM and f.reconciled_to is not None
        and (whole := of_year(str(f.period_ending))) > 0
        and not least <= f.reconciled_to / whole <= _MOST
    }  # fmt: skip
    return [
        replace(f, partition_id=0, reconciled_to=None) if sn.split_key(f) in refused else f
        for f in facts
    ]


def _note_of(
    text: str,
    anchors: Sequence[sn.Anchor],
    names: sn.NoteVocabulary,
    axes: dict[str, str],
    unit: float | None,
    *,
    own: bool,
    stated: Set[sn.SplitKey] = frozenset(),
    unnamed: str = "business",
    known: Set[str] = frozenset(),
    by_subject: bool = False,
    is_total: Callable[[float], bool] | None = None,
    least: float = _LEAST,
) -> sn.NoteRead:
    note = sn.read_note(
        text,
        anchors,
        names,
        axis_prefix=PREFIX,
        axes=axes,
        detect_numbers=True,
        infer_scale=True,
        own_totals=own,
        own_scale=unit,
        elsewhere=stated,
        parts_only=True,
        spreads=True,
        unnamed=unnamed,
        known=known,
        by_subject=by_subject,
        is_total=is_total,
    )
    return replace(note, facts=_of_size(note.facts, anchors, least))


def _segment_blocks(
    blocks: Sequence[tuple[str, str]],
    anchors: Sequence[sn.Anchor],
    names: sn.NoteVocabulary,
    axes: dict[str, str],
    unit: float | None,
    *,
    by_subject: bool = False,
) -> tuple[ReportRead | None, ReportRead | None]:
    """(what the segment note's blocks place, the first block read that places nothing): the first
    block, in the vocabulary's order, that places a split, and from each later one the splits it
    alone states.

    A LATER BLOCK ADDS ONLY WHAT IS NEW, keyed as one note keeps its first table's split
    (`segment_note.read_note`): Schneider files two blocks holding the same table, and reading both
    would union one split twice. Husqvarna's reportable-segments block holds its divisions and its
    operating-segments block its product categories; once the first block read, the second was
    never opened and the product split was lost (the gate, 2026-12-21). A later block's tables are
    printed only when it adds a split, filed under the first block's concept (`ReportRead.block`
    names one block per filing)."""
    # WHAT ANY BLOCK STATES AGAINST A TAGGED FIGURE COMES BEFORE WHAT ANOTHER ADDS UP ITSELF.
    # Bekaert's first block holds its sales by country, whose total only the table prints, and its
    # second the split by industry that adds up to the tagged revenue (the gate, 2026-12-24).
    stated: set[sn.SplitKey] = set()
    if len(blocks) > 1:
        for _, text in blocks:
            tagged = _note_of(text, anchors, names, axes, unit, own=False)
            stated |= {sn.split_key(f) for f in tagged.facts if f.partition_id}
    first: ReportRead | None = None
    head: ReportRead | None = None
    for concept, text in blocks:
        note = _note_of(
            text, anchors, names, axes, unit, own=True, stated=stated, by_subject=by_subject
        )
        read = ReportRead(concept, note)
        if not any(f.partition_id for f in note.facts):
            first = first or read
        elif head is None:
            head = read
        else:
            head = ReportRead(head.block, _with_later_block(head.note, note))
    return head, first


def _with_every_place(
    short: ReportRead | None, every: ReportRead | None, axes: Mapping[str, str]
) -> ReportRead | None:
    """`every`, read knowing every country's name, where it still states a split by business for
    each figure `short` does, in its newest period, and places as many splits; else `short`.

    THE NEWEST PERIOD ONLY: Alleima states its industries for 2025 and its countries for 2025 and
    2024, and the older year alone kept its countries for its businesses."""
    if short is None or every is None:
        return short or every

    def splits(read: ReportRead) -> set[tuple[str, str, str, str]]:
        return {
            (f.axis, f.metric_code, f.period_type, f.period_ending)
            for f in read.note.facts
            if f.partition_id and f.parent_member is None
        }

    one, two = splits(short), splits(every)
    business = axes.get("business")
    newest: dict[tuple[str, str], str] = {}
    for axis, metric, period_type, end in one:
        if axis == business:
            newest[metric, period_type] = max(newest.get((metric, period_type), ""), end)
    kept = {key for key in one if key[0] == business and key[3] == newest[key[1], key[2]]} <= two
    return every if kept and len(two) >= len(one) else short


#: A sign of the page's own font after a figure: SpareBank 1 SMN sets one after every amount.
_SIGN = re.compile(r"(?<=[\d)%\u2013-])[\ue000-\uf8ff]{1,2}(?=\s*<)")
_STARS = re.compile(r"(?<=[\w)]) ?\*{1,4}(?=</td>)")


def _as_tables(text: str) -> str:
    """The block, with a page converted from PDF rebuilt as tables: by the distances its style
    states, or by its lines where only classes place them."""
    text = _SIGN.sub("", text)
    placed = positioned.placed_lines(text)
    if placed > positioned.PAGE:
        rebuilt = positioned.rebuild(text)
    else:
        # A few placed lines are a short note's whole table (Harvia), or strays on a page that its
        # classes lay out (Endesa).
        readings = [
            *([positioned.rebuild(text)] if placed > positioned.POSITIONED else []),
            *([lined.rebuild(text)] if lined.is_lined(text) else []),
        ]
        if not readings:
            return text
        rebuilt = max(readings, key=lambda r: r.count("<tr"))
    # A footnote's stars are no part of a name (`APAC & MEA****`). Taken off here and not sooner: a
    # page's columns are placed by the width of its text.
    return _STARS.sub("", rebuilt)


def _with_later_block(note: sn.NoteRead, later: sn.NoteRead) -> sn.NoteRead:
    """`note` with the splits `later` states on keys `note` has not placed."""

    placed_keys = {sn.split_key(f) for f in note.facts if f.partition_id}
    added = [f for f in later.facts if sn.split_key(f) not in placed_keys]
    if not any(f.partition_id for f in added):
        return note
    offset = len(note.printed)
    return replace(
        note,
        facts=[*note.facts, *added],
        tables=note.tables + later.tables,
        read=note.read + later.read,
        no_kind=note.no_kind + later.no_kind,
        no_anchor=note.no_anchor + later.no_anchor,
        no_unit=note.no_unit + later.no_unit,
        skipped_kind=note.skipped_kind + later.skipped_kind,
        printed=[
            *note.printed,
            *(replace(t, position=t.position + offset) for t in later.printed),
        ],
    )


def placed(facts: Iterable[segments.SegmentFact]) -> list[segments.SegmentFact]:
    return [f for f in facts if f.partition_id]


# ── The vocabulary, from its control rows ──────────────────────────────────────────────────────

#: `market.segment_note_rule` rows, in the order the reader tries them (priority, highest first).
RULES = """
select rule, pattern, role
  from market.segment_note_rule
 where regulator = %s
 order by rule, priority desc, pattern
"""
AXES = "select kind, axis from market.segment_axis where taxonomy = %s order by kind, axis"
PARSER_VERSION = "select version from market.segment_parser where regulator = %s"


def vocabulary(conn: Any) -> Vocabulary:
    with conn.cursor() as cur:
        cur.execute(RULES, (REGULATOR,))
        rules = [(str(a), str(b), str(c)) for a, b, c in cur.fetchall()]
        cur.execute(AXES, (REGULATOR,))
        axes = [(str(a), str(b)) for a, b in cur.fetchall()]
        cur.execute(PARSER_VERSION, (REGULATOR,))
        row = cur.fetchone()
    if row is None:
        raise segments.VocabularyEmpty(f"no parser version for {REGULATOR}")
    return build_vocabulary(rules, axes, int(row[0]))


# ── The registry ───────────────────────────────────────────────────────────────────────────────

#: Every equity in a country the index covers whose issuer holds an LEI, and whether the SEC already
#: gives it a split (Phase 6c decision 2: the home lane skips the SEC's companies). The LEI comes
#: from N-PORT's issuer, which is the only LEI this schema holds for a non-US company.
SECURITIES = r"""
select s.security_id::text, i.lei,
       exists (select 1 from market.security_segment g
                where g.security_id = s.security_id and g.source_code like 'sec%'
                  and g.metric_code = 'revenue' and g.partition_id > 0 and g.parent_member is null
                  and g.period_type = 'annual'
                  and g.period_ending >= current_date - interval '30 months')
  from market.security s
  join market.issuer i on i.issuer_id = s.issuer_id
 where s.security_type_code = 'equity'
   and i.lei ~ '^[A-Z0-9]{18}[0-9]{2}$'
   and coalesce(s.provider_country_iso2, s.country_iso2) in
       (select c.country_iso2 from market.disclosure_coverage c where c.source_code = 'esef')
"""

#: The run's filers: LEI -> every security holding it.
FILERS = """
select sf.filer_id, array_agg(distinct sf.security_id::text)
  from market.security_filer sf
 where sf.source_code = 'esef' and sf.filer_id = any(%s)
 group by sf.filer_id
"""

#: A filer's fiscal year end, from the newest regime any of its securities holds.
YEAR_END = """
select c.year_end_month, c.year_end_day
  from market.fiscal_calendar c
 where c.security_id = any(%s::uuid[]) and c.year_end_month is not null
 order by c.last_year_end desc nulls first, c.regime desc, c.as_of desc
 limit 1
"""

_UNREAD = segments.unread_sql(REGULATOR)

#: Of some filings, those read at the current parser version: the rest are due.
READ_ALREADY = f"""
select distinct f.accession_number
  from market.security_filing f
 where f.source_code = '{SOURCE}' and f.accession_number = any(%s) and not {_UNREAD}
"""

#: A filer's annual reports that are due, or named: each with the securities whose row is unread.
FILINGS = f"""
select f.accession_number, min(f.filing_date),
       array_agg(f.security_id::text order by f.security_id) filter (where {_UNREAD}),
       array_agg(f.security_id::text order by f.security_id)
  from market.security_filing f
 where f.source_code = '{SOURCE}' and f.report_type = '{ANNUAL}'
   and f.security_id = any(%s::uuid[])
 group by f.accession_number
having bool_or({_UNREAD}) or f.accession_number = any(%s)
"""

#: Annual reports never read that we have held for N days, and those behind the parser.
UNREAD = f"""
select count(distinct f.accession_number) filter (where {{never}}),
       count(distinct f.security_id) filter (where {{never}}),
       count(distinct f.accession_number) filter (where f.segments_parsed_at is not null)
  from market.security_filing f
 where f.source_code = '{SOURCE}' and f.report_type = '{ANNUAL}' and {_UNREAD}
""".format(
    never="f.segments_parsed_at is null and f.as_of <= now() - make_interval(days => %(days)s)"
)


def filers(conn: Any, leis: Sequence[str]) -> dict[str, tuple[str, ...]]:
    if not leis:
        return {}
    with conn.cursor() as cur:
        cur.execute(FILERS, (list(leis),))
        return {str(c): tuple(sorted(str(s) for s in ids)) for c, ids in cur.fetchall()}


def year_end(conn: Any, security_ids: Sequence[str]) -> tuple[int, int] | None:
    if not security_ids:
        return None
    with conn.cursor() as cur:
        cur.execute(YEAR_END, (list(security_ids),))
        row = cur.fetchone()
    if row is None or row[0] is None:
        return None
    return int(row[0]), int(row[1] or 0)


def read_already(conn: Any, accessions: Sequence[str]) -> set[str]:
    if not accessions:
        return set()
    with conn.cursor() as cur:
        cur.execute(READ_ALREADY, (list(accessions),))
        return {str(r[0]) for r in cur.fetchall()}


@dataclass(frozen=True)
class Filing:
    accession: str
    filing_date: dt.date | None
    security_ids: tuple[str, ...]
    due: bool


def filings(conn: Any, security_ids: Sequence[str], named: Sequence[str] = ()) -> list[Filing]:
    """A filer's due annual reports and any named ones, OLDEST FIRST: a re-filing restates the year
    its original stated, and the newer one must be written last."""
    if not security_ids:
        return []
    with conn.cursor() as cur:
        cur.execute(FILINGS, (list(security_ids), list(named)))
        found = [
            Filing(str(acc), filed, tuple(unread or holding), bool(unread))
            for acc, filed, unread, holding in cur.fetchall()
        ]
    return sorted(found, key=lambda f: (f.filing_date or dt.date.min, f.accession))


@dataclass(frozen=True)
class Unread:
    never_read: int
    securities: int
    behind_the_parser: int


def unread(conn: Any, days: int) -> Unread:
    with conn.cursor() as cur:
        cur.execute(UNREAD, {"days": days})
        row = cur.fetchone()
    if row is None:
        return Unread(0, 0, 0)
    return Unread(int(row[0]), int(row[1]), int(row[2]))


# ── A filer's list ─────────────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Listed:
    """One report the index lists for a filer."""

    #: The index's own id, `<LEI>-<period end>-ESEF-<country>-<n>`: a re-filing raises `n`.
    fxo_id: str
    period_end: str
    country: str | None
    #: The day the report was published, else the day the index added it: our filing date.
    filed: str | None
    added: str | None
    json_url: str | None


def parse_filings(body: bytes) -> list[Listed] | None:
    """The reports a list names, or None when the body is no JSON:API list (the index answered
    something else: an error page, a gateway)."""
    try:
        data = json.loads(body)
    except ValueError:
        return None
    rows = data.get("data") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return None
    out: list[Listed] = []
    for row in rows:
        attributes = row.get("attributes") if isinstance(row, dict) else None
        if not isinstance(attributes, dict):
            continue
        fxo = attributes.get("fxo_id")
        end = attributes.get("period_end")
        if not isinstance(fxo, str) or not isinstance(end, str):
            continue
        published = attributes.get("published")
        added = attributes.get("date_added")
        out.append(
            Listed(
                fxo_id=fxo,
                period_end=end[:10],
                country=attributes.get("country"),
                filed=(str(published)[:10] if published else None)
                or (str(added)[:10] if added else None),
                added=str(added) if added else None,
                json_url=attributes.get("json_url"),
            )
        )
    return out


#: How far a report's period end may fall from the fiscal year end and still be the annual report:
#: a 52/53-week year moves its end by up to a week.
YEAR_END_SLACK_DAYS = 10


def is_annual(period_end: str, year_end_md: tuple[int, int] | None) -> bool:
    """Whether a listed report is an annual one. The index lists half-year and quarterly reports
    beside annual ones (Novo Nordisk's newest is its 2026-09-30 interim) and does not say which is
    which, so the company's fiscal year end decides; a company with no calendar is taken to close
    on 31 December. A year end on day 0 (none recorded) is the month's last day."""
    try:
        end = dt.date.fromisoformat(period_end)
    except ValueError:
        return False
    month, day = year_end_md or (12, 31)
    for year in (end.year - 1, end.year, end.year + 1):
        try:
            anchor = (
                dt.date(year, month, day)
                if day
                else dt.date(year + month // 12, month % 12 + 1, 1) - dt.timedelta(days=1)
            )
        except ValueError:
            continue
        if abs((end - anchor).days) <= YEAR_END_SLACK_DAYS:
            return True
    return False


def annual_reports(listed: Sequence[Listed], year_end_md: tuple[int, int] | None) -> list[Listed]:
    """The annual reports of a list, ONE PER PERIOD: a re-filing of a period supersedes the
    report before it (the newest added wins, then the higher `fxo_id`), so the index's corrections
    are read and its superseded versions are not fetched at all."""
    by_period: dict[str, Listed] = {}
    for item in listed:
        if not item.json_url or not is_annual(item.period_end, year_end_md):
            continue
        # A PERIOD THAT ENDS AFTER ITS REPORT CAME OUT IS A TYPING SLIP: the index holds a Greek
        # company's 2022 report under 4172, which would be its newest for ever.
        if item.filed and item.period_end > item.filed:
            continue
        prior = by_period.get(item.period_end)
        if prior is None or (item.added or "", item.fxo_id) > (prior.added or "", prior.fxo_id):
            by_period[item.period_end] = item
    return sorted(by_period.values(), key=lambda f: f.period_end, reverse=True)


def filing_rows(security_ids: Sequence[str], found: Sequence[Listed]) -> list[dict[str, Any]]:
    """`security_filing` rows for each annual report, for every security of the filer. Only these
    columns are written, so the marks stand: a re-listing must never make a filing look unread."""
    return [
        {
            "security_id": sid,
            "accession_number": f.fxo_id,
            "report_type": ANNUAL,
            "filing_date": f.filed,
            "source_code": SOURCE,
            "is_xbrl": True,
        }
        for sid in security_ids
        for f in found
    ]


# ── Raw ────────────────────────────────────────────────────────────────────────────────────────

#: What stage 1 adds to a document's row, and why each may be added (raw-layer rule):
#:   `document`     `filings` (a filer's list) or `report` (an xBRL-JSON report);
#:   `accession`    `list`, or the report's `fxo_id`: the key to our model;
#:   `http_status`  the index's status line;
#:   `outcome`      how the fetch ENDED (`answered`, `absent`, `too_large`, `not_json`).
CONTEXT_COLUMNS = ("document", "accession", "http_status", "outcome")
MERGE_ON = ("document", "accession")

FetchOutcome = Literal["answered", "absent", "too_large", "not_json"]
FETCH_OUTCOMES: frozenset[str] = frozenset(("answered", "absent", "too_large", "not_json"))


def list_outcome(answer: xbrl_org.Answer) -> FetchOutcome:
    if answer.status != 200:
        return "absent"
    return "answered" if parse_filings(answer.document.body) is not None else "not_json"


def list_row(answer: xbrl_org.Answer, *, run_id: str) -> dict[str, Any]:
    return {
        **answer.document.as_row(run_id),
        "document": "filings",
        "accession": "list",
        "http_status": answer.status,
        "outcome": list_outcome(answer),
    }


def report_outcome(answer: xbrl_org.Answer) -> FetchOutcome:
    """`answered` only for a body that opens as JSON: a report is never parsed in stage 1, and a
    gateway page served with a 200 is asked for again."""
    if answer.too_large:
        return "too_large"
    if answer.status != 200:
        return "absent"
    return "answered" if answer.document.body.lstrip()[:1] == b"{" else "not_json"


def report_row(answer: xbrl_org.Answer, *, fxo_id: str, run_id: str) -> dict[str, Any]:
    return {
        **answer.document.as_row(run_id),
        "document": "report",
        "accession": fxo_id,
        "http_status": answer.status,
        "outcome": report_outcome(answer),
    }


def newest_list(rows: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    """The newest answered list a filer's file holds."""
    answered = [
        r
        for r in rows
        if r.get("document") == "filings" and r.get("outcome") == "answered" and r.get("body")
    ]
    return max(answered, key=lambda r: str(r.get("fetched_at")), default=None)


@dataclass(frozen=True)
class Held:
    """A report's newest finished fetch."""

    outcome: FetchOutcome
    fetched_at: str
    run_id: str


def held_report(rows: Sequence[Mapping[str, Any]], fxo_id: str) -> Held | None:
    done = [
        r
        for r in rows
        if r.get("document") == "report"
        and r.get("accession") == fxo_id
        and r.get("outcome") in FETCH_OUTCOMES
        and r.get("fetched_at") is not None
    ]
    if not done:
        return None
    newest = max(done, key=lambda r: str(r["fetched_at"]))
    return Held(newest["outcome"], str(newest["fetched_at"]), str(newest.get("run_id") or ""))


def report_body(rows: Sequence[Mapping[str, Any]], held: Held) -> bytes | None:
    """The report the given fetch wrote, or None."""
    if held.outcome != "answered":
        return None
    for row in rows:
        if (
            row.get("document") == "report"
            and str(row.get("run_id") or "") == held.run_id
            and row.get("body") is not None
        ):
            return bytes(row["body"])
    return None
