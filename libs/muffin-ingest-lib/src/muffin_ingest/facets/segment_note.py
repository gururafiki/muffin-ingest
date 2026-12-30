"""A segment note stated as an HTML table, read against the filing's own tagged totals.

Japan's EDINET and Europe's ESEF tag the primary statements in XBRL and file the segment note as a
TEXT BLOCK: the note's own HTML, with every number in a table cell and none of it tagged. Measured
2026-11-26/27: Toyota's IFRS block sums three segments to 48,036,704 百万円 per year, L'Oréal's to
44,052.0 €m. So the numbers are there; what is missing is which row is revenue, which column is a
segment, and which year a table states.

THE FILING ANSWERS ALL THREE, AND NOT THROUGH ITS LABELS. A line (a row with the members as
columns, or a column with the members as rows) is a metric when its total, or the sum of its
members, equals a consolidated fact the filing tags: a non-dimensional fact of that exact value.
The fact's context gives the period, and its concept's local name, with the line's label, gives the
metric. Matching on VALUES is what makes this independent of language and taxonomy: Toyota tags its
revenue only under its own extension concepts (`jpcrp030000-asr_E02144-000:TotalNetRevenuesIFRS`),
which no list of standard concepts would find.

A value match alone is not enough evidence, because tables that merely add up to a total exist: a
reconciliation, an intersegment `計` row, a major-customer table. So:
  - the table's KIND comes from its heading (`NoteVocabulary.headings`: 報告セグメント is business,
    製品及びサービス product, 地域 geography; 主要な顧客 and 差異調整 are skipped), and a table
    whose kind cannot be established is skipped and counted, never guessed: a geography axis read
    as business would put countries into industry classification;
  - totals, adjustments, subtotals and "of which" columns are never members
    (`NoteVocabulary.labels`, roles `total`, `adjustment`, `subtotal`, `subset`, `skip`);
  - a table is read only if it has at least two members and a line matched a tagged fact.

PROFIT AND ASSETS DO NOT RECONCILE (ASC 280 and IFRS 8 require a reconciliation, not an identity),
so a table's other metric lines take the period of its matched revenue line and the members'
partitions from it, as `segments.segment_facts_from` does for an XBRL instance.
"""

from __future__ import annotations

import math
import re
import unicodedata
from collections.abc import Callable, Iterable, Mapping, Sequence, Set
from dataclasses import dataclass, field, replace
from datetime import date
from html.parser import HTMLParser

from muffin_ingest.facets.segments import SegmentFact, assign_partitions, period_type_for

# ── Vocabulary (control rows, passed in) ──────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class Heading:
    """A heading pattern and the kind of table under it: `business`, `product`, `geography`, or
    `skip` (a major-customer table, a reconciliation)."""

    pattern: str
    kind: str


@dataclass(frozen=True, slots=True)
class Label:
    """A row or column label pattern and its role: a metric code (`revenue`, `operating_income`,
    `total_assets`, …) or a structural role (`total`, `adjustment`, `subtotal`, `subset`, `skip`).
    Patterns are regular expressions matched against the NFKC-normalised label."""

    pattern: str
    role: str


@dataclass(frozen=True, slots=True)
class NoteVocabulary:
    headings: tuple[Heading, ...]
    labels: tuple[Label, ...]
    #: Metric -> local-name patterns of a concept that can anchor it (`Revenue`, `NetSales`).
    concepts: tuple[tuple[str, str], ...] = ()
    #: Member-name patterns and the kind they imply (`境内`, `长三角地区` -> geography). A table
    #: whose members are mostly places is a geography table whatever its heading says: Chinese
    #: banks print geographic operating segments under the same `分部报告` heading as business ones.
    members: tuple[Heading, ...] = ()
    #: Names keep their single spaces (`Chiffre d'affaires`, `Asia y resto del Mundo`): Japanese and
    #: Chinese labels carry no meaningful spaces and drop them, European ones would run together.
    spaced: bool = False
    #: A line longer than this is prose, not a heading (0: no bound). See `edinet.MAX_HEADING`.
    max_heading: int = 0
    #: The concept a line adds up to names its metric when that is revenue or a bank's total
    #: income, over the line's label (`_concept_decides`). Europe only: its labels are ambiguous
    #: across industries, and a Japanese label (業務粗利益) is not.
    concept_decides: bool = False
    #: Whether a PDF converter may have split words (`T otal`), so a label is also matched whole
    #: with its spaces taken out (`_role`). Europe only.
    split_words: bool = False
    #: A split must add up to its total within the table's own rounding, not within half a percent:
    #: Brazil's notes print to the unit, and Banco do Brasil's six lines less one were 0.05% short.
    exact: bool = False
    #: A line LABELLED AS REVENUE (or a bank's total income) may add up to its total less its
    #: adjustment columns, a figure derived and offered beside the tagged one (`_read_lines`).
    #: Japan: an adjustment column there can carry revenue of its own. Europe derives it for every
    #: line (`spaced`); a Japanese line adds up to its 計上額 through its 調整額 by construction, so
    #: deriving it for every line re-reconciled Toyota's segment assets and stored every gross
    #: revenue line as a second revenue metric. China's and Taiwan's notes offer their
    #: eliminations as anchors in `read_grid` instead, and were not measured against this.
    derives_revenue_less_adjustments: bool = False
    #: Whether the filer is a bank: what its insurance arm earns is not what the bank does.
    bank: bool = False
    #: Every country's name, asked only whether a table headed as geography holds one (Scatec's
    #: South Africa, Egypt and nine more, not one of them among `members`). Europe only.
    countries: tuple[Heading, ...] = ()


STRUCTURAL = frozenset({"total", "adjustment", "subtotal", "subset", "skip"})

#: The metrics a split is learned from, in precedence order (`_read_lines`): revenue, and a bank's
#: total income where its filing states no revenue split (the user's decision of 2026-11-27).
LEARNS_FROM = ("revenue", "total_income")
#: Metrics that are a balance at a date, not a flow over a period.
STOCKS = frozenset({"total_assets", "long_lived_assets"})
#: A segment's revenue with its sales to the other segments added: the second revenue line a table
#: prints beside its external revenue (the user's decision of 2026-12-13, `_total_of`).
REVENUE_INCLUDING_INTERSEGMENT = "revenue_including_intersegment"


def _figure(f: SegmentFact) -> tuple[str, str, str, str, float]:
    """A figure by what it is and what it says, placed or not."""
    return (f.axis, f.member_code, f.metric_code, str(f.period_ending), f.value)


def _placed(facts: Sequence[SegmentFact]) -> set[tuple[str, str, str, str, float]]:
    """Each placed figure (`_figure`)."""
    return {_figure(f) for f in facts if f.partition_id}


def _extends(first: Sequence[SegmentFact], second: Sequence[SegmentFact]) -> bool:
    """Whether `second` places every figure `first` places, and more."""
    return _placed(first) < _placed(second)


#: What a split is of: its axis, its metric and its period.
type SplitKey = tuple[str, str, str, str]


def split_key(f: SegmentFact) -> SplitKey:
    """The split a figure belongs to; revenue including intersegment sales is revenue's."""
    metric = "revenue" if f.metric_code == REVENUE_INCLUDING_INTERSEGMENT else f.metric_code
    return (f.axis, metric, f.period_type, str(f.period_ending))


def plain_name(f: SegmentFact, prefix: str) -> str:
    """A member's name to compare across tables: its letters alone, in one case."""
    return re.sub(r"\W|\d|_", "", f.member_code.removeprefix(prefix)).casefold()


def _learns(facts: Sequence[SegmentFact]) -> bool:
    """Whether the facts place a split in a metric the others learn from."""
    return any(f.partition_id and f.metric_code in LEARNS_FROM for f in facts)


# ── Anchors: the filing's own consolidated facts ────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class Anchor:
    """A non-dimensional numeric fact the filing tags: the figure a line may total to."""

    concept: str
    value: float
    start: str | None
    end: str | None
    instant: str | None
    currency: str | None

    @property
    def local_name(self) -> str:
        return self.concept.rsplit(":", 1)[-1]


# ── Tables ──────────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class Table:
    """One `<table>`, its spans expanded into a full grid, with the text that came before it."""

    rows: list[list[str]]
    before: list[str] = field(default_factory=list)
    #: Which cells are a `colspan` repeating the cell to their left, where the parser knows.
    #: Without it, equal neighbours are taken for a span.
    copies: list[list[bool]] | None = None
    #: Which cells repeat another cell, by `colspan` or by `rowspan`. Only the printed table reads
    #: it (`_printed`), so a reading never depends on it.
    spanned: list[list[bool]] | None = None
    #: The year a part of a two-years-per-group table states (`_year_tables`), else None.
    year: int | None = None


#: Elements that end a word: a block, a line break, a superscript (a footnote marker after a name).
_BLOCKS = frozenset(
    {"p", "div", "br", "li", "ul", "ol", "tr", "td", "th", "table", "sup", "section"}
    | {f"h{n}" for n in range(1, 7)}
)


def _joined(chunks: Sequence[str]) -> str:
    """Inline chunks as one text. They join as written, except where a letter meets a digit or a
    lower-case letter meets a capital: one converter (pdf2htmlEX) splits INSIDE words with empty
    spans (`Wealt|h`, `202|4`), another sets each visual line of a cell as its own span with no
    space between them (Matas's `KICKS|2025/26`, `Asset|Management`)."""
    out = ""
    for chunk in chunks:
        if out and chunk:
            a, b = out[-1], chunk[0]
            if (
                (a.isalpha() and b.isdigit())
                or (a.isdigit() and b.isalpha())
                or (a.islower() and b.isupper())
            ):
                out += " "
        out += chunk
    return out


class _Grids(HTMLParser):
    """Tables in document order, each with the text between it and the previous one. Spans are
    expanded: a `colspan` repeats the cell to the right, a `rowspan` carries it down, so every row
    has one entry per column and a value sits under its own header.

    `inline` (ESEF): text is joined as written and only a block element ends a word. A page
    converted from PDF (pdf2htmlEX) splits words with empty kerning spans,
    `Clean A<span></span>ir`, and joining its chunks with spaces letter-spaced every name
    (`Cle an A ir`, `To t a l`). The text between tables is then one line per block, not one per
    chunk. EDINET's notes are read without it: a chunk there is a word, and its readers have always
    seen them that way."""

    def __init__(self, inline: bool = False) -> None:
        super().__init__(convert_charrefs=True)
        self.inline = inline
        self.tables: list[Table] = []
        self._text: list[str] = []
        self._line: list[str] = []
        self._depth = 0
        self._raw: list[list[tuple[str, int, int]]] = []
        self._row: list[tuple[str, int, int]] | None = None
        self._cell: list[str] | None = None
        self._span = (1, 1)

    def _flush(self) -> None:
        """The text run outside a table, as one line."""
        text = clean(_joined(self._line))
        if text:
            self._text.append(text)
        self._line = []

    def _block(self, tag: str) -> None:
        if not self.inline or tag not in _BLOCKS:
            return
        if self._cell is not None:
            self._cell.append(" ")
        elif self._depth == 0:
            self._flush()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self._block(tag)
        if tag == "table":
            self._depth += 1
            if self._depth == 1:
                self._raw = []
        elif tag == "tr" and self._depth == 1:
            self._row = []
        elif tag in ("td", "th") and self._row is not None:
            a = dict(attrs)
            self._cell = []
            self._span = (_int(a.get("colspan")), _int(a.get("rowspan")))
        elif tag == "br" and self._cell is not None:
            self._cell.append(" ")

    def handle_endtag(self, tag: str) -> None:
        if tag in ("td", "th") and self._cell is not None and self._row is not None:
            text = _joined(self._cell) if self.inline else " ".join(self._cell)
            self._row.append((clean(text), *self._span))
            self._cell = None
        elif tag == "tr" and self._row is not None:
            self._raw.append(self._row)
            self._row = None
        elif tag == "table":
            self._depth -= 1
            if self._depth == 0:
                rows, copies, spanned = _expand_with_copies(self._raw)
                self.tables.append(
                    Table(rows=rows, before=self._text, copies=copies if self.inline else None,
                          spanned=spanned)
                )  # fmt: skip
                self._text = []
        if tag not in ("td", "th"):
            self._block(tag)

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)
        elif self._depth == 0:
            if self.inline:
                self._line.append(data)
                return
            text = clean(data)
            if text:
                self._text.append(text)


def _int(value: str | None) -> int:
    try:
        return max(1, int(value or 1))
    except ValueError:
        return 1


def _expand(raw: list[list[tuple[str, int, int]]]) -> list[list[str]]:
    return _expand_with_copies(raw)[0]


def _expand_with_copies(
    raw: list[list[tuple[str, int, int]]],
) -> tuple[list[list[str]], list[list[bool]], list[list[bool]]]:
    """The grid; which of its cells a `colspan` repeated from the cell to their left; and which
    repeat another cell by either span."""
    grid: list[list[str]] = []
    copies: list[list[bool]] = []
    spanned: list[list[bool]] = []
    carried: dict[tuple[int, int], tuple[str, bool]] = {}
    for r, cells in enumerate(raw):
        row: list[str] = []
        copy: list[bool] = []
        span: list[bool] = []
        c = 0
        queue = list(cells)
        while queue or (r, c) in carried:
            if (r, c) in carried:
                text, repeated = carried.pop((r, c))
                row.append(text)
                copy.append(repeated)
                span.append(True)
                c += 1
                continue
            text, colspan, rowspan = queue.pop(0)
            for dc in range(colspan):
                row.append(text)
                copy.append(dc > 0)
                span.append(dc > 0)
                for dr in range(1, rowspan):
                    carried[(r + dr, c + dc)] = (text, dc > 0)
            c += colspan
        grid.append(row)
        copies.append(copy)
        spanned.append(span)
    width = max((len(r) for r in grid), default=0)
    return (
        [r + [""] * (width - len(r)) for r in grid],
        [k + [False] * (width - len(k)) for k in copies],
        [k + [False] * (width - len(k)) for k in spanned],
    )


def tables(html: str, inline: bool = False) -> list[Table]:
    """Every table of the note, in document order. `inline`: see `_Grids`."""
    parser = _Grids(inline)
    parser.feed(html)
    parser.close()
    return parser.tables


# ── Cells ───────────────────────────────────────────────────────────────────────────────────

#: A footnote marker in a label: `(注)1`, `(注3)`, `※2`, `(*1)`, a trailing `注1` (after NFKC).
#: A marker can name SEVERAL notes: Toyo Suisan heads its total
#: 「連結財務諸表 計上額 (注)3,4」 and Tokushu Tokai 「連結財務諸表計上額 (注)2、3」. Stripping
#: only `(注)3` left 「…計上額,4」, which is no total, so the column was stored as a member of
#: its own split.
_NOTES = r"\d+(?:\s*[、,・]\s*\d+)*"
#: The brackets may hold spaces: Daiwa House heads its consolidated column 「連結 財務諸表 計上額
#: ( 注3 )」, which unstripped was no total, and the column was placed alone as a member (14 reports
#: the tagged-split check disputes, 2026-12-12).
_FOOTNOTE = re.compile(
    rf"(\(\s*注\s*\)\s*(?:{_NOTES})?|\(\s*注\s*{_NOTES}\s*\)|※\s*\d*|\(\*\d+\)|\*\d+"
    rf"|注\s*{_NOTES}$|\(\d\)$)"
)
#: A dash alone: hyphen-minus, full-width, em, horizontal bar, hyphen, minus sign, en dash.
_NIL = frozenset({"-", "\uff0d", "\u2014", "\u2015", "\u2010", "\u2212", "\u2013"})
_NUMBER = re.compile(
    "^(?P<neg>[△▲\\-\u2212])?" r"\s*(?P<num>\d{1,3}(?:,\d{3})*|\d+)(?P<dec>\.\d+)?$"
)
_PAREN = re.compile(r"^\((?P<num>[\d,]+(?:\.\d+)?)\)$")
#: A figure followed by its own "of which" in brackets: Makita's 「371,798 (86,069)」 under
#: 「欧州 (うち:ドイツ)」. The first figure is the cell's value.
_WITH_SUBSET = re.compile(r"^(?P<main>[^()\s]+)\s*\([\d,.]+\)$")
#: An "of which" named inside a label: 「欧州 (うち:ドイツ)」 is the member 欧州.
_OF_WHICH = re.compile(r"\(うち[^)]*\)")
_SCALE = (("百万円", 1e6), ("千円", 1e3), ("円", 1.0), ("百万", 1e6), ("千", 1e3))
#: A UNIT STATED IN THE HEADER rather than on a 単位 line: 「資源 (百万円)」 in each column's name
#: (Sumitomo Corporation), or a row of units under the segment names (Japan Tobacco sets 「百万円」
#: under each). Measured 2026-12-07 over each EDINET filer's newest held report: 201 tables in 71
#: filers held figures and were dropped for no unit, every one of a sample stated it this way.
_HEADER_UNIT = re.compile(r"[(（]\s*(百万円|千円|円)\s*[)）]")
_UNIT_FACTOR = {"百万円": 1e6, "千円": 1e3, "円": 1.0}


def _units_only(text: str) -> list[str]:
    """The unit words of a text that is nothing but unit words (「百万円  百万円」), else []. Split
    rather than matched by a repeated group, which backtracks exponentially (CodeQL py/redos)."""
    words = text.split()
    return words if words and all(w in _UNIT_FACTOR for w in words) else []


#: A unit line inside a cell: 「(単位：千円)」, which a filer often sets in a header cell.
_UNIT_TEXT = re.compile(r"\(?\s*単位\s*[:：]\s*[^)）]*[)）]?")


#: A cross-reference in a European label: `México (Nota 18)`, `(Notas 2.c y 18)`, `(note 5)`,
#: and an asterisk footnote: `Activos no corrientes (*)`.
_REFERENCE = re.compile(r"\s*\((?:notas?|notes?|not|anm\.?|nota\s)\b[^)]*\)|\s*\(\*+\)", re.I)
#: The unit a table states over its last column: Galp's `Unit: €m Consolidation adjustments`.
_UNIT_BEFORE = re.compile(r"(?i)^(?:units?|unidades?):\s*\S+\s+(?=\S)")


#: The dots that lead the eye from a label to its figures: Eimskip's `Iceland ..........`.
_LEADERS = re.compile(r"(\s*[.\u2026]){3,}$")


def clean(text: str) -> str:
    """NFKC, whitespace collapsed. Full-width digits and brackets become ASCII, so a label read
    from one filer compares with another's."""
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", text)).strip()


def member_name(label: str, spaced: bool = False) -> str:
    """A label as a member: footnote markers and a stray unit line stripped, whitespace removed
    (Japanese labels carry no meaningful spaces, and a filer may space one label two ways across
    years: 「連結 財務諸表 計上額 (注)2」 is 「連結財務諸表計上額」). `spaced` keeps single spaces,
    for languages that need them."""
    bare = _FOOTNOTE.sub("", _OF_WHICH.sub("", _HEADER_UNIT.sub("", _UNIT_TEXT.sub("", label))))
    if spaced:
        bare = re.sub(
            f"(?<=[^{_PRIVATE_USE}])[{_PRIVATE_USE}]{{1,2}}$", "", _REFERENCE.sub("", bare)
        )
        bare = _LEADERS.sub("", _UNIT_BEFORE.sub("", bare.strip()))
        return re.sub(r"\s+", " ", bare).strip(" ・:：")
    return re.sub(r"\s+", "", bare).strip("・:：")


#: A European name that opens with a total word names a total: `Summa koncernen`, `Total
#: underlying`. Never a member (`TotalEnergies` has no boundary).
_TOTAL_WORD = re.compile(
    r"(?i)^(total|totalt|totale|totaal|totaux|totales|summa|sum|summe|gesamt|σ[υύ]νολο|összesen)\b"  # noqa: RUF001
)
#: A unit set in a header cell: `£000`, `£m`, `€ million`, `US$000`, `MSEK`, `DKKm`, `%`.
_CURRENCY = r"(?:£|\$|€|us\$|sek|nok|dkk|eur|gbp|usd|chf|pln|isk|czk|huf)"
_SCALE_WORD = r"(?:'?000|\u2019000|m|bn|mn|k|t|million|millions|milliers|thousands?|mio\.?|milj\.?)"
_UNIT_CELL = re.compile(
    rf"(?i)^\(?\s*(?:in\s+|en\s+)?(?:{_CURRENCY}\s*{_SCALE_WORD}?|{_SCALE_WORD}\s*{_CURRENCY}"
    r"|[mt]?sek|[mt]?nok|[mt]?dkk|[mtk]?eur|tkr|mkr|%)\s*\)?$"
)
#: A column of note numbers: `Note`, `Notes`, `Not`, `Nota`.
_NOTE_COLUMN = re.compile(r"(?i)^(notes?|not|notas?|anm\.?)$")


def _caption(text: str) -> bool:
    """A European header cell that names no column: a period or a unit."""
    return _period_label(text) or bool(_UNIT_CELL.match(text.strip()))


#: A Japanese fiscal year named in a header: 「前連結会計年度」, 「当事業年度」.
_FISCAL_YEAR = re.compile(r"(前|当)(連結)?(会計|事業)年度")
#: A table's period line, set in pieces before it: 「当連結会計年度(自」「2025年4月1日」「至」
#: 「2026年3月31日」「)」, perhaps with its unit after it.
_PERIOD_OPENS = re.compile(r"(前|当)(?:連結)?(?:会計|事業)年度\s*[(（]\s*自")
_PERIOD_REST = re.compile(r"[\s\d年月日至)）]*(?:[(（]\s*単位\s*[:：][^)）]*[)）])?\s*")


def _year_half(before: Sequence[str]) -> str | None:
    """「前」 or 「当」 when the lines before a table end with a fiscal year's period line."""
    text = "".join(before[-8:])
    found = list(_PERIOD_OPENS.finditer(text))
    if not found or not _PERIOD_REST.fullmatch(text[found[-1].end() :]):
        return None
    return found[-1].group(1)


#: The date a period line closes on, its era named or not: 「当連結会計年度(自 2021年4月1日 至
#: 2022年3月31日)」, 「(自 平成29年4月1日 至 平成30年3月31日)」. Read after NFKC.
_JA_DATE = r"(令和|平成|昭和)?\s*(元|\d{1,4})\s*年\s*(\d{1,2})\s*月\s*(\d{1,2})\s*日"
_PERIOD_LINE = re.compile(
    rf"(?:前|当)(?:連結)?(?:会計|事業)年度\s*\(\s*自\s*(?:{_JA_DATE})?[^至]{{0,24}}?至\s*{_JA_DATE}\s*\)"
)
_AFTER_PERIOD_LINE = re.compile(r"\s*(?:\(\s*単位\s*:[^)]*\))?\s*")
_ERA_START = {"令和": 2018, "平成": 1988, "昭和": 1925}


def _iso(era: str | None, year: str | None, month: str | None, day: str | None) -> str | None:
    """A Japanese date's parts as `YYYY-MM-DD`: an era year, or a Western one."""
    if year is None or month is None or day is None:
        return None
    number = 1 if year == "元" else int(year)
    if era is not None:
        number += _ERA_START[era]
    elif number < 1900:
        return None
    try:
        return date(number, int(month), int(day)).isoformat()
    except ValueError:
        return None


def _stated_period(before: Sequence[str]) -> tuple[str | None, str] | None:
    """The period the line right above a table states, `(start, end)` as `YYYY-MM-DD` (the start
    None where it is not a date), or None when the lines before it do not end with one."""
    text = unicodedata.normalize("NFKC", "".join(before[-8:]))
    found = list(_PERIOD_LINE.finditer(text))
    if not found or not _AFTER_PERIOD_LINE.fullmatch(text[found[-1].end() :]):
        return None
    parts = found[-1].groups()
    end = _iso(*parts[4:])
    return None if end is None else (_iso(*parts[:4]), end)


def _stated_end(before: Sequence[str]) -> str | None:
    """The date the period line right above a table closes on (`_stated_period`)."""
    stated = _stated_period(before)
    return None if stated is None else stated[1]


#: A stated day this many days off the nearest one the filing tags is that day.
_PERIOD_SLACK_DAYS = 3


def _trusted_period(
    stated: tuple[str | None, str], anchors: Sequence[Anchor], vocabulary: NoteVocabulary
) -> tuple[str | None, str] | None:
    """The period line's period as the filing's own figures allow it, or None where it is no
    fiscal year. A line is a filer's typing, and so are its tags; each catches the other's slips:
    - E31446 prints its prior year 「自 2020年4月1日 至 2022年3月31日」, two years, while its tags
      sit at 2021-03-31: a period line that is no year is not read;
    - E01165 prints 「至 平成28年2月28日」 above one table and 「2月29日」 above the next, over tags
      at 2016-02-29: an end a few days off the one the filing tags is that one;
    - E31167 prints 「自2019年3月31日」 over tags from 2019-04-01: so is a start. Two starts in one
      table left a line matching no tag undated, and its segments' profit was dropped;
    - E00566 tags its prior year 2014-04-01..2015-03-31 beneath 「自平成27年4月1日
      至平成28年3月31日」 and nothing near 2016-03-31: the line stands (2026-12-23 gate)."""
    start, end = stated
    if start is None or period_type_for(start, end) != "annual":
        return None
    own = [a for a in anchors if _metric("", [a], vocabulary)]
    end = _snapped(end, {t for a in own if (t := a.end or a.instant)})
    return _snapped(start, {a.start for a in own if a.start and a.end == end}), end


def _snapped(stated: str, tagged: set[str]) -> str:
    """A stated day as the filing tags it: itself where it is tagged or nothing tagged is near,
    else the nearest tagged day within `_PERIOD_SLACK_DAYS`."""

    def off(day: str) -> int:
        return abs((date.fromisoformat(day) - date.fromisoformat(stated)).days)

    nearest = min(sorted(tagged), key=off, default=stated)
    return nearest if off(nearest) <= _PERIOD_SLACK_DAYS else stated


#: The unit in words over the labels: Tomra's `(Amounts in NOK million)`, read as a division of 3.
_UNIT_PHRASE = re.compile(
    r"(?i)^\([^()]*\b(in|en|i|em)\b[^()]*(million|mill?\b|mln|thousand|milli?er|milion|miljon|miljoner"
    r"|tusen|eur|nok|sek|dkk|usd|gbp|[£€$])[^()]*\)\s*"
)


def _member_text(label: str, spaced: bool) -> str:
    """A label as a member's name, or "" when it is no member.

    `spaced` (ESEF): a period or unit token at either end is dropped (`KICKS 2025/26`, `2024
    Healthcare Services`, `Moonpig £000`; a column headed `2024` alone is no member), a column of
    note numbers is none, and a name opening with a total word is the line's total (`_lines`):
    Rolls-Royce's reconciliation table sets `Total underlying` beside `Underlying adjustments`, and
    read as members they were a split of statutory revenue into its own bridge."""
    name = member_name(label, spaced)
    if not spaced:
        # A COLUMN NAMED BY A FISCAL YEAR IS NO MEMBER. Zenrin's reconciliation table sets
        # 「前連結会計年度」 and 「当連結会計年度」 under each of 報告セグメント計, その他,
        # 調整額 and 連結財務諸表計上額. Read as members, its two years of その他 summed by
        # chance to a tagged capital expenditure, stored as 「その他前連結会計年度」 and
        # 「その他当連結会計年度」.
        return "" if _FISCAL_YEAR.search(name) else name
    words = _UNIT_PHRASE.sub("", name).split(" ")
    while words and _caption(words[0]):
        words.pop(0)
    while words and _caption(words[-1]):
        words.pop()
    name = " ".join(words).strip(" ,\u2013-")
    return "" if _NOTE_COLUMN.match(name) else name


def _total_named(label: str, spaced: bool) -> bool:
    """A European name opening with a total word: SCA's `Summa koncernen` closes its line."""
    return spaced and bool(_TOTAL_WORD.match(member_name(label, spaced)))


def number(cell: str) -> float | None:
    """A cell as a number, or None when it is text. A dash alone is nil (0); △ and ▲ are Japan's
    minus signs, and parentheses a negative."""
    s = cell.replace(" ", "")
    if s in _NIL:
        return 0.0
    m = _NUMBER.match(s)
    if m:
        value = float(m.group("num").replace(",", "") + (m.group("dec") or ""))
        return -value if m.group("neg") else value
    p = _PAREN.match(s)
    if p:
        return -float(p.group("num").replace(",", ""))
    w = _WITH_SUBSET.match(cell.strip())
    if w:
        return number(w.group("main"))
    return None


# ── Number conventions: ESEF tables are written in each country's own ────────────────────────

#: A cell that is a figure in SOME convention: digits with spaces, points and commas between them,
#: an optional leading minus (hyphen, U+2212, or the en dash Atlas Copco prints for `-88`) and
#: optional brackets.
_FIGURE_ANY = re.compile("^[(]?[-\u2212\u2013]?\\d[\\d .,]*[)]?$")
_DECIMAL_TAIL = re.compile(r"[.,](\d+)\)?$")
#: A dotted date, `31.12.2025` or `1.1.25`. A thousands figure groups by three after its first
#: digits, so a two-digit group then a year can only be a date: KONE heads its columns with one.
_DATE = re.compile(r"^(0?[1-9]|[12]\d|3[01])\.(0?[1-9]|1[0-2])\.(\d{2}|\d{4})$")


def _note_numbers(core: str) -> bool:
    """A cell of several marks of one kind is a figure only as thousands groups of three after its
    first digits; anything else is a list of note numbers. Aker Solutions prints `10.11.12.17` in
    its segment table, and read as a figure its `.17` voted the whole table into the point
    convention: `46.105` became 46.105 billion by an inferred scale, right only by accident, and
    every figure under 1,000 was read a thousandfold too large (Life Cycle's operating income
    served as 931 billion; the gate, 2026-12-13)."""
    for mark, other in ((".", ","), (",", ".")):
        if core.count(mark) > 1 and other not in core:
            groups = core.strip("()-\u2212\u2013").split(mark)
            return not (1 <= len(groups[0]) <= 3 and all(len(g) == 3 for g in groups[1:]))
    return False


#: The tail of an English date a header split over two rows: `Year ended December` above `31, 2025`.
#: Its spaces dropped, it reads `31,2025`, a strong vote for the comma decimal: Universal Music
#: Group's segment tables read every figure a thousandfold small (the gate, 2026-12-13). The space
#: is required, since `31,2025` alone may be a figure written to four decimals.
_DATE_TAIL = re.compile(r"^(0?[1-9]|[12]\d|3[01]),\s+(19|20)\d\d$")


def _not_a_figure(cell: str) -> bool:
    """A cell that looks like a figure in some convention and is a date or a list of notes."""
    core = cell.replace(" ", "")
    return bool(_DATE.match(core) or _DATE_TAIL.match(cell.strip()) or _note_numbers(core))


def _note_columns(table: Table) -> set[int]:
    """The columns headed as note references (`Notes`, `Not`, `Anm`). Their cells are lists of
    notes, never figures, however they are written: Aker's FY2022 notes column reads `10, 11`, and
    without its space that is `10,11`, a strong vote for the comma decimal that outweighed every
    `14,808` in the table, so each figure was read a thousandfold small (the gate, 2026-12-13). A
    space after a mark is not the rule: a converted page prints a figure as `111, 0`."""
    return {
        n
        for row in table.rows[:6]
        for n, cell in enumerate(row)
        if _NOTE_COLUMN.match(cell.strip())
    }


def convention_of(table: Table) -> str:
    """`point` (`1,234.5`: EDINET, English) or `comma` (`1.234,5`, `1 234,5`: French, Spanish,
    Swedish) for one table, decided by its own cells.

    - where a cell holds both marks, the later one is the decimal mark;
    - a mark followed by one, two or four-plus digits is a decimal mark;
    - a mark followed by exactly three digits is a thousands separator, which only breaks the tie:
      a lone `16.845` is Spanish thousands, a lone `10,355` English.

    Spaces are thousands separators in every convention, so they decide nothing."""
    strong = {"point": 0, "comma": 0}
    weak = {"point": 0, "comma": 0}
    notes = _note_columns(table)
    for row in table.rows:
        for n, cell in enumerate(row):
            if n in notes:
                continue
            core = cell.replace(" ", "")
            if not core or not _FIGURE_ANY.match(core) or _not_a_figure(cell):
                continue
            if "," in core and "." in core:
                strong["comma" if core.rfind(",") > core.rfind(".") else "point"] += 1
                continue
            tail = _DECIMAL_TAIL.search(core)
            if tail is None:
                continue
            mark = core[tail.start()]
            if len(tail.group(1)) != 3:
                strong["comma" if mark == "," else "point"] += 1
            else:
                weak["comma" if mark == "." else "point"] += 1
    if strong["comma"] != strong["point"]:
        return "comma" if strong["comma"] > strong["point"] else "point"
    return "comma" if weak["comma"] > weak["point"] else "point"


def in_convention(table: Table, convention: str) -> Table:
    """The table with every figure rewritten to `point`, which `number` reads: thousands marks
    and spaces dropped, a comma decimal made a point, an en-dash minus made a hyphen. Text cells,
    an en dash alone (an empty cell) and a date are left as they are: `31.12.2025` rewritten in
    the comma convention is the figure 31,122,025."""

    notes = _note_columns(table)

    def one(n: int, cell: str) -> str:
        if n in notes:
            return cell
        core = cell.replace(" ", "")
        if not core or core in _NIL or not _FIGURE_ANY.match(core) or _not_a_figure(cell):
            return cell
        if core[0] == "\u2013" or core[:2] == "(\u2013":
            core = core.replace("\u2013", "-", 1)
        if convention == "comma":
            core = core.replace(".", "").replace(",", ".")
        return core

    return Table(
        rows=[[one(n, c) for n, c in enumerate(row)] for row in table.rows],
        before=table.before,
        copies=table.copies,
        spanned=table.spanned,
    )


#: The scales an inferred unit may take, the likeliest first.
_INFERRED_SCALES = (1e6, 1e3, 1.0, 1e9)


def scale_of(texts: Iterable[str]) -> float | None:
    """The table's unit from its `(単位：百万円)` line, else from its header (`_HEADER_UNIT`), or
    None when nothing states one. A header stating two units states none: each column would need
    its own scale, and one guessed for all is a thousandfold error that looks ordinary."""
    found: float | None = None
    header: set[float] = set()
    for text in texts:
        if "単位" not in text and "金額" not in text:
            units = _units_only(text) or _HEADER_UNIT.findall(text)
            header |= {_UNIT_FACTOR[u] for u in units}
            continue
        for word, factor in _SCALE:
            if word in text:
                found = factor
                break
    if found is None and len(header) == 1:
        return header.pop()
    return found


# ── Reading ─────────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class Line:
    """One metric line of a table: its label, and each member's value in table units."""

    label: str
    members: list[tuple[str, float]]
    total: float | None
    #: The line's eliminations (an `adjustment` column or row), when it states any: segments are
    #: often disclosed before them, so they add up to the total LESS the eliminations.
    adjustment: float = 0.0
    #: The line names a member twice with two figures: periods set side by side (`2024 … 2023`),
    #: so `total`, the last total cell, may be another period's.
    periods: bool = False
    #: Each adjustment column or row under its own name (調整額, 消去, `Eliminations`), kept as a
    #: figure: `adjustment` is their sum, used only to offer a derived total.
    adjustments: list[tuple[str, float]] = field(default_factory=list)
    #: The column a STACKED table's line was read down (`_stacked`), which states one period of
    #: its own; None for every other line.
    column: int | None = None
    #: The members as printed, a repeated name and all: a table of brands sets the same activities
    #: under each, and only their places tell whose they are (`_whole_of`).
    stated: list[tuple[str, float]] = field(default_factory=list)
    #: The name of the total column or row (`Total des revenus nets`), which can name the metric.
    total_name: str = ""
    #: The first row closing the ones above it: its name, its figure and how many `stated` members
    #: come before it. Accor's brands end in `Chiffre d'affaires` and Terna's three revenues in
    #: `TOTAL REVENUE`, with the profit lines after it in the same column.
    closed: tuple[str, float, int] | None = None
    #: A name with no figure stands over the first member (`Nordamerika`, then `USA`).
    headed: bool = False
    #: The first subtotal (`Segments total`), as `closed`: what a table that prints no other total
    #: adds up to. EDP Renováveis' four regions, before its other segments and eliminations.
    subtotal: tuple[str, float, int] | None = None


#: A printed table is bounded, as everything the app renders is: nothing a note legitimately
#: states comes near these, and a pathological table must not become a megabyte row.
MAX_PRINTED_ROWS = 300
MAX_PRINTED_COLUMNS = 60
MAX_PRINTED_CELL = 400
MAX_HEADING_LINES = 3
MAX_HEADING_LINE = 300


@dataclass(frozen=True, slots=True)
class NoteTable:
    """A table of the note as the reader saw it, and what the reader did with it.

    EVERY TABLE IS KEPT (the user, 2026-12-07): goodwill by segment, major customers, a text table
    naming what each segment sells, a split the reader could not interpret. `rows` are the cells
    before any number convention was applied, so `1.234,5` stays as printed. `outcome` is `read`
    (its figures are facts) or why none were read: `no_kind`, `skipped_kind`, `no_unit`,
    `no_anchor`, or `duplicate` (it restates a split another table stated first)."""

    position: int
    heading: str
    rows: list[list[str]]
    kind: str | None
    outcome: str
    scale: float | None


def _printed(table: Table, position: int) -> tuple[int, str, list[list[str]]]:
    """The table as printed. A cell a span repeated is blank, as on the page: the expanded grid
    repeats 「クラスター別」 over each of the seven columns Japan Tobacco spans it across."""
    lines = [t[:MAX_HEADING_LINE] for t in table.before[-MAX_HEADING_LINES:]]
    spanned = table.spanned or []

    def repeated(r: int, c: int) -> bool:
        return r < len(spanned) and c < len(spanned[r]) and spanned[r][c]

    rows = [
        ["" if repeated(r, c) else cell[:MAX_PRINTED_CELL]
         for c, cell in enumerate(row[:MAX_PRINTED_COLUMNS])]
        for r, row in enumerate(table.rows[:MAX_PRINTED_ROWS])
    ]  # fmt: skip
    return position, "\n".join(lines), rows


@dataclass(slots=True)
class NoteRead:
    """What a note came to: the facts, how many tables were skipped and why, and every table."""

    facts: list[SegmentFact] = field(default_factory=list)
    tables: int = 0
    read: int = 0
    no_kind: int = 0
    no_anchor: int = 0
    no_unit: int = 0
    skipped_kind: int = 0
    printed: list[NoteTable] = field(default_factory=list)


#: A word broken across a line in a European label: `Elimi- neringer`, `Sous- total`. A dash
#: spaced on both sides is a separator, not a break.
_BROKEN = re.compile(r"(?<=\w)- (?=\w)")


def _rejoined(name: str) -> str:
    """A European label with its line breaks joined, to judge its ROLE only. `Elimine- ringar` is
    an elimination and `Koncern- justeringar` a group adjustment, but a member keeps the name the
    filing printed: `Asie- Pacifique` and `Non- controlling` keep a real hyphen that a join would
    lose, and no rule can tell the two apart. A suspended compound (`Övriga Nord- och
    Sydamerika`) rejoins into a word no pattern names, so it needs no exception."""
    return _BROKEN.sub("", name)


_FROM = re.compile(r"(?i)^(from|in)\s+")


def _role(label: str, vocabulary: NoteVocabulary) -> str | None:
    """The label's role, judged on its normalised form: a pattern anchored at both ends must not
    miss 「連結 財務諸表 計上額 (注)2」 for its spaces and footnote. A European label is judged
    rejoined (`_rejoined`)."""
    normal = member_name(label, vocabulary.spaced)
    if vocabulary.spaced:
        normal = _rejoined(normal)
    for entry in vocabulary.labels:
        if re.search(entry.pattern, normal):
            return entry.role
    if vocabulary.split_words and " " in normal:
        # A PDF CONVERTER SPLITS INSIDE WORDS AT RANDOM: Kerry's `External re venue`, `T otal` and
        # `Operating pr ofit`. Told apart from a real space only by the whole label being one the
        # vocabulary names once every space is taken out of both, so only a pattern that covers a
        # whole label counts: `interna ` opens `Internal sales` and would open `International`.
        unspaced = normal.replace(" ", "")
        for entry in vocabulary.labels:
            whole = entry.pattern.startswith("(?i)^(") and entry.pattern.endswith(")$")
            if whole and re.search(entry.pattern.replace(" ", ""), unspaced):
                return entry.role
    return None


def _structural(parts: Sequence[str], vocabulary: NoteVocabulary) -> str | None:
    """A structural role on ANY part of a label marks it, the deepest first: Nintendo's
    「うち、米国」 sits under 米大陸 and Yellow Hat's 計 under 報告セグメント."""
    roles = [_role(part, vocabulary) for part in parts]
    return next((r for r in reversed(roles) if r in STRUCTURAL), None)


def _kind(texts: Sequence[str], vocabulary: NoteVocabulary) -> str | None:
    """The kind named by the LAST heading among `texts` that the vocabulary knows. Within one
    heading a `skip` wins: 「報告セグメントごとののれんの償却額…に関する情報」 names the segments
    and is a goodwill table."""
    found: str | None = None
    ordered = sorted(vocabulary.headings, key=lambda h: h.kind != "skip")
    pieces: list[str] = []
    for text in texts:
        if not vocabulary.spaced and not _is_heading(text):
            # A SENTENCE INTRODUCING THE TABLE NAMES ITS KIND, in Japan. E31896 introduces its
            # segment table with 「報告セグメントの情報は、以下の通りであります。」 and Subaru
            # with 「…事業の種類別セグメント情報は、」 then 「以下のとおりであります。」: the base
            # read both only because a piece of prose broke before its full stop and passed for a
            # heading. A
            # sentence is joined across its pieces, and only its last clause up to the full stop
            # is read; a footnote's numbered item introduces its own content, never the table.
            pieces.append(text)
            if text.endswith("。"):
                joined = "".join(pieces)
                pieces = []
                sentence = joined[:-1].rsplit("。", 1)[-1] + "。"
                if _INTRODUCES_JA.search(sentence) and not _FOOTNOTE_ITEM.match(sentence):
                    # A PARENTHESIS DEFINES A TERM AND NAMES NO TABLE: 京セラ and リコー introduce
                    # their regions with 「…地域別非流動資産（有形固定資産、のれん及び無形資産）残高
                    # は以下のとおりです。」, and the のれん inside it named a goodwill table
                    # (2026-12-23 gate).
                    bare = _PARENTHETICAL.sub("", sentence)
                    named = next((e.kind for e in ordered if re.search(e.pattern, bare)), None)
                    found = named or found
            continue
        pieces = []
        if not _is_heading(text) or (vocabulary.max_heading and len(text) > vocabulary.max_heading):
            continue
        if vocabulary.spaced:
            # EUROPEAN PROSE NAMES SEVERAL KINDS IN ONE SENTENCE, and the noun nearest the table is
            # its kind: Inditex's "las ventas están basadas en la localización geográfica de los
            # clientes y … de los activos" introduces a geographic table, not a customer one.
            # A SKIP NAMED IN A SENTENCE counts only when the sentence introduces what follows it.
            # Schroders closes the paragraph above its segment table with "A reconciliation … is
            # included in note 1(b)" one year and "… is included on the income statement" the
            # next: both are about another table. A heading, or a sentence ending "as follows:",
            # is about the table below.
            last = max(
                ((m.start(), e.kind) for e in vocabulary.headings
                 for m in re.finditer(e.pattern, text)
                 if e.kind != "skip" or _introduces(_sentence(text, m.start()))),
                default=None,
            )  # fmt: skip
            if last is not None:
                found = last[1]
            continue
        for entry in ordered:
            if re.search(entry.pattern, text):
                found = entry.kind
                break
    return found


#: A sentence pointing at what follows it, in the languages the index holds.
_FORWARD = re.compile(
    r"(?i)\b(?:below|following|as follows|set out|ci-dessous|suivant|a continuaci|siguiente|nedan"
    r"|följande|nachfolgend|folgende|seguente|di seguito|hieronder|volgende|nedenfor|følgende"
    r"|seuraava)"
)


def _introduces(sentence: str) -> bool:
    """A heading, or a sentence that introduces what follows it: one not ending in a full stop,
    or one that says `below` / `as follows`."""
    text = sentence.strip()
    return not text.endswith(".") or bool(_FORWARD.search(text))


def _sentence(text: str, at: int) -> str:
    """The sentence of `text` holding position `at`."""
    start = max(text.rfind(". ", 0, at), text.rfind("; ", 0, at))
    end = text.find(". ", at)
    return text[start + 2 if start >= 0 else 0 : end + 1 if end >= 0 else len(text)]


#: A note mark opening a line: 「(注)」「注1」「※」「*1」. Such a line is a footnote.
_NOTE_MARK = re.compile(r"^(\(注|注\s*\d|※|\*)")


#: A piece of a sentence set around its figures: a footnote's amounts sit in elements of their
#: own, so the sentence arrives in pieces. Daiwa House's 「、のれんの償却額等」 starts with a comma,
#: and Taisei's 「には、セグメント間取引消去等△4,053百万円、のれんの償却額」 carries an amount.
#: A heading does neither; read as headings, both named goodwill and skipped the current year's
#: business table (2026-12-12, two of the reports the tagged-split check disputes). Nor does it
#: open with a particle carrying the sentence on: E31640's 「には、のれんの償却額」 stands alone
#: between its amounts, and it skipped that filer's FY2026 table (the gate, 2026-12-12).
#: THE CHECK OF EVERY FILER'S NEWEST REPORT FOUND EIGHT MORE (2026-12-19), each skipping the
#: current year's business table after the prior year's footnotes:
#:   - a piece holding a topic clause: 「との差は、のれん等の償却費」,
#:     「の主なものは、のれんの未償却残高」,
#:     「(1)セグメント利益の調整額の主な内容は、のれんの償却額」;
#:   - one naming an adjustment, a footnote's numbered item: 「(4)減損損失の調整額」;
#:   - one opening with a conjunction: 「及びのれん償却額」;
#:   - 「のれん」, the word alone.
#: NOT EVERY PIECE OPENING WITH A PARTICLE: Minebea Mitsumi's heading arrives as 「(3)外部顧客への
#: 売上」「高」「の地域別情報」, and refused, its geography table took the business kind (the gate).
_FRAGMENT = re.compile(
    r"^(?:[、，,]|[ぁ-ゖ]{1,3}、|及び|並びに|又は|のれん$)"
    r"|\d\s*(?:百万円|千円|億円|円)|は、|の調整額$"
)
#: A sentence introducing the table below it: 「報告セグメントの情報は、以下の通りであります。」, or
#: Nidec's 「セグメント別の外部顧客に対する売上高及びその他の財務情報は次のとおりです。」.
_INTRODUCES_JA = re.compile(
    r"(?:以下|次)の(?:とおり|通り)(?:であります|です|となっております|となります)?。$"
)
#: A parenthesis inside a sentence, full-width or not, with nothing nested.
_PARENTHETICAL = re.compile(r"[（(][^（()）]*[）)]")
#: A footnote's numbered item: 「2.調整額は…」, 「(注)1.…」, full-width stops included.
_FOOTNOTE_ITEM = re.compile(r"^(?:\(注|注\s*\d|※|\*|\d+\s*[.\uff0e])")


def _is_heading(text: str) -> bool:
    """A heading is a line, not a sentence, not a footnote and not a piece of one. Makita's note
    under its prior-year table names 「のれん」 in a footnote, and read as a heading it skipped the
    current year's."""
    return not text.endswith("。") and not _NOTE_MARK.match(text) and not _FRAGMENT.search(text)


def _header_height(rows: Sequence[Sequence[str]]) -> int:
    """How many leading rows hold no figure: the header, a unit row and a section row (売上高)."""
    head = 0
    while head < len(rows) and not _is_number_row(rows[head]):
        head += 1
    return head


def _row_labels(rows: Sequence[Sequence[str]]) -> list[str | None]:
    """Each row's label, or None where it opens with a figure or nothing."""
    labels: list[str | None] = []
    for row in rows:
        first = row[0].strip() if row else ""
        labels.append(member_name(first) if first and number(first) is None else None)
    return labels


def _header_names(rows: list[list[str]], height: int) -> set[str]:
    """The names over a half's figures: its deepest header row that names any, past its label
    column where its rows carry labels."""
    start = 0 if all(label is None for label in _row_labels(rows[height:])) else 1
    for row in reversed(rows[:height]):
        names = {member_name(c) for c in row[start:]} - {""}
        if names:
            return names
    return set()


#: A period named in words over a year's columns: 「前連結会計年度」, 「当期」, 「前年度」.
_PERIOD_WORD = re.compile(r"(前|当)(連結)?(会計|事業)?(年度|期)")


def _header_paths(rows: list[list[str]], height: int) -> set[tuple[str, ...]]:
    """Each column's header path over a half's figures, top to bottom, past its label column where
    its rows carry labels: every naming cell, with a unit, a period and a repeat left out."""
    start = 0 if all(label is None for label in _row_labels(rows[height:])) else 1
    width = len(rows[0]) if rows else 0
    paths: set[tuple[str, ...]] = set()
    for c in range(start, width):
        parts: list[str] = []
        for row in rows[:height]:
            text = clean(row[c]) if c < len(row) else ""
            name = member_name(text) if text else ""
            if (
                not name
                or _UNIT_TEXT.fullmatch(text)
                or _units_only(text)
                or _period_label(text)
                or _PERIOD_WORD.search(text)
                or (parts and parts[-1] == name)
            ):
                continue
            parts.append(name)
        if parts:
            paths.add(tuple(parts))
    return paths


def _continues(first: Table, second: Table) -> bool:
    """`second` is `first` carried past a page break: nothing but a unit line stands between them,
    and their figure rows line up, by label, or by count where neither labels its rows."""
    if any(text.strip() and not _UNIT_TEXT.fullmatch(clean(text)) for text in second.before):
        return False
    h1, h2 = _header_height(first.rows), _header_height(second.rows)
    if not h1 or not h2:
        return False
    # A CONTINUATION ADDS COLUMNS: the columns under which each half sets its figures are new in the
    # second. Two whole tables, a year restated under the same names, share them (E04768). Each
    # column is named by its whole header: Kubota sets a blank 売上高 row under its segment names,
    # and read from that row alone both years' tables named nothing and were joined (the gate,
    # 2026-12-12).
    # A NAME IS TOLD APART BY THE GROUPS OVER IT. A wide table split by a page break repeats a
    # region or a subtotal under its next group: E01670 sets 日本 and 北米・南米 under 食品加工機械
    # 製造販売事業 and again under 食品製造販売事業, E01138 a 計 under each of its two groups, and
    # E02344 four regions under each of its businesses. Compared name by name, every half shared
    # one, so none was joined: each half matched no tag, and E02344's 日本 was stored twice with two
    # values (the tagged-split check's disputes and the gate's duplicate keys, 2026-12-19). A year
    # restated under the same groups and names still shares whole paths.
    if _header_paths(first.rows, h1) & _header_paths(second.rows, h2):
        return False
    rows1, rows2 = first.rows[h1:], second.rows[h2:]
    if not rows1 or len(rows1) != len(rows2):
        return False
    labels1, labels2 = _row_labels(rows1), _row_labels(rows2)
    if all(label is None for label in labels2):
        return all(label is None for label in labels1)
    return labels1 == labels2


def _join(first: Table, second: Table) -> Table:
    """The two halves as one table: the second's columns appended to each row of the first, its
    label column dropped where it repeats the first's, and the shorter header padded at the top."""
    cut = (
        0
        if all(label is None for label in _row_labels(second.rows[_header_height(second.rows) :]))
        else 1
    )
    h1, h2 = _header_height(first.rows), _header_height(second.rows)
    height = max(h1, h2)
    w1 = len(first.rows[0]) if first.rows else 0
    w2 = len(second.rows[0]) if second.rows else 0

    def padded(rows: list[list[str]], h: int, width: int) -> list[list[str]]:
        return [[""] * width for _ in range(height - h)] + rows

    def padded_flags(flags: list[list[bool]], h: int, width: int) -> list[list[bool]]:
        return [[False] * width for _ in range(height - h)] + flags

    rows1, rows2 = padded(first.rows, h1, w1), padded(second.rows, h2, w2)
    rows = [a + b[cut:] for a, b in zip(rows1, rows2, strict=True)]

    def joined(f1: list[list[bool]] | None, f2: list[list[bool]] | None) -> list[list[bool]] | None:
        if f1 is None or f2 is None:
            return None
        a, b = padded_flags(f1, h1, w1), padded_flags(f2, h2, w2)
        return [x + y[cut:] for x, y in zip(a, b, strict=True)]

    # THE UNIT BETWEEN THE HALVES IS THE WHOLE TABLE'S: E04873 prints 「(単位:千円)」 above its
    # right half only, and dropping it left both years' tables with no unit (the gate, 2026-12-12).
    # So is one in a header row of its own in either half: E03134 sets 「(単位:百万円)」 alone in
    # the right half's first row, and joined to the left's segment names that row no longer read
    # as a unit line.
    units = [
        cell
        for row in [*first.rows[:h1], *second.rows[:h2]]
        for cell in row
        if _UNIT_TEXT.fullmatch(clean(cell)) and all(not clean(c) or c == cell for c in row)
    ]
    return Table(rows=rows, before=[*first.before, *second.before, *units],
                 copies=joined(first.copies, second.copies),
                 spanned=joined(first.spanned, second.spanned))  # fmt: skip


def _page_joined(found: list[Table]) -> list[Table]:
    """TABLES SPLIT BY A PAGE BREAK, joined (EDINET). A filer's HTML carries one table per printed
    page, so a table running onto the next page arrives as two with nothing between them: Sekisui
    House sets six segments in one and 国際事業, 計, その他, 合計, 調整額 and the consolidated
    column in the next. Neither half adds up to a tag, so the year was read from neither (the
    tagged-split check's disputes, 2026-12-12)."""
    out: list[Table] = []
    for table in found:
        if out and _stacks(out[-1], table):
            out[-1] = _stack(out[-1], table)
        elif out and _continues(out[-1], table):
            out[-1] = _join(out[-1], table)
        else:
            out.append(table)
    return out


def _data_rows(table: Table) -> tuple[int, list[tuple[list[str], bool]]]:
    """The header's height, and the rows under it that hold anything, each with whether it holds a
    figure. A row of years belongs to the header: Raiffeisen Bank sets `2025` beside its names."""
    height = _header_height(table.rows)
    while height < len(table.rows) and _is_year_row(table.rows[height]):
        height += 1 + _header_height(table.rows[height + 1 :])
    rows = [row for row in table.rows[height:] if any(cell.strip() for cell in row)]
    return height, [(row, any(number(cell) is not None for cell in row)) for row in rows]


def _texts(row: Sequence[str]) -> list[str]:
    """A row's cells that hold words, spaces taken out: its names, in as many columns as it has."""
    return [re.sub(r"\s", "", c) for c in row if c.strip() and number(c) is None]


def _ends_total(name: str) -> bool:
    """A column's name, spaces taken out, that is a total or ends in one (`HeadofficeTotal`)."""
    return bool(
        re.search(r"(?i)(^(sub)?(total\w*|totaal|summa|summe|gesamt)$|total(e|t)?$)", name)
        or re.search(r"(?i)(σ[υύ]νολο|összesen)$", name)  # noqa: RUF001
    )


def _same_names(
    one: Sequence[tuple[list[str], bool]], two: Sequence[tuple[list[str], bool]]
) -> bool:
    """Whether two bodies name the same rows, one in ten allowed to differ: Raiffeisen Bank words
    one of its rows another way on the facing page. A row is named by its first cell: its ratios
    (`17,8%`) are text too, and differ."""
    if len(one) != len(two):
        return False
    differ = sum(re.sub(r"\s", "", a[0] + b[0]) != 2 * re.sub(r"\s", "", a[0])
                 for (a, _), (b, _) in zip(one, two, strict=True))  # fmt: skip
    return 10 * differ <= len(one) and any(a[0].strip() for a, _ in one)


def _spread(first: Table, second: Table) -> Table | None:
    """A TABLE SET ACROSS TWO FACING PAGES (Europe), as one; None where the second is a table of its
    own. Orange prints France, Europe, Africa and Business on the left page, and Totem, its
    international carriers, the eliminations and the total on the right, whose rows have no names.
    Neither half adds up. The second continues the first where:
      - it names no row, and has exactly as many with figures; or
      - it repeats the names row for row (Mapfre) under columns the first has none of, and holds
        the total.
    """
    one = in_convention(first, convention_of(first))
    two = in_convention(second, convention_of(second))
    h1, d1 = _data_rows(one)
    h2, d2 = _data_rows(two)
    figures1, figures2 = [r for r, f in d1 if f], [r for r, f in d2 if f]
    if len(figures1) < 2 or not figures2 or not h1 or not h2:
        return None
    if 2 * sum(bool(_texts(row)) for row in figures1) < len(figures1):
        return None
    heads1 = {c for row in one.rows[:h1] for c in _texts(row) if _column_year(c) is None}
    heads2 = {c for row in two.rows[:h2] for c in _texts(row) if _column_year(c) is None}
    # THE NEXT TABLE MAY BE LAST YEAR'S, its names left out (Chemring): it repeats the first's
    # columns, and the first has its own total. Orange's halves share a group header.
    if 2 * len(heads1 & heads2) > min(len(heads1), len(heads2)) or any(map(_ends_total, heads1)):
        return None
    #: The second half's row beside each of the first's; None beside a row with no figure.
    beside: list[list[str] | None]
    if 3 <= len(figures1) == len(figures2) and not any(_texts(row) for row in figures2):
        cut = 0
        right = iter(figures2)
        beside = [next(right) if holds else None for _, holds in d1]
    elif _same_names(d1, d2) and any(map(_ends_total, heads2)):
        beside = [row for row, _ in d2]
        cut = min(next(i for i, c in enumerate(row) if number(c) is not None) for row in figures2)
        # A COLUMN OF THE FIRST AGAIN IN THE SECOND: one table details a column of the other.
        # Imerys sets `PM Americas`, `PM EMEA` and their sum `PM`, and then `PM` beside `RAC`.
        # The labels' own heading is no column: Mapfre's `CONCEPTO` is three cells wide.
        labels = {c for row in one.rows[:h1] for c in _texts(row[:1])}
        columns = [
            {c for row in head for c in _texts(row[1:]) if _column_year(c) is None} - labels
            for head in (one.rows[:h1], two.rows[:h2])
        ]
        if columns[0] & columns[1]:
            return None
    else:
        return None
    height = max(h1, h2)
    w1, w2 = len(one.rows[0]), len(two.rows[0]) - cut
    header = [
        [*(one.rows[i - height + h1] if i >= height - h1 else [""] * w1),
         *(two.rows[i - height + h2][cut:] if i >= height - h2 else [""] * w2)]
        for i in range(height)
    ]  # fmt: skip
    data = [
        [*row, *(other[cut:] if other is not None else [""] * w2)]
        for (row, _), other in zip(d1, beside, strict=True)
    ]
    copies = None
    if one.copies is not None and two.copies is not None:
        copies = [
            [*(one.copies[i - height + h1] if i >= height - h1 else [False] * w1),
             *(two.copies[i - height + h2][cut:] if i >= height - h2 else [False] * w2)]
            for i in range(height)
        ] + [[False] * (w1 + w2) for _ in data]  # fmt: skip
    return Table(rows=[*header, *data], before=first.before, copies=copies)


def _spreads_joined(found: list[Table]) -> list[Table]:
    out: list[Table] = []
    for table in found:
        joined = _spread(out[-1], table) if out else None
        if joined is None:
            out.append(table)
        else:
            out[-1] = joined
    return out


def _stacks(first: Table, second: Table) -> bool:
    """`second` is `first`'s body, the table cut ABOVE its figures rather than beside them: J-Oil
    Mills (E00434) prints its unit row, its header and its body as three HTML tables, each as
    wide as the others, with nothing between. Read alone, the body had no column names, its
    products were read as the split, and the header named nothing (the tagged-split check's
    disputes, 2026-12-19). `first` holds no figure; nothing but a unit line stands between."""
    if any(text.strip() and not _UNIT_TEXT.fullmatch(clean(text)) for text in second.before):
        return False
    if not first.rows or not second.rows or _header_height(first.rows) != len(first.rows):
        return False
    return len(first.rows[0]) == len(second.rows[0]) and len(first.rows[0]) > 2


def _stack(first: Table, second: Table) -> Table:
    """The two as one table, `second`'s rows under `first`'s."""

    def flags(f1: list[list[bool]] | None, f2: list[list[bool]] | None) -> list[list[bool]] | None:
        return None if f1 is None or f2 is None else [*f1, *f2]

    return Table(rows=[*first.rows, *second.rows], before=[*first.before, *second.before],
                 copies=flags(first.copies, second.copies),
                 spanned=flags(first.spanned, second.spanned))  # fmt: skip


def _is_number_row(row: Sequence[str]) -> bool:
    return any(number(c) is not None and c not in _NIL for c in row)


#: A calendar year as a column heading: `2025`.
_YEAR = re.compile(r"^(19|20)\d\d$")
#: A year with a footnote digit glued on, in a European header: Standard Chartered heads its 2022
#: tables `20221` and `20222`.
_YEAR_NOTE = re.compile(r"^((?:19|20)\d\d)[1-9]$")
#: A year anywhere in a cell, spaces ignored: `2025/26`, `52 weeks to 27 February 2025`.
_A_YEAR = re.compile(r"(?<!\d)(19|20)\d\d(?!\d)")


def _period_label(text: str) -> bool:
    """A European header cell naming a period rather than a segment: it holds a year, alone or
    with a footnote digit glued on (`20221`)."""
    return bool(_A_YEAR.search(text.replace(" ", "")) or _YEAR_NOTE.match(text.strip()))


#: What a table's corner says beside its one year: `EUR 1,000`, `In thousands of euros`, `Year
#: ended`.
_CORNER = re.compile(
    r"(?i)thousand|[' \u2019]000|1[., ]000|tusen|millier|migliaia|miles de|duizend|tuhat|tausend"
    r"|year ended|exercice|esercizio|ejercicio|räkenskapsår|regnskabsår|tilikausi"
)


def _is_year_row(row: Sequence[str]) -> bool:
    """A header row naming years: Atlas Copco sets `2025` in its label cell above segment names,
    Inditex repeats `2025` over every column, ASML heads `2023 | 2024 | 2025`. Every figure in it
    is a year, and it holds two of them or a name beside one: a data row never does."""
    figures = [c for c in row if number(c) is not None and c not in _NIL]
    if not figures:
        return False
    if all(_YEAR.match(c.strip()) for c in figures):
        # Or a unit and the year alone: Tele2 sets `Miljoner SEK | 2025` over its countries. A unit
        # in thousands was missed until 2026-12-26, and the table under it was not read at all.
        beside = any(c.strip() and number(c) is None for c in row[1:])
        corner = _MILLIONS.search(row[0]) or _CORNER.search(row[0])
        return len(figures) >= 2 or beside or bool(corner)
    # A YEAR WITH A FOOTNOTE GLUED ON (`20221`) reads as a five-digit figure, so the row was data,
    # the header beneath it was lost, and only the table's total column anchored: Standard
    # Chartered's 2022 reconciliation items (Underlying, Restructuring, DVA, Other items) were
    # filed as its segments (2026-12-21). Only in a row whose label cell is empty, holding that one
    # value (a span repeats it over every column): a data row has a label.
    distinct = {c.strip() for c in figures}
    return not row[0].strip() and len(distinct) == 1 and bool(_YEAR_NOTE.match(distinct.pop()))


#: A year heading one column of a pair, with any footnote marker after it: Nordea heads each
#: segment's two columns `2024 | 2023 3`.
_COLUMN_YEAR = re.compile(r"^((?:19|20)\d\d)(?:\s?[\d¹²³⁴⁵⁶⁷⁸⁹*]{1,2}\)?)?$")

#: A date heading one: Generali sets `31/12/2025 | 31/12/2024` under each segment.
_COLUMN_DATE = re.compile(r"^\d{1,2}(?:[./]\d{1,2}[./]|\.?\s[^\W\d_]+\s)((?:19|20)\d\d)$")
#: A year by its months: Erste Group's `1-12 24`, UNIQA's `1 \u2013 12/2025`.
_COLUMN_MONTHS = re.compile(r"^1\s?[-\u2013]\s?12\s?[ /]\s?(?:20)?(\d\d)$")
#: Lottomatica's `Dec '25 (a)`.
_COLUMN_MONTH = re.compile(r"^[A-Z][a-z]{2} ?['\u2019](\d\d)(?: ?\([a-z]\))?$")

#: A financial year over two calendar ones, by the year it ends in: Sectra's `25/26`, `2025/2026`.
_COLUMN_SPLIT = re.compile(r"^(?:19|20)?(\d\d)\s?[/\u2013-]\s?(?:20)?(\d\d)$")


def _column_year(cell: str) -> str | None:
    """The year a header cell states, or None."""
    split = _COLUMN_SPLIT.match(cell)
    if split is not None and int(split.group(2)) == (int(split.group(1)) + 1) % 100:
        return f"20{split.group(2)}"
    m = _COLUMN_YEAR.match(cell) or _COLUMN_DATE.match(cell)
    if m is not None:
        return m.group(1)
    month = _COLUMN_MONTH.match(cell) or _COLUMN_MONTHS.match(cell)
    return f"20{month.group(1)}" if month is not None else None


def _year_tables(table: Table) -> list[Table]:
    """A table that sets two years under each column group, as one table per year.

    NORDEA PRINTS EACH SEGMENT AS TWO COLUMNS, `2024` and `2023`, its name set once over the pair
    (the Swedish edition of its FY2024 report). Read as one table, each name fell on whichever
    year's column it sat over: Personal Banking's 2023 operating profit (2,182 m EUR) was filed as
    2024 beside Business Banking's 2024 figure, and once its total-income line was read, the whole
    table was dated 2023 and displaced the FY2023 report's own figures (2026-12-20). Split, each
    year's columns read as an ordinary table and add up to that year's tagged total income
    (12,084 m and 11,743 m).

    Only a header row naming years in pairs splits: every non-empty cell after the label columns is
    a year, a year repeats, and at least one group holds two years. A table heading its columns
    `2023 | 2024 | 2025` (ASML) is one group and is left alone, as is one repeating a single year
    over every column (Inditex). A column with no year that holds anything leaves the table whole.
    The printed table is unchanged; only its reading splits."""
    rows = table.rows
    width = len(rows[0]) if rows else 0
    for r in range(min(len(rows) - 1, 8)):
        years: dict[int, str] = {}
        other = False
        for c in range(1, width):
            cell = rows[r][c].strip()
            if not cell:
                continue
            stated = _column_year(cell)
            if stated is None and not years:
                continue  # The name column's own heading: Unipol's `Voci | 31/12/2025 | …`.
            if stated is None:
                other = True
                break
            years[c] = stated
        if other or len(years) < 4 or len(set(years.values())) < 2:
            continue
        first = min(years)
        groups: list[list[int]] = []
        spanned_over = False
        for c in range(first, width):
            if c not in years:
                if any(row[c].strip() for row in rows):
                    # Only a caption or a footnote running over every column, as CaixaBank's.
                    if table.copies is None or any(
                        row[c].strip() and not copied[c]
                        for row, copied in zip(rows, table.copies, strict=True)
                    ):
                        return [table]
                    spanned_over = True
                continue
            if not groups or years[c] in {years[g] for g in groups[-1]}:
                groups.append([c])
            else:
                groups[-1].append(c)
        if len(groups) < 2 or max(len(g) for g in groups) < 2:
            return [table]
        if spanned_over and len({tuple(years[c] for c in g) for g in groups}) > 1:
            return [table]
        label = list(range(first))

        def joined(row: Sequence[str], cols: Sequence[int]) -> str:
            parts: list[str] = []
            for c in cols:
                text = row[c].strip()
                if text and (not parts or parts[-1] != text):
                    parts.append(text)
            return " ".join(parts)

        header = [[*(row[c] for c in label), *(joined(row, g) for g in groups)] for row in rows[:r]]

        # Whether a group's header cell repeats the group before it: the parser's own span flag
        # where it has one, else the same text running across the boundary. Joined, Nordea's
        # `segment` under two neighbouring groups is two cells, not a span (a blank column stood
        # between them).
        spans: list[list[bool]] = []
        for i in range(r):
            flags = [False] * len(label) + [False]
            for at in range(1, len(groups)):
                start, before = groups[at][0], groups[at - 1][-1]
                if table.copies is not None:
                    flags.append(table.copies[i][start])
                else:
                    cell = rows[i][start].strip()
                    flags.append(bool(cell) and cell == rows[i][before].strip())
            spans.append(flags)
        order = list(dict.fromkeys(years[c] for g in groups for c in g))
        out: list[Table] = []
        for year in order:
            data = [
                [
                    *(row[c] for c in label),
                    *(next((row[c] for c in g if years[c] == year), "") for g in groups),
                ]
                for row in rows[r + 1 :]
            ]
            copies = [*spans, *([False] * len(row) for row in data)]
            out.append(
                Table(rows=[*header, *data], before=table.before, copies=copies, year=int(year))
            )
        return out
    return [table]


def _of_year(period_ending: str, year: int | None) -> bool:
    """Whether a fact a year part read belongs to that part's year: its period ends in the year,
    or in January or February of the next (a retail calendar labels the year it starts in).

    A PART KNOWS ITS YEAR, AND A FIGURE MATCHED BY VALUE DOES NOT. BAE's 2024 `Sales` column adds
    up to £28,335 m, £1 m from its tagged 2025 revenue (£28,336 m), and the 2024 part filed it as
    2025 beside the real 2025 revenue: two values for every segment (the gate, 2026-12-20)."""
    if year is None:
        return True
    end = period_ending[:7]
    return end[:4] == str(year) or (end[:4] == str(year + 1) and end[5:7] in ("01", "02"))


def _header_cells(table: Table) -> set[str]:
    """A European table's header cells that name something: not a unit, not a year."""
    head = 0
    while head < len(table.rows) and _is_header_row(table.rows[head], True):
        head += 1
    return {
        c.strip()
        for row in table.rows[:head]
        for c in row[1:]
        if c.strip() and not _units_only(c) and not _period_label(c)
    }


def _header_year(table: Table) -> str | None:
    """The one year a European table's header names (`2023`, `20221`), or None."""
    head = 0
    while head < len(table.rows) and _is_header_row(table.rows[head], True):
        head += 1
    years = set()
    for row in table.rows[:head]:
        for c in row[1:]:
            text = c.strip()
            m = _YEAR_NOTE.match(text) or _A_YEAR.search(text.replace(" ", ""))
            if m:
                years.add(m.group(1) if m.re is _YEAR_NOTE else m.group(0))
    return years.pop() if len(years) == 1 else None


def _is_header_row(row: Sequence[str], spaced: bool) -> bool:
    return not _is_number_row(row) or (spaced and _is_year_row(row))


def _span(copies: Sequence[Sequence[bool]], r: int, c: int) -> tuple[int, int]:
    """The first and last column of the header cell at (r, c)."""
    first = last = c
    while copies[r][first]:
        first -= 1
    while last + 1 < len(copies[r]) and copies[r][last + 1]:
        last += 1
    return first, last


#: The most words one line of a wrapped column name holds.
_NAME_LINE_WORDS = 4


def _name_lines(
    rows: Sequence[Sequence[str]], copies: Sequence[Sequence[bool]], head: int, r: int, c: int
) -> bool:
    """Whether a header cell set over several columns is one line of a name rather than a group:
    the nearest cell above or below it stands over it alone, and it over that cell alone.
    Icelandair sets `Route` over `network`, each three columns wide; Eimskip's `Logistics &` is
    wider than the `Agency` below it. A line of prose set beside the table (Borregaard's page of
    two columns) is longer than a name's."""
    if len(rows[r][c].split()) > _NAME_LINE_WORDS:
        return False

    def over(row: int, span: tuple[int, int]) -> set[tuple[int, int]]:
        return {_span(copies, row, k) for k in range(span[0], span[1] + 1)
                if rows[row][k] and not _caption(rows[row][k])}  # fmt: skip

    def alone(upper: int, lower: int, at: int) -> bool:
        wide, narrow = _span(copies, upper, at), over(lower, _span(copies, upper, at))
        return len(narrow) == 1 and over(upper, next(iter(narrow))) == {wide}

    span = _span(copies, r, c)
    if not span[0]:
        return False
    for step in (1, -1):
        near = r + step
        # A row repeated by a rowspan is the same line, not the next.
        while 0 <= near < head and (not over(near, span) or rows[near][c] == rows[r][c]):
            near += step
        if not 0 <= near < head:
            continue
        if step == 1 and alone(r, near, c):
            return True
        if step == -1 and any(alone(near, r, k) for k in {s[0] for s in over(near, span)}):
            return True
    return False


def _column_names(
    rows: Sequence[Sequence[str]],
    head: int,
    spaced: bool,
    copies: Sequence[Sequence[bool]] | None = None,
) -> list[list[str]]:
    """Each column's header parts, top to bottom.

    `spaced` (ESEF): a European header wraps ONE label over several rows (Schneider's `Gestion de`
    over `l'énergie`), and a group header spans its columns (Inditex's `2025` over all six). So a
    column's parts are the groups spanning it, then the cells that are its own joined into one, and
    a year is never part of a name. A name is its own cells unless another column shares them:
    Bakkafrost sets `Faroe Islands` under both `Freshwater` and `Farming`, and `_names` then
    names each by its group as well. The group header alone names a column with nothing else."""
    width = len(rows[0]) if rows else 0
    # A ROW THAT SAYS ONE THING OVER EVERY COLUMN is a caption: a unit (`€ million`, `£m`,
    # `US$000`) set cell by cell rather than as one span. It names no column.
    uniform = [
        len(cells) >= 2 and len(set(cells)) == 1
        for cells in ([t for t in row[1:] if t] for row in rows[:head])
    ]
    out: list[list[str]] = []
    for c in range(width):
        parts: list[str] = []
        own: list[str] = []
        groups: list[str] = []
        for r in range(head):
            text = rows[r][c]
            if not text or not member_name(text, spaced) or (parts and parts[-1] == text):
                continue
            if _units_only(text):
                # A CELL THAT IS ONLY A UNIT names no column: Japan Tobacco and ANA set 「百万円」
                # under each segment, and as the deepest part it named every column alike, so
                # the names fell back to 「報告セグメントLCC事業百万円」.
                continue
            parts.append(text)
            if spaced and not _caption(text):
                if copies is not None:
                    # THE PARSER SAYS WHICH CELLS A COLSPAN REPEATED. Equal neighbours are not a
                    # span: Schroders sets `Management` under both `Asset` and `Wealth`.
                    spans = uniform[r] or (
                        (copies[r][c] or (c + 1 < width and copies[r][c + 1]))
                        and not _name_lines(rows, copies, head, r, c)
                    )
                else:
                    spans = (c > 0 and rows[r][c - 1] == text) or (
                        c + 1 < width and rows[r][c + 1] == text
                    )
                if not spans:
                    own.append(text)
                elif not own:
                    groups.append(text)
        if spaced:
            words = [p for p in parts if not _caption(p)]
            out.append([*groups, " ".join(own)] if own else words[-1:] or parts[-1:])
        else:
            out.append(parts)
    return out


#: A label continued on the next row: it opens with a lower-case letter (Enel's `Revenue and other
#: income` over `from third parties`).
_CONTINUED = re.compile(r"^[a-zà-ÿ]")


_OUTLINE = re.compile(r"^\d{1,2}(\.\d{1,2})*\.?$")
_WORDS = re.compile(r"[^\W\d_]{4}")


def _lines(table: Table, vocabulary: NoteVocabulary) -> tuple[list[Line], list[Line]]:
    """The table read both ways: members as COLUMNS (one line per data row) and members as ROWS
    (one line per numeric column). Header rows are the leading rows holding no number.

    A label's NAME is its deepest part: a column under the group header 報告セグメント is the
    segment named beneath it, and a unit line set in a header cell is no part at all. A label with
    ANY role is never a member: a metric row (外部顧客への売上高, セグメント利益) read the other way
    would otherwise be a member whose value happens to equal the total."""
    rows = table.rows
    spaced = vocabulary.spaced
    head = 0
    while head < len(rows) and _is_header_row(rows[head], spaced):
        head += 1
    if head == len(rows):
        return [], []
    header_parts = _column_names(rows, head, spaced, table.copies)
    headers = _names(header_parts, spaced)
    header_roles = [
        _structural(parts, vocabulary) or _role(name, vocabulary)
        for parts, name in zip(header_parts, headers, strict=True)
    ]
    data = rows[head:]

    # A data row's label is its text cells before the first number; the rest are values.
    def split(row: Sequence[str]) -> tuple[list[str], list[tuple[int, float]]]:
        label_parts: list[str] = []
        values: list[tuple[int, float]] = []
        for c, cell in enumerate(row):
            n = number(cell)
            if spaced and n is not None and not values and not label_parts and _OUTLINE.match(cell):
                # A row's number in the statement (Unipol's `3.1`), its name in the next column.
                following = next((x for x in row[c + 1 :] if x.strip()), "")
                if _WORDS.search(following):
                    continue
            if n is None or (not values and cell in _NIL and not label_parts and c == 0):
                if not values and cell and (not label_parts or label_parts[-1] != cell):
                    label_parts.append(cell)
                continue
            values.append((c, n))
        return label_parts, values

    split_rows = [split(row) for row in data]
    if spaced:
        split_rows = _continued(split_rows)
    row_names = _names([parts for parts, _ in split_rows], spaced)

    if not spaced:
        row_names = _sections_closed(rows[:head], split_rows, row_names, vocabulary)

    def row_label(i: int) -> tuple[str, str | None]:
        """A row's name and role (structural on any part, else the name's own)."""
        parts = split_rows[i][0]
        return row_names[i], _structural(parts, vocabulary) or _role(row_names[i], vocabulary)

    by_column: list[Line] = []
    for i, (_, values) in enumerate(split_rows):
        label, _ = row_label(i)
        members: list[tuple[str, float]] = []
        adjustments: list[tuple[str, float]] = []
        total: float | None = None
        total_name = ""
        closed: tuple[str, float, int] | None = None
        subtotal: tuple[str, float, int] | None = None
        for c, value in values:
            name = headers[c] if c < len(headers) else ""
            if closed is None and len(members) >= 2 and _YEAR.match(name.strip()):
                # A column headed by the year alone, after the segments, is the company's (Reply).
                closed = (name.strip(), value, len(members))
            role = header_roles[c] if c < len(header_roles) else None
            if role == "subtotal" and subtotal is None and len(members) >= 2:
                subtotal = (name, value, len(members))
            if role == "total" or _total_named(name, spaced):
                total = value  # the last one: 連結 after 合計 after 計
                total_name = name
            elif role == "adjustment":
                adjustments.append((member_name(name, spaced), value))
            elif role is not None or not _member_text(name, spaced):
                continue
            else:
                members.append((_member_text(name, spaced), value))
        by_column.append(
            Line(label=label, members=_merged(members), total=total,
                 adjustment=_adjustment(adjustments), periods=_side_by_side(members),
                 adjustments=_merged(adjustments), stated=members, total_name=total_name,
                 closed=closed, subtotal=subtotal)
        )  # fmt: skip

    closing = [cell for cell in rows[head - 1] if cell.strip()] if head else []
    lone: tuple[list[str], list[tuple[int, float]]] | None = None
    if (
        spaced
        and len(closing) == 1
        and closing[0] == rows[head - 1][0]
        and _role(closing[0], vocabulary) is None
        and scale_of(closing) is None
    ):
        lone = (closing, [])

    def down(
        c: int,
        indexes: Sequence[int],
        label: str,
        total: float | None = None,
        stacked: bool = False,
    ) -> Line:
        """The line of column `c` over the rows `indexes`."""
        members: list[tuple[str, float]] = []
        adjustments: list[tuple[str, float]] = []
        total_name = ""
        closed: tuple[str, float, int] | None = None
        firsts = [i for i in indexes if c in dict(split_rows[i][1])]
        # (`Nordamerika` alone over the first figures holds no number, so it closes the header.)
        over = split_rows[firsts[0] - 1] if firsts and firsts[0] > 0 else lone if firsts else None
        for i in indexes:
            cell = dict(split_rows[i][1]).get(c)
            if cell is None:
                continue
            name, role = row_label(i)
            closes = role == "total" or role in LEARNS_FROM or _total_named(name, spaced)
            if closed is None and closes and len(members) >= 2:
                closed = (name, cell, len(members))
            if role == "total" or _total_named(name, spaced):
                total = cell
                total_name = name
            elif role == "adjustment":
                adjustments.append((member_name(name, spaced), cell))
            elif role is not None or not _member_text(name, spaced):
                continue
            else:
                members.append((_member_text(name, spaced), cell))
        return Line(label=label, members=_merged(members), total=total,
                    adjustment=_adjustment(adjustments), periods=_side_by_side(members),
                    adjustments=_merged(adjustments), column=c if stacked else None,
                    stated=members, total_name=total_name, closed=closed,
                    headed=over is not None and bool(over[0]) and not over[1])  # fmt: skip

    numeric_columns = sorted({c for _, values in split_rows for c, _ in values})
    blocks = None if spaced else _stacked(split_rows, row_names, vocabulary)
    if blocks is not None:
        # A STACKED TABLE IS READ BLOCK BY BLOCK, each closed by the row naming its metric.
        by_row = [
            down(c, members, label, dict(split_rows[closer][1]).get(c), stacked=True)
            for c in numeric_columns
            for label, members, closer in blocks
        ]
        return by_column, by_row
    grouped = _grouped(rows[:head], split_rows, row_names, vocabulary)
    across: list[Line] = []
    if grouped is not None:
        # A TABLE GROUPED BY SEGMENT IS READ ACROSS ITS GROUPS: each repeated row is a line whose
        # members are the groups.
        labels, groups = grouped
        by_row = []
        for c in numeric_columns:
            for j, label in enumerate(labels):
                members = [
                    (_member_text(name, spaced), figure)
                    for name, rows_of in groups
                    if (figure := dict(split_rows[rows_of[j]][1]).get(c)) is not None
                ]
                by_row.append(
                    Line(label=label, members=_merged(members), total=None,
                         periods=_side_by_side(members), column=c)
                )  # fmt: skip
        if not spaced:
            return by_column, by_row
        across = by_row
    rows_all = range(len(split_rows))
    by_row = [down(c, rows_all, headers[c] if c < len(headers) else "") for c in numeric_columns]
    return by_column, [*across, *by_row]


def _grouped(
    header: Sequence[Sequence[str]],
    split_rows: Sequence[tuple[list[str], list[tuple[int, float]]]],
    names: Sequence[str],
    vocabulary: NoteVocabulary,
) -> tuple[list[str], list[tuple[str, list[int]]]] | None:
    """A TABLE GROUPED BY SEGMENT, in Japan: the rows repeated under every group, and each group
    (its name, the rows of those labels under it), or None for any other table.

    富士フイルム's reports to FY2020 set each segment as a row with no figure, and under every one
    the same rows: 「外部顧客に対するもの」, 「セグメント間取引」, 「計」. Read as one line per
    column, the three segments' rows were members of one line under names repeated three times,
    and only its regions were read (2026-12-23). The segments are the members and each repeated
    row a line.

    Every figure-less row must name a group (a section label such as 「営業利益：」 names a
    metric, not a segment), there must be two groups or more, and each must open with the first
    group's labels, two or more and in the same order; only the last may carry rows after them
    (セグメント間取引消去, 連結合計), which are none of it. The first group's row holds no figure,
    so it is the header's last row: a label alone in its first cell."""
    groups: list[tuple[str, list[tuple[str, int]]]] = []
    spaced = vocabulary.spaced
    last = [clean(cell) for cell in header[-1]] if header else []
    if last and last[0] and not any(c for c in last[1:] if not spaced or c != last[0]):
        # (H&M's `Nord- och Sydamerika` spans the label columns, so the span repeats it.)
        if _role(last[0], vocabulary) is not None or not _member_text(last[0], spaced):
            return None
        groups.append((member_name(last[0], spaced), []))
    for i, (parts, values) in enumerate(split_rows):
        if not values:
            if not parts:
                continue
            if _role(names[i], vocabulary) is not None or not _member_text(names[i], spaced):
                return None
            groups.append((names[i], []))
        elif groups:
            groups[-1][1].append((member_name(names[i], spaced), i))
    if len(groups) < 2:
        return None
    labels = [label for label, _ in groups[0][1]]
    if len(labels) < 2 or len(set(labels)) < len(labels):
        return None
    for n, (_, rows_of) in enumerate(groups):
        mine = [label for label, _ in rows_of]
        if mine[: len(labels)] != labels or (n < len(groups) - 1 and len(mine) != len(labels)):
            return None
    return labels, [(name, [i for _, i in rows_of]) for name, rows_of in groups]


#: The row closing a block of a stacked table: 「売上高 計」, 「研究開発費 計」 (names are compared
#: without spaces, `member_name`).
_BLOCK_TOTAL = re.compile(r"^(?P<metric>.+?)計$")


def _stacked(
    split_rows: Sequence[tuple[list[str], list[tuple[int, float]]]],
    names: Sequence[str],
    vocabulary: NoteVocabulary,
) -> list[tuple[str, list[int], int]] | None:
    """A TABLE STACKING ITS METRICS, in Japan: the blocks (metric name, member rows, closing row),
    or None for any other table. 富士フイルム sets its four segments down the rows four times,
    each block closed by a row naming the metric (「売上高 計」, 「研究開発費 計」, 「その他費用
    計」, 「営業利益 計」), and its two years across. Read as one line per column, its revenue
    members were the segments' first figures beside 「売上高計」 and 「研究開発費計」 as members of
    their own, and nothing added up (2026-12-23).

    A table is stacked only when it holds two such closing rows over the SAME members, so a table
    of regions closed by 「アジア計」 and 「欧州計」 is not one; rows after the last block are none
    of it (全社費用等, 連結営業利益)."""
    blocks: list[tuple[str, list[int], int]] = []
    start = 0
    for i, (_, values) in enumerate(split_rows):
        found = _BLOCK_TOTAL.match(member_name(names[i])) if values else None
        if found is None or _role(names[i], vocabulary) in STRUCTURAL:
            continue
        members = [
            j for j in range(start, i)
            if split_rows[j][1] and _role(names[j], vocabulary) is None
            and _member_text(names[j], False)
        ]  # fmt: skip
        blocks.append((found.group("metric"), members, i))
        start = i + 1
    if len(blocks) < 2:
        return None
    first = [member_name(names[j]) for j in blocks[0][1]]
    if len(first) < 2 or any(
        sorted(member_name(names[j]) for j in members) != sorted(first) for _, members, _ in blocks
    ):
        return None
    return blocks


def _sections_closed(
    header: Sequence[Sequence[str]],
    split_rows: Sequence[tuple[list[str], list[tuple[int, float]]]],
    names: list[str],
    vocabulary: NoteVocabulary,
) -> list[str]:
    """A SUBTOTAL CLOSES THE SECTION ABOVE IT, in Japan. E02213 states its external revenue as
    「小 計」 under a section label 「外部顧客に対する売上高」 carrying no figure, with its contract
    and other revenue between them; E01545 sets its products there. A subtotal has no metric of
    its own, so the line was never read and both business tables placed no revenue (the
    tagged-split check's disputes, 2026-12-19). A row labelled only as a subtotal takes the label
    of the figure-less row nearest above it when that row names a metric; a figure-less row naming
    none (「その他の項目」) closes the section."""
    section: str | None = None
    for row in header:
        first = clean(row[0]) if row else ""
        if first:
            role = _role(first, vocabulary)
            section = first if role is not None and role not in STRUCTURAL else None
    out = list(names)
    for i, (parts, values) in enumerate(split_rows):
        if not values:
            if parts:
                role = _role(names[i], vocabulary)
                section = names[i] if role is not None and role not in STRUCTURAL else None
            continue
        if section is not None and parts and _role(names[i], vocabulary) == "subtotal":
            out[i] = section
    return out


def _continued(
    rows: list[tuple[list[str], list[tuple[int, float]]]],
) -> list[tuple[list[str], list[tuple[int, float]]]]:
    """Rows whose label carries on below them, joined: a row holding only text that opens in
    lower case continues the label above it, and is no row of its own."""
    out: list[tuple[list[str], list[tuple[int, float]]]] = []
    for parts, values in rows:
        if (out and out[-1][0] and not values and len(parts) == 1
                and _CONTINUED.match(parts[0].strip())):  # fmt: skip
            prior, prior_values = out[-1]
            out[-1] = ([*prior[:-1], f"{prior[-1]} {parts[0]}"], prior_values)
            continue
        out.append((parts, values))
    return out


def _names(labels: Sequence[Sequence[str]], spaced: bool = False) -> list[str]:
    """Each label's name: its deepest part, or its whole path where the deepest part repeats under
    another parent. Asahi Diamond sets 「その他」 under アジア・オセアニア and again on its own, and
    the two are different regions."""
    deepest = [parts[-1] if parts else "" for parts in labels]
    paths: dict[str, set[tuple[str, ...]]] = {}
    for parts, name in zip(labels, deepest, strict=True):
        paths.setdefault(member_name(name, spaced), set()).add(tuple(parts))

    def distinct(name: str) -> bool:
        # A EUROPEAN NAME IS TOLD APART BY ITS GROUP only when every column of that name sits
        # under one: Pharming's caption `Amounts in US$ '000` spans its first product column and
        # not its second, and read as a group it named one `RUCONEST®` twice.
        found = paths[member_name(name, spaced)]
        return len(found) > 1 and (not spaced or all(len(p) > 1 for p in found))

    return [
        ("".join(parts) if not spaced else " ".join(parts))
        if distinct(name) and len(parts) > 1
        else name
        for parts, name in zip(labels, deepest, strict=True)
    ]


def _side_by_side(members: list[tuple[str, float]]) -> bool:
    """A member named twice with two different figures: two periods' blocks in one line. A span
    repeats a name with the same figure, which is one member."""
    seen: dict[str, float] = {}
    for name, value in members:
        if name in seen and seen[name] != value:
            return True
        seen.setdefault(name, value)
    return False


def _adjustment(adjustments: list[tuple[str, float]]) -> float:
    """A line's adjustments, one figure per name as its members are (`_merged`). AFRY prints two
    years under each column group, so `Koncern gemensamt` comes twice: added up, the two years made
    one figure, and the 2023 segments' operating income matched a 2022 tag through it."""
    return sum(v for _, v in _merged(adjustments))


def _merged(members: list[tuple[str, float]]) -> list[tuple[str, float]]:
    """A member repeated by a span (the same name under two expanded columns) is one member."""
    out: dict[str, float] = {}
    for name, value in members:
        if name not in out:
            out[name] = value
    return list(out.items())


def _close(a: float, b: float, slack: float) -> bool:
    """Equal to the table's own precision, and never further than 0.05%.

    A FIGURE IS TRUNCATED BELOW THE TABLE'S UNIT (百万円未満切捨て), so a sum of n cells may miss
    the tagged figure by up to n units: `slack` is that many units, in yen. A percentage alone
    grows with the company: 0.05% of Tokio Marine's figures is ¥540 m, and its members (a 連結合計
    column among them) landed ¥246 m from an unrelated operating cash-flow subtotal and were read
    as its split (measured 2026-11-27). Units alone are no bound for a sum of a few units."""
    return abs(a - b) <= max(1.0, min(slack, abs(b) * 0.0005))


#: The label roles a line's tag may overrule (`_concept_decides`), and the metrics it may give.
_OVERRULED = frozenset({"revenue", "total_income", "operating_income"})
_DECIDED_BY_CONCEPT = frozenset({"revenue", "total_income"})


def _concept_decides(
    labelled: str | None, summed: Sequence[Anchor], vocabulary: NoteVocabulary
) -> str | None:
    """The metric the line's own tag names, where it overrules the label: None otherwise.

    A LABEL IS AMBIGUOUS ACROSS INDUSTRIES, THE TAG IS NOT. `Summa intäkter` is EQT's revenue and
    Handelsbanken's total income; `Operating income` is ABN AMRO's total income and an industrial's
    operating profit. The line whose figures add up to the filing's tagged `Revenue` is revenue,
    and the one adding up to `RevenueAndOperatingIncome` is the bank's total income, whatever the
    label says (measured over every held ESEF report, 2026-12-20: five revenue splits read as total
    income by label alone, EQT's among them). An operating profit tag gives no metric here, so an
    industrial's `Operating income` stays operating income."""
    if not vocabulary.concept_decides or labelled not in _OVERRULED or not summed:
        return None
    by_concept = _metric("", summed, vocabulary)
    if by_concept in _DECIDED_BY_CONCEPT and by_concept != labelled:
        return by_concept
    return None


def _metric(label: str, anchors: Sequence[Anchor], vocabulary: NoteVocabulary) -> str | None:
    """The line's metric: its label first, then the matched anchors' concept names."""
    role = _role(label, vocabulary)
    if role is not None:
        return None if role in STRUCTURAL else role
    for metric, pattern in vocabulary.concepts:
        if any(re.search(pattern, a.local_name) for a in anchors):
            return metric
    return None


#: A year alone on a row, with the note it may refer to: `2024 (1)`.
_ROW_YEAR = re.compile(r"^((?:19|20)\d\d)(?:\s*\(\d\))?$")
_ONE_YEAR = re.compile(r"(?<!\d)((?:19|20)\d\d)(?!\d)")
#: A financial year over two calendar ones, `2025/26` or `2025/2026`.
_SPLIT_YEAR = re.compile(r"(?<!\d)20(\d\d)\s?[/\u2013-]\s?(?:20)?(\d\d)(?![\d/.-])")


def _years_named(text: str) -> set[int]:
    """The years a text names, a financial year over two calendar ones by the year it ends in:
    Clas Ohlson's `2025/26` was filed under 2025, the year before."""

    def ends(m: re.Match[str]) -> str:
        return f"20{m[2]}" if int(m[2]) == int(m[1]) + 1 else m[0]

    return {int(y) for y in _ONE_YEAR.findall(_SPLIT_YEAR.sub(ends, text))}


def _years_down(table: Table) -> list[Table]:
    """A table that prints a year over each run of rows (BBVA: `2025`, its margins, `2024 (1)`, the
    same margins again), as one table per year; else the table as it is."""
    runs: list[tuple[int, int]] = []
    for r, row in enumerate(table.rows):
        cells = {c.strip() for c in row if c.strip()}
        if len(cells) == 1 and (m := _ROW_YEAR.match(next(iter(cells)))):
            runs.append((r, int(m.group(1))))
    if len(runs) < 2 or len({y for _, y in runs}) < len(runs):
        return [table]
    # A YEAR MAY PRINT ITS OWN NAMES OVER IT: Sparebanken Vest's 2024 columns hold a `Treasury` its
    # 2025 ones do not, and under the first header every figure after it stood one name off.
    starts = [0]
    for r, _ in runs[1:]:
        top = r
        while top > starts[-1] and not _is_number_row(table.rows[top - 1]):
            top -= 1
        names = any(sum(bool(c.strip()) for c in row[1:]) > 1 for row in table.rows[top:r])
        starts.append(top if names else r)
    out = []
    header = table.rows[: runs[0][0]]
    for (r, year), start, end in zip(runs, starts, [*starts[1:], len(table.rows)], strict=True):
        header = table.rows[start:r] if start < r and start else header
        rows = [*header, *table.rows[r + 1 : end]]
        out.append(Table(rows=rows, before=table.before, year=year))
    return out


def _under_its_year(table: Table) -> Table | None:
    """The table without the year that stands alone in its first row, over one of its columns, or
    None: Norbit's `2022` over its third segment made that segment a year."""
    rows = table.rows
    while rows and not any(c.strip() for c in rows[0]):
        rows = rows[1:]  # YIT's first row is empty, and `2025` stands in its second.
    cells = {c.strip() for c in rows[0] if c.strip()} if rows else set()
    m = _ROW_YEAR.match(next(iter(cells))) if len(cells) == 1 else None
    if m is None:
        return None
    return Table(rows=rows[1:], before=table.before, year=int(m.group(1)))


def _total_last(table: Table, vocabulary: NoteVocabulary) -> Table | None:
    """The table with a revenue row that stands OVER its parts set under them, and only those rows,
    or None: Clas Ohlson prints `Nettoomsättning`, its four markets, then its two channels. Two
    parts or more, coming to the row in every column that holds one, and in two columns at least."""
    head = 0
    while head < len(table.rows) and _is_header_row(table.rows[head], True):
        head += 1
    rows = table.rows[head:]
    if not head:
        return None

    def figures(row: Sequence[str]) -> list[float | None]:
        return [number(c) for c in row[1:]]

    for at, row in enumerate(rows):
        whole = figures(row)
        named = _own_role(row[0], vocabulary) in LEARNS_FROM or _says(row[0]) is not None
        if not named or sum(bool(v) for v in whole) < 2:
            continue
        decimals = [len(m.group(1)) for c in row[1:] if (m := _DECIMAL_TAIL.search(c)) is not None]
        unit = 10.0 ** -max(decimals, default=0)
        sums = [0.0] * len(whole)
        for n, part in enumerate(rows[at + 1 : at + 16], start=1):
            values = figures(part)
            if not part[0].strip() or [v is None for v in values] != [v is None for v in whole]:
                break
            sums = [s + (v or 0.0) for s, v in zip(sums, values, strict=True)]
            if n > 1 and all(
                v is None or abs(s - v) <= unit * (n + 1) / 2 + 1e-9
                for s, v in zip(sums, whole, strict=True)
            ):
                # (Named plainly: Thule's `Nettoomsättning från externa kunder` is no total's name.)
                last = [_OWN_LABELS[_says(row[0]) or "revenue"], *row[1:]]
                return Table(
                    rows=[*table.rows[:head], *rows[at + 1 : at + n + 1], last],
                    before=table.before,
                    year=table.year,
                )
    return None


#: The unit a European table states in words or with a currency.
_MILLIONS = re.compile(
    r"(?i)\b(millions?|millones|milioni|miljoner|millioner|miljoonaa?|milj|mio|mln|mkr|mnkr|msek"
    r"|mnok|mdkk|meur|(eur|dkk|sek|nok|gbp|usd|chf)\s?m(ill?)?|milhões|millj(ónir|ónum)?"
    r"|millió|mft)\b|[€£$]\s?m\b|\bm\s?[€£$]"
)
_THOUSANDS = re.compile(
    r"(?i)\b(thousands?|milliers|miles de|migliaia|tusental|tusinder|tuhatta|teur|tsek|ksek|tkr"
    r"|tnok|tdkk|milhares|tsd|þús(undum|und)?|ezer)\b|[€£$]\s?k\b|\bk\s?[€£$]"
    r"|[€£$]?\s?['\u2019]?000s?\b(?![.,]\d)"
)
_BILLIONS = re.compile(r"(?i)\b(billions?|milliards|miliardi|miljarder|milliarder|mrd|bn)\b")


#: Words over a column that only lead to its date: IG Group's `Year ended` over `31 May 2024`.
_DATE_FOLLOWS = re.compile(
    r"(?i)^(for )?(the )?(full |financial )?(year|period|(\d\d|twelve) (weeks|months))"
    r"( to| end\w+)?$"
)


def _dated(table: Table) -> Table:
    """The table without a row of its header that says `Year ended`, or a unit, over every column:
    each was taken for the columns' name, and the year under or over it was lost. The unit goes to
    the corner."""
    rows, copies, unit = list(table.rows), list(table.copies or ()), ""
    for r in range(min(len(rows), 5) - 1, -1, -1):
        cells = {c.strip() for c in rows[r][1:] if c.strip()}
        units = len(cells) == 1 and bool(_UNIT_CELL.match(next(iter(cells))))
        if not cells or not (units or all(_DATE_FOLLOWS.match(c) for c in cells)):
            continue
        if _is_number_row(rows[r]) or rows[r][0].strip():
            continue
        unit = next(iter(cells)) if units else unit
        del rows[r]
        if copies:
            del copies[r]
    if len(rows) == len(table.rows) or not rows:
        return table
    rows[0] = [f"{rows[0][0]} {unit}".strip(), *rows[0][1:]]
    return replace(table, rows=rows, copies=copies or None)


def _halves(table: Table) -> list[Table]:
    """A table that sets one year's columns beside another's under the same names, as one table a
    year, or none: Jyske Bank's three businesses and its total under `2024`, then under `2023`."""
    head = 0
    while head < len(table.rows) and _is_header_row(table.rows[head], True):
        head += 1
    width = len(table.rows[0]) if table.rows else 0
    half, odd = divmod(width - 1, 2)
    if not head or odd or half < 3:
        return []
    left, right = range(1, half + 1), range(half + 1, width)

    def years(columns: Sequence[int]) -> set[int]:
        return _years_named(" ".join(row[c] for row in table.rows[:head] for c in columns))

    def named(columns: Sequence[int]) -> list[str]:
        return [
            " ".join(row[c].strip() for row in table.rows[:head] if not _years_named(row[c]))
            for c in columns
        ]

    first, second = years(left), years(right)
    if len(first) != 1 or len(second) != 1 or first == second or named(left) != named(right):
        return []
    return [
        Table(rows=[[row[0], *(row[c] for c in columns)] for row in table.rows],
              before=table.before, year=year)
        for columns, (year,) in ((left, first), (right, second))
    ]  # fmt: skip


def _top_summed(
    table: Table, anchors: Sequence[Anchor], vocabulary: NoteVocabulary, scale: float | None
) -> Table | None:
    """The table with its first rows as one, where they come to the revenue the filing tags and no
    row states it, or None. Norway's savings banks print net interest, net fees and net trading for
    each division and go straight on to the costs: SpareBank 1 Nord-Norge's 4,030, 1,459 and 971 are
    the 6,460 m it tags."""
    scale = _stated_scale(table) or scale
    head = 0
    while head < len(table.rows) and _is_header_row(table.rows[head], True):
        head += 1
    if scale is None or not head:
        return None
    tagged = {
        a.value / scale for a in anchors
        if a.start and a.end and a.value >= 1000 * scale and 330 <= _days(a.start, a.end) <= 380
        and _metric("", [a], vocabulary) in LEARNS_FROM
    }  # fmt: skip
    sums = [0.0] * (len(table.rows[0]) - 1)
    held = 0
    for row in table.rows[head : head + 8]:
        values = [number(c) for c in row[1:]]
        if sum(v is not None for v in values) < 3:
            if held:
                return None
            continue
        sums = [s + (v or 0.0) for s, v in zip(sums, values, strict=True)]
        held += 1
        if held > 1 and any(abs(s - t) <= 1 for s in sums for t in tagged):
            cells = [f"{s:.3f}".rstrip("0").rstrip(".") for s in sums]
            return Table(
                rows=[*table.rows[:head], [_OWN_LABELS["total_income"], *cells]],
                before=table.before,
                year=table.year,
            )
    return None


def _stated_scale(table: Table) -> float | None:
    """The unit the table itself states, in its first rows or else in the line just above it."""
    head = " ".join(dict.fromkeys(c for row in table.rows[:4] for c in row if number(c) is None))
    for text in (head, *reversed(table.before[-2:])):
        units = [
            u for u, words in ((1e6, _MILLIONS), (1e3, _THOUSANDS), (1e9, _BILLIONS))
            if words.search(text)
        ]  # fmt: skip
        if units:
            return units[0] if len(units) == 1 else None
    return None


def _own_year(table: Table) -> int | None:
    """The one year a table states: its own, its header's (`Year ended 31 December 2025` stands over
    the names in Lloyds'), or the nearest line's above it that names exactly one."""
    if table.year:
        return table.year
    head = 0
    while head < len(table.rows) and _is_header_row(table.rows[head], True):
        head += 1
    header = " ".join(c for row in table.rows[:head] for c in row)
    above = [t for t in table.before[-6:] if len(t) <= 120]
    for text in (header, *reversed(above)):
        years = _years_named(text)
        if years:
            return years.pop() if len(years) == 1 else None
    return None


#: What a total row's name or a table's heading says its figures are, in the languages the
#: reports are written in. Not a label's pattern: the words stand inside a phrase (`Les ventes
#: nettes se ventilent comme suit`, `Total des revenus nets`).
_SAYS_REVENUE = re.compile(
    r"(?i)\b(revenues?|net sales|turnover|chiffres? d.affaires|ventes nettes|revenus nets|ricavi"
    r"|umsatzerlöse|nettoomsättning(en)?|omsættning(en)?|nettoomsætning(en)?|omsætning(en)?"
    r"|segmentinntekter|segmentintäkter|rörelseintäkter|driftsinntekter|driftsindtægter"
    r"|liikevaihto|cifra de negocios|importe neto|ventas|netto-omzet|omzet"
    r"|gross rental income|gross property income|loyers bruts"
    r"|umsatz|umsätze|außenumsatz|volume de negócios|vendas|πωλήσε\w+|κύκλος εργασιών"
    r"|\w*árbevétel\w*)\b"
)
_SAYS_INCOME = re.compile(
    r"(?i)\b(produit net bancaire|total income|gross income|margen bruto|summa intäkter"
    r"|sum inntekter|margine (d.\s?)?intermediazione"
    r"|betriebserträge|operative erträge|produto bancário)\b"
)
#: A heading naming any of these is about something else, or about more than one figure.
_SAYS_OTHER = re.compile(
    r"(?i)\b(ebitda?r?|profits?|results?|résultats?|risultat[oi]|resultados?|assets?|actifs?"
    r"|attività|activos?|liabilities|costs?|expenses?|charges|excédent|capex|investments?"
    r"|investissements|tillgångar|resultat(et)?|costi|employees|effectifs?"
    r"|impairments?|depreciation|amortisation|amortissements?|ammortament[oi]"
    r"|\w*ergebnis\w*|\w*vermögen\w*|\w*schulden|\w*abschreibung\w*|\w*investitionen"
    r"|\w*aufwendungen|mitarbeiter\w*|ativos?|passivos?|custos?|amortizaç\w+"
    r"|κέρδη|ζημι\w+|αποτελέσμα\w+|αποτελεσμάτων|ενεργητικ\w+|υποχρεώσ\w+|έξοδα|αποσβέσ\w+"
    r"|\w*eredmény\w*|\w*eszköz\w*|\w*kötelezettség\w*|\w*költség\w*|\w*ráfordítás\w*"
    r"|értékcsökkenés\w*)\b"
)
#: Labels of the lines a table adds up itself, read in the last pass alone (`_own_lines`). As
#: labels of every pass they displaced better splits: KBC, AXA and Saga state their insurance
#: revenue beside their whole income, and the smaller line was read first (the gate, 2026-12-24).
_OWN_REVENUE = re.compile(
    r"(?i)^(cifra de ventas|ingresos (a|de) clientes externos|ingresos de explotación|ricavi totali"
    r"|ingresos (de las actividades )?ordinari[oa]s( procedentes de clientes)?"
    r"|clientes( externos)?|hyresintäkter|leieinntekter|bruttohuurinkomsten|vuokratuotot"
    r"|((total )?gross )?rental income( \(.*\))?|(total des )?loyers( bruts)?"
    r"|(total )?revenus locatifs bruts|ingresos por (rentas|alquileres)"
    r"|produits des activités (ordinaires|opérationnelles)"
    r"|ricavi e proventi|ricavi settore|(external gross|net) revenue"
    r"|net external revenue from ordinary activities"
    r"|(adjusted (\w )?)?revenue from external customers"
    r"|(adjusted )?net operating revenue|insurance (service )?revenue(, net)?( \(.*\))?"
    r"|ricavi assicurativi( derivanti .*)?|försäkringsintäkter|forsikringsinntekter"
    r"|(forsikringsomsætning|omsætning fra forsikring\w*)|(produits|revenus) .*d.assurance"
    r"|ingresos .*(servicio de|contratos de) seguros?|vakuutus(palvelu)?tuotot"
    r"|opbrengsten uit verzekering\w*|versicherungstechnische erträge)"
    r"(\s*\(?\d\)?|\*+)?$"
)
_OWN_INCOME = re.compile(
    r"(?i)^(margine d.\s?intermediazione|proventi operativi|external income"
    r"|(total )?underlying income(,? net.*)?|reported operating income|indtjening i alt"
    r"|basisindtægter|margine della gestione finanziaria( e [\w ]+)?)"
    r"(\s*\(?\d\)?|\*+)?$"
)


_INSURANCE = re.compile(r"(?i)insurance|assicura|försäkring|forsikring|assurance|seguro|vakuutus")

#: What a landlord's or an insurer's statements call their top line, where no revenue is tagged that
#: a table comes to: Wallenstam's and Colonial's rents, Meliá's income before finance; and most of a
#: revenue, tagged by what was sold (Scatec's electricity, Clas Ohlson's goods).
_RENTS = re.compile(
    r"^(RentalIncome(FromInvestmentProperty)?|RevenuesNotIncludingFinancialIncome"
    r"|RevenueFrom(SaleOf|RenderingOf)\w+)$"
)
_PREMIUMS = re.compile(r"^(InsuranceRevenue|RevenueFromInsuranceContractsIssued\w*)$")


def _stands_in(anchors: Sequence[Anchor], revenues: Sequence[Anchor], bank: bool) -> list[Anchor]:
    """The tags that stand for a company's revenue: rents of the size of the revenue it tags, or
    with none tagged; and insurance revenue only with none tagged, and never a bank's."""
    out: list[Anchor] = []
    for a in anchors:
        if not (a.start and a.end and a.value > 0 and 330 <= _days(a.start, a.end) <= 380):
            continue
        largest = max((r.value for r in revenues if r.end == a.end), default=0.0)
        if (_RENTS.match(a.local_name) and 2 * a.value > largest) or (
            _PREMIUMS.match(a.local_name) and not largest and not bank
        ):
            out.append(a)
    return out


def _own_role(label: str, vocabulary: NoteVocabulary) -> str | None:
    """A label's role in the last pass: the vocabulary's, else one of the labels above."""
    role = _role(label, vocabulary)
    if role is not None:
        return role
    # Generali numbers its lines: `1 Ricavi assicurativi derivanti dai contratti … emessi`.
    name = re.sub(r"^\d{1,2}(\.\d{1,2})*\s+(?=\D)", "", member_name(label, True))
    name = re.sub(r"\s*\([+-]\)$", "", name)  # Mapfre signs its lines: `INGRESOS … (+)`.
    return (
        "revenue" if _OWN_REVENUE.match(name)
        else "total_income" if _OWN_INCOME.match(name)
        else None
    )  # fmt: skip


#: The label under which a line named by its total or its heading is read.
_OWN_LABELS = {"revenue": "Revenue", "total_income": "Total income"}


def _says(text: str) -> str | None:
    if _SAYS_OTHER.search(text):
        return None
    income = _SAYS_INCOME.search(text)
    return "total_income" if income else "revenue" if _SAYS_REVENUE.search(text) else None


#: A sum that says it is one, wherever its name does: `Africa total`, `Reporting segments' total of
#: insurance revenue`.
_SAYS_TOTAL = re.compile(r"(?i)\b(sub)?(total\w*|summa|yhteensä|samlet|insgesamt|gesamt)\b")


def _folded(
    rows: list[tuple[str, float]],
    scale: float,
    below: bool,
    named: bool = False,
    least: int = 2,
) -> list[tuple[str, float]]:
    """The rows with every subtotal's parts folded into it: the run of two or more rows straight
    `below` it (BNP's `Global Markets` and its sisters under `Corporate & Institutional Banking`)
    or straight above (Accor's three activities over `Premium, Mid. & Eco.`), innermost first.
    `named`: only into a sum that says it is one. `least`: the fewest parts a whole may have."""
    rows = list(rows)
    again = True
    while again:
        again = False
        for i in reversed(range(len(rows))) if below else range(len(rows)):
            whole = rows[i][1]
            if whole <= 0 or (named and not _SAYS_TOTAL.search(rows[i][0])):
                continue
            summed, parts = 0.0, 0
            for k in range(i + 1, len(rows)) if below else range(i - 1, -1, -1):
                summed += rows[k][1]
                parts += bool(rows[k][1])
                if parts >= least and _close(summed * scale, whole * scale, scale * (parts + 1)):
                    rows = rows[: i + 1] + rows[k + 1 :] if below else rows[:k] + rows[i:]
                    again = True
                    break
            if again:
                break
    return rows


def _rounding(members: Sequence[tuple[str, float]], whole: float) -> float:
    """How far rounding alone may set a printed total from its printed parts: three standard
    deviations of one error a part, in the last decimal the figures print, and 1% at most.

    A SMALL COMPANY'S SPLIT MISSES ITS TOTAL BY ONE UNIT, and one of 500 is four times the 0.05% a
    line may be from a figure tagged elsewhere (`_close`). Here the total closes the very parts."""
    figures = [whole, *(v for _, v in members)]
    decimals = next((d for d in range(3) if all(abs(v - round(v, d)) < 1e-6 for v in figures)), 3)
    allowed = max(1.0, 3 * math.sqrt(len(members) / 12)) * 10.0**-decimals
    return min(allowed + 1e-6, abs(whole) / 100)


def _whole_of(line: Line, scale: float) -> tuple[list[tuple[str, float]], float, str] | None:
    """The members a line's own printed total is made of, that total, and the total's name.

    The total is the first row closing the members above it, the line's total column or row, or a
    first or last column under the group's own name (`Grupo BBVA`, then its five businesses; DNB's
    four, then `DNB-konsernet`). TO THE UNIT, for nothing else in the filing checks this figure but
    its size. Rows nested under subtotals are folded into them, whichever way the table sets them.
    """
    rows = line.stated
    offered: list[tuple[list[tuple[str, float]], float, str]] = []
    if line.closed is not None:
        name, value, n = line.closed
        offered.append((rows[:n], value, name))
    if line.total is not None:
        offered.append((rows, line.total, line.total_name))
    elif len(rows) >= 3:
        offered += [(rows[1:], rows[0][1], ""), (rows[:-1], rows[-1][1], "")]
    # Sampo closes its four segments with `Reporting segments' total of insurance revenue, net`,
    # and goes on to the group's gross figure.
    offered += [
        (rows[:i], v, m) for i, (m, v) in enumerate(rows) if i > 1 and _SAYS_TOTAL.search(m)
    ]
    if line.subtotal is not None:
        name, value, n = line.subtotal
        offered.append((rows[:n], value, name))
    for parts, whole, name in offered:
        if whole <= 0 or (not name and whole < max(v for _, v in parts)):
            continue
        # A SUM UNDER ITS PARTS CARRIES ITS OWN NAME, unless the group's name stands over them:
        # Epiroc sets `Nordamerika` alone above its three countries and their sum, 17,795, on the
        # next region's line, so every sum bears the next region's name. There a sum is read only
        # where it says it is one (Mondi's `Africa`, two countries, `Africa total`).
        readings = [
            parts,
            _folded(parts, scale, True),
            _folded(parts, scale, False, named=line.headed),
            # A business with one country under it: CaixaBank's `BPI`, then `Portugal/España`.
            _folded(parts, scale, True, least=1),
        ]
        for members in readings:
            if len({m for m, _ in members}) < len(members):
                continue
            if sum(1 for _, v in members if v) < 2:
                continue
            summed = (sum(v for _, v in members) + line.adjustment) * scale
            near = _close(summed, whole * scale, scale * (len(members) + 1))
            if near or abs(summed - whole * scale) <= _rounding(members, whole) * scale:
                return members, whole, name
    return None


#: A member that is a line of an income statement, not a part of the company: the interest, fees
#: and trading income a bank's revenue is made of, down the rows of its own table.
_INCOME_LINE = re.compile(
    r"(?i)\b(interest|fees?|commissions?|trading|gains?|premiums?|dividends?|intérêts?|intereses"
    r"|interesse netto"
    r"|comisiones|interessi|commissioni|dividendi|räntenetto|provisionsnetto|provisioner"
    r"|nettoresultat|rente(netto|inntekter)?|renteinntekter|gebyr\w*|provisjon\w*|margen|margine"
    r"|sales? of goods|(rendering|provision) of services|ventes de biens|prestations? de services?"
    r"|(lease|rental|net) income|other (operating )?(revenues?|income)|service costs"
    r"|altri ricavi|ricavi (per|delle) vendite"
    # German, Portuguese, Greek, Hungarian: Eurobank's 2024 table lost its column names, and nine
    # rows of its income statement came within 1 m of its revenue (2026-12-29).
    r"|zins\w*|provisions\w*|\w*aufw[aä]nd\w*|\w*aufwendungen|\w*ergebnis\w*|sonstige erträge"
    r"|juros|comissões|margem financeira|custos?|resultados?|imparidade"
    r"|τόκ\w+|προμήθει\w+|έξοδα|κέρδη|ζημι\w+|(λοιπά |συνολικά )?(καθαρά )?έσοδα$"
    r"|\w*kamat\w*|jutalék\w*|díjbevétel\w*|\w*ráfordítás\w*|\w*eredmény\w*|\w*költség\w*)(\b|$)"
)


#: A member that carries a figure over from one basis to another, or splits it by what is kept, to
#: whom it is sold or when it falls due, and is no part of the company: `Données des activités` and
#: `Ajustements IFRS 11`, `Continued` and `Discontinued`, `Reporting segments` and `Parent company`,
#: `De terceros` and `De otros segmentos`, `Within five years` and `After five years`.
_BRIDGE = re.compile(
    r"(?i)\b(ifrs|ajustements?|adjust(ed|ments?|ing items)|retraitements?|justering(ar)?"
    r"|reconcil\w*"
    r"|(dis)?continu(ed|ing)|(core|reported) results|(non-)?recurring"
    r"|(reporting|reportable) segments?"
    r"|parent company|moderselskabet?|inter-?se[cg]\w*|intra-?group|extern\w*|terceros"
    r"|otros segmentos|third part\w*|excluding|included in|hedging|subsidiaries|years?"
    # Land Securities' and British Land's two columns, and when revenue is recognised.
    r"|underlying|epra earnings|and other items|(point in|over) time"
    r"|non-controlling|variazion[ei]|variations?|förändring(ar)?)\b"
    # WHEN REVENUE IS RECOGNISED, in the other languages, where that is the whole name: Elekta's
    # `Utrustning Vid viss tidpunkt` is equipment. YIT's (2022) and Moonpig's (2025) are nothing
    # else.
    r"|^(över tid|vid (en )?(viss |given |bestämd )?tidpunkt|over tid|på (et )?(gitt |bestemt )?"
    r"tidspunkt|ajan kuluessa|yhtenä ajankohtana|au fil du temps|à un moment (donné|précis)"
    r"|zeit(punkt|raum)\w*|nel (corso del )?tempo|in un (determinato |dato )?momento"
    r"|a lo largo del tiempo|en un momento (dado|determinado|concreto)|op een (bepaald )?moment"
    r"|gedurende een periode)\b"
    # A day or a note's number: `31 dicembre`, `2.2a`.
    r"|^(3[01] \w+|\d+(\.\d+)*[a-z]?)$"
)
#: A line of a result, not a part of a company: SATS (FY2022) heads its countries in one run of
#: text, and Finland's income statement was served as its segments.
_RESULT_LINE = re.compile(
    r"(?i)\b(ebitd?a|ebit|operating (profit|loss|result)|(profit|loss)(/loss)? (for|before|after)"
    r"|income tax|net financial|rörelseresultat|driftsresultat|liikevoitto"
    r"|resultat (för|før|efter|etter|före|av)|résultat (opérationnel|net|avant)"
    r"|risultato (operativo|netto|ante)|resultado (de explotación|neto|antes|bruto))"
)
_FLOWS = frozenset({"revenue", "total_income", "operating_income"})
#: Letters of a font that maps to no text: Gamma (2025) sets one line of its products in them.
_PRIVATE_USE = "\ue000-\uf8ff"
#: Or a sentence, or a list, of the text set beside the table: Klépierre's `Scandinavie (…) ; Ibérie
#: (…) ;` ran into `France`. Or one that begins with the end of its neighbour's: Balfour Beatty's
#: `Kingdom Rest of`.
_NOT_TEXT = re.compile(f"[{_PRIVATE_USE}]{{3}}|\u2022| ; |[;&]$|^Kingdom (?!of )|\\bRest of$")
#: What one contract or one year's figure is made of, no part of a company: how long a lease still
#: runs (Xior), what insurance revenue is recognised for (Ageas's accounts under IFRS 17), a rent
#: and its discounts.
_NOT_A_PART = re.compile(
    r"(?i)^(within|less than|more than|later than|between|after|over|up to|binnen|tussen|meer dan"
    r"|(à )?moins (de|d.un)|plus de|entre|entro|oltre|tra|hasta|más de|inom|mellan|senare än|innen"
    r"|mellom|mer enn|inden(for)?|mellem|mere end|alle|yli|bis|zwischen|über)\b.*\b"
    r"(years?|jaar|ans?|anni|anno|años?|år|vuo\w+|jahre?n?)\b"
    r"|^(added value|raw materials\b.*)$"
    # A balance rolled forward (Bridgepoint), a figure and what was added to it (BT, Eramet, Poste).
    r"|^(opening|closing) balance|^ingående balans|specific items|^fy( \d+)?$|^changes?$"
    r"|^variazion[ei]$|affaires aju|^adjusted revenue"
    r"|contractual service margin|risk adjustment|retrospective approach|date of transition"
    r"|insurance (acquisition|service expenses)|expected incurred|experience adjustment"
    r"|marge sur services|ajustement au titre du risque|servicemarge|risikoanpassung"
    r"|margine sui servizi|aggiustamento per il rischio|margen de servicio|ajuste de riesgo"
)
#: What a landlord's rents are called as a line of their own, and what stands beside them that is no
#: other business: its other income, its tenants' charges and discounts.
_A_RENT = re.compile(
    r"(?i)^(gross rents?|loyers( bruts)?|huur|bruttohuur|canoni|rentas"
    r"|hyresintäkter\b.*|kontrakterade intäkter)$"
)
_BESIDE_A_RENT = re.compile(
    r"(?i)^(övriga|autres|overige|other|service)\b.*(intäkter|revenus|opbrengsten|income|revenues?)"
    r"|intäkter$|locatifs$|korting|vergoeding|discount"
)


def _are_pieces(names: Sequence[str]) -> bool:
    """Whether the names are mostly what one figure is made of, or a landlord's rents beside
    nothing but its other income (Corem, Gecina). Fabege's rents beside the homes it sells are two
    businesses."""
    if 2 * sum(bool(_NOT_A_PART.search(n)) for n in names) >= max(len(names), 1):
        return True
    rents = [bool(_A_RENT.search(n)) for n in names]
    return any(rents) and all(
        rent or _BESIDE_A_RENT.search(n) for n, rent in zip(names, rents, strict=True)
    )


def income_lines(facts: Sequence[SegmentFact], prefix: str) -> int:
    """How many of the members are named like lines of an income statement."""
    return sum(bool(_INCOME_LINE.search(f.member_code.removeprefix(prefix))) for f in facts)


def _no_split(members: Sequence[tuple[str, float]]) -> bool:
    """Whether the members with a figure are not parts of a company: mostly lines of an income
    statement, fewer than two of them neither that nor a side of a bridge, a figure and what is
    taken off it, or a name nobody can read."""
    held = [(name, value) for name, value in members if value]
    income = [bool(_INCOME_LINE.search(name)) for name, _ in held]
    parts = sum(
        not line and not _BRIDGE.search(name) for (name, _), line in zip(held, income, strict=True)
    )
    taken_off = len(held) == 2 and min(value for _, value in held) < 0
    unreadable = any(_NOT_TEXT.search(name) for name, _ in held)
    return (
        2 * sum(income) >= len(held)
        or _are_pieces([name for name, _ in held])
        or parts < 2
        or taken_off
        or unreadable
    )


def _demoted(facts: list[SegmentFact], fewest: int = 1) -> list[SegmentFact]:
    """The facts with any split made ONLY of the sides of a bridge unplaced: Hikma's `Core results`
    and `Reported results` of its smallest division were served as 100% of its revenue. The figures
    are kept. A revenue note's needs `fewest` two that are not: it also sets one figure beside what
    is taken off it. Nor is a split served with a name nobody can read. NOT A SPLIT BY KIND OF
    INCOME, and in Europe only: in Hong Kong a lessor's lines are `Finance lease income` and
    `Advisory fee income`, a developer's `Rental income`, and `The PRC (excluding Hong Kong and
    Taiwan)` is a place (879 reports, 2026-12-25)."""
    groups: dict[tuple[str, str, str, str, str | None], list[SegmentFact]] = {}
    for f in facts:
        if f.partition_id:
            key = (f.axis, f.metric_code, f.period_type, f.period_ending, f.parent_member)
            groups.setdefault(key, []).append(f)
    refused: set[int] = set()
    for group in groups.values():
        names = [f.member_code.split(":", 1)[-1] for f in group if f.value]
        parts = sum(not _BRIDGE.search(n) for n in names)
        results = sum(bool(_RESULT_LINE.search(n)) for n in names)
        # A FLOW IS NOT AT AN INSTANT: KBC's units (FY2022) were held to a balance-sheet figure.
        dated = group[0].period_type == "instant" and group[0].metric_code in _FLOWS
        unread = any(_NOT_TEXT.search(n) for n in names)
        if names and (parts < fewest or results > 1 or dated or unread or _are_pieces(names)):
            refused |= {id(f) for f in group}
    return [
        replace(f, partition_id=0, reconciled_to=None) if id(f) in refused else f for f in facts
    ]


def _details_unplaced(
    facts: list[SegmentFact], placed: Sequence[SegmentFact], unit: float
) -> list[SegmentFact]:
    """The facts, unplaced where a split only DETAILS ONE LINE of a split already placed. Erste
    Group's countries of Central and Eastern Europe add up to that region (5,874 m), not to the
    bank (11,659 m): served as its geography, Czechia was 38% of a bank it is 19% of. The numbers
    tell: the split's own total is one member of a larger one, for the same figure and period."""
    lines = {
        (f.metric_code, f.period_type, f.period_ending): [
            g.value
            for g in placed
            if g.partition_id
            and g.reconciled_to is not None
            and (g.metric_code, g.period_type, g.period_ending)
            == (f.metric_code, f.period_type, f.period_ending)
            and g.reconciled_to - g.value > 2 * unit
        ]
        for f in facts
        if f.partition_id
    }

    def is_detail(f: SegmentFact) -> bool:
        if not f.partition_id or f.reconciled_to is None:
            return False
        total = f.reconciled_to
        held = lines[(f.metric_code, f.period_type, f.period_ending)]
        return any(abs(v - total) <= unit for v in held)

    return [replace(f, partition_id=0, reconciled_to=None) if is_detail(f) else f for f in facts]


_EXTERNAL = re.compile(r"(?i)\b(clientes|extern\w*|third part\w*|terceros|terzi)\b")
#: A period or a customer: a revenue split of a SKIPPED table made of these is what it was skipped
#: for (`_own_lines`, `named_only`).
_NO_SEGMENT = re.compile(
    r"(?i)\b(q[1-4]|h[12]|quarter|customers?|client[es]?|kund(er)?|klant(en)?)\b"
)


def _own_lines(
    table: Table,
    anchors: Sequence[Anchor],
    vocabulary: NoteVocabulary,
    scale: float | None,
    named_only: bool = False,
) -> list[tuple[Line, Anchor, float]]:
    """The lines a table adds up itself, one a year: the line, its total as an anchor, its scale.

    A BANK'S SEGMENT NOTE IS ITS MANAGEMENT ACCOUNTS (UniCredit's `Ricavi` 24,844 m, Lloyds'
    underlying income, BBVA's `Margen bruto`), and UCB splits its net sales, 5,613 of the 6,152 it
    tags as revenue. Such a total is no figure of the statements, so nothing the filing tags could
    anchor it. The table's own total does, where:
      - the line is named revenue or total income: by its label, by its total's name (`Total des
        revenus nets`), or by the heading over the table;
      - its members add up to the total it prints, to the unit;
      - it states one year, by its column (`2024`) or its table, and the filing reports that year;
      - the total is of the order of the revenue or income the filing tags for the year, which
        tells the scale where no unit is printed: within a third, for Roko's countries are of one of
        its two divisions, 4,237 of 6,451 m SEK; and within a quarter where only a phrase names
        the line.
    Of several such lines (BT's segment revenue, then its revenue from external customers) the one
    nearest the tagged figure is the company's.

    `named_only`, for a table skipped by the prose over it: only a line LABELLED revenue whose
    printed total is the tagged one. Arcadis says no customer exceeds 10% of its revenue, then gives
    its four segments."""
    by_column, by_row = _lines(table, vocabulary)
    table_year = _own_year(table)
    own_scale = _stated_scale(table)
    scale = own_scale or scale
    corner = next((c for row in table.rows[:2] for c in row[:1] if c.strip()), "")
    heading = _says(table.before[-1][-160:] if table.before else "") or _says(corner)
    best: dict[str, tuple[float, Line, Anchor, float]] = {}
    revenues = [
        a for a in anchors
        if a.start and a.end and a.value > 0 and _metric("", [a], vocabulary) in LEARNS_FROM
        and 330 <= _days(a.start, a.end) <= 380
    ]  # fmt: skip
    others = [a.value for a in revenues]
    instead = _stands_in(anchors, revenues, vocabulary.bank)
    for line in (*by_column, *by_row):
        if scale is not None and (whole := _whole_of(line, scale)) is not None:
            # A PRINTED TOTAL THAT IS THE TAGGED REVENUE names its own metric and year. Randstad's
            # `third party` column under `revenue 2025` prints 23,077 m, its members nested in
            # larger regions, so nothing but the total says what they are.
            members, total, _ = whole
            # (To the unit: a report may round its table and its tag apart.)
            tag = next(
                (a for a in (*revenues, *instead) if abs(total * scale - a.value) <= scale), None
            )
            if named_only and (
                _own_role(line.label, vocabulary) not in LEARNS_FROM
                or any(_NO_SEGMENT.search(m) for m, _ in members)
            ):
                continue
            if tag is not None and not _no_split(members):
                metric = _metric("", [tag], vocabulary)
                own = Line(
                    label=_OWN_LABELS[metric or "revenue"], members=members, total=total,
                    adjustment=line.adjustment, adjustments=line.adjustments, stated=members,
                )  # fmt: skip
                # Its `total` column reaches the same figure less an elimination: the line that
                # adds up on its own is what the company sold to others.
                key, far = str(tag.end)[:4], 1e-9 if line.adjustment else 0.0
                far += 0.0 if tag in revenues else 1e-6
                if key not in best or far < best[key][0]:
                    best[key] = (far, own, replace(tag, concept="", value=total * scale), scale)
                continue
        if named_only:
            continue
        years = _years_named(line.label)
        year = str(years.pop()) if len(years) == 1 else None if years else str(table_year or "")
        if not year:
            continue
        role = _own_role(line.label, vocabulary)
        dated = bool(_ONE_YEAR.search(line.label))
        if role is not None and role not in LEARNS_FROM and role != "total":
            continue
        of_year = [
            a for a in anchors
            if a.start and a.end and a.value > 0 and a.end[:4] == year
            and 330 <= _days(a.start, a.end) <= 380
        ]  # fmt: skip
        if not of_year:
            continue
        # AN INSURER'S TOP LINE IS ITS INSURANCE REVENUE, and a bank's insurance arm is not the
        # bank: BNP tags 10,270 m of insurance revenue and no figure for its 51,223 m of income.
        insurance = bool(_INSURANCE.search(line.label))
        tagged = [
            a.value for a in of_year
            if _metric("", [a], vocabulary) in LEARNS_FROM
            or (insurance and _PREMIUMS.match(a.local_name))
        ]  # fmt: skip
        if tagged and not vocabulary.bank:
            # AN INSURER'S TAGGED INCOME IS MOSTLY ITS INVESTMENTS': Standard Life's four segments
            # sell 6,584 m, beside 5,512 of insurance revenue and 32,276 of income.
            tagged += [a.value for a in of_year if _PREMIUMS.match(a.local_name)]
        # (A unit from elsewhere in the note may be another table's: Credem states its accounts in
        # thousands and its segments in millions. No wrong one brings a total near the tagged one.)
        inferred = _INFERRED_SCALES if tagged and own_scale is None else ()
        for unit in dict.fromkeys([*([scale] if scale is not None else []), *inferred]):
            whole = _whole_of(line, unit)
            if whole is None:
                continue
            members, total, total_name = whole
            places = sum(_kind_of_member(m, vocabulary) == "geography" for m, _ in members)
            if role == "total" and 2 * places <= len(members):
                # The total column of a cross-tab is a split only down its other axis; of a
                # segment table, it is the company's income statement.
                continue
            if _no_split(members):
                continue
            # NAMED BY ITS LABEL OR ITS TOTAL'S NAME, else by a phrase that only mentions it: its
            # label's (`Revenue by product`), or the heading over a table of years.
            strong = role if role in LEARNS_FROM else _says(total_name) if dated or role else None
            other = _SAYS_OTHER.search(total_name) or _SAYS_OTHER.search(corner)
            under = heading if (dated or role) and not other else None
            # (Not GSK's `Total impairment`, under `Turnover and segment information continued`.)
            named = strong or _says(line.label) or under
            if named is None or (strong is None and not tagged and not dated):
                continue
            far = min((abs(math.log(total * unit / v)) for v in tagged), default=0.0)
            # REPSOL REACHES ONE TOTAL TWICE: by its whole revenue, less 18,866 m of its own
            # purchases under `Corporación y otros`, and by what it sold to `Clientes`. (By the
            # label, not by a member below zero: UniCredit's businesses end in a central loss, and
            # its interest, fees and dividends reach the same total with none.)
            far += 0.0 if _EXTERNAL.search(line.label) else 1e-9
            near = min((abs(math.log(total * unit / v)) for v in others), default=0.0)
            if far > math.log(1.35 if strong else 1.25) or (not tagged and near > math.log(1.6)):
                # With no figure tagged for the year, another year's: D'Ieteren's 2023 segments,
                # its joint ventures in full, come to 15,639 m and its revenue of 2024 to 8,137.
                continue
            own = Line(
                label=_OWN_LABELS[named], members=members, total=total,
                adjustment=line.adjustment, adjustments=line.adjustments, stated=members,
            )  # fmt: skip
            anchor = replace(of_year[0], concept="", value=total * unit)
            if year not in best or far < best[year][0]:
                best[year] = (far, own, anchor, unit)
            break
    return [(line, anchor, unit) for _, line, anchor, unit in best.values()]


#: A trade beside a place: NN's `Netherlands Life`, `Netherlands Non-life` and `Japan Life`.
_TRADE = re.compile(r"(?i)\b((non-?)?life|insurance|bank(ing)?)\b")


def _places(names: Sequence[str], vocabulary: NoteVocabulary) -> int:
    """How many of the names are places, and not a trade in one."""
    return sum(
        _kind_of_member(name, vocabulary) == "geography" and not _TRADE.search(name)
        for name in names
    )


def _kinds_of_line(
    line: Line, kind: str, vocabulary: NoteVocabulary, headed: str | None = None
) -> str:
    """The kind of a line's split: geography when its members are mostly places, and business when
    the table was taken for geography and not one is (DNB's `Personkunder` and `Store bedrifter`,
    under prose that mentions its areas): a list of countries nearly always holds one it knows.
    Or the kind its own heading names, where it names one: Finnair's products over its traffic
    areas, `Liikevaihto tuotteittain ja liikennealueittain`."""
    if not vocabulary.members:
        return kind
    # AND MOSTLY PLACES AMONG THOSE WITH A FIGURE: Tate & Lyle's 2024 column holds three regions at
    # nil beside the two product lines the split is made of. (Both counts: Aegon's
    # segments are the Americas, the UK and two divisions that state nothing for the year.)

    names = [name for name, _ in line.members]
    held = [name for name, value in line.members if value]
    if 2 * _places(names, vocabulary) > len(names) and 2 * _places(held, vocabulary) > len(held):
        return "geography"
    every = replace(vocabulary, members=vocabulary.countries)
    if kind == "geography" and not _places(held, vocabulary) and not _places(held, every):
        return headed if headed in ("business", "product") else "business"
    return kind


def _lists_places(facts: Sequence[SegmentFact], vocabulary: NoteVocabulary) -> bool:
    """Whether what a table placed is a list of countries."""
    members = [(f.member_code.split(":", 1)[-1], f.value) for f in facts if f.partition_id]
    line = Line(label="", members=members, total=None)
    return _kinds_of_line(line, "business", vocabulary) == "geography"


def _days(start: str, end: str) -> int:
    return (date.fromisoformat(end[:10]) - date.fromisoformat(start[:10])).days


def is_year(start: str, end: str) -> bool:
    return 330 <= _days(start, end) <= 380


def read_note(
    html: str,
    anchors: Sequence[Anchor],
    vocabulary: NoteVocabulary,
    *,
    axis_prefix: str,
    axes: dict[str, str],
    default_scale: float | None = None,
    detect_numbers: bool = False,
    infer_scale: bool = False,
    fallback: Sequence[Anchor] = (),
    own_totals: bool = False,
    own_scale: float | None = None,
    elsewhere: Set[SplitKey] = frozenset(),
    parts_only: bool = False,
    spreads: bool = False,
    unnamed: str = "business",
    known: Set[str] = frozenset(),
    by_subject: bool = False,
    is_total: Callable[[float], bool] | None = None,
) -> NoteRead:
    """Every split a note's tables state, as `SegmentFact`s.

    `axes` maps a kind (`business`, `product`, `geography`) to its axis code; `axis_prefix` is the
    member namespace (`edinet:`). `default_scale` applies where a table states no unit, and None
    means such a table is skipped: a 千円 table read as 百万円 is a thousandfold error that looks
    ordinary.

    ESEF (`detect_numbers`, `infer_scale`): each table's number convention is read from its own
    cells (`convention_of`), and where no unit line is found the scale is the one of
    `_INFERRED_SCALES` under which the table places a split: a split is placed only when it adds up
    to a figure the filing tags to the unit, which no wrong scale can do. A table of places reads as
    geography whatever its heading (`members`).

    `fallback` anchors are tried only for a table that places nothing against `anchors`, so a table
    read today reads the same: EDINET passes the segment totals the filing tags
    (`edinet.segment_total_contexts`), the figure a bank's gross-profit split adds up to.

    `own_totals` (ESEF) adds a last pass over the lines a table adds up itself (`_own_lines`), at
    `own_scale` where a table states no unit, and never into a split `elsewhere` holds. `parts_only`
    (ESEF) leaves a split that names no part of the company unplaced (`_demoted`), and `spreads`
    (ESEF) joins a table set across two facing pages (`_spread`). `unnamed` (ESEF) is the kind of a
    table whose heading names none: a segment note lists segments, a revenue note products. `known`
    (ESEF) are the names of splits already read (`plain_name`): a table repeating them is read the
    other way, or left out. `is_total` (ESEF's revenue note) says which totals a table may add up
    to by itself: Hydro's sales before its price hedges are no figure it tags. `by_subject`
    (ESEF) reads a table taken for regions, of which nothing came, as the `unnamed` kind.
    """
    out = NoteRead()
    fewest = 2 if unnamed == "product" else 1
    kind: str | None = None
    scale: float | None = default_scale
    placed: set[tuple[str, str, str, str]] = set()
    later: list[tuple[Table, str, float | None, str | None, int]] = []
    placeless: list[tuple[Table, str, float | None, str | None, int]] = []
    #: The kind each printed table's own heading names, whatever its members say.
    headed: dict[int, str] = {}
    #: Tables that placed a split of profit and none of revenue: Randstad's `third party` column
    #: holds countries nested in larger regions, and only its own total tells which are which.
    partly: list[tuple[Table, str, float | None, str | None, int]] = []
    skipped: list[tuple[Table, str, float | None, str | None, int]] = []
    held: list[list[SegmentFact]] = []

    def attempt_one(
        table: Table,
        table_kind: str,
        scale: float | None,
        hint: str | None,
        *,
        by_tag: bool,
        other: bool = False,
    ) -> tuple[list[SegmentFact], bool]:
        """The table's facts, and whether a geography reading was refused for no place."""
        refused = False
        bounded, bounded_fallback = anchors, fallback
        stated = None if vocabulary.spaced else _stated_period(table.before)
        if stated is not None:
            stated = _trusted_period(stated, [*anchors, *fallback], vocabulary)
        if stated is not None:
            # A TABLE UNDER ITS OWN PERIOD LINE STATES THAT PERIOD, in Japan. Any figure the filing
            # tags is an anchor, so a line could add up to ANOTHER year's: E03555's FY2022 segment
            # revenue (71,422 百万円) came within its slack of its FY2021 consolidated 経常収益
            # (71,418), under 「当連結会計年度（自 2021年4月1日 至 2022年3月31日）」, and the
            # year's split was dated a year early (2026-12-23 gate). A figure tagged with a
            # metric's own concept dates a table, so only that period's are anchors. A coincidence
            # of value stays one (`_read_lines`): bounding every anchor unplaced 1,453 segment
            # figures in 289 reports that the table's own period had placed (the gate, same day).
            stated_end = stated[1]

            def of_period(a: Anchor) -> bool:
                return (a.end or a.instant) == stated_end or _metric("", [a], vocabulary) is None

            bounded = [a for a in anchors if of_period(a)]
            bounded_fallback = [a for a in fallback if of_period(a)]
        if scale is not None:
            # THE DERIVED FIGURE IS THE LAST RESORT (Japan): a table is read first as it was before
            # the reader derived revenue less an adjustment column. E00024 (FY2023) placed its
            # revenue AND its profit against the segment totals it tags; offered first, the derived
            # consolidated figure matched revenue alone, the segment-total pass never ran, and
            # profit lost its own target (2026-12-23 gate). オムロン and キヤノン match neither.
            plain = (
                replace(vocabulary, derives_revenue_less_adjustments=False)
                if vocabulary.derives_revenue_less_adjustments
                else vocabulary
            )
            facts, refused = _read_table(table, bounded, plain, scale, table_kind, hint,
                                         axis=axes[table_kind], prefix=axis_prefix,
                                         by_tag=by_tag, other=other,
                                         table_period=stated)  # fmt: skip
            if bounded_fallback and not _learns(facts):
                # A SPLIT THAT ADDS UP TO THE FILING'S OWN SEGMENT TOTAL, where no consolidated
                # figure matches it: a bank's gross profit by business group (SMFG, Resona), or
                # segment revenue stated apart from items outside the segments (Musashino Bank).
                # Tried only for a table whose split is learned from nothing today, so a table
                # that places revenue reads the same; and with the consolidated anchors still in,
                # so Musashino's depreciation keeps the consolidated figure it matched.
                again, refused_again = _read_table(
                    table, [*bounded, *bounded_fallback], plain, scale, table_kind, hint,
                    axis=axes[table_kind], prefix=axis_prefix, by_tag=by_tag, other=other,
                    table_period=stated,
                )  # fmt: skip
                if _learns(again):
                    facts, refused = again, refused_again
            elif bounded_fallback:
                # AND A TABLE WHOSE REVENUE A CONSOLIDATED FIGURE PLACES may hold lines only the
                # segment totals match: E03652 (a regional bank) adds its segments' 経常収益 up to
                # its consolidated 経常収益, so the first pass placed revenue, and its segment
                # profit and assets, which add up to the segment totals it tags, lost the pass that
                # placed them (the gate, 2026-12-23). Read again with both, where that places
                # everything the first did and more, and held until every table is read: a
                # segment total never takes a split a consolidated figure places (Sansan).
                # Placing everything the first reading did means it is the same reading, not the
                # table turned the other way, so its members are the ones already kept.
                again, _ = _read_table(
                    table, [*bounded, *bounded_fallback], plain, scale, table_kind, hint,
                    axis=axes[table_kind], prefix=axis_prefix, by_tag=by_tag, other=other,
                    table_period=stated,
                )  # fmt: skip
                if _extends(facts, again):
                    held.append(again)
            if plain is not vocabulary and not _learns(facts):
                again, refused_again = _read_table(
                    table, bounded, vocabulary, scale, table_kind, hint,
                    axis=axes[table_kind], prefix=axis_prefix, by_tag=by_tag, other=other,
                    table_period=stated,
                )  # fmt: skip
                if _learns(again):
                    facts, refused = again, refused_again
            return facts, refused
        for candidate in _INFERRED_SCALES:
            facts, no_places = _read_table(
                table, bounded, vocabulary, candidate, table_kind, hint,
                axis=axes[table_kind], prefix=axis_prefix, by_tag=by_tag, other=other,
                table_period=stated,
            )  # fmt: skip
            refused = refused or no_places
            if any(f.partition_id for f in facts):
                return facts, refused
        return [], refused

    def attempt(
        table: Table,
        table_kind: str,
        scale: float | None,
        hint: str | None,
        *,
        by_tag: bool,
        other: bool = False,
    ) -> tuple[list[SegmentFact], bool]:
        """`attempt_one` over each year of a table that sets two years per column group
        (`_year_tables`, Europe only)."""
        parts = _year_tables(table) if vocabulary.spaced else [table]
        if len(parts) == 1:
            facts, refused = attempt_one(table, table_kind, scale, hint, by_tag=by_tag, other=other)
            return _demoted(facts, fewest) if parts_only else facts, refused
        facts = []
        refused = False
        for part in parts:
            part_facts, part_refused = attempt_one(
                part, table_kind, scale, hint, by_tag=by_tag, other=other
            )
            facts += [f for f in part_facts if _of_year(f.period_ending, part.year)]
            refused = refused or part_refused
        return _demoted(facts, fewest) if parts_only else facts, refused

    def keep(facts: list[SegmentFact]) -> list[SegmentFact]:
        """THE FIRST TABLE TO STATE A SPLIT KEEPS IT. LVMH restates its business lines in a
        quarterly table whose `Total 2024` row is gross of intra-group sales; read as a second
        split of the same year, every member would arrive twice with two values. Honda states its
        revenue by the customer's region (日本, 米国, その他) and then by its subsidiaries' (日本,
        北米, 欧州, アジア, その他の地域): both reconcile, and stored on one axis they were one
        split summing to twice the company.

        A SECOND REVENUE LINE GOES WHERE ITS TABLE'S REVENUE GOES. It is never placed, so on its own
        key it would always pass: Seven & i's 所在地別 table, read on the business axis after its
        business segments, lost its revenue here and kept its 日本, 北米 and 消去 totals beside the
        business lines (the gate, 2026-12-13)."""

        def key(f: SegmentFact) -> tuple[str, str, str, str]:
            metric = "revenue" if f.metric_code == REVENUE_INCLUDING_INTERSEGMENT else f.metric_code
            return (f.axis, metric, f.period_type, f.period_ending)

        kept = [f for f in facts if key(f) not in placed]
        if known and is_known(kept):
            # Kept, they are the note's split, and a table only its own total reads is never tried:
            # Securitas repeats its regions beside its services.
            return []
        placed.update(key(f) for f in kept if f.partition_id)
        return kept

    seen_splits: dict[tuple[str, str, str], set[frozenset[str]]] = {}

    def splits_of(facts: Sequence[SegmentFact]) -> dict[tuple[str, str, str], frozenset[str]]:
        groups: dict[tuple[str, str, str], set[str]] = {}
        for f in facts:
            if f.partition_id and f.parent_member is None:
                key = (f.metric_code, f.period_type, f.period_ending)
                groups.setdefault(key, set()).add(f.member_code)
        return {k: frozenset(v) for k, v in groups.items()}

    def is_known(facts: Sequence[SegmentFact]) -> bool:
        """Most of the lines the facts place are `known` ones."""
        names = {plain_name(f, axis_prefix) for f in facts if f.partition_id == 1}
        return 2 * len(known & names) > len(names)

    def restates(facts: Sequence[SegmentFact]) -> bool:
        """Every split the reading places has the members of one already placed for its metric
        and period, on whatever axis, or is one read before this note (`known`)."""
        if is_known(facts):
            return True
        splits = splits_of(facts)
        return bool(splits) and all(m in seen_splits.get(k, set()) for k, m in splits.items())

    def remember(facts: Sequence[SegmentFact]) -> None:
        for k, m in splits_of(facts).items():
            seen_splits.setdefault(k, set()).add(m)

    def other_way(
        table: Table, table_kind: str, scale: float | None, hint: str | None
    ) -> list[SegmentFact]:
        """A CROSS-TAB READ THE OTHER WAY, where its chosen reading only restates a split already
        placed (`restates`, Europe). ASSA ABLOY sets its product groups down and its divisions
        across (`Försäljning per produktgrupp`), and a Swedish filer its countries down and its two
        segments across: once each year read on its own (`_year_tables`), the divisions won the
        reading and were a duplicate, and the products and countries were lost (the gate,
        2026-12-20). The other reading is filed as geography where its members are places, as
        products where the table's heading names products, and not at all otherwise: rows that
        add up to revenue may be a timing or a channel. A product heading decides first."""
        alt, _ = attempt(table, table_kind, scale, hint, by_tag=False, other=True)
        if not alt:
            return []
        if table_kind == "product":
            kind = "product"
        elif count_places([f for f in alt if f.partition_id], axis_prefix, vocabulary):
            # One known place is enough, as for a geography table: the vocabulary names few of
            # Europe's countries in their own languages (`Tyskland`, `Kroatien`).
            kind = "geography"
        else:
            return []
        if kind not in axes:
            return []
        return [replace(f, axis=axes[kind]) for f in alt]

    found = tables(html, inline=vocabulary.spaced)
    previous: tuple[str | None, str | None, set[str]] = (None, None, set())
    previous_skip: set[str] = set()
    previous_skip_year: str | None = None
    if spreads:
        found = _spreads_joined(found)
    for table in found if vocabulary.spaced else _page_joined(found):
        out.tables += 1
        seen = _printed(table, out.tables - 1)

        def record(
            outcome: str,
            kind: str | None,
            scale: float | None,
            seen: tuple[int, str, list[list[str]]] = seen,
        ) -> None:
            out.printed.append(NoteTable(*seen, kind=kind, outcome=outcome, scale=scale))

        if detect_numbers:
            table = in_convention(table, convention_of(table))
        own = _kind(table.before, vocabulary)
        half = None if vocabulary.spaced else _year_half(table.before)
        names = (
            set() if vocabulary.spaced else _header_names(table.rows, _header_height(table.rows))
        )
        if (
            half == "当"
            and previous[0] == "前"
            and previous[1] is not None
            and len(names & previous[2]) * 2 >= min(len(names), len(previous[2])) > 0
        ):
            # A YEAR PAIR KEEPS ITS KIND. The current year's table, opened by
            # 「当連結会計年度(自…」, follows the prior year's, and what stands between them is the
            # prior table's footnotes. Three filers' footnotes run on into an impairment item
            # (「4.報告セグメントごとの固定資産の減損損失又はのれん等に関する情報」, then a
            # paragraph), and read as a heading it skipped the current year's business table
            # (2026-12-19). ONLY A PAIR: the two tables name the same segments. Nissan lays its note
            # out year by year, and its current business table follows the prior year's 所在地別
            # table, whose regions it does not share (the gate, 2026-12-19).
            own = previous[1]
        # A KIND NAMED IN EUROPEAN PROSE IS LOCAL TO ITS TABLE. Iberdrola introduces a table of
        # non-current assets "by geographic location" and follows it with its business segments
        # under no sentence at all; carried over, the business table read as geography. The
        # block is the segment note, so a table it says nothing about is business, unless its
        # members are places (`_member_kind`).
        if vocabulary.spaced:
            cells = _header_cells(table)
            year = _header_year(table)
            if (
                own is None
                and previous_skip
                and year is not None
                and previous_skip_year is not None
                and year != previous_skip_year
                and len(cells & previous_skip) * 2 >= min(len(cells), len(previous_skip)) > 0
            ):
                # A SKIPPED TABLE'S TWIN IS SKIPPED, in Europe. Standard Chartered reconciles
                # its underlying results to its reported ones in two tables, 2023 then 2022,
                # under one sentence; the 2022 table, with no heading of its own, was read as
                # business, and its columns (Underlying, Restructuring, DVA…) adding up to its
                # reported operating income were filed as its 2022 segments (2026-12-21). Only a
                # table with no kind of its own, repeating the skipped table's header FOR ANOTHER
                # YEAR: a Spanish filer's segment table repeats the segment names of a skipped
                # table beside it, for the same year, and is no twin (the gate, 2026-12-21).
                own = "skip"
        kind = (own or unnamed) if vocabulary.spaced else (own or kind)
        # THE WHOLE HEADER, NOT ITS FIRST THREE ROWS: E03693 states `(百万円)` under each column in
        # its fourth header row, and every one of its tables was refused for want of a unit.
        head = table.rows[: max(3, _header_height(table.rows))]
        scale = scale_of([*table.before, *(" ".join(r) for r in head)]) or scale
        table_kind = kind
        if own is not None:
            headed[len(out.printed)] = own
        if kind is not None and kind != "skip" and vocabulary.spaced:
            # A TABLE OF PLACES IS GEOGRAPHY WHATEVER ITS HEADING SAYS, in Europe. Japan's place
            # vocabulary only refuses a geography table with no place (`_read_table`): a company
            # whose reportable segments are regions files them as 報告セグメント, and they stay on
            # that axis as the filing labels them.
            table_kind = _member_kind(table, vocabulary) or kind
        elif (
            kind == "skip" and vocabulary.spaced and _member_kind(table, vocabulary) == "geography"
        ):
            # A SENTENCE IS NOT A HEADING. Sartorius Stedim says no customer exceeds 10% of its
            # revenue, then gives that revenue by region: the sentence names customers, a skipped
            # kind, and its table of places is geography whatever the prose said before it.
            table_kind = "geography"
        if (
            not vocabulary.spaced
            and table_kind in (None, "geography")
            and _names_segments(table, vocabulary)
        ):
            # A TABLE WHOSE OWN HEADER NAMES THE REPORTABLE SEGMENTS IS NO GEOGRAPHY TABLE. Japan
            # Tobacco defines its clusters above its FY2025 table (「Western Europe:西欧地域」),
            # the line read as a geography heading, and the business table under it, headed
            # 報告セグメント, was refused for naming no place (2026-12-07). Kansai Paint's regional
            # segments, headed so too, were filed as regions.
            # A PRODUCT HEADING KEEPS ITS TABLE: a product split is set under its segments, a
            # 報告セグメント group header over HRM事業 over クラウド and オンプレミス (the gate,
            # 2026-12-12, cost three filers their product splits before this). A skip keeps its
            # table too: a goodwill table by segment is headed by the segments.
            table_kind = "business"
        previous = (half, table_kind, names)
        if vocabulary.spaced:
            previous_skip = _header_cells(table) if table_kind == "skip" else set()
            previous_skip_year = _header_year(table) if table_kind == "skip" else None
        if table_kind is None and scale is not None and not vocabulary.spaced:
            summed = _components_summed(table, anchors, vocabulary, scale)
            if summed is not None:
                table, table_kind = summed, "geography"
        if table_kind is None:
            out.no_kind += 1
            record("no_kind", None, scale)
            continue
        if table_kind == "skip" or table_kind not in axes:
            out.skipped_kind += 1
            record("skipped_kind", table_kind, scale)
            if own_totals:
                skipped.append((table, "business", scale, None, len(out.printed) - 1))
            continue
        if scale is None and not infer_scale:
            out.no_unit += 1
            record("no_unit", table_kind, None)
            continue
        hint = next(
            (_role(t, vocabulary) for t in reversed(table.before)
             if _role(t, vocabulary) not in (None, *STRUCTURAL)),
            None,
        )  # fmt: skip
        facts, refused = attempt(table, table_kind, scale, hint, by_tag=False)
        says = kind if vocabulary.exact else own if own_totals else None
        if refused and not facts and says is not None and says in axes and says != table_kind:
            # SEGMENTS ACROSS, REGIONS DOWN (Suzano's pulp and paper over Asia, Europe, …): most
            # names are places, and the line that adds up is by segment, as the heading says.
            # Finnair's products over its traffic areas are the same in Europe. Brazil and Europe
            # only: no other regulator's reports have been read with this rule.
            table_kind = says
            facts, refused = attempt(table, table_kind, scale, hint, by_tag=False)
        if refused and not facts:
            # A geography table whose every reading is of things that are not places: the kind
            # was not established, so nothing is guessed (`_read_table`).
            out.no_kind += 1
            record("no_kind", None, scale)
            placeless.append((table, table_kind, scale, hint, len(out.printed) - 1))
            continue
        stated = bool(facts)
        if vocabulary.spaced and restates(facts):
            facts = other_way(table, table_kind, scale, hint)
        facts = keep(facts)
        remember(facts)
        if facts:
            out.read += 1
            out.facts += facts
            record("read", table_kind, scale)
            if not any(f.partition_id and f.metric_code in _DECIDED_BY_CONCEPT for f in facts):
                partly.append((table, table_kind, scale, hint, len(out.printed) - 1))
        else:
            out.no_anchor += 1
            record("duplicate" if stated else "no_anchor", table_kind, scale)
            if vocabulary.spaced:
                later.append((table, table_kind, scale, hint, len(out.printed) - 1))
    # A TOTAL FOUND BY ITS TAG NEVER DISPLACES A SPLIT READ OTHERWISE (`_total_by_tag`). Veidekke
    # states its revenue by country, then a cross-tab of its segments by country whose dates are
    # glued to the names: read in document order, the cross-tab came first and took the year's
    # geography from the clean split (2026-12-07). So a table is read by its tag only after every
    # table of the note has been read the ordinary way, and only into what they left unclaimed.
    for table, table_kind, scale, hint, at in later:
        facts, _ = attempt(table, table_kind, scale, hint, by_tag=True)
        facts = keep(facts)
        remember(facts)
        if facts:
            out.read += 1
            out.no_anchor -= 1
            out.facts += facts
            out.printed[at] = replace(out.printed[at], outcome="read")
    # A SPLIT PLACED BY THE FILING'S SEGMENT TOTAL, for a metric and period no table placed by a
    # consolidated figure. Its members were kept unplaced as their table was read; they are the
    # same figures, now placed. Sansan's adjusted segment profit adds up to its segment total, and
    # a later table's GAAP operating profit to the company's: that one is the split.
    for facts in held:
        facts = [f for f in keep(facts) if f.partition_id]
        remember(facts)
        now = _placed(facts)
        out.facts = [f for f in out.facts if f.partition_id or _figure(f) not in now] + facts
    # A TABLE'S OWN TOTAL, the last resort in Europe: only for a table every other reading left, and
    # only for a year no table placed (`_own_lines`).
    last = (*later, *placeless, *partly, *skipped) if own_totals else ()
    for table, table_kind, scale, hint, at in last:
        left = out.printed[at].outcome
        if left == "read" and not any(table is t for t, *_ in partly):
            continue
        if left not in ("read", "no_anchor", "no_kind", "skipped_kind"):
            continue
        parts = [y for t in _year_tables(_dated(table)) for y in _years_down(t)]
        for part in [h for p in parts for h in (_halves(p) or [p])]:
            named_only = left == "skipped_kind"
            lines = _own_lines(part, anchors, vocabulary, scale or own_scale, named_only=named_only)
            for other in (
                _under_its_year(part),
                _total_last(part, vocabulary),
                _top_summed(part, anchors, vocabulary, scale or own_scale),
            ):
                if not lines and other is not None:
                    lines = _own_lines(
                        other, anchors, vocabulary, scale or own_scale, named_only=named_only
                    )
            for line, anchor, unit in lines:
                if is_total is not None and not is_total(anchor.value):
                    continue
                place = _kinds_of_line(line, table_kind, vocabulary, headed.get(at))
                if place == "business" and any(
                    f.partition_id and f.axis == axes["geography"] and f.period_ending == anchor.end
                    for f in out.facts
                ):
                    # COUNTRIES BESIDE REGIONS ARE NO BUSINESSES: OEM's segments are three regions,
                    # and its customers' fifteen countries stand under the same heading.
                    stating = [name for name, value in line.members if value]
                    every = replace(vocabulary, members=vocabulary.countries)
                    place = "geography" if 2 * _places(stating, every) > len(stating) else place
                facts, _ = _read_lines(
                    [line], [anchor], vocabulary, unit, hint,
                    axis=axes[place], prefix=axis_prefix,
                )  # fmt: skip
                facts = [f for f in facts if split_key(f) not in elsewhere]
                facts = _details_unplaced(facts, out.facts, unit)
                facts = keep(facts) if _learns(facts) else []
                remember(facts)
                if not facts:
                    continue
                out.facts += facts
                if left != "read" and out.printed[at].outcome == left:
                    out.read += 1
                    out.no_anchor -= left == "no_anchor"
                    out.no_kind -= left == "no_kind"
                    out.skipped_kind -= left == "skipped_kind"
                    out.printed[at] = replace(out.printed[at], outcome="read")
    # TAKEN FOR REGIONS, AND NOTHING ELSE CAME OF IT: read as what the note itself is about. Hexpol
    # sets its two business areas over its markets, under a sentence about `affärsområde`. Last,
    # because Nolato's regions are read by the pass above, and its two divisions across them had
    # been served as products when this went first. Never into countries.
    for table, _, scale, hint, at in placeless if by_subject else ():
        if out.printed[at].outcome != "no_kind":
            continue
        facts, _ = attempt(table, unnamed, scale, hint, by_tag=False)
        facts = [] if _lists_places(facts, vocabulary) else facts
        facts = keep([f for f in facts if split_key(f) not in elsewhere])
        remember(facts)
        if facts:
            out.read += 1
            out.no_kind -= 1
            out.facts += facts
            out.printed[at] = replace(out.printed[at], kind=unnamed, outcome="read")
    return out


def _components_summed(
    table: Table, anchors: Sequence[Anchor], vocabulary: NoteVocabulary, scale: float
) -> Table | None:
    """A TABLE OF REGIONS STATING REVENUE IN COMPONENTS, as one figure a region a year, or None.

    中外製薬 (E00932) has one segment and states its revenue by region under no heading of its own
    (measured 2026-12-23, ¥11 tn of company with no split for any year): 日本 and 海外 down, and
    under each year two columns, 製商品売上高 and その他の売上収益. No column is the company's
    revenue; the two together are. The company tags each component as well, one of them
    (`OtherRevenuesRevenueIFRS`) under a name that reads as revenue, so a column read alone would be
    served as the split.

    With no heading, the table has to say for itself what it is: every member a place, every year
    split into components, and each year's total coming to the revenue the filing tags for that
    year. A year that does not is left out, and a table with none is left as it was."""
    rows = table.rows
    head = _header_height(rows)
    if head < 2:
        return None
    members: list[tuple[str, list[str]]] = []
    total: list[str] | None = None
    for row in rows[head:]:
        label = next((c for c in row if c.strip()), "")
        if not label or not _is_number_row(row):
            continue
        role = _role(label, vocabulary)
        if role == "total" or _total_named(label, False):
            total = row
        elif role != "subset":
            members.append((label, row))
    if (
        total is None
        or len(members) < 2
        or any(_kind_of_member(name, vocabulary) != "geography" for name, _ in members)
    ):
        return None
    years: dict[str, list[int]] = {}
    for c, cell in enumerate(total):
        if number(cell) is None:
            continue
        end = _stated_end([rows[0][c]])
        if end is None:
            return None
        years.setdefault(end, []).append(c)

    def figure(row: Sequence[str], columns: Sequence[int]) -> float:
        return sum(number(row[c]) or 0.0 for c in columns)

    revenue = {
        end: columns
        for end, columns in years.items()
        if len(columns) > 1
        and any(
            a.end == end
            and _metric("", [a], vocabulary) == "revenue"
            and abs(figure(total, columns) * scale - a.value) <= scale * (len(columns) + 1)
            for a in anchors
        )
    }
    if not revenue:
        return None

    def cell_of(value: float) -> str:
        text = f"{abs(value):,.4f}".rstrip("0").rstrip(".")
        return f"△{text}" if value < 0 else text

    return Table(
        rows=[
            ["", *(rows[0][columns[0]] for columns in revenue.values())],
            *(
                [name, *(cell_of(figure(row, columns)) for columns in revenue.values())]
                for name, row in [*members, ("合計", total)]
            ),
        ],
        before=table.before,
    )


def _names_segments(table: Table, vocabulary: NoteVocabulary) -> bool:
    """A header cell of the table is, whole, a heading that names the business segments
    (「報告セグメント」), not merely a label holding it (「報告セグメント計」 is a total)."""
    business = [h.pattern for h in vocabulary.headings if h.kind == "business"]
    rows = table.rows
    head = 0
    while head < len(rows) and _is_header_row(rows[head], vocabulary.spaced):
        head += 1
    return any(
        re.fullmatch(pattern, member_name(cell, vocabulary.spaced))
        for row in rows[:head]
        for cell in row
        if cell.strip()
        for pattern in business
    )


def role_of(label: str, vocabulary: NoteVocabulary) -> str | None:
    """A label's role (a metric code or a structural role), as the reader judges it."""
    return _role(label, vocabulary)


def kind_of_headings(texts: Sequence[str], vocabulary: NoteVocabulary) -> str | None:
    """The kind of table the last heading among `texts` names, as the reader judges it."""
    return _kind([clean(t) for t in texts], vocabulary)


def kind_of_member(name: str, vocabulary: NoteVocabulary) -> str | None:
    """The kind a member's name implies (a place is geography), as the reader judges it."""
    return _kind_of_member(name, vocabulary)


def _member_kind(table: Table, vocabulary: NoteVocabulary) -> str | None:
    """The kind most of a table's member names imply, or None. Members are the header cells, or
    the row labels, that the vocabulary gives no role (a metric, a total, an elimination)."""
    if not vocabulary.members or not table.rows:
        return None
    candidates = [table.rows[0][1:], [row[0] for row in table.rows[1:] if row]]
    if vocabulary.spaced:
        # The header's own names (a wrapped label joined, years dropped) and the row labels.
        rows = table.rows
        head = 0
        while head < len(rows) and _is_header_row(rows[head], True):
            head += 1
        if head < len(rows):
            columns = _names(_column_names(rows, head, True, table.copies), True)
            candidates = [columns[1:], [row[0] for row in rows[head:] if row]]
    for cells in candidates:
        # A dash or a figure is no name: Inditex sets `-` in its label column above the regions.
        names = [
            c for c in cells
            if c.strip() and _role(c, vocabulary) is None
            and not (vocabulary.spaced and (c in _NIL or number(c) is not None))
        ]  # fmt: skip
        if len(names) < 2:
            continue
        kinds = [_kind_of_member(c, vocabulary) for c in names]
        for kind in {k for k in kinds if k}:
            if 2 * kinds.count(kind) > len(names):
                return kind
    return None


def read_grid(
    table: Table,
    anchors: Sequence[Anchor],
    vocabulary: NoteVocabulary,
    *,
    scale: float,
    axes: dict[str, str],
    prefix: str,
    to_rounding: bool = False,
) -> list[SegmentFact]:
    """A grid built elsewhere (China's notes are PDF positions, not HTML) read as `read_note` reads
    one of its tables: its kind from `table.before`, and nothing for a kind `axes` does not name.

    `to_rounding`: a split must add up to its anchor within the table's own rounding (one unit per
    member and one more), not the 0.5% XBRL's millions need. A note whose figures are stated to the
    unit then cannot place a subset that happens to come close: Bank of China's 2024 members less
    投资银行业务 come within 0.42% of the gross total its elimination column explains."""
    kind = _kind(table.before, vocabulary)
    if kind is not None and kind != "skip":
        kind = _member_kind(table, vocabulary) or kind
    if kind is None or kind == "skip" or kind not in axes:
        return []
    hint = next(
        (_role(t, vocabulary) for t in reversed(table.before)
         if _role(t, vocabulary) not in (None, *STRUCTURAL)),
        None,
    )  # fmt: skip
    facts, _ = _read_table(
        table, anchors, vocabulary, scale, kind, hint, axis=axes[kind], prefix=prefix,
        to_rounding=to_rounding,
    )  # fmt: skip
    return facts


def _read_table(
    table: Table,
    anchors: Sequence[Anchor],
    vocabulary: NoteVocabulary,
    scale: float,
    kind: str,
    hint: str | None,
    *,
    axis: str,
    prefix: str,
    to_rounding: bool = False,
    by_tag: bool = False,
    other: bool = False,
    table_period: tuple[str | None, str] | None = None,
) -> tuple[list[SegmentFact], bool]:
    """The table's split, and whether a geography table was refused because no reading of it is
    of places. `by_tag` lets a line take its total from a tagged figure (`_total_by_tag`).
    `other` returns the reading NOT chosen, where it places a split too (a cross-tab, read the
    other way by `read_note` when the chosen reading only restates a split already placed)."""
    by_column, by_row = _lines(table, vocabulary)
    # A READING'S KEPT FIGURES NEVER VOTE (2026-12-12): the adjustments and unmatched lines kept
    # beside a split outnumbered E00250's product lines and turned its table the other way. Which
    # orientation, and whether it names places, is decided on the split's own lines.
    pairs = [
        _read_lines(lines, anchors, vocabulary, scale, hint, axis=axis, prefix=prefix,
                    to_rounding=to_rounding, by_tag=by_tag, table_period=table_period)
        for lines in (by_column, by_row)
    ]  # fmt: skip
    # Whether each reading's split comes from a line labelled as its metric, read before the
    # geography rule below narrows `pairs`.
    labelled = {
        id(core): _labelled_split(core, lines, vocabulary)
        for (core, _), lines in zip(pairs, (by_column, by_row), strict=True)
    }
    if vocabulary.members and kind == "geography":
        # A CROSS-TAB READS BOTH WAYS: countries as rows, segments as columns, and both totals
        # reconcile. A geography table's split is the one whose members are places.
        #
        #
        # AND A GEOGRAPHY TABLE WITH NOT ONE PLACE IN ANY READING IS NOT A GEOGRAPHY TABLE. Prose
        # describing the segments often mentions markets (Lagercrantz describes each division's
        # "geografiska marknader"), and every table under it took the kind; falling back to any
        # reading then filed the divisions as geography, 66 of 1,231 geography splits since
        # FY2022 (2026-11-28). Requiring MOST members to be places refused 175 real ones instead,
        # because the vocabulary names few of Europe's countries in their own languages: a list of
        # countries nearly always holds one it knows, and a list of divisions none.
        #
        # JAPAN NEEDED THE SAME RULE (2026-11-29, version 4). A table under no heading of its own
        # takes the kind of the table before it, so a business table after a region table was
        # read as geography: Nissan's 自動車事業 and 販売金融事業, Dainichiseika's product groups
        # and Nagase's segments were served as regions.
        places = [p for p in pairs if p[0] and _mostly_places(p[0], prefix, vocabulary)]
        no_place = not any(count_places(core, prefix, vocabulary) for core, _ in pairs)
        if not places and any(core for core, _ in pairs) and no_place:
            return [], True
        if not places and vocabulary.spaced:
            # A READING NAMING A PLACE OVER ONE NAMING NONE, in Europe. A Norwegian filer's
            # geographical markets (Norway, Namibia, Congo, Canada, Ghana) are set down and its
            # fleets across; three of the five are no name the vocabulary knows, so neither reading
            # was mostly places, and the fleets, naming more members with a figure, were filed as
            # geography (the gate, 2026-12-20).
            places = [p for p in pairs if p[0] and count_places(p[0], prefix, vocabulary)]
        pairs = places or pairs

    # The reading naming the most members; the first of equals, as columns are read first.
    #
    # A MEMBER WITH NO FIGURE CASTS NO VOTE (2026-12-12). E00250 sets its segments across and its
    # revenue by kind down: read down, the construction column names civil and building work and
    # 「不動産賃貸」, whose cell there is a dash. That dash made three members to the segments' two,
    # and the company was served as its construction column (which equals its tagged contract
    # revenue) with real-estate leasing at 0, in place of its two segments. A dash still stands as
    # a figure of the reading chosen; it only does not decide the choice.
    #
    # A READING WHOSE SPLIT A LABELLED LINE STATES BEFORE ONE THAT EARNED ITS METRIC BY VALUE, in
    # Japan. E04329 sets its products down the rows inside its segment columns, and its
    # 外部顧客への売上高 row adds its four segments up to the company's revenue. Read down, its
    # shipping column (eleven products, five with a figure) equals a figure the filing tags, and
    # outnumbering the segments it was served as the company's split; E01652, E31216 and E00434
    # the same way, products or sales offices for segments (the tagged-split check's disputes,
    # 2026-12-19). A row labelled as its metric is the filing saying what the line is; a column
    # named for a segment that happens to equal a tag is a coincidence of value.
    def votes(p: tuple[list[SegmentFact], list[SegmentFact]]) -> tuple[bool, int]:
        named = labelled.get(id(p[0]), False) and not vocabulary.spaced
        return named, len({f.member_code for f in p[0] if f.value})

    core, kept = max(pairs, key=votes, default=([], []))
    if other:
        rest = [p for p in pairs if p[0] is not core and any(f.partition_id for f in p[0])]
        if not rest:
            return [], False
        core, kept = rest[0]
    return [*core, *kept] if core else [], False


def _labelled_split(
    core: Sequence[SegmentFact], lines: Sequence[Line], vocabulary: NoteVocabulary
) -> bool:
    """A placed metric of the reading is one a line of it is labelled with (外部顧客への売上高
    for revenue): the filing names the line, rather than its sum equalling a tag."""
    placed = {f.metric_code for f in core if f.partition_id}
    named = {_metric(line.label, (), vocabulary) for line in lines if len(line.members) >= 2}
    return bool(placed & named)


def count_places(facts: Sequence[SegmentFact], prefix: str, vocabulary: NoteVocabulary) -> int:
    """How many of the members are names the vocabulary knows as places."""
    names = {f.member_code.removeprefix(prefix) for f in facts}
    return sum(_kind_of_member(n, vocabulary) == "geography" for n in names)


def _mostly_places(facts: Sequence[SegmentFact], prefix: str, vocabulary: NoteVocabulary) -> bool:
    """More than half the members are names the vocabulary knows as places."""
    names = {f.member_code.removeprefix(prefix) for f in facts}
    return 2 * count_places(facts, prefix, vocabulary) > len(names)


#: A footnote marker glued to a European name: `EMEA1`, `Asien3`, `Europai`, `Nordamerikaii`. No
#: word boundary follows the place word, so no place pattern matched it.
_GLUED_MARKER = re.compile(r"(?<=[^\W\d_])(?:\d{1,2}|i{1,3})\)?$")


def _kind_of_member(name: str, vocabulary: NoteVocabulary) -> str | None:
    """The kind a member name implies, from the vocabulary's member patterns, or None. A European
    name is also tried without a glued footnote marker; the name itself is stored unchanged."""
    bare = member_name(name, vocabulary.spaced)
    if vocabulary.spaced:
        # Bekaert's `from Belgium`, GSK's `UK (the Group's country of domicile)`.
        bare = re.sub(r"\s*\([^)]*\)?$", "", _FROM.sub("", bare)) or bare
    forms = (bare, _GLUED_MARKER.sub("", bare)) if vocabulary.spaced else (bare,)
    return next(
        (m.kind for m in vocabulary.members for form in forms if re.search(m.pattern, form)),
        None,
    )


def _hits(line: Line, anchors: Sequence[Anchor], scale: float) -> list[Anchor]:
    """The tagged figures a line's total, or its members' sum, comes to.

    A FIGURE OF ZERO ANCHORS NOTHING. A line of zeros sums to 0, and so does a revenue concept a
    filer tags 0 (E04768's FY2019 report): matched, they placed a split of zeros, and as the first
    table to state the year it then kept the year from the real one (国内 ¥130,236 m, 海外
    ¥15,600 m). The SEC parser refuses a revenue total of zero for the same reason."""
    member_sum = sum(v for _, v in line.members) * scale
    total = None if line.total is None else line.total * scale
    # One unit for each member's truncation, and one more for the tagged figure's own rounding.
    sum_slack, total_slack = scale * (len(line.members) + 1), scale * 2
    return [a for a in anchors if a.value != 0
            and ((total is not None and _close(total, a.value, total_slack))
                 or _close(member_sum, a.value, sum_slack))]  # fmt: skip


def _total_by_value(line: Line, scale: float) -> Line | None:
    """The line with its last member taken as its total, when that member is the largest of three
    or more and equals the sum of the others and the line's adjustments. None otherwise.

    LAST AND LARGEST, because a statement satisfies the equality by its own identities: EQT's
    income statement, read down its `Justerad total` column, has `Summa intäkter` equal to the
    sum of every cost and result line below it. A total closes its line, and it is larger than
    any of its parts."""
    if len(line.members) < 3:
        return None
    *rest, (_, value) = line.members
    others = sum(v for _, v in rest) + line.adjustment
    if not value or abs(value) < max(abs(v) for _, v in rest):
        return None
    if not _close(value * scale, others * scale, scale * len(line.members)):
        return None
    return replace(line, members=list(rest), total=value)


def _total_by_tag(
    line: Line, anchors: Sequence[Anchor], scale: float, vocabulary: NoteVocabulary
) -> tuple[Line | None, list[Anchor]]:
    """The line with its last member taken as its total, when that member is the largest of three
    or more and equals a figure the filing tags under a concept naming a metric; with those tags.

    A TOTAL BESIDE A SUBTOTAL fails `_total_by_value`: Orkla sets its segments, then a column
    for the portfolio companies they make up, then Hydro Power, Orkla Eiendom, eliminations and
    the group, headed only `Orkla`. Every column read as a member summed to three times the
    company and matched nothing, so its whole segment note was dropped (2026-12-07). The group
    column holds exactly the tagged revenue (68,598 m NOK for 2024). Taken as the total, the
    members are partitioned against it (`assign_partitions`), which places the segments and leaves
    the subtotal unplaced and kept. Measured the same day over each ESEF filer's newest held
    report: 1,666 dropped tables in 515 filers held a cell equal to a tagged figure."""
    if len(line.members) < 3:
        return None, []
    *rest, (_, value) = line.members
    if not value or abs(value) < max(abs(v) for _, v in rest):
        return None, []
    tagged = [
        a
        for a in anchors
        if a.value and _close(value * scale, a.value, scale * 2) and _metric("", [a], vocabulary)
    ]
    if not tagged:
        return None, []
    total = replace(line, members=list(rest), total=value)
    return total, tagged


@dataclass(slots=True)
class _Match:
    line: Line
    anchor: Anchor
    metric: str
    reconciles: bool
    #: Its members reconcile only to a figure the reader derived (a tag less the line's
    #: adjustments), never to one the filing states.
    derived: bool = False
    #: Its own label names its metric, so it did not earn the metric by a coincidence of value.
    labelled: bool = False


def _read_lines(
    lines: Sequence[Line],
    anchors: Sequence[Anchor],
    vocabulary: NoteVocabulary,
    scale: float,
    hint: str | None,
    *,
    axis: str,
    prefix: str,
    to_rounding: bool = False,
    by_tag: bool = False,
    table_period: tuple[str | None, str] | None = None,
) -> tuple[list[SegmentFact], list[SegmentFact]]:
    """The split's facts, and the figures kept beside it: adjustment columns and lines whose metric
    is known but that matched nothing, all unplaced. `table_period` is the period the table's own
    period line states (`_stated_period`)."""
    matched: list[_Match] = []
    unmatched: list[tuple[Line, str]] = []
    # Each line's candidate figures, chosen between once the table's period is known.
    pending: list[tuple[Line, str, list[Anchor], float, float, bool]] = []
    for line in lines:
        if len(line.members) < 2:
            continue
        if not any(value for _, value in line.members):
            # A LINE WHOSE MEMBERS ARE ALL NIL STATES NO SPLIT. Foster Electric's segment table
            # bridges segment EBITDA to operating profit with 減価償却費及び償却費 at △4,398 in the
            # consolidated column alone, and states the real line (¥1,145 m, ¥3,182 m, ¥60 m)
            # under その他の項目. The first line to match a metric keeps it, so the bridge line,
            # matching the filer's own negative tag, gave every segment a depreciation of zero.
            continue
        hits = _hits(line, anchors, scale)
        if vocabulary.spaced and line.adjustment:
            # A LINE WHOSE MEMBERS AND ADJUSTMENTS TOGETHER ADD UP TO A TAG is matched by it, as it
            # was while those columns were read as members: Heineken prints no total column, and
            # its regions with `Head Office & Other/Eliminations` add up to its tagged revenue.
            whole = (sum(v for _, v in line.members) + line.adjustment) * scale
            slack = scale * (len(line.members) + len(line.adjustments) + 1)
            hits += [
                a for a in anchors
                if a.value != 0 and a not in hits and _close(whole, a.value, slack)
            ]  # fmt: skip
        tagged: list[Anchor] = []
        if not hits and vocabulary.spaced and line.total is None:
            # A TOTAL NO LABEL NAMES is the member equal to the sum of the others: Signify and MFE
            # head the column with the company's own name, Johnson Matthey's converted page
            # spaces `Total` as `To t a l`. Tried only when the line reconciles to nothing as it
            # stands, so a segment that happens to equal two others is never taken for it.
            found = _total_by_value(line, scale)
            if found is None and by_tag:
                found, tagged = _total_by_tag(line, anchors, scale, vocabulary)
            if found is not None:
                line, hits = found, tagged or _hits(found, anchors, scale)
        if not hits:
            labelled_only = _metric(line.label, (), vocabulary)
            if labelled_only is not None:
                unmatched.append((line, labelled_only))
            continue
        member_sum = sum(v for _, v in line.members) * scale
        sum_slack = scale * (len(line.members) + 1)
        if line.adjustment and (
            vocabulary.spaced
            or (
                vocabulary.derives_revenue_less_adjustments
                and _metric(line.label, (), vocabulary) in LEARNS_FROM
            )
        ):
            # SEGMENTS STATED BEFORE THEIR ELIMINATIONS add up to the total less them (Inditex's
            # three segments sum €40,107 m beside intersegment (243) and a total of €39,864 m).
            # The derived figure is offered beside the tagged one, never instead of it: only the
            # members' own sum can choose it. IN JAPAN, ON THE REVENUE LINE ALONE, where the
            # adjustment column carries revenue of its own: オムロン's 消去調整他 holds ¥17,207 m of
            # external sales and キヤノン's その他及び全社 ¥144,682 m, so their segments add up to
            # revenue less it.
            hits += [
                replace(a, value=a.value - line.adjustment * scale)
                for a in hits
                if _close(member_sum, a.value - line.adjustment * scale, sum_slack)
            ]
        labelled = _metric(line.label, (), vocabulary)
        # A LINE NAMED BY NO LABEL OF ITS OWN must earn its metric by arithmetic: its members sum
        # to a fact whose concept names that metric. A total cell alone is any 計 in the table.
        summed = [a for a in hits if _close(member_sum, a.value, sum_slack)] or tagged
        metric = _concept_decides(labelled, summed, vocabulary) or labelled
        metric = metric or _metric(line.label, summed, vocabulary)
        if tagged and metric != _metric("", tagged, vocabulary):
            # A total found by its tag must be the tag of the line's own metric: a revenue line
            # whose last column happens to equal the tagged other income is not other income.
            continue
        if (
            metric is None
            and vocabulary.spaced
            and summed
            and _role(line.label, vocabulary) == "total"
        ):
            # THE TOTAL LINE OF A CROSS-TAB is the whole company along the other axis: VBG sets
            # its countries as rows and its segments as columns, and the `Koncernen` column is its
            # revenue by country. It earns its metric by arithmetic, as an unlabelled line does.
            metric = _metric("", summed, vocabulary)
        metric = metric or (hint if not line.label and summed else None)
        if metric is None:
            continue
        # THE LINE'S OWN PRINTED TOTAL NAMES ITS FIGURE before the members' sum does. Kansai
        # Paint's FY2018 depreciation sums to 13,173 百万円 beside a printed total of 13,176, the
        # figure it tags for that year; the nearest tag to 13,173 was FY2019's current income tax,
        # 13,172, so the year was filed as FY2019, displacing the FY2019 table (2026-12-12). Only
        # a figure the members also reconcile to: segments stated before their eliminations add up
        # to the derived figure, not to the printed total. A printed figure, truncated or rounded
        # to the table's unit, is less than one unit from its tag. NOT IN A LINE OF SEVERAL PERIODS:
        # a UK filer sets 2024 and 2023 side by side, its last total is 2023's 3,989.5, and the
        # 2024 split (3,988.3, tagged so) was dated 2023 by it (the gate, 2026-12-12).
        printed = line.total * scale if line.total is not None and not line.periods else None
        stated = [
            a for a in hits
            if printed is not None and abs(printed - a.value) < scale
            and _close(member_sum, a.value, sum_slack)
        ]  # fmt: skip
        pending.append((line, metric, stated or hits, member_sum, sum_slack, labelled == metric))

    def own(a: Anchor, metric: str) -> bool:
        return _metric("", [a], vocabulary) == metric

    # A TABLE STATES ONE PERIOD, named by the lines whose figure carries their own metric's tag
    # (revenue's NetSales). Every other figure a line adds up to is a coincidence of value: any
    # untagged fact of the filing is an anchor, and E00130's FY2023 capex (¥70 m with its
    # adjustment) equals both its raw materials at 2023-03-31 and its FY2022 non-operating
    # expenses, while its FY2022 depreciation equals its FY2023 rents. Such a line takes the
    # table's period, its value standing: its members do add up to it. A table whose own figures
    # name several periods names none, and its lines keep what they matched.
    named = [a for _, metric, pool, _, _, _ in pending for a in pool if own(a, metric)]
    spans = {(a.start, a.end) for a in named if a.start is not None}
    ends = {a.end or a.instant for a in named}
    span: tuple[str | None, str | None] | None = next(iter(spans)) if len(spans) == 1 else None
    table_end = next(iter(ends)) if len(ends) == 1 else None
    if table_period is not None:
        # ITS PERIOD LINE NAMES THE TABLE'S PERIOD, even where no figure of a metric's own tag
        # matched. E00566's FY2016 report dates its prior year 2014-04-01..2015-03-31 in its XBRL
        # and 「自平成27年4月1日 至平成28年3月31日」 above the table; its figures equal the
        # misdated tags, and the year was stored a year early.
        table_end = table_period[1]
        span = table_period if table_period[0] is not None else span

    for line, wanted, pool, member_sum, sum_slack, labelled_line in pending:
        # ITS OWN FIGURE FIRST, THEN A FLOW OVER A PERIOD AND A STOCK AT A DATE, then the
        # nearest. AFRY's 2023 segments' EBIT adds up to 2,325 m SEK, its contract assets at
        # 2022-12-31 to the krona, and its own figure (the tagged EBIT less `Koncern gemensamt`)
        # was equally close.
        anchor = min(
            pool,
            key=lambda a: (
                not own(a, wanted),
                (a.instant is not None) != (wanted in STOCKS),
                abs(member_sum - a.value),
            ),
        )
        if not own(anchor, wanted):
            if wanted in STOCKS and table_end is not None:
                anchor = replace(anchor, start=None, end=None, instant=table_end)
            elif wanted not in STOCKS and span is not None:
                anchor = replace(anchor, start=span[0], end=span[1], instant=None)
        derived = not any(a.value == anchor.value for a in anchors)
        matched.append(
            _Match(
                line,
                anchor,
                wanted,
                _close(member_sum, anchor.value, sum_slack),
                derived,
                labelled_line,
            )
        )
    if not matched:
        return [], []

    def non_positive(m: _Match) -> bool:
        """A REVENUE SPLIT TOTALLING ZERO OR LESS IS NOT A SPLIT OF THE COMPANY, the rule SEC's
        reader has kept since 2026-11-21 (`segments`). Quilter's FY2022 revenue,
        investment returns on policyholder funds included, is a tagged -3,527 m, and its three
        segments add up to it exactly: placed, it was served as a split of a negative company.
        Its members are kept, unplaced, and teach no other line its split. Revenue and total income
        only: segment profit legitimately reconciles to a loss. A placed split sums to its anchor,
        so the anchor's sign is the split's."""
        return m.metric in LEARNS_FROM and not m.anchor.value > 0

    # ONE LINE PER (metric, period): the one whose members reconcile, else the first. Toyota's 計
    # row (with intersegment sales) totals to the same 連結 figure as its external-revenue row.
    # A LINE THAT RECONCILES ON ITS OWN FIGURES before one that reconciles only through its
    # adjustments: Mondi prints its segments' revenue before the intersegment elimination (2,251,
    # 3,964, 1,317 and (116)) above its external revenue (2,229, 3,927, 1,260), both coming to the
    # tagged €7,416 m, and the external split is the one served since the reader began (the gate,
    # 2026-12-12). THEN A LINE LABELLED AS ITS METRIC before one that earned it by a coincidence of
    # value: a filer tags a product line under an extension whose name holds `Revenue`, and a
    # table disaggregating revenue by product within each segment states that line in one segment
    # alone. E04329 served its アグリ事業 (¥230 m, an extension `RevenueFromOther…`) as its revenue
    # split, three segments at zero, above 外部顧客への売上高 (¥39,614 m); E02978
    # served ¥14 m of bitcoin revenue above ¥8,905 m (2026-12-13). THE LABEL COMES LAST:
    # - after the adjustments: ranked first, `Total net sales` (labelled, adding up only with its
    #   eliminations) beat `Net sales to third-parties` in 45 European reports;
    # - after a tag naming the metric: E02643 labels its gross trading volume 売上高 (¥923 bn,
    #   `TotalTradingTransactionsIFRS`) beside 外部顧客からの収益 (¥739 bn, `RevenueIFRS`), which
    #   the label rule does not read; and 529900NN7SOJ5QG82X67's 2024 regions had matched its
    #   current assets.
    # BOTH ONLY BETWEEN LINES ON A FIGURE THE FILING STATES: between lines adding up only through
    # their adjustments, the table's order stands. AFRY's `Försäljning till externa kunder` comes
    # before `Nettoomsättning`, its segments' sales with the internal ones, and the label served
    # the gross line. AND THE LABEL ONLY WHERE IT NAMES EXTERNAL REVENUE: Japan's rule reads
    # 外部顧客への売上高, while Europe's also reads totals (`Nettoomsättning`, `Totale ricavi`),
    # often the line before eliminations, so there it decides nothing. Ranked, it served
    # 8156002878BDF0EE4348's `Totale ricavi` with its eliminations placed as a member (the gate,
    # 2026-12-13).
    chosen: dict[tuple[str, str | None, str | None], _Match] = {}
    beaten: list[_Match] = []
    external_label = not vocabulary.spaced

    # NOT THE LINE NEAREST ITS FIGURE: where a table's elimination column is read as a member, the
    # gross line adds up exactly to its printed total while the external line, summed from rounded
    # figures, misses by a unit. Ranked by closeness, ASSA ABLOY's, Aker Solutions' and Lerøy's
    # gross lines beat their external ones; it would only have served Burberry's £2,461 m
    # external revenue over its £2,462 m segment line (the gate, 2026-12-21).
    def rank(m: _Match) -> tuple[bool, bool, bool, bool]:
        stated = not m.derived
        return (
            m.reconciles,
            stated,
            stated and own(m.anchor, m.metric),
            stated and external_label and m.labelled,
        )

    for m in matched:
        key = (m.metric, m.anchor.end or m.anchor.instant, m.anchor.start)
        prior = chosen.get(key)
        if prior is None or rank(m) > rank(prior):
            if prior is not None:
                beaten.append(prior)
            chosen[key] = m
        else:
            beaten.append(m)

    def partitions_of(m: _Match) -> dict[str, int]:
        members = [(f"{prefix}{name}", value * scale) for name, value in m.line.members]
        if (to_rounding or vocabulary.exact) and m.anchor.value:
            slack = scale * (len(members) + 1)
            return assign_partitions(members, m.anchor.value, slack / abs(m.anchor.value))
        return assign_partitions(members, m.anchor.value)

    # THE SPLIT IS LEARNED FROM REVENUE AND APPLIED TO THE REST of the same table and period end:
    # segment profit and assets reconcile to nothing by design (unallocated costs, corporate
    # assets), so on their own they would place no member at all. A BANK THAT STATES ITS SPLIT AS
    # TOTAL INCOME has no revenue line, so the split is learned from that (the user's decision of
    # 2026-11-27: classification reads total income like revenue), and revenue keeps precedence.
    learned: dict[str | None, dict[str, int]] = {}
    for learned_from in LEARNS_FROM:
        for m in chosen.values():
            if m.metric == learned_from and not non_positive(m):
                learned.setdefault(m.anchor.end or m.anchor.instant, partitions_of(m))

    facts: list[SegmentFact] = []
    kept: list[SegmentFact] = []
    for m in chosen.values():
        period_end = m.anchor.end or m.anchor.instant
        if period_end is None:
            continue
        if m.anchor.start is not None:
            period_type = period_type_for(m.anchor.start, period_end)
            if period_type is None:
                continue
        else:
            period_type = "instant"
        partitions = partitions_of(m)
        inherited = False
        if non_positive(m):
            partitions = dict.fromkeys(partitions, 0)
        elif not any(partitions.values()) and period_end in learned:
            partitions = {code: learned[period_end].get(code, 0) for code in partitions}
            inherited = True
        for name, value in m.line.members:
            code = f"{prefix}{name}"
            facts.append(
                SegmentFact(
                    axis=axis,
                    member_code=code,
                    metric_code=m.metric,
                    period_type=period_type,
                    period_start=m.anchor.start or period_end,
                    period_ending=period_end,
                    value=value * scale,
                    currency=m.anchor.currency,
                    parent_axis=None,
                    parent_member=None,
                    reconciled_to=m.anchor.value if partitions[code] and not inherited else None,
                    partition_id=partitions[code],
                )
            )
        # AN ADJUSTMENT IS A FIGURE THE FILING STATES, kept beside the split and never in it (the
        # user, 2026-12-12): Japan Tobacco's 消去 of its intersegment revenue, an `Eliminations`
        # column. The XBRL lanes keep the same facts as members at partition 0.
        kept += _unplaced(
            [(n, v) for n, v in m.line.adjustments if n and f"{prefix}{n}" not in partitions],
            axis=axis, prefix=prefix, metric=m.metric, period_type=period_type,
            start=m.anchor.start or period_end, end=period_end, scale=scale,
            currency=m.anchor.currency,
        )  # fmt: skip
    # THE SECOND REVENUE LINE IS KEPT AS ITS OWN METRIC (the user, 2026-12-13): only one line a
    # metric and period can be a figure, and the one beaten above was dropped. Toyota's 計 row,
    # Mondi's revenue before its intersegment elimination and Aena's total segment revenue are each
    # the served line with the segments' sales to one another added, and are stored as such.
    served_revenue = {
        (m.anchor.end or m.anchor.instant, m.anchor.start): m
        for m in chosen.values()
        if m.metric == "revenue"
    }
    # A ROW EQUAL TO THE SERVED REVENUE PLUS THE ONE LINE BETWEEN THEM, segment by segment, is
    # that revenue with the intersegment sales added: Toyota's 計 under 外部顧客への営業収益 and
    # セグメント間の内部営業収益又は振替高. Its members add up to no tagged figure, so it matched
    # nothing and would otherwise be dropped. The arithmetic is the evidence, not the label: a row
    # smaller than the revenue anywhere (a gross profit under a cost line) is turned away below.
    # It is tried before a beaten line, whose only evidence is being no smaller.
    second: list[tuple[Line, _Match]] = []
    for served in served_revenue.values():
        at = next((n for n, line in enumerate(lines) if line is served.line), None)
        if at is not None and at + 2 < len(lines) and _adds(served.line, *lines[at + 1 : at + 3]):
            second.append((lines[at + 2], served))
    second += [
        (b.line, served_revenue[p])
        for b in beaten
        if b.metric == "revenue"
        and (p := (b.anchor.end or b.anchor.instant, b.anchor.start)) in served_revenue
    ]
    stored: set[tuple[str | None, str | None]] = set()
    for line, served in second:
        period = (served.anchor.end or served.anchor.instant, served.anchor.start)
        if period[0] is None or period in stored or not _total_of(line, served.line):
            continue  # one second line a period: a key once
        start = served.anchor.start or period[0]
        found_type = period_type_for(start, period[0]) if served.anchor.start else "instant"
        if found_type is None:
            continue
        stored.add(period)
        kept += _unplaced(
            [*line.members, *((n, v) for n, v in line.adjustments if n)],
            axis=axis, prefix=prefix, metric=REVENUE_INCLUDING_INTERSEGMENT,
            period_type=found_type, start=start, end=period[0], scale=scale,
            currency=served.anchor.currency,
        )  # fmt: skip
    # A LINE WHOSE METRIC THE READER KNOWS BUT THAT MATCHES NO TAGGED FIGURE is kept too, unplaced
    # (the user, 2026-12-12), dated by the lines of its table that did match: a table states one
    # period, so a stock is a balance at its end and a flow covers its one duration. A table
    # whose lines matched several periods dates nothing, and its rows stay printed only.
    #
    # A COLUMN OF A STACKED TABLE STATES ONE PERIOD OF ITS OWN (`_stacked`): 富士フイルム sets
    # two years across, and its segments' operating profit, which matches no tagged figure (the
    # company's adds 全社費用等), is dated by the revenue its own column matched.
    known = {(f.metric_code, f.period_type, f.period_ending) for f in [*facts, *kept]}
    currency = next(iter(chosen.values())).anchor.currency
    for line, metric in unmatched:
        dating = list(chosen.values())
        if line.column is not None:
            dating = [m for m in dating if m.line.column == line.column]
        ends = {m.anchor.end or m.anchor.instant for m in dating}
        durations = {(m.anchor.start, m.anchor.end) for m in dating if m.anchor.start}
        if len(ends) == 1 and (end := next(iter(ends))) is not None:
            if metric in STOCKS:
                period_type, start = "instant", end
            elif len(durations) == 1:
                start = next(iter(durations))[0] or end
                found_type = period_type_for(start, end)
                if found_type is None:
                    continue
                period_type = found_type
            else:
                continue
            if (metric, period_type, end) in known and metric == "revenue":
                beside = next(
                    (m for m in chosen.values() if m.metric == "revenue" and m.anchor.end == end),
                    None,
                )
                if beside is None or not _total_of(line, beside.line):
                    continue
                metric = REVENUE_INCLUDING_INTERSEGMENT
            if (metric, period_type, end) in known:
                continue
            known.add((metric, period_type, end))
            kept += _unplaced(
                [*line.members, *((n, v) for n, v in line.adjustments if n)],
                axis=axis, prefix=prefix, metric=metric, period_type=period_type, start=start,
                end=end, scale=scale, currency=currency,
            )  # fmt: skip
    return facts, kept


def _adds(first: Line, second: Line, total: Line) -> bool:
    """Whether `total` is `first` plus `second` for every segment, to the table's last digit (a
    segment with no intersegment sales prints `-` in the line between, read as nothing)."""
    a, b, t = dict(first.members), dict(second.members), dict(total.members)
    if len(t) < 2 or t.keys() != a.keys():
        return False
    return all(abs(t[k] - a[k] - b.get(k, 0.0)) <= 1 for k in t)


def _total_of(line: Line, served: Line) -> bool:
    """Whether `line` is the `served` revenue line with each segment's sales to the others added:
    the same segments, none smaller, at least one larger. Intersegment sales are never negative, so
    a line that is smaller anywhere is some other figure and is not called this."""
    mine, theirs = dict(line.members), dict(served.members)
    if len(mine) < 2 or mine.keys() != theirs.keys():
        return False
    return all(mine[k] >= theirs[k] for k in mine) and any(mine[k] > theirs[k] for k in mine)


def _unplaced(
    members: Sequence[tuple[str, float]],
    *,
    axis: str,
    prefix: str,
    metric: str,
    period_type: str,
    start: str,
    end: str,
    scale: float,
    currency: str | None,
) -> list[SegmentFact]:
    """Figures kept beside a split, never in it: partition 0, reconciled to nothing."""
    return [
        SegmentFact(
            axis=axis,
            member_code=f"{prefix}{name}",
            metric_code=metric,
            period_type=period_type,
            period_start=start,
            period_ending=end,
            value=value * scale,
            currency=currency,
            parent_axis=None,
            parent_member=None,
            reconciled_to=None,
            partition_id=0,
        )
        for name, value in members
    ]


def anchors_of(
    facts: Iterable[tuple[str, str, str | None, float]],
    contexts: Mapping[str, tuple[str | None, str | None, str | None]],
    currencies: Mapping[str, str | None],
) -> list[Anchor]:
    """`(concept, context, unit, value)` of NON-DIMENSIONAL contexts -> anchors. A context the map
    does not hold (a dimensional one, a non-consolidated one) is not consolidated and anchors
    nothing; neither does a unit that is not money."""
    out: list[Anchor] = []
    for concept, context, unit, value in facts:
        period = contexts.get(context)
        currency = currencies.get(unit) if unit else None
        if period is None or currency is None or not math.isfinite(value):
            continue
        start, end, instant = period
        out.append(Anchor(concept, value, start, end, instant, currency))
    return out
