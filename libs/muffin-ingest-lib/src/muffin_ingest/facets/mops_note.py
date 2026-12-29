"""Taiwan's segment note: the IFRS 8 tables of a MOPS annual report (Phase 6c step 8b).

WHY. Taiwan's XBRL report carries no segment note (measured 2026-11-28 on 2330, 2317, 2308 and
1301), but the Chinese consolidated annual report (`<yyyy>04_<code>_AI1.pdf`) prints it as text, and
its tables add up to revenue. On 2026-12-13, 156 of the 163 Taiwanese equities over $2 bn held no
split ($2.03 T).

THE POSITIONS ARE CHINA'S, THE WORDS ARE NOT. This module reads the text items `cn_pdf.page_items`
gives, banded into lines by `cn_note`'s primitives, and hands each table to `segment_note.read_grid`
with the `mops` vocabulary, as `cn_note` does for China. It is its own module so that China's reader
is untouched: Taiwan differs in what a year looks like (ROC `114年度` is 2025), in its total and
adjustment words (`合計`, `合併`, `總計`, `調整及銷除`, `沖銷數`), in printing a `$` before a
column's first figure, and in a second table shape.

TWO SHAPES, measured on the FY2025 reports of Formosa Plastics, Hon Hai and Delta:
  - SEGMENTS AS COLUMNS, the total last: the operating-segment table. Its header can wrap above and
    below the line holding the total (`調整` over `及銷除`; `電源及零組件` over `事業群`), and its
    year and unit can sit in the label column's header cell (Hon Hai: `114年1月1日至12` over
    `月31日(百萬元)`);
  - MEMBERS AS ROWS, YEARS AS COLUMNS: the product and geography tables. A year column can split
    into metrics (Hon Hai: `收入` and `非流動資產` under each year), or the rows can fall into
    sections (Formosa: `來自外部客戶收入:` then `非流動資產:`), each ending in `合計`. Only the
    newest year's columns are read, and each block is anchored on its own total row.

WHAT THE FIRST GATE MISSED (2026-12-14). Over 30 large companies' FY2025 reports, the reader
placed a split for 9; the rest set the same two shapes in other type, each rule below written for
one of them and tested on its pages: a metric named on the lines above a table, or only in its
caption; totals printed with no label; headers set as distributed text, wrapped over up to four
lines, or printed in two halves; years spread across the page; revenue beside balance dates; and
the revenue note (`收入之細分`) where a one-segment company states its regions. After them, 28.

THE FINANCIAL HOLDING COMPANIES (2026-12-26) state net revenue (`淨收益`), not revenue, by segment.
Fourteen of them are worth 290 billion US dollars. Their tables are as clean as any, and none was
read: headings of eight-point type run together where columns stand 6 pt apart, a dash was a column
of its own, a bracket stood at the far edge of its cell. Each rule below names its company.

THE UNIT. A table's own unit (`(百萬元)` in its header) applies to that table only: Hon Hai's
product table is in millions and its geography table, which states none, in the report's 仟元. A
`單位：…` line carries to later tables, and the report's first one is the default. A unit wrong
by a factor is put right afterwards against stored revenue (`cninfo.rescale_misstated_units`).
"""

from __future__ import annotations

import datetime as dt
import re
import unicodedata
from collections import Counter
from collections.abc import Callable, Collection, Iterator, Sequence
from dataclasses import dataclass, replace

from muffin_ingest.facets import cn_note
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.cn_note import Item, Joined, NoteResult, places_of, text_of
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.facets.segments import SegmentFact

PREFIX = "mops:"
CURRENCY = "TWD"
#: The axis each kind of table is written to (`market.segment_axis` rows).
AXES = {"business": "mops:部門", "product": "mops:產品別", "geography": "mops:地區別"}

#: A page worth itemising: it names the note (spaces removed) and carries a total. A company with
#: one segment may state its split only in the revenue note (IFRS 15's 收入之細分): Wiwynn's regions
#: and products are there and nowhere else.
_PAGE_HINT = re.compile(
    r"部門資訊|營運部門|應報導部門|產品別|地區別|地區資訊|主要產品|收入之細分|客戶合約之收入"
)
_TOTAL_HINT = re.compile(r"合計|合併|總計")
#: A header's total column.
_TOTAL = re.compile(r"^(?:金控)?(?:合計|合併|總計)數?$")
#: The note's heading as a line of its own: `十四、部門資訊`, `(三)部門資訊`, `(四)產品別資訊`,
#: `(四十)營運部門`, `三九、營運部門資訊`, matched with the spaces removed.
_ENUM = (
    r"(?:[(（]\s*(?:[一二三四五六七八九十]{1,3}|\d{1,2})\s*[)）]"
    r"|[一二三四五六七八九十]{1,3}\s*、|\d{1,2}\s*[、.\uff0e])"
)
_NOTE_HEADING = re.compile(rf"^{_ENUM}\S{{0,30}}$")
#: A numbered heading: it ends the table above it.
_HEADING_LINE = re.compile(rf"^{_ENUM}")
#: A heading's level, by how it is numbered: `十四、` over `(一)` over `1.` over `(1)`.
_LEVELS = (
    (re.compile(r"^[一二三四五六七八九十]{1,3}\s*、"), 1),
    (re.compile(r"^[(（]\s*[一二三四五六七八九十]{1,3}\s*[)）]"), 2),
    (re.compile(r"^\d{1,2}\s*[、.\uff0e]"), 3),
    (re.compile(r"^[(（]\s*\d{1,2}\s*[)）]"), 4),
)
#: A unit line, `單位：新台幣仟元`, and a unit in a table's own header, `(百萬元)`.
#: Or a page's header saying it in words: MediaTek's `(金額除另予註明外,均以新台幣仟元為單位)`.
_UNIT = re.compile(
    r"單位\s*[:：]\s*(新台幣|新臺幣|台幣|臺幣|美金|美元|人民幣|港幣)?\s*(仟元|千元|百萬元|萬元|億元|元)"
    r"|以\s*(新台幣|新臺幣|台幣|臺幣|美金|美元|人民幣|港幣)?\s*(仟元|千元|百萬元|萬元|億元|元)\s*為單位"
)
_UNIT_CELL = re.compile(r"[(（]\s*(?:新台幣|新臺幣)?\s*(仟元|千元|百萬元|萬元|億元)\s*[)）]")
_SCALE = {"元": 1.0, "仟元": 1e3, "千元": 1e3, "萬元": 1e4, "百萬元": 1e6, "億元": 1e8}
_FOREIGN = frozenset({"美金", "美元", "人民幣", "港幣"})
#: A year: ROC (`114年`, `民國114年`) or Gregorian (`2025年`).
_YEAR = re.compile(r"(?<!\d)(\d{2,4})\s*年")
_YEAR_CELL = re.compile(r"^(?:民國)?(\d{2,4})\s*年(?:度)?$")
#: A piece of a balance date set beside a header's years: `12`, `月`, `31`, `日`, `114.12.31`.
_DATE_PIECE = re.compile(r"^(?:\d{1,2}\s*[月日]?|[月日]|\d{2,4}\.\d{1,2}\.\d{1,2})$")
_DATE = re.compile(r"(?<!\d)\d{2,4}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日")
#: A balance date in dots, `114.12.31`: Allis Electric heads its non-current assets with it, under
#: the revenue table. It reads as a figure, so a line of them ends a block of rows explicitly.
_DOTTED_DATE = re.compile(r"(?<![\d.])\d{2,4}\.\d{1,2}\.\d{1,2}(?![\d.])")
#: A date line that still covers a year: `114年1月1日至12月31日`, `114年度`.
_COVERS_YEAR = re.compile(r"年\s*度|至")
#: A footnote mark inside a label: `部門損益(註)`, `(註1)`.
_FOOTNOTE = re.compile(r"[(（]\s*註\s*\d*\s*[)）]")
#: Labels naming revenue from outside the group: where a table states one, a gross row beside it
#: (with intersegment sales) is not anchored.
_EXTERNAL = re.compile(r"來自外部客戶|外部收入|外部客戶收入|對外")

#: A money token: a figure, or a piece of one, possibly with a `$` the typesetting put before it.
_MONEY = re.compile(r"^\(?\$?\(?-?[\d,]*(?:\.\d+)?\)?$")
_CJK = re.compile(r"[㐀-鿿豈-﫿]")


def _units(text: str) -> Iterator[re.Match[str]]:
    """The unit lines of a text that say what a TABLE's figures are in.

    SINGLE DOLLARS ARE ONLY EVER PER SHARE: `基本每股盈餘(單位:元)`, `(單位:新台幣元)基本每股盈餘`,
    `每股加權平均公平價值(單位:元)`. The accounts are in thousands, by the rule for issuers'
    reports, so a segment table read in dollars is a thousand times too small: Longchen's 2021
    revenue was stored as 57 million for 57 billion, and Micro-Star's 2013 and Parade's 2014 to
    2017 after it. Of 6,436 stored splits on 2026-12-29, none in single dollars was right."""
    for m in _UNIT.finditer(text):
        if (m.group(2) or m.group(4)) != "元":
            yield m


def _unit_scale(m: re.Match[str]) -> float | None:
    """A unit line's scale; None for a foreign currency's."""
    currency, unit = (m.group(1), m.group(2)) if m.group(2) else (m.group(3), m.group(4))
    return None if currency in _FOREIGN else _SCALE[unit]


def _year(text: str) -> int | None:
    """The Gregorian year a text names first: ROC years (two or three digits) are +1911."""
    m = _YEAR.search(text)
    if m is None:
        return None
    n = int(m.group(1))
    if 1900 <= n <= 2100:
        return n
    if 80 <= n <= 200:
        return n + 1911
    return None


def _tidy(text: str) -> str:
    """Spaces between two CJK characters removed: `收 入 (百 萬 元)` is `收入(百萬元)`."""
    out = []
    for i, ch in enumerate(text):
        if ch.isspace():
            prev = text[i - 1] if i else ""
            nxt = text[i + 1] if i + 1 < len(text) else ""
            if (_CJK.match(prev) or prev in "()（）") and (_CJK.match(nxt) or nxt in "()（）"):
                continue
        out.append(ch)
    return "".join(out).strip()


def items(raw: Sequence[object]) -> list[Item]:
    """`cn_pdf.page_items` output as `cn_note` items, with Taiwan's typesetting taken out.

    An item can hold a `$` and a figure (`$ 61,808,562`), two figures (`(10,726,968) 175,411,403`),
    or a bracket and a `$` (`($`, before `1,194,106)`): split into tokens at their share of the
    item's width, every `$` dropped. Any other item keeps its text, with the spaces of letter-spaced
    CJK removed."""
    out: list[Item] = []
    for it in cn_note._items(raw):
        tokens = list(re.finditer(r"\S+", it.s))
        if len(tokens) > 1 and all(_MONEY.match(t.group()) for t in tokens):
            width = (it.end - it.x) / max(len(it.s), 1)
            for t in tokens:
                s = t.group().replace("$", "")
                if s:
                    out.append(Item(s, it.x + width * t.start(), it.y, it.x + width * t.end()))
            continue
        s = it.s.replace("$", "") if _MONEY.match(it.s) else _tidy(it.s)
        if s:
            out.append(Item(s, it.x, it.y, it.end))
    return out


def _merged(line: list[Item]) -> list[Item]:
    """A line with the pieces a single cell was set in joined: an opening bracket and the figure it
    opens (`(` `1,194,106)`), a year and its `年度` (`114` `年度`), and letter-spaced single
    characters of a header (`合` `計`, `調` `整`)."""
    out: list[Item] = []
    for n, item in enumerate(line):
        prev = out[-1] if out else None
        if prev is not None:
            gap = item.x - prev.end
            joined = prev.s + item.s
            if (
                # Unimicron sets the bracket 28 pt before its figure (`(` then `72,531)`), and
                # Chunghwa both brackets apart from it (`(` `309,622` `)`), SinoPac the first one
                # at the cell's left edge: with the second one there, any distance is the cell's.
                (
                    prev.s == "("
                    and (gap <= 45 or (n + 1 < len(line) and line[n + 1].s == ")"))
                    and re.match(r"^-?[\d,]+(?:\.\d+)?\)?$", item.s)
                )
                or (item.s == ")" and gap <= 10 and re.match(r"^\(-?[\d,]+(?:\.\d+)?$", prev.s))
                or (gap <= 4 and re.fullmatch(r"\d{2,4}", prev.s) and item.s in ("年", "年度"))
                or (
                    gap <= 12
                    and len(prev.s) <= 3
                    and len(item.s) <= 3
                    and _CJK.fullmatch(prev.s[-1])
                    and _CJK.fullmatch(item.s[0])
                    and not any(_MONEY.match(i.s) and any(c.isdigit() for c in i.s) for i in line)
                )
            ):
                places = (*places_of(prev), *places_of(item))
                out[-1] = Joined(joined, prev.x, prev.y, item.end, places)
                continue
        out.append(item)
    return out


def lines(raw: Sequence[object]) -> list[list[Item]]:
    return [_merged(ln) for ln in cn_note._lines(items(raw))]


def _is_figure(item: Item) -> bool:
    return item.s in cn_note._NIL or bool(cn_note._FIGURE.match(item.s))


def _has_figures(line: Sequence[Item]) -> bool:
    return any(_is_figure(i) and any(c.isdigit() for c in i.s) for i in line)


@dataclass(slots=True)
class _Column:
    name: str
    centre: float
    left: float
    year: int | None = None
    #: The name came from a sub-header line under the header, which the rows start after.
    from_below: bool = False


# ── Segments as columns ────────────────────────────────────────────────────────────────────────


def _labels_at(rows: Sequence[list[Item]], at: int) -> float | None:
    xs = [i.x for ln in rows[at + 1 : at + 6] if _has_figures(ln) for i in ln if not _is_figure(i)]
    return min(xs) if xs else None


def _header(rows: Sequence[list[Item]], at: int) -> list[_Column] | None:
    """The columns of a segments-as-columns header on line `at`, or None: read from its fragments
    by place, else from its characters by the figure columns under it. Where both read it and count
    different columns, the figures are right: Advantech's `(AS+` stands 27 pt off the centre of
    `及其他` above it and was taken for a column of its own, which took that segment's figures."""
    by_fragments = _header_by_fragments(rows, at)
    by_figures = _header_by_figures(rows, at)
    if by_fragments and by_figures and len(by_fragments) != len(by_figures):
        return by_figures
    return by_fragments or by_figures


#: The caption of a table's two axes, over its label column: `業務別` over `項目` (Cathay).
_CORNER = re.compile(r"(?:業務|部門|產品|地區)別|項目")

#: How far right of a figure column's right edge its header's characters may sit: a distributed
#: label runs to its cell's edge, a few points past the right-aligned figures under it.
_HEADER_PAD = 8.0


#: A page's number at its foot: Darfon's `〜69〜` stands under its first segment's dashes.
_FOLIO = re.compile(r"^[\W_]*\d{1,3}[\W_]*$")


def _is_year_line(line: Sequence[Item]) -> bool:
    """A short line naming a year, any digits in it its year's: `113年度`, or Uni-President's
    `113` `年` `度` spread across the page, whose `113` alone reads as a figure."""
    text = text_of(line)
    if _year(text) is None or len(text) > 24:
        return False
    _, used = _year_cells(line)
    return all(id(i) in used for i in line if any(c.isdigit() for c in i.s))


def _figure_columns(
    rows: Sequence[list[Item]], at: int, limit: int = 8
) -> list[tuple[float, float]]:
    """(left, right) of each figure column in the rows under line `at`: the figures' right edges
    clustered, each column seen in two rows at least."""
    ends: list[tuple[float, float, bool]] = []
    seen = 0
    for line in rows[at + 1 :]:
        if seen >= limit:
            break
        if _is_year_line(line):
            # Chunghwa sets `114年度` under its header, in the label column: a year line ends the
            # scan only past the first figures, where it opens the next table (Uni-President's
            # 2024 halves under its 2025 ones).
            if seen:
                break
            continue
        if not _has_figures(line) or _FOLIO.match(text_of(line)):
            if _HEADING_LINE.match(text_of(line)):
                break
            continue
        seen += 1
        ends += [(i.x, i.end, i.s in cn_note._NIL) for i in line if _is_figure(i)]
    clusters: list[list[tuple[float, float, bool]]] = []
    for x, end, nil in sorted(ends, key=lambda e: e[1]):
        if clusters and end - clusters[-1][-1][1] <= 10:
            clusters[-1].append((x, end, nil))
        else:
            clusters.append([(x, end, nil)])
    spans = [
        (min(x for x, _, _ in c), max(e for _, e, _ in c), all(nil for _, _, nil in c))
        for c in clusters
        if len(c) >= 2
    ]
    # Fubon centres its dashes, 20 pt short of the figures' edge, and U-Ming sets them a point left
    # of the column's shorter figures: no column of their own.
    return [
        (left, right)
        for left, right, nil in spans
        if not (nil and any(a - 6 <= right and left <= b + 6 for a, b, other in spans if not other))
    ]


def _header_by_figures(
    rows: Sequence[list[Item]], at: int, *, total: bool = True
) -> list[_Column] | None:
    """A header set as distributed text, its characters spread across each cell: Chunghwa's `其`
    and `他` stand 45 pt apart and its `他` and `總` were extracted as one item, Unimicron's `台`
    and `灣` 24 pt apart, closer than to the next column's `大`. No gap tells a label's characters
    from its neighbour's, so each goes to the figure column it stands over: the first whose right
    edge, plus `_HEADER_PAD`, lies right of it. An item that fits one column goes whole, its spaces
    kept (`and Others)`).

    The lines just above, right of the label column, hold the first parts of wrapped names, up to
    three: Taiwan Mobile's `有線電視` over `及寬頻`, Advantech's `智能系統` / `事業群` /
    `(iSystem)`. None unless every column gets a name and, with `total`, the last is the total;
    without it, the first half of a header printed in two (`_first_half`)."""
    line = rows[at]
    if _has_figures(line) or (total and not re.search(r"(合計|合併|總計)數?$", text_of(line))):
        return None
    columns = _figure_columns(rows, at)
    if len(columns) < 3:
        return None
    parts = [line]
    for back in (1, 2, 3):
        above = rows[at - back] if at - back >= 0 else []
        if above and not (above := [i for i in above if not _CORNER.fullmatch(i.s)]):
            continue
        text = text_of(above)
        if (
            not above
            or _has_figures(above)
            or above[0].y > parts[0][0].y + 18
            or _year(text) is not None
            or text.endswith((":", "：", "。"))
            or _HEADING_LINE.match(text)
            or any(i.x < columns[0][0] - 30 for i in above)
        ):
            break
        parts.insert(0, above)

    names = _names_over(parts, columns)
    if names is None:
        return None
    if not all(names) or (total and not _TOTAL.fullmatch(names[-1])):
        return None
    return [
        _Column(name, (left + right) / 2, left)
        for name, (left, right) in zip(names, columns, strict=True)
    ]


def _names_over(
    parts: Sequence[Sequence[Item]], columns: Sequence[tuple[float, float]]
) -> list[str] | None:
    """Each figure column's name, from the items over it, top line first: an item that fits one
    column goes whole, its spaces kept (`and Others)`); one spanning two is split into characters,
    each to the column it stands over. Items left of the first column are the label column's. None
    if an item stands right of every column.

    A column ends `_HEADER_PAD` past its figures, or where the next one's begin: Cathay's are 6 pt
    apart."""
    ends = [
        max(right, min(right + _HEADER_PAD, following))
        for (_, right), following in zip(
            columns, [*(left for left, _ in columns[1:]), float("inf")], strict=True
        )
    ]

    def column(centre: float) -> int | None:
        return next((n for n, end in enumerate(ends) if centre <= end), None)

    edge = columns[0][0] - 30
    names = [""] * len(columns)
    for part in parts:
        for item in part:
            whole = column(item.x + 1)
            if whole is not None and whole == column(item.end - 1):
                if item.centre >= edge:
                    names[whole] += item.s.strip()
                continue
            for ch, centre in places_of(item):
                if ch.isspace() or centre < edge:
                    continue
                n = column(centre)
                if n is None:
                    return None
                names[n] += ch
    return names


def _header_by_fragments(rows: Sequence[list[Item]], at: int) -> list[_Column] | None:
    """The columns of a header whose line `at` holds the total, with fragments stacked above it (up
    to two lines) and below it (one line) merged by place. None unless it names at least two
    columns besides the total, and the total is the last."""
    line = rows[at]
    if _has_figures(line) or not any(_TOTAL.fullmatch(i.s) for i in line):
        return None
    labels_at = _labels_at(rows, at)
    fragments = list(line)
    for back in (1, 2):
        if at - back < 0:
            break
        above = rows[at - back]
        text = text_of(above)
        if _has_figures(above) or line[0].y + 30 < above[0].y:
            break
        if _year(text) is not None or text.endswith((":", "。")) or _HEADING_LINE.match(text):
            break
        if labels_at is not None and any(i.x <= labels_at + 5 for i in above):
            break
        fragments += [i for i in above if not _CORNER.fullmatch(i.s)]
    columns: list[list[Item]] = []
    for frag in sorted(fragments, key=lambda i: (-i.y, i.x)):
        # A label-column header cell (`項目`, or the year beside it) is no column.
        if (
            labels_at is not None
            and frag.end <= labels_at + 60
            and not _TOTAL.fullmatch(frag.s)
            and frag.x <= labels_at + 5
        ):
            continue
        for col in columns:
            if abs(sum(i.centre for i in col) / len(col) - frag.centre) <= cn_note._STACK:
                col.append(frag)
                break
        else:
            columns.append([frag])
    out = [
        _Column(
            name="".join(i.s for i in sorted(col, key=lambda i: -i.y)),
            centre=sum(i.centre for i in col) / len(col),
            left=min(i.x for i in col),
        )
        for col in columns
    ]
    out.sort(key=lambda c: c.centre)
    below = rows[at + 1] if at + 1 < len(rows) else []
    if below and below[0].y >= line[0].y - 14 and not _has_figures(below) and out:
        near = [
            i for i in below if abs(_nearest(out, i.centre).centre - i.centre) <= cn_note._STACK
        ]
        if near and len(near) == len(below):
            for i in near:
                _nearest(out, i.centre).name += i.s
    out = [c for c in out if c.name not in ("項目", "項目別")]
    if len(out) < 3 or not _TOTAL.fullmatch(out[-1].name):
        return None
    return out


def _nearest(columns: Sequence[_Column], centre: float) -> _Column:
    return min(columns, key=lambda c: abs(c.centre - centre))


def _ends_table(line: Sequence[Item]) -> bool:
    """A numbered heading, a balance-sheet date, or a year line (`113 年度`): the next table's
    caption, which must stay before it to give it its year."""
    text = text_of(line)
    return (
        bool(_HEADING_LINE.match(text))
        or (_DATE.search(text) is not None and not _COVERS_YEAR.search(text))
        or (_year(text) is not None and len(text) <= 24)
    )


def _grid(
    rows: Sequence[list[Item]],
    start: int,
    columns: Sequence[_Column],
    vocabulary: sn.NoteVocabulary,
) -> tuple[list[list[str]], int]:
    """The data rows under a segments-as-columns header, as `[label, cell per column]`, and the
    index of the line after them. A label set alone above its figures joins them."""
    label_edge = min(c.left for c in columns) - 4
    out: list[list[str]] = []
    pending: list[str] = []
    i = start
    while i < len(rows):
        line = rows[i]
        if _is_year_line(line):
            break
        figures = [it for it in line if _is_figure(it) and it.end > label_edge]
        label = _FOOTNOTE.sub(
            "", "".join(it.s for it in line if it not in figures and it.x < label_edge)
        )
        if not any(any(c.isdigit() for c in f.s) for f in figures):
            if _ends_table(line) or _header(rows, i) is not None or _years_header(rows, i):
                break
            if label.endswith((":", "：")):
                # A caption (`部門損益包含:`) over the rows it introduces, never part of their
                # labels: joined, Unimicron's interest income read as segment profit.
                pending = []
            elif label:
                pending.append(label)
                if len(pending) > 3:
                    break
            i += 1
            continue
        cells = [""] * len(columns)
        for fig in figures:
            n = min(range(len(columns)), key=lambda c: abs(columns[c].centre - fig.centre))
            if abs(columns[n].centre - fig.centre) <= cn_note._REACH and not cells[n]:
                cells[n] = fig.s
        head, own = "".join(pending), cn_note._ENUMERATOR.sub("", label)
        if (
            head
            and sn._role(head, vocabulary) is not None
            and sn._role(own, vocabulary) is not None
        ):
            # A CAPTION THAT NAMES A METRIC OVER A ROW THAT NAMES ONE is no first half of the
            # row's label: Asia Vital sets `收入` over `來自外部客戶收入` at the same indent, and
            # joined, the external line matched no metric and the gross one was served.
            out.append([own, *cells])
        else:
            out.append([cn_note._ENUMERATOR.sub("", head + label), *cells])
        pending = []
        i += 1
    return out, i


# ── Members as rows, years as columns ──────────────────────────────────────────────────────────


def _year_cells(line: Sequence[Item]) -> tuple[list[Item], set[int]]:
    """The line's year cells, and the ids of the items they were read from. A year set in pieces
    is one cell: Uni-President spreads `114`, `年` and `度` across the width of its columns."""
    cells: list[Item] = []
    used: set[int] = set()
    items = sorted(line, key=lambda i: i.x)
    k = 0
    while k < len(items):
        item = items[k]
        if _YEAR_CELL.fullmatch(item.s):
            # Asia Cement's FY2022 sets `111年` and `度` as two items: one cell.
            if item.s.endswith("年") and k + 1 < len(items) and items[k + 1].s == "度":
                cells.append(Item(item.s + "度", item.x, item.y, items[k + 1].end))
                used.update((id(item), id(items[k + 1])))
                k += 2
                continue
            cells.append(item)
            used.add(id(item))
            k += 1
            continue
        group = [item]
        if (
            re.fullmatch(r"\d{2,4}", item.s)
            and k + 1 < len(items)
            and items[k + 1].s in ("年", "年度")
        ):
            group.append(items[k + 1])
            if items[k + 1].s == "年" and k + 2 < len(items) and items[k + 2].s == "度":
                group.append(items[k + 2])
            cells.append(Item("".join(g.s for g in group), item.x, item.y, group[-1].end))
            used.update(id(g) for g in group)
        k += len(group)
    return cells, used


def _years_header(rows: Sequence[list[Item]], at: int) -> list[_Column] | None:
    """The year columns of a header line holding two or more year cells and no figure, each split
    into the metrics a sub-header under it names. None if the line is no such header."""
    line = rows[at]
    cells, used = _year_cells(line)
    if any(
        _is_figure(i) and any(c.isdigit() for c in i.s)
        for i in line
        if id(i) not in used and not _DATE_PIECE.fullmatch(i.s)
    ):
        return None
    # A YEAR'S DURATION BESIDE ITS BALANCE DATE: Yageo and Accton head revenue with `114年度`
    # and `113年度`, and non-current assets with `114年12月31日` set in pieces. The durations are
    # the columns; the dates are allowed beside them and never read.
    durations = [i for i in cells if i.s.endswith("度")]
    years = durations if len(durations) >= 2 else cells
    if len(years) < 2:
        return None
    first = min(y.x for y in years)
    rest = [i for i in line if i.x > first - 2 and id(i) not in used]
    rest += [i for i in cells if i not in years]
    if rest and (
        years is not durations
        or not all(_YEAR_CELL.fullmatch(i.s) or _DATE_PIECE.fullmatch(i.s) for i in rest)
    ):
        return None
    cols = [_Column("", y.centre, y.x, _year(i_s) if (i_s := y.s) else None) for y in years]
    below = rows[at + 1] if at + 1 < len(rows) else []
    if (
        below
        and not _has_figures(below)
        and below[0].y >= line[0].y - 24
        and all(i.x >= first - 120 for i in below)
    ):
        # NAMED BY THE FIGURE COLUMNS UNDER IT, where it has them: Uni-President spaces `收` and
        # `入` 48 pt apart over one column.
        figures = _figure_columns(rows, at + 1)
        names = _names_over([below], figures) if figures else None
        if names and all(names) and len(figures) % len(cols) == 0:
            split = [
                _Column(_tidy(name), (lo + hi) / 2, lo, _nearest(cols, (lo + hi) / 2).year, True)
                for name, (lo, hi) in zip(names, figures, strict=True)
            ]
            if all(
                sum(1 for c in split if c.year == y.year) == len(split) // len(cols) for y in cols
            ):
                return split
    if (
        below
        and not _has_figures(below)
        and below[0].y >= line[0].y - 24
        and len(below) % len(cols) == 0
        and all(i.x >= first - 120 for i in below)
    ):
        split = [
            _Column(_tidy(i.s), i.centre, i.x, _nearest(cols, i.centre).year, from_below=True)
            for i in sorted(below, key=lambda i: i.x)
        ]
        if all(sum(1 for s in split if s.year == c.year) == len(below) // len(cols) for c in cols):
            return split
    return cols


@dataclass(slots=True)
class _Block:
    metric: str
    members: list[tuple[str, str]]
    total: tuple[str, str] | None = None
    #: A label inside the table naming its kind (Wiwynn's `主要地區市場`, `主要產品`), read as a
    #: heading after the table's own.
    kind: str | None = None


def _text_kind(text: str, vocabulary: sn.NoteVocabulary) -> str | None:
    """The kind a heading pattern gives a short label set alone on its line, or None."""
    return next((h.kind for h in vocabulary.headings if re.search(h.pattern, text)), None)


def _outdented(rows: Sequence[list[Item]], at: int, by: float = 10.0) -> bool:
    """Line `at` starts left of the next labelled row with figures by `by` points or more: a
    section's label (Largan's `非流動資產`, Chunghwa's `個人家庭` over its products), not the first
    half of a wrapped member, which starts level with or right of its continuation."""
    for line in rows[at + 1 : at + 4]:
        if not _has_figures(line):
            continue
        labels = [i for i in line if not _is_figure(i)]
        return bool(labels) and rows[at][0].x <= min(i.x for i in labels) - by
    return False


def _adds_up(members: Sequence[tuple[str, str]], cell: str) -> bool:
    """`cell` is the members' sum, within the table's rounding (one unit per member, one more)."""
    total = sn.number(cell)
    values = [sn.number(v) for _, v in members]
    if total is None or any(v is None for v in values):
        return False
    return abs(sum(v for v in values if v is not None) - total) <= len(values) + 1


def _metric_prefix(text: str, vocabulary: sn.NoteVocabulary) -> str | None:
    """The longest start of `text` naming a metric: `部門收入` of `部門收入部門損益`."""
    return next(
        (text[:k] for k in range(len(text), 1, -1)
         if sn._role(text[:k], vocabulary) not in (None, *sn.STRUCTURAL)),
        None,
    )  # fmt: skip


def _group_names(
    above: Sequence[Item],
    columns: Sequence[_Column],
    kept: Sequence[_Column],
    vocabulary: sn.NoteVocabulary,
) -> list[str]:
    """The metric over each group of year columns, where a years header repeats its years.

    TWO METRICS SIDE BY SIDE OVER ONE YEARS LINE: Asia Cement, Taiwan Cement and Far Eastern New
    Century print `部門收入` and `部門損益` letter-spaced over the years `114年度 113年度 114年度
    113年度`. Named from the whole line, both newest columns were revenue, and the profit was
    filed as revenue beside it. Each group of columns, from one newest column to the next, takes
    the text printed over it, split by its characters' positions (`入部` straddles the two). A
    group naming no metric is named nothing, so its column is not read."""
    ordered = sorted(columns, key=lambda c: c.left)
    starts = [c.left for c in kept]
    bounds: list[float] = []
    for j in range(1, len(starts)):
        before = [c for c in ordered if starts[j - 1] <= c.left < starts[j]]
        right = max(2 * c.centre - c.left for c in before) if before else starts[j]
        bounds.append((right + starts[j]) / 2)
    parts = ["" for _ in kept]
    for item in sorted(above, key=lambda i: i.x):
        for ch, centre in places_of(item):
            parts[sum(1 for b in bounds if centre >= b)] += ch
    return [_metric_prefix(_tidy(part), vocabulary) or "" for part in parts]


def _blocks(
    rows: Sequence[list[Item]],
    start: int,
    columns: Sequence[_Column],
    vocabulary: sn.NoteVocabulary,
    *,
    metric: str | None = None,
) -> tuple[list[_Block], int]:
    """The newest year's blocks under a years header, each ending at its total row, and the index
    of the line after them. A block's metric is its section's label (`來自外部客戶收入:`), its
    column's sub-header (`收入`), or `metric`, the one the lines above the table name.

    A TOTAL ROW MAY CARRY NO LABEL: Chunghwa, Wiwynn, Unimicron, Yageo and Accton print the sum
    under a rule with nothing beside it. A row with figures and no label closes the block when it
    is the members' sum; any other is no row of the table.

    A SECTION IS WHAT A LABEL ALONE ON ITS LINE OPENS: one ending in a colon or naming a metric
    (`來自外部客戶收入:`), one naming a kind (Wiwynn's `主要地區市場`, `主要產品`, which keep the
    metric), or one set left of the rows under it (Largan's `非流動資產`, Chunghwa's `個人家庭`):
    a section naming no metric is read as none, never as the one before it. So Chunghwa's products,
    nested under its segments with a subtotal each, are not read as one split."""
    newest = max((c.year for c in columns if c.year is not None), default=None)
    kept = [c for c in columns if c.year == newest]
    label_edge = min(c.left for c in columns) - 40
    named = any(c.name for c in kept)
    if not named and start > 0:
        # A METRIC SET OVER THE YEARS (Yageo, Accton): `來自外部客戶之收入` spans the two
        # durations and `非流動資產` the two dates beside them, on the line above the header.
        above = rows[start - 1]
        first = min(c.left for c in kept) if kept else 0.0
        if (
            not _has_figures(above)
            and above[0].y <= rows[start][0].y + 24
            and min(i.x for i in above) >= first - 40
        ):
            metric = _metric_prefix(text_of(above), vocabulary) or metric
            if len(kept) > 1:
                names = _group_names(above, columns, kept, vocabulary)
                kept = [replace(c, name=name) for c, name in zip(kept, names, strict=True)]
                named = True
    blocks: list[_Block] = []
    open_: dict[int, _Block] = {}
    section: str | None = None if named else metric
    kind: str | None = None
    # Past the header line, and past its metric sub-header where it has one.
    i = start + 1 + (1 if any(c.from_below for c in kept) else 0)
    while i < len(rows):
        line = rows[i]
        if _is_year_line(line) or all(_DOTTED_DATE.fullmatch(it.s) for it in line):
            break
        figures = [it for it in line if _is_figure(it) and any(c.isdigit() for c in it.s)]
        # A dash is a nil cell, never part of the label: Unimicron's `美洲` has none in assets.
        label = _FOOTNOTE.sub("", "".join(it.s for it in line if not _is_figure(it)))
        if not figures:
            if _ends_table(line) or _header(rows, i) is not None or _years_header(rows, i):
                break
            name = cn_note._ENUMERATOR.sub("", label).rstrip(":：")
            named_kind = _text_kind(name, vocabulary) if name and len(name) <= 12 else None
            if named_kind is not None:
                kind = name
                open_ = {}
            elif name and (
                label.endswith((":", "："))
                or sn._role(name, vocabulary) not in (None, *sn.STRUCTURAL)
                or (len(name) <= 8 and _outdented(rows, i))
            ):
                section = name
                open_ = {}
            elif len(label) > 40 or label.endswith("。"):
                break
            i += 1
            continue
        if any(it.x < label_edge and it in figures for it in line):
            break
        for n, col in enumerate(kept):
            cell = next(
                (f.s for f in figures if abs(col.centre - f.centre) <= cn_note._REACH), None
            )
            if cell is None:
                continue
            block = open_.get(n)
            if not label:
                if block is not None and len(block.members) >= 2 and _adds_up(block.members, cell):
                    block.total = ("合計", cell)
                    blocks.append(block)
                    del open_[n]
                continue
            metric_of = col.name if section is None else section
            if not metric_of:
                continue
            if block is None:
                block = open_[n] = _Block(metric_of, [], kind=kind)
            if sn._role(label, vocabulary) == "total":
                block.total = (label, cell)
                blocks.append(block)
                del open_[n]
            else:
                block.members.append((label, cell))
        i += 1
    return [b for b in blocks if b.members], i


# ── The document ───────────────────────────────────────────────────────────────────────────────


def _period(texts: Sequence[str], month_day: str) -> tuple[str, str] | None:
    """(start, end) of the year a table covers, from the texts nearest it first; None for a date
    alone (a balance sheet) or no year."""
    for text in reversed(texts):
        year = _year(text)
        if year is None:
            continue
        if _DATE.search(text) and not _COVERS_YEAR.search(text):
            return None
        end = dt.date.fromisoformat(f"{year}{month_day}")
        start = dt.date.fromisoformat(f"{year - 1}{month_day}") + dt.timedelta(days=1)
        return start.isoformat(), end.isoformat()
    return None


#: A date by itself, `105年12月31日` or `114.12.31`.
_DATE_ALONE = re.compile(r"^(?:民國)?(\d{2,3})(?:年|\.)(\d{1,2})(?:月|\.)(\d{1,2})日?$")


def _year_ending(texts: Sequence[str], month_day: str) -> tuple[str, str] | None:
    """(start, end) of the year whose last day stands over a table by itself: Yuanta's FY2016 and
    Taishin's FY2025 segments, their income under `105年12月31日` and `114.12.31`."""
    m = _DATE_ALONE.match(texts[-1]) if texts else None
    if m is None or f"-{int(m[2]):02d}-{int(m[3]):02d}" != month_day:
        return None
    return _period([f"{m[1]}年度"], month_day)


def _own_scale(texts: Sequence[str]) -> float | None:
    for text in texts:
        m = _UNIT_CELL.search(text)
        if m:
            return _SCALE[m.group(1)]
    return None


def _anchors(
    table: sn.Table, vocabulary: sn.NoteVocabulary, scale: float, period: tuple[str, str]
) -> list[sn.Anchor]:
    """Each metric line's own total, from the total column (segments as columns) or the total row
    (members as rows); with an elimination column, the total less it is offered too."""
    header = table.rows[0]
    found: list[tuple[str, str, float]] = []
    total_col = next(
        (c for c, name in enumerate(header) if c and sn._role(name, vocabulary) == "total"), None
    )
    if total_col is not None:
        eliminations = [
            c for c, name in enumerate(header)
            if c and c != total_col and sn._role(name, vocabulary) in ("adjustment", "skip")
        ]  # fmt: skip
        for row in table.rows[1:]:
            metric = sn._role(row[0], vocabulary)
            if metric is None or metric in sn.STRUCTURAL:
                continue
            value = sn.number(row[total_col]) if total_col < len(row) else None
            if value is None or value == 0:
                continue
            found.append((metric, row[0], value * scale))
            eliminated = sum(
                v for c in eliminations if c < len(row) and (v := sn.number(row[c])) is not None
            )
            if eliminated:
                found.append((metric, f"{row[0]}:分部合計", (value - eliminated) * scale))
    else:
        for c, name in enumerate(header):
            metric = sn._role(name, vocabulary) if c else None
            if metric is None or metric in sn.STRUCTURAL:
                continue
            for row in table.rows[1:]:
                if sn._role(row[0], vocabulary) == "total" and c < len(row):
                    value = sn.number(row[c])
                    if value:
                        found.append((metric, name, value * scale))
    external = any(m == "revenue" and _EXTERNAL.search(label) for m, label, _ in found)
    return [
        sn.Anchor(f"{PREFIX}{label}", value, period[0], period[1], None, CURRENCY)
        for metric, label, value in found
        if not (external and metric == "revenue" and not _EXTERNAL.search(label))
    ]


#: The metric of a table that names none, until an earlier table's total does (`_metric_stating`).
_UNNAMED = "?"


def _metric_stating(total: str, scale: float, end: str, stated: Sequence[sn.Anchor]) -> str | None:
    """The metric whose total an earlier table states to the same figure, for a table that names
    none: Cathay's `地區別資訊` under its segments' net revenue, 625,962,605 in both."""
    value = sn.number(total)
    return next(
        (
            a.concept.removeprefix(PREFIX)
            for a in stated
            if value and a.end == end and a.value == value * scale
        ),
        None,
    )


def _read(
    table: sn.Table, vocabulary: sn.NoteVocabulary, scale: float, period: tuple[str, str]
) -> list[SegmentFact]:
    return sn.read_grid(
        table, _anchors(table, vocabulary, scale, period), vocabulary, scale=scale, axes=AXES,
        prefix=PREFIX, to_rounding=True,
    )  # fmt: skip


def _implied(texts: Sequence[str], vocabulary: sn.NoteVocabulary) -> str | None:
    """The metric the lines nearest a years table name when its columns name none.

    A line that is a metric's label (`(1)來自外部客戶收入:`, Largan's `收 入`), else `收入` where
    the caption speaks of revenue and of nothing else (Unimicron's `…收入餘額明細組成如下:`,
    Yageo's `主要產品收入`). A caption naming assets too (`…收入…與非流動資產…`) implies nothing."""
    near = texts[-4:]
    for text in reversed(near):
        name = cn_note._ENUMERATOR.sub("", text).rstrip(":：")
        if sn._role(name, vocabulary) not in (None, *sn.STRUCTURAL):
            return name
    joined = "".join(near)
    if "資產" in joined:
        return None
    # A bank's: Hua Nan's `來自外部客戶之淨收益按所在地區分之資訊`.
    return next((name for name in ("淨收益", "收入") if name in joined), None)


def _regions_as_segments(
    read: Sequence[tuple[int, list[SegmentFact]]], segments: Collection[int]
) -> list[tuple[int, list[SegmentFact]]]:
    """The tables read, each segment table whose segments are regions back under its heading where
    the note also splits the group by place. Its members made it geography, and Lite-On IT's three
    operating centres then stood in place of its customers' countries. Both of its years move: the
    other table states only the newest, and the year before is last year's report's to split."""
    regions, business = AXES["geography"], AXES["business"]
    others = [f for n, (_, facts) in enumerate(read) if n not in segments for f in facts]
    if not any(f.axis == regions and f.partition_id for f in others):
        return list(read)
    of_segments = {
        (f.period_ending, f.metric_code)
        for _, facts in read
        for f in facts
        if f.axis == business and f.partition_id
    }
    return [
        (
            index,
            [
                replace(f, axis=business)
                if n in segments
                and f.axis == regions
                and (f.period_ending, f.metric_code) not in of_segments
                else f
                for f in facts
            ],
        )
        for n, (index, facts) in enumerate(read)
    ]


def read_page_lines(
    pages: Sequence[tuple[int, list[list[Item]]]],
    month_day: str,
    vocabulary: sn.NoteVocabulary,
    *,
    default_scale: float | None = None,
) -> NoteResult:
    """The note's duration tables across `pages` (index, lines), read in order. The headings carry
    onto the next page only; a table's own unit is its own.

    A `單位` LINE CARRIES TO THE LATER TABLES OF ITS SECTION, no further. Wiwynn's note on factored
    receivables is in US dollars, fourteen pages before its segment note, whose tables state no unit
    and were refused as foreign. Past the section, a table is in the unit of the report.

    THE HEADINGS ARE A STACK, BY LEVEL. MediaTek opens its region table with `2.地區別資訊` and
    then `(1)來自外部客戶收入:`, a numbered line of its own: kept as the one heading, the second
    took the kind the first named. A heading replaces those at its level and below.

    A SEGMENT TABLE CAN BE PRINTED IN TWO HALVES: Uni-President sets seven segments across the
    page with no total, then its last three, `調整及沖銷` and `合計` under them, each half with the
    same row labels. A half with no total is kept and joined to the next half whose labels match.

    ONE TABLE PER (axis, period, metric), THE LAST READ, as `cn_note` keeps."""
    out = NoteResult()
    headings: list[tuple[int, str]] = []
    carried, stated_at = default_scale, 0
    read: list[tuple[int, list[SegmentFact]]] = []
    segments: set[int] = set()
    stated: list[sn.Anchor] = []
    previous: int | None = None
    for index, rows in pages:
        if previous is not None and index != previous + 1:
            headings = []
            carried = carried if default_scale is None else default_scale
        previous = index
        before: list[str] = []
        half: tuple[list[_Column], list[list[str]]] | None = None
        i = 0
        while i < len(rows):
            text = text_of(rows[i])
            for m in _units(text):
                carried, stated_at = _unit_scale(m), headings[-1][0] if headings else 0
            if _NOTE_HEADING.match(text):
                level = next((n for p, n in _LEVELS if p.match(text)), len(_LEVELS) + 1)
                headings = [(n, t) for n, t in headings if n < level] + [(level, text)]
                if level <= stated_at and default_scale is not None:
                    carried = default_scale
                before = []
                half = None
            columns = _header(rows, i)
            years = None if columns is not None else _years_header(rows, i)
            if columns is None and years is None:
                first = _header_by_figures(rows, i, total=False)
                if first is not None:
                    grid, j = _grid(rows, i + 1, first, vocabulary)
                    if len(grid) >= 2 and all(row[0] for row in grid):
                        half = (first, grid)
                        i = j
                        continue
                if text:
                    before.append(text)
                i += 1
                continue
            out.tables += 1
            texts = [t for _, t in headings] + before[-6:]
            before = []
            if columns is not None:
                # The label column's header cell (`114年1月1日至12` / `月31日(百萬元)`) lies above
                # and below the header line, left of every column.
                cell: list[str] = []
                j = i + 1
                edge = min(c.left for c in columns)
                # Or on the line itself: CTBC sets `114年度` beside its segments' names.
                beside = "".join(it.s for it in rows[i] if it.end <= edge)
                if _year(beside) is not None:
                    cell.append(beside)
                while (
                    j < len(rows)
                    and not _has_figures(rows[j])
                    and rows[j][0].y >= rows[j - 1][0].y - 14
                    and all(it.end <= edge for it in rows[j])
                ):
                    cell.append(text_of(rows[j]))
                    j += 1
                grid, i = _grid(rows, j, columns, vocabulary)
                if half is not None and [r[0] for r in half[1]] == [r[0] for r in grid]:
                    columns = [*half[0], *columns]
                    grid = [[a[0], *a[1:], *b[1:]] for a, b in zip(half[1], grid, strict=True)]
                half = None
                period = _period(texts + cell, month_day) or _year_ending(texts, month_day)
                scale = _own_scale(texts[-2:] + cell + [c.name for c in columns]) or carried
                if period is None:
                    out.no_year += 1
                    continue
                if scale is None:
                    out.no_unit += 1
                    continue
                names = [_FOOTNOTE.sub("", _UNIT_CELL.sub("", c.name)) for c in columns]
                table = sn.Table(rows=[["", *names], *grid], before=texts)
                stated += _anchors(table, vocabulary, scale, period)
                facts = _read(table, vocabulary, scale, period)
            else:
                assert years is not None
                implied = _implied(texts, vocabulary) or _UNNAMED
                blocks, i = _blocks(rows, i, years, vocabulary, metric=implied)
                newest = max((c.year for c in years if c.year is not None), default=None)
                period = _period([f"{newest - 1911}年度"] if newest else texts, month_day)
                scale = _own_scale(texts[-2:] + [c.name for c in years]) or carried
                if period is None:
                    out.no_year += 1
                    continue
                if scale is None:
                    out.no_unit += 1
                    continue
                facts = []
                for block in blocks:
                    if block.total is None:
                        continue
                    metric: str | None = _UNIT_CELL.sub("", block.metric)
                    if metric == _UNNAMED:
                        total = block.total[1]
                        metric = _metric_stating(total, scale, period[1], stated)
                    if metric is None:
                        continue
                    table = sn.Table(
                        rows=[["", metric], *[[m, v] for m, v in block.members],
                              [block.total[0], block.total[1]]],
                        before=[*texts, *([block.kind] if block.kind else [])],
                    )  # fmt: skip
                    facts += _read(table, vocabulary, scale, period)
            if facts:
                read.append((index, facts))
                if columns is not None and sn.kind_of_headings(texts, vocabulary) == "business":
                    segments.add(len(read) - 1)
    read = _regions_as_segments(read, segments)
    last: dict[tuple[str, str, str], int] = {}
    for n, (_, facts) in enumerate(read):
        for f in facts:
            last[(f.axis, f.period_ending, f.metric_code)] = n
    for n, (index, facts) in enumerate(read):
        kept = [f for f in facts if last[(f.axis, f.period_ending, f.metric_code)] == n]
        if kept:
            out.facts += kept
            out.pages.append(index + 1)
    return out


#: How many pages after a note heading may hold its tables.
_AFTER_HEADING = 2


def candidate_pages(page_texts: Callable[[int], str], count: int) -> list[int]:
    """Pages naming the note with a total, with the page after each; and each page opening the
    note, with the pages after it."""
    found: set[int] = set()
    for index in range(count):
        text = re.sub(r"\s+", "", page_texts(index))
        if not _PAGE_HINT.search(text):
            continue
        if _TOTAL_HINT.search(text):
            found.update((index, index + 1))
        for line in page_texts(index).splitlines():
            if _NOTE_HEADING.match(re.sub(r"\s+", "", unicodedata.normalize("NFKC", line))) and (
                _PAGE_HINT.search(re.sub(r"\s+", "", line))
            ):
                found.update(range(index, index + 1 + _AFTER_HEADING))
    return sorted(i for i in found if 0 <= i < count)


def default_scale(page_texts: Callable[[int], str], count: int, scan: int = 40) -> float | None:
    """The unit of every table that states none: the report's first `單位：新台幣…` line in its
    first `scan` pages, where the statements are; failing that, the unit the rest of the report
    states most often.

    THE FALLBACK IS FOR OLDER REPORTS. Delta's FY2015, FY2017 and FY2018 reports set their
    statements' unit headings outside the text layer, so their first unit lines are the
    schedules' (`附表一單位:新台幣仟元`), a hundred pages on and after the segment note. With the
    first 40 pages alone, every table was refused for want of a unit (measured 2026-12-18). A tie
    between two units, or a majority in a foreign currency, is no answer: tables then state their
    own unit or are refused.

    A REPORT THAT NAMES NO UNIT OF TAIWAN'S MONEY ANYWHERE IS IN THOUSANDS, as the rule has it: its
    headings are pictures (Micro-Star's 2013), and the US dollars Parade names are a translation set
    beside the accounts.
    """
    stated: Counter[float | None] = Counter()
    for index in range(min(scan, count)):
        text = re.sub(r"\s+", "", unicodedata.normalize("NFKC", page_texts(index)))
        for m in _units(text):
            scale = _unit_scale(m)
            # In words it speaks for the whole report, whatever money it names.
            if scale is not None or m.group(4):
                return scale
            stated[None] += 1
    for index in range(scan, count):
        text = re.sub(r"\s+", "", unicodedata.normalize("NFKC", page_texts(index)))
        stated.update(_unit_scale(m) for m in _units(text))
    ranked = stated.most_common(2)
    if set(stated) <= {None}:
        return _SCALE["仟元"]
    if len(ranked) == 2 and ranked[0][1] == ranked[1][1]:
        return None
    return ranked[0][0]


def read_document(
    document: object,
    month_day: str,
    vocabulary: sn.NoteVocabulary,
    items_of: Callable[[object, int], Sequence[object]],
) -> NoteResult:
    """A pdfium document's segment note."""
    pdf = document
    texts: dict[int, str] = {}

    def page_text(index: int) -> str:
        # Each page's text once: finding the note and finding the unit both read every page.
        if index not in texts:
            page = pdf[index]  # type: ignore[index]
            try:
                texts[index] = str(page.get_textpage().get_text_range())
            finally:
                page.close()
        return texts[index]

    count = len(pdf)  # type: ignore[arg-type]
    pages = [(i, lines(items_of(document, i))) for i in candidate_pages(page_text, count)]
    return read_page_lines(
        pages, month_day, vocabulary, default_scale=default_scale(page_text, count)
    )


def segment_facts_from_pdf(
    body: bytes,
    note: sn.NoteVocabulary,
    period_ending: str,
    items_of: Callable[[object, int], Sequence[object]] | None = None,
) -> CnParseResult:
    """One annual report's segment note. `period_ending` is the report's fiscal year end (from its
    file name); every table is dated by its own year line, against that year end's month and day."""
    import pypdfium2 as pdfium

    from muffin_ingest.facets import cn_pdf

    document = pdfium.PdfDocument(body)
    try:
        read = read_document(document, period_ending[4:], note, items_of or cn_pdf.page_items)
    finally:
        document.close()
    return CnParseResult(read.facts, read.pages[0] if read.pages else None, period_ending, "note")
