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

THE UNIT. A table's own unit (`(百萬元)` in its header) applies to that table only: Hon Hai's
product table is in millions and its geography table, which states none, in the report's 仟元. A
`單位：…` line carries to later tables, and the report's first one is the default. A unit wrong
by a factor is put right afterwards against stored revenue (`cninfo.rescale_misstated_units`).
"""

from __future__ import annotations

import datetime as dt
import re
import unicodedata
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from muffin_ingest.facets import cn_note
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.cn_note import Item, NoteResult, text_of
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.facets.segments import SegmentFact

PREFIX = "mops:"
CURRENCY = "TWD"
#: The axis each kind of table is written to (`market.segment_axis` rows).
AXES = {"business": "mops:部門", "product": "mops:產品別", "geography": "mops:地區別"}

#: A page worth itemising: it names the note (spaces removed) and carries a total.
_PAGE_HINT = re.compile(r"部門資訊|營運部門|應報導部門|產品別|地區別")
_TOTAL_HINT = re.compile(r"合計|合併|總計")
#: A header's total column.
_TOTAL = re.compile(r"^(合計|合併|總計)$")
#: The note's heading as a line of its own: `十四、部門資訊`, `(三)部門資訊`, `(四)產品別資訊`,
#: `(四十)營運部門`, `三九、營運部門資訊`, matched with the spaces removed.
_ENUM = (
    r"(?:[(（]\s*(?:[一二三四五六七八九十]{1,3}|\d{1,2})\s*[)）]"
    r"|[一二三四五六七八九十]{1,3}\s*、|\d{1,2}\s*[、.\uff0e])"
)
_NOTE_HEADING = re.compile(rf"^{_ENUM}\S{{0,30}}$")
#: A numbered heading: it ends the table above it.
_HEADING_LINE = re.compile(rf"^{_ENUM}")
#: A unit line, `單位：新台幣仟元`, and a unit in a table's own header, `(百萬元)`.
_UNIT = re.compile(
    r"單位\s*[:：]\s*(新台幣|新臺幣|台幣|臺幣|美金|美元|人民幣|港幣)?\s*(仟元|千元|百萬元|萬元|億元|元)"
)
_UNIT_CELL = re.compile(r"[(（]\s*(?:新台幣|新臺幣)?\s*(仟元|千元|百萬元|萬元|億元)\s*[)）]")
_SCALE = {"元": 1.0, "仟元": 1e3, "千元": 1e3, "萬元": 1e4, "百萬元": 1e6, "億元": 1e8}
_FOREIGN = frozenset({"美金", "美元", "人民幣", "港幣"})
#: A year: ROC (`114年`, `民國114年`) or Gregorian (`2025年`).
_YEAR = re.compile(r"(?<!\d)(\d{2,4})\s*年")
_YEAR_CELL = re.compile(r"^(?:民國)?(\d{2,4})\s*年(?:度)?$")
_DATE = re.compile(r"(?<!\d)\d{2,4}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日")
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
    for item in line:
        prev = out[-1] if out else None
        if prev is not None:
            gap = item.x - prev.end
            joined = prev.s + item.s
            if (
                (prev.s == "(" and gap <= 25 and re.match(r"^-?[\d,]+(?:\.\d+)?\)$", item.s))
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
                out[-1] = Item(joined, prev.x, prev.y, item.end)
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


# ── Segments as columns ────────────────────────────────────────────────────────────────────────


def _labels_at(rows: Sequence[list[Item]], at: int) -> float | None:
    xs = [i.x for ln in rows[at + 1 : at + 6] if _has_figures(ln) for i in ln if not _is_figure(i)]
    return min(xs) if xs else None


def _header(rows: Sequence[list[Item]], at: int) -> list[_Column] | None:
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
        fragments += above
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
    rows: Sequence[list[Item]], start: int, columns: Sequence[_Column]
) -> tuple[list[list[str]], int]:
    """The data rows under a segments-as-columns header, as `[label, cell per column]`, and the
    index of the line after them. A label set alone above its figures joins them."""
    label_edge = min(c.left for c in columns) - 4
    out: list[list[str]] = []
    pending: list[str] = []
    i = start
    while i < len(rows):
        line = rows[i]
        figures = [it for it in line if _is_figure(it) and it.end > label_edge]
        label = _FOOTNOTE.sub(
            "", "".join(it.s for it in line if it not in figures and it.x < label_edge)
        )
        if not any(any(c.isdigit() for c in f.s) for f in figures):
            if _ends_table(line) or _header(rows, i) is not None or _years_header(rows, i):
                break
            if label:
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
        out.append([cn_note._ENUMERATOR.sub("", "".join(pending) + label), *cells])
        pending = []
        i += 1
    return out, i


# ── Members as rows, years as columns ──────────────────────────────────────────────────────────


def _years_header(rows: Sequence[list[Item]], at: int) -> list[_Column] | None:
    """The year columns of a header line holding two or more year cells and no figure, each split
    into the metrics a sub-header under it names. None if the line is no such header."""
    line = rows[at]
    if _has_figures(line):
        return None
    years = [i for i in line if _YEAR_CELL.fullmatch(i.s)]
    if len(years) < 2:
        return None
    first = min(y.x for y in years)
    if any(i.x > first - 2 and not _YEAR_CELL.fullmatch(i.s) for i in line):
        return None
    cols = [_Column("", y.centre, y.x, _year(i_s) if (i_s := y.s) else None) for y in years]
    below = rows[at + 1] if at + 1 < len(rows) else []
    if (
        below
        and not _has_figures(below)
        and below[0].y >= line[0].y - 24
        and len(below) % len(cols) == 0
        and all(i.x >= first - 120 for i in below)
    ):
        split = [
            _Column(_tidy(i.s), i.centre, i.x, _nearest(cols, i.centre).year)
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


def _blocks(
    rows: Sequence[list[Item]],
    start: int,
    columns: Sequence[_Column],
    vocabulary: sn.NoteVocabulary,
) -> tuple[list[_Block], int]:
    """The newest year's blocks under a years header, each ending at its total row, and the index
    of the line after them. A block's metric is its section's label (`來自外部客戶收入:`) or its
    column's sub-header (`收入`)."""
    newest = max((c.year for c in columns if c.year is not None), default=None)
    kept = [c for c in columns if c.year == newest]
    label_edge = min(c.left for c in columns) - 40
    blocks: list[_Block] = []
    open_: dict[int, _Block] = {}
    section: str | None = None
    # Past the header line, and past its metric sub-header where it has one.
    i = start + 1 + (1 if kept and kept[0].name else 0)
    while i < len(rows):
        line = rows[i]
        figures = [it for it in line if _is_figure(it) and any(c.isdigit() for c in it.s)]
        label = _FOOTNOTE.sub("", "".join(it.s for it in line if it not in figures))
        if not figures:
            if _ends_table(line) or _header(rows, i) is not None or _years_header(rows, i):
                break
            name = label.rstrip(":：")
            if name and (
                label.endswith((":", "："))
                or sn._role(name, vocabulary) not in (None, *sn.STRUCTURAL)
            ):
                # A section opens (`來自外部客戶收入:`, `非流動資產:`): its rows are its metric's,
                # and a section naming no metric (`非流動資產`) is read as none, never as the one
                # before it.
                section = name
                open_ = {}
                i += 1
                continue
            if len(label) > 40 or label.endswith("。"):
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
            metric = col.name if section is None else section
            if not metric:
                continue
            block = open_.get(n)
            if block is None:
                block = open_[n] = _Block(metric, [])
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


def _read(
    table: sn.Table, vocabulary: sn.NoteVocabulary, scale: float, period: tuple[str, str]
) -> list[SegmentFact]:
    return sn.read_grid(
        table, _anchors(table, vocabulary, scale, period), vocabulary, scale=scale, axes=AXES,
        prefix=PREFIX, to_rounding=True,
    )  # fmt: skip


def read_page_lines(
    pages: Sequence[tuple[int, list[list[Item]]]],
    month_day: str,
    vocabulary: sn.NoteVocabulary,
    *,
    default_scale: float | None = None,
) -> NoteResult:
    """The note's duration tables across `pages` (index, lines), read in order. The heading carries
    onto the next page only; a `單位` line carries to later tables, a table's own unit does not.

    ONE TABLE PER (axis, period, metric), THE LAST READ, as `cn_note` keeps."""
    out = NoteResult()
    heading: str | None = None
    carried = default_scale
    read: list[tuple[int, list[SegmentFact]]] = []
    previous: int | None = None
    for index, rows in pages:
        if previous is not None and index != previous + 1:
            heading = None
        previous = index
        before: list[str] = []
        i = 0
        while i < len(rows):
            text = text_of(rows[i])
            for m in _UNIT.finditer(text):
                carried = None if m.group(1) in _FOREIGN else _SCALE[m.group(2)]
            if _NOTE_HEADING.match(text):
                heading = text
                before = []
            columns = _header(rows, i)
            years = None if columns is not None else _years_header(rows, i)
            if columns is None and years is None:
                if text:
                    before.append(text)
                i += 1
                continue
            out.tables += 1
            texts = ([heading] if heading else []) + before[-6:]
            before = []
            if columns is not None:
                # The label column's header cell (`114年1月1日至12` / `月31日(百萬元)`) lies above
                # and below the header line, left of every column.
                cell: list[str] = []
                j = i + 1
                edge = min(c.left for c in columns)
                while (
                    j < len(rows)
                    and not _has_figures(rows[j])
                    and rows[j][0].y >= rows[j - 1][0].y - 14
                    and all(it.end <= edge for it in rows[j])
                ):
                    cell.append(text_of(rows[j]))
                    j += 1
                grid, i = _grid(rows, j, columns)
                period = _period(texts + cell, month_day)
                scale = _own_scale(texts[-2:] + cell + [c.name for c in columns]) or carried
                if period is None:
                    out.no_year += 1
                    continue
                if scale is None:
                    out.no_unit += 1
                    continue
                names = [_UNIT_CELL.sub("", c.name) for c in columns]
                table = sn.Table(rows=[["", *names], *grid], before=texts)
                facts = _read(table, vocabulary, scale, period)
            else:
                assert years is not None
                blocks, i = _blocks(rows, i, years, vocabulary)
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
                    metric = _UNIT_CELL.sub("", block.metric)
                    table = sn.Table(
                        rows=[["", metric], *[[m, v] for m, v in block.members],
                              [block.total[0], block.total[1]]],
                        before=texts,
                    )  # fmt: skip
                    facts += _read(table, vocabulary, scale, period)
            if facts:
                read.append((index, facts))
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
    """The report's first `單位：新台幣…` line, in its statements: the unit of every table that
    states none."""
    for index in range(min(scan, count)):
        m = _UNIT.search(unicodedata.normalize("NFKC", page_texts(index)))
        if m:
            return None if m.group(1) in _FOREIGN else _SCALE[m.group(2)]
    return None


def read_document(
    document: object,
    month_day: str,
    vocabulary: sn.NoteVocabulary,
    items_of: Callable[[object, int], Sequence[object]],
) -> NoteResult:
    """A pdfium document's segment note."""
    pdf = document

    def page_text(index: int) -> str:
        page = pdf[index]  # type: ignore[index]
        try:
            return str(page.get_textpage().get_text_range())
        finally:
            page.close()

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
