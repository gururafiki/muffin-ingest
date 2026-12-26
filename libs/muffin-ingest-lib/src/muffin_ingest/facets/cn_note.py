"""China's segment note: the operating-segment table of a report's financial-statement notes.

WHY. Banks, insurers and many state firms print none of the mandated main-business tables
(`主营业务分行业…`), and Shenzhen's `营业收入构成` does not apply to them. Measured
2026-11-27: of the large Chinese companies (over $2 bn) with no split, 47 were banks (~$4.5 T),
9 insurers and 2 integrated oil companies. Every one of them states its operating segments in the
note `分部报告` / `分部信息` (Phase 6c step 6, validated on ICBC, Ping An and PetroChina, and
surveyed over the 38 older reports raw held).

THE TABLE IS EDINET'S SHAPE, DRAWN IN PDF POSITIONS: the segments are COLUMNS with `合计` last,
the metrics are rows, negatives are bracketed and a dash is an empty cell. So this module builds
the grid from `cn_pdf`'s text items and hands it to `segment_note`, which reads EDINET's notes.
Three details only positions answer:
  - a header can wrap (`油气和` over `新能源`, `寿险及` over `健康险`), so a column is every header
    fragment stacked over the same place;
  - a figure can arrive in pieces (`2,35` `2` `,` `746`; `(` `3` `,` `353` `)`), joined while flush;
  - a row's figures can sit off its label's baseline (0.84 pt in ICBC's note, 1.92 pt in
    PetroChina's other tables), so a row is a band of items, not one baseline.

NO TAGGED FACT ANCHORS IT, so each metric row is anchored on its OWN `合计` cell: a split is
accepted when its members add up to the total the note states, which is what the mandated tables
are reconciled against too. Evidence beyond the arithmetic comes from the vocabulary
(`market.segment_note_rule`, regulator `cninfo`): the table's kind from its heading, the metric
from the row label, and totals, eliminations and "of which" rows never members. Where a table
states both a gross row and an external one, only external revenue is anchored: PetroChina's
`分部收入` (4,882,272, with intersegment sales) beside `对外交易收入` (2,864,469, the company's
revenue).

ONLY DURATION METRICS. A table's year comes from the line above its header (`2025 年`,
`2025 年度及…`, `截至该日止年度`); a table stating only a date (`2025 年 12 月 31 日`) is a balance
sheet and is skipped, and so is everything below a date line inside a table.
"""

from __future__ import annotations

import datetime as dt
import re
import unicodedata
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace

from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.segments import SegmentFact

#: The axis a note's operating segments are written to (a `market.segment_axis` row).
NOTE_AXIS = "cninfo:经营分部"
#: Where a regional table's facts wait until the note is read (`read_page_lines`): never stored.
_REGIONS = "cninfo:经营分部#regions"
PREFIX = "cninfo:"

#: A page worth itemising: it names the note and carries a total column. A quick text scan finds
#: these in a 400-page report in under a second; itemising every page would take tens.
_PAGE_HINT = re.compile(r"分部报告|分部信息|经营分部|业务分部")
_TOTAL_HINT = re.compile(r"合\s*计|总\s*计")

#: The note's heading as a line of its own: `五、 分部信息（续）`, `60 分部报告`,
#: `(1) 经营分部`, `九、 分部报告 - 续`, matched with the spaces removed (`60分部报告`). A
#: sentence that merely names a segment is no heading.
_NOTE_HEADING = re.compile(
    r"^\s*(?:[（(]?\s*(?:\d{1,3}|[一二三四五六七八九十]{1,3}|[a-z]{1,2}|[ivx]{1,4})\s*[)）、.\uff0e]\s*)*"
    r"(?:\d{1,3}\s*)?(分部报告|分部信息|(?:业务|地区)?经营分部|业务分部|地区分部|报告分部的财务信息|分部报告的财务信息)"
    r"\s*(?:[（(]\s*续\s*[)）]|[-—]\s*续)?\s*[:：]?\s*$"
)
#: The next note of the statements (`61 关联方关系及其交易`, `六、合并范围`): the segment
#: note has ended.
_TOP_HEADING = re.compile(
    r"^\s*(?:[一二三四五六七八九十]{1,3}\s*、|\d{1,3}\s*[、.\uff0e]?)\s*[^\d\s,，。.:：]{2,20}$"
)
#: A numbered sub-heading (`(2) 地区信息`, `2. 地理信息`): it ends the table above it.
_SUBHEADING = re.compile(
    r"^\s*[（(]?\s*(?:\d{1,2}|[a-z]|[一二三四五六七八九十]{1,3})\s*[)）、.\uff0e]\s*\S"
)
#: The unit, as the notes state it on every page's running header: `金额单位均为人民币百万元`,
#: `(除特别注明外，金额单位为人民币百万元)`, `单位：人民币千元`, and China Merchants Bank's
#: `(除特别注明外，货币单位均以人民币百万元列示)`.
_UNIT = re.compile(
    r"(?:金额|货币)?单位\s*(?:均|全部)?\s*(?:为|是|以)?\s*[:：]?\s*[（(]?\s*(人民币|港币|美元)?\s*[)）]?\s*"
    r"(亿元|千万元|百万元|万元|千元|元)"
)
#: A table caption naming the currency and unit with no `单位` (`（人民币百万元）`,
#: `（人民币百万元，百分比除外）`): China Merchants Bank states its unit no other way near the note.
_UNIT_BARE = re.compile(
    r"[（(]\s*(人民币|港币|美元)\s*(亿元|千万元|百万元|万元|千元|元)\s*[)）,，]"
)
#: The unit as the notes PRESENT the figures, with no `单位`: China Construction Bank's running
#: header `(除特别注明外,以人民币百万元列示)` (measured 2026-12-20; its eight note tables were each
#: refused for want of a unit).
_UNIT_PRESENTED = re.compile(r"以\s*(人民币|港币|美元)?\s*(亿元|千万元|百万元|万元|千元|元)\s*列示")
#: The unit in the notes' RUNNING HEADER, after the year it covers: Bank of Suzhou's
#: `财务报表附注(续) 2025年度 人民币元` on every note page. Unread, a `百万元` stated for an MD&A
#: table 175 pages earlier carried to its segment note and made its operating income a millionfold
#: too large (measured 2026-12-20).
_UNIT_RUNNING = re.compile(
    r"年度\s*(人民币|港币|美元)\s*(亿元|千万元|百万元|万元|千元|元)(?![\u4e00-\u9fff])"
)
_SCALE = {"元": 1, "千元": 1e3, "万元": 1e4, "百万元": 1e6, "千万元": 1e7, "亿元": 1e8}
#: The year a table states. A month after it makes it a date (a balance sheet), unless the line
#: also says it covers the year (`年度`, `截至该日止年度`, Bank of China's `2025 年 12 月 31 日及
#: 2025 年`).
_YEAR = re.compile(r"((?:19|20)\d{2})\s*年")
_DATE = re.compile(r"(?:19|20)\d{2}\s*年\s*\d{1,2}\s*月\s*\d{1,2}\s*日")
#: Or a year beside its last day: 瑞丰银行's `2024 年/2024 年 12 月 31 日`.
_COVERS_YEAR = re.compile(
    r"年\s*度|止\s*年\s*度|日\s*及\s*(?:19|20)\d{2}\s*年|年\s*/\s*(?:19|20)\d{2}\s*年"
)
#: A figure, or a piece of one: digits and their commas and point, a bracket, a leading minus.
_PIECE = re.compile(r"^[(（]?-?[\d,.]*[)）]?$")
_FIGURE = re.compile(r"^[(（]?-?\d[\d,]*(?:\.\d+)?[)）]?$")
#: A row label's numbering (`一、营业收入`, `一 、营业收入`, `(一)`, `1、折旧`, `- 其他`): the
#: vocabulary matches the label, not its place in a list.
_ENUMERATOR = re.compile(
    r"^\s*(?:[一二三四五六七八九十]{1,3}\s*[、.\uff0e]|[（(]\s*(?:[一二三四五六七八九十]{1,3}|\d{1,2})\s*[)）]"
    r"|\d{1,2}\s*[、\uff0e]|[-\u2014\u2013]\s)\s*"
)
#: A caption's numbering, ASCII stop included (`2.分部报告的财务信息`, NFKC): never a figure, which
#: carries a digit after its point.
_NUMBERED_CAPTION = re.compile(
    r"^\s*(?:\d{1,2}\s*[.、\uff0e](?!\d)|[（(]\s*(?:[一二三四五六七八九十]{1,3}|\d{1,2})\s*[)）]"
    r"|[一二三四五六七八九十]{1,3}\s*[、.\uff0e])"
)
#: An empty cell.
_NIL = frozenset({"-", "\u2013", "\u2014", "\uff0d", "\u2015"})
#: A footnote mark alone on a line (`（1）`), drawn between rows.
_MARK = re.compile(r"^[（(]?\s*\d{1,2}\s*[)）]?$")
#: A rule drawn as text between a table's sections (`------`, Bank of Shanghai): no label. Read as
#: one, it ran into the next row's (`------营业收入合计`), and no row of the table named a metric
#: (measured 2026-12-20).
_RULE = re.compile(r"^[-\u2010-\u2015\u2500\u2501_=\uff3f\uff0d]{3,}$")
#: One Han character: a letter-spaced word's piece.
_HAN = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]")
#: A table named by the period it covers rather than a year: `(1) 本期数`, `(2) 上年同期数` (Bank
#: of Changsha, measured 2026-12-20). The current period is the report's own year.
_THIS_PERIOD = re.compile(r"^(?:本期|本年度?|本报告期)(?:数|金额|发生额|累计数)?[:：]?$")
_LAST_PERIOD = re.compile(r"^(?:上期|上年度?|上年同期|上期同期)(?:数|金额|发生额|累计数)?[:：]?$")

#: How far apart two baselines may be and still be one row: a third of a 10 pt line, above the
#: 1.92 pt PetroChina draws between a label and its figures, well below a row's ~12 pt.
_ROW_BAND = 3.5
#: How close two pieces must be to be one figure.
_FLUSH = 1.2
#: How far a figure may sit from its column's centre.
_REACH = 45.0
#: How close two header fragments' centres must be to be one column.
_STACK = 22.0


@dataclass(frozen=True, slots=True)
class Item:
    s: str
    x: float
    y: float
    end: float

    @property
    def centre(self) -> float:
        return (self.x + self.end) / 2


@dataclass(frozen=True, slots=True)
class Joined(Item):
    """Items set apart and read as one, with where each character stands. Cathay's headings set
    `證 券 業 務` 7 pt apart and the next one 3 pt on, so two headings are one item, and its
    characters are not evenly spaced."""

    places: tuple[tuple[str, float], ...] = ()


def places_of(item: Item) -> tuple[tuple[str, float], ...]:
    """Each character of an item and its centre, evenly spaced where nothing says otherwise."""
    if isinstance(item, Joined):
        return item.places
    width = (item.end - item.x) / max(len(item.s), 1)
    return tuple((ch, item.x + width * (k + 0.5)) for k, ch in enumerate(item.s))


@dataclass(slots=True)
class NoteResult:
    facts: list[SegmentFact] = field(default_factory=list)
    #: The 1-based pages a table was read from.
    pages: list[int] = field(default_factory=list)
    tables: int = 0
    no_year: int = 0
    no_unit: int = 0
    #: Tables whose figures wrap onto a second line (`wrapped`), refused rather than misread.
    wrapped: int = 0


#: Hangul fillers some fonts draw for a space (`八、\uffa0分部信息`): neither NFKC nor `\s` treats
#: them as one, so a heading set with them would not read as a heading.
_FILLER = re.compile("[\u115f\u1160\u3164\uffa0]")


def _items(raw: Sequence[object]) -> list[Item]:
    out: list[Item] = []
    for it in raw:
        s = _FILLER.sub("", unicodedata.normalize("NFKC", str(getattr(it, "s", "")))).strip()
        if not s:
            continue
        x = float(getattr(it, "x", 0.0))
        end = getattr(it, "end", None)
        y = float(getattr(it, "y", 0.0))
        out.append(Item(s, x, y, float(end) if end else x + 5.0 * len(s)))
    return out


def _lines(items: Sequence[Item]) -> list[list[Item]]:
    """Items in bands of nearby baselines, top of the page first, each band left to right."""
    bands: list[list[Item]] = []
    for item in sorted(items, key=lambda i: (-i.y, i.x)):
        if bands and bands[-1][0].y - item.y <= _ROW_BAND:
            bands[-1].append(item)
        else:
            bands.append([item])
    return [_joined(sorted(b, key=lambda i: i.x)) for b in bands]


def _joined(line: list[Item]) -> list[Item]:
    """A figure set in pieces made one item, while each piece is flush against the last and the
    whole still reads as a figure; and a LETTER-SPACED word made one, each character drawn as an
    item of its own no more than a character and a half from the last (Bank of Changsha's `合` `计`,
    9 pt apart over a 9 pt glyph: read apart, its total column was no total and the table was never
    seen, measured 2026-12-20)."""
    out: list[Item] = []
    spaced: list[bool] = []
    for item in line:
        prev = out[-1] if out else None
        if (
            prev is not None
            and abs(item.x - prev.end) <= _FLUSH
            and _PIECE.match(prev.s)
            and _PIECE.match(item.s)
            and _PIECE.match(prev.s + item.s)
        ):
            out[-1] = Item(prev.s + item.s, prev.x, prev.y, item.end)
            spaced[-1] = False
            continue
        one = len(item.s) == 1 and bool(_HAN.match(item.s))
        if (
            prev is not None
            and one
            and spaced[-1]
            and 0 <= item.x - prev.end <= 1.5 * (item.end - item.x)
        ):
            places = (*places_of(prev), *places_of(item))
            out[-1] = Joined(prev.s + item.s, prev.x, prev.y, item.end, places)
            continue
        out.append(item)
        spaced.append(one)
    return out


def text_of(line: Sequence[Item]) -> str:
    return re.sub(r"\s+", "", "".join(i.s for i in line))


def _is_figure(item: Item) -> bool:
    return item.s in _NIL or bool(_FIGURE.match(item.s))


@dataclass(slots=True)
class _Column:
    name: str
    centre: float
    left: float
    #: The year a column states under its segment (`2025 年`), where the header gives one.
    year: int | None = None


def _nearest(columns: Sequence[_Column], centre: float) -> _Column:
    return min(columns, key=lambda c: abs(c.centre - centre))


def _labels_at(lines: Sequence[list[Item]], at: int) -> float | None:
    """Where the row labels start under a header: the leftmost text in the few lines after it."""
    xs = [
        i.x
        for ln in lines[at + 1 : at + 5]
        for i in ln
        if not _is_figure(i) and not _YEAR_CELL.fullmatch(i.s) and i.s not in ("年", "年度")
    ]
    return min(xs) if xs else None


def _header(lines: Sequence[list[Item]], at: int) -> list[_Column] | None:
    """The columns of a header ending on line `at`: the line holding the total label, with the
    fragments stacked above it (up to two lines) merged by place. None unless it names at least
    two columns besides the total."""
    # A YEAR IN THE LABEL COLUMN names the table's period (`2024 年度` left of Hua Xia Bank's
    # regions, measured 2026-12-20), and is no column: it is left out here and read by
    # `leading_year`.
    line = lines[at][len(_leading_year_items(lines[at])) :]
    if not any(_TOTAL_HINT.fullmatch(i.s) for i in line) or any(_is_figure(i) for i in line):
        return None
    total = next(i for i in line if _TOTAL_HINT.fullmatch(i.s))
    fragments = [i for i in line]
    # A wrapped header sits over the value columns; a line reaching back to the row labels is a
    # caption (`(a) 分部业绩、资产及负债`, China Merchants Bank), not a header fragment.
    labels_at = _labels_at(lines, at)
    for back in (1, 2):
        if at - back < 0:
            break
        above = lines[at - back]
        if any(_is_figure(i) for i in above) or line[0].y + 30 < above[0].y:
            break
        # A year line or a sentence spanning the page is no header fragment, and nor is the unit's
        # caption: Agricultural Bank sets `(除另有注明外,金额单位均为人民币百万元)` right of the row
        # labels, directly over its header, and read as fragments it became part of every column
        # name, the total's included (measured 2026-12-20).
        caption = text_of(above)
        named = _ENUMERATOR.sub("", caption)
        # A NUMBERED CAPTION is the table's heading, never a header fragment: 中国长城 (000066)
        # sets `2.分部报告的财务信息` over its first segment, and the column was named
        # `2.分部报告的财务信息计算产业` (FY2024, measured 2026-12-23).
        if (
            _YEAR.search(caption)
            or _NUMBERED_CAPTION.match(caption)
            or _THIS_PERIOD.match(named)
            or _LAST_PERIOD.match(named)
            or caption.endswith(("：", ":", "。"))
            or any(p.search(caption) for p in (_UNIT, _UNIT_BARE, _UNIT_PRESENTED, _UNIT_RUNNING))
        ):
            break
        above = [i for i in above if i.s not in ("项目", "项 目")]
        if labels_at is not None and any(i.x <= labels_at + 5 for i in above):
            break
        fragments += above
    columns: list[list[Item]] = []
    for frag in sorted(fragments, key=lambda i: (-i.y, i.x)):
        for col in columns:
            if abs(sum(i.centre for i in col) / len(col) - frag.centre) <= _STACK:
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
    # A header can wrap BELOW the total line too: Qingdao Rural Commercial Bank sets `公司银行业`
    # above it and the `务` that ends it below.
    below = lines[at + 1] if at + 1 < len(lines) else []
    if (
        below
        and below[0].y >= line[0].y - 14
        and not any(_is_figure(i) for i in below)
        and not _YEAR.search(text_of(below))
        and not _RULE.match(text_of(below))
    ):
        under = [_nearest(out, i.centre) for i in below]
        if all(abs(c.centre - i.centre) <= _STACK for c, i in zip(under, below, strict=True)):
            for c, i in zip(under, below, strict=True):
                c.name += i.s
    # The leftmost fragment may be a label header (`项目`) over the label column, never a value.
    if out and out[0].name in ("项目", "项 目"):
        out = out[1:]
    names = [c.name for c in out]
    if len(out) < 3 or not any(_TOTAL_HINT.fullmatch(n) for n in names):
        return None
    if out[-1].centre < total.centre - 1:
        return None
    return out


_YEAR_CELL = re.compile(r"((?:19|20)\d{2})(?:年度?)?")


#: A year, or its last day, at the start of a header line, as far as it has been set: 江阴银行's
#: `截至2025年12月31日`, 紫金银行's `2024年12月31日`.
_LEADING = re.compile(
    r"(?:截至?)?(?:(?:19|20)\d{2}(?:年度?(?:\d{1,2}(?:月(?:\d{1,2}(?:日(?:止(?:年度?)?)?)?)?)?)?)?)?"
)


def _leading_year_items(line: Sequence[Item]) -> list[Item]:
    """The items of a year at the start of a header line (`2024` `年度`), or of its last day, with
    at least two more items after them: the year, not the line, when the line is a header."""
    out: list[Item] = []
    text = ""
    for item in line:
        if not _LEADING.fullmatch(text + item.s):
            break
        text += item.s
        out.append(item)
    return out if re.search(r"(?:19|20)\d{2}", text) and len(line) - len(out) >= 3 else []


def leading_year(line: Sequence[Item]) -> int | None:
    """The year a header line states in its label column, or None."""
    m = re.search(r"((?:19|20)\d{2})", "".join(i.s for i in _leading_year_items(line)))
    return int(m.group(1)) if m else None


def _leading_day(line: Sequence[Item]) -> bool:
    """Whether that is a day: the end of a year where the rows are income, else a balance sheet."""
    return "月" in "".join(i.s for i in _leading_year_items(line))


_MONTH_DAY = re.compile(r"\d{1,2}月\d{1,2}日")
#: A year, or a date, alone on the line under a header (`_header`'s caller).
_LONE_YEAR = re.compile(r"((?:19|20)\d{2})年(?:度)?(?:\(续\))?")
_LONE_DATE = re.compile(r"(?:19|20)\d{2}年\d{1,2}月\d{1,2}日")


def _years_below(
    lines: Sequence[list[Item]], at: int, columns: list[_Column]
) -> tuple[list[_Column], int, int | None, bool]:
    """A header can state a year under each segment (`2025 年` `2024 年`, China Merchants Bank):
    each column then splits into one per year, at the year's place. One year under every column,
    the same one, names the table's year. Returns the columns, the lines
    the years used, the newest year, and whether a date line under the years makes the table a
    balance sheet (`12 月 31 日`)."""
    if at + 1 >= len(lines):
        return columns, 0, None, False
    cells: list[Item] = []
    for item in lines[at + 1]:
        if item.s in ("年", "年度", "度") and cells and item.x - cells[-1].end <= 3:
            last = cells[-1]
            cells[-1] = Item(last.s + item.s, last.x, last.y, item.end)
        elif _YEAR_CELL.fullmatch(item.s):
            cells.append(item)
        else:
            return columns, 0, None, False
    if not columns or len(cells) < len(columns) or len(cells) % len(columns):
        return columns, 0, None, False
    per = len(cells) // len(columns)
    # ONE YEAR UNDER EVERY COLUMN, the same one, names the table's year: 中集集团 (000039) prints
    # `2025` under each of its eleven columns on page 338 and `2024` on page 339. Left as a row,
    # both tables took the notes' running header, `截至2025年12月31日止年度`, and the 2024 split
    # (177.66 bn) was stored as FY2025's (FY2025, measured 2026-12-23).
    if per == 1 and len({_YEAR_CELL.fullmatch(y.s).group(1) for y in cells}) != 1:  # type: ignore[union-attr]
        return columns, 0, None, False
    owner = [
        min(range(len(columns)), key=lambda c: abs(columns[c].centre - y.centre)) for y in cells
    ]
    if any(owner.count(c) != per for c in range(len(columns))):
        return columns, 0, None, False
    split = [
        _Column(columns[c].name, y.centre, y.x, int(_YEAR_CELL.fullmatch(y.s).group(1)))  # type: ignore[union-attr]
        for c, y in zip(owner, cells, strict=True)
    ]
    instant = at + 2 < len(lines) and len(_MONTH_DAY.findall(text_of(lines[at + 2]))) >= 2
    return split, 1 + instant, max(c.year for c in split if c.year), instant


def _period(texts: Sequence[str], fy_end: str) -> tuple[str, str] | None:
    """(start, end) of the year the table covers, from the lines above its header, nearest first;
    None for a date alone (a balance sheet) or no year at all."""
    month_day = fy_end[4:]
    for text in reversed(texts):
        named = _ENUMERATOR.sub("", text)
        if _THIS_PERIOD.match(named) or _LAST_PERIOD.match(named):
            year = int(fy_end[:4]) - (1 if _LAST_PERIOD.match(named) else 0)
            end = dt.date.fromisoformat(f"{year}{month_day}")
            start = dt.date.fromisoformat(f"{year - 1}{month_day}") + dt.timedelta(days=1)
            return start.isoformat(), end.isoformat()
        years = _YEAR.findall(text)
        if not years:
            continue
        if _DATE.search(text) and not _COVERS_YEAR.search(text):
            return None
        year = int(years[0])
        end = dt.date.fromisoformat(f"{year}{month_day}")
        start = dt.date.fromisoformat(f"{year - 1}{month_day}") + dt.timedelta(days=1)
        return start.isoformat(), end.isoformat()
    return None


def _grid(
    lines: Sequence[list[Item]], start: int, columns: Sequence[_Column]
) -> tuple[list[list[str]], int]:
    """The data rows under a header, as `[label, cell per column]`, and the index of the line after
    them. A label set alone on the line above its figures joins them."""
    label_edge = min(c.left for c in columns) - 4
    rows: list[list[str]] = []
    pending: list[str] = []
    last_y = 0.0  # the last row of figures
    i = start
    while i < len(lines):
        line = lines[i]
        text = text_of(line)
        figures = [it for it in line if _is_figure(it) and it.end > label_edge]
        label = "".join(it.s for it in line if it not in figures and it.x < label_edge)
        if _RULE.match(text):
            i += 1
            continue
        if not figures:
            if _MARK.match(text):
                i += 1
                continue
            if _DATE.search(text) or _NOTE_HEADING.match(text) or _SUBHEADING.match(text):
                break
            if _header(lines, i) is not None:
                break
            if label and rows and not pending and i + 1 < len(lines):
                # THE END OF A NAME SET AROUND ITS FIGURES: 张家港行's `手续费及佣金` / figures /
                # `净收入` ran into the next row (`净收入其他收益`), and no row named its fees.
                # Nearer the row above than the line below by more than a rounding.
                up, down = last_y - line[0].y, line[0].y - lines[i + 1][0].y
                if up + 3 < down:
                    rows[-1][0] += label
                    i += 1
                    continue
            if label:
                pending.append(label)
                if len(pending) > 3:  # prose, not a wrapped label
                    break
            i += 1
            continue
        cells = [""] * len(columns)
        for fig in figures:
            nearest = min(range(len(columns)), key=lambda c: abs(columns[c].centre - fig.centre))
            if abs(columns[nearest].centre - fig.centre) <= _REACH and not cells[nearest]:
                cells[nearest] = fig.s
        rows.append([_ENUMERATOR.sub("", "".join(pending) + label), *cells])
        pending = []
        last_y = line[0].y
        i += 1
    return rows, i


def read_page_lines(
    pages: Sequence[tuple[int, list[list[Item]]]],
    fy_end: str,
    vocabulary: sn.NoteVocabulary,
    *,
    default_scale: float | None = None,
) -> NoteResult:
    """The note's duration tables across `pages` (index, lines), read in order. The heading and the
    unit carry from page to page, as the note runs over several; the next numbered note ends it.

    ONE TABLE PER (period, metric), THE LAST READ: a report can state the same split twice (an
    MD&A summary before the audited note), under member names that differ, and keeping both would
    union two complete splits of one period into a double count."""
    out = NoteResult()
    heading: str | None = None
    scale = default_scale
    read: list[tuple[int, list[SegmentFact]]] = []
    previous: int | None = None
    #: The last table's column names and the lines that named its period, for a continuation.
    shown: tuple[list[str], list[str]] | None = None
    #: The tables read under a year taken from the report rather than the page (`read` indices).
    guessed: list[int] = []
    for index, lines in pages:
        # The heading carries onto the NEXT page only: across a gap it would carry from the
        # accounting policies (`23 分部报告`) to an unrelated table hundreds of pages on. The unit
        # does carry: SF Holding and Qilu Bank state it once for all the notes, far before the
        # segment note.
        if previous is not None and index != previous + 1:
            heading = None
            shown = None
        previous = index
        before: list[str] = []
        i = 0
        while i < len(lines):
            text = text_of(lines[i])
            for m in [
                *_UNIT.finditer(text),
                *_UNIT_BARE.finditer(text),
                *_UNIT_PRESENTED.finditer(text),
                *_UNIT_RUNNING.finditer(text),
            ]:
                if per_share(text, m.start()):
                    continue
                scale = None if m.group(1) in ("港币", "美元") else _SCALE[m.group(2)]
            if _NOTE_HEADING.match(text):
                heading = text
                before = []
            elif _TOP_HEADING.match(text):
                heading = None
            columns = _header(lines, i)
            if columns is None:
                if text:
                    before.append(text)
                i += 1
                continue
            out.tables += 1
            at = i
            stated, day = leading_year(lines[i]), _leading_day(lines[i])
            columns, used, year, instant = _years_below(lines, i, columns)
            # A LONE YEAR UNDER THE HEADER names the table's year: Agricultural Bank prints `2025年`
            # and `2024年` on the line below its segment names, and read as a label it ran into the
            # first row (`2025年利息净收入`) while the notes' running header, `截至2025年12月31日止
            # 年度`, dated both tables 2025 (measured 2026-12-20). A lone date there is a balance
            # sheet's.
            below: int | None = None
            if used == 0 and i + 1 < len(lines):
                under = text_of(lines[i + 1])
                if lone := _LONE_YEAR.fullmatch(under):
                    below, used = int(lone.group(1)), 1
                elif _LONE_DATE.fullmatch(under):
                    instant, used = True, 1
            rows, i = _grid(lines, i + 1 + used, columns)
            texts = ([heading] if heading else []) + before[-6:]
            if day and not any(sn.role_of(r[0], vocabulary) == "revenue" for r in rows):
                instant = True
            if stated is not None:
                texts.append(f"{stated}年度")
            if below is not None:
                texts.append(f"{below}年度")
            names = [c.name for c in columns]
            # A TABLE RUN ONTO THE NEXT PAGE UNDER ITS HEADER REPEATED: Bank of Changsha's prior
            # year opens page 218 with `项目 公司业务 … 合计` and no period above it, so its segment
            # profit was refused for want of a year (measured 2026-12-20). A header among a page's
            # first lines, naming the columns of the table just read and nothing on the page above
            # it naming a period, continues that table's period.
            if (
                shown is not None
                and at < 4
                and names == shown[0]
                and year is None
                and _period(texts, fy_end) is None
                and not any(_YEAR.search(t) for t in before)
            ):
                texts = shown[1]
            shown = (names, texts)
            before = []
            if instant:
                continue
            period = _period(texts if year is None else [f"{year}年度"], fy_end)
            # A NOTE THAT STATES ONE YEAR AND NEVER NAMES IT: Changshu Rural Commercial Bank's
            # segment table sits under `2、分部信息` with only its unit above it, and the report
            # carries no prior-year table (measured 2026-12-20). A table under the note's heading,
            # naming no year, no period and no date, states the report's own year; where two such
            # tables share a note, which is which cannot be told, and neither is read (below).
            defaulted = (
                period is None
                and heading is not None
                and stated is None
                and not any(_DATE.search(t) for t in texts)
            )
            if defaulted:
                period = _period([f"{fy_end[:4]}年度"], fy_end)
            if period is None:
                out.no_year += 1
                continue
            if scale is None:
                out.no_unit += 1
                continue
            if year is not None:  # only the newest year's columns
                keep = [c for c, col in enumerate(columns) if col.year == year]
                columns = [columns[c] for c in keep]
                rows = [[row[0], *(row[1 + c] for c in keep)] for row in rows]
            if rows and not rows[0][0] and any(_FIGURE.match(c) for c in rows[0][1:]):
                # FIGURES WRAPPED ONTO A SECOND LINE leave their first halves on a line with no
                # label, which the grid reads as a header row and names the columns by
                # (`21,806,002,4`, 平煤股份 000983 FY2025, measured 2026-12-23). Refused, not
                # guessed: which halves join cannot be told from the positions alone.
                out.wrapped += 1
                continue
            table = sn.Table(rows=[["", *(c.name for c in columns)], *rows], before=texts)
            computed = _with_computed_revenue(table, vocabulary)
            table = computed or table
            anchors = _anchors(table, vocabulary, scale, period)
            # A TABLE UNDER A GEOGRAPHY HEADING (`(2) 地区信息`) is a geographic disclosure, never
            # the operating segments, and stays unread. Only a table of places under the note's
            # own heading may be a bank's regional segments (below).
            axes = {"business": NOTE_AXIS}
            if sn._kind(texts, vocabulary) != "geography":
                axes["geography"] = _REGIONS
            facts = sn.read_grid(
                table, anchors, vocabulary, scale=scale, axes=axes, prefix=PREFIX, to_rounding=True
            )
            if computed is not None:
                facts = [
                    replace(f, computed=True) if f.metric_code == "revenue" else f for f in facts
                ]
            if facts:
                if defaulted:
                    guessed.append(len(read))
                read.append((index, facts))
    if len(guessed) > 1:
        out.no_year += len(guessed)
        read = [entry for n, entry in enumerate(read) if n not in guessed]
    # REGIONAL OPERATING SEGMENTS ARE THE SEGMENTS WHERE A BANK REPORTS NO OTHER (the user's
    # decision, 2026-12-20): Hua Xia, Qilu and most city banks manage by region (`京津冀地区`,
    # `长三角地区`), and their segment note states no business split at all. Such a split is filed
    # on the operating-segment axis, as the note files it. A regional table beside a business one
    # (Postal Savings, China Construction Bank) is where the bank earns, and the business split
    # stands: a regional table is taken only for a (period, metric) no business table states.
    business = {
        (f.period_ending, f.metric_code) for _, fs in read for f in fs if f.axis != _REGIONS
    }
    read = [
        (index, [replace(f, axis=NOTE_AXIS) if f.axis == _REGIONS else f for f in fs])
        for index, fs in read
        if all(f.axis != _REGIONS or (f.period_ending, f.metric_code) not in business for f in fs)
    ]
    read = [(index, fs) for index, fs in read if fs]
    last: dict[tuple[str, str], int] = {}
    for n, (_, facts) in enumerate(read):
        for f in facts:
            last[(f.period_ending, f.metric_code)] = n
    for n, (index, facts) in enumerate(read):
        kept = [f for f in facts if last[(f.period_ending, f.metric_code)] == n]
        if kept:
            out.facts += kept
            out.pages.append(index + 1)
    return out


#: The components of a bank's 营业收入 as its income statement lists them (CAS): a note that prints
#: these and no 营业收入 row states its revenue in parts. A trailing `/(支出)` or `(损失)` names the
#: sign, not the line.
_BANK_COMPONENT = re.compile(
    r"^(利息净收入|净利息收入|手续费及佣金净收入|净手续费及佣金收入|投资(?:净)?(?:收益|损益)|其他收益"
    r"|公允价值变动(?:净)?(?:收益|损益)|汇兑(?:净)?(?:收益|损益)|其他业务收入|资产处置(?:收益|损益))$"
)
#: The two components a bank's note must print, in either word order (`净利息收入`, 9900006641).
_NET_INTEREST = frozenset({"利息净收入", "净利息收入"})
_NET_FEES = frozenset({"手续费及佣金净收入", "净手续费及佣金收入"})
#: Its closing bracket may be lost to the next item (`利息净收入/ (支出`, Agricultural Bank 2024).
_SIGN_NOTE = re.compile(r"\s*/?\s*\(\s*(?:支出|损失|净损失|净支出|亏损)\s*\)?$")  # text is NFKC


def _with_computed_revenue(table: sn.Table, vocabulary: sn.NoteVocabulary) -> sn.Table | None:
    """The table with a 营业收入 row summed from its components, where a bank's note prints them and
    no revenue row: Agricultural Bank, Postal Savings and Bank of Chongqing (the user's decision,
    2026-12-20: compute it, keep it only where it reconciles, mark it computed). None when the table
    states its revenue, or is not a bank's (net interest and net fee income are both required, and
    three components at least). The components stay as printed in the note table."""
    rows = table.rows[1:]
    if any(sn.role_of(r[0], vocabulary) == "revenue" for r in rows if r):
        return None
    parts = [r for r in rows if r and _BANK_COMPONENT.match(_SIGN_NOTE.sub("", r[0]))]
    names = {_SIGN_NOTE.sub("", r[0]) for r in parts}
    if (
        len(parts) < 3
        or not names & _NET_INTEREST
        or not names & _NET_FEES
        or len(names) < len(parts)
    ):
        return None
    width = len(table.rows[0])
    sums: list[str] = []
    for c in range(1, width):
        values = [sn.number(r[c]) if c < len(r) and r[c] else None for r in parts]
        if all(v is None for v in values):
            sums.append("")
            continue
        total = sum(v or 0.0 for v in values)
        sums.append(str(int(total)) if float(total).is_integer() else repr(total))
    return sn.Table(rows=[*table.rows, ["营业收入", *sums]], before=table.before)


#: Labels naming a company's revenue from OUTSIDE it: where a table states one, a gross row
#: beside it (with intersegment sales) is not anchored.
_EXTERNAL = re.compile(r"对外交易收入|来自外部客户的收入|外部客户收入|对外营业收入|外部营业收入")


def _anchors(
    table: sn.Table, vocabulary: sn.NoteVocabulary, scale: float, period: tuple[str, str]
) -> list[sn.Anchor]:
    """Each metric row's own total, as the figure its members must add up to."""
    header = table.rows[0]
    total_col = next(
        (c for c, name in enumerate(header) if c and sn.role_of(name, vocabulary) == "total"), None
    )
    if total_col is None:
        return []
    # A GROSS ROW BESIDE AN ELIMINATION COLUMN: the members add up to the total LESS the
    # elimination, so both are offered and the members' own sum chooses (Bank of China's 营业收入:
    # 663,127 of segments, (4,817) eliminated, 658,310 in all). Offering cannot pick a wrong target:
    # an anchor is taken only where the members already add up to it.
    eliminations = [
        c for c, name in enumerate(header)
        if c and c != total_col and sn.role_of(name, vocabulary) in ("adjustment", "skip")
    ]  # fmt: skip
    found: list[tuple[str, str, float]] = []
    for row in table.rows[1:]:
        metric = sn.role_of(row[0], vocabulary)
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
            found.append((metric, f"{row[0]}:分部合计", (value - eliminated) * scale))
    external = any(m == "revenue" and _EXTERNAL.search(label) for m, label, _ in found)
    return [
        sn.Anchor(f"cninfo:{label}", value, period[0], period[1], None, "CNY")
        for metric, label, value in found
        if not (external and metric == "revenue" and not _EXTERNAL.search(label))
    ]


#: How many pages after the note's heading may hold its tables when they do not name the note:
#: Industrial Bank opens `八、分部报告` and prints its tables on the pages after, with no running
#: header naming it.
_AFTER_HEADING = 3


def candidate_pages(page_texts: Callable[[int], str], count: int) -> list[int]:
    """The pages to itemise: each that names the note and carries a total, with the pages either
    side, and each that opens the note as a heading, with the pages after it. The note runs on to
    the next page, and the page before states what the hit page may not: Ping An prints its unit
    only in the running header of even pages, and opens the note (`七、分部报告`) on the page
    before its first table."""
    found: set[int] = set()
    for index in range(count):
        text = page_texts(index)
        if not _PAGE_HINT.search(text):
            continue
        if _TOTAL_HINT.search(text):
            found.update((index - 1, index, index + 1))
        lines = (_FILLER.sub("", unicodedata.normalize("NFKC", t)) for t in text.splitlines())
        if any(_NOTE_HEADING.match(re.sub(r"\s+", "", t)) for t in lines):
            found.update(range(index, index + 1 + _AFTER_HEADING))
    return sorted(i for i in found if 0 <= i < count)


def read_document(
    document: object,
    fy_end: str,
    vocabulary: sn.NoteVocabulary,
    items_of: Callable[[object, int], Sequence[object]],
    turned: Callable[[str], str] = str,
) -> NoteResult:
    """A pdfium document's segment note. `turned` is what `items_of` does to the text, for the pages
    looked through before any is itemised (`cn_script.simplified`)."""
    pdf = document

    def page_text(index: int) -> str:
        page = pdf[index]  # type: ignore[index]
        try:
            return turned(str(page.get_textpage().get_text_range()))
        finally:
            page.close()

    count = len(pdf)  # type: ignore[arg-type]
    pages = [(i, _lines(_items(items_of(document, i)))) for i in candidate_pages(page_text, count)]
    result = read_page_lines(pages, fy_end, vocabulary)
    if result.no_unit and pages:
        # A UNIT STATED ONCE FOR ALL THE NOTES, before the segment note's pages: Bank of Jiangsu
        # states `人民币千元` with its statements and never on the note's pages, so all four of its
        # note tables were refused for want of a unit (measured 2026-12-20). The nearest statement
        # before the note is the notes' own.
        scale = unit_before(page_text, pages[0][0])
        if scale is not None:
            result = read_page_lines(pages, fy_end, vocabulary, default_scale=scale)
    return result


#: How far before the segment note to look for the unit the notes are stated in.
_UNIT_REACH = 200


def per_share(text: str, at: int) -> bool:
    """A unit set after a per-share label states that figure's unit, never the notes': Ping An's
    `基本每股收益(人民币元)` on the page before its segment note made its revenue a millionfold too
    small (measured 2026-12-20)."""
    return "每股" in text[max(0, at - 10) : at]


#: A unit stated for ALL the notes: `除特别注明外`, `除另有注明外`, `除另有说明外` before it.
_NOTES_WIDE = re.compile(r"除(?:特别|另有|非另有)?(?:注明|说明|指明)(?:者)?外")


#: The first note, right after a unit set over the notes: 长沙银行's `单位：人民币千元`, then
#: `一、本行基本情况`.
_NOTES_BEGIN = re.compile(
    r"元[)）]?[一1][、.\uff0e]"
    r"(?:公司|本行|本集团|集团|本公司)?(?:的)?基本情况"
)


def notes_wide(text: str, at: int) -> bool:
    """Whether a unit statement at `at` is made for every note: after `除…外` within 15 characters.
    A table's own `单位:万元` is not: Guosheng's segment note is in yuan with cents, and the 万元
    of a structured-entity table 22 pages earlier made it ten thousand times too large (measured
    2026-12-20)."""
    if _NOTES_BEGIN.search(text[at : at + 45]):
        return True
    return bool(_NOTES_WIDE.search(text[max(0, at - 15) : at + 1]))


def unit_before(page_text: Callable[[int], str], first: int) -> float | None:
    """The scale of the last NOTES-WIDE unit statement on the nearest page before `first` that
    states one: the notes' running header (`_UNIT_RUNNING`), a presented unit (`以…列示`), or a
    unit after `除特别注明外`. None when that statement is in another currency, or none is found
    within `_UNIT_REACH`."""
    for index in range(first - 1, max(-1, first - 1 - _UNIT_REACH), -1):
        text = re.sub(r"\s+", "", unicodedata.normalize("NFKC", page_text(index)))
        found = [
            m
            for pattern in (_UNIT, _UNIT_BARE, _UNIT_PRESENTED, _UNIT_RUNNING)
            for m in pattern.finditer(text)
            if not per_share(text, m.start())
            and (pattern in (_UNIT_PRESENTED, _UNIT_RUNNING) or notes_wide(text, m.start()))
        ]
        if found:
            last = max(found, key=lambda m: m.start())
            return None if last.group(1) in ("港币", "美元") else _SCALE[last.group(2)]
    return None
