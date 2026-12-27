"""China's revenue tables found by their figures and read by their columns: the last form tried.

`cn_pdf` opens a table at a heading it knows and a header whose labels stand whole on one line. Of
163 full reports of 2025 and 2026 read into nothing (2026-12-26), 32 print the mandated tables all
the same:
- under a heading of their own (`按行业、业务及地区划分的营业收入` at 中兴通讯);
- with a label broken over lines (`营业收` / `入` at 马钢, `营业` / `收入` at 复星医药);
- or in the filer's words (`主营业收入` at 湘电 and 中石化油服).

So here a table is what its FIGURES are: the columns are where the figures under a header line up,
a column's name is everything set over it read from the top, and the table is one of revenue when
one column says so and another beside it is its cost or its share of the total. Nothing about the
heading is needed but which way the table splits, and the groups inside it usually say that too.

READ LAST AND KEPT ONLY IF IT ADDS UP: `cn_pdf` tries this where its own forms place nothing, and
only the figures that reconcile are kept (`facts_from_rows`).
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass, replace
from itertools import pairwise

from muffin_ingest.facets import cn_pdf as cp

#: What a column's whole text says, its year, unit and marks taken out.
_REVENUE = re.compile(r"^(主营业务?|主营|营业|销售)?总?收入(金额)?$|^金额$")
_COST = re.compile(r"^(主营业务?|主营|营业|销售)总?(成本|支出)$")
#: A share of the REVENUE: `占营业成本比重` beside `金额` heads what the products cost.
_SHARE = re.compile(r"^占(?!.*成本)")
_BEFORE = re.compile(r"上年|上期|同期|去年|比上|增减|增长|变动|同比")
_YEAR = re.compile(r"20\d\d年?度?(1[-~至]12月)?")
#: `注`, and a unit: in brackets, or bare as `人民币千元`.
_MARKS = re.compile(r"[（(][^（()）]*[)）]?|人民币|百万元|千万元|亿元|万元|千元|注\d?|[:：]")
_UNIT = re.compile(r"(亿元|千万元|百万元|万元|千元|元)")

#: The way a table splits, from its title, its name column's label, or a group's own row. `业务`
#: is what a company sells: 中兴通讯's `按业务划分` lists carriers' networks, consumer and
#: government business.
_AXES = (
    ("cninfo:分行业", re.compile(r"行业")),
    ("cninfo:分产品", re.compile(r"产品|业务|板块|领域")),
    ("cninfo:分地区", re.compile(r"地区|区域|市场")),
)
#: A group's own row: `分行业`, `一、按行业划分`, 沪士电子's `按PCB应用领域`.
_GROUP = re.compile(
    r"^(?:[一二三四五六七八九十\d]+[、.\uff0e])?(?:主营业务)?[按分]"
    r"(?P<by>[^,，。、]{0,6}(?:行业|产品|商品|业务|板块|领域|地区|区域|模式|渠道|客户))"
    r"(?:类别|类型|划分|分类|情况)?[:：]?$"
)
_KEPT = re.compile(r"模式|渠道|客户")
#: The company's revenue, set over the rows it is the sum of.
_WHOLE = re.compile(r"^(主营业务|营业)?总?收入(合计|总计)?$|^合计$|^总计$")
#: A note's mark at the end of a name.
_NOTED = re.compile(r"[（(]注\d*[)）]?$")
#: What follows a table: a note on it (中国石化's `注：毛利率=`), or the next section's heading
#: (复星医药's `（一）报告期内本集团主要经营进展`).
_AFTER = re.compile(r"^注\d*[:：.、]|^[（(][一二三四五六七八九十]+[)）]")
#: Part of a row, whatever it stands over: 湘电 sets `减少 3.31 个` over `百分点`.
_CHANGE = re.compile(r"(增加|减少|上升|下降|增长)[-\d]|百分点")
#: A title, never part of a column's name.
_TITLE = re.compile(
    r"情况|构成|划分|分析|单位|币种|适用|附注|^[（(]?[\d一二三四五六七八九十]+[)）、.\uff0e]"
)
#: The end of a sentence that introduces a table, and what else such a table may list.
_SENTENCE = re.compile(r"如下|所示|情况[:：]?$")
_OF_ANOTHER = re.compile(r"成本|费用|支出|贷款|存款|资产|负债|利润")
_COLUMN_WORDS = re.compile(r"金额|成本|毛利|比重|增减|^营业收入$")
_BY = re.compile(r"[分按](行业|产品|业务|板块|地区|区域)")
#: Heads a list of who bought or sold, not of what: 钱江摩托's five largest customers were its
#: products (FY2011), and add up to themselves.
_WHO = re.compile(r"(?:客户|单位|供应商)名称|前[五5]名")
#: A bank's fees, what they cost it and what is left, each a line: a statement, and no split.
_STATEMENT = re.compile(r"支出.*净收入|净收入.*支出")
_NAMES = re.compile(r"^(项目|分类标准|业务类别|类别|分类)$")

_FIGURE = re.compile(
    r"^[-(（]?\d{1,3}(?:,\d{3})*(?:\.\d+)?[)）]?%?$|^[-(（]?\d+(?:\.\d+)?[)）]?%?$"
)
#: An amount to the fen, and one cut off at a line's end.
_TO_THE_FEN = re.compile(r"^[-(]?\d{1,3}(?:,\d{3})+\.\d\d\)?$")
_CUT = re.compile(r"^[-(]?\d{1,3}(?:,\d{1,3})+[,.]?\d?$|^[-(]?\d{1,3},$")
_EMPTY = re.compile(r"^[-－—\u2013]+$|^不适用$|^/$")
_ONLY_YEAR = re.compile(r"^(19|20)\d\d$")
#: How far above its first row a header can start, and how far apart its lines are.
_HEADER_HEIGHT = 120.0
_HEADER_GAP = 34.0
#: What a header says, and no row between two rows of figures.
_NEXT_HEADER = re.compile(r"金额|收入|成本|单位")
#: Rows read to find where the columns are.
_SAMPLE = 12


@dataclass(frozen=True, slots=True)
class _Cell:
    s: str
    x: float
    end: float
    y: float

    @property
    def centre(self) -> float:
        return (self.x + self.end) / 2


@dataclass(frozen=True, slots=True)
class _Header:
    """A table's header: the lines it covers, and its columns."""

    first: int
    last: int
    revenue: tuple[float, float]
    cost: tuple[float, float] | None
    #: Where the names end: left of every column.
    names_end: float
    axis: str | None
    scale: int
    expenditure: bool
    #: The table states its unit, or prints its figures to the fen.
    unit_known: bool
    #: Lines over the first row that are its name's: 中国石化's `勘探及开` over `发`.
    lead: tuple[int, ...] = ()


def _cells(items: Sequence[cp.TextItem]) -> list[list[_Cell]]:
    """The page's lines, top first, each left to right: a figure set in pieces made one."""
    lines: list[list[_Cell]] = []
    cells = [
        _Cell(s, i.x, i.end if i.end is not None else i.x + 5.0 * len(s), i.y)
        for i in items
        if (s := re.sub(r"\s+", "", unicodedata.normalize("NFKC", i.s)))
    ]
    for cell in sorted(cells, key=lambda c: (-c.y, c.x)):
        if lines and lines[-1][0].y - cell.y <= 2.5:
            lines[-1].append(cell)
        else:
            lines.append([cell])
    return _unwrapped([_joined(sorted(line, key=lambda c: c.x)) for line in lines])


def _unwrapped(lines: Sequence[list[_Cell]]) -> list[list[_Cell]]:
    """The lines with each amount set over two of them put together: 联影医疗's `13,152,331,220`
    over `.92`. Only where the two make an amount to the fen and the first is none by itself, so a
    figure over another row's is never joined to it."""
    out = [list(line) for line in lines]
    for n, line in enumerate(out):
        for k, cell in enumerate(line):
            if not _CUT.match(cell.s):
                continue
            for below in out[n + 1 : n + 3]:
                rest = next(
                    (c for c in below if c.x < cell.end and c.end > cell.x
                     and cell.y - c.y <= 18 and _TO_THE_FEN.match(cell.s + c.s)),
                    None,
                )  # fmt: skip
                if rest is not None:
                    line[k] = _Cell(
                        cell.s + rest.s, min(cell.x, rest.x), max(cell.end, rest.end), cell.y
                    )
                    below.remove(rest)
                    break
    return [line for line in out if line]


def _joined(line: Sequence[_Cell]) -> list[_Cell]:
    out: list[_Cell] = []
    for cell in line:
        prev = out[-1] if out else None
        if (
            prev is not None
            and abs(cell.x - prev.end) <= 1.5
            and re.fullmatch(r"[-\d,.()%]+", prev.s + cell.s)
            and _FIGURE.match(prev.s + cell.s)
        ):
            out[-1] = _Cell(prev.s + cell.s, prev.x, cell.end, prev.y)
        else:
            out.append(cell)
    return out


def _is_figure(cell: _Cell) -> bool:
    return bool(_FIGURE.match(cell.s) or _EMPTY.match(cell.s)) and not _ONLY_YEAR.match(cell.s)


def _is_data(line: Sequence[_Cell]) -> bool:
    """A row of figures: two of them, one an amount (a percentage alone heads nothing), and no
    sentence that states some."""
    figures = [c for c in line if _is_figure(c)]
    prose = any(re.search(r"[,，。;；].*[㐀-鿿]|[㐀-鿿].*[,，。;；]", c.s) for c in line)
    return len(figures) >= 2 and not prose and any("," in c.s or "." in c.s for c in figures)


def _text(line: Sequence[_Cell]) -> str:
    return "".join(c.s for c in line)


def _amount(s: str) -> float | None:
    if s.endswith("%") or not _FIGURE.match(s):
        return None
    value = float(re.sub(r"[-,()（）]", "", s))
    return -value if s[0] in "-(（" else value


def _spans(rows: Sequence[Sequence[_Cell]]) -> list[tuple[float, float]]:
    """Where the columns are: the figures of the rows, those that overlap taken together. A cell
    of one dash says where no column is."""
    spans: list[list[float]] = []
    for cell in sorted((c for r in rows for c in r if _is_figure(c)), key=lambda c: c.x):
        if spans and cell.x < spans[-1][1] - 1.0:
            spans[-1][1] = max(spans[-1][1], cell.end)
        else:
            spans.append([cell.x, cell.end])
    return [(a, b) for a, b in spans]


def _plain(text: str) -> str:
    return _MARKS.sub("", _YEAR.sub("", text))


def _axis_of(text: str) -> str | None:
    """The first way of splitting a text names, or None. `主营业务` names the main business."""
    text = text.replace("主营业务", "")
    found = [(m.start(), axis) for axis, p in _AXES if (m := p.search(text))]
    return min(found)[1] if found else None


def _header_at(
    lines: Sequence[list[_Cell]], first_row: int, scale: int | None, year: int
) -> _Header | None:
    """The header over the row at `first_row`, or None where the lines above it are none."""
    rows = []
    for line in lines[first_row : first_row + 4 * _SAMPLE]:
        if _is_data(line):
            rows.append(line)
        elif _NEXT_HEADER.search(_text(line)):  # another table's columns stand elsewhere
            break
        if len(rows) == _SAMPLE:
            break
    spans = _spans(rows)
    if len(spans) < 2:
        return None
    top = lines[first_row][0].y
    block: list[int] = []
    for n in range(first_row - 1, -1, -1):
        above = lines[n]
        edge = lines[block[-1]][0].y if block else top
        if _is_data(above) or above[0].y - top > _HEADER_HEIGHT or above[0].y - edge > _HEADER_GAP:
            break
        block.append(n)
    if any(_WHO.search(_text(lines[n])) for n in block):
        return None
    # Halfway between two columns' figures; and halfway from the first to the longest name.
    bounds = [(a[1] + b[0]) / 2 for a, b in pairwise(spans)]
    left = spans[0][0]
    names = [c.end for ln in lines[first_row : first_row + _SAMPLE] for c in ln
             if not _is_figure(c) and c.end <= left + 2]  # fmt: skip
    names_end = (max(names) + left) / 2 if names else left - 6
    edges = [names_end, *bounds, float("inf")]
    # Lines nearest the rows that say nothing of a column are the first row's own name.
    lead = []
    while block and (
        _CHANGE.search(_text(lines[block[0]]))
        or (all(c.centre < names_end for c in lines[block[0]]) and not _heads(lines[block[0]]))
    ):
        lead.append(block.pop(0))

    def columns_of(used: Sequence[int]) -> tuple[str, list[str]]:
        name, columns = "", [""] * len(spans)
        for n in sorted(used):
            for cell in lines[n]:
                if cell.centre < names_end:
                    name += cell.s
                    continue
                at = next(k for k in range(len(spans)) if cell.centre < edges[k + 1])
                columns[at] += cell.s
        return name, columns

    labels = [
        n for n in block
        if not (_TITLE.search(_text(lines[n])) and not _COLUMN_WORDS.search(_text(lines[n])))
        and not _spanning(lines[n], spans)
    ]  # fmt: skip
    # The fewest lines that say what the columns are, nearest the rows first: above them stand a
    # title and the end of the table before, 广深铁路's `业务` over `分地区`.
    whole_name, whole = columns_of(labels)
    # The sentence that introduces the table, the nearest first.
    said = next((t for n in block if len(t := _text(lines[n])) >= 8 and _SENTENCE.search(t)), "")
    opens = "".join(c.s for c in lines[first_row] if c.centre < names_end)
    of_revenue = ("收入" in said and not _OF_ANOTHER.search(said)) or (
        "收入" in opens
        and _WHOLE.match(opens) is not None  # 国盛金控's `总收入合计`, over its lines
    )
    for count in range(1, len(labels) + 1):
        used = labels[:count]
        name, columns = columns_of(used)
        found = _roles(columns, whole, year, of_revenue)
        if found is None:
            continue
        revenue, cost, expenditure = found
        titles = [_text(lines[n]) for n in block if n not in labels]
        bracketed = "".join(re.findall(r"[（(].*?[)）]|人民币.*?元", whole[revenue]))
        unit = (
            _UNIT.search(bracketed)
            or cp._UNIT.search(whole_name)
            or next(
                (
                    u
                    for t in titles
                    for said in re.split(r"单[位元]", t)[1:2]
                    if (u := _UNIT.search(said))
                ),
                None,
            )
        )
        stated = cp._SCALE[unit.group(1)] if unit else scale
        amounts = [c.s for r in rows for c in r if _within(c, spans[revenue])]
        # `分地` over `区`, with the end of the row above them: 广深铁路's `业务分地区`.
        by = _BY.search(whole_name)
        axis = _axis_of(by[0]) if by else None if _NAMES.match(name) else _axis_of(name)
        if axis is None:
            axis = next((a for t in titles if (a := _axis_of(t)) and "占" not in t), None)
        if expenditure and axis == "cninfo:分产品":
            axis = cp._BROKER_AXIS  # a securities firm's lines, as `cn_pdf` names them
        return _Header(
            first=min(used),
            last=max(used),
            revenue=spans[revenue],
            cost=None if cost is None else spans[cost],
            names_end=left - 1,
            axis=axis,
            scale=stated or 1,
            expenditure=expenditure,
            unit_known=stated is not None or any(re.search(r"\.\d\d$", a) for a in amounts),
            lead=tuple(lead),
        )
    return None


def _heads(line: Sequence[_Cell]) -> bool:
    """A name column's label, or a group's row: never part of the first row's name."""
    text = _text(line)
    return bool(
        _GROUP.match(text) or _NAMES.match(text) or re.match(r"^[分按]|^项目|^产品$|^地区", text)
    )


def _spanning(line: Sequence[_Cell], spans: Sequence[tuple[float, float]]) -> bool:
    """A line of one text set over three columns or more: a title or a sentence."""
    return any(sum(c.x < b and c.end > a for a, b in spans) >= 3 for c in line)


def _roles(
    columns: Sequence[str], whole: Sequence[str], year: int, of_revenue: bool
) -> tuple[int, int | None, bool] | None:
    """The revenue column and its cost column, the first of each that is this year's, where the
    header says the table is one of revenue: a cost or a share of the revenue stands beside it.
    `whole` is everything over each column, its year with it, and `of_revenue` whether the sentence
    over the table, or the total it opens with, says that is what it lists."""

    def this_year(k: int) -> bool:
        last = str(year - 1) in whole[k] and str(year) not in whole[k]
        return not _BEFORE.search(columns[k]) and not last

    plain = [_plain(c) if this_year(k) else "" for k, c in enumerate(columns)]
    revenue = next((k for k, c in enumerate(plain) if _REVENUE.match(c)), None)
    if revenue is None:
        return None
    cost = next((k for k, c in enumerate(plain) if k > revenue and _COST.match(c)), None)
    shares = [c for c in plain[revenue + 1 :] if _SHARE.match(c)]
    # `金额` and `占比` alone head anything: 中信银行's loans by region stand under them, and
    # 昊海生科's product lines under a sentence naming their revenue.
    named = plain[revenue] != "金额" or of_revenue or any("收入" in c for c in shares)
    if cost is None and not (shares and named):
        return None
    return revenue, cost, cost is not None and "支出" in plain[cost]


def tables_of(
    items: Sequence[cp.TextItem], rules: Sequence[cp.Rule], scale: int | None, year: int
) -> list[list[cp.CnSegmentRow]]:
    """The rows of the page's revenue tables, those with the revenue's shares and those with its
    costs apart: a Shenzhen report states the whole revenue in the first, and in the second only
    the lines of over 10% of it, or the main business. `scale` is the unit in force above the page,
    None where none is stated: a table of whole figures is then not read, since thousands taken for
    yuan are a thousand times too small."""
    lines = _cells(items)
    shares: list[cp.CnSegmentRow] = []
    costs: list[cp.CnSegmentRow] = []
    read: tuple[set[str], set[str]] = (set(), set())
    k = 0
    while k < len(lines):
        if (unit := cp._UNIT.search(_text(lines[k]))) is not None:
            scale = cp._SCALE[unit.group(1)]
        if not _is_data(lines[k]) or (k and _is_data(lines[k - 1])):
            k += 1
            continue
        header = _header_at(lines, k, scale, year)
        if header is None:
            k += 1
            continue
        costed = header.cost is not None
        out = costs if costed else shares
        k = _read_table(lines, k, header, rules, read[costed], out, scale, year)
    return [t for t in (shares, costs) if t]


def _read_table(
    lines: Sequence[list[_Cell]],
    start: int,
    header: _Header,
    rules: Sequence[cp.Rule],
    read: set[str],
    out: list[cp.CnSegmentRow],
    scale: int | None,
    year: int,
) -> int:
    """The rows under a header, each group on its axis, into `out`; the line after the table."""
    axis = header.axis
    kept = False
    rows: list[cp._Row] = []
    names: list[tuple[float, str]] = []
    cost_metric = "operating_expenses" if header.expenditure else "cost_of_revenue"

    def close() -> None:
        nonlocal rows, names
        listed = " ".join(text for _, text in names)
        if (
            rows
            and header.unit_known
            and (kept or axis is None or axis not in read)
            and (header.expenditure or not _STATEMENT.search(listed))
        ):
            found = _named(rows, names, rules, header, kept)
            out.extend(found)
            if not kept:
                read.update(r.axis for r in found if not r.stated_total)
        rows, names = [], []

    # The first group's row stands between the header and the first figures.
    for n in header.lead:
        names.append((lines[n][0].y, "".join(c.s for c in lines[n] if c.centre < header.names_end)))
    for n in range(header.last, start):
        if (group := _GROUP.match(_text(lines[n]))) is not None:
            axis, kept = _group_axis(group)
    k = start
    while k < len(lines):
        line = lines[k]
        text = _text(line)
        figures = [c for c in line if _is_figure(c) and c.centre > header.names_end]
        label = "".join(c.s for c in line if c.centre < header.names_end and not _is_figure(c))
        if _AFTER.match(text):
            break
        if not figures:
            group = _GROUP.match(text)
            if group is not None:
                close()
                axis, kept = _group_axis(group)
                k += 1
                continue
            following = next(
                (n for n in range(k, min(k + 9, len(lines))) if _is_data(lines[n])), None
            )
            if following is not None and following > k and re.search(r"收入|金额", text):
                again = _header_at(lines, following, scale, year)
                if again is not None and again.first <= k:
                    break
            crosses = any(
                re.search(r"[㐀-鿿]", c.s) and c.x < header.names_end < c.end - 12 for c in line
            )
            if cp._TABLE_ENDS.search(text) or crosses or cp._UNIT.search(text):
                break
        if label and not cp._PAGE_NUMBER.match(label):
            names.append((line[0].y, label))
        cell = next((c for c in figures if _within(c, header.revenue)), None)
        value = _amount(cell.s) if cell is not None else None
        if value is not None:
            beside = next((c for c in figures if header.cost and _within(c, header.cost)), None)
            cost = _amount(beside.s) if beside is not None else None
            rows.append(
                cp._Row(
                    axis=axis or "",
                    revenue=cp._scaled(value, header.scale),
                    cost=None if cost is None else cp._scaled(cost, header.scale),
                    top=line[0].y,
                    bottom=line[0].y,
                    names=[],
                    kept=kept,
                    cost_metric=cost_metric,
                )
            )
        k += 1
    close()
    return max(k, start + 1)


def _within(cell: _Cell, column: tuple[float, float]) -> bool:
    return column[0] - 2 <= cell.centre <= column[1] + 2


def _group_axis(group: re.Match[str]) -> tuple[str | None, bool]:
    by = group.group("by")
    if _KEPT.search(by):
        return f"cninfo:分{by}", True
    return _axis_of(by.replace("商品", "产品")), False


def _named(
    rows: list[cp._Row],
    names: Sequence[tuple[float, str]],
    rules: Sequence[cp.Rule],
    header: _Header,
    kept: bool,
) -> list[cp.CnSegmentRow]:
    """A group's rows with their names: each name line to the row whose cell holds it."""
    x = header.names_end - 12
    borders = sorted({round(r.y, 1) for r in rules if r.x0 <= x <= r.x1})
    for drawn in (borders, []):
        for row in rows:
            row.names.clear()
        for y, text in names:
            best = cp._holding_row(rows, y, drawn)
            if best is not None:
                rows[best].names.append((y, text))
        # A table over a page break can lose a border: its names then go to the nearest figures.
        if all(row.names for row in rows):
            break
    named = [
        (cp.tidy_member_name("".join(t for _, t in sorted(r.names, key=lambda n: -n[0]))), r)
        for r in rows
    ]
    named = [(_NOTED.sub("", n), r) for n, r in named]
    # The company's revenue over the rows: what every group is a split of, and no part of one.
    whole = [
        cp.CnSegmentRow(cp._COMPOSITION_AXIS, n, r.revenue, None, stated_total=True)
        for n, r in named[:1]
        if _WHOLE.match(n) and not kept
    ]
    named = named[len(whole) :]
    # A last row that adds up every one above it is their total, whatever else its cell holds. Taken
    # for a line, it makes the split twice the revenue, and that adds up to itself.
    if len(named) > 2:
        *members, (last, total) = named
        if abs(sum(r.revenue for _, r in members) - total.revenue) <= 0.01 * header.scale * len(
            named
        ):
            named[-1] = (last if cp._TOTAL.search(last) else "合计", total)
    if not rows[0].axis:
        if header.cost is not None or len(named) < 2:
            return whole
        # `营业收入构成` with no group named lists what is sold: 沪士电子's boards, rents and scrap.
        for _, r in named:
            r.axis = "cninfo:分产品"
    if kept:
        return [
            cp.CnSegmentRow(r.axis, n, r.revenue, r.cost, kept=True, cost_metric=r.cost_metric)
            for n, r in named
            if n and not cp._TOTAL.search(n)
        ]
    listed = cp._without_restated_totals([(n, r) for n, r in named if n])
    listed = [r if r.stated_total else replace(r, name=cp._label(r.name)) for r in listed]
    return [*whole, *cp._nested(listed, step=0.01 * header.scale)]
