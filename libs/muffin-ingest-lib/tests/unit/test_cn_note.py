"""China's segment note, read from the positions of its text (Phase 6c step 6).

The fixtures are the text items of three 2026 reports (FY2025), captured whole on the node from
`cn_pdf.page_items` over exactly the pages `cn_note.candidate_pages` picks:
  - ICBC (a bank): segments 公司金融/个人金融/资金/其他, revenue labelled 营业收入;
  - PetroChina: wrapped headers (油气和 / 新能源), figures in pieces, a gross 分部收入 row beside
    the external 对外交易收入;
  - Ping An (an insurer): a member that carries the eliminations (其他业务及合并抵销), and the unit
    printed only on the page before the table.
Re-capture: tests/fixtures/capture.md (cninfo_note).
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from muffin_ingest.facets import cn_note
from muffin_ingest.facets import segment_note as sn

from . import cninfo_note_rules as rules

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "cninfo_note"
FY = "2025-12-31"


Lines = list[list[cn_note.Item]]


def pages_of(name: str, drop: frozenset[int] = frozenset()) -> list[tuple[int, Lines]]:
    data = json.loads((FIXTURES / f"{name}.json").read_text())
    out = []
    for key in sorted(data["items"], key=int):
        if int(key) in drop:
            continue
        raw = [SimpleNamespace(s=s, x=x, y=y, end=e) for s, x, y, e in data["items"][key]]
        out.append((int(key), cn_note._lines(cn_note._items(raw))))
    return out


def split(result: cn_note.NoteResult, metric: str, period: str) -> dict[str, float]:
    """The placed split of one metric and period: member -> value in yuan millions."""
    return {
        f.member_code.removeprefix("cninfo:"): round(f.value / 1e6)
        for f in result.facts
        if f.metric_code == metric and f.period_ending == period and f.partition_id == 1
    }


def read(name: str, **kw: object) -> cn_note.NoteResult:
    return cn_note.read_page_lines(pages_of(name, **kw), FY, rules.vocabulary())  # type: ignore[arg-type]


# ── The three reports ──────────────────────────────────────────────────────────────────────────


def test_a_bank_s_note_is_read_as_its_revenue_split_for_both_years() -> None:
    result = read("icbc")
    assert split(result, "revenue", "2025-12-31") == {
        "公司金融业务": 410676, "个人金融业务": 327739, "资金业务": 93990, "其他": 5865,
    }  # fmt: skip
    assert split(result, "revenue", "2024-12-31") == {
        "公司金融业务": 393953, "个人金融业务": 324882, "资金业务": 95967, "其他": 7001,
    }  # fmt: skip
    revenue = [f for f in result.facts if f.metric_code == "revenue" and f.period_ending == FY]
    assert {f.reconciled_to for f in revenue} == {838_270e6}
    assert {f.axis for f in result.facts} == {cn_note.NOTE_AXIS}
    assert {f.currency for f in result.facts} == {"CNY"}
    assert {f.period_type for f in result.facts} == {"annual"}
    assert {f.period_start for f in revenue} == {"2025-01-01"}


def test_the_external_row_is_the_revenue_where_a_gross_row_stands_beside_it() -> None:
    """分部收入 (4,882,272) carries intersegment sales; 对外交易收入 (2,864,469) is the company's
    revenue. Anchoring both would let the gross row, read first, win the period."""
    result = read("petrochina")
    revenue = split(result, "revenue", FY)
    assert revenue == {
        "油气和新能源": 135029, "炼油化工和新材料": 326429, "销售": 1822223,
        "天然气销售": 578857, "总部及其他": 1931,
    }  # fmt: skip
    assert sum(revenue.values()) == 2_864_469
    assert split(result, "revenue", "2024-12-31")["销售"] == 1878462


def test_a_member_carrying_the_eliminations_is_part_of_the_split() -> None:
    """Ping An's 其他业务及合并抵销 is negative and needed: without it the members exceed the
    total."""
    result = read("pingan")
    revenue = split(result, "revenue", FY)
    assert revenue["其他业务及合并抵销"] == -37083
    assert sum(revenue.values()) == 1_050_506
    assert len(revenue) == 6
    assert split(result, "operating_income", FY)["寿险及健康险"] == 124295


def test_the_unit_the_page_before_states_carries_to_the_table() -> None:
    """Ping An prints `金额单位为人民币百万元` on even pages only; its first table's page states
    none."""
    first_table = 248  # 0-based: the page holding 2025's revenue rows
    assert split(read("pingan"), "revenue", FY)
    without_prior = read("pingan", drop=frozenset({first_table - 1}))
    assert not split(without_prior, "revenue", FY)
    assert without_prior.no_unit >= 1


def test_a_balance_sheet_table_is_skipped() -> None:
    """A table stating only a date (`2025 年 12 月 31 日`) holds assets; no duration fact comes of
    it, and assets are no metric this reader writes."""
    result = read("icbc")
    assert result.no_year >= 1
    assert {f.metric_code for f in result.facts} == {"revenue", "operating_income"}


# ── The pieces ─────────────────────────────────────────────────────────────────────────────────


def item(s: str, x: float, end: float, y: float = 100.0) -> cn_note.Item:
    return cn_note.Item(s, x, y, end)


def test_a_figure_in_pieces_is_joined_while_flush() -> None:
    joined = cn_note._joined(
        [item("2,35", 312, 329), item("2", 330, 335), item(",", 335, 337), item("746", 337, 352)]
    )
    assert [i.s for i in joined] == ["2,352,746"]
    bracketed = cn_note._joined(
        [item("(", 252, 256), item("3", 256, 260), item(",", 260, 262), item("353", 262, 275),
         item(")", 275, 278)]
    )  # fmt: skip
    assert [i.s for i in bracketed] == ["(3,353)"]
    apart = cn_note._joined([item("135,029", 206, 239), item("326,429", 263, 295)])
    assert [i.s for i in apart] == ["135,029", "326,429"]


def line(y: float, *cells: tuple[str, float]) -> list[cn_note.Item]:
    return [cn_note.Item(s, x, y, x + 10 * len(s)) for s, x in cells]


def synthetic(heading: str, year_line: str, segments: tuple[str, str, str]) -> Lines:
    a, b, c = segments
    return [
        line(780, ("金额单位为人民币百万元", 90)),
        line(740, (heading, 90)),
        line(700, (year_line, 300)),
        line(680, (a, 220), (b, 300), (c, 380), ("合计", 460)),
        line(660, ("营业收入", 90), ("60", 230), ("30", 310), ("10", 390), ("100", 465)),
    ]


def test_the_next_note_ends_the_segment_note() -> None:
    """A table under `61 关联方关系及其交易` is no segment table, whatever its rows say."""
    note = synthetic("60 分部报告", "2025年", ("甲业务", "乙业务", "丙业务"))
    after = synthetic("61 关联方关系及其交易", "2025年", ("甲公司", "乙公司", "丙公司"))
    result = cn_note.read_page_lines([(0, note), (1, after)], FY, rules.vocabulary())
    assert set(split(result, "revenue", FY)) == {"甲业务", "乙业务", "丙业务"}


def test_one_table_per_period_and_metric_the_last_read() -> None:
    """The same year stated twice under different names (an MD&A summary, then the note) must not
    be unioned into one split worth twice the company."""
    summary = synthetic("经营分部", "2025年", ("公司业务", "个人业务", "资金"))
    note = synthetic("五、分部信息", "2025年", ("公司金融业务", "个人金融业务", "资金业务"))
    result = cn_note.read_page_lines([(0, summary), (1, note)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {"公司金融业务": 60, "个人金融业务": 30, "资金业务": 10}
    assert result.pages == [2]


def test_a_geography_table_is_not_read_as_business() -> None:
    page = synthetic("(2) 地区信息", "2025年", ("中国大陆", "香港", "其他地区"))
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert result.facts == []


@pytest.mark.parametrize(
    ("year_line", "expected"),
    [
        ("2025年", ("2025-01-01", "2025-12-31")),
        ("(a) 2025年度及2025年12月31日分部信息", ("2025-01-01", "2025-12-31")),
        ("于2024年12月31日及截至该日止年度的分部分析如下:", ("2024-01-01", "2024-12-31")),
        ("中国银行集团2025年12月31日及2025年", ("2025-01-01", "2025-12-31")),
        ("2025年12月31日", None),
        ("分部资产", None),
    ],
)
def test_the_year_a_table_covers(year_line: str, expected: tuple[str, str] | None) -> None:
    assert cn_note._period([year_line], FY) == expected


@pytest.mark.parametrize(
    ("line_text", "scale"),
    [
        ("(除特别注明外,金额单位为人民币百万元)", 1e6),
        ("单位:人民币千元", 1e3),
        ("(除特别注明外,货币单位均以人民币百万元列示)", 1e6),
        ("金额单位:万元", 1e4),
    ],
)
def test_the_unit_a_page_states(line_text: str, scale: float) -> None:
    found = cn_note._UNIT.search(line_text)
    assert found is not None and cn_note._SCALE[found.group(2)] == scale


def test_a_caption_naming_currency_and_unit_states_the_unit() -> None:
    """China Merchants Bank prints `（人民币百万元，百分比除外）` over its tables and states
    the unit no other way before its segment note."""
    unit_only = [line(780, ("(人民币百万元,百分比除外)", 90))]
    note = synthetic("54. 经营分部", "2025年", ("甲业务", "乙业务", "丙业务"))[1:]
    result = cn_note.read_page_lines([(0, unit_only), (30, note)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {"甲业务": 60, "乙业务": 30, "丙业务": 10}
    assert cn_note._UNIT_BARE.search("人民币百万元") is None, "a phrase in prose is no caption"


def test_a_total_column_and_an_eliminations_column_are_never_members() -> None:
    vocabulary = rules.vocabulary()
    assert sn.role_of("合计", vocabulary) == "total"
    assert sn.role_of("分部间抵销", vocabulary) in sn.STRUCTURAL
    assert sn.role_of("抵销", vocabulary) == "adjustment"
    assert sn.role_of("其他业务及合并抵销", vocabulary) is None
    assert sn.role_of("其中:对外交易收入", vocabulary) == "revenue"
    assert sn.role_of("减:分部间交易收入", vocabulary) == "skip"


def test_the_pages_either_side_of_a_hit_are_itemised() -> None:
    texts = {4: "经营分部 … 合计", 5: "合计", 9: "分部信息 合计"}
    pages = cn_note.candidate_pages(lambda i: texts.get(i, ""), 10)
    assert pages == [3, 4, 5, 8, 9]


def test_the_pages_after_the_note_s_heading_are_itemised() -> None:
    """Industrial Bank and Bank of Communications open the note on one page and print its tables
    on the pages after, with no running header naming it."""
    texts = {
        3: "八、分部报告\r\n本集团管理层通过审阅内部报告进行业绩评价",
        4: "甲业务 乙业务 合计",
        20: "本集团的经营分部如下，合计三个",  # a sentence naming the note is no heading
        40: "八、\uffa0分部信息",  # a heading set with a filler for its space
    }
    pages = cn_note.candidate_pages(lambda i: texts.get(i, ""), 50)
    assert pages == [3, 4, 5, 6, 19, 20, 21, 40, 41, 42, 43]


def test_the_heading_carries_only_to_the_next_page_and_the_unit_carries_on() -> None:
    """Across a gap the heading would carry from the accounting policies (`23 分部报告`) to an
    unrelated table hundreds of pages on. The unit is the notes' own: SF Holding states it once,
    sixty pages before its segment note."""
    opener = [line(780, ("金额单位为人民币百万元", 90)), line(740, ("23 分部报告", 90))]
    table = synthetic("", "2025年", ("甲业务", "乙业务", "丙业务"))[2:]
    vocabulary = rules.vocabulary()
    next_page = cn_note.read_page_lines([(0, opener), (1, table)], FY, vocabulary)
    assert set(split(next_page, "revenue", FY)) == {"甲业务", "乙业务", "丙业务"}
    far = cn_note.read_page_lines([(0, opener), (9, table)], FY, vocabulary)
    assert far.facts == []
    unit_only = [line(780, ("金额单位为人民币百万元", 90))]
    note = synthetic("七、分部信息", "2025年", ("甲业务", "乙业务", "丙业务"))[1:]
    later = cn_note.read_page_lines([(0, unit_only), (60, note)], FY, vocabulary)
    assert split(later, "revenue", FY) == {"甲业务": 60, "乙业务": 30, "丙业务": 10}


def test_a_row_label_s_numbering_is_not_part_of_the_label() -> None:
    """Bank of China and China Life label their rows `一、营业收入`, `三、营业利润`."""
    page = synthetic("八、分部报告", "2025年", ("甲业务", "乙业务", "丙业务"))
    page[-1] = line(660, ("一 、营业收入", 90), ("60", 230), ("30", 310), ("10", 390), ("100", 465))
    page.append(line(640, ("三、营业利润", 90), ("6", 230), ("3", 310), ("1", 390), ("10", 465)))
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {"甲业务": 60, "乙业务": 30, "丙业务": 10}
    assert set(split(result, "operating_income", FY)) == {"甲业务", "乙业务", "丙业务"}


def test_a_table_of_places_is_geography_whatever_its_heading_says() -> None:
    """Bank of China prints its geographic segments under `八 分部报告`, the heading its business
    segments share. Beside its business table, 境内 and 中国香港澳门台湾 are not business lines."""
    vocabulary = rules.vocabulary()
    business = synthetic("八、分部报告", "2025年", ("公司金融业务", "个人金融业务", "资金业务"))
    places = synthetic("八、分部报告(续)", "2025年", ("境内", "中国香港澳门台湾", "其他国家和地区"))
    read_ = cn_note.read_page_lines([(0, business), (1, places)], FY, vocabulary)
    assert split(read_, "revenue", FY) == {"公司金融业务": 60, "个人金融业务": 30, "资金业务": 10}
    assert read_.pages == [1]
    one_place = synthetic("八、分部报告", "2025年", ("公司金融业务", "个人金融业务", "海外业务"))
    read_ = cn_note.read_page_lines([(0, one_place)], FY, vocabulary)
    assert set(split(read_, "revenue", FY)) == {"公司金融业务", "个人金融业务", "海外业务"}


def test_a_bank_managed_by_region_files_its_regions_as_its_operating_segments() -> None:
    """Hua Xia, Qilu and most city banks manage by region, and their note states no business split.
    The user's decision (2026-12-20): such a split is filed on the operating-segment axis, as the
    note files it."""
    regions = synthetic("九、分部报告", "2025年", ("长三角地区", "粤港澳大湾区", "附属机构"))
    read_ = cn_note.read_page_lines([(0, regions)], FY, rules.vocabulary())
    assert split(read_, "revenue", FY) == {"长三角地区": 60, "粤港澳大湾区": 30, "附属机构": 10}
    assert {f.axis for f in read_.facts} == {cn_note.NOTE_AXIS}


def test_unallocated_is_a_member_when_it_carries_revenue() -> None:
    """SF Holding's 未分配部分 carries ¥1,458 m of external revenue; without it the split does not
    add up to the total the note states."""
    page = [
        line(780, ("金额单位为人民币千元", 90)),
        line(740, ("七、分部信息", 90)),
        line(700, ("2025年度", 300)),
        line(680, ("甲分部", 220), ("乙分部", 300), ("未分配部分", 380), ("分部间抵销", 460),
             ("合计", 540)),
        line(660, ("对外交易收入", 90), ("600", 230), ("300", 310), ("100", 390), ("\u2013", 470),
             ("1,000", 545)),
    ]  # fmt: skip
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert set(split(result, "revenue", FY)) == {"甲分部", "乙分部", "未分配部分"}


def test_a_header_wrapped_above_and_below_its_total_line_names_whole_segments() -> None:
    """Qingdao Rural Commercial Bank sets `公司银行业` above the total line and the `务` that ends
    it below; `项目` heads the label column on the line above, where a caption would start."""
    page = [
        line(780, ("金额单位为人民币千元", 90)),
        line(760, ("八、分部报告", 90)),
        line(740, ("2025年度", 347)),
        line(720, ("项目", 136), ("公司银行业", 228), ("零售银行业", 286)),
        line(708, ("资金业务", 349), ("其他业务", 408), ("合计", 473)),
        line(697, ("务", 246), ("务", 304)),
        line(680, ("营业收入", 136), ("60", 239), ("30", 297), ("6", 355), ("4", 415),
             ("100", 470)),
    ]  # fmt: skip
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert set(split(result, "revenue", FY)) == {
        "公司银行业务",
        "零售银行业务",
        "资金业务",
        "其他业务",
    }


def gross_page(members: tuple[str, str, str], cells: tuple[str, ...]) -> Lines:
    """Bank of China's shape: segments, an elimination column, the total."""
    a, b, c = members
    return [
        line(780, ("金额单位为人民币百万元", 90)),
        line(740, ("八、分部报告", 90)),
        line(700, ("2025年度", 300)),
        line(680, (a, 220), (b, 300), (c, 380), ("抵销", 460), ("合计", 540)),
        line(660, ("一、营业收入", 90), *zip(cells, (230, 310, 390, 470, 545), strict=True)),
    ]


def test_a_gross_row_reconciles_to_its_total_less_the_eliminations() -> None:
    """Bank of China's segments add up to 663,127 and its 抵销 column removes 4,817 of
    intersegment revenue from the 658,310 total. The split is the whole of the segments."""
    page = gross_page(("甲业务", "乙业务", "丙业务"), ("6,000", "3,970", "40", "(10)", "10,000"))
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {"甲业务": 6000, "乙业务": 3970, "丙业务": 40}
    assert {f.reconciled_to for f in result.facts if f.partition_id} == {10_010e6}


def test_a_split_must_add_up_to_the_note_s_own_rounding() -> None:
    """Without the elimination column, 甲 and 乙 alone come within 0.3% of the total: XBRL's 0.5%
    would place them as the split and drop 丙. A note stated to the million must add up to it."""
    page = gross_page(("甲业务", "乙业务", "丙业务"), ("6,000", "3,970", "40", "-", "10,000"))
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {}


def test_a_year_under_each_segment_splits_its_column_and_the_newest_is_read() -> None:
    """China Merchants Bank states 2025 and 2024 under every segment. Read as one column each, a
    figure would land in whichever year's place is nearer; the balance-sheet table below, whose
    years stand over `12 月 31 日`, is no duration table. The older year comes first here, so
    only choosing the year by its value reads 2025."""

    def years(y: float) -> list[cn_note.Item]:
        cells: list[tuple[str, float]] = []
        for x in (212, 297, 382, 468):
            cells += [("2024", x), ("年", x + 17), ("2025", x + 43), ("年", x + 60)]
        return [cn_note.Item(s, x, y, x + (16 if s.isdigit() else 9)) for s, x in cells]

    def figures(y: float, label: str, values: tuple[int, ...]) -> list[cn_note.Item]:
        xs = (214, 256, 299, 341, 384, 426, 469, 511)
        return [cn_note.Item(label, 85, y, 140)] + [
            cn_note.Item(f"{v:,}", x, y, x + 26) for v, x in zip(values, xs, strict=True)
        ]

    names = (("批发金融业务", 220), ("零售金融业务", 305), ("其他业务", 397), ("合计", 489))
    head = [cn_note.Item(n, x, 0, x + 50) for n, x in names]
    page = [
        line(800, ("(除特别注明外,金额单位均为人民币百万元)", 52)),
        line(780, ("54.", 57), ("经营分部", 85)),
        line(760, ("(a)", 57), ("分部业绩、资产及负债", 85)),
        [cn_note.Item(i.s, i.x, 740, i.end) for i in head],
        years(725),
        figures(705, "营业收入", (135, 138, 196, 191, 5, 8, 336, 337)),
        [cn_note.Item(i.s, i.x, 680, i.end) for i in head],
        years(665),
        [cn_note.Item(s, x, 650, x + 30) for s, x in (("12月31日", 205), ("12月31日", 247))],
        figures(630, "营业收入", (7, 7, 3, 3, 1, 1, 11, 11)),
    ]
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {"批发金融业务": 138, "零售金融业务": 191, "其他业务": 8}
    assert {f.period_ending for f in result.facts} == {FY}


@pytest.mark.parametrize(
    ("text", "is_heading"),
    [
        ("60分部报告", True),
        ("五、分部信息(续)", True),
        ("(1)经营分部", True),
        ("九、分部报告-续", True),
        ("1.经营分部(续)", True),
        ("2.分部报告的财务信息", True),
        ("(2)报告分部的财务信息", True),
        ("3、地区经营分部", True),
        ("本集团管理层监控各经营分部的经营成果", False),
        ("经营分部信息概要", False),
    ],
)
def test_the_note_heading(text: str, is_heading: bool) -> None:
    assert bool(cn_note._NOTE_HEADING.match(text)) is is_heading


def test_the_vocabulary_reaches_the_child_whole() -> None:
    from muffin_ingest.facets import cn_child

    vocabulary = rules.vocabulary()
    assert cn_child.note_from_json(cn_child.note_to_json(vocabulary)) == vocabulary


def test_no_rows_seeded_means_no_note_stage() -> None:
    from muffin_ingest.facets import cninfo

    assert cninfo.build_note_vocabulary([]) is None
    assert cninfo.build_note_vocabulary([("heading", "分部报告", "business")]) is None
    rows = [(rule, p, role) for rule, p, role, _ in rules.RULES]
    assert cninfo.build_note_vocabulary(rows) is not None


def test_only_external_revenue_is_anchored_where_a_gross_revenue_row_stands_above_it() -> None:
    """营业收入 here includes intersegment sales; the split is its external part. Both rows add up,
    so only the anchor decides which is the company's revenue."""
    page = [
        line(780, ("金额单位为人民币百万元", 90)),
        line(740, ("五、分部报告", 90)),
        line(700, ("2025年", 300)),
        line(680, ("甲业务", 220), ("乙业务", 300), ("丙业务", 380), ("合计", 460)),
        line(660, ("营业收入", 90), ("70", 230), ("40", 310), ("20", 390), ("130", 465)),
        line(640, ("其中:对外交易收入", 90), ("60", 230), ("30", 310), ("10", 390), ("100", 465)),
    ]
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {"甲业务": 60, "乙业务": 30, "丙业务": 10}


def test_a_label_drawn_off_its_figures_baseline_is_still_their_row() -> None:
    """PetroChina draws a label 1.92 pt off its figures, and Ping An sets `营业收入合计` BELOW its
    figures. Read as two lines, figures first, the revenue row would have no label and the label
    would name the row after it."""
    page = synthetic("五、分部报告", "2025年", ("甲业务", "乙业务", "丙业务"))
    items = [
        cn_note.Item(i.s, i.x, i.y - (1.92 if i.s == "营业收入" else 0.0), i.end)
        for row in page
        for i in row
    ]
    # Through the banding, as a real page goes: the lines are what is under test.
    result = cn_note.read_page_lines([(0, cn_note._lines(items))], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {"甲业务": 60, "乙业务": 30, "丙业务": 10}


# ── Bank notes, 2026-12-20: each fixture is a shape a bank's note was refused for ─────────────


def bank_page(*before: list[cn_note.Item], header_y: float = 680) -> Lines:
    """A note heading, the given lines, then a three-segment table: revenue 60/30/10 of 100."""
    return [
        line(760, ("分部信息", 90)),
        *before,
        line(header_y, ("公司业务", 220), ("个人业务", 300), ("资金业务", 380), ("合计", 460)),
        line(header_y - 20, ("营业收入", 90), ("60", 230), ("30", 310), ("10", 390), ("100", 465)),
    ]


EXPECTED = {"公司业务": 60, "个人业务": 30, "资金业务": 10}


def test_a_unit_the_notes_present_their_figures_in_is_their_unit() -> None:
    """China Construction Bank states `(除特别注明外,以人民币百万元列示)` and no `单位`."""
    page = bank_page(
        line(740, ("(除特别注明外,以人民币百万元列示)", 90)), line(700, ("2025年", 300))
    )
    assert (
        split(cn_note.read_page_lines([(0, page)], FY, rules.vocabulary()), "revenue", FY)
        == EXPECTED
    )


def test_the_notes_running_unit_overrides_a_unit_carried_from_far_before() -> None:
    """Bank of Suzhou's note pages carry `2025年度 人民币元` in their running header; the `百万元`
    an MD&A table stated 175 pages earlier made its figures a millionfold too large."""
    mdna = [line(780, ("金额单位:人民币百万元", 90))]
    page = [
        line(790, ("财务报表附注(续)", 90), ("2025年度", 300), ("人民币元", 400)),
        *bank_page(line(700, ("2025年", 300)))[:2],
        line(680, ("公司业务", 220), ("个人业务", 300), ("资金业务", 380), ("合计", 460)),
        line(660, ("营业收入", 90), ("60,000,000", 190), ("30,000,000", 270), ("10,000,000", 350),
             ("100,000,000", 415)),
    ]  # fmt: skip
    result = cn_note.read_page_lines([(0, mdna), (175, page)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == EXPECTED


def test_a_unit_caption_over_the_header_is_no_part_of_a_column_name() -> None:
    """Agricultural Bank sets its unit right of the row labels, directly above the header."""
    page = bank_page(
        line(720, ("2025年", 300)), line(700, ("(除另有注明外,金额单位均为人民币百万元)", 220))
    )
    assert (
        split(cn_note.read_page_lines([(0, page)], FY, rules.vocabulary()), "revenue", FY)
        == EXPECTED
    )


def test_a_year_in_the_label_column_of_the_header_names_the_table_s_year() -> None:
    """Hua Xia sets `2024 年度` left of its segment names, on the header's own line."""
    page = [
        line(780, ("金额单位:人民币百万元", 90)),
        line(760, ("分部信息", 90)),
        line(680, ("2024", 90), ("年度", 120), ("公司业务", 220), ("个人业务", 300),
             ("资金业务", 380), ("合计", 460)),
        line(660, ("营业收入", 90), ("60", 230), ("30", 310), ("10", 390), ("100", 465)),
    ]  # fmt: skip
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", "2024-12-31") == EXPECTED
    assert split(result, "revenue", FY) == {}


def test_a_letter_spaced_total_is_one_column() -> None:
    """Bank of Changsha draws `合` and `计` 9 pt apart over 9 pt glyphs: read apart, its total
    column was no total and the table was never seen."""
    joined = cn_note._joined(
        [item("项", 91.3, 100.3), item("目", 109.3, 118.3), item("其他", 403.4, 421.4),
         item("合", 464.8, 473.8), item("计", 482.8, 491.8)]
    )  # fmt: skip
    assert [i.s for i in joined] == ["项目", "其他", "合计"]
    # A word set beside a single character is no letter-spaced word.
    apart = cn_note._joined([item("其他", 403.4, 421.4), item("计", 425.0, 434.0)])
    assert [i.s for i in apart] == ["其他", "计"]


@pytest.mark.parametrize(
    ("named", "year"),
    [("(1)本期数", 2025), ("(2)上年同期数", 2024), ("本年数", 2025), ("上期金额", 2024)],
)
def test_a_table_named_by_its_period_covers_the_report_s_year_or_the_one_before(
    named: str, year: int
) -> None:
    """Bank of Changsha heads its tables `(1) 本期数` and `(2) 上年同期数`, and names no year."""
    page = bank_page(line(740, ("单位:人民币百万元", 90)), line(700, (named, 110)))
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", f"{year}-12-31") == EXPECTED
    assert cn_note._period(["本期发生额说明见附注"], FY) is None, "a sentence names no period"


def test_a_rule_between_rows_is_no_row_label() -> None:
    """Bank of Shanghai draws `------` between a table's sections; read as a label it ran into the
    next row's (`------营业收入合计`), and no row of the table named a metric."""
    page = bank_page(line(740, ("单位:人民币百万元", 90)), line(700, ("2025年度", 300)))
    interest = line(660, ("利息净收入", 90), ("50", 230), ("20", 310), ("5", 390), ("75", 465))
    revenue = line(620, ("营业收入", 90), ("60", 230), ("30", 310), ("10", 390), ("100", 465))
    page = [*page[:-1], line(670, ("-" * 30, 90)), interest, line(640, ("-" * 30, 90)), revenue]
    assert (
        split(cn_note.read_page_lines([(0, page)], FY, rules.vocabulary()), "revenue", FY)
        == EXPECTED
    )


def test_a_table_run_onto_the_next_page_under_its_repeated_header_keeps_its_year() -> None:
    """Bank of Changsha's prior-year table opens page 218 with its header repeated and no year."""
    first = bank_page(line(740, ("单位:人民币百万元", 90)), line(700, ("(2)上年同期数", 110)))
    rest = [
        line(780, ("公司业务", 220), ("个人业务", 300), ("资金业务", 380), ("合计", 460)),
        line(760, ("营业利润", 90), ("6", 230), ("3", 310), ("1", 390), ("10", 465)),
    ]
    result = cn_note.read_page_lines([(0, first), (1, rest)], FY, rules.vocabulary())
    assert set(split(result, "operating_income", "2024-12-31")) == set(EXPECTED)
    assert split(result, "operating_income", FY) == {}


def test_one_table_naming_no_year_states_the_report_s_and_two_state_neither() -> None:
    """Changshu Rural Commercial Bank prints one table under `2、分部信息` with only its unit above
    it. Where a note holds two such tables, which is which cannot be told."""
    one = [
        line(780, ("2、分部信息", 90)),
        *bank_page(line(740, ("单位:百万元币种:人民币", 90)))[1:],
    ]
    result = cn_note.read_page_lines([(0, one)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == EXPECTED
    result = cn_note.read_page_lines([(0, one), (1, one)], FY, rules.vocabulary())
    assert result.facts == [] and result.no_year == 2


def test_a_unit_stated_once_before_the_note_is_the_notes_unit() -> None:
    """Bank of Jiangsu states its unit for all the notes once, and never on the note's pages."""
    texts = {3: "(除特别注明外,金额单位为人民币千元)", 8: "其他内容", 9: "分部报告"}
    assert cn_note.unit_before(lambda i: texts.get(i, ""), 10) == 1e3
    texts[8] = "(除另有注明外,金额单位:港币百万元)"
    assert cn_note.unit_before(lambda i: texts.get(i, ""), 10) is None
    # A per-share label's unit is that figure's, not the notes' (Ping An).
    texts[8] = "(除特别注明外,金额单位为人民币百万元) 基本每股收益(人民币元) 5.54"
    assert cn_note.unit_before(lambda i: texts.get(i, ""), 10) == 1e6
    # A table's own unit is not the notes' (Guosheng): the notes-wide statement further back is.
    texts[8] = "单位:万元 项目 期末账面价值"
    assert cn_note.unit_before(lambda i: texts.get(i, ""), 10) == 1e3


def _bank_page(*rows: tuple[str, str, str, str, str]) -> Lines:
    return [
        line(780, ("金额单位为人民币百万元", 90)),
        line(740, ("八、分部报告", 90)),
        line(700, ("2025年度", 300)),
        line(680, ("公司银行业务", 220), ("个人银行业务", 300), ("资金业务", 380), ("合计", 460)),
        *(
            line(660 - 20 * i, (label, 90), (a, 230), (b, 310), (c, 390), (t, 465))
            for i, (label, a, b, c, t) in enumerate(rows)
        ),
    ]


def test_a_bank_s_segment_revenue_printed_as_components_is_summed_and_marked_computed() -> None:
    """Agricultural Bank, Postal Savings and Bank of Chongqing print net interest, net fees and
    investment income by segment and no 营业收入 row. The user's decision (2026-12-20): sum them,
    mark the sum computed, and keep it only where it reconciles (stage 2,
    `cninfo.keep_computed_revenue`). A `/(支出)` naming the sign is no part of the line's name, and
    the other word order (`净利息收入`, 9900006641) is the same line."""
    page = _bank_page(
        ("利息净收入/(支出)", "40", "20", "5", "65"),
        ("净手续费及佣金收入", "10", "8", "2", "20"),
        ("投资收益", "5", "2", "8", "15"),
    )
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {"公司银行业务": 55, "个人银行业务": 30, "资金业务": 15}
    assert {f.computed for f in result.facts if f.metric_code == "revenue"} == {True}
    # Without net fee income it is no bank's revenue in parts, and nothing is summed.
    page = _bank_page(("利息净收入", "40", "20", "5", "65"), ("投资收益", "5", "2", "8", "15"),
                      ("其他收益", "1", "1", "1", "3"))  # fmt: skip
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", FY) == {}


def test_a_lone_year_under_the_header_names_the_table_s_year() -> None:
    """Agricultural Bank prints `2024年` on the line under its segment names, and read as a label it
    ran into the first row while the report's year dated the table 2025 (2026-12-20)."""
    page = [
        line(780, ("金额单位为人民币百万元", 90)),
        line(740, ("八、分部报告", 90)),
        line(680, ("公司银行业务", 220), ("个人银行业务", 300), ("资金业务", 380), ("合计", 460)),
        line(668, ("2024年", 300)),
        line(650, ("营业收入", 90), ("60", 230), ("30", 310), ("10", 390), ("100", 465)),
    ]
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", "2024-12-31") == {
        "公司银行业务": 60,
        "个人银行业务": 30,
        "资金业务": 10,
    }
    assert split(result, "revenue", FY) == {}


def test_a_numbered_caption_over_the_first_segment_is_no_part_of_its_name() -> None:
    """中国长城 (000066) sets `2.分部报告的财务信息` directly over its first segment, and the column
    was named `2.分部报告的财务信息计算产业` (FY2024, 2026-12-23)."""
    page = bank_page(
        line(740, ("金额单位为人民币百万元", 90)),
        line(720, ("2025年", 300)),
        # Centred over 公司业务 (220-260), as 000066 sets it.
        line(700, ("2.分部报告的财务信息", 190)),
    )
    assert (
        split(cn_note.read_page_lines([(0, page)], FY, rules.vocabulary()), "revenue", FY)
        == EXPECTED
    )


def test_a_table_whose_figures_wrap_onto_a_second_line_is_refused() -> None:
    """平煤股份 (000983) sets each figure over two lines (`21,806,002,4` then `36.63`): the first
    halves sit on a line with no label, and read as a header row they named the columns. Such a
    table is refused and counted, never read with figures for names (FY2025, 2026-12-23)."""
    page = [
        line(760, ("分部信息", 90)),
        line(740, ("金额单位为人民币百万元", 90)),
        line(720, ("2025年", 300)),
        line(680, ("公司业务", 220), ("个人业务", 300), ("资金业务", 380), ("合计", 460)),
        line(660, ("60,1", 230), ("30,2", 310), ("10,3", 390), ("100,6", 465)),
        line(648, ("营业收入", 90), ("00", 230), ("00", 310), ("00", 390), ("00", 465)),
    ]
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert result.wrapped == 1
    assert result.facts == []


def _one_year_per_column(years: tuple[str, str, str, str]) -> Lines:
    names = (("集装箱制造分部", 220), ("物流服务分部", 300), ("其他分部", 380), ("合计", 460))
    return [
        line(780, ("金额单位为人民币百万元", 90)),
        line(760, ("十二、分部信息", 90)),
        line(700, *names),
        line(686, *((y, x + 4) for y, (_, x) in zip(years, names, strict=True))),
        line(660, ("对外交易收入", 90), ("60", 230), ("30", 310), ("10", 390), ("100", 465)),
    ]


def test_one_year_under_every_column_names_the_table_s_year() -> None:
    """中集集团 (000039) prints `2024` under each column of its prior-year table, and left as a row
    the year was taken from the notes' running header: its 2024 split was stored as FY2025's
    (FY2025, 2026-12-23)."""
    page = [
        line(800, ("截至2025年12月31日止年度财务报表附注", 90)),
        *_one_year_per_column(("2024", "2024", "2024", "2024")),
    ]
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert split(result, "revenue", "2024-12-31") == {
        "集装箱制造分部": 60,
        "物流服务分部": 30,
        "其他分部": 10,
    }
    assert split(result, "revenue", FY) == {}


def test_different_years_one_under_each_column_name_no_year() -> None:
    """A year under each column, the years differing, is no table's year: taken as one, the newest
    year's columns would be read and 其他分部's dropped in silence. The line is left as a row, and
    a row with no label over figures is refused."""
    page = _one_year_per_column(("2025", "2025", "2024", "2025"))
    result = cn_note.read_page_lines([(0, page)], FY, rules.vocabulary())
    assert result.facts == []


# ── Four small banks, whose notes read into nothing until 2026-12-26 ───────────────────────────

#: name, year end, and the year's revenue by segment in millions, off the page.
BANKS: list[tuple[str, str, dict[str, int]]] = [
    # The last day of the year on the header's own line: `截至2025年12月31日 公司业务 个人业务 …`.
    ("jiangyin_2025", "2025-12-31",
     {"公司业务": 1_611, "个人业务": 1_508, "资金业务": 974, "其他": 33}),
    ("zijin_2025", "2025-12-31",
     {"公司业务": 2_226, "个人业务": 1_333, "资金业务": 534, "其他": 25}),
    # `2024 年/2024 年 12 月 31 日`: a year and its last day.
    ("ruifeng_2024", "2024-12-31",
     {"公司业务": 1_728, "个人业务": 1_728, "资金业务": 799, "其他业务": 130}),
    # A name set around its figures: `手续费及佣金`, the figures, `净收入`.
    ("zhangjiagang_2024", "2024-12-31",
     {"公司银行业务": 1_762, "个人银行业务": 1_495, "资金业务": 1_269, "其他业务": 185}),
]  # fmt: skip


@pytest.mark.parametrize(("name", "year_end", "revenue"), BANKS, ids=[b[0] for b in BANKS])
def test_a_small_bank_s_note_is_read(name: str, year_end: str, revenue: dict[str, int]) -> None:
    found = cn_note.read_page_lines(
        pages_of(name), year_end, rules.vocabulary(), default_scale=1000.0
    )
    assert split(found, "revenue", year_end) == revenue


def test_a_header_s_day_heads_a_balance_sheet_unless_its_rows_are_income() -> None:
    """`2025年12月31日` beside the segments heads their assets as often as their income."""
    x = 60.0

    def line(y: float, *cells: tuple[str, float]) -> list[cn_note.Item]:
        return [cn_note.Item(s, at, y, at + 8.0 * len(s)) for s, at in cells]

    def note(*rows: tuple[str, str, str, str]) -> cn_note.NoteResult:
        header = line(
            700, ("2025年12月31日", x), ("公司业务", 200), ("个人业务", 300), ("合计", 400)
        )
        lines = [line(720, ("分部信息", x)), header]
        for n, (label, *cells) in enumerate(rows):
            at = zip(cells, (200, 300, 400), strict=True)
            lines.append(line(680 - 14 * n, (label, x), *((c, a) for c, a in at)))
        pages = [(1, lines)]
        return cn_note.read_page_lines(pages, FY, rules.vocabulary(), default_scale=1e6)

    income = note(("营业收入", "60", "40", "100"), ("利润总额", "30", "10", "40"))
    assert split(income, "revenue", FY) == {"公司业务": 60, "个人业务": 40}
    assets = note(("资产总额", "600", "400", "1,000"), ("负债总额", "500", "300", "800"))
    assert assets.facts == []


def test_a_unit_over_the_first_note_is_every_note_s() -> None:
    """长沙银行 sets `单位：人民币千元` right over `一、本行基本情况`, and nowhere else."""
    text = "财务报表附注单位：人民币千元一、本行基本情况长沙银行股份有限公司"
    assert cn_note.notes_wide(text, text.index("人民币"))
    table = "单位：人民币千元项目本年上年"
    assert not cn_note.notes_wide(table, table.index("人民币"))
