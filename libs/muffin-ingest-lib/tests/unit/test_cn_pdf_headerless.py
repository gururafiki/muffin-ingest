"""The CNINFO reader's older forms, read by their header row where no known heading opens a table.

A report read into no rows often states its split under a heading no list covers (2026-11-29: of
240 such reports, 26 held a header `_older_header` accepts under a heading `_OLDER_HEADING` does
not). With `headerless`, the header row opens the table and names its axis.
"""

from __future__ import annotations

import pytest

from muffin_ingest.facets import cn_pdf
from muffin_ingest.facets.cn_pdf import TextItem

#: 上海友谊 (600827) FY2008, page 16: tables headed `①、`, `②、`, `③、` (no older heading the
#: reader knows): the industry table, the region table with no cost column, the list of lines
#: over 10% (an industry table again), and the supplier line after `④、`, whose figure falls in
#: the revenue column.
YOUYI = [
    TextItem("（", 68.0, 759.5, 78.5),
    TextItem("2", 78.5, 759.5, 83.8),
    TextItem("）公司主营业务及其经营状况", 83.8, 759.5, 220.3),
    TextItem("①", 68.0, 745.9, 78.5),
    TextItem("、 主营业务分行业、产品情况表", 78.6, 745.9, 228.2),
    TextItem("单位：元 币种：人民币", 422.5, 732.3, 530.2),
    TextItem("营业毛", 322.0, 719.4, 349.0),
    TextItem("营业收入比", 365.5, 719.4, 410.5),
    TextItem("营业成本比", 425.5, 719.4, 470.5),
    TextItem("营业毛利", 487.3, 719.4, 523.3),
    TextItem("分行业", 91.8, 707.7, 118.8),
    TextItem("营业收入", 167.5, 707.7, 203.5),
    TextItem("营业成本", 252.5, 707.7, 288.5),
    TextItem("利率", 326.5, 707.7, 344.5),
    TextItem("上年增减", 370.0, 707.7, 406.0),
    TextItem("上年增减", 430.0, 707.7, 466.0),
    TextItem("率比上年", 487.3, 707.7, 523.3),
    TextItem("（", 322.7, 696.0, 331.7),
    TextItem("%", 331.7, 696.0, 339.2),
    TextItem("）", 339.2, 696.0, 348.2),
    TextItem("（％）", 374.5, 696.0, 401.5),
    TextItem("（％）", 434.5, 696.0, 461.5),
    TextItem("增减（", 483.5, 696.0, 510.5),
    TextItem("%", 510.5, 696.0, 518.0),
    TextItem("）", 518.0, 696.0, 527.0),
    TextItem("23,018,667,666.49", 155.2, 683.8, 222.7),
    TextItem("18,320,462,433.91", 240.2, 683.8, 307.7),
    TextItem("20.41", 332.4, 683.8, 352.7),
    TextItem("14.12", 392.4, 683.8, 412.6),
    TextItem("13.14", 452.4, 683.8, 472.6),
    TextItem("0.69", 511.5, 683.8, 527.2),
    TextItem("连锁超市业务", 73.0, 683.6, 127.0),
    TextItem("1,632,528,815.68", 159.7, 671.4, 222.6),
    TextItem("1,293,151,945.62", 244.6, 671.4, 307.7),
    TextItem("20.79", 332.3, 671.4, 352.6),
    TextItem("-18.87", 389.3, 671.4, 412.6),
    TextItem("-21.06", 449.3, 671.4, 472.6),
    TextItem("2.19", 511.4, 671.4, 527.2),
    TextItem("连锁建材业务", 73.0, 671.2, 127.0),
    TextItem("695,689,129.28", 166.4, 658.9, 222.7),
    TextItem("532,871,379.04", 251.5, 658.9, 307.7),
    TextItem("23.40", 332.3, 658.9, 352.6),
    TextItem("27.68", 392.3, 658.9, 412.6),
    TextItem("25.61", 452.3, 658.9, 472.6),
    TextItem("1.26", 511.4, 658.9, 527.2),
    TextItem("连锁百货业务", 73.0, 658.8, 127.0),
    TextItem("216,845,164.39", 166.4, 646.5, 222.7),
    TextItem("55,594,860.42", 255.9, 646.5, 307.7),
    TextItem("74.36", 332.3, 646.5, 352.6),
    TextItem("4.47", 396.8, 646.5, 412.6),
    TextItem("20.71", 452.3, 646.5, 472.6),
    TextItem("-3.45", 508.4, 646.5, 527.2),
    TextItem("房屋出租", 73.0, 646.3, 109.0),
    TextItem("②", 68.0, 620.4, 78.5),
    TextItem("、主营业务分地区情况表", 78.6, 620.4, 194.0),
    TextItem("单位：元 币种：人民币", 422.5, 606.7, 530.2),
    TextItem("地区", 118.1, 592.3, 139.1),
    TextItem("营业收入", 243.8, 592.3, 285.8),
    TextItem("营业收入比上年增减（％）", 373.3, 592.3, 499.3),
    TextItem("华东地区", 73.0, 578.0, 115.0),
    TextItem("21,801,849,841.38", 255.8, 577.3, 334.6),
    TextItem("14.38", 503.5, 577.3, 527.2),
    TextItem("华中地区", 73.0, 563.6, 115.0),
    TextItem("1,511,324,926.72", 261.1, 562.9, 334.6),
    TextItem("-3.47", 505.3, 562.9, 527.2),
    TextItem("华北地区", 73.0, 549.3, 115.0),
    TextItem("841,544,509.77", 269.0, 548.5, 334.6),
    TextItem("-5.71", 505.2, 548.5, 527.2),
    TextItem("华南地区", 73.0, 534.9, 115.0),
    TextItem("1,151,910,165.93", 261.1, 534.1, 334.6),
    TextItem("-1.57", 505.3, 534.1, 527.2),
    TextItem("华西地区", 73.0, 520.5, 115.0),
    TextItem("257,101,332.04", 269.0, 519.8, 334.6),
    TextItem("4.45", 508.8, 519.8, 527.2),
    TextItem("③", 68.0, 494.1, 78.5),
    TextItem("、占主营业务收入或主营业务利润总额", 78.6, 494.1, 257.0),
    TextItem("10%", 259.7, 494.1, 278.9),
    TextItem("以上的主要业务", 278.9, 494.1, 352.4),
    TextItem("单位：元", 419.9, 480.5, 461.9),
    TextItem(" 币种：人民币", 467.2, 480.5, 530.2),
    TextItem("分行业", 73.4, 466.4, 104.9),
    TextItem("营业收入", 218.9, 466.4, 260.9),
    TextItem("营业成本", 337.1, 466.4, 379.1),
    TextItem("营业毛利率（", 435.2, 466.4, 498.2),
    TextItem("%", 498.2, 466.4, 507.0),
    TextItem("）", 507.0, 466.4, 517.5),
    TextItem("连锁超市业务", 73.4, 452.3, 136.4),
    TextItem(" 23,018,667,666.49", 214.9, 452.3, 293.6),
    TextItem("18,320,462,433.91", 333.0, 452.3, 411.8),
    TextItem("20.41", 506.3, 452.3, 530.0),
    TextItem("④", 68.0, 426.1, 78.5),
    TextItem("、主要供应商、客户情况", 78.6, 426.1, 194.0),
    TextItem("单位：亿元", 409.4, 412.5, 461.9),
    TextItem(" 币种：人民币", 467.2, 412.5, 530.2),
    TextItem("15.28", 263.6, 399.1, 287.3),
    TextItem("3.39%", 480.6, 399.1, 507.8),
    TextItem("前五名供应商采购金额合计", 73.4, 398.4, 199.4),
    TextItem(" 占采购总额比重", 348.4, 398.4, 421.9),
]

#: The same page without `②、主营业务分地区情况表` and its unit line: the region header follows the
#: industry rows directly, so only the header itself can say the axis changed.
YOUYI_NO_SECOND_HEADING = [i for i in YOUYI if not 600.0 < i.y < 625.0]
#: The same page without the `③、` list: `④、` and the supplier line follow the region rows
#: directly, so only the circled numeral can end the region table.
YOUYI_NO_THIRD_TABLE = [i for i in YOUYI if not 445.0 < i.y < 500.0]
#: The same page without the `③、` heading line: the list's industry header follows the region rows
#: directly, so only the header can say it is an axis already read.
YOUYI_NO_THIRD_HEADING = [i for i in YOUYI if not 488.0 < i.y < 500.0]


def rows(
    items: list[TextItem], headerless: bool = False
) -> list[tuple[str, str, float, float | None]]:
    return [
        (r.axis, r.name, r.revenue, r.cost)
        for r in cn_pdf.parse_segment_page(items, [], older=True, headerless=headerless)
        if not r.stated_total
    ]


def test_without_a_known_heading_the_older_reader_reads_nothing() -> None:
    assert rows(YOUYI) == []


def test_a_header_row_opens_its_table_and_names_its_axis() -> None:
    assert rows(YOUYI, headerless=True) == [
        ("cninfo:分行业", "连锁超市业务", 23018667666.49, 18320462433.91),
        ("cninfo:分行业", "连锁建材业务", 1632528815.68, 1293151945.62),
        ("cninfo:分行业", "连锁百货业务", 695689129.28, 532871379.04),
        ("cninfo:分行业", "房屋出租", 216845164.39, 55594860.42),
        ("cninfo:分地区", "华东地区", 21801849841.38, None),
        ("cninfo:分地区", "华中地区", 1511324926.72, None),
        ("cninfo:分地区", "华北地区", 841544509.77, None),
        ("cninfo:分地区", "华南地区", 1151910165.93, None),
        ("cninfo:分地区", "华西地区", 257101332.04, None),
    ]


@pytest.mark.parametrize("items", [YOUYI, YOUYI_NO_THIRD_HEADING])
def test_a_second_header_of_an_axis_already_read_reads_nothing(items: list[TextItem]) -> None:
    """The `③、` table lists the lines over 10% again; read, 连锁超市业务 would be counted twice."""
    names = [name for _, name, _, _ in rows(items, headerless=True)]
    assert names.count("连锁超市业务") == 1


def test_a_header_of_another_axis_switches_the_table() -> None:
    found = rows(YOUYI_NO_SECOND_HEADING, headerless=True)
    assert [(axis, name) for axis, name, _, _ in found if "地区" in name] == [
        ("cninfo:分地区", "华东地区"),
        ("cninfo:分地区", "华中地区"),
        ("cninfo:分地区", "华北地区"),
        ("cninfo:分地区", "华南地区"),
        ("cninfo:分地区", "华西地区"),
    ]


def test_a_circled_section_ends_the_table() -> None:
    """`④、主要供应商、客户情况`, then `单位：亿元`: its supplier total is no region, as a member or
    as the table's stated total."""
    found = cn_pdf.parse_segment_page(YOUYI_NO_THIRD_TABLE, [], older=True, headerless=True)
    assert [r.name for r in found if "地区" in r.name] == [
        "华东地区",
        "华中地区",
        "华北地区",
        "华南地区",
        "华西地区",
    ]
    assert not any("供应商" in r.name for r in found)


def test_the_axis_comes_from_the_header_s_own_label() -> None:
    lines = [
        [
            TextItem("地区", 118.0, 592.3, 138.0),
            TextItem("营业收入", 244.0, 592.3, 284.0),
            TextItem("营业收入比上年增减（％）", 373.0, 592.3, 493.0),
        ]
    ]
    assert cn_pdf._header_axis(lines, 0, [592.3]) == "cninfo:分地区"
    lines = [
        [
            TextItem("项目", 100.0, 500.0, 120.0),
            TextItem("营业收入", 244.0, 500.0, 284.0),
            TextItem("营业成本", 330.0, 500.0, 370.0),
        ]
    ]
    assert cn_pdf._header_axis(lines, 0, [500.0]) is None


def test_a_headerless_name_drops_note_markers_numbering_and_what_follows_a_total() -> None:
    assert cn_pdf._headerless_name("1.主营业务") == "主营业务"
    assert cn_pdf._headerless_name("注42.其他业务") == "其他业务"
    assert (
        cn_pdf._headerless_name("房地产开发及相关资产经营业注4务") == "房地产开发及相关资产经营业务"
    )
    assert cn_pdf._headerless_name("合计本公司") == "合计"
    assert cn_pdf._headerless_name("注塑件") == "注塑件"  # 注 followed by no digit is a word
    assert cn_pdf._headerless_name("32.5 等级水泥") == "32.5 等级水泥"


def test_a_figure_in_a_name_is_a_split_figure_and_a_decimal_is_not() -> None:
    assert cn_pdf._FIGURE_IN_NAME.search("铝锭3,5")
    assert cn_pdf._FIGURE_IN_NAME.search("上海市27")
    assert not cn_pdf._FIGURE_IN_NAME.search("32.5 等级水泥")
    assert not cn_pdf._FIGURE_IN_NAME.search("42.5 等级及以上水泥")


#: Names the header-row reader's gates found fused (2026-11-29), and real names beside them.
FUSED = [
    "租赁收入注释5.投资收益",
    "酒店业3、公司",
    "C.主要客户情况公司前五名客户销售金额",
    "Ç软件",
    "种类本年数Å水电",
    "华中地区西北地区",
    "北京地区其他地区",
]
REAL = [
    "32.5 等级水泥",
    "华中、华南地区",
    "广东省内",
    "重庆市内",
    "京津冀及环渤海地区",
    "浙江宁波地区",
    "香港及海外",
    "A河南省",
    "高度茅台酒(含陈年茅台酒)",
    "房地产开发及相关资产经营业务",
    "境外及附属机构",
    "广西北海地区",
]


@pytest.mark.parametrize("name", FUSED)
def test_a_fused_name_is_recognised(name: str) -> None:
    assert cn_pdf._FUSED_NAME.search(name)


@pytest.mark.parametrize("name", REAL)
def test_a_real_name_is_not_taken_for_a_fused_one(name: str) -> None:
    assert not cn_pdf._FUSED_NAME.search(name)


def test_a_note_marker_alone_on_a_line_is_no_name() -> None:
    assert cn_pdf._NOTE_ONLY.match("注")
    assert cn_pdf._NOTE_ONLY.match("注 1")
    assert not cn_pdf._NOTE_ONLY.match("注塑件")


def test_no_company_reports_five_trillion_yuan() -> None:
    assert cn_pdf._MOST_REVENUE > 3.4e12  # above Sinopec's peak
