"""Taiwan's segment note, read from the positions of its text (Phase 6c step 8b).

The fixtures are the text items of three FY2025 MOPS annual reports (`202504_<code>_AI1.pdf`, filed
2026-03), captured on the node from `cn_pdf.page_items` over the note's pages and their neighbours:
  - Formosa Plastics (1301): segments as columns with `調整` over `及銷除`, `$` before a column's
    first figure and two figures in one item; geography in sections (`來自外部客戶收入:`, then
    `非流動資產:`), each ending in `合計`;
  - Hon Hai (2317): its year and unit in the label column's header cell (`114年1月1日至12` over
    `月31日(百萬元)`), external revenue that adds up only before the eliminations; a product table
    in its own 百萬元 and a geography table in the report's 仟元, both totalling the same revenue;
  - Delta (2308): letter-spaced text out of visual order, a wrapped header (`電源及零組件` over
    `事業群`) and a wrapped row label (`來自外部客` over `戶之收入`).
The eight below were captured the same way (2026-12-14), from reports the first gate read nothing
in, each for the rule it needed:
  - MediaTek (2454): the metric on a numbered line of its own (`(1)來自外部客戶收入:`) under
    `2.地區別資訊`, and a customer table under `3.重要客戶資訊`;
  - Chunghwa Telecom (2412): a header set as distributed text (`其` `他總` `計`), products nested
    under its segments with a subtotal each, and totals printed with no label;
  - Wiwynn (6669): one segment, its split only in the revenue note (`收入之細分`), in sections
    naming their kind (`主要地區市場`, `主要產品`);
  - Unimicron (3037): regions as segments with `小計` and `調節沖銷`, a caption (`部門損益包含:`)
    over interest income, and product and region tables with unlabelled totals;
  - Yageo (2327) and Accton (2345): revenue set over the two years and non-current assets over
    the two balance dates beside them;
  - FPCC (6505): the metric on an unnumbered line above the years (`來自外部客戶收入:`);
  - Largan (3008): `收 入` above the region table and `非流動資產` opening the next section.
The eight of the financial holding companies (2026-12-26), whose total is their net revenue, each
from its note's heading on: Cathay (2882) FY2025, FY2021 and FY2016, Fubon (2881), CTBC (2891), KGI
(2883) and Taishin (2887) FY2025, and SinoPac (2890) FY2021.
Re-capture: tests/fixtures/capture.md (mops_note).
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from muffin_ingest.facets import cn_note, mops_note
from muffin_ingest.facets import segment_note as sn

from . import mops_note_rules as rules

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "mops_note"
#: The unit every report here states in its statements (`單位：新台幣仟元`).
THOUSANDS = 1e3


def read(name: str) -> cn_note.NoteResult:
    data = json.loads((FIXTURES / f"{name}.json").read_text())
    pages = []
    for key in sorted(data["items"], key=int):
        raw = [SimpleNamespace(s=s, x=x, y=y, end=e) for s, x, y, e in data["items"][key]]
        pages.append((int(key), mops_note.lines(raw)))
    return mops_note.read_page_lines(pages, "-12-31", rules.vocabulary(), default_scale=THOUSANDS)


def split(result: cn_note.NoteResult, axis: str, metric: str, period: str) -> dict[str, float]:
    """The placed split: member -> value in NT$ thousands."""
    return {
        f.member_code.removeprefix("mops:"): round(f.value / 1e3)
        for f in result.facts
        if f.axis == f"mops:{axis}"
        and f.metric_code == metric
        and f.period_ending == period
        and f.partition_id == 1
    }


# ── Formosa Plastics ───────────────────────────────────────────────────────────────────────────


def test_a_segment_table_is_read_for_both_years_it_states() -> None:
    result = read("formosa")
    assert split(result, "部門", "revenue", "2025-12-31") == {
        "塑膠部": 61_808_562,
        "聚烯部": 35_457_566,
        "聚丙烯部": 27_407_669,
        "台麗朗": 29_559_982,
        "化學品部": 17_037_710,
        "其他": 4_139_914,
    }
    # 2024's external revenue adds up only less its 794 of adjustment.
    assert sum(split(result, "部門", "revenue", "2024-12-31").values()) == 200_039_553


def test_external_revenue_is_anchored_and_the_gross_line_is_kept_beside_it() -> None:
    result = read("formosa")
    gross = {
        f.member_code.removeprefix("mops:"): round(f.value / 1e3)
        for f in result.facts
        if f.metric_code == "revenue_including_intersegment" and f.period_ending == "2025-12-31"
    }
    assert gross["塑膠部"] == 62_816_447  # 收入總計, with intersegment sales
    assert split(result, "部門", "revenue", "2025-12-31")["塑膠部"] == 61_808_562


def test_a_section_naming_no_metric_is_not_read_as_the_one_before_it() -> None:
    # 非流動資產 (Taiwan, the US, China) follows 來自外部客戶收入 (Taiwan, China, other countries):
    # read as revenue it would double the split.
    assert split(read("formosa"), "地區別", "revenue", "2025-12-31") == {
        "台灣": 47_784_573,
        "中國": 58_094_692,
        "其他國家": 69_532_138,
    }


def test_a_roc_year_is_its_gregorian_year() -> None:
    periods = {f.period_ending for f in read("formosa").facts}
    assert periods == {"2025-12-31", "2024-12-31"}


# ── Hon Hai ────────────────────────────────────────────────────────────────────────────────────


def test_a_year_and_unit_in_the_label_cell_date_and_scale_the_table() -> None:
    result = read("honhai")
    segments = split(result, "部門", "revenue", "2025-12-31")
    # Millions, as `(百萬元)` in the label cell says: 4,228,529 million, not thousand.
    assert segments["鴻海母集團"] == 4_228_529_000
    # External revenue adds up before the eliminations column (-333,623), to 8,436,728.
    assert sum(segments.values()) == 8_436_728_000


def test_a_table_s_own_unit_does_not_carry_to_the_next_table() -> None:
    result = read("honhai")
    products = split(result, "產品別", "revenue", "2025-12-31")
    regions = split(result, "地區別", "revenue", "2025-12-31")
    # The product table is in 百萬元 (its own header), the geography table in the report's 仟元:
    # both total the company's revenue.
    assert sum(products.values()) == 8_103_105_000
    assert sum(regions.values()) == 8_103_104_763
    assert regions["美國"] == 3_643_566_946


# ── Delta ──────────────────────────────────────────────────────────────────────────────────────


def test_text_out_of_visual_order_reads_by_position() -> None:
    result = read("delta")
    assert split(result, "部門", "revenue", "2025-12-31") == {
        "電源及零組件事業群": 280_031_634,
        "交通事業群": 37_011_276,
        "自動化事業群": 54_942_759,
        "基礎設施事業群": 181_995_608,
    }
    # A loss in brackets after a `$`: `($` then `1,194,106)`.
    assert split(result, "部門", "operating_income", "2025-12-31")["交通事業群"] == -1_194_106


def test_a_geography_table_adds_up_to_revenue_where_the_segments_fall_short() -> None:
    # Delta's segments total 553,981,277 against revenue of 554,885,168; its regions total revenue.
    assert sum(split(read("delta"), "地區別", "revenue", "2025-12-31").values()) == 554_885_168


# ── Typesetting ────────────────────────────────────────────────────────────────────────────────


def test_money_items_are_split_and_their_dollar_signs_dropped() -> None:
    raw = [
        SimpleNamespace(s="$ 61,808,562", x=166.0, y=641.0, end=211.0),
        SimpleNamespace(s="(10,726,968) 175,411,403", x=461.0, y=641.0, end=549.0),
        SimpleNamespace(s="塑 膠 部", x=171.0, y=668.0, end=204.0),
    ]
    assert [i.s for i in mops_note.items(raw)] == [
        "61,808,562",
        "(10,726,968)",
        "175,411,403",
        "塑膠部",
    ]


def test_only_external_revenue_is_anchored_where_a_table_states_it_beside_a_gross_line() -> None:
    # The gross line first: were both anchored, the first line to add up would be served, and that
    # is the one with intersegment sales in it.
    table = sn.Table(
        rows=[
            ["", "甲部", "乙部", "調整及銷除", "合計"],
            ["收入總計", "120", "90", "(30)", "180"],
            ["來自外部客戶收入", "100", "80", "-", "180"],
        ]
    )
    anchors = mops_note._anchors(table, rules.vocabulary(), 1e3, ("2025-01-01", "2025-12-31"))
    assert {a.concept for a in anchors} == {"mops:來自外部客戶收入"}


# ── The eight the first gate missed ────────────────────────────────────────────────────────────


def kinds(result: cn_note.NoteResult) -> set[tuple[str, str]]:
    """(axis, metric) of every placed fact."""
    return {(f.axis, f.metric_code) for f in result.facts if f.partition_id == 1}


def test_a_metric_on_a_numbered_line_keeps_the_kind_of_the_heading_above_it() -> None:
    # `2.地區別資訊` then `(1)來自外部客戶收入:`: kept as one heading, the second lost the kind.
    result = read("mediatek")
    assert split(result, "地區別", "revenue", "2025-12-31") == {
        "台灣": 34_217_054,
        "亞洲": 547_599_577,
        "其他": 14_149_051,
    }
    # The customers under `3.重要客戶資訊` (客戶A…) are no split.
    assert kinds(result) == {("mops:地區別", "revenue")}


def test_a_header_set_as_distributed_text_is_read_by_the_columns_under_it() -> None:
    # `其` and `他` stand 45 pt apart, and `他總` came out as one item.
    assert split(read("chunghwa"), "部門", "revenue", "2025-12-31") == {
        "個人家庭": 143_365_246,
        "企業客戶": 77_236_114,
        "國際電信": 9_516_684,
        "其他": 5_996_365,
    }


def test_an_unlabelled_total_closes_its_block_and_a_caption_names_the_metric() -> None:
    # `有關本集團收入之地區別資訊如下:` names revenue; the sum is printed with no label.
    assert split(read("chunghwa"), "地區別", "revenue", "2025-12-31") == {
        "國內": 226_132_677,
        "國外": 9_981_732,
    }


def test_products_nested_under_segments_are_not_read_as_one_split() -> None:
    # Each segment's products end in a subtotal of their own: read as blocks, the last segment's
    # two products (6.0 bn of 236 bn) would have been served as the company's product split.
    assert ("mops:產品別", "revenue") not in kinds(read("chunghwa"))


def test_a_one_segment_company_s_split_is_read_from_its_revenue_note() -> None:
    result = read("wiwynn")
    assert split(result, "地區別", "revenue", "2025-12-31") == {
        "美洲": 780_703_747,
        "歐洲": 85_544_384,
        "亞洲": 51_840_669,
        "其他": 32_574_510,
    }
    # `主要產品` holds one product, the whole company: no split.
    assert ("mops:產品別", "revenue") not in kinds(result)


def test_a_caption_over_rows_is_not_part_of_their_labels() -> None:
    # `部門損益包含:` over `利息收入`: joined, interest income was read as segment profit.
    result = read("unimicron")
    assert not any(
        f.metric_code == "operating_income" and round(f.value / 1e3) == 638_063
        for f in result.facts
    )
    assert split(result, "產品別", "revenue", "2025-12-31") == {
        "印刷電路板": 130_023_254,
        "其他": 1_217_628,
    }


def test_a_dash_is_no_part_of_a_member_s_name() -> None:
    # `美洲` has no non-current assets: its `-` cells used to end up in its name.
    assert "美洲" in split(read("unimicron"), "地區別", "revenue", "2025-12-31")


def test_regions_as_segments_take_their_adjustment_column_by_its_name() -> None:
    # `調節沖銷` stands between `小計` and `總計`: depreciation adds up only less it. The note
    # splits its sales by place as well, so its segments, regions too, are read as its segments.
    result = read("unimicron")
    assert sum(split(result, "部門", "depreciation", "2025-12-31").values()) == 18_712_654


def test_revenue_over_two_years_beside_two_balance_dates_is_read() -> None:
    assert split(read("yageo"), "地區別", "revenue", "2025-12-31") == {
        "美洲地區": 39_147_019,
        "大中華地區": 34_229_829,
        "歐洲地區": 28_196_069,
        "其他": 31_357_099,
    }
    assert sum(split(read("accton"), "地區別", "revenue", "2025-12-31").values()) == 248_319_703


def test_a_caption_naming_products_and_revenue_names_the_metric() -> None:
    assert split(read("accton"), "產品別", "revenue", "2025-12-31") == {
        "網路應用設備": 152_887_606,
        "網路交換器": 87_111_555,
        "網路接取設備": 3_472_040,
        "無線網路設備": 736_028,
        "其他": 4_112_474,
    }
    assert sum(split(read("yageo"), "產品別", "revenue", "2025-12-31").values()) == 132_930_016


def test_a_metric_on_an_unnumbered_line_above_the_years_names_the_table() -> None:
    assert sum(split(read("fpcc"), "地區別", "revenue", "2025-12-31").values()) == 626_159_096


def test_a_section_set_left_of_its_rows_ends_the_revenue_before_it() -> None:
    # `收 入` names the first table; `非流動資產` opens the second, which names no metric.
    result = read("largan")
    assert split(result, "地區別", "revenue", "2025-12-31") == {
        "中國": 24_215_003,
        "韓國": 22_541_534,
        "越南": 11_941_994,
        "日本": 714_885,
        "其他國家": 1_734_472,
    }


def test_an_unlabelled_row_that_is_not_the_members_sum_is_no_total() -> None:
    assert mops_note._adds_up([("甲", "100"), ("乙", "80")], "180")
    assert mops_note._adds_up([("甲", "100"), ("乙", "80")], "181")  # rounding: one per member
    assert not mops_note._adds_up([("甲", "100"), ("乙", "80")], "190")


def test_a_caption_naming_revenue_and_assets_implies_no_metric() -> None:
    vocabulary = rules.vocabulary()
    assert mops_note._implied(["本集團民國114年度收入明細如下:"], vocabulary) == "收入"
    assert (
        mops_note._implied(["收入依客戶所在國家與非流動資產按所在地區分如下:"], vocabulary) is None
    )
    # A metric's own label wins over the caption, the nearest first.
    assert (
        mops_note._implied(["主要產品收入", "(1)來自外部客戶收入:"], vocabulary)
        == "來自外部客戶收入"
    )


def test_a_figure_set_apart_from_both_its_brackets_is_one_cell() -> None:
    raw = [
        SimpleNamespace(s="份額", x=123.0, y=700.0, end=204.0),
        SimpleNamespace(s="(", x=221.0, y=700.0, end=224.0),
        SimpleNamespace(s="309,622", x=243.0, y=700.0, end=269.0),
        SimpleNamespace(s=")", x=273.0, y=700.0, end=276.0),
    ]
    assert [i.s for i in mops_note.lines(raw)[0]] == ["份額", "(309,622)"]


def test_a_row_of_figures_beside_no_label_that_is_not_the_sum_is_no_row() -> None:
    # Taken for the total, the stray row would close the block before `其他` and nothing adds up.
    def at(y: float, *cells: tuple[str, float]) -> list[SimpleNamespace]:
        return [SimpleNamespace(s=s, x=x, y=y, end=x + 10 * len(s)) for s, x in cells]

    raw = [
        *at(700, ("2.地區別資訊", 85)),
        *at(680, ("來自外部客戶收入:", 98)),
        *at(660, ("114年度", 387), ("113年度", 484)),
        *at(640, ("台灣", 132), ("100", 400), ("90", 500)),
        *at(620, ("美國", 132), ("50", 400), ("40", 500)),
        *at(600, ("7", 400), ("6", 500)),
        *at(580, ("其他", 132), ("30", 400), ("20", 500)),
        *at(560, ("合計", 132), ("180", 400), ("150", 500)),
    ]
    pages = [(0, mops_note.lines(raw))]
    result = mops_note.read_page_lines(pages, "-12-31", rules.vocabulary(), default_scale=THOUSANDS)
    assert split(result, "地區別", "revenue", "2025-12-31") == {"台灣": 100, "美國": 50, "其他": 30}


def test_a_unit_stated_in_words_in_the_page_header_scales_the_table() -> None:
    # MediaTek prints no `單位：` line anywhere: `(金額除另予註明外,均以新台幣仟元為單位)` heads
    # every page of its notes, and with no other unit its tables were read as unitless.
    data = json.loads((FIXTURES / "mediatek.json").read_text())
    pages = []
    for key in sorted(data["items"], key=int):
        raw = [SimpleNamespace(s=s, x=x, y=y, end=e) for s, x, y, e in data["items"][key]]
        pages.append((int(key), mops_note.lines(raw)))
    result = mops_note.read_page_lines(pages, "-12-31", rules.vocabulary(), default_scale=None)
    assert sum(split(result, "地區別", "revenue", "2025-12-31").values()) == 595_965_682
    assert mops_note.default_scale(lambda _: "(金額除另予註明外,均以新台幣仟元為單位)", 1) == 1e3
    assert mops_note.default_scale(lambda _: "均以美金仟元為單位", 1) is None


def regions(*above: str, page: int = 41, first: int = 41) -> cn_note.NoteResult:
    """A region table whose own lines state no unit, under `above`, in a report of thousands.
    `first` is the page `above` is on."""

    def at(y: float, *cells: tuple[str, float]) -> list[SimpleNamespace]:
        return [SimpleNamespace(s=s, x=x, y=y, end=x + 10 * len(s)) for s, x in cells]

    lead = [item for n, line in enumerate(above) for item in at(790 - 14 * n, (line, 85))]
    table = [
        *at(640, ("十四、部門資訊", 85)),
        *at(626, ("(一)地區別資訊", 85)),
        *at(612, ("來自外部客戶收入:", 98)),
        *at(598, ("114年度", 387), ("113年度", 484)),
        *at(584, ("台灣", 132), ("100", 400), ("90", 500)),
        *at(570, ("美國", 132), ("50", 400), ("40", 500)),
        *at(556, ("合計", 132), ("150", 400), ("130", 500)),
    ]
    if first == page:
        pages = [(page, mops_note.lines(lead + table))]
    else:
        pages = [(first, mops_note.lines(lead)), (page, mops_note.lines(table))]
    return mops_note.read_page_lines(pages, "-12-31", rules.vocabulary(), default_scale=THOUSANDS)


def test_a_unit_per_share_does_not_scale_the_table_after_it() -> None:
    # Longchen 2021, PChome 2018 and Wiwynn 2022: earnings per share, stated in dollars just above
    # the segment note, left its figures 1,000 times too small.
    want = {"台灣": 100, "美國": 50}
    # Micro-Star 2014 and Parade 2017: the words stand further before it, or after.
    for line in (
        "基本每股盈餘(單位:元)",
        "稀釋每股盈餘(單位:新台幣元)110年度",
        "股選擇權每股加權平均公平價值(單位:元)13.67$",
        "稅後金額股數(仟股)(單位:新台幣元)基本每股盈餘",
    ):
        assert split(regions(line), "地區別", "revenue", "2025-12-31") == want
    # Before the statements' own unit, too: the default is not the per-share one.
    assert mops_note.default_scale(lambda _: "基本每股盈餘(單位:元)$0.84單位:新台幣仟元", 1) == 1e3


def test_a_unit_ends_with_the_section_that_states_it() -> None:
    # Wiwynn 2020: receivables in US dollars on page 26, the segment note on page 40.
    want = {"台灣": 100, "美國": 50}
    foreign = ("(二)應收帳款", "單位:美金千元", "(三)其他應收款")
    assert split(regions(*foreign), "地區別", "revenue", "2025-12-31") == want
    assert split(regions(*foreign[:2], first=26), "地區別", "revenue", "2025-12-31") == want
    # A page that opens mid-note states it under no heading: it ends where the pages do.
    assert split(regions(foreign[1], first=26), "地區別", "revenue", "2025-12-31") == want
    # Within its section it carries to every table.
    millions = regions("單位:新台幣百萬元")
    assert split(millions, "地區別", "revenue", "2025-12-31") == {"台灣": 100_000, "美國": 50_000}


def test_a_report_whose_statements_state_no_unit_takes_the_unit_the_rest_of_it_states() -> None:
    # Delta's FY2017 report (125 pages) sets its statements' unit headings outside the text layer:
    # its first `單位` line is a schedule's on page 103, after the segment note on page 101.
    pages = [""] * 102 + ["附表一單位:新台幣仟元(除特別註明者外)"] * 23
    assert mops_note.default_scale(lambda i: pages[i], len(pages)) == 1e3
    # The first 40 pages still decide where they state a unit.
    pages[9] = "單位：新台幣百萬元"
    assert mops_note.default_scale(lambda i: pages[i], len(pages)) == 1e6
    # Two units stated equally often, or a majority in a foreign currency, decide nothing.
    tied = [""] * 50 + ["單位:新台幣仟元", "單位:新台幣百萬元"]
    assert mops_note.default_scale(lambda i: tied[i], len(tied)) is None
    foreign = [""] * 50 + ["單位:美金仟元"] * 3 + ["單位:新台幣仟元"]
    assert mops_note.default_scale(lambda i: foreign[i], len(foreign)) is None
    # The later pages' most common unit wins over the first one they state.
    mixed = [""] * 50 + ["單位:新台幣百萬元"] + ["單位:新台幣仟元"] * 2
    assert mops_note.default_scale(lambda i: mixed[i], len(mixed)) == 1e3


def test_a_report_that_names_no_unit_of_its_own_money_is_in_thousands() -> None:
    # Micro-Star's 2013 report prints its headings as pictures, and Parade's names only the US
    # dollars of a translation beside the accounts. Issuers report in thousands by rule.
    assert mops_note.default_scale(lambda _: "公平價值(單位:元)13.67$", 1) == 1e3
    translated = ["盈餘(單位:新台幣元)", "單位:美金仟元西元2014年及2013年", ""]
    assert mops_note.default_scale(lambda i: translated[i], len(translated)) == 1e3
    # Its own unit after the translation's still decides.
    translated[2] = "單位:新台幣百萬元"
    assert mops_note.default_scale(lambda i: translated[i], len(translated)) == 1e6


def test_the_first_half_of_a_wrapped_column_name_is_read_from_the_line_above() -> None:
    # Taiwan Mobile's header is distributed (`電` `信`, `合` `計`), with `有線電視` set above
    # `及寬頻`.
    assert split(read("taiwanmobile"), "部門", "revenue", "2025-12-31") == {
        "電信": 85_007_045,
        "零售": 107_689_651,
        "有線電視及寬頻": 5_547_212,
        "其他": 520_675,
    }


def test_an_eliminations_column_is_no_segment_whatever_it_is_called() -> None:
    # Asia Vital names it `調節及銷除`: read as a member, the gross line (with -129 bn of
    # eliminations) was served as the split.
    assert split(read("asiavital"), "部門", "revenue", "2025-12-31") == {
        "海外事業部": 24_685_133,
        "綜合管理事業部": 114_954_229,
    }


def test_a_segment_table_printed_in_two_halves_is_read_whole() -> None:
    # Uni-President: seven segments with no total, then three more with `調整及沖銷` and `合計`.
    segments = split(read("unipresident"), "部門", "revenue", "2025-12-31")
    assert len(segments) == 10
    assert segments["便利商店事業部"] == 211_473_158
    assert segments["其他事業部"] == 63_425_572
    assert sum(segments.values()) == 672_863_578


def test_a_year_and_a_metric_spread_across_the_page_head_their_columns() -> None:
    # `114` `年` `度` 66 pt apart, and `收` `入` 48 pt apart over one column.
    assert split(read("unipresident"), "地區別", "revenue", "2025-12-31") == {
        "台灣": 425_236_372,
        "中國大陸": 153_289_280,
        "其他": 94_337_926,
    }


def test_a_header_wrapped_over_four_lines_names_each_column_once() -> None:
    # Advantech's `(AS+` stands 27 pt off the centre of `及其他`: read as a column of its own, it
    # took that segment's figures.
    segments = split(read("advantech"), "部門", "revenue", "2025-12-31")
    assert segments == {
        "智能系統事業群(iSystem)": 24_018_689,
        "嵌入式事業群(Embedded)": 25_565_867,
        "物聯網自動化事業群(iAutomation)": 5_140_440,
        "智能服務事業群(iService)": 7_450_490,
        "綜合服務事業及其他(AS+andOthers)": 8_706_876,
    }


# ── Older reports (the gate over the held reports, 2026-12-19) ────────────────────────────────


def test_a_year_set_as_two_items_is_one_year_cell() -> None:
    # Asia Cement's FY2022 sets `111年` and `度` apart: refused as a header, the table read nothing.
    segments = split(read("asiacement"), "部門", "revenue", "2022-12-31")
    assert segments == {
        "水泥部門": 64_586_624,
        "電力部門": 16_877_447,
        "投資部門": 837_828,
        "工程部門": 465_916,
        "運輸部門": 1_981_203,
        "不銹鋼部門": 5_133_246,
        "租賃部門": 458_239,
    }
    assert sum(segments.values()) == 90_340_503


def test_two_metrics_over_one_years_line_are_read_apart() -> None:
    # `部門收入` and `部門損益` letter-spaced over `111年度 110年度 111年度 110年度`: named from the
    # whole line, the profit was filed as revenue beside it, two values under one key.
    result = read("asiacement")
    profit = split(result, "部門", "operating_income", "2022-12-31")
    assert profit == {
        "水泥部門": 5_464_624,
        "電力部門": 1_970_726,
        "投資部門": 565_415,
        "工程部門": 64_966,
        "運輸部門": 305_170,
        "不銹鋼部門": -10_777,
        "租賃部門": 211_149,
    }
    keys = [(f.axis, f.member_code, f.metric_code, f.period_ending) for f in result.facts]
    assert len(keys) == len(set(keys)), "every member has one value per metric and year"


def test_a_balance_date_in_dots_ends_the_revenue_table() -> None:
    # Allis Electric heads its non-current assets `114.12.31` under the revenue table; with nothing
    # ending the table there, the assets were read as a second revenue split.
    assert split(read("allis"), "地區別", "revenue", "2025-12-31") == {
        "台灣": 9_469_419,
        "其他國家": 1_101_238,
    }


# ── Financial holding companies ────────────────────────────────────────────────────────────────


def test_headings_run_together_are_parted_where_their_characters_stand() -> None:
    # `證 券 業 務 其 他 業 務 合` is one item, its nine characters not evenly spaced, and `合`
    # stands under the last segment's reach but past where the total's figures begin.
    result = read("cathay")
    assert split(result, "部門", "total_income", "2021-12-31") == {
        "銀行業務": 56_675_232,
        "人身保險業務": 542_599_197,
        "財產保險業務": 7_782_149,
        "證券業務": 6_339_514,
        "其他業務": 12_566_513,
    }
    assert sum(split(result, "部門", "total_income", "2020-12-31").values()) == 629_914_485


def test_a_table_naming_no_metric_takes_the_one_an_earlier_total_states() -> None:
    result = read("cathay")
    assert split(result, "地區別", "total_income", "2021-12-31") == {
        "台灣": 594_259_105,
        "亞洲": 22_667_272,
        "其他國家": 9_036_228,
    }
    pages = json.loads((FIXTURES / "cathay.json").read_text())["items"]["182"]
    raw = [SimpleNamespace(s=s, x=x, y=y, end=e) for s, x, y, e in pages]
    alone = mops_note.read_page_lines(
        [(182, mops_note.lines(raw))], "-12-31", rules.vocabulary(), default_scale=THOUSANDS
    )
    assert not alone.facts


def test_the_captions_of_a_table_s_axes_are_no_part_of_its_names() -> None:
    # `業務別` stands over `項目`, on the line that opens `人身保險` / `業務`.
    result = read("cathay_2016")
    assert split(result, "部門", "total_income", "2016-12-31") == {
        "銀行業務": 39_496_966,
        "人身保險業務": 478_645_034,
        "財產保險業務": 8_925_378,
        "證券業務": 2_028_091,
        "其他業務": 10_184_715,
    }


def test_dashes_centred_in_a_column_are_no_column() -> None:
    result = read("fubon")
    assert split(result, "部門", "total_income", "2025-12-31") == {
        "銀行業務": 108_598_279,
        "產險業務": 23_456_148,
        "壽險業務": 223_013_523,
        "證券業務": 27_944_420,
        "其他業務及調整沖銷": -1_706_235,
    }


def test_a_bracket_at_the_edge_of_its_cell_is_its_figure_s() -> None:
    # `(` 70 pt before `27` and `)` after it; and a subtotal before the last.
    result = read("sinopac")
    assert split(result, "部門", "total_income", "2021-12-31") == {
        "銀行業務": 30_711_343,
        "證券業務": 14_066_881,
        "創投業務": -27,
        "其他營運部門": 1_242_482,
        "非營運部門": -317_437,
    }


def test_a_year_beside_the_segments_names_dates_the_table() -> None:
    result = read("ctbc")
    assert split(result, "部門", "total_income", "2025-12-31") == {
        "法人金融事業": 71_450_220,
        "個人金融事業": 91_019_011,
        "人壽保險事業": 63_884_398,
        "其他": 18_541_042,
    }


def test_a_total_called_a_number_is_the_total() -> None:
    result = read("kgi")
    assert split(result, "部門", "total_income", "2025-12-31") == {
        "商銀部門": 17_748_550,
        "證券部門": 29_677_894,
        "創投部門": 2_406_225,
        "保險部門": 16_618_400,
        "其他": -2_146_863,
    }


def test_the_year_s_last_day_over_a_table_of_income_dates_it() -> None:
    result = read("taishin")
    segments = split(result, "部門", "total_income", "2025-12-31")
    assert len(segments) == 8
    assert segments["台新銀行合併"] == 58_322_192
    assert segments["新光人壽合併"] == 12_109_292


def test_a_date_that_ends_no_year_of_the_company_s_dates_nothing() -> None:
    assert mops_note._year_ending(["105年12月31日"], "-12-31") == ("2016-01-01", "2016-12-31")
    assert mops_note._year_ending(["114.9.30"], "-12-31") is None
    assert mops_note._year_ending([], "-12-31") is None


def test_a_heading_belongs_to_the_column_whose_figures_begin_before_it() -> None:
    # Cathay's FY2025 columns stand 6 pt apart: `合` is under the last segment's reach too.
    result = read("cathay_2025")
    assert split(result, "部門", "total_income", "2025-12-31") == {
        "銀行業務": 108_848_012,
        "人身保險業務": 207_548_749,
        "財產保險業務": 13_681_297,
        "證券業務": 11_396_373,
        "其他業務": 8_930_484,
    }


def _page(*rows: list[tuple[str, float]]) -> list[tuple[int, list[list[cn_note.Item]]]]:
    """A page of lines 14 pt apart, each item 8 pt a character from its x."""
    return [
        (1, [[cn_note.Item(s, x, 700.0 - 14 * n, x + 8.0 * len(s)) for s, x in row]
             for n, row in enumerate(rows)])
    ]  # fmt: skip


def test_an_adjustment_with_a_footnote_is_an_adjustment() -> None:
    # Fubon FY2021: `調整及沖銷(註)`, 152 bn, was served as a segment.
    pages = _page(
        [("(二)營運部門資訊", 60)],
        [("114年度", 60)],
        [("銀行業務", 200), ("壽險業務", 280), ("調整及沖銷(註)", 350), ("合計", 450)],
        [("淨收益", 60), ("57,630", 190), ("377,212", 270), ("(151,581)", 350), ("283,261", 440)],
        [("稅前淨利", 60), ("22,000", 190), ("99,000", 270), ("(9,000)", 350), ("112,000", 440)],
    )
    result = mops_note.read_page_lines(pages, "-12-31", rules.vocabulary(), default_scale=1e6)
    assert {f.member_code: f.partition_id for f in result.facts if f.partition_id} == {
        "mops:銀行業務": 1,
        "mops:壽險業務": 1,
    }


def test_a_bank_s_caption_names_net_revenue() -> None:
    # Hua Nan's region table: `合併公司來自外部客戶之淨收益按所在地區分之資訊列示如下:`.
    names = rules.vocabulary()
    caption = "合併公司來自外部客戶之淨收益按所在地區分之資訊列示如下:"
    assert mops_note._implied([caption], names) == "淨收益"
    assert mops_note._implied(["主要產品收入"], names) == "收入"


def test_only_the_same_figure_of_the_same_year_names_a_metric() -> None:
    stated = [sn.Anchor("mops:淨收益", 625.0, "2021-01-01", "2021-12-31", None, "TWD")]
    assert mops_note._metric_stating("625", 1.0, "2021-12-31", stated) == "淨收益"
    assert mops_note._metric_stating("624", 1.0, "2021-12-31", stated) is None
    assert mops_note._metric_stating("625", 1.0, "2020-12-31", stated) is None


def test_a_page_number_and_dashes_beside_a_column_are_no_columns() -> None:
    # Darfon FY2024: the `69` of `〜69〜` at the page's foot stands under its first segment's
    # dashes, and `智能產品` was cut after `智能產`. U-Ming's dashes end a point left of its
    # shorter figures.
    table = _page(
        [("智能產品", 274), ("租賃部門", 381), ("合計", 501)],
        [("外部收入", 110), ("15,311,853", 274), ("7,962", 391), ("15,319,815", 480)],
        [("部門間收入", 110), ("-", 296), ("-", 380), ("15,319,815", 480)],
        [("利息費用", 110), ("-", 296), ("-", 380), ("15,319,815", 480)],
        [("收入合計", 110), ("15,311,853", 274), ("7,962", 391), ("15,319,815", 480)],
        [("〜", 284), ("69", 292), ("〜", 308)],
    )
    columns = mops_note._figure_columns(table[0][1], 0)
    assert [round(left) for left, _ in columns] == [274, 391, 480]


def _segments_that_are_regions(*after: list[tuple[str, float]]) -> cn_note.NoteResult:
    pages = _page(
        [("(二)營運部門資訊", 60)],
        [("114年度", 60)],
        [("大陸中心", 200), ("台灣中心", 280), ("調整及銷除", 350), ("合計", 450)],
        [("外部收入", 60), ("502", 210), ("9,065", 280), ("-", 380), ("9,567", 440)],
        [("稅前淨利", 60), ("22", 210), ("99", 296), ("-", 380), ("121", 450)],
        *after,
    )
    return mops_note.read_page_lines(pages, "-12-31", rules.vocabulary(), default_scale=1e6)


def test_segments_that_are_regions_stand_beside_the_customers_countries() -> None:
    """Lite-On IT's segments are three operating centres, and a table after them splits its sales by
    country. Read as geography for their names, the centres took the countries' place."""
    by_country: list[list[tuple[str, float]]] = [
        [("(三)地區別資訊", 60)],
        [("來自外部客戶收入:", 60)],
        [("地區", 60), ("114年度", 260), ("113年度", 380)],
        [("中國大陸", 60), ("3,443", 260), ("3,703", 380)],
        [("泰國", 60), ("6,124", 260), ("4,437", 380)],
        [("合計", 60), ("9,567", 260), ("8,140", 380)],
    ]
    both = _segments_that_are_regions(*by_country)
    assert split(both, "部門", "revenue", "2025-12-31") == {
        "大陸中心": 502_000,
        "台灣中心": 9_065_000,
    }
    assert split(both, "地區別", "revenue", "2025-12-31") == {
        "中國大陸": 3_443_000,
        "泰國": 6_124_000,
    }
    # With no other split by place, they are the company's geography, as before.
    alone = _segments_that_are_regions()
    assert split(alone, "地區別", "revenue", "2025-12-31") == {
        "大陸中心": 502_000,
        "台灣中心": 9_065_000,
    }
