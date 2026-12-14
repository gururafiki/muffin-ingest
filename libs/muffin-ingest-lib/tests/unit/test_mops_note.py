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
