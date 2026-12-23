"""`segment_note`: a segment note's HTML tables read against the filing's own tagged totals.

The fixtures are three real EDINET annual reports of FY2026 (`tests/fixtures/edinet/`), trimmed to
what the reader reads: the segment note's HTML and the non-dimensional numeric facts. Re-capture
with the script in the fixtures' `source` field; the archives are `documents/{docID}?type=1`.
  - Toyota (S100Y8NY, IFRS): segments as columns, regions as rows, revenue tagged only under the
    filer's own extension concepts;
  - Nintendo (S100Y9NX, JGAAP, single segment): a product split, and a regional split with
    「うち、米国」 nested inside 米大陸;
  - MUFG (S100YJQO, a bank): 粗利益, which is not revenue.
"""

from __future__ import annotations

import collections
import gzip
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.segments import SegmentFact
from tests.unit import edinet_rules

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "edinet"

VOCABULARY = edinet_rules.vocabulary().note
AXES = dict(edinet_rules.vocabulary().axes)


def read(name: str) -> sn.NoteRead:
    with gzip.open(FIXTURES / f"edinet_{name}.json.gz", "rt", encoding="utf-8") as fh:
        doc = json.load(fh)
    contexts = {k: (v["start"], v["end"], v["instant"]) for k, v in doc["contexts"].items()}
    currencies = {u: ("JPY" if m.endswith("JPY") else None) for u, m in doc["units"].items()}
    anchors = sn.anchors_of(
        [(f["concept"], f["context"], f["unit"], f["value"]) for f in doc["facts"]],
        contexts,
        currencies,
    )
    html = next(
        text
        for concept, by_context in doc["blocks"].items()
        if "NotesSegmentInformation" in concept
        for text in by_context.values()
    )
    return sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)


def _adjustment(f: Any) -> bool:
    """An adjustment column kept as a figure beside the split (消去, 調整額), not a member of it."""
    return sn.role_of(f.member_code.removeprefix("edinet:"), VOCABULARY) == "adjustment"


def split(r: sn.NoteRead, axis: str, metric: str, end: str) -> dict[str, tuple[float, int]]:
    return {
        f.member_code.removeprefix("edinet:"): (f.value, f.partition_id)
        for f in r.facts
        if f.axis == axis
        and f.metric_code == metric
        and f.period_ending == end
        and not _adjustment(f)
    }


def test_toyota_s_segments_reconcile_to_revenue_it_tags_only_in_its_own_extension() -> None:
    """The 外部顧客への営業収益 row sums to 50,684,952 百万円, a figure Toyota tags only as
    `jpcrp030000-asr_E02144-000:TotalNetRevenuesIFRS` and siblings. The 計 row, which includes
    intersegment sales, totals to the same 連結 cell and must not be taken in its place."""
    r = read("toyota-S100Y8NY")
    revenue = split(r, "edinet:報告セグメント", "revenue", "2026-03-31")
    assert revenue == {
        "自動車": (45_201_924e6, 1),
        "金融": (4_819_003e6, 1),
        "その他": (664_026e6, 1),
    }
    prior = split(r, "edinet:報告セグメント", "revenue", "2025-03-31")
    assert sum(v for v, _ in prior.values()) == 48_036_704e6
    # THE 計 ROW IS KEPT AS ITS OWN METRIC (the user, 2026-12-13): external revenue plus the
    # intersegment line beneath it, segment by segment. Less 消去又は全社 it is the 連結 figure.
    total = split(r, "edinet:報告セグメント", "revenue_including_intersegment", "2026-03-31")
    assert total == {
        "自動車": (45_417_703e6, 0),
        "金融": (4_857_115e6, 0),
        "その他": (1_651_412e6, 0),
    }
    eliminated = [
        f.value for f in r.facts
        if f.metric_code == "revenue_including_intersegment" and _adjustment(f)
        and f.period_ending == "2026-03-31"
    ]  # fmt: skip
    assert sum(v for v, _ in total.values()) + sum(eliminated) == 50_684_952e6
    assert {f.currency for f in r.facts} == {"JPY"}
    assert {f.period_type for f in r.facts if f.metric_code == "revenue"} == {"annual"}


def test_profit_and_assets_take_the_partition_revenue_learned() -> None:
    """Segment assets leave out corporate assets (13,828,157 百万円 in 消去又は全社), so they sum to
    nothing the filing tags and place no member on their own. They take revenue's split, without a
    `reconciled_to`, because they were not reconciled."""
    r = read("toyota-S100Y8NY")
    assets = [
        f for f in r.facts
        if f.metric_code == "total_assets" and f.period_ending == "2026-03-31"
        and not _adjustment(f)
    ]  # fmt: skip
    assert {f.member_code: f.partition_id for f in assets} == {
        "edinet:自動車": 1, "edinet:金融": 1, "edinet:その他": 1,
    }  # fmt: skip
    assert {f.period_type for f in assets} == {"instant"}
    assert all(f.reconciled_to is None for f in assets)
    revenue = [f for f in r.facts if f.metric_code == "revenue" and not _adjustment(f)]
    assert all(f.reconciled_to is not None for f in revenue)


def test_a_table_with_the_regions_as_rows_is_read_by_column() -> None:
    r = read("toyota-S100Y8NY")
    assert split(r, "edinet:地域", "revenue", "2026-03-31") == {
        "日本": (10_985_614e6, 1),
        "米国": (18_493_969e6, 1),
        "その他": (21_205_369e6, 1),
    }


def test_an_of_which_column_is_not_a_member() -> None:
    """Nintendo's 「うち、米国」 is a subset of 米大陸 under a joined header; counting it would put
    the US twice. The four regions alone sum to the total."""
    r = read("nintendo-S100Y9NX")
    regions = split(r, "edinet:地域", "revenue", "2026-03-31")
    assert set(regions) == {"日本", "米大陸", "欧州", "その他"}
    assert all(p == 1 for _, p in regions.values())
    assert not [f for f in r.facts if "うち" in f.member_code]


def test_a_single_segment_company_s_split_is_its_product_table() -> None:
    r = read("nintendo-S100Y9NX")
    assert split(r, "edinet:製品及びサービス", "revenue", "2026-03-31") == {
        "ゲーム専用機": (2_239_541e6, 1),
        "IP関連収入等": (73_510e6, 1),
    }
    assert not [f for f in r.facts if f.axis == "edinet:報告セグメント"]


def test_a_bank_s_gross_profit_is_not_revenue() -> None:
    """MUFG's segment table states 粗利益, a bank's gross operating profit. It is never stored as
    revenue. Its regional 経常収益, which adds up to `OrdinaryIncomeBNK` (a bank's revenue), is
    (2026-12-23), beside its regional long-lived assets."""
    r = read("mufg-S100YJQO")
    assert not [f for f in r.facts if f.metric_code == "revenue" and f.axis != "edinet:地域"]
    assert {f.metric_code for f in r.facts} == {"revenue", "long_lived_assets"}
    regions = split(r, "edinet:地域", "revenue", "2026-03-31")
    assert set(regions) == {"日本", "米国", "欧州・中近東", "アジア・オセアニア", "その他"}
    assert all(p == 1 for _, p in regions.values())
    assert r.tables == 11 and r.read == 4


@pytest.mark.parametrize(
    ("cell", "expected"),
    [
        ("42,996,299", 42996299.0),
        ("△1,091,455", -1091455.0),
        ("▲12", -12.0),
        ("(1,234)", -1234.0),
        ("－", 0.0),
        ("-", 0.0),
        ("12.5", 12.5),
        ("自動車", None),
        ("2026年", None),
        ("", None),
    ],
)
def test_a_cell_is_a_number_only_in_the_forms_a_filer_writes(cell: str, expected: Any) -> None:
    assert sn.number(cell) == expected


def test_spans_are_expanded_so_a_value_sits_under_its_header() -> None:
    html = (
        "<p>(単位：千円)</p><table>"
        "<tr><td rowspan='2'></td><td colspan='2'>米大陸</td><td rowspan='2'>合計</td></tr>"
        "<tr><td></td><td>うち、米国</td></tr>"
        "<tr><td>売上高</td><td>10</td><td>4</td><td>10</td></tr></table>"
    )
    [table] = sn.tables(html)
    assert table.rows == [
        ["", "米大陸", "米大陸", "合計"],
        ["", "", "うち、米国", "合計"],
        ["売上高", "10", "4", "10"],
    ]
    assert table.before == ["(単位:千円)"]
    assert sn.scale_of(table.before) == 1e3


def test_a_table_whose_kind_cannot_be_established_is_skipped_and_counted() -> None:
    html = "<p>(単位：百万円)</p><table><tr><td></td><td>A</td><td>B</td></tr>" \
           "<tr><td>売上高</td><td>6</td><td>4</td></tr></table>"  # fmt: skip
    anchor = sn.Anchor("x:NetSales", 10e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = sn.read_note(html, [anchor], VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert (r.tables, r.read, r.no_kind, r.facts) == (1, 0, 1, [])


def test_a_table_with_no_unit_is_skipped_rather_than_guessed() -> None:
    """A 千円 table read as 百万円 is a thousandfold error that looks ordinary."""
    html = "<p>報告セグメント</p><table><tr><td></td><td>A</td><td>B</td></tr>" \
           "<tr><td>売上高</td><td>6</td><td>4</td></tr></table>"  # fmt: skip
    anchor = sn.Anchor("x:NetSales", 10e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = sn.read_note(html, [anchor], VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert (r.no_unit, r.facts) == (1, [])


@pytest.mark.parametrize(
    ("texts", "expected"),
    [
        (["", " 資 源 (百万円) 化学品 (百万円) 計 (百万円)"], 1e6),
        (["", " たばこ  加工食品  計", " 百万円  百万円  百万円"], 1e6),
        (["", " 強力吸引 作業車 (千円) 高圧洗浄車 (千円)"], 1e3),
        (["", " A (百万円) B (千円)"], None),
        (["(単位:千円)", " A (百万円) B (百万円)"], 1e3),
        (["(前連結会計年度:3,138百万円)であります。"], None),
    ],
)
def test_a_unit_stated_in_the_header_is_the_table_s_unit(
    texts: list[str], expected: float | None
) -> None:
    """Sumitomo Corporation sets 「(百万円)」 in each column's name and Japan Tobacco a row of
    「百万円」 under its segments, with no 単位 line: 201 tables in 71 filers were dropped for no
    unit (2026-12-07). A header stating two units states none, a 単位 line wins over a header,
    and a figure in prose is no unit."""
    assert sn.scale_of(texts) == expected


def test_a_table_with_its_unit_in_the_header_is_read_and_its_names_lose_the_unit() -> None:
    html = (
        "<p>報告セグメント</p><table>"
        "<tr><td></td><td>資源 (百万円)</td><td>化学品 (百万円)</td><td>計 (百万円)</td></tr>"
        "<tr><td>売上高</td><td>6</td><td>4</td><td>10</td></tr></table>"
    )
    anchor = sn.Anchor("x:NetSales", 10e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = sn.read_note(html, [anchor], VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert {f.member_code: (f.value, f.partition_id) for f in r.facts} == {
        "edinet:資源": (6e6, 1),
        "edinet:化学品": (4e6, 1),
    }


def test_a_row_of_units_under_the_names_names_no_column() -> None:
    """Japan Tobacco and ANA set 「百万円」 under each segment, with no 単位 line. The row is the
    table's unit, and no part of any member's name."""
    html = (
        "<p>報告セグメント</p><table>"
        "<tr><td></td><td>報告セグメント</td><td>報告セグメント</td><td>報告セグメント</td></tr>"
        "<tr><td></td><td>たばこ</td><td>加工食品</td><td>計</td></tr>"
        "<tr><td></td><td>百万円</td><td>百万円</td><td>百万円</td></tr>"
        "<tr><td>外部顧客への売上収益</td><td>6</td><td>4</td><td>10</td></tr></table>"
    )
    anchor = sn.Anchor("x:Revenue", 10e6, "2025-01-01", "2025-12-31", None, "JPY")
    r = sn.read_note(html, [anchor], VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert {f.member_code: (f.value, f.partition_id) for f in r.facts} == {
        "edinet:たばこ": (6e6, 1),
        "edinet:加工食品": (4e6, 1),
    }

    """A table that merely adds up (a reconciliation, a customer table) matches no consolidated
    fact, and nothing is read from it."""
    html = (
        "<p>報告セグメント</p><p>(単位：百万円)</p>"
        "<table><tr><td></td><td>A</td><td>B</td></tr>"
        "<tr><td>売上高</td><td>6</td><td>4</td></tr></table>"
    )
    anchor = sn.Anchor("x:NetSales", 11e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = sn.read_note(html, [anchor], VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert (r.read, r.no_anchor, r.facts) == (0, 1, [])
    matched = sn.Anchor("x:NetSales", 10e6, "2025-04-01", "2026-03-31", None, "JPY")
    ok = sn.read_note(html, [matched], VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert collections.Counter(f.partition_id for f in ok.facts) == {1: 2}


def test_only_consolidated_money_facts_anchor() -> None:
    """A context outside the non-dimensional map (non-consolidated, dimensional) anchors nothing,
    and nor does a unit that is not money."""
    contexts = {"CurrentYearDuration": ("2025-04-01", "2026-03-31", None)}
    currencies = {"JPY": "JPY", "shares": None}
    anchors = sn.anchors_of(
        [
            ("a:NetSales", "CurrentYearDuration", "JPY", 10.0),
            ("a:NetSales", "CurrentYearDuration_NonConsolidatedMember", "JPY", 7.0),
            ("a:Shares", "CurrentYearDuration", "shares", 3.0),
        ],
        contexts,
        currencies,
    )
    assert [(a.local_name, a.value) for a in anchors] == [("NetSales", 10.0)]


# ── Rules the 40-report gate taught (2026-11-27) ─────────────────────────────────────────────


def _one(html: str, *anchors: sn.Anchor) -> sn.NoteRead:
    return sn.read_note(html, list(anchors), VOCABULARY, axis_prefix="edinet:", axes=AXES)


def _revenue(value: float) -> sn.Anchor:
    return sn.Anchor("jppfs_cor:NetSales", value, "2025-04-01", "2026-03-31", None, "JPY")


def _members(r: sn.NoteRead, metric: str = "revenue") -> dict[str, float]:
    return {
        f.member_code.removeprefix("edinet:"): f.value
        for f in r.facts
        if f.metric_code == metric and not _adjustment(f)
    }


#: EduLab's shape: a 報告セグメント group header over the segments and their 計, and the 連結
#: column's label set with spaces and a footnote. Read before its normalisation, the 連結 column was
#: a member and revenue counted twice.
GROUPED = (
    "<p>3.報告セグメントごとの売上高に関する情報</p><table>"
    "<tr><td></td><td></td><td></td><td></td><td>(単位:千円)</td><td>(単位:千円)</td></tr>"
    "<tr><td></td><td colspan='3'>報告セグメント</td><td rowspan='2'>調整額 (注)1</td>"
    "<td rowspan='2'>連結 財務諸表 計上額 (注)2</td></tr>"
    "<tr><td></td><td>テスト等 ライセンス 事業</td><td>AI事業</td><td>計</td></tr>"
    "<tr><td>売上高</td><td></td><td></td><td></td><td></td><td></td></tr>"
    "<tr><td>顧客との契約から生じる収益</td><td>6</td><td>4</td><td>10</td><td>-</td><td>10</td></tr>"
    "<tr><td>外部顧客への 売上高</td><td>6</td><td>4</td><td>10</td><td>-</td><td>10</td></tr>"
    "<tr><td>セグメント利益</td><td>2</td><td>1</td><td>3</td><td>△1</td><td>2</td></tr>"
    "</table>"
)


def test_a_total_label_is_judged_after_its_spaces_and_footnote_go() -> None:
    r = _one(GROUPED, _revenue(10e3))
    assert _members(r) == {"テスト等ライセンス事業": 6e3, "AI事業": 4e3}


def test_a_member_is_named_by_its_deepest_header_and_its_group_s_total_is_no_member() -> None:
    """「報告セグメント」 heads the columns and is no part of a segment's name; its 計 is a
    total."""
    r = _one(GROUPED, _revenue(10e3))
    assert not [
        f for f in r.facts if "報告セグメント" in f.member_code or f.member_code.endswith("計")
    ]


def test_a_revenue_by_contract_row_is_not_the_revenue_line() -> None:
    """「顧客との契約から生じる収益」 sums to the same total as external revenue here and is a
    disaggregation, never the line: only 外部顧客への売上高 is read, and it is read by its label."""
    profit = sn.Anchor("jppfs_cor:OperatingIncome", 2e3, "2025-04-01", "2026-03-31", None, "JPY")
    r = _one(GROUPED, _revenue(10e3), profit)
    assert {f.reconciled_to for f in r.facts
            if f.metric_code == "revenue" and not _adjustment(f)} == {10e3}  # fmt: skip
    assert {f.metric_code for f in r.facts} == {"revenue", "operating_income"}


def test_a_name_that_repeats_under_another_group_keeps_its_group() -> None:
    """Asahi Diamond sets 「その他」 under アジア・オセアニア and again on its own. Merged, the
    regions no longer summed to the total and nothing was read."""
    html = (
        "<p>2 地域ごとの情報</p><table>"
        "<tr><td></td><td></td><td></td><td>(単位:百万円)</td><td>(単位:百万円)</td></tr>"
        "<tr><td rowspan='2'>日本</td><td colspan='2'>アジア・オセアニア</td>"
        "<td rowspan='2'>その他</td><td rowspan='2'>合計</td></tr>"
        "<tr><td>台湾</td><td>その他</td></tr>"
        "<tr><td>50</td><td>20</td><td>10</td><td>20</td><td>100</td></tr></table>"
    )
    r = _one(html, _revenue(100e6))
    assert _members(r) == {
        "日本": 50e6,
        "台湾": 20e6,
        "アジア・オセアニアその他": 10e6,
        "その他": 20e6,
    }


def test_a_metric_row_is_never_a_member_read_the_other_way() -> None:
    """Yellow Hat's segment table read with its rows as members put 外部顧客への売上高 forward as a
    member whose value equals the total. A labelled row is a line, never a member."""
    html = (
        "<p>報告セグメントごとの売上高</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>カー用品</td><td>不動産</td><td>合計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>90</td><td>10</td><td>100</td></tr>"
        "<tr><td>計</td><td>90</td><td>10</td><td>100</td></tr>"
        "<tr><td>セグメント利益</td><td>9</td><td>1</td><td>10</td></tr>"
        "<tr><td>セグメント資産</td><td>80</td><td>20</td><td>100</td></tr></table>"
    )
    r = _one(html, _revenue(100e6))
    assert _members(r) == {"カー用品": 90e6, "不動産": 10e6}
    assert not [f for f in r.facts if f.member_code.endswith(("売上高", "利益", "資産"))]


def test_a_skip_heading_wins_over_a_kind_on_the_same_line() -> None:
    """「報告セグメントごとののれんの償却額…」 names the segments and is a goodwill table."""
    html = (
        "<p>【報告セグメントごとののれんの償却額及び未償却残高に関する情報】</p>"
        "<p>(単位:百万円)</p><table><tr><td></td><td>A</td><td>B</td><td>合計</td></tr>"
        "<tr><td>当期償却額</td><td>6</td><td>4</td><td>10</td></tr></table>"
    )
    r = _one(html, _revenue(10e6))
    assert (r.skipped_kind, r.facts) == (1, [])


def test_a_footnote_or_a_sentence_is_no_heading() -> None:
    """Makita's footnote under its prior-year table says 「…の地域より構成されております。」:
    read as a heading, it filed the current year's segment table as geography."""
    html = (
        "<p>(2) 報告セグメントに関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>日本</td><td>欧州</td><td>連結</td></tr>"
        "<tr><td>外部収益</td><td>6</td><td>4</td><td>10</td></tr></table>"
        "<p>(注) 1.セグメント間の内部売上収益は市場実勢に基づいております。</p>"
        "<p>2.「その他」は主にオーストラリアの地域より構成されております。</p>"
        "<p>(単位:百万円)</p><table>"
        "<tr><td></td><td>日本</td><td>欧州</td><td>連結</td></tr>"
        "<tr><td>外部収益</td><td>7</td><td>4</td><td>11</td></tr></table>"
    )
    current = sn.Anchor("jppfs_cor:NetSales", 11e6, "2025-04-01", "2026-03-31", None, "JPY")
    prior = sn.Anchor("jppfs_cor:NetSales", 10e6, "2024-04-01", "2025-03-31", None, "JPY")
    r = _one(html, current, prior)
    assert {f.axis for f in r.facts} == {"edinet:報告セグメント"}
    assert {f.period_ending for f in r.facts} == {"2025-03-31", "2026-03-31"}


def test_a_cell_with_its_own_of_which_is_its_first_figure() -> None:
    """Makita: 「欧州 (うち:ドイツ)」 over 「390,110 (81,935)」 is the member 欧州 at 390,110."""
    assert sn.number("390,110 (81,935)") == 390110.0
    assert sn.member_name("欧州 (うち:ドイツ)") == "欧州"
    html = (
        "<p>(4) 地域に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>当連結会計年度</td></tr>"
        "<tr><td>日本</td><td>60</td></tr><tr><td>欧州 (うち:ドイツ)</td><td>40 (15)</td></tr>"
        "<tr><td>合計</td><td>100</td></tr></table>"
    )
    r = _one(html, _revenue(100e6))
    assert _members(r) == {"日本": 60e6, "欧州": 40e6}


def test_a_line_with_no_label_needs_its_members_to_sum() -> None:
    """With no label of its own, a line's only evidence is arithmetic. A total cell equal to the
    figure is any 計 in the table, so a line whose members do not sum is not read."""
    html = (
        "<p>2.地域ごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td>日本</td><td>米国</td><td>合計</td></tr>"
        "<tr><td>60</td><td>30</td><td>100</td></tr></table>"
    )
    assert _one(html, _revenue(100e6)).facts == []
    assert _members(_one(html, _revenue(90e6))) == {"日本": 60e6, "米国": 30e6}


def test_a_gain_on_sales_never_names_revenue() -> None:
    """`GainOnSalesOfNoncurrentAssetsEI` contains 「Sales」: a figure equal to it is not revenue."""
    html = (
        "<p>2.地域ごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td>日本</td><td>米国</td><td>合計</td></tr>"
        "<tr><td>60</td><td>5</td><td>65</td></tr></table>"
    )
    gain = sn.Anchor("jppfs_cor:GainOnSalesOfNoncurrentAssetsEI", 65e6, "2025-04-01",
                     "2026-03-31", None, "JPY")  # fmt: skip
    assert _one(html, gain).facts == []


# ── Guards no measured report needed, each with the input that needs it ──────────────────────
#
# On the 40-report gate (2026-11-27) these rules changed no result, because the arithmetic rules
# cover the shapes measured. Each test below is a CONSTRUCTED table on which the rule is the only
# thing standing between the input and a wrong read, so deleting it fails a test.


def test_a_column_labelled_by_a_metric_is_no_member() -> None:
    """A product table whose total column is headed 「売上高」 rather than 合計: counted as a
    member, the line sums to twice the total and nothing is read."""
    html = (
        "<p>1.製品及びサービスごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>製品A</td><td>製品B</td><td>売上高</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>60</td><td>40</td><td>100</td></tr></table>"
    )
    assert _members(_one(html, _revenue(100e6))) == {"製品A": 60e6, "製品B": 40e6}


def test_a_row_labelled_by_a_metric_is_no_member() -> None:
    """A regional table with the years as columns, closed by a row 「売上高」 restating the total:
    counted as a member, the year's line sums to twice the total and nothing is read."""
    html = (
        "<p>2.地域ごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>当連結会計年度</td></tr>"
        "<tr><td>日本</td><td>70</td></tr><tr><td>米国</td><td>30</td></tr>"
        "<tr><td>売上高</td><td>100</td></tr></table>"
    )
    assert _members(_one(html, _revenue(100e6))) == {"日本": 70e6, "米国": 30e6}


def test_a_goodwill_table_is_skipped_whatever_it_sums_to() -> None:
    """Under 「報告セグメントごとの…減損損失…」 the segments are named and the table
    is an impairment table; a total that happens to equal revenue must not make it a split. The
    skip wins in the code, not only by the rows' priorities: here the business heading is tried
    first."""
    html = (
        "<p>【報告セグメントごとの固定資産の減損損失に関する情報】</p><p>(単位:百万円)</p>"
        "<table><tr><td></td><td>A</td><td>B</td><td>合計</td></tr>"
        "<tr><td>減損損失</td><td>6</td><td>4</td><td>10</td></tr></table>"
    )
    business_first = sn.NoteVocabulary(
        headings=(sn.Heading("報告セグメント", "business"), sn.Heading("減損損失", "skip")),
        labels=VOCABULARY.labels,
        concepts=VOCABULARY.concepts,
    )
    r = sn.read_note(html, [_revenue(10e6)], business_first, axis_prefix="edinet:", axes=AXES)
    assert (r.skipped_kind, r.facts) == (1, [])


def test_a_hint_names_a_line_only_when_its_members_sum() -> None:
    """Under 「(2)有形固定資産」 an unlabelled line takes long-lived assets as its metric
    (no concept names it), but only when its members add up: a total cell equal to the figure
    is any 計."""
    html = (
        "<p>2.地域ごとの情報</p><p>(2)有形固定資産</p><p>(単位:百万円)</p><table>"
        "<tr><td>日本</td><td>米国</td><td>合計</td></tr>"
        "<tr><td>60</td><td>30</td><td>100</td></tr></table>"
    )
    ppe = sn.Anchor("jppfs_cor:PropertyPlantAndEquipment", 100e6, None, None, "2026-03-31", "JPY")
    assert _one(html, ppe).facts == []
    summed = sn.Anchor("jppfs_cor:PropertyPlantAndEquipment", 90e6, None, None, "2026-03-31", "JPY")
    assert _members(_one(html, summed), "long_lived_assets") == {"日本": 60e6, "米国": 30e6}


def test_an_of_which_group_over_countries_keeps_them_out_of_the_split() -> None:
    """「うち主要国」 heads 米国 and 中国 as a subset of 海外: the deepest header is a country, and
    only the group's role says it is not a member."""
    html = (
        "<p>2.地域ごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td rowspan='2'>日本</td><td rowspan='2'>海外</td><td colspan='2'>うち主要国</td>"
        "<td rowspan='2'>合計</td></tr><tr><td>米国</td><td>中国</td></tr>"
        "<tr><td>60</td><td>40</td><td>25</td><td>10</td><td>100</td></tr></table>"
    )
    assert _members(_one(html, _revenue(100e6))) == {"日本": 60e6, "海外": 40e6}


#: Tokio Marine's shape (FY2026): the segments, their 計, an adjustment and a 連結合計 column. Read
#: with 連結合計 as a member, its profit row summed to within 0.02% of an unrelated operating
#: cash-flow subtotal and was stored as the split (2026-11-27).
CONSOLIDATED_TOTAL = (
    "<p>報告セグメントごとの損益等に関する情報</p><table>"
    "<tr><td></td><td></td><td></td><td></td><td>(単位:百万円)</td><td>(単位:百万円)</td></tr>"
    "<tr><td></td><td>国内損害 保険事業</td><td>海外 保険事業</td><td>計</td><td>調整額</td>"
    "<td>連結合計</td></tr>"
    "<tr><td>売上高</td><td>600</td><td>400</td><td>1,000</td><td>△10</td><td>990</td></tr>"
    "</table>"
)


def test_a_consolidated_total_column_is_no_member() -> None:
    """The 連結合計 cell is the line's total and anchors it; read as a member, the line sums to
    nothing tagged and the segments are lost."""
    r = _one(CONSOLIDATED_TOTAL, _revenue(990e6))
    assert _members(r) == {"国内損害保険事業": 600e6, "海外保険事業": 400e6}


def test_a_sum_matches_a_tagged_figure_to_the_table_s_own_rounding_and_no_further() -> None:
    """Two members truncated to 百万円 miss the figure by at most a unit each; 0.05% of a large
    figure is far more than that, and a coincidence within it is not a match."""
    html = (
        "<p>報告セグメント</p><p>(単位：百万円)</p>"
        "<table><tr><td></td><td>A</td><td>B</td></tr>"
        "<tr><td>売上高</td><td>600,000</td><td>400,000</td></tr></table>"
    )
    truncated = _one(html, _revenue(1_000_002e6))
    assert _members(truncated) == {"A": 600_000e6, "B": 400_000e6}
    near = _one(html, _revenue(1_000_400e6))
    assert (near.facts, near.no_anchor) == ([], 1)


# ── Rules the parity and the first production read taught (2026-11-29) ─────────────────────────


def test_a_total_named_with_several_footnotes_is_still_the_total() -> None:
    """Toyo Suisan heads its total 「連結財務諸表 計上額 (注)3,4」. Stripping only `(注)3` left
    「…計上額,4」, which matched no total, so the column was stored as a split of its own."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>国内即席麺事業</td><td>低温食品事業</td><td>調整額 (注)2</td>"
        "<td>連結財務諸表 計上額 (注)3,4</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>600</td><td>400</td><td>-</td><td>1,000</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert _members(r) == {"国内即席麺事業": 600e6, "低温食品事業": 400e6}


@pytest.mark.parametrize("total", ["合計額", "報告セグメント合計"])
def test_a_total_column_spelled_another_way_is_no_member(total: str) -> None:
    """Nippon Beet heads its consolidated column 「合計額」 and Coca-Cola Bottlers Japan its
    segments' sum 「報告セグメント合計」; read as members, each was a split of its own."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        f"<tr><td></td><td>飲料事業</td><td>ヘルスケア事業</td><td>{total}</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>900</td><td>100</td><td>1,000</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert _members(r) == {"飲料事業": 900e6, "ヘルスケア事業": 100e6}


#: Honda's shape (FY2025, IFRS): its segments under 「事業の種類別セグメント情報」, its products
#: under 「製品およびサービスに関する情報」 (written in hiragana), then revenue by the customer's
#: region and again by its subsidiaries' region, each reconciling.
HONDA = (
    "<p>(1) 事業の種類別セグメント情報</p><p>(単位:百万円)</p><table>"
    "<tr><td></td><td>二輪事業</td><td>四輪事業</td><td>計</td><td>消去又は全社</td><td>連結</td></tr>"
    "<tr><td>売上収益</td><td></td><td></td><td></td><td></td><td></td></tr>"
    "<tr><td>(1) 外部顧客</td><td>300</td><td>700</td><td>1,000</td><td>-</td><td>1,000</td></tr>"
    "<tr><td>(2) セグメント間</td><td>-</td><td>20</td><td>20</td><td>△20</td><td>-</td></tr>"
    "</table>"
    "<p>(2) 製品およびサービスに関する情報</p><p>(単位:百万円)</p><table>"
    "<tr><td></td><td>当連結会計年度</td></tr>"
    "<tr><td>二輪車、関連部品</td><td>300</td></tr>"
    "<tr><td>四輪車、関連部品</td><td>650</td></tr>"
    "<tr><td>その他</td><td>50</td></tr>"
    "<tr><td>合計</td><td>1,000</td></tr>"
    "</table>"
    "<p>(3) 地域に関する情報</p><p>(単位:百万円)</p><table>"
    "<tr><td></td><td>日本</td><td>米国</td><td>その他</td><td>計</td></tr>"
    "<tr><td>売上収益</td><td>200</td><td>500</td><td>300</td><td>1,000</td></tr>"
    "</table>"
    "<p>所在地別の情報</p><p>(単位:百万円)</p><table>"
    "<tr><td></td><td>日本</td><td>北米</td><td>アジア</td><td>計</td></tr>"
    "<tr><td>売上収益</td><td>200</td><td>550</td><td>250</td><td>1,000</td></tr>"
    "</table>"
)


@pytest.mark.parametrize(
    ("between", "total"),
    [
        (["-", "20"], ["300", "725"]),  # 計 off by more than a unit: not the two lines added
        (["5", "20"], ["300", "720"]),  # 計 missing one segment's intersegment sales
    ],
)
def test_a_total_row_is_the_revenue_with_intersegment_sales_only_when_it_adds_up(
    between: list[str], total: list[str]
) -> None:
    html = (
        "<p>報告セグメントの概要</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>二輪事業</td><td>四輪事業</td><td>計</td><td>消去又は全社</td><td>連結</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>300</td><td>700</td><td>1,000</td><td>-</td>"
        "<td>1,000</td></tr>"
        f"<tr><td>セグメント間の内部売上高</td><td>{between[0]}</td><td>{between[1]}</td><td>25</td>"
        "<td>△25</td><td>-</td></tr>"
        f"<tr><td>計</td><td>{total[0]}</td><td>{total[1]}</td><td>1,021</td><td>△25</td>"
        "<td>1,000</td></tr></table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert _members(r) == {"二輪事業": 300e6, "四輪事業": 700e6}
    assert not [f for f in r.facts if f.metric_code == "revenue_including_intersegment"]


def test_a_second_revenue_line_goes_where_its_table_s_revenue_goes() -> None:
    """Seven & i follows its business segments with its segments by location, both read on the
    business axis. The first table to state a split keeps it, so the location table's revenue was
    dropped; its 計 line, kept as revenue including intersegment sales and never placed, passed on
    its own key and set 日本, 北米 and 消去 beside the business lines (the gate, 2026-12-13)."""
    lines = (
        "<tr><td>外部顧客への売上高</td><td>{0}</td><td>{1}</td><td>1,000</td><td>-</td>"
        "<td>1,000</td></tr>"
        "<tr><td>セグメント間の内部売上高</td><td>{2}</td><td>{3}</td><td>25</td><td>△25</td>"
        "<td>-</td></tr>"
        "<tr><td>計</td><td>{4}</td><td>{5}</td><td>1,025</td><td>△25</td><td>1,000</td></tr>"
    )
    html = (
        "<p>報告セグメントの概要</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>二輪事業</td><td>四輪事業</td><td>計</td><td>消去又は全社</td><td>連結</td></tr>"
        + lines.format("300", "700", "5", "20", "305", "720")
        + "</table><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>日本</td><td>北米</td><td>計</td><td>消去</td><td>連結</td></tr>"
        + lines.format("400", "600", "15", "10", "415", "610")
        + "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert _members(r) == {"二輪事業": 300e6, "四輪事業": 700e6}
    assert _members(r, "revenue_including_intersegment") == {"二輪事業": 305e6, "四輪事業": 720e6}


def test_a_line_labelled_revenue_is_served_before_a_product_row_equal_to_a_tag() -> None:
    """E04329 disaggregates revenue by product within each segment, and its アグリ事業 row, in one
    segment alone, equals a filer extension whose name holds `Revenue`. Both it and 外部顧客への
    売上高 reconcile, and the first line won: three segments were served at zero (2026-12-13)."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>物流事業</td><td>海運事業</td><td>その他事業</td><td>計</td>"
        "<td>調整額</td><td>連結財務諸表計上額</td></tr>"
        "<tr><td>港湾運送事業</td><td>600</td><td>-</td><td>-</td><td>600</td><td>-</td>"
        "<td>600</td></tr>"
        "<tr><td>セメント船</td><td>-</td><td>370</td><td>-</td><td>370</td><td>-</td>"
        "<td>370</td></tr>"
        "<tr><td>アグリ事業</td><td>-</td><td>-</td><td>30</td><td>30</td><td>-</td>"
        "<td>30</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>600</td><td>370</td><td>30</td><td>1,000</td>"
        "<td>-</td><td>1,000</td></tr>"
        "<tr><td>セグメント間の内部売上高</td><td>5</td><td>-</td><td>1</td><td>6</td>"
        "<td>△6</td><td>-</td></tr>"
        "<tr><td>計</td><td>605</td><td>370</td><td>31</td><td>1,006</td><td>△6</td>"
        "<td>1,000</td></tr></table>"
    )
    product = sn.Anchor(
        "jpcrp030000-asr_E04329-000:RevenueFromOtherBusinessOperatingRevenue",
        30e6, "2025-04-01", "2026-03-31", None, "JPY",
    )  # fmt: skip
    r = _one(html, _revenue(1_000e6), product)
    assert _members(r) == {"物流事業": 600e6, "海運事業": 370e6, "その他事業": 30e6}
    assert _members(r, "revenue_including_intersegment") == {
        "物流事業": 605e6, "海運事業": 370e6, "その他事業": 31e6,
    }  # fmt: skip


def test_a_line_on_its_metric_s_own_tag_is_served_before_a_labelled_line_on_another() -> None:
    """E02643 (IFRS) states 外部顧客からの収益 (¥739 bn, tagged `RevenueIFRS`) above
    売上高 (¥923 bn, tagged `TotalTradingTransactionsIFRS`, its gross trading volume). The label
    rule reads only the second as revenue; the tag says which one is."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>ホームライフ事業</td><td>電力事業</td><td>計</td><td>調整額</td>"
        "<td>連結財務諸表計上額</td></tr>"
        "<tr><td>外部顧客からの収益</td><td>300</td><td>439</td><td>739</td><td>-</td>"
        "<td>739</td></tr>"
        "<tr><td>売上高</td><td>400</td><td>523</td><td>923</td><td>-</td><td>923</td></tr>"
        "</table>"
    )
    revenue = sn.Anchor(
        "jpcrp_cor:RevenueIFRSSummaryOfBusinessResults", 739e6,
        "2025-04-01", "2026-03-31", None, "JPY",
    )  # fmt: skip
    volume = sn.Anchor(
        "jpigp_cor:TotalTradingTransactionsIFRS", 923e6, "2025-04-01", "2026-03-31", None, "JPY"
    )
    r = _one(html, revenue, volume)
    assert _members(r) == {"ホームライフ事業": 300e6, "電力事業": 439e6}


def test_a_segment_table_under_honda_s_headings_has_its_kind() -> None:
    """Neither heading names 報告セグメント or 製品及びサービス, so both tables went unread: Honda's
    business lines and products, which its 20-F states to the billion, were never stored."""
    r = _one(HONDA, _revenue(1_000e6))
    by_axis = {
        axis: {f.member_code.removeprefix("edinet:"): f.value for f in r.facts
               if f.axis == axis and f.metric_code == "revenue" and not _adjustment(f)}
        for axis in AXES.values()
    }  # fmt: skip
    assert by_axis["edinet:報告セグメント"] == {"二輪事業": 300e6, "四輪事業": 700e6}
    assert by_axis["edinet:製品及びサービス"] == {
        "二輪車、関連部品": 300e6, "四輪車、関連部品": 650e6, "その他": 50e6,
    }  # fmt: skip


def test_the_first_table_to_state_a_split_keeps_it() -> None:
    """Both of Honda's region tables reconcile. Stored on one axis they were one split summing to
    twice the company; the first, by the customer's region, keeps the year."""
    r = _one(HONDA, _revenue(1_000e6))
    regions = {f.member_code.removeprefix("edinet:"): f.value for f in r.facts
               if f.axis == AXES["geography"] and f.metric_code == "revenue"}  # fmt: skip
    assert regions == {"日本": 200e6, "米国": 500e6, "その他": 300e6}


def test_a_column_named_by_a_fiscal_year_is_no_member() -> None:
    """Zenrin's reconciliation table pairs a 前連結会計年度 and a 当連結会計年度 column under each
    heading. Read as members, its two years of その他 summed to the tagged capital expenditure. The
    table takes its kind from the heading above the note's earlier tables."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td>その他の項目</td><td>報告セグメント計</td><td>報告セグメント計</td><td>その他</td>"
        "<td>その他</td><td>連結財務諸表計上額</td><td>連結財務諸表計上額</td></tr>"
        "<tr><td></td><td>前連結 会計年度</td><td>当連結 会計年度</td><td>前連結 会計年度</td>"
        "<td>当連結 会計年度</td><td>前連結 会計年度</td><td>当連結 会計年度</td></tr>"
        "<tr><td>売上高</td><td>900</td><td>950</td><td>30</td><td>70</td><td>930</td><td>1,020</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(100e6))
    assert r.facts == []


def test_a_figure_of_zero_anchors_nothing() -> None:
    """E04768's FY2019 report states a line of zeros before its real region table, and a revenue
    concept it tags 0 anchored it. The split of zeros then kept the year from the real one. (A
    line of dashes alone is a header row and never reaches an anchor.)"""
    html = (
        "<p>地域ごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>国内</td><td>海外</td><td>合計</td></tr>"
        "<tr><td>売上高</td><td>0</td><td>0</td><td>0</td></tr>"
        "</table>"
        "<p>(単位:百万円)</p><table>"
        "<tr><td></td><td>国内</td><td>海外</td><td>合計</td></tr>"
        "<tr><td>売上高</td><td>130,236</td><td>15,600</td><td>145,836</td></tr>"
        "</table>"
    )
    zero = sn.Anchor("jppfs_cor:NetSalesOfCompletedConstructionContracts", 0.0, "2025-04-01",
                     "2026-03-31", None, "JPY")  # fmt: skip
    r = _one(html, zero, _revenue(145_836e6))
    assert _members(r) == {"国内": 130_236e6, "海外": 15_600e6}


def test_a_line_whose_members_are_all_nil_states_no_split() -> None:
    """Foster Electric's table states depreciation twice: in the bridge to operating profit, in the
    consolidated column alone (△4,398, matching the filer's own negative tag), and with its
    segments under その他の項目. Read first, the bridge line gave every segment a depreciation of
    zero."""
    html = (
        "<p>報告セグメントごとの売上収益、利益又は損失、資産その他の項目の金額に関する情報</p>"
        "<p>(単位:百万円)</p><table>"
        "<tr><td></td><td>部品・材料</td><td>音響機器関連</td><td>その他</td><td>合計</td>"
        "<td>調整額</td><td>連結財務諸表計上額</td></tr>"
        "<tr><td>外部顧客からの売上収益</td><td>11,781</td><td>78,270</td><td>1,500</td>"
        "<td>91,551</td><td>-</td><td>91,551</td></tr>"
        "<tr><td>減価償却費及び償却費</td><td>-</td><td>-</td><td>-</td><td>-</td><td>-</td>"
        "<td>△4,398</td></tr>"
        "<tr><td>減価償却費及び償却費</td><td>1,145</td><td>3,182</td><td>60</td><td>4,387</td>"
        "<td>11</td><td>4,398</td></tr>"
        "</table>"
    )
    period = ("2025-04-01", "2026-03-31", None, "JPY")
    r = _one(
        html,
        _revenue(91_551e6),
        sn.Anchor("jppfs_cor:DepreciationAndAmortizationIFRS", -4_398e6, *period),
        sn.Anchor("jppfs_cor:DepreciationAndAmortizationOpeIFRS", 4_398e6, *period),
    )
    assert _members(r, "depreciation") == {
        "部品・材料": 1_145e6,
        "音響機器関連": 3_182e6,
        "その他": 60e6,
    }


# ── Version 4 (2026-11-29): a geography table names a place ─────────────────────────────────────


def test_a_geography_table_with_no_place_is_no_geography_table() -> None:
    """Nissan's business table follows its region table under no heading of its own, so it took the
    geography kind and its 自動車事業 and 販売金融事業 were served as regions."""
    html = (
        "<p>地域ごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>日本</td><td>北米</td><td>その他</td><td>合計</td></tr>"
        "<tr><td>売上高</td><td>300</td><td>500</td><td>200</td><td>1,000</td></tr>"
        "</table>"
        "<p>(単位:百万円)</p><table>"
        "<tr><td></td><td>自動車事業</td><td>販売金融事業</td><td>合計</td></tr>"
        "<tr><td>売上高</td><td>900</td><td>100</td><td>1,000</td></tr>"
        "</table>"
    )
    period = ("2024-04-01", "2025-03-31", None, "JPY")
    r = _one(html, _revenue(1_000e6), sn.Anchor("jppfs_cor:NetSales", 1_000e6, *period))
    geography = {f.member_code.removeprefix("edinet:") for f in r.facts
                 if f.axis == AXES["geography"]}  # fmt: skip
    assert geography == {"日本", "北米", "その他"}
    assert r.no_kind == 1


def test_a_table_of_regions_under_a_business_heading_stays_business() -> None:
    """A company whose reportable segments are regions files them as 報告セグメント; the place
    vocabulary refuses a geography table with no place and never moves a business one."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>日本</td><td>北米</td><td>欧州</td><td>合計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>500</td><td>300</td><td>200</td><td>1,000</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert {f.axis for f in r.facts} == {AXES["business"]}


def test_a_share_column_is_no_member() -> None:
    """Nagase heads a column 「構成比率(%)」 beside its segments; read as a member, it was one."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>生活関連</td><td>加工材料</td><td>合計</td><td>構成比率(%)</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>600</td><td>400</td><td>1,000</td><td>100</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert _members(r) == {"生活関連": 600e6, "加工材料": 400e6}


# ── The filing's own segment totals (EDINET, 2026-11-29) ─────────────────────────────────────


BANK = (
    "<p>報告セグメントごとの利益又は損失の金額に関する情報</p><p>(単位:百万円)</p><table>"
    "<tr><td></td><td>個人部門</td><td>法人部門</td><td>市場部門</td><td>計</td></tr>"
    "<tr><td>業務粗利益</td><td>410,576</td><td>485,453</td><td>-79,402</td><td>816,627</td></tr>"
    "<tr><td>セグメント利益</td><td>110,000</td><td>180,000</td><td>-90,000</td><td>205,000</td></tr>"
    "</table>"
)


def _total(concept: str, value: float) -> sn.Anchor:
    return sn.Anchor(concept, value, "2025-04-01", "2026-03-31", None, "JPY")


def test_a_fallback_places_only_a_table_the_consolidated_anchors_place_nothing_for() -> None:
    """A fallback anchor is the filing's segment total. It places a split the consolidated facts
    cannot (a bank's total income), and profit learns the split from total income."""
    # The profit total (205,000) is tagged and its members (200,000) do not add up to it.
    fallback = [
        _total("x:GrossOperatingProfit", 816_627e6),
        _total("x:SegmentProfit", 205_000e6),
    ]
    r = sn.read_note(BANK, [], VOCABULARY, axis_prefix="edinet:", axes=AXES, fallback=fallback)
    assert _members(r, "total_income") == {"個人部門": 410_576e6, "法人部門": 485_453e6,
                                           "市場部門": -79_402e6}  # fmt: skip
    profit = [f for f in r.facts if f.metric_code == "operating_income"]
    assert profit and all(f.partition_id == 1 and f.reconciled_to is None for f in profit)
    alone = sn.read_note(BANK, [], VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert not [f for f in alone.facts if f.partition_id]


def test_a_fallback_never_replaces_a_split_the_consolidated_anchors_place() -> None:
    """Where a consolidated fact already places the split, the segment total is never consulted,
    even when another line adds up to it: a table read today reads the same."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>A事業</td><td>B事業</td><td>計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>60</td><td>40</td><td>100</td></tr>"
        "<tr><td>セグメント間の内部売上高</td><td>5</td><td>5</td><td>10</td></tr>"
        "<tr><td>計</td><td>65</td><td>45</td><td>110</td></tr>"
        "</table>"
    )
    fallback = [_total("jpcrp_cor:RevenuesFromExternalCustomers", 110e6)]
    r = sn.read_note(html, [_revenue(100e6)], VOCABULARY, axis_prefix="edinet:", axes=AXES,
                     fallback=fallback)  # fmt: skip
    assert _members(r) == {"A事業": 60e6, "B事業": 40e6}
    assert {f.reconciled_to for f in r.facts if f.metric_code == "revenue"} == {100e6}


def test_revenue_keeps_precedence_over_total_income_when_a_table_states_both() -> None:
    """A split is learned from revenue first: a table stating both lines places profit by revenue's
    partition. Here the two disagree on which members reconcile."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>A事業</td><td>B事業</td><td>C事業</td><td>計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>60</td><td>40</td><td>7</td><td>100</td></tr>"
        "<tr><td>業務粗利益</td><td>30</td><td>20</td><td>10</td><td>60</td></tr>"
        "<tr><td>セグメント利益</td><td>3</td><td>2</td><td>1</td><td>7</td></tr>"
        "</table>"
    )
    # Profit's total (7) is tagged and its members (6) add up to nothing, so it inherits a split:
    # revenue's places C at 0, total income's at 1.
    anchors = [_revenue(100e6), _total("x:GrossOperatingProfit", 60e6),
               _total("jppfs_cor:OperatingIncome", 7e6)]  # fmt: skip
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    revenue = {f.member_code: f.partition_id for f in r.facts if f.metric_code == "revenue"}
    profit = {f.member_code: f.partition_id for f in r.facts if f.metric_code == "operating_income"}
    assert revenue == {"edinet:A事業": 1, "edinet:B事業": 1, "edinet:C事業": 0}
    assert profit == revenue


def test_the_fallback_reading_keeps_the_consolidated_anchors() -> None:
    """Revenue adds up only to the segment total; profit adds up only to a consolidated figure. The
    retry reads with both sets, so profit keeps its consolidated match rather than vanishing."""
    html = (
        "<p>報告セグメントごとの売上高及び利益に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>A事業</td><td>B事業</td><td>計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>60</td><td>40</td><td>100</td></tr>"
        "<tr><td>セグメント利益</td><td>8</td><td>4</td><td>12</td></tr>"
        "</table>"
    )
    consolidated = [_total("jppfs_cor:OperatingIncome", 12e6)]
    fallback = [_total("jpcrp_cor:RevenuesFromExternalCustomers", 100e6)]
    r = sn.read_note(html, consolidated, VOCABULARY, axis_prefix="edinet:", axes=AXES,
                     fallback=fallback)  # fmt: skip
    assert _members(r) == {"A事業": 60e6, "B事業": 40e6}
    profit = [f for f in r.facts if f.metric_code == "operating_income"]
    assert profit and {f.reconciled_to for f in profit} == {12e6}


# ── 2026-12-12: the header names the segments; spans print blank ───────────────────────────────


#: Japan Tobacco's FY2025 shape (S100XSSA): its clusters are defined above the table, one of them
#: 「Western Europe:西欧地域」, a short line that reads as a geography heading; the table under it
#: is headed 報告セグメント.
CLUSTERS = (
    "<p>報告セグメントごとの売上収益及び利益に関する情報</p><p>(単位:百万円)</p><table>"
    "<tr><td></td><td colspan='3'>報告セグメント</td></tr>"
    "<tr><td></td><td>たばこ</td><td>加工食品</td><td>計</td></tr>"
    "<tr><td>外部収益</td><td>900</td><td>100</td><td>1,000</td></tr>"
    "</table>"
    "<p>Asia:日本を含むアジア全域</p><p>Western Europe:西欧地域</p>"
    "<p>(単位:百万円)</p><table>"
    "<tr><td></td><td colspan='3'>報告セグメント</td></tr>"
    "<tr><td></td><td>たばこ</td><td>加工食品</td><td>計</td></tr>"
    "<tr><td>外部収益</td><td>1,100</td><td>100</td><td>1,200</td></tr>"
    "</table>"
)


def _prior_revenue(value: float) -> sn.Anchor:
    return sn.Anchor("jppfs_cor:NetSales", value, "2024-04-01", "2025-03-31", None, "JPY")


def test_a_table_headed_by_its_reportable_segments_is_business() -> None:
    r = _one(CLUSTERS, _prior_revenue(1_000e6), _revenue(1_200e6))
    current = {f.member_code.removeprefix("edinet:"): (f.value, f.partition_id)
               for f in r.facts if f.period_ending == "2026-03-31"}  # fmt: skip
    assert current == {"たばこ": (1_100e6, 1), "加工食品": (100e6, 1)}
    assert {f.axis for f in r.facts} == {AXES["business"]}
    assert r.no_kind == 0


def test_a_header_cell_holding_the_segments_word_is_not_the_segments_header() -> None:
    """「報告セグメント計」 is the segments' total, which a region table may carry too: only a cell
    that is, whole, a business heading names the segments."""
    html = (
        "<p>地域ごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>製品A</td><td>製品B</td><td>報告セグメント計</td></tr>"
        "<tr><td>売上高</td><td>600</td><td>400</td><td>1,000</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert (r.no_kind, r.facts) == (1, [])


def test_only_a_business_heading_in_the_header_names_the_segments() -> None:
    """A region table often names its corner cell 「地域」, a geography heading: it stays
    geography."""
    html = (
        "<p>地域ごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td>地域</td><td>日本</td><td>北米</td><td>合計</td></tr>"
        "<tr><td>売上高</td><td>600</td><td>400</td><td>1,000</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert {f.axis for f in r.facts} == {AXES["geography"]}


def test_a_product_table_set_under_its_segments_stays_a_product_table() -> None:
    """E35967's shape: 「製品及びサービスごとの情報」 over a 報告セグメント group header, HRM事業
    over クラウド and オンプレミス. Its product split is the point of the table."""
    html = (
        "<p>1 製品及びサービスごとの情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td colspan='4'>報告セグメント</td><td rowspan='3'>合計</td></tr>"
        "<tr><td></td><td colspan='3'>HRM事業</td><td rowspan='2'>不動産賃貸事業</td></tr>"
        "<tr><td></td><td>クラウド</td><td>オンプレミス</td><td>計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>600</td><td>300</td><td>900</td><td>100</td>"
        "<td>1,000</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert {f.axis for f in r.facts} == {AXES["product"]}
    assert {f.member_code.removeprefix("edinet:") for f in r.facts if f.partition_id} >= {
        "クラウド",
        "オンプレミス",
    }


def test_a_skip_carried_from_the_table_before_still_wins_over_the_segments_header() -> None:
    """A goodwill table by segment is headed by the segments, and its prior-year twin follows it
    under no heading of its own: both stay skipped, whatever they sum to."""
    html = (
        "<p>報告セグメントごとののれんの償却額及び未償却残高に関する情報</p><p>(単位:百万円)</p>"
        "<table><tr><td></td><td colspan='3'>報告セグメント</td></tr>"
        "<tr><td></td><td>A</td><td>B</td><td>計</td></tr>"
        "<tr><td>当期末残高</td><td>6</td><td>4</td><td>10</td></tr></table>"
        "<p>(単位:百万円)</p>"
        "<table><tr><td></td><td colspan='3'>報告セグメント</td></tr>"
        "<tr><td></td><td>A</td><td>B</td><td>計</td></tr>"
        "<tr><td>当期末残高</td><td>6</td><td>4</td><td>10</td></tr></table>"
    )
    r = _one(html, _revenue(10e6))
    assert (r.skipped_kind, r.facts) == (2, [])


def test_a_line_longer_than_a_heading_is_prose_where_the_header_names_no_segments() -> None:
    """Musashino's shape without its 報告セグメント header: a 70-character list of businesses
    holding 地域 comes between two business tables. Read as a heading, it made the second table
    geography, refused for naming no place. The list opens with no 「…は、」 here, which would
    make it a sentence by itself: the length is the only thing the control half may vary."""
    prose = (
        "当行グループ:銀行業務を中心に、リース業務、信用保証業務、地域商社業務、"
        + "ベンチャー投資業務等" * 4
    )
    assert len(prose) > 60 and "。" not in prose
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>銀行業</td><td>リース業</td><td>合計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>600</td><td>400</td><td>1,000</td></tr>"
        f"</table><p>{prose}</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>銀行業</td><td>リース業</td><td>合計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>700</td><td>500</td><td>1,200</td></tr>"
        "</table>"
    )
    anchors = (_prior_revenue(1_000e6), _revenue(1_200e6))
    assert {f.axis for f in _one(html, *anchors).facts} == {AXES["business"]}
    unbounded = replace(VOCABULARY, max_heading=0)
    r = sn.read_note(html, list(anchors), unbounded, axis_prefix="edinet:", axes=AXES)
    assert r.no_kind == 1


def test_a_cell_a_span_repeats_is_printed_blank() -> None:
    """The grid repeats a spanned cell so a value sits under its header; the table kept as printed
    shows it once, as the page does."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td rowspan='2'>区分</td><td colspan='3'>報告セグメント</td></tr>"
        "<tr><td>A</td><td>B</td><td>計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>6</td><td>4</td><td>10</td></tr>"
        "</table>"
    )
    r = _one(html, _revenue(10e6))
    assert r.printed[0].rows[:2] == [["区分", "報告セグメント", "", ""], ["", "A", "B", "計"]]
    assert _members(r) == {"A": 6e6, "B": 4e6}


def test_a_line_s_printed_total_names_its_figure_before_the_members_sum() -> None:
    """Kansai Paint's FY2018 depreciation: members rounded to 9,999 beside a printed total of
    10,000, the figure tagged for that year, and an unrelated fact of the next year of 9,999."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>日本</td><td>インド</td><td>合計</td></tr>"
        "<tr><td>減価償却費</td><td>6,000</td><td>3,999</td><td>10,000</td></tr>"
        "</table>"
    )
    next_year = ("2025-04-01", "2026-03-31", None, "JPY")
    this_year = ("2024-04-01", "2025-03-31", None, "JPY")
    taxes = sn.Anchor("jppfs_cor:IncomeTaxesCurrent", 9_999e6, *next_year)
    depreciation = sn.Anchor("jpcrp_cor:DepreciationSegmentInformation", 10_000e6, *this_year)
    r = _one(html, taxes, depreciation)
    assert {(f.metric_code, f.period_ending) for f in r.facts} == {("depreciation", "2025-03-31")}
    # A span repeats a name with the same figure: one member, and still one period.
    spanned = html.replace("<td>日本</td>", "<td colspan='2'>日本</td>").replace(
        "<td>6,000</td>", "<td colspan='2'>6,000</td>"
    )
    r = _one(spanned, taxes, depreciation)
    assert {(f.metric_code, f.period_ending) for f in r.facts} == {("depreciation", "2025-03-31")}


def _periods(r: sn.NoteRead, metric: str) -> set[tuple[str, str, str]]:
    return {(f.period_type, f.period_start, f.period_ending) for f in r.facts
            if f.metric_code == metric}  # fmt: skip


#: E00130's shape: the year's revenue carries its own tag; depreciation, capex and assets match
#: only facts of other periods that happen to equal them (rents, raw materials, non-operating
#: expenses).
COINCIDENCES = (
    "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
    "<tr><td></td><td>建設事業</td><td>砕石事業</td><td>計</td></tr>"
    "<tr><td>外部顧客への売上高</td><td>600</td><td>400</td><td>1,000</td></tr>"
    "<tr><td>減価償却費</td><td>25</td><td>66</td><td>91</td></tr>"
    "<tr><td>有形固定資産及び無形固定資産の増加額</td><td>2</td><td>68</td><td>70</td></tr>"
    "<tr><td>セグメント資産</td><td>500</td><td>300</td><td>800</td></tr>"
    "</table>"
)
LAST_YEAR = ("2024-04-01", "2025-03-31", None, "JPY")
RENTS = sn.Anchor("jppfs_cor:RentsSGA", 91e6, *LAST_YEAR)
OTHER_EXPENSES = sn.Anchor("jppfs_cor:NonOperatingExpenses", 70e6, *LAST_YEAR)
SUPPLIES = sn.Anchor("jppfs_cor:RawMaterialsAndSupplies", 70e6, None, None, "2026-03-31", "JPY")
DEPOSITS = sn.Anchor("jppfs_cor:LeaseAndGuaranteeDeposits", 800e6, None, None, "2025-03-31", "JPY")


def test_a_line_matching_only_coincidences_takes_its_table_s_period() -> None:
    """Any untagged fact of a filing is an anchor, so a line with no tag of its own adds up to
    whatever happens to equal it. E00130's FY2023 capex was dated FY2022 by its non-operating
    expenses, and its FY2022 depreciation FY2023 by its rents (the gate, 2026-12-12). The table's
    revenue names its year; the coincidences keep their value and take that year."""
    r = _one(COINCIDENCES, _revenue(1_000e6), RENTS, OTHER_EXPENSES, SUPPLIES, DEPOSITS)
    year = {("annual", "2025-04-01", "2026-03-31")}
    assert _periods(r, "depreciation") == year
    assert _periods(r, "capital_expenditure") == year
    assert _periods(r, "total_assets") == {("instant", "2026-03-31", "2026-03-31")}
    assert _members(r, "capital_expenditure") == {"建設事業": 2e6, "砕石事業": 68e6}


def test_a_line_s_own_figure_is_its_anchor_before_a_nearer_coincidence() -> None:
    """Revenue sums to ¥1,000 m beside its own tag of ¥1,000.4 m (the table rounds) and an untagged
    figure of the same year of exactly ¥1,000 m: the split reconciles to its own figure."""
    near = sn.Anchor("jppfs_cor:CostOfSales", 1_000e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = _one(COINCIDENCES, near, _revenue(1_000.4e6))
    assert {f.reconciled_to for f in r.facts if f.metric_code == "revenue"} == {1_000.4e6}


def test_a_table_with_no_figure_of_its_own_names_no_period() -> None:
    """With no line matched by its own tag, a coincidence is all there is: a flow takes the
    figure over a period, as before."""
    r = _one(COINCIDENCES, RENTS, SUPPLIES, OTHER_EXPENSES)
    assert _periods(r, "capital_expenditure") == {("annual", "2024-04-01", "2025-03-31")}
    # The revenue line matched nothing: kept, unplaced, dated by the lines that did match.
    assert {f.partition_id for f in r.facts if f.metric_code == "revenue"} == {0}


# ── 2026-12-12: an adjustment column is a figure, kept beside the split ────────────────────────


def test_an_adjustment_column_is_kept_as_a_figure_beside_the_split() -> None:
    """Japan Tobacco's 消去 of its intersegment revenue (the user, 2026-12-12): kept at partition 0,
    reconciled to nothing, never a member of the split it sits beside."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>たばこ</td><td>加工食品</td><td>消去</td><td>連結</td></tr>"
        "<tr><td>外部収益</td><td>900</td><td>100</td><td>-</td><td>1,000</td></tr>"
        "<tr><td>収益合計</td><td>903</td><td>101</td><td>△4</td><td>1,000</td></tr>"
        "<tr><td>営業利益</td><td>300</td><td>20</td><td>△30</td><td>290</td></tr>"
        "</table>"
    )
    profit = sn.Anchor("jppfs_cor:OperatingIncome", 290e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = _one(html, _revenue(1_000e6), profit)
    kept = {(f.metric_code, f.value, f.partition_id, f.reconciled_to) for f in r.facts
            if f.member_code == "edinet:消去"}  # fmt: skip
    assert kept == {("revenue", 0.0, 0, None), ("operating_income", -30e6, 0, None)}
    assert split(r, AXES["business"], "revenue", "2026-03-31") == {
        "たばこ": (900e6, 1),
        "加工食品": (100e6, 1),
    }


def test_an_adjustment_row_is_kept_as_a_figure_when_the_members_are_rows() -> None:
    """Segments as rows, a metric per column: the 調整額 row is kept as a figure, unplaced."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        "<tr><td></td><td>外部顧客への売上高</td><td>セグメント利益</td></tr>"
        "<tr><td>日本</td><td>600</td><td>60</td></tr>"
        "<tr><td>北米</td><td>400</td><td>50</td></tr>"
        "<tr><td>調整額</td><td>-</td><td>△20</td></tr>"
        "<tr><td>連結</td><td>1,000</td><td>90</td></tr>"
        "</table>"
    )
    profit = sn.Anchor("jppfs_cor:OperatingIncome", 90e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = _one(html, _revenue(1_000e6), profit)
    kept = {(f.metric_code, f.value, f.partition_id) for f in r.facts
            if f.member_code == "edinet:調整額"}  # fmt: skip
    assert ("operating_income", -20e6, 0) in kept


#: A table whose revenue matches its tag and whose depreciation and assets match none.
UNMATCHED = (
    "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
    "<tr><td></td><td>日本</td><td>北米</td><td>合計</td></tr>"
    "<tr><td>外部顧客への売上高</td><td>600</td><td>400</td><td>1,000</td></tr>"
    "<tr><td>減価償却費</td><td>30</td><td>20</td><td>50</td></tr>"
    "<tr><td>セグメント資産</td><td>900</td><td>800</td><td>1,700</td></tr>"
    "</table>"
)


def test_a_known_line_matching_no_tag_is_kept_dated_by_its_table() -> None:
    """The user, 2026-12-12: a row whose metric the reader knows is a figure even when nothing the
    filing tags matches it. A flow takes the table's period, a stock its end."""
    r = _one(UNMATCHED, _revenue(1_000e6))
    kept = {(f.member_code.removeprefix("edinet:"), f.metric_code, f.period_type, f.period_ending,
             f.value, f.partition_id) for f in r.facts if f.metric_code != "revenue"}  # fmt: skip
    assert kept == {
        ("日本", "depreciation", "annual", "2026-03-31", 30e6, 0),
        ("北米", "depreciation", "annual", "2026-03-31", 20e6, 0),
        ("日本", "total_assets", "instant", "2026-03-31", 900e6, 0),
        ("北米", "total_assets", "instant", "2026-03-31", 800e6, 0),
    }
    assert all(f.reconciled_to is None for f in r.facts if f.metric_code != "revenue")


def test_a_table_of_two_periods_dates_no_unmatched_line() -> None:
    """Revenue matched by its own tag in two years (a table stacking both): the table names no
    single period, so the line that matched nothing is not dated by a guess."""
    html = UNMATCHED.replace(
        "<tr><td>減価償却費</td>",
        "<tr><td>売上高</td><td>500</td><td>300</td><td>800</td></tr>"
        "<tr><td>営業利益</td><td>60</td><td>40</td><td>100</td></tr><tr><td>減価償却費</td>",
    )
    prior = sn.Anchor("jppfs_cor:NetSales", 800e6, "2024-04-01", "2025-03-31", None, "JPY")
    # A coincidence of a third year: a table naming two periods cannot say which it belongs to.
    older = sn.Anchor("jppfs_cor:OperatingIncome", 100e6, "2023-04-01", "2024-03-31", None, "JPY")
    deposits = sn.Anchor(
        "jppfs_cor:LeaseAndGuaranteeDeposits", 1_700e6, None, None, "2024-03-31", "JPY"
    )
    r = _one(html, _revenue(1_000e6), prior, older, deposits)
    assert _periods(r, "operating_income") == {("annual", "2023-04-01", "2024-03-31")}
    assert _periods(r, "total_assets") == {("instant", "2024-03-31", "2024-03-31")}
    assert _periods(r, "revenue") == {
        ("annual", "2025-04-01", "2026-03-31"),
        ("annual", "2024-04-01", "2025-03-31"),
    }
    assert not [f for f in r.facts if f.metric_code == "depreciation"]


def test_a_profit_equal_to_last_year_s_tag_is_this_year_s_profit() -> None:
    """A profit line adding up to last year's operating income, in a table whose revenue is this
    year's: the vocabulary names no concept for profit, so the match is one of value only, and the
    line takes its table's year (before 2026-12-12 it made the table read as two periods)."""
    html = UNMATCHED.replace(
        "<tr><td>減価償却費</td>",
        "<tr><td>営業利益</td><td>60</td><td>40</td><td>100</td></tr><tr><td>減価償却費</td>",
    )
    prior = sn.Anchor("jppfs_cor:OperatingIncome", 100e6, "2024-04-01", "2025-03-31", None, "JPY")
    r = _one(html, _revenue(1_000e6), prior)
    assert _periods(r, "operating_income") == {("annual", "2025-04-01", "2026-03-31")}
    assert _periods(r, "depreciation") == {("annual", "2025-04-01", "2026-03-31")}


def test_an_unmatched_line_never_restates_a_metric_its_table_matched() -> None:
    """Two depreciation lines, one matching the tag: the other is not a second depreciation."""
    html = UNMATCHED.replace(
        "<tr><td>減価償却費</td><td>30</td><td>20</td><td>50</td></tr>",
        "<tr><td>減価償却費</td><td>30</td><td>20</td><td>50</td></tr>"
        "<tr><td>減価償却費</td><td>3</td><td>2</td><td>5</td></tr>",
    )
    dep = sn.Anchor("jppfs_cor:Depreciation", 50e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = _one(html, _revenue(1_000e6), dep)
    assert {f.value for f in r.facts if f.metric_code == "depreciation"} == {30e6, 20e6}


def test_a_labelled_line_decides_the_reading_before_a_count_of_members() -> None:
    """E04329 sets its products down the rows inside its segment columns, and its 外部顧客への
    売上高 row adds the segments up to the company's revenue. Read down, its shipping column names
    more products than there are segments and equals a figure the filing tags, and it was served
    as the company's split. The labelled row is the split."""
    rows = _rows(
        ("", "物流事業", "海運事業", "不動産事業", "計", "調整額", "連結財務諸表計上額"),
        ("売上高", "", "", "", "", "", ""),
        ("港湾運送事業", "300", "-", "-", "300", "-", "300"),
        ("倉庫関連業務", "200", "-", "-", "200", "-", "200"),
        ("セメント船", "-", "150", "-", "150", "-", "150"),
        ("粉体船", "-", "100", "-", "100", "-", "100"),
        ("内航貨物船", "-", "120", "-", "120", "-", "120"),
        ("外航船", "-", "30", "-", "30", "-", "30"),
        ("顧客との契約から生じる収益", "500", "400", "-", "900", "-", "900"),
        ("その他の収益", "-", "-", "100", "100", "-", "100"),
        ("外部顧客への売上高", "500", "400", "100", "1,000", "-", "1,000"),
    )
    html = f"<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>{rows}</table>"
    # The shipping column equals a figure the filing tags under a revenue concept of its own.
    shipping = sn.Anchor(
        "jppfs_cor:ShippingBusinessRevenue", 400e6, "2025-04-01", "2026-03-31", None, "JPY"
    )
    r = _one(html, _revenue(1_000e6), shipping)
    placed = {f.member_code.removeprefix("edinet:"): f.value for f in r.facts
              if f.metric_code == "revenue" and f.partition_id}  # fmt: skip
    assert placed == {"物流事業": 500e6, "海運事業": 400e6, "不動産事業": 100e6}


def test_a_table_cut_above_its_figures_is_one_table() -> None:
    """J-Oil Mills (E00434) prints its unit row, its header and its body as three HTML tables of
    one width with nothing between. Read apart, the body had no column names and its products were
    read as the split; stacked, its segments add up to the company's revenue."""
    unit = _rows(("", "", "", "(単位:百万円)", "(単位:百万円)", "(単位:百万円)"))
    header = _rows(
        ("", "報告セグメント", "報告セグメント", "報告セグメント", "合計", "連結財務諸表計上額"),
        ("", "油脂事業", "スペシャリティフード事業", "計", "合計", "連結財務諸表計上額"),
    )
    body = _rows(
        ("売上高", "", "", "", "", ""),
        ("家庭用油脂", "300", "-", "300", "300", "300"),
        ("業務用油脂", "500", "-", "500", "500", "500"),
        ("乳系PBF", "-", "200", "200", "200", "200"),
        ("外部顧客への売上高", "800", "200", "1,000", "1,000", "1,000"),
    )
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p>"
        "<p>当連結会計年度(自 2025年4月1日 至 2026年3月31日)</p>"
        f"<table>{unit}</table><table>{header}</table><table>{body}</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert r.tables == 1
    assert _members(r) == {"油脂事業": 800e6, "スペシャリティフード事業": 200e6}
    # A figure-less table of another width is no header of the next: a description of the
    # segments (two columns) before the figures stays its own table.
    described = html.replace(
        f"<table>{unit}</table><table>{header}</table>",
        "<table>" + _rows(("報告セグメント", "主要な製品"), ("油脂事業", "食用油")) + "</table>"
        f"<table>{unit}</table><table>{header}</table>",
    )
    assert _one(described, _revenue(1_000e6)).tables == 2


def test_kept_figures_never_decide_which_way_a_table_is_read() -> None:
    """E00250's shape: product lines as rows under segments across. Adding an adjustment column of
    dashes adds a kept figure to one reading; it must not change which reading is the split (it
    turned E00250's table in the gate, 2026-12-12)."""
    rows = (
        ("", "建設事業", "不動産事業", "計", "調整額", "合計"),
        ("売上高", "", "", "", "", ""),
        ("土木工事", "600", "-", "600", "-", "600"),
        ("建築工事", "300", "-", "300", "-", "300"),
        ("不動産賃貸", "-", "100", "100", "-", "100"),
        ("外部顧客への売上高", "900", "100", "1,000", "-", "1,000"),
    )

    def table(with_adjustment: bool) -> str:
        cells = [[c for i, c in enumerate(r) if with_adjustment or i != 4] for r in rows]
        body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in cells)
        heading = "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p>"
        return f"{heading}<table>{body}</table>"

    construction = sn.Anchor(
        "jppfs_cor:NetSalesOfCompletedConstructionContracts", 900e6,
        "2025-04-01", "2026-03-31", None, "JPY",
    )  # fmt: skip

    def placed(html: str) -> set[str]:
        r = _one(html, _revenue(1_000e6), construction)
        return {f.member_code for f in r.facts if f.metric_code == "revenue" and f.partition_id}

    assert placed(table(True)) == placed(table(False))


@pytest.mark.parametrize(
    "fragment",
    [
        "、のれんの償却額等",
        "には、セグメント間取引消去等△4,053百万円、のれんの償却額",
        "には、のれんの償却額",
        # The check of every filer's newest report, 2026-12-19.
        "(4)減損損失の調整額",
        "との差は、のれん等の償却費",
        "の主なものは、のれんの未償却残高",
        "のれん",
        "及びのれん償却額",
        "(1)セグメント利益の調整額の主な内容は、のれんの償却額",
    ],
)
def test_a_piece_of_a_footnote_is_no_heading(fragment: str) -> None:
    """Daiwa House and Taisei set a footnote's amounts in elements of their own, so the sentence
    under the prior year's table arrives in pieces. A piece naming goodwill must not skip the
    current year's business table, which takes the kind of the table before it."""
    table = (
        "<table><tr><td></td><td>住宅</td><td>建設</td><td>連結財務諸表計上額</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>{a}</td><td>{b}</td><td>{t}</td></tr></table>"
    )
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><p>前連結会計年度</p>"
        + table.format(a="600", b="300", t="900")
        + "<p>(注) 1.調整額は以下のとおりです。</p>"
        + f"<p>{fragment}</p><p>当連結会計年度</p>"
        + table.format(a="700", b="300", t="1,000")
    )
    prior = sn.Anchor("jppfs_cor:NetSales", 900e6, "2024-04-01", "2025-03-31", None, "JPY")
    current = sn.Anchor("jppfs_cor:NetSales", 1_000e6, "2025-04-01", "2026-03-31", None, "JPY")
    r = _one(html, prior, current)
    placed = {(f.member_code, f.period_ending) for f in r.facts
              if f.metric_code == "revenue" and f.partition_id}  # fmt: skip
    assert ("edinet:住宅", "2026-03-31") in placed
    assert sn._is_heading("3.主要な顧客ごとの情報")
    # A heading may open with goodwill; only the word alone is a piece.
    assert sn._is_heading("のれんの償却額及び未償却残高に関する情報")
    # A heading's own tail may open with a particle: Minebea Mitsumi's 「…売上」「高」
    # 「の地域別情報」.
    assert sn._is_heading("の地域別情報")


@pytest.mark.parametrize(
    "intro",
    [
        ["報告セグメントの情報は、以下の通りであります。"],
        ["移行日、前連結会計年度及び当連結会計年度における当社グループの事業の種類別セグメント情報は、",
         "以下のとおりであります。"],
        # Only the last clause introduces the table: the one before it names customers.
        ["主要な顧客ごとの情報は記載を省略しております。なお、報告セグメントの情報は、",
         "以下の通りであります。"],
        # Nidec writes 「次のとおり」, not 「以下のとおり」.
        ["報告セグメントの情報は次のとおりです。"],
    ],
)  # fmt: skip
def test_a_sentence_introducing_the_table_names_its_kind(intro: list[str]) -> None:
    """E31896 and Subaru introduce the segment table with a sentence, the second split over two
    lines. A footnote's numbered item introduces its own content and names nothing below it."""
    lines = "".join(f"<p>{s}</p>" for s in intro)
    html = (
        "<p>4.セグメント情報</p>" + lines + "<p>(単位:百万円)</p><table>"
        "<tr><td></td><td>CRM事業</td><td>その他</td><td>合計</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>900</td><td>100</td><td>1,000</td></tr></table>"
    )
    assert _members(_one(html, _revenue(1_000e6))) == {"CRM事業": 900e6, "その他": 100e6}
    footnote = html.replace(lines, "<p>2.報告セグメントの情報は、以下のとおりであります。</p>")
    assert _one(footnote, _revenue(1_000e6)).no_kind == 1


def _period(half: str, start: str, end: str) -> str:
    """A period line set in pieces, as EDINET's HTML sets it."""
    return f"<p>{half}連結会計年度(自</p><p>{start}</p><p>至</p><p>{end}</p><p>)</p>"


def test_a_year_pair_keeps_its_kind_across_the_prior_table_s_footnotes() -> None:
    """E01083, E05700 and E27043 end the prior year's footnotes with an impairment item that reads
    as a heading, then open the current year's table with its period line. The current table is
    the pair's second half, and keeps the business kind. A table opened by the PRIOR year's period
    line still takes its heading: the impairment section after the pair is skipped."""
    table = (
        "<table><tr><td></td><td>日本</td><td>中国</td><td>連結財務諸表計上額</td></tr>"
        "<tr><td>外部顧客への売上高</td><td>{a}</td><td>{b}</td><td>{t}</td></tr></table>"
    )
    impairment = (
        "<table><tr><td></td><td>日本</td><td>中国</td><td>合計</td></tr>"
        "<tr><td>減損損失</td><td>188</td><td>-</td><td>188</td></tr></table>"
    )
    html = (
        "<p>3.報告セグメントごとの売上高に関する情報</p>"
        + _period("前", "2024年3月1日", "2025年2月28日")
        + "<p>(単位:百万円)</p>"
        + table.format(a="600", b="300", t="900")
        + "<p>(注) 1.セグメント利益は、連結財務諸表の営業利益と調整を行っております。</p>"
        + "<p>4.報告セグメントごとの固定資産の減損損失又はのれん等に関する情報</p>"
        + "<p>(固定資産に係る重要な減損損失)</p>"
        + "<p>「日本」セグメントにおいて、減損損失188百万円を計上しております。</p>"
        + _period("当", "2025年3月1日", "2026年2月28日")
        + "<p>(単位:百万円)</p>"
        + table.format(a="700", b="300", t="1,000")
        + "<p>【報告セグメントごとの固定資産の減損損失に関する情報】</p>"
        + _period("前", "2024年3月1日", "2025年2月28日")
        + "<p>(単位:百万円)</p>"
        + impairment
    )
    prior = sn.Anchor("jppfs_cor:NetSales", 900e6, "2024-03-01", "2025-02-28", None, "JPY")
    current = sn.Anchor("jppfs_cor:NetSales", 1_000e6, "2025-03-01", "2026-02-28", None, "JPY")
    r = _one(html, prior, current)
    placed = {(f.member_code, f.period_ending) for f in r.facts
              if f.metric_code == "revenue" and f.partition_id}  # fmt: skip
    assert ("edinet:日本", "2026-02-28") in placed
    assert ("edinet:日本", "2025-02-28") in placed
    assert [t.outcome for t in r.printed] == ["read", "read", "skipped_kind"]
    # NOT A PAIR WHEN THE SEGMENTS DIFFER: Nissan's current business table follows the prior
    # year's regions, and the headings between them still count.
    unpaired = html.replace(
        table.format(a="700", b="300", t="1,000"),
        table.format(a="700", b="300", t="1,000")
        .replace("日本", "自動車")
        .replace("中国", "販売金融"),
    )
    assert _one(unpaired, prior, current).printed[1].outcome == "skipped_kind"


def _rows(*rows: tuple[str, ...]) -> str:
    return "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)


SEKISUI_LEFT = _rows(
    ("", "報告セグメント", "", ""),
    ("", "戸建住宅", "賃貸住宅", "建築"),
    ("売上高", "", "", ""),
    ("(1)外部顧客への売上高", "300", "200", "100"),
    ("(2)セグメント間の内部売上高又は振替高", "5", "-", "-"),
)
SEKISUI_RIGHT = _rows(
    ("", "報告セグメント", "", "その他", "合計", "調整額", "連結財務諸表計上額"),
    ("", "国際", "計", "", "", "", ""),
    ("売上高", "", "", "", "", "", ""),
    ("(1)外部顧客への売上高", "390", "990", "10", "1,000", "-", "1,000"),
    ("(2)セグメント間の内部売上高又は振替高", "-", "5", "-", "5", "△5", "-"),
)


def test_a_table_split_by_a_page_break_is_one_table() -> None:
    """Sekisui House's business table runs onto the next page: six segments in one HTML table,
    国際事業, 計, その他, 合計, 調整額 and the consolidated column in the next, with nothing
    between. Neither half adds up to the company; joined, the segments and その他 do."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p>"
        f"<table>{SEKISUI_LEFT}</table><table>{SEKISUI_RIGHT}</table>"
    )
    r = _one(html, _revenue(1_000e6))
    placed = {f.member_code.removeprefix("edinet:"): f.value for f in r.facts
              if f.metric_code == "revenue" and f.partition_id}  # fmt: skip
    assert placed == {"戸建住宅": 300e6, "賃貸住宅": 200e6, "建築": 100e6, "国際": 390e6,
                      "その他": 10e6}  # fmt: skip
    assert r.tables == 1
    # E04873 prints the unit between the halves, and it is the whole table's.
    between = (
        "<p>報告セグメントごとの売上高に関する情報</p>"
        f"<table>{SEKISUI_LEFT}</table><p>(単位:百万円)</p><table>{SEKISUI_RIGHT}</table>"
    )
    assert _members(_one(between, _revenue(1_000e6)))["国際"] == 390e6
    # E03134 sets the unit alone in the right half's first header row. The left half's header is
    # deeper, so joined the unit sits beside the left's names, past the rows read for a unit.
    right = _rows(
        ("", "", "", "(単位:百万円)", "", "", ""),
        ("", "国際", "計", "その他", "合計", "調整額", "連結財務諸表計上額"),
        ("売上高", "", "", "", "", "", ""),
        ("(1)外部顧客への売上高", "390", "990", "10", "1,000", "-", "1,000"),
        ("(2)セグメント間の内部売上高又は振替高", "-", "5", "-", "5", "△5", "-"),
    )
    left = _rows(
        ("", "", "", ""),
        ("", "報告セグメント", "", ""),
        ("", "グループ", "", ""),
        ("", "住宅", "", ""),
        ("", "戸建住宅", "賃貸住宅", "建築"),
        ("売上高", "", "", ""),
        ("(1)外部顧客への売上高", "300", "200", "100"),
        ("(2)セグメント間の内部売上高又は振替高", "5", "-", "-"),
    )
    in_header = (
        f"<p>報告セグメントごとの売上高に関する情報</p><table>{left}</table><table>{right}</table>"
    )
    assert _members(_one(in_header, _revenue(1_000e6)))["国際"] == 390e6
    # Kept as printed, one table: the second half's label column is not repeated mid-row.
    assert r.printed[0].rows[3] == ["(1)外部顧客への売上高", "300", "200", "100", "390", "990",
                                    "10", "1,000", "-", "1,000"]  # fmt: skip


@pytest.mark.parametrize(
    ("between", "joined"),
    [
        ("", True),
        ("<p>(単位:百万円)</p>", True),
        # A period line opens the next year's table: Daiwa House's FY2025 right half is followed
        # by FY2026's left half, rows alike.
        ("<p>当連結会計年度(自 2025年4月1日 至 2026年3月31日)</p>", False),
    ],
)
def test_only_a_unit_line_may_stand_between_a_table_and_its_continuation(
    between: str, joined: bool
) -> None:
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p>"
        f"<table>{SEKISUI_LEFT}</table>{between}<table>{SEKISUI_RIGHT}</table>"
    )
    assert (_one(html, _revenue(1_000e6)).tables == 1) is joined


def test_a_continuation_lines_up_by_label_and_has_a_header() -> None:
    """Rows that do not line up are two tables, and so are halves with no header to name their
    columns."""
    other_rows = SEKISUI_RIGHT.replace("(2)セグメント間の内部売上高又は振替高", "セグメント利益")
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p>"
        f"<table>{SEKISUI_LEFT}</table><table>{other_rows}</table>"
    )
    assert _one(html, _revenue(1_000e6)).tables == 2
    headerless = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p>"
        f"<table>{_rows(('外部顧客への売上高', '300', '200'))}</table>"
        f"<table>{_rows(('外部顧客への売上高', '400', '100'))}</table>"
    )
    assert _one(headerless, _revenue(1_000e6)).tables == 2
    # Unlabelled halves of different lengths stay two tables.
    left = _rows(("日本", "北米"), ("600", "300"), ("500", "200"))
    right = _rows(("その他", "合計"), ("100", "1,000"))
    uneven = f"<p>地域ごとの情報</p><table>{left}</table><table>{right}</table>"
    assert _one(uneven, _revenue(1_000e6)).tables == 2


def test_a_geography_table_split_with_no_row_labels_is_one_table() -> None:
    """E00183 sets seven regions in one table and その他 and 合計 in the next, figures only."""
    left = _rows(("日本", "北米", "中国"), ("600", "200", "100"))
    right = _rows(("その他", "合計"), ("100", "1,000"))
    html = f"<p>地域ごとの情報</p><p>(単位:百万円)</p><table>{left}</table><table>{right}</table>"
    r = _one(html, _revenue(1_000e6))
    placed = {f.member_code.removeprefix("edinet:") for f in r.facts if f.partition_id}
    assert placed == {"日本", "北米", "中国", "その他"}


def test_halves_repeating_a_name_under_another_group_are_one_table() -> None:
    """E01670 sets its regions under 食品加工機械製造販売事業 in one HTML table and again, with a
    小計 each, under 食品製造販売事業 in the next. Compared name by name the halves shared 日本,
    北米・南米 and 小計 and were never joined; neither added up to the company, and E02344's 日本
    was stored twice with two values. Joined, each region is named by its group and the six add up
    to the company's revenue."""
    left = _rows(
        # A group spans its columns, and the parser repeats it in each, as E01670's header reads.
        ("", "食品加工機械製造販売事業", "食品加工機械製造販売事業", "食品加工機械製造販売事業"),
        ("", "日本", "北米・南米", "小計"),
        ("売上高", "", "", ""),
        ("外部顧客への売上高", "300", "200", "500"),
        ("セグメント利益", "40", "20", "60"),
    )
    right = _rows(
        ("", "食品製造販売事業", "食品製造販売事業", "食品製造販売事業", "合計"),
        ("", "北米・南米", "日本", "小計", "合計"),
        ("売上高", "", "", "", ""),
        ("外部顧客への売上高", "450", "50", "500", "1,000"),
        ("セグメント利益", "30", "10", "40", "100"),
    )
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p>"
        f"<table>{left}</table><table>{right}</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert r.tables == 1
    placed = {f.member_code.removeprefix("edinet:"): f.value for f in r.facts
              if f.metric_code == "revenue" and f.partition_id}  # fmt: skip
    assert placed == {
        "食品加工機械製造販売事業日本": 300e6,
        "食品加工機械製造販売事業北米・南米": 200e6,
        "食品製造販売事業北米・南米": 450e6,
        "食品製造販売事業日本": 50e6,
    }
    keys = [(f.axis, f.member_code, f.metric_code, f.period_ending) for f in r.facts]
    assert len(keys) == len(set(keys)), "no key holds two values"
    # The same groups and names restated: two tables, as before.
    restated = html.replace(f"<table>{right}</table>", f"<table>{left}</table>")
    assert _one(restated, _revenue(1_000e6)).tables == 2


def test_a_subtotal_under_a_section_label_is_that_section_s_line() -> None:
    """E02213 states its external revenue as 「小 計」 under the figure-less section label
    「外部顧客に対する売上高」, its contract and other revenue between them. A subtotal names no
    metric, so the line was never read and the business table placed no revenue."""
    rows = _rows(
        ("", "自動車", "金融", "計", "調整額", "合 計"),
        ("売上高", "", "", "", "", ""),
        ("外部顧客に対する売上高", "", "", "", "", ""),
        ("顧客との契約から生じる収益", "880", "20", "900", "-", "900"),
        ("その他の収益", "20", "80", "100", "-", "100"),
        ("小 計", "900", "100", "1,000", "-", "1,000"),
        ("セグメント間の内部売上高", "8", "4", "12", "△12", "-"),
        ("計", "908", "104", "1,012", "△12", "1,000"),
        ("その他の項目", "", "", "", "", ""),
        ("小計", "5", "1", "6", "-", "6"),
    )
    html = f"<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>{rows}</table>"
    r = _one(html, _revenue(1_000e6))
    assert _members(r) == {"自動車": 900e6, "金融": 100e6}
    # A figure-less row naming no metric closes the section: the subtotal under 「その他の項目」
    # stays a subtotal rather than becoming a second revenue line.
    by_column, _ = sn._lines(sn.tables(html)[0], VOCABULARY)
    assert [line.label for line in by_column] == [
        "顧客との契約から生じる収益",
        "その他の収益",
        "外部顧客に対する売上高",
        "セグメント間の内部売上高",
        "計",
        "その他の項目",
        "小計",
    ]


def test_two_whole_tables_with_a_blank_row_under_their_names_are_not_joined() -> None:
    """Kubota sets a blank 売上高 row under its segment names in each year's table. Read from that
    row, both tables named nothing, so they passed for two halves of one table and were joined."""

    def year(label: str, a: str, b: str, t: str) -> str:
        # The year spans the columns, and the parser repeats it in each: a period named in words
        # is no group, or the two years' columns would differ by it and be joined as halves.
        return _rows(
            ("", label, label, label),
            ("", "機械", "水・環境", "連結"),
            ("売上高", "", "", ""),
            ("外部顧客への売上高", a, b, t),
        )

    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p>"
        f"<table>{year('前年度', '600', '400', '1,000')}</table>"
        f"<table>{year('当年度', '700', '500', '1,200')}</table>"
    )
    prior = sn.Anchor("jppfs_cor:NetSales", 1_000e6, "2024-04-01", "2025-03-31", None, "JPY")
    r = _one(html, prior, _revenue(1_200e6))
    assert r.tables == 2
    assert _periods(r, "revenue") == {
        ("annual", "2024-04-01", "2025-03-31"),
        ("annual", "2025-04-01", "2026-03-31"),
    }


def test_a_footnote_mark_may_hold_spaces() -> None:
    """Daiwa House heads its consolidated column 「連結 財務諸表 計上額 ( 注3 )」."""
    assert sn.member_name("連結 財務諸表 計上額 ( 注3 )") == "連結財務諸表計上額"


def test_a_member_with_no_figure_casts_no_vote() -> None:
    """E00250's own shape: segments across, revenue by kind down. Read down, the construction
    column names three kinds, one of them only by a dash, and equals a tagged figure (the
    company's contract revenue). The dash must not outvote the segments: the split is the two
    segments, adding up to the company's revenue."""
    rows = (
        ("", "建設事業", "不動産事業", "計", "合計"),
        ("売上高", "", "", "", ""),
        ("土木工事", "600", "-", "600", "600"),
        ("建築工事", "300", "-", "300", "300"),
        ("不動産賃貸", "-", "100", "100", "100"),
        ("外部顧客への売上高", "900", "100", "1,000", "1,000"),
    )
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    html = f"<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>{body}</table>"
    contracts = sn.Anchor(
        "jppfs_cor:NetSalesOfCompletedConstructionContracts", 900e6,
        "2025-04-01", "2026-03-31", None, "JPY",
    )  # fmt: skip
    r = _one(html, _revenue(1_000e6), contracts)
    placed = {f.member_code: f.value for f in r.facts
              if f.metric_code == "revenue" and f.partition_id}  # fmt: skip
    assert placed == {"edinet:建設事業": 900e6, "edinet:不動産事業": 100e6}


@pytest.mark.parametrize(
    "label",
    [
        "有形固定資産及び無形固定資産の増加額",
        "有形固定資産および無形固定資産の増加額",
        "有形固定資産の増加額",  # E05045: property, plant and equipment alone
    ],
)
def test_capex_is_capex_whichever_way_and_is_spelt(label: str) -> None:
    """E00805 writes 「および」; the rule matched only 「及び」, so its capex read as assets."""
    assert sn.role_of(label, VOCABULARY) == "capital_expenditure"


def test_a_unit_under_each_column_in_a_deep_header_scales_the_table() -> None:
    """E03693 sets two header rows of segment names, then `(百万円)` under each column in its fourth
    row: the first three rows alone state no unit."""
    html = (
        "<p>報告セグメントごとの営業収益に関する情報</p><table>"
        + _rows(
            ("", "", ""),
            ("", "報告セグメント", "報告セグメント", "報告セグメント"),
            ("", "ローン事業", "信用保証事業", "計"),
            ("", "(百万円)", "(百万円)", "(百万円)"),
            ("外部顧客への売上高", "600", "400", "1,000"),
        )
        + "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    assert _members(r) == {"ローン事業": 600e6, "信用保証事業": 400e6}


# ── Rules the large companies with no split taught (2026-12-23) ─────────────────────────────


def test_consolidated_revenue_closes_a_table_and_overseas_subtotal_is_no_member() -> None:
    """Nidec closes its regions with 「連結売上高」, and Kokusai Electric sets 「海外計」 between
    its overseas regions and 「合計」. Read as members, either counts revenue twice and the table
    places nothing."""
    html = (
        "<p>・地域別情報</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "当連結会計年度"),
            ("日本", "400"),
            ("米国", "350"),
            ("中国", "250"),
            ("海外計", "600"),
            ("連結売上高", "1,000"),
        )
        + "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    placed = {f.member_code.removeprefix("edinet:"): f.value for f in r.facts if f.partition_id}
    assert placed == {"日本": 400e6, "米国": 350e6, "中国": 250e6}
    assert {f.axis for f in r.facts if f.partition_id} == {"edinet:地域"}


def test_an_overseas_total_with_no_region_beside_it_is_a_member() -> None:
    """E02322 splits its revenue into 日本 and 「海外合計」 alone: the overseas line is the whole of
    overseas, not a subtotal, and as one the split was lost (the 2026-12-23 gate)."""
    html = (
        "<p>(3) 地域ごとの情報</p><p>(単位:百万円)</p><table>"
        + _rows(("", "当連結会計年度"), ("日本", "870"), ("海外合計", "130"), ("合計", "1,000"))
        + "</table>"
    )
    placed = {f.member_code.removeprefix("edinet:") for f in _one(html, _revenue(1_000e6)).facts
              if f.partition_id}  # fmt: skip
    assert placed == {"日本", "海外合計"}


@pytest.mark.parametrize("total", ["連結損益計算書", "連結損益計算書計上額"])
def test_a_column_named_for_the_consolidated_statement_is_the_total(total: str) -> None:
    """IIJ heads its total column 「連結損益計算書」 with no 計上額."""
    html = (
        "<p>報告セグメントごとの売上収益に関する情報</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "ネットワークサービス及びSI事業", "ATM運営事業", total),
            ("外部顧客からの売上収益", "700", "300", "1,000"),
        )
        + "</table>"
    )
    revenue = sn.Anchor("jpigp_cor:RevenueIFRS", 1_000e6, "2025-04-01", "2026-03-31", None, "JPY")
    placed = {f.member_code.removeprefix("edinet:"): f.value
              for f in _one(html, revenue).facts if f.partition_id}  # fmt: skip
    assert placed == {"ネットワークサービス及びSI事業": 700e6, "ATM運営事業": 300e6}


def test_a_bank_s_services_split_its_ordinary_income() -> None:
    """ゆうちょ銀行 reports one segment and splits its 経常収益 by service under 「1.サービスごとの
    情報」, tagged only as `OrdinaryIncomeBNK`. The heading makes it a product table, and the
    concept its members add up to its revenue: a bank's revenue is its 経常収益."""
    html = (
        "<p>1.サービスごとの情報</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "貸出業務", "有価証券投資業務", "その他", "合計"),
            ("外部顧客に対する経常収益", "24", "2,282", "546", "2,852"),
        )
        + "</table>"
    )
    income = sn.Anchor(
        "jppfs_cor:OrdinaryIncomeBNK", 2_852e6, "2025-04-01", "2026-03-31", None, "JPY"
    )
    r = _one(html, income)
    placed = {f.member_code.removeprefix("edinet:"): f.value
              for f in r.facts if f.partition_id and f.metric_code == "revenue"}  # fmt: skip
    assert placed == {"貸出業務": 24e6, "有価証券投資業務": 2_282e6, "その他": 546e6}
    assert {f.axis for f in r.facts if f.partition_id} == {"edinet:製品及びサービス"}


@pytest.mark.parametrize("label", ["外部顧客に対する売上高", "外部顧客向け"])
def test_segments_beside_an_adjustment_carrying_revenue_add_up_to_revenue_less_it(
    label: str,
) -> None:
    """オムロン's 消去調整他 holds ¥17,207 m of external sales and キヤノン's その他及び全社
    ¥144,682 m, so their segments add up to revenue less that column: a figure the reader derives
    and offers beside the tagged one, as Europe's does, on a line labelled as revenue (キヤノン's
    「外部顧客向け」). Only the members' own sum chooses it: a line whose members add up to neither
    stays unplaced."""
    html = (
        "<p>【オペレーティング・セグメント情報】</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "IAB", "HCB", "消去調整他", "連結"),
            (label, "600", "300", "100", "1,000"),
        )
        + "</table>"
    )
    revenue = [f for f in _one(html, _revenue(1_000e6)).facts
               if f.metric_code == "revenue" and not _adjustment(f)]  # fmt: skip
    assert {f.member_code: (f.value, f.partition_id, f.reconciled_to) for f in revenue} == {
        "edinet:IAB": (600e6, 1, 900e6),
        "edinet:HCB": (300e6, 1, 900e6),
    }
    off = html.replace("<td>300</td>", "<td>250</td>")
    assert not [f for f in _one(off, _revenue(1_000e6)).facts if f.partition_id]


# ── 2026-12-23: what the US GAAP branch's gate found ────────────────────────────────────────────


def test_the_derived_figure_is_tried_only_after_the_segment_totals() -> None:
    """E00024 (FY2023): its segments add up to the segment totals it tags, revenue (300) and profit
    (30), while its adjustment column carries revenue of its own (20). Offered first, the derived
    consolidated figure (320 less 20) matched revenue alone, the segment-total pass never ran, and
    profit lost its target. The derived figure is the last resort."""
    html = (
        "<p>報告セグメントごとの売上高及び利益に関する情報</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "A事業", "B事業", "調整額", "連結財務諸表計上額"),
            ("外部顧客への売上高", "200", "100", "20", "320"),
            ("セグメント利益", "10", "20", "△5", "25"),
        )
        + "</table>"
    )
    consolidated = [_revenue(320e6), _total("jppfs_cor:OperatingIncome", 25e6)]
    fallback = [
        _total("jpcrp_cor:RevenuesFromExternalCustomers", 300e6),
        _total("jpcrp_cor:OperatingIncome", 30e6),
    ]
    r = sn.read_note(html, consolidated, VOCABULARY, axis_prefix="edinet:", axes=AXES,
                     fallback=fallback)  # fmt: skip
    profit = [f for f in r.facts if f.metric_code == "operating_income" and not _adjustment(f)]
    assert {(f.member_code, f.partition_id, f.reconciled_to) for f in profit} == {
        ("edinet:A事業", 1, 30e6),
        ("edinet:B事業", 1, 30e6),
    }


def test_a_parenthesis_in_an_introducing_sentence_names_no_table() -> None:
    """京セラ and リコー introduce their regions with 「…地域別非流動資産（有形固定資産、のれん及び
    無形資産）残高は以下のとおりです。」: the のれん inside the parenthesis named a goodwill table,
    and the regions were skipped (2026-12-23 gate)."""
    html = (
        "<p>(3) 地域別情報</p>"
        "<p>顧客の所在地別売上高、地域別非流動資産（有形固定資産、のれん及び無形資産）残高は以下のと"
        "おりです。</p><p>(単位:百万円)</p><table>"
        + _rows(("", "日本", "米州", "欧州", "連結"), ("売上高", "600", "300", "100", "1,000"))
        + "</table>"
    )
    r = _one(html, _revenue(1_000e6))
    placed = {f.member_code.removeprefix("edinet:") for f in r.facts if f.partition_id}
    assert placed == {"日本", "米州", "欧州"}
    assert {f.axis for f in r.facts if f.partition_id} == {"edinet:地域"}


def test_a_heading_naming_a_segment_inside_a_longer_title_names_no_segment_table() -> None:
    """Nissan heads a cash-flow statement 「(3) 自動車事業セグメントと販売金融事業セグメントを区分
    した要約連結キャッシュ・フロー計算書」: read as a segment heading, its kind carried onto the
    regional table after it. 「(1) 事業セグメント」 (富士フイルム) is one."""
    table = (
        "<p>(単位:百万円)</p><table>"
        + _rows(("", "日本", "北米", "欧州", "連結"), ("売上高", "600", "300", "100", "1,000"))
        + "</table>"
    )
    nissan = (
        "<p>(3) 自動車事業セグメントと販売金融事業セグメントを区分した"
        "要約連結キャッシュ・フロー計算書</p>"
    )
    r = _one(nissan + table, _revenue(1_000e6))
    assert {f.axis for f in r.facts if f.partition_id} != {"edinet:報告セグメント"}
    fujifilm = _one("<p>(1) 事業セグメント</p>" + table, _revenue(1_000e6))
    assert {f.axis for f in fujifilm.facts if f.partition_id} == {"edinet:報告セグメント"}


def test_a_country_within_a_region_is_part_of_it() -> None:
    """E01739 (FY2025) lists 「北米のうち、米国」 and 「アジアのうち、中国」 under its regions:
    counted beside 北米 and アジア, a split of six (5,547,426) reconciled within the 0.5% tolerance
    of 5,521,711 and アジア was left out. Its own figures."""
    html = (
        "<p>(3) 地域別に関する情報</p><p>(単位:百万円)</p><table>"
        + _rows(
            (
                "",
                "日本",
                "北米",
                "アジア",
                "欧州",
                "その他",
                "北米のうち、米国",
                "アジアのうち、中国",
                "連結合計",
            ),
            (
                "売上高",
                "2,723,553",
                "799,084",
                "1,171,258",
                "718,530",
                "109,286",
                "667,136",
                "529,837",
                "5,521,711",
            ),
        )
        + "</table>"
    )
    r = _one(html, _revenue(5_521_711e6))
    placed = {f.member_code.removeprefix("edinet:") for f in r.facts if f.partition_id}
    assert placed == {"日本", "北米", "アジア", "欧州", "その他"}


def test_a_line_naming_its_metric_is_never_a_country_within_a_region() -> None:
    """「売上高のうち外部顧客への売上高」 is the revenue line, not a part of a member."""
    html = (
        "<p>報告セグメントごとの売上高に関する情報</p><p>(単位:百万円)</p><table>"
        + _rows(("", "A事業", "B事業", "計"), ("売上高のうち外部顧客への売上高", "60", "40", "100"))
        + "</table>"
    )
    assert _members(_one(html, _revenue(100e6))) == {"A事業": 60e6, "B事業": 40e6}


# ── 2026-12-23: a table's anchors are the figures of the period it states ────────────────────


@pytest.mark.parametrize(
    ("before", "end"),
    [
        (["当連結会計年度(自", "2025年4月1日", "至", "2026年3月31日", ")"], "2026-03-31"),
        (["前連結会計年度（自　2021年\uff14月\uff11日　至　2022年\uff13月31日）"], "2022-03-31"),
        (["当連結会計年度(自 平成29年4月1日 至 平成30年3月31日)"], "2018-03-31"),
        (["当連結会計年度(自 平成31年4月1日 至 令和元年12月31日)"], "2019-12-31"),
        (["当連結会計年度(自 2025年1月1日 至 2025年12月31日)", "(単位:百万円)"], "2025-12-31"),
        (["当連結会計年度(自 2025年4月1日 至 2026年3月31日)", "報告セグメントの概要"], None),
        (["報告セグメントごとの売上高"], None),
    ],
)
def test_the_date_a_period_line_closes_on(before: list[str], end: str | None) -> None:
    assert sn._stated_end(before) == end


def test_a_table_under_its_period_line_never_matches_another_year() -> None:
    """E03555's FY2022 segment revenue (71,422 百万円) came within its slack of its FY2021
    consolidated 経常収益 (71,418): matched, the year's split was dated a year early and lost to the
    real FY2021 split. Under 「当連結会計年度（自 2021年4月1日 至 2022年3月31日）」 its anchors are
    the figures of the year ending 2022-03-31, and it reconciles to that year's segment total."""
    html = (
        "<p>3 報告セグメントごとの経常収益、利益、資産その他の項目の金額に関する情報</p>"
        "<p>当連結会計年度（自 2021年\uff14月\uff11日 至 2022年\uff13月31日）</p>"
        "<p>(単位:百万円)</p><table>"
        + _rows(
            ("", "銀行業", "リース業", "信用保証業", "その他", "合計"),
            ("外部顧客に対する経常収益", "57,295", "11,449", "1,089", "1,589", "71,422"),
        )
        + "</table>"
    )
    prior_year = sn.Anchor(
        "jppfs_cor:OrdinaryIncomeBNK", 71_418e6, "2020-04-01", "2021-03-31", None, "JPY"
    )
    this_year = sn.Anchor(
        "jppfs_cor:OrdinaryIncomeBNK", 71_366e6, "2021-04-01", "2022-03-31", None, "JPY"
    )
    total = sn.Anchor(
        "jpcrp_cor:RevenuesFromExternalCustomers", 71_422e6, "2021-04-01", "2022-03-31", None,
        "JPY",
    )  # fmt: skip
    r = sn.read_note(html, [prior_year, this_year], VOCABULARY, axis_prefix="edinet:",
                     axes=AXES, fallback=[total])  # fmt: skip
    placed = {(f.member_code.removeprefix("edinet:"), str(f.period_ending))
              for f in r.facts if f.partition_id and f.metric_code == "revenue"}  # fmt: skip
    assert placed == {(m, "2022-03-31") for m in ("銀行業", "リース業", "信用保証業", "その他")}


def test_a_segment_total_of_another_year_never_places_a_table() -> None:
    """The fallback is bounded by the stated period too: a segment total the filing tags for the
    year before, equal to this table's sum by coincidence, must not date the split to that year."""
    html = (
        "<p>3 報告セグメントごとの経常収益、利益、資産その他の項目の金額に関する情報</p>"
        "<p>当連結会計年度（自 2021年4月1日 至 2022年3月31日）</p>"
        "<p>(単位:百万円)</p><table>"
        + _rows(
            ("", "銀行業", "リース業", "信用保証業", "その他", "合計"),
            ("外部顧客に対する経常収益", "57,295", "11,449", "1,089", "1,589", "71,422"),
        )
        + "</table>"
    )
    this_year = sn.Anchor(
        "jppfs_cor:OrdinaryIncomeBNK", 80_000e6, "2021-04-01", "2022-03-31", None, "JPY"
    )
    prior_total = sn.Anchor(
        "jpcrp_cor:RevenuesFromExternalCustomers", 71_422e6, "2020-04-01", "2021-03-31", None,
        "JPY",
    )  # fmt: skip
    r = sn.read_note(html, [this_year], VOCABULARY, axis_prefix="edinet:", axes=AXES,
                     fallback=[prior_total])  # fmt: skip
    assert not [f for f in r.facts if f.partition_id]


_FUJIFILM = (
    ("", "前連結会計年度 (百万円)", "当連結会計年度 (百万円)"),
    ("ヘルスケア", "1,047,754", "1,098,925"),
    ("エレクトロニクス", "407,607", "456,157"),
    ("ビジネスイノベーション", "1,198,494", "1,174,800"),
    ("イメージング", "541,973", "627,087"),
    ("売上高 計", "3,195,828", "3,356,969"),
    ("ヘルスケア", "61,279", "53,346"),
    ("エレクトロニクス", "25,179", "28,209"),
    ("ビジネスイノベーション", "54,507", "55,406"),
    ("イメージング", "13,329", "13,366"),
    ("研究開発費 計", "154,294", "150,327"),
    ("ヘルスケア", "79,882", "63,637"),
    ("エレクトロニクス", "75,068", "100,883"),
    ("ビジネスイノベーション", "74,614", "63,712"),
    ("イメージング", "139,214", "160,003"),
    ("営業利益 計", "368,778", "388,235"),
    ("全社費用等", "△38,623", "△38,025"),
    ("連結営業利益", "330,155", "350,210"),
)


def test_a_stacked_table_is_read_block_by_block() -> None:
    """富士フイルム (E00988, FY2025) stacks its metrics: its segments down the rows once per
    metric, each block closed by 「売上高 計」, 「研究開発費 計」, 「営業利益 計」, and its two
    years across. Read as one line per column, revenue's members sat beside 「売上高計」 and
    「研究開発費計」 as members of their own, and the table placed nothing."""
    html = (
        "<p>(1) 事業セグメント</p><p>a. セグメント損益</p><table>" + _rows(*_FUJIFILM) + "</table>"
    )
    anchors = [
        sn.Anchor("x:NetSales", 3_356_969e6, "2025-04-01", "2026-03-31", None, "JPY"),
        sn.Anchor("x:NetSales", 3_195_828e6, "2024-04-01", "2025-03-31", None, "JPY"),
    ]
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    placed = {
        (f.member_code.removeprefix("edinet:"), str(f.period_ending), f.value)
        for f in r.facts if f.partition_id and f.metric_code == "revenue"
    }  # fmt: skip
    assert placed == {
        ("ヘルスケア", "2026-03-31", 1_098_925e6),
        ("エレクトロニクス", "2026-03-31", 456_157e6),
        ("ビジネスイノベーション", "2026-03-31", 1_174_800e6),
        ("イメージング", "2026-03-31", 627_087e6),
        ("ヘルスケア", "2025-03-31", 1_047_754e6),
        ("エレクトロニクス", "2025-03-31", 407_607e6),
        ("ビジネスイノベーション", "2025-03-31", 1_198_494e6),
        ("イメージング", "2025-03-31", 541_973e6),
    }
    # Each block's metric is its own: operating profit is kept, the segments' figures standing.
    profit = {
        (f.member_code.removeprefix("edinet:"), f.value)
        for f in r.facts
        if f.metric_code == "operating_income" and str(f.period_ending) == "2026-03-31"
    }  # fmt: skip
    assert ("ヘルスケア", 63_637e6) in profit


def test_regions_closed_by_their_own_subtotals_are_no_stack() -> None:
    """Two closing rows over DIFFERENT members are subtotals of regions, not a stack: the table
    is read as it always was."""
    rows = (
        ("", "当連結会計年度"),
        ("中国", "300"),
        ("韓国", "200"),
        ("アジア計", "500"),
        ("ドイツ", "250"),
        ("フランス", "150"),
        ("欧州計", "400"),
    )
    table = sn.tables("<table>" + _rows(*rows) + "</table>")[0]
    split = [(([r[0]] if r[0] else []), [(1, float(r[1]))]) for r in rows[1:]]
    assert sn._stacked(split, [r[0] for r in rows[1:]], VOCABULARY) is None
    assert table.rows


@pytest.mark.parametrize(
    "rows",
    [
        # One closing row is a subtotal of the rows above it, never a stack.
        (("中国", "300"), ("韓国", "200"), ("アジア計", "500"), ("ドイツ", "250")),
        # A subtotal closes nothing, even over the same members twice.
        (
            ("A事業", "1"),
            ("B事業", "2"),
            ("小計", "3"),
            ("A事業", "4"),
            ("B事業", "5"),
            ("小計", "9"),
        ),
    ],
)
def test_a_table_is_no_stack_without_two_metric_closing_rows(
    rows: tuple[tuple[str, str], ...],
) -> None:
    split = [([name], [(1, float(value))]) for name, value in rows]
    assert sn._stacked(split, [name for name, _ in rows], VOCABULARY) is None


_FUJIFILM_2019 = (
    ("", "前連結会計年度 (百万円)", "当連結会計年度 (百万円)"),
    ("イメージング ソリューション", "", ""),
    ("外部顧客に対するもの", "382,961", "386,914"),
    ("セグメント間取引", "2,315", "2,160"),
    ("計", "385,276", "389,074"),
    ("ヘルスケア\uff06マテリアルズ ソリューション", "", ""),
    ("外部顧客に対するもの", "1,002,602", "1,038,966"),
    ("セグメント間取引", "940", "1,559"),
    ("計", "1,003,542", "1,040,525"),
    ("ドキュメント ソリューション", "", ""),
    ("外部顧客に対するもの", "1,047,802", "1,005,609"),
    ("セグメント間取引", "7,824", "9,177"),
    ("計", "1,055,626", "1,014,786"),
    ("セグメント間取引消去", "△11,079", "△12,896"),
    ("連結合計", "2,433,365", "2,431,489"),
)


def test_a_table_grouped_by_segment_is_read_across_its_groups() -> None:
    """富士フイルム (E00988, FY2018) sets each segment as a row with no figure, and under each the
    same three rows. Its external revenue is the 「外部顧客に対するもの」 of every group."""
    html = "<p>(1) 事業セグメント</p><p>a. 売上高</p><table>"
    html += _rows(*_FUJIFILM_2019) + "</table>"
    anchors = [
        sn.Anchor("x:NetSales", 2_431_489e6, "2018-04-01", "2019-03-31", None, "JPY"),
        sn.Anchor("x:NetSales", 2_433_365e6, "2017-04-01", "2018-03-31", None, "JPY"),
    ]
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    placed = {
        (f.member_code.removeprefix("edinet:"), str(f.period_ending), f.value)
        for f in r.facts if f.partition_id and f.metric_code == "revenue"
    }  # fmt: skip
    assert placed == {
        ("イメージングソリューション", "2019-03-31", 386_914e6),
        ("ヘルスケア&マテリアルズソリューション", "2019-03-31", 1_038_966e6),
        ("ドキュメントソリューション", "2019-03-31", 1_005_609e6),
        ("イメージングソリューション", "2018-03-31", 382_961e6),
        ("ヘルスケア&マテリアルズソリューション", "2018-03-31", 1_002_602e6),
        ("ドキュメントソリューション", "2018-03-31", 1_047_802e6),
    }


@pytest.mark.parametrize(
    "rows",
    [
        # Regions whose groups hold different rows are a geography table, not a grouping.
        (("日本", ""), ("東京", "1"), ("大阪", "2"), ("米州", ""), ("米国", "3"), ("カナダ", "4")),
        # A figure-less row naming a metric is a section label, not a group.
        (
            ("営業利益：", ""),
            ("A事業", "1"),
            ("B事業", "2"),
            ("C事業", ""),
            ("A事業", "3"),
            ("B事業", "4"),
        ),
        # One row under each group is a list, not a grouping.
        (
            ("A事業", ""),
            ("外部顧客に対するもの", "1"),
            ("B事業", ""),
            ("外部顧客に対するもの", "2"),
        ),
        # One group is a section, not a grouping.
        (("A事業", ""), ("外部顧客に対するもの", "1"), ("計", "1")),
    ],
)
def test_a_table_is_no_grouping_without_the_same_rows_under_every_group(
    rows: tuple[tuple[str, str], ...],
) -> None:
    split = [([name], [(1, float(value))] if value else []) for name, value in rows]
    assert sn._grouped((), split, [name for name, _ in rows], VOCABULARY) is None


@pytest.mark.parametrize(
    "heading", ["【オペレーティング・セグメント情報】", "(1) オペレーティングセグメント"]
)
def test_an_operating_segment_heading_names_the_business_kind(heading: str) -> None:
    """Omron writes the middle dot; 富士フイルム's reports to FY2022 do not, and their business
    tables had no kind and were never read (2026-12-23)."""
    assert sn._kind([heading], VOCABULARY) == "business"


def test_a_grouped_table_dates_an_unmatched_line_by_its_own_column() -> None:
    """Each group's operating profit matches no tagged figure (the company's adds its corporate
    costs); two years stand side by side, so it is dated by the revenue of its own column."""
    html = (
        "<p>(1) 事業セグメント</p><table>"
        + _rows(
            ("", "前連結会計年度", "当連結会計年度"),
            ("A事業", "", ""),
            ("外部顧客への売上高", "600", "700"),
            ("営業利益", "60", "75"),
            ("B事業", "", ""),
            ("外部顧客への売上高", "400", "500"),
            ("営業利益", "30", "45"),
        )
        + "</table>"
    )
    anchors = [
        sn.Anchor("x:NetSales", 1_200e6, "2025-04-01", "2026-03-31", None, "JPY"),
        sn.Anchor("x:NetSales", 1_000e6, "2024-04-01", "2025-03-31", None, "JPY"),
    ]
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES,
                     default_scale=1e6)  # fmt: skip
    profit = {
        (f.member_code.removeprefix("edinet:"), str(f.period_ending), f.value)
        for f in r.facts if f.metric_code == "operating_income"
    }  # fmt: skip
    assert profit == {
        ("A事業", "2026-03-31", 75e6), ("B事業", "2026-03-31", 45e6),
        ("A事業", "2025-03-31", 60e6), ("B事業", "2025-03-31", 30e6),
    }  # fmt: skip


def test_a_coincidence_of_another_year_still_dates_by_the_table_s_period() -> None:
    """The bound covers figures tagged with a metric's own concept only. E00066's capex line
    (¥2,739 m) adds up to its other current assets a year later and to nothing of its own year;
    it is placed in the year its table states, its value standing, as before the bound. Bounding
    every anchor unplaced 1,453 such figures in 289 reports (2026-12-23 gate)."""
    html = (
        "<p>3 報告セグメントごとの売上高、利益又は損失、資産その他の項目の金額に関する情報</p>"
        "<p>当連結会計年度（自 2022年4月1日 至 2023年3月31日）</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "建設事業", "製造販売事業", "合計"),
            ("外部顧客への売上高", "100,000", "18,720", "118,720"),
            ("有形固定資産及び無形固定資産の増加額", "1,144", "1,595", "2,739"),
        )
        + "</table>"
    )
    anchors = [
        sn.Anchor("x:NetSales", 118_720e6, "2022-04-01", "2023-03-31", None, "JPY"),
        sn.Anchor("x:OtherCA", 2_739e6, None, None, "2024-03-31", "JPY"),
    ]
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    capex = {
        (f.member_code.removeprefix("edinet:"), str(f.period_ending), bool(f.partition_id))
        for f in r.facts if f.metric_code == "capital_expenditure"
    }  # fmt: skip
    assert capex == {("建設事業", "2023-03-31", True), ("製造販売事業", "2023-03-31", True)}


def test_a_table_takes_the_period_its_line_states_over_a_misdated_tag() -> None:
    """E00566's FY2016 report dates its prior year 2014-04-01..2015-03-31 in its XBRL, and
    「自平成27年4月1日 至平成28年3月31日」 above the table; the figures equal the misdated tags.
    The revenue tag dates a table and is of another period, so it anchors nothing; operating
    profit equals its own misdated tag and is dated by the period line."""
    html = (
        "<p>3.報告セグメントごとの売上高、利益又は損失、資産、負債その他の項目の金額に関する情報</p>"
        "<p>前事業年度(自平成27年4月1日 至平成28年3月31日)</p><p>(単位:千円)</p><table>"
        + _rows(
            ("", "繊維事業", "環境事業", "合計"),
            ("外部顧客への売上高", "401,612", "545", "402,157"),
            ("セグメント利益", "9,034", "△2,527", "6,507"),
        )
        + "</table>"
    )
    anchors = [
        sn.Anchor("x:NetSales", 402_157e3, "2014-04-01", "2015-03-31", None, "JPY"),
        sn.Anchor("x:OperatingIncome", 6_507e3, "2014-04-01", "2015-03-31", None, "JPY"),
    ]
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert r.facts
    assert {(str(f.period_start), str(f.period_ending)) for f in r.facts} == {
        ("2015-04-01", "2016-03-31")
    }


def _segment_revenue(period_line: str, unit: str = "百万円") -> str:
    return (
        "<p>3.報告セグメントごとの売上高、利益又は損失、資産その他の項目の金額に関する情報</p>"
        f"<p>{period_line}</p><p>(単位:{unit})</p><table>"
        + _rows(
            ("", "A事業", "B事業", "合計"),
            ("外部顧客への売上高", "600", "400", "1,000"),
        )
        + "</table>"
    )


def test_a_period_line_that_is_no_year_is_not_read() -> None:
    """E31446 prints its prior year 「自 2020年4月1日 至 2022年3月31日」, two years, while its tags
    sit at 2021-03-31; read as stated, the bound dropped its whole prior-year table."""
    html = _segment_revenue("前連結会計年度(自 2020年4月1日 至 2022年3月31日)")
    anchors = [sn.Anchor("x:NetSales", 1_000e6, "2020-04-01", "2021-03-31", None, "JPY")]
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    placed = {str(f.period_ending) for f in r.facts if f.partition_id}
    assert placed == {"2021-03-31"}


def test_an_end_a_few_days_off_the_tagged_one_is_the_tagged_one() -> None:
    """E01165 prints 「至 平成28年2月28日」 over a year its tags close on 2016-02-29."""
    html = _segment_revenue("前連結会計年度(自 平成27年3月1日 至 平成28年2月28日)")
    anchors = [sn.Anchor("x:NetSales", 1_000e6, "2015-03-01", "2016-02-29", None, "JPY")]
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    placed = {str(f.period_ending) for f in r.facts if f.partition_id}
    assert placed == {"2016-02-29"}


def test_a_bank_s_segment_totals_still_place_the_lines_revenue_does_not() -> None:
    """E03652 (a regional bank) adds its segments' 経常収益 up to its consolidated 経常収益, so the
    first pass places revenue; its segment profit adds up to the segment total it tags (15,300)
    and not to the consolidated ordinary profit (14,513), and was unplaced until the segment
    totals were read again beside the consolidated figures."""
    html = (
        "<p>3.報告セグメントごとの経常収益、利益又は損失、資産その他の項目の金額に関する情報</p>"
        "<p>当連結会計年度(自 2023年4月1日 至 2024年3月31日)</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "銀行業", "リース業", "合計"),
            ("外部顧客に対する経常収益", "90,000", "11,276", "101,276"),
            ("セグメント利益", "14,000", "1,300", "15,300"),
        )
        + "</table>"
    )
    anchors = [
        sn.Anchor("x:OrdinaryIncomeBNK", 101_276e6, "2023-04-01", "2024-03-31", None, "JPY"),
        sn.Anchor("x:OrdinaryIncome", 14_513e6, "2023-04-01", "2024-03-31", None, "JPY"),
    ]
    totals = [
        sn.Anchor("x:RevenuesFromExternalCustomers", 101_276e6, "2023-04-01", "2024-03-31", None,
                  "JPY"),
        sn.Anchor("x:OrdinaryIncome", 15_300e6, "2023-04-01", "2024-03-31", None, "JPY"),
    ]  # fmt: skip
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES, fallback=totals)
    placed = {(f.metric_code, f.member_code.removeprefix("edinet:")) for f in r.facts
              if f.partition_id}  # fmt: skip
    assert placed == {
        ("revenue", "銀行業"), ("revenue", "リース業"),
        ("operating_income", "銀行業"), ("operating_income", "リース業"),
    }  # fmt: skip


def test_a_second_reading_is_kept_only_where_it_places_more_and_drops_nothing() -> None:
    def fact(member: str, value: float, partition: int = 1) -> SegmentFact:
        return SegmentFact(
            axis="edinet:報告セグメント", member_code=f"edinet:{member}", metric_code="revenue",
            period_type="annual", period_start="2023-04-01", period_ending="2024-03-31",
            value=value, currency="JPY", parent_axis=None, parent_member=None,
            reconciled_to=None, partition_id=partition,
        )  # fmt: skip

    first = [fact("A", 1.0), fact("B", 2.0)]
    assert sn._extends(first, [*first, fact("C", 3.0)])
    assert not sn._extends(first, list(first))
    assert not sn._extends(first, [fact("A", 1.0), fact("C", 3.0)])  # B dropped
    assert not sn._extends(first, [fact("A", 1.0), fact("B", 2.5), fact("C", 3.0)])  # B changed
    assert not sn._extends(first, [*first, fact("C", 3.0, partition=0)])  # kept, not placed


def test_a_mistyped_start_takes_the_one_the_filing_tags() -> None:
    """E31167 (FY2020) prints 「自2019年3月31日 至2020年3月31日」 over tags from 2019-04-01. Kept as
    typed, the year's own revenue and its other lines started on two days, so a line matching no
    tag had no one period to be dated by, and the segments' profit was dropped."""
    html = (
        "<p>3 報告セグメントごとの売上高、利益又は損失、資産その他の項目の金額に関する情報</p>"
        "<p>前連結会計年度(自2019年3月31日 至2020年3月31日)</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "電子デバイス事業", "ネットワーク事業", "合計"),
            ("外部顧客への売上高", "459,972", "61,220", "521,192"),
            ("セグメント利益", "6,996", "7,224", "14,220"),
            ("減価償却費", "1,127", "849", "1,976"),
        )
        + "</table>"
    )
    anchors = [
        sn.Anchor("x:NetSales", 521_192e6, "2019-04-01", "2020-03-31", None, "JPY"),
        sn.Anchor("x:DepreciationOpeCF", 1_976e6, "2019-04-01", "2020-03-31", None, "JPY"),
    ]
    r = sn.read_note(html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert {(str(f.period_start), str(f.period_ending)) for f in r.facts} == {
        ("2019-04-01", "2020-03-31")
    }
    assert {f.value for f in r.facts if f.metric_code == "operating_income"} == {6_996e6, 7_224e6}


def test_a_segment_total_never_takes_a_split_a_consolidated_figure_places() -> None:
    """Sansan (E34960, FY2024) states its adjusted segment profit in the segment table, which adds
    up to the segment total it tags, and beneath the reconciliation its GAAP operating profit by
    segment, which adds up to the company's. Placed as the first table was read, the adjusted
    profit took the year's split and the GAAP one was dropped with its figures."""
    html = (
        "<p>3.報告セグメントごとの売上高、利益または損失、資産その他の項目の金額に関する情報</p>"
        "<p>前連結会計年度(自 2023年6月1日 至 2024年5月31日)</p><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "Sansan/Bill One事業", "Eight事業", "その他", "合計"),
            ("外部顧客への売上高", "29,938", "3,542", "397", "33,878"),
            ("セグメント利益または損失(△)", "2,250", "△461", "△79", "1,709"),
        )
        + "</table><p>(単位:百万円)</p><table>"
        + _rows(
            ("", "Sansan/Bill One事業", "Eight事業", "その他", "連結損益計算書計上額"),
            ("営業利益または損失(△)", "1,980", "△524", "△118", "1,337"),
        )
        + "</table>"
    )
    year = ("2023-06-01", "2024-05-31", None, "JPY")
    anchors = [
        sn.Anchor("x:NetSales", 33_878e6, *year),
        sn.Anchor("x:OperatingIncome", 1_337e6, *year),
    ]
    total = sn.Anchor("x:OperatingIncome", 1_709e6, *year)

    def profit(anchors: list[sn.Anchor]) -> set[tuple[float, bool]]:
        r = sn.read_note(
            html, anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES, fallback=[total]
        )
        out = [
            (f.value, bool(f.partition_id)) for f in r.facts if f.metric_code == "operating_income"
        ]
        assert len(out) == len(set(out))
        return set(out)

    gaap, adjusted = (1_980e6, -524e6, -118e6), (2_250e6, -461e6, -79e6)
    assert profit(anchors) == {(v, True) for v in gaap} | {(v, False) for v in adjusted}
    # Where no table reconciles to the company's own figure, the segment total places the split.
    # Its figures are the ones the table kept unplaced, so none is there twice.
    alone = profit(anchors[:1])
    assert {(v, True) for v in adjusted} <= alone
    assert not {(v, False) for v in adjusted} & alone


_FY25 = "当連結会計年度 (自 2025年1月1日 至 2025年12月31日)"
_FY24 = "前連結会計年度 (自 2024年1月1日 至 2024年12月31日)"
_CHUGAI = (
    ("", _FY25, _FY25, "", _FY24, _FY24),
    ("", "製商品売上高", "その他の 売上収益", "", "製商品売上高", "その他の 売上収益"),
    ("日本", "472,365", "1,426", "", "461,125", "2,790"),
    ("海外", "605,437", "178,712", "", "536,776", "169,920"),
    ("うちスイス", "573,130", "175,461", "", "506,336", "168,491"),
    ("合計", "1,077,803", "180,138", "", "997,901", "172,710"),
)


def _chugai(*rows: tuple[str, ...]) -> str:
    return (
        "<p>2.セグメント情報</p><p>当社グループは、単一の医薬品事業に従事しております。</p>"
        "<table>" + _rows(("売上収益", "(単位:百万円)")) + "</table>"
        "<table>" + _rows(*rows) + "</table>"
    )


def _chugai_anchors() -> list[sn.Anchor]:
    def year(concept: str, value: float, y: int) -> sn.Anchor:
        return sn.Anchor(f"x:{concept}", value * 1e6, f"{y}-01-01", f"{y}-12-31", None, "JPY")

    return [
        year("NetSales", 1_257_941, 2025),
        year("NetSales", 1_170_611, 2024),
        # The company tags each component too, one of them under a name that reads as revenue.
        year("NetSalesOfGoods", 1_077_803, 2025),
        year("OtherNetSales", 180_138, 2025),
    ]


def test_regions_stating_revenue_in_components_are_read_as_their_sum() -> None:
    """中外製薬 (E00932) has one segment and gives its revenue by region, each region in two
    components a year (製商品売上高, その他の売上収益) and under no heading. Neither component is
    the company's revenue: their sum is, so a region's revenue is its two figures added up."""
    r = sn.read_note(_chugai(*_CHUGAI), _chugai_anchors(), VOCABULARY,
                     axis_prefix="edinet:", axes=AXES)  # fmt: skip
    assert {f.axis for f in r.facts} == {"edinet:地域"}
    assert {f.metric_code for f in r.facts} == {"revenue"}
    assert {
        (f.member_code.removeprefix("edinet:"), str(f.period_ending), f.value)
        for f in r.facts if f.partition_id
    } == {
        ("日本", "2025-12-31", 473_791e6),
        ("海外", "2025-12-31", 784_149e6),
        ("日本", "2024-12-31", 463_915e6),
        ("海外", "2024-12-31", 706_696e6),
    }  # fmt: skip
    assert all(f.partition_id for f in r.facts)  # no component is stored beside the sum


@pytest.mark.parametrize(
    "tag",
    [
        None,
        # A figure that is no revenue, and the same revenue tagged for another year.
        sn.Anchor("x:OperatingIncome", 1_257_941e6, "2025-01-01", "2025-12-31", None, "JPY"),
        sn.Anchor("x:NetSales", 1_257_941e6, "2023-01-01", "2023-12-31", None, "JPY"),
    ],
)
def test_components_that_do_not_add_up_to_revenue_stay_unread(tag: sn.Anchor | None) -> None:
    """The sum is accepted only where the filing tags it as that year's revenue."""
    anchors = [a for a in _chugai_anchors() if a.local_name != "NetSales"] + ([tag] if tag else [])
    r = sn.read_note(_chugai(*_CHUGAI), anchors, VOCABULARY, axis_prefix="edinet:", axes=AXES)
    assert r.facts == [] and r.no_kind == 2


def test_an_of_which_row_need_not_be_a_place() -> None:
    """「うち…」 is part of the region above it, so it neither joins the split nor decides what the
    table is a split by."""
    rows = [("うちロシュ向け", *r[1:]) if r[0] == "うちスイス" else r for r in _CHUGAI]
    r = sn.read_note(_chugai(*rows), _chugai_anchors(), VOCABULARY,
                     axis_prefix="edinet:", axes=AXES)  # fmt: skip
    assert {f.member_code.removeprefix("edinet:") for f in r.facts} == {"日本", "海外"}


def test_components_by_business_under_no_heading_stay_unread() -> None:
    """With no heading, only a table of places says what it is a split by."""
    rows = [(("医薬品", *r[1:]) if r[0] == "日本" else r) for r in _CHUGAI]
    r = sn.read_note(_chugai(*rows), _chugai_anchors(), VOCABULARY,
                     axis_prefix="edinet:", axes=AXES)  # fmt: skip
    assert r.facts == []


def test_one_column_a_year_is_not_a_table_of_components() -> None:
    """A region table under no heading with ONE revenue column a year is left as it is read today:
    what it states is already its line, and the heading rule decides it."""
    rows = [(r[0], r[1], "", r[4]) for r in _CHUGAI]
    r = sn.read_note(_chugai(*rows), _chugai_anchors(), VOCABULARY,
                     axis_prefix="edinet:", axes=AXES)  # fmt: skip
    assert r.facts == []
