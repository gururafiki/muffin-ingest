"""China's revenue tables read by their columns, the year a report covers, and the script it is in.

The fixtures are the text items and drawn lines of ten reports' tables, each with the page after it,
as `cn_pdf.page_items` and `page_rules` give them. Re-capture: tests/fixtures/capture.md
(cninfo_columns). Every figure below was read off the page.
"""

from __future__ import annotations

import io
import json
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from typing import cast

import pypdfium2 as pdfium
import pytest

from muffin_ingest.facets import cn_columns, cn_pdf, cn_script
from muffin_ingest.facets.cn_pdf import TextItem

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "cninfo_columns"


def read(
    name: str | tuple[str, ...],
    year: int,
    monkeypatch: pytest.MonkeyPatch,
    changed: Callable[[str], str] = str,
) -> dict[str, dict[str, float]] | None:
    """The placed revenue splits, in millions: way of splitting -> line -> figure. The reports named
    stand one after the other, and `changed` is done to every text on their pages."""
    names = (name,) if isinstance(name, str) else name
    pages = [p for n in names for p in json.loads((FIXTURES / f"{n}.json").read_text())]
    items = [[TextItem(changed(s), x, y, end) for s, x, y, end in p["items"]] for p in pages]
    if cn_script.is_traditional(i.s for i in items[0]):
        items = [[replace(i, s=cn_script.simplified(i.s)) for i in p] for p in items]
    rules = [[cn_pdf.Rule(*r) for r in p["rules"]] for p in pages]
    monkeypatch.setattr(cn_pdf, "page_rules", lambda document, index: rules[index])
    found = cn_pdf._by_columns(items, 120, lambda document, index: items[index], f"{year}-12-31")
    if found is None:
        return None
    out: dict[str, dict[str, float]] = {}
    for f in found.facts:
        if f.metric_code == "revenue" and f.partition_id == 1 and f.parent_member is None:
            axis = out.setdefault(f.axis.removeprefix("cninfo:"), {})
            axis[f.member_code.removeprefix("cninfo:")] = round(f.value / 1e6)
    return out


Splits = dict[str, dict[str, float]]

#: name, year, and the splits its page states, in millions.
PAGES: list[tuple[str, int, Splits]] = [
    # ZTE sets them under `按行业、业务及地区划分的营业收入`.
    ("zte_2025", 2025, {
        "分行业": {"计算机、通信和其他电子设备制造业": 133_896},
        "分产品": {"运营商网络": 62_857, "政企业务": 37_222, "消费者业务": 33_816},
        "分地区": {"中国": 89_734, "亚洲(不含中国)": 17_803, "非洲": 6_935, "欧美及大洋洲": 19_424},
    }),
    # Labels broken over lines: 马钢's `营业收` / `入`, 复星医药's `营业` / `收入`.
    ("maanshan_2025", 2025, {
        "分地区": {"华东": 49_505, "国内其他地区": 22_822, "海外及香港地区": 5_198},
    }),
    # And the next section's heading, `（一）报告期内…`, is no part of the last region's name.
    ("fosun_2024", 2024, {
        "分地区": {"中国大陆": 29_770, "中国大陆以外地区和其他国家": 11_297},
    }),
    # Two pages of the report set side by side on one sheet.
    ("air_china_cargo_2025", 2025, {
        "分行业": {"航空物流业": 22_878},
        "分产品": {"航空货运服务": 16_422, "综合物流解决方案": 4_963, "航空货站服务": 1_398,
                   "其他": 95},
        "分地区": {"中国内地": 3_593, "中国香港、澳门及台湾": 312, "国际": 18_972},
    }),
    # Amounts cut at a line's end: `13,152,331,220` over `.92`.
    ("united_imaging_2025", 2025, {
        "分行业": {"医疗器械行业": 13_152},
        "分产品": {"诊断设备及放射治疗": 11_390, "设备提供维修服务": 1_708, "软件": 55},
        "分地区": {"境内": 9_760, "境外": 3_393},
    }),
    # Traditional characters, and only the sentence over `金額` and `佔比` says what they are of.
    ("haohai_2024", 2024, {
        "分产品": {"医疗美容与创面护理产品": 1_189, "眼科产品": 853, "骨科产品": 454,
                   "防黏连及止血产品": 145, "其他产品": 38},
    }),
    # `总收入合计` stands over the lines and says it here.
    ("guosheng_2024", 2024, {
        "分产品": {"证券经纪业务": 1_086, "证券自营业务": 433, "信用交易业务": 185,
                   "投资银行业务": 37, "资产管理业务": 24, "其他业务": 106},
        "分地区": {"江西省内": 1_479, "江西省外": 392},
    }),
    # The revenue's shares list a product line the table of costs leaves out.
    ("wus_2025", 2025, {
        "分行业": {"PCB": 18_143},
        "分产品": {"印制电路板": 18_143, "房屋销售收入": 3, "物业费收入": 0,
                   "其他业务收入(销售可回收边角料、房屋出租等)": 798},
        "分地区": {"内销": 2_600, "外销": 15_543},
    }),
    # `合计` runs into the note under it, and is the total all the same: taken for a line it made
    # the split twice the revenue, which adds up to itself.
    ("sinopec_2024", 2024, {
        "分行业": {"勘探及开发": 297_249, "炼油": 1_481_502, "营销及分销": 1_714_358,
                   "化工": 523_862, "其他": 1_457_226, "抵销分部间销售": -2_399_635},
    }),
]  # fmt: skip


@pytest.mark.parametrize(("name", "year", "splits"), PAGES, ids=[p[0] for p in PAGES])
def test_a_table_is_found_by_its_figures_and_read_by_its_columns(
    name: str, year: int, splits: Splits, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert read(name, year, monkeypatch) == splits


def test_a_last_row_that_adds_up_the_others_is_their_total(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Whatever it is called. As a line it made 中国石化's split twice its revenue."""
    [(name, year, splits)] = [p for p in PAGES if p[0] == "sinopec_2024"]
    found = read(name, year, monkeypatch, lambda s: "本集团" if s.strip() == "合计" else s)
    assert found == splits


def test_whole_figures_with_no_unit_stated_are_not_read(monkeypatch: pytest.MonkeyPatch) -> None:
    # In yuan by default, they would be a million times too small.
    assert read("sinopec_2024", 2024, monkeypatch, lambda s: s.replace("百万元", "")) is None


def test_the_page_that_splits_the_revenue_most_is_the_one_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A page of highlights often lists one split before the table that has all three.
    found = read(("maanshan_2025", "zte_2025"), 2025, monkeypatch)
    assert found is not None and set(found) == {"分行业", "分产品", "分地区"}


def test_loans_by_region_are_no_revenue(monkeypatch: pytest.MonkeyPatch) -> None:
    # 中信银行 sets its loans under the same `金额` and `占比`, and they add up too.
    assert read("citic_loans_2024", 2024, monkeypatch) is None


def test_customers_and_a_statement_of_fees_are_no_split_of_the_revenue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    [(name, year, splits)] = [p for p in PAGES if p[0] == "sinopec_2024"]

    def renamed(names: dict[str, str]) -> Splits | None:
        def changed(s: str) -> str:
            return names.get(s.strip(), s)

        return read(name, year, monkeypatch, changed)

    # 钱江摩托 FY2011 heads its five largest customers `客户名称`; 兴业银行 lists what its fees
    # brought in, what they cost and what is left. Each adds up to itself.
    assert renamed({"分行业": "客户名称"}) is None
    assert renamed({"分行业": "项目名称"}) == splits
    assert renamed({"炼油": "手续费支出", "化工": "手续费净收入"}) is None
    # A line of either alone is a line.
    one = renamed({"炼油": "手续费支出"})
    assert one is not None and one["分行业"]["手续费支出"] == splits["分行业"]["炼油"]


def _cell(s: str, x: float, y: float, width: float = 60.0) -> cn_columns._Cell:
    return cn_columns._Cell(s, x, x + width, y)


def test_only_an_amount_cut_short_is_joined_to_the_piece_under_it() -> None:
    cut = [[_cell("13,152,331,220", 100, 500)], [_cell(".92", 130, 488, 15)]]
    assert [[c.s for c in ln] for ln in cn_columns._unwrapped(cut)] == [["13,152,331,220.92"]]
    # No amount cut short (a note's number over the next row's); or the piece stands in another
    # column; or it is a row further down.
    for under in (
        [[_cell("1", 100, 500)], [_cell("2,345.67", 100, 488)]],
        [[_cell("13,152,331,220", 100, 500)], [_cell(".92", 200, 488, 15)]],
        [[_cell("13,152,331,220", 100, 500)], [_cell(".92", 130, 470, 15)]],
    ):
        assert cn_columns._unwrapped(under) == under


# ── The year a report covers ───────────────────────────────────────────────────────────────────


def ends(year: int) -> str:
    return f"截至{year}年12月31日止年度，与{year - 1}年12月31日相比"


ENDS = ends(2025)


@pytest.mark.parametrize(
    ("pages", "published", "stated", "year"),
    [
        # The title gives the year before publication: nothing else is looked at.
        ([ends(2023)] * 9, "2026-03-27", "2025-12-31", 2025),
        # 云南铝业's FY2025 cover kept `2021 年年度报告全文` in its header; the pages state 2025.
        (["2021 年年度报告全文 封面", *[ENDS] * 9], "2026-03-27", "2021-12-31", 2025),
        # A correction published years later keeps its own year in every header (山河智能).
        (["2021年年度报告全文 " + ends(2021)] * 6, "2024-10-31", "2021-12-31", 2021),
        # A bank's cover is an image, and the first year a page names is last year's.
        (["", "", *[ENDS] * 8], "2026-03-28", "2024-12-31", 2025),
        # A date in a contract, once, is no year end of the report's.
        ([*[ENDS] * 9, "租赁期至2024年12月31日"], "2026-03-28", None, 2025),
        ([*[ends(2023)] * 9, "租赁期至2024年12月31日"], "2025-11-28", None, 2023),
        # No year as late as the publication's own.
        ([ENDS + "，将于2026年12月31日到期"] * 5, "2026-03-28", None, 2025),
        (["无日期"], "2026-03-28", None, None),
    ],
)
def test_a_report_is_filed_under_the_year_its_pages_state(
    pages: Sequence[str], published: str, stated: str | None, year: int | None
) -> None:
    found = cn_pdf.fiscal_year_end_of(pages, published, stated)
    assert found == (None if year is None else f"{year}-12-31")


# ── The script ─────────────────────────────────────────────────────────────────────────────────


def test_only_a_report_set_in_traditional_characters_is_turned() -> None:
    assert cn_script.is_traditional(["本集團按業務劃分的營業收入"])
    assert not cn_script.is_traditional(["本集团按业务划分的营业收入", "乾照光电"])
    assert not cn_script.is_traditional(["Annual report 2025", ""])
    assert cn_script.simplified("零售銀行業務") == "零售银行业务"
    assert len(cn_script._TRADITIONAL) == len(cn_script._SIMPLIFIED)


def test_the_year_reaches_the_reader_through_its_child() -> None:
    """The day of publication is the child's sixth argument, after two others lanes use."""
    from muffin_ingest.facets import cn_child

    calls: list[Sequence[str]] = []

    def run(command: Sequence[str], **_: object) -> object:
        calls.append(command)
        raise OSError("not run")

    with pytest.MonkeyPatch.context() as patched:
        patched.setattr(subprocess, "run", run)
        with pytest.raises(OSError, match="not run"):
            cn_child.read(b"", published="2026-03-27")
        with pytest.raises(OSError, match="not run"):
            cn_child.read(b"")
    assert list(cast("list[str]", calls[0]))[-3:] == ["", "", "2026-03-27"]
    assert len(calls[0]) - len(calls[1]) == 4


def test_the_note_is_read_beside_tables_only_their_figures_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """顺丰控股 FY2024: its note was read while no form knew its tables, and states its segments;
    its tables state an industry and its products. Reading the one must not end the other."""
    from muffin_ingest.facets import cn_note

    from . import cninfo_note_rules as rules

    def lines(axis: str, *names: str) -> list[cn_pdf.CnSegmentRow]:
        return [cn_pdf.CnSegmentRow(axis, n, 5.0, 4.0) for n in names]

    tables = cn_pdf.facts_from_rows(lines("cninfo:分行业", "物流", "其他"), "2024-12-31")
    segments = cn_pdf.facts_from_rows(lines("cninfo:经营分部", "速运", "同城"), "2024-12-31")
    found = cn_pdf.CnParseResult(tables, 40, "2024-12-31", form="columns")
    monkeypatch.setattr(cn_pdf, "_tables", lambda *_: cn_pdf.CnParseResult([], None, "2024-12-31"))
    monkeypatch.setattr(cn_pdf, "_by_columns", lambda *_: found)
    monkeypatch.setattr(
        cn_note, "read_document", lambda *_a, **_k: cn_note.NoteResult(facts=segments, pages=[220])
    )
    blank = pdfium.PdfDocument.new()
    blank.new_page(595, 842)
    body = io.BytesIO()
    blank.save(body)
    read = cn_pdf.segment_facts_from_pdf(body.getvalue(), note=rules.vocabulary())
    assert {f.axis for f in read.facts} == {"cninfo:分行业", "cninfo:经营分部"}
    assert (read.form, read.page) == ("note", 220)
    # Tables a form did find split the business, and the note stays unread.
    monkeypatch.setattr(cn_pdf, "_tables", lambda *_: replace(found, form=""))
    read = cn_pdf.segment_facts_from_pdf(body.getvalue(), note=rules.vocabulary())
    assert {f.axis for f in read.facts} == {"cninfo:分行业"}
