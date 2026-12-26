"""Hong Kong's segment note, read from an English annual report's PDF (Phase 6c step 10).

The fixtures are pages of real reports from HKEXnews: each page's text, its words with their
positions, and the lines the whole report repeats, as `en_note.open_report` and
`pdf_tables.page_words` gave them on 2026-12-24 (tests/fixtures/capture.md, `en_note`). Every
figure asserted here was read off the page.
  - Tencent FY2025: a sum with no name under `Revenues`, then segments as columns with their year;
  - China Travel FY2013: the note's number printed above the labels, each year on its own page;
  - Geely FY2017: places down the rows, revenue and non-current assets stacked in one table;
  - Cathay FY2025: US dollars beside its Hong Kong dollars, and a segment called `The Company`;
  - WH Group FY2017: three columns a year in its statement, its segments stated for China, the
    U.S., Europe and the group;
  - Greentown FY2025: Chinese beside the English, and a table wider than the page's own gutter;
  - Meituan FY2025: revenue types down the rows of its segment table;
  - China Guangfa Bank FY2020: a bank, whose split is of total operating income;
  - Nexteer FY2020: 2020 over 2019 in one table;
  - Chow Tai Fook FY2026 (its note number beside the figures), Pacific Basin FY2025 (one segment,
    its notes set in two text columns) and BYD Electronic FY2020.
"""

from __future__ import annotations

import ctypes
import json
import re
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import pypdfium2 as pdfium
import pypdfium2.raw as pdfium_c
import pytest

from muffin_ingest.facets import cn_child, en_note
from muffin_ingest.facets import pdf_tables as pt
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.segments import SegmentFact

from . import hkex_note_rules as rules

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
VOCABULARY = rules.vocabulary()


def report(name: str) -> en_note.Report:
    data = json.loads((FIXTURES / "en_note" / f"{name}.json").read_text())
    words = [[pt.Word(*w) for w in page] for page in data["words"]]
    out = en_note.Report(
        data["texts"], lambda i: [pt.page_lines(c) for c in pt.page_columns(words[i])]
    )
    out.running = frozenset(data["running"])
    return out


def read(name: str) -> en_note.Read:
    return en_note.read(
        report(name), VOCABULARY.note, axis_prefix="hkex:", axes=dict(VOCABULARY.axes)
    )


def split(
    found: en_note.Read, axis: str, metric: str, period: str, *, placed: bool = True
) -> dict[str, float]:
    """A split in millions: member -> value."""
    return {
        f.member_code.removeprefix("hkex:"): round(f.value / 1e6)
        for f in found.note.facts
        if (f.axis, f.metric_code, str(f.period_ending)) == (f"hkex:{axis}", metric, period)
        and bool(f.partition_id) == placed
    }


# ── The statement a split is held to ───────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("name", "unit", "revenue"),
    [
        # The parts under `Revenues` and their sum, which is printed with no name.
        ("tencent_fy2025", ("CNY", 1e6), (751_766, 660_257)),
        ("geely_fy2017", ("CNY", 1e3), (92_760_718, 53_721_576)),
        # HK$M, then US$M `for information only`.
        ("cathay_fy2025", ("HKD", 1e6), (116_766, 104_371)),
        # Before fair value adjustments, the adjustments, and the total: the year's last column.
        ("wh_group_fy2017", ("USD", 1e6), (22_379, 21_534)),
        # `Revenue 4 94,398.4 89,656.0`: 4 is the note's number.
        ("chow_tai_fook_fy2026", ("HKD", 1e6), (94_398.4, 89_656.0)),
        ("greentown_fy2025", ("CNY", 1e3), (154_966_177, 158_546_170)),
        ("pacific_basin_fy2025", ("USD", 1e3), (2_081_039, 2_581_552)),
    ],
)
def test_the_statement_states_the_revenue_of_both_years_in_its_unit(
    name: str, unit: tuple[str, float], revenue: tuple[float, float]
) -> None:
    statement = en_note.find_statement(report(name))
    assert statement is not None and statement.unit is not None
    assert (statement.unit.currency, statement.unit.scale) == unit
    assert statement.figures == [("Revenue", revenue[0], 0), ("Revenue", revenue[1], 1)]


@pytest.mark.parametrize(
    ("printed", "unit"),
    [
        # Xinyi Glass FY2007-FY2019 says it once over the statement, in words. Read as full
        # amounts, its split still added up: 16 million for 16 billion (2026-12-24).
        (
            "(All amounts in Hong Kong dollar thousands unless otherwise stated)\nNote 2019 2018",
            ("HKD", 1e3),
        ),
        ("All amounts in US dollar millions unless otherwise stated", ("USD", 1e6)),
        ("(All amounts in Renminbi thousands unless otherwise stated)", ("CNY", 1e3)),
        ("(Expressed in thousands of Hong Kong dollars)", ("HKD", 1e3)),
        ("HK$\u2019000 HK$\u2019000", ("HKD", 1e3)),
        ("(Expressed in Hong Kong dollars)", ("HKD", 1.0)),
    ],
)
def test_a_unit_is_read_in_words_too(printed: str, unit: tuple[str, float]) -> None:
    assert en_note.unit_in(printed) == en_note.Unit(*unit)


def test_a_statement_that_states_no_unit_takes_the_one_most_of_its_notes_state() -> None:
    notes = ["Revenue RMB HK$'000 HK$'000", "Assets HK$'000", "Outlook RMB million", "RMB", "RMB"]
    assert en_note._unit_of_the_notes(notes) == en_note.Unit("HKD", 1e3)
    # A tie says nothing, and a bare currency states no multiple.
    assert en_note._unit_of_the_notes(notes[1:3]) is None
    assert en_note._unit_of_the_notes(["RMB", "RMB"]) is None


def test_figures_whose_unit_nothing_states_are_printed_and_not_stored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert read("tencent_fy2025").note.facts
    monkeypatch.setattr(en_note, "unit_in", lambda text: None)
    found = read("tencent_fy2025")
    assert found.statement is not None and found.statement.unit is None
    assert found.note.facts == []
    assert found.note.printed


def test_a_bank_states_its_total_operating_income_not_a_revenue() -> None:
    found = read("guangfa_bank_fy2020")
    assert found.statement is not None
    assert {c for c, _, _ in found.statement.figures} == {"TotalIncome"}
    assert split(found, "segments", "total_income", "2020-12-31") == {
        "Corporate banking": 13_936,
        "Retail banking": 8_617,
        "Financial market business": 9_550,
        "Others": 389,
    }
    assert not any(f.metric_code == "revenue" for f in found.note.facts)


def test_a_year_end_is_the_statement_s_not_december_by_default() -> None:
    page = report("chow_tai_fook_fy2026")
    assert en_note.fiscal_year_end(page, en_note.find_statement(page)) == (2026, 3, 31)


# ── Segments as columns ────────────────────────────────────────────────────────────────────────


def test_segments_set_as_columns_are_read_for_both_years() -> None:
    found = read("tencent_fy2025")
    assert split(found, "segments", "revenue", "2025-12-31") == {
        "VAS": 369_281,
        "Marketing Services": 144_973,
        "FinTech and Business Services": 229_435,
        "Others": 8_077,
    }
    assert sum(split(found, "segments", "revenue", "2024-12-31").values()) == 660_257
    assert {f.currency for f in found.note.facts} == {"CNY"}


def test_a_note_number_above_the_labels_does_not_hide_the_header() -> None:
    found = read("china_travel_fy2013")
    assert (
        split(found, "segments", "revenue", "2013-12-31")["Tourist attraction operations"] == 1448
    )
    # The table of 2012 is on a page of its own, whose only sign of the year is its period line.
    assert (
        split(found, "segments", "revenue", "2012-12-31")["Tourist attraction operations"] == 1467
    )


def test_the_company_beside_a_total_is_a_segment() -> None:
    assert split(read("cathay_fy2025"), "segments", "revenue", "2025-12-31") == {
        "The Company": 105_631,
        "HK Express": 6_778,
        "Air Hong Kong": 3_222,
        "Airline services": 1_135,
    }


def test_a_metric_stated_section_by_section_is_the_group_s() -> None:
    found = read("wh_group_fy2017")
    # China's 692 / 103 / 23 / (293) comes first and adds up to its own total too; so does Europe's
    # line, the only one named `Reportable segment profit` without its `(loss)`.
    assert split(found, "segments", "operating_income", "2017-12-31") == {
        "Packaged meats": 1_435,
        "Fresh pork": 547,
        "Hog production": 56,
        "Others": -455,
    }
    assert split(found, "segments", "revenue", "2017-12-31")["Packaged meats"] == 11_777


def test_a_table_stacked_by_year_is_read_one_year_at_a_time() -> None:
    found = read("nexteer_fy2020")
    assert split(found, "segments", "total_assets", "2020-12-31")["North America"] == 1_941
    assert split(found, "segments", "total_assets", "2019-12-31")["North America"] == 2_042


# ── A page of two languages ────────────────────────────────────────────────────────────────────


def test_a_table_across_a_bilingual_page_is_not_cut_at_its_gutter() -> None:
    found = read("greentown_fy2025")
    assert split(found, "segments", "revenue", "2025-12-31") == {
        "Property development": 147_190,
        "Hotel operations": 993,
        "Property investment": 298,
        "Project management": 3_066,
        "Others": 3_420,
    }


def test_when_revenue_is_recognised_is_no_split_of_it() -> None:
    found = read("greentown_fy2025")
    members = {f.member_code.removeprefix("hkex:").lower() for f in found.note.facts}
    assert not any("point in time" in m or "over time" in m for m in members)
    # The lines are kept as the page prints them.
    printed = [row[0] for table in found.note.printed for row in table.rows]
    assert "Recognised at a point in time" in printed


@pytest.mark.parametrize(
    ("raw", "kept"),
    [
        ("Revenue\u6536\u5165", "Revenue"),
        ("\u622a\u81f32024\u5e7412\u670831\u65e5\u6b62", None),  # a Chinese date, not 20241231
        ("\u6536\u5165", None),
    ],
)
def test_chinese_is_dropped_with_the_digits_it_dates(raw: str, kept: str | None) -> None:
    word = pt._english(pt.Word(raw, 0.0, 100.0, 0.0, 10.0))
    assert (word.s if word else None) == kept


# ── Lists down the rows ────────────────────────────────────────────────────────────────────────


def test_a_list_down_a_segment_table_is_products_and_its_columns_are_the_segments() -> None:
    found = read("meituan_fy2025")
    assert split(found, "segments", "revenue", "2025-12-31") == {
        "Core local commerce": 260_826,
        "New initiatives": 104_029,
    }
    assert split(found, "products", "revenue", "2025-12-31") == {
        "Delivery services": 96_068,
        "Commission": 105_477,
        "Online marketing services": 51_920,
        "Other services and sales (including interest revenue)": 111_390,
    }


def test_a_table_read_without_its_list_is_kept_with_it() -> None:
    printed = read("meituan_fy2025").note.printed
    table = next(t for t in printed if t.rows[0][1:3] == ["Core local commerce", "New initiatives"])
    assert table.outcome == "read"
    assert "Delivery services" in [row[0] for row in table.rows]
    # Nothing this reader set apart, and none of its own markers, is stored as the page's.
    texts = "\n".join(t.heading for t in printed)
    assert en_note.DOWN_THE_ROWS not in texts
    assert "of table" not in texts


def test_places_down_the_rows_are_geography_each_metric_in_its_own_list() -> None:
    found = read("geely_fy2017")
    revenue = split(found, "geography", "revenue", "2017-12-31")
    assert (revenue["PRC"], sum(revenue.values())) == (92_168, 92_761)
    assets = split(found, "geography", "long_lived_assets", "2017-12-31")
    assert assets == {"Hong Kong, place of domicile": 0, "PRC": 31_442, "Other countries": 107}
    assert not split(found, "segments", "revenue", "2017-12-31")


def test_a_turnover_listed_by_operating_activities_is_the_segments() -> None:
    # Cheung Kong's note never says `segment`.
    line = "Turnover of the Group by operating activities for the year is as follows:"
    assert en_note._SEGMENT.search(line)
    assert not en_note._SEGMENT.search("Net cash generated by operating activities")
    assert (
        next(h.kind for h in VOCABULARY.note.headings if re.search(h.pattern, line)) == "business"
    )


def test_a_company_of_one_segment_has_no_split() -> None:
    found = read("pacific_basin_fy2025")
    assert found.pages
    assert not found.note.facts


# ── Rules a page alone cannot show ─────────────────────────────────────────────────────────────


def grid(names: list[str], rows: list[tuple[str, list[str]]]) -> pt.Grid:
    return pt.Grid(names, [pt.Row(a, b) for a, b in rows], [None] * len(names))


def test_a_period_line_is_a_running_header_only_where_it_is_the_usual_one() -> None:
    usual = "For the year ended 31 December 2025\nNotes to the statements\nbody"
    odd = "For the year ended 31 December 2024\nNotes to the statements\nbody"
    running = en_note._running([usual] * 9 + [odd])
    assert en_note._shape("For the year ended 31 December 2025") in running
    assert en_note._shape("For the year ended 31 December 2024") not in running


def test_a_period_spread_over_the_columns_is_not_in_their_names() -> None:
    assert en_note._without_period(["For Packaged meats", "the Pork", "31 December Others"]) == [
        "Packaged meats", "Pork", "Others",
    ]  # fmt: skip
    assert en_note._without_period(["For ADAS", "Robotics"]) == ["For ADAS", "Robotics"]


def test_a_year_of_several_columns_states_its_total_in_the_last() -> None:
    # Before the biological assets' fair value, that value, and the total, for each year.
    years: list[int | None] = [2024, 2024, 2024, 2023, 2023, 2023]
    revenue = pt.Row("Revenue", ["90", "10", "100", "70", "", "70"])
    assert en_note._pair(pt.Grid([""] * 6, [revenue], years), revenue) == (100, 70)


def test_a_table_is_read_without_its_two_timing_lines() -> None:
    greentown = grid(
        ["Property sales", "Hotel operations", "Total"],
        [("Recognised at a point in time", ["147", "0", "147"]),
         ("Recognised over time", ["0", "11", "11"]),
         ("Revenue from contracts with customers", ["147", "11", "158"])],
    )  # fmt: skip
    blocks, changed = en_note._read_as([greentown], 2025, {158.0}, VOCABULARY.note)
    table = blocks[-1]
    assert isinstance(table, pt.Grid)
    assert [r.label for r in table.rows] == ["Revenue from contracts with customers"]
    assert changed == [greentown]


def test_a_table_is_read_up_to_the_group_s_own_total() -> None:
    # Continuing segments, their total, a discontinued one, and a total the statement never states.
    names = ["Retail", "Wholesale", "Total for continuing operations", "Broking", "Total"]
    jeweller = grid(names, [("Segment revenue", ["198", "20", "218", "13", "231"])])
    blocks, changed = en_note._read_as([jeweller], 2021, {218.0, 150.0}, VOCABULARY.note)
    table = blocks[-1]
    assert isinstance(table, pt.Grid)
    assert (table.names, table.rows[0].cells) == (
        ["Retail", "Wholesale", "Total"],
        ["198", "20", "218"],
    )
    assert changed == [jeweller]  # printed whole
    # Where the statement states the last total, every column is the group's.
    assert en_note._read_as([jeweller], 2021, {231.0}, VOCABULARY.note) == ([jeweller], [])
    names = ["Retail", "Wholesale", "Total segments", "Other", "Total"]
    whole = grid(names, [("Segment revenue", ["198", "20", "218", "0", "218"])])
    assert en_note._read_as([whole], 2021, {218.0}, VOCABULARY.note) == ([whole], [])


def test_one_timing_line_alone_is_the_revenue() -> None:
    chervon = grid(
        ["Power tools", "Outdoor", "Total"],
        [("Revenue from external customers", []), ("Point in time", ["6", "10", "16"])],
    )
    blocks, changed = en_note._read_as([chervon], 2025, {16.0}, VOCABULARY.note)
    assert blocks == [chervon]
    assert not changed


def test_a_list_of_the_statement_s_lines_is_no_list_of_products() -> None:
    lines = grid(
        ["Smelting", "Coal", "Total"],
        [("Sales to external customers", ["6", "10", "16"]), ("Other income", ["1", "1", "2"]),
         ("Total", ["7", "11", "18"])],
    )  # fmt: skip
    assert not en_note._lists_within(lines, 2025, {18.0}, VOCABULARY.note)


def test_a_product_split_repeating_the_segments_is_dropped() -> None:
    segments = [f for f in read("tencent_fy2025").note.facts if f.metric_code == "revenue"]
    products = [replace(f, axis="hkex:products") for f in segments]
    # 2024's differs in one figure, so it says something of its own.
    other = next(f for f in products if str(f.period_ending) == "2024-12-31" and f.partition_id)
    products = [replace(f, value=f.value + 1e6) if f is other else f for f in products]
    kept = en_note._once([*segments, *products], VOCABULARY.axes)
    assert [f for f in kept if f.axis == "hkex:segments"] == segments
    periods = {str(f.period_ending) for f in kept if f.axis == "hkex:products"}
    assert periods == {"2024-12-31"}


# ── The child process ──────────────────────────────────────────────────────────────────────────


def test_a_pdf_is_read_in_its_own_process() -> None:
    """Two pages of Tencent's own PDF: the whole path, from its bytes."""
    answer = cn_child.read(
        (FIXTURES / "hkex" / "tencent_two_pages.pdf").read_bytes(),
        note=VOCABULARY.note,
        english=cn_child.English("hkex:", VOCABULARY.axes),
    )
    assert not isinstance(answer, cn_child.Unreadable), answer
    assert answer.period_ending == "2025-12-31"
    placed = {f.member_code: f.value for f in answer.facts
              if f.metric_code == "revenue" and str(f.period_ending) == "2025-12-31"}  # fmt: skip
    assert sum(placed.values()) == 751_766e6
    assert answer.tables


def test_an_english_report_needs_its_vocabulary() -> None:
    answer = cn_child.read(b"%PDF-", english=cn_child.English("hkex:", {}))
    assert isinstance(answer, cn_child.Unreadable)


# ── A kind of split still missing is looked for again (2026-12-24) ─────────────────────────────


def test_a_group_of_rows_is_one_segment_where_its_lines_share_their_names() -> None:
    """Sun Hung Kai: `Property development` over Hong Kong and Mainland, `Property rental` over the
    same two and Singapore, each closed by a sum with no name."""
    found = read("sun_hung_kai_fy2026")
    segments = {
        "Property development": 48_519, "Property rental": 20_070, "Hotel operations": 4_545,
        "SmarTone (Telecommunications)": 6_604, "Transport infrastructure and logistics": 3_656,
        "SUNeVision (Data centre)": 3_117, "Other businesses": 7_683,
    }  # fmt: skip
    assert split(found, "segments", "revenue", "2026-06-30") == segments
    # The results end at their own total: tax and fair value under it are no segments.
    results = split(found, "segments", "operating_income", "2026-06-30")
    assert sum(results.values()) == 26_309
    assert results.keys() == segments.keys()
    # Printed whole, the lines of each group with it.
    printed = [r[0] for t in found.note.printed for r in t.rows]
    assert {"Hong Kong", "Mainland", "Net finance costs"} <= set(printed)


def test_places_under_a_metric_are_its_lines_and_its_sum_is_the_segments() -> None:
    """Hang Lung: `2025` once over leasing, hotels, sales and total; `Revenue` over two places."""
    found = read("hang_lung_fy2025")
    assert split(found, "segments", "revenue", "2025-12-31") == {
        "Property Leasing": 9_389, "Hotels": 297, "Property Sales": 264,
    }  # fmt: skip
    assert split(found, "segments", "revenue", "2024-12-31") == {
        "Property Leasing": 9_515, "Hotels": 189, "Property Sales": 1_538,
    }  # fmt: skip
    assert split(found, "geography", "revenue", "2025-12-31") == {
        "Chinese Mainland": 6_770, "Hong Kong": 3_180,
    }  # fmt: skip


def test_a_column_called_other_segments_is_a_segment() -> None:
    """Hong Kong and China Gas: `Other segments` says nothing about sales between segments."""
    assert split(read("hk_china_gas_fy2025"), "segments", "revenue", "2025-12-31") == {
        "Hong Kong": 11_509, "Chinese mainland": 41_490, "Green Fuels": 396, "Property": 64,
        "Other segments": 867,
    }  # fmt: skip


def test_a_note_in_millions_under_a_statement_in_thousands() -> None:
    """Shangri-La: held to the total its own table prints, before what the segments sell each
    other, and stored in full amounts."""
    assert split(read("shangri_la_fy2025"), "segments", "revenue", "2025-12-31") == {
        "Hotel properties": 1_974, "Hotel management and related services": 259,
        "Investment properties": 140, "Property development for sale": 9, "Other business": 14,
    }  # fmt: skip


def test_lines_of_one_name_under_two_headings_keep_their_heading() -> None:
    found = split(read("wynn_macau_fy2025"), "products", "revenue", "2025-12-31")
    assert found["Wynn Palace \u2013 Casino"] == 15_101
    assert found["Wynn Macau \u2013 Casino"] == 9_317
    assert len(found) == 8


def test_a_revenue_note_that_never_says_segment_is_read() -> None:
    """China Communications Services: `4. Revenues`, on a page `note_pages` does not choose."""
    pages = report("china_comm_services_fy2025")
    statement = en_note.find_statement(pages)
    assert statement is not None
    assert en_note.note_pages(pages, statement) == []
    assert en_note.revenue_pages(pages, statement) == [1]
    lines = split(read("china_comm_services_fy2025"), "products", "revenue", "2025-12-31")
    assert sorted(lines.values()) == [31_640, 44_061, 74_391]


def test_a_service_under_two_timings_is_added_up() -> None:
    """Sunac Services: community living 204,820 over time and 185,389 at a point in time."""
    assert split(read("sunac_services_fy2025"), "products", "revenue", "2025-12-31") == {
        "Property management and operational services": 6_364, "Community living services": 390,
        "Value-added services to non-property owners": 62,
    }  # fmt: skip


def test_what_the_reader_supplies_is_never_kept_as_printed() -> None:
    """Nor a list it put together, nor a heading it gave a table that has none."""
    printed = read("sunac_services_fy2025").note.printed
    assert not any("Supplied" in t.heading for t in printed)
    assert not any("390,209" in cell for t in printed for row in t.rows for cell in row)
    assert any("204,820" in cell for t in printed for row in t.rows for cell in row)


def test_a_printed_total_vouches_only_for_the_column_that_has_the_name() -> None:
    """CITIC Pacific FY2010: `Group total` and `Segment profit/(loss)` both come to 12,367."""
    results = split(read("citic_fy2010"), "segments", "operating_income", "2010-12-31")
    assert results["Special steel"] == 2_891  # 2,898 before the segments' allocations
    assert sum(results.values()) == 12_367


def test_a_list_that_adds_up_as_printed_is_not_folded() -> None:
    # Sun Hung Kai FY2008: `Property` over sales and rental, names of their own.
    lines = grid(
        ["Segment Revenue", "Segment Results"],
        [("Property", []), ("Property sales", ["7,040", "4,263"]),
         ("Rental income", ["6,927", "4,976"]), ("", ["13,967", "9,239"]),
         ("Hotel operation", ["1,010", "289"]), ("Segment total", ["14,977", "9,528"]),
         ("Net finance costs", ["", "(705)"])],
    )  # fmt: skip
    assert en_note._read_as([lines], 2008, {14_977.0}, VOCABULARY.note) == ([lines], [])
    blocks, changed = en_note._read_as([lines], 2008, {14_977.0}, VOCABULARY.note, folded=True)
    table = blocks[-1]
    assert isinstance(table, pt.Grid)
    assert [r.label for r in table.rows] == ["Property", "Hotel operation", "Segment total"]
    assert changed == [lines]


def test_two_revenue_lines_are_no_group() -> None:
    # China Resources Cement: external and inter-segment sales, whose sum is before eliminations.
    lines = grid(
        ["Cement", "Concrete", "Total"],
        [("Segment revenue", []), ("External sales", ["10", "5", "15"]),
         ("Inter-segment sales", ["2", "0", "2"]), ("", ["12", "5", "17"])],
    )  # fmt: skip
    assert en_note._folded(lines, VOCABULARY.note) is lines
    lines.rows[0] = pt.Row("Year ended 31 December 2025", [])
    assert en_note._folded(lines, VOCABULARY.note) is lines


def test_a_share_of_the_total_is_no_column_of_figures() -> None:
    listed = pt.Grid(
        ["", "% of total", "Zero"],
        [pt.Row("Asia", ["10", "67%", "\u2013"]), pt.Row("Europe", ["5", "33%", "\u2013"])],
        [2025, 2025, None],
    )
    kept = en_note._without_shares(listed)
    assert (kept.names, kept.rows[0].cells) == (["", "Zero"], ["10", "\u2013"])


# ── Finding the statement (2026-12-24) ─────────────────────────────────────────────────────────

STATEMENT = (
    "Revenue 4 6,218.0 4,479.2\nCost of sales (3,000.0) (2,000.0)\nGross profit 3,218.0 2,479.2\n"
    "Profit before income tax 1,000.0 900.0\nIncome tax expense (200.0) (100.0)\n"
    "Profit for the year 800.0 800.0"
)


def pages(*texts: str) -> en_note.Report:
    return en_note.Report(list(texts), lambda i: [])


def test_a_report_s_list_of_its_sections_does_not_name_its_pages() -> None:
    """MMG prints `Management Discussion and Analysis` over every page."""
    tabs = "Highlights\nDiscussion and Analysis Directors Report\n"
    title = "CONSOLIDATED INCOME STATEMENT\n"
    whole = pages(tabs + title + STATEMENT, *[f"{tabs}Note {n} body" for n in range(20)])
    assert en_note._statement_rank(whole.texts[0]) is None
    assert en_note._statement_rank(whole.without_tabs(0)) == 0
    # Over a few pages it is their own title.
    few = pages(tabs + title + STATEMENT, *[f"{tabs}body"] * 3, *["Notes body"] * 20)
    assert en_note._statement_rank(few.without_tabs(0)) is None


def test_the_notes_running_title_still_says_they_are_notes() -> None:
    title = "Notes to the Consolidated Financial Statements\n"
    whole = pages(title + STATEMENT, *[f"{title}Note {n} body" for n in range(20)])
    assert en_note._statement_rank(whole.without_tabs(0)) is None


@pytest.mark.parametrize(
    "before",
    [
        "16. PRINCIPAL SUBSIDIARIES WITH MATERIAL INTERESTS\n",  # a subsidiary's own
        "Summarised Consolidated Statements of Financial Position\n",
    ],
)
def test_a_subsidiary_s_statement_in_a_note_is_not_the_group_s(before: str) -> None:
    title = "Consolidated income statement\n"
    assert en_note._statement_rank(title + STATEMENT) == 0
    assert en_note._statement_rank(before + title + STATEMENT) is None


def test_a_page_discussing_the_statement_ranks_after_it() -> None:
    title = "Consolidated statement of profit or loss\n"
    discussed = "The review refers to the group of companies controlled by Prada. " * 6 + "\n"
    assert en_note._statement_rank(discussed + title + STATEMENT) == 1


#: How a mainland company's statement opens: its costs under a numeral, its profit on the next page,
#: and a bank's lines printed empty (TravelSky FY2025).
CHINESE_FORM = """For the year ended December 31, 2025
Items Notes Year 2025 Year 2024
I. Total operating income 8,765,840,085.25 8,823,023,320.85
Including: Operating income 5.43 8,765,840,085.25 8,823,023,320.85
Interest income
Earned premium
Fees and commission income
II. Total operating costs 6,333,077,981.40 6,453,463,540.66
Including: Operating costs 5.43 4,306,843,626.08 4,309,889,220.28
Taxes and surcharges 111,111,111.11 101,101,101.10
"""


def test_a_statement_whose_profit_is_on_the_next_page_is_the_group_s() -> None:
    """The parent company's was read instead: its costs are named without `Total`, so it looked
    like a statement and the group's did not, and TravelSky's revenue was 6.9 bn, not 8.8 bn."""
    assert en_note._statement_rank("CONSOLIDATED STATEMENT OF PROFIT OR LOSS\n" + CHINESE_FORM) == 0


def test_a_bank_s_statement_prints_figures_beside_its_lines() -> None:
    assert not en_note._is_a_bank_s(CHINESE_FORM)
    assert en_note._is_a_bank_s("Interest income 5 120 110\nFee and commission income 6 30 28\n")
    # A line's figures can come on the next one.
    assert en_note._is_a_bank_s("Interest income\n120 110\nCommission and fee income\n(30) (28)\n")
    assert not en_note._is_a_bank_s("Interest income 5 120 110\nFee and commission income\nTax 3\n")


def test_the_group_s_currency_is_the_one_most_lines_are_printed_in() -> None:
    """Shenzhen International sets renminbi left of its line names, for reference: they are read
    as part of the names, and one stray figure made renminbi the group's own."""
    grid = pt.Grid(
        ["RMB\u2019000", "NOTES", "HKD\u2019000", "HKD\u2019000"],
        [pt.Row("15,000,125 Revenue", ["", "29", "16,345,347", "15,570,615"]),
         pt.Row("3,154,195 Gross profit", ["", "", "3,437,066", "3,557,957"]),
         pt.Row("", ["2,701,881", "", "2,944,188", "3,687,004"])],
        [2025, None, 2025, 2024],
    )  # fmt: skip
    assert en_note._reported(grid) == [1, 2, 3]
    assert en_note._statement_figures([grid]) == [
        ("Revenue", 16_345_347.0, 0), ("Revenue", 15_570_615.0, 1),
    ]  # fmt: skip
    # As full as each other, the first printed is the group's (Cathay).
    both = pt.Grid(["HK$M", "US$M"], [pt.Row("Revenue", ["78", "10"])], [2025, 2025])
    assert en_note._reported(both) == [0]


def test_a_year_may_be_written_year_2025() -> None:
    header = line(100, ("Year", 200, 220), ("2025", 222, 242), ("FY", 280, 292), ("2024", 294, 314))
    bounds = [180.0, 260.0, 330.0]
    assert pt._years_over(header, bounds) == [2025, 2024]
    named = line(
        100, ("Year", 200, 220), ("Total", 222, 242), ("Year", 280, 292), ("2024", 294, 314)
    )
    assert pt._years_over(named, bounds) is None


def test_a_label_wrapped_under_the_column_names_does_not_part_them_from_the_figures() -> None:
    """China Lesso's first row is named over two lines, the first long enough for a sentence."""
    long = [(w, 50 + 22 * n, 70 + 22 * n) for n, w in enumerate(
        ("Sale", "of", "goods", "relating", "to", "building", "materials"))]  # fmt: skip
    table = [
        line(700, ("Southern", 260, 295), ("Outside", 330, 362)),
        line(688, ("China", 270, 295), ("China", 338, 362)),
        line(676, *long),
        line(664, ("and", 50, 65), ("home", 68, 90), ("10,376", 265, 295), ("1,797", 338, 362)),
        line(652, ("Logistics", 50, 90), ("31", 285, 295), ("7", 357, 362)),
    ]
    grids = [b for b in pt.page_blocks(table) if isinstance(b, pt.Grid)]
    assert [g.names for g in grids] == [["Southern China", "Outside China"]]
    assert grids[0].rows[-1].cells == ["31", "7"]


def conch_venture() -> pt.Grid:
    """Its products: a subtotal within the contracts with customers, and one line outside them."""
    return pt.Grid(
        ["", ""],
        [pt.Row("By major products", []), pt.Row("Waste solutions", []),
         pt.Row("Construction", ["975", "2,693"]), pt.Row("Operation", ["3,689", "3,239"]),
         pt.Row("Subtotal", ["4,664", "5,932"]), pt.Row("Port logistics", ["182", "209"]),
         pt.Row("Total revenue from contracts", ["4,846", "6,141"]),
         pt.Row("Finance income", ["214", "224"]), pt.Row("Total revenue", ["5,060", "6,365"])],
        [2025, 2024],
    )  # fmt: skip


def test_a_split_that_stops_short_gives_way_to_one_of_as_many_lines_that_does_not() -> None:
    """Conch Venture's seven products come to its revenue, and the six before finance income do not.
    Greentown Service's three services stop at its contracts with customers too, but the list that
    reaches its revenue has two lines, one of them the three together."""
    conch = split(read("conch_venture_fy2024"), "products", "revenue", "2024-12-31")
    assert sorted(conch.values()) == [102, 182, 214, 290, 818, 975, 3_689]
    assert split(read("greentown_service_fy2025"), "products", "revenue", "2025-12-31") == {
        "Property services": 13_644, "Community living services": 2_715,
        "Consulting services": 2_764,
    }  # fmt: skip


def test_a_list_under_a_sentence_that_names_another_kind_is_read() -> None:
    assert split(read("cd_international_fy2025"), "segments", "revenue", "2025-12-31") == {
        "Property development": 132_362, "Property management and other services": 4_427,
    }  # fmt: skip


def stated(name: str) -> tuple[en_note.Unit | None, list[tuple[str, float, int]]]:
    statement = en_note.find_statement(report(name))
    assert statement is not None
    return statement.unit, statement.figures


def test_a_multiple_stated_over_the_statement_holds_for_a_bare_currency() -> None:
    """KE Holdings heads its columns `RMB` under `(All amounts in thousands ...)` and prints the
    older year first, beside a `Note` column. Read as full amounts and as `DECEMBER 31, 2024`, its
    2022 segments were stored as 2023's, 1,000 times too small."""
    assert stated("ke_holdings_fy2025") == (
        en_note.Unit("CNY", 1000.0), [("Revenue", 94_580_205.0, 0), ("Revenue", 93_457_498.0, 1)],
    )  # fmt: skip
    assert read("ke_holdings_fy2025").year_end == (2025, 12, 31)


@pytest.mark.parametrize(
    ("printed", "unit"),
    [
        ("HK$\u02bc000", ("HKD", 1e3)),  # a modifier letter (Dah Sing Financial)
        ("RMB\u2032000", ("CNY", 1e3)),  # a prime
        ("(All amounts in RMB Yuan thousands unless otherwise stated)", ("CNY", 1e3)),
        ("(All amounts in RMB Yuan unless otherwise stated)", ("CNY", 1.0)),  # Hainan Meilan
    ],
)
def test_a_multiple_is_read_however_it_is_set(printed: str, unit: tuple[str, float]) -> None:
    """Guangzhou R&F and Dah Sing were read as full amounts: 1,000 times too small, every split
    adding up."""
    assert en_note.unit_in(printed) == en_note.Unit(*unit)


def test_a_bank_s_insurance_and_a_company_s_operating_income_are_no_revenue() -> None:
    insurance, income = ("Revenue", 3_389.0, 0), ("TotalIncome", 77_019.0, 0)
    both = [insurance, income]
    assert en_note._of_one_kind(both, bank=True, insurance=True) == [income]  # BOC Hong Kong
    assert en_note._of_one_kind(both, bank=True, insurance=False) == both
    # An insurer has no other revenue to add up to.
    assert en_note._of_one_kind([insurance], bank=True, insurance=True) == [insurance]
    # `OPERATING INCOME` under `NET REVENUES` is a profit (Melco International); alone, it is a
    # Chinese statement's revenue.
    assert en_note._of_one_kind(both, bank=False, insurance=False) == [insurance]
    assert stated("melco_fy2025")[1] == [("Revenue", 40_240_892.0, 0), ("Revenue", 36_172_972.0, 1)]
    assert en_note._of_one_kind([income], bank=False, insurance=False) == [("Revenue", 77_019.0, 0)]


def test_a_statement_of_the_group_and_the_company_states_the_group_s_two_years_first() -> None:
    """Hainan Meilan: `Consolidated | Consolidated | Company | Company`, after two note numbers."""
    names = ["Consolidated", "Consolidated", "Company", "Company"]
    cells = ["2,170,988,338", "2,085,679,527", "1,993,393,631", "1,935,036,408"]
    row = pt.Row("Revenue", cells)
    group = (2_170_988_338.0, 2_085_679_527.0)
    years: list[int | None] = [2024, 2023, 2024, 2023]
    assert en_note._pair(pt.Grid(names, [row], years), row) == group
    # As it is printed, its column names stand above the page's own table.
    bare = pt.Row("Revenue", ["1", "1", *cells])
    grid = pt.Grid([""] * 6, [bare], [None] * 6)
    assert en_note._pair(grid, bare, company=True) == group
    assert stated("hainan_meilan_fy2024") == (
        en_note.Unit("CNY", 1.0), [("Revenue", group[0], 0), ("Revenue", group[1], 1)],
    )  # fmt: skip
    # Two columns a year of one company state the year's total in its last one (WH Group).
    assert en_note._pair(grid, bare) == (2_085_679_527.0, 1_935_036_408.0)


def test_revenue_printed_only_in_parts_is_their_sum() -> None:
    """Far East Horizon opens with three kinds of revenue and no total."""

    def revenue(*rows: tuple[str, str, str]) -> list[tuple[str, float, int]]:
        grid = pt.Grid(["", ""], [pt.Row(n, [a, b]) for n, a, b in rows], [2025, 2024])
        return en_note._statement_figures([grid])

    leases = ("Revenue from operating leases", "6,404,311", "6,350,698")
    contracts = ("Revenue from contracts with customers", "7,747,860", "10,353,429")
    interest = ("Interest income", "21,807,366", "21,182,108")
    costs = ("Cost of sales", "(18,925,110)", "(20,734,304)")
    assert revenue(interest, leases, contracts, costs) == [
        ("Revenue", 35_959_537.0, 0), ("Revenue", 37_886_235.0, 1),
    ]  # fmt: skip
    # One kind that is not the customers' is still the statement's revenue.
    assert revenue(leases, costs)[0] == ("Revenue", 6_404_311.0, 0)
    # A total below them is the revenue, whatever they add up to.
    less = ("Total revenue", "14,000,000", "16,000,000")
    assert revenue(leases, contracts, less, costs)[0] == ("Revenue", 14_000_000.0, 0)
    for name in ("Total revenue", "Revenue", ""):
        total = (name, "14,152,171", "16,704,127")
        assert max(v for _, v, _ in revenue(leases, contracts, total, costs)) < 17e6
    # A line below their total is one more of them (MTR's property development), and one may be
    # called `other businesses`.
    other = ("Revenue from other businesses", "1,990", "2,174")
    rail = ("Revenue from transport operations", "19,490", "18,201")
    homes = ("Revenue from property development", "60", "6,996")
    so_far, whole = ("", "21,480", "20,375"), ("", "21,540", "27,371")
    assert revenue(rail, other, so_far, homes, whole, costs) == [
        ("Revenue", 21_540.0, 0), ("Revenue", 27_371.0, 1),
    ]  # fmt: skip
    # The total stands even where a line above it was not read.
    assert revenue(rail, homes, so_far, costs)[0] == ("Revenue", 21_480.0, 0)
    # One kind alone is the whole.
    assert revenue(contracts, costs)[0] == ("Revenue", 7_747_860.0, 0)


@pytest.mark.parametrize(
    "name",
    [
        "Revenue 5/6",  # China Modern Dairy
        "Revenue 6&14",  # CIMC Enric
        "Revenue 4, 7(a)",
        "Sales of milk produced",
        "Income from digital assets and blockchain platform business",  # OSL
        "Fee income",  # Value Partners
        "Revenue and income from principal activities",  # Linklogis
        "Revenue \u2014 Goods and services",  # China Power
    ],
)
def test_the_first_line_of_a_statement_is_its_revenue_whatever_it_is_called(name: str) -> None:
    costs = pt.Row("Income from associates", ["78", "9"])
    grid = pt.Grid(["", ""], [pt.Row(name, ["4,956", "4,783"]), costs], [2025, 2024])
    assert en_note._statement_figures([grid]) == [("Revenue", 4_956.0, 0), ("Revenue", 4_783.0, 1)]


def test_a_page_is_judged_by_its_own_title() -> None:
    title = "CONSOLIDATED STATEMENT OF PROFIT OR LOSS\n"
    # A line of the statement names the parent's (China Lilang, China Meidong).
    line = "Exchange differences on translation of financial\nstatements of the Company 20 (78)\n"
    assert en_note._statement_rank(title + line + STATEMENT) == 0
    assert en_note._statement_rank(title + "STATEMENTS OF THE COMPANY\n" + STATEMENT) is None
    # `1 Segment Information` prints a revenue and an operating profit too (VTech).
    assert en_note._statement_rank("1 Segment Information\n" + STATEMENT) is None
    # A company without subsidiaries has a statement of its own, after any group's (Beijing Capital
    # International Airport), and its second page is not where it starts.
    airport = "Revenues\nAeronautical 5 4,088 5,309\nOther 5 6,721 5,953\n10,810 11,262\n" + (
        "Operating expenses\nStaff costs 24 (703) (701)\nUtilities (613) (657)\n"
    )
    own = "STATEMENT OF COMPREHENSIVE INCOME"
    assert en_note._statement_rank(f"{own}\n{airport}") == 3
    assert en_note._statement_rank(f"{own} (CONTINUED)\n{airport}") is None
    assert en_note._statement_rank(airport) is None
    # Harbin Electric's first page prints costs and no profit.
    form = CHINESE_FORM.replace("II. Total operating costs", "2. Total cost").replace(
        "Operating costs", "operating cost"
    )
    assert en_note._statement_rank("CONSOLIDATION INCOME STATEMENTS\n" + form) == 0


def test_the_unit_over_the_facing_page_holds_for_the_statement() -> None:
    """CIMC's own page names a currency, for its earnings per share."""
    over = (
        "For the year ended 31 December 2012\n(All amounts in RMB\u2019000 unless otherwise stated)"
    )
    assert en_note._unit_over(over) == en_note.Unit("CNY", 1e3)
    assert en_note._unit_over("(All amounts in RMB unless otherwise stated)") is None
    assert en_note._unit_over("a loan of RMB\u2019000 5,000") is None
    assert stated("cimc_fy2012") == (
        en_note.Unit("CNY", 1e3),
        [("Revenue", 54_334_057.0, 0), ("Revenue", 64_125_053.0, 1)],
    )


def test_what_is_sold_may_split_only_the_contracts_with_customers() -> None:
    """Far East Horizon: 7.7 of its 36.0 bn, beside its interest and its leases. Its segments split
    the whole, and are not to be held to a part."""
    found = read("far_east_horizon_fy2025")
    assert found.statement is not None
    assert found.statement.figures[0] == ("Revenue", 35_959_537.0, 0)
    assert found.statement.customers[0] == ("Revenue", 7_747_860.0, 0)
    # Where that line is the whole revenue there is no part to split.
    row = pt.Row("Revenue from contracts with customers", ["8", "7"])
    grid = pt.Grid(["", ""], [row], [2025, 2024])
    assert en_note._customers([grid], [("Revenue", 8.0, 0)], company=False) == []

    sold = split(found, "products", "revenue", "2025-12-31")
    assert sorted(sold.values()) == [8, 184, 219, 719, 868, 2_194, 3_557]
    assert sum(split(found, "segments", "revenue", "2025-12-31").values()) == 35_785


def test_what_the_first_wide_read_found() -> None:
    """Reports the rules above had made worse, found by reading every stored one twice."""
    # CK Hutchison: `38,934` under its associates' and ventures' profits is no total of revenue.
    assert stated("ck_hutchison_fy2025")[1][0] == ("Revenue", 280_036.0, 0)
    # Bank of East Asia: `... with special risks associated with` ends the text over the table.
    places = split(read("east_asia_fy2025"), "geography", "total_income", "2025-12-31")
    assert places == {
        "Hong Kong": 13_932, "Chinese Mainland": 4_906,
        "Other Asian Countries and Regions": 730, "Others": 1_880,
    }  # fmt: skip
    # Shangri-La: a subtotal of two groups is none of the lines that add up to the total.
    hotels = split(read("shangri_la_fy2019"), "segments", "revenue", "2018-12-31")
    assert sorted(hotels.values()) == [1, 83, 128, 230, 2_207]


def test_a_statement_no_column_holds_is_read_from_its_text() -> None:
    """CLP FY2017 sets its profit or loss beside its other comprehensive income, and the reader took
    the revenue of the Scheme of Control (39,259) from a later page."""
    unit, figures = stated("clp_fy2017")
    assert unit == en_note.Unit("HKD", 1e6)
    assert figures == [("Revenue", 92_073.0, 0), ("Revenue", 79_434.0, 1)]
    older_first = "2016 2017\nHK$M HK$M\nTurnover 2, 3 79,434 92,073\nRevenue growth 4 5\n"
    assert en_note._figures_in_text(older_first) == figures
    # Only the line itself: not a sentence, a share or a later total.
    prose = "2017 2016\nRevenue grew by 12,639 79,434\nRevenue (%) 100.0 100.0 100.0\n"
    assert en_note._figures_in_text(prose) == []


def test_figures_beside_the_years_columns_are_still_the_years() -> None:
    """Rusal sets the parts of its gross profit left of each year's column."""
    assert stated("rusal_fy2017")[1] == [("Revenue", 9_969.0, 0), ("Revenue", 7_983.0, 1)]
    revenue = pt.Row("REVENUE", ["9,969", "", "7,983", ""])
    gross = pt.Row("GROSS PROFIT", ["", "2,786", "", "1,953"])
    years: list[int | None] = [None, 2017, None, 2016]
    grid = pt.Grid(["", "USD MILLION", "", "USD MILLION"], [revenue, gross], years)
    assert en_note._pair(grid, revenue) == (9_969.0, 7_983.0)
    assert en_note._pair(grid, gross) == (2_786.0, 1_953.0)


def test_a_list_down_a_segment_table_may_hold_a_loss() -> None:
    """Guotai Junan: `Other loss` (17,888) among the lines its five segments share. The list was not
    known for one, so its lines were served as the segments and the segments not at all."""
    note = read("guotai_junan_fy2025")
    assert split(note, "segments", "revenue", "2025-12-31") == {
        "Wealth Management": 1_854, "Institutional Investor Services": 1_866,
        "Corporate Finance Services": 740, "Investment Management": 1_770, "Others": -18,
    }  # fmt: skip
    assert split(note, "products", "revenue", "2025-12-31") == {
        "Commission and fee income": 1_527, "Interest income": 2_390,
        "Net trading and investment income": 2_313, "Other loss": -18,
    }  # fmt: skip


def test_a_subtotal_is_no_line_of_the_list_it_stands_in() -> None:
    """XD sets a `Subtotal` of its two kinds of game among the four lines of its revenue."""
    assert split(read("xd_fy2019"), "products", "revenue", "2019-12-31") == {
        "Online Games (free-to-play)": 2_320, "Premium Games (pay-to-play)": 56,
        "Information service revenue": 459, "Others": 4,
    }  # fmt: skip


def test_a_table_of_one_total_holds_no_list() -> None:
    """Yuexiu Property's assets by segment are one row, and it is a total."""
    rows = [
        ("As at 31 December 2025", []),
        ("Total reportable segments\u2019 assets", ["310", "6", "316"]),
        ("Total reportable segments\u2019 assets include:", []),
    ]
    table = grid(["Property development", "Property management", "Group"], rows)
    assert en_note._lists_within(table, 2025, {316.0}, VOCABULARY.note) == []


def test_the_standards_revenue_is_recognised_under_are_no_segments() -> None:
    """IMAX China: `Recognised under IFRS 15` and `under IFRS 16` reach its revenue in two lines."""
    assert split(read("imax_china_fy2025"), "segments", "revenue", "2025-12-31") == {
        "Content Solutions": 34, "Technology Products and Services": 67, "All Other": 2,
    }  # fmt: skip


def test_a_part_s_total_is_not_the_group_s() -> None:
    """Yongda totals its cars (61,438 m) before its after-sales services, 85% of its revenue and
    near enough to be taken for it."""
    note = read("yongda_fy2022")
    assert split(note, "products", "revenue", "2022-12-31") == {
        "Luxury and ultra-luxury brands": 50_388, "Mid-to-high-end brands": 6_808,
        "Independent new energy brands": 871, "Sale of pre-owned vehicles distribution": 3_370,
        "After-sales services": 10_095,
    }  # fmt: skip
    assert len(split(note, "products", "revenue", "2021-12-31")) == 5


def test_the_group_over_two_years_names_no_column() -> None:
    """Z-Obee: with a name over them its lists were read as one table of segments, and added up to
    nothing."""
    found = split(read("z_obee_fy2015"), "segments", "revenue", "2014-03-31")
    assert sorted(found.values()) == [1, 130]


def test_a_total_over_its_parts_totals_them() -> None:
    """Rusal prints `Total revenue by primary regions 11,994` and then the regions; AsiaInfo prints
    `Provision of services 6,073,668` over two kinds of it, in a list whose total stands below."""
    assert split(read("rusal_fy2021"), "geography", "revenue", "2021-12-31") == {
        "Europe": 4_401, "CIS": 3_903, "America": 1_087, "Asia": 2_461, "Other": 142,
    }  # fmt: skip
    assert split(read("asiainfo_fy2025"), "products", "revenue", "2025-12-31") == {
        "Software development, operation and related services": 5_887,
        "Other services": 186, "Sales of goods": 228,
    }  # fmt: skip


def _rows(*rows: tuple[str, list[str]]) -> pt.Grid:
    return pt.Grid(["", ""], [pt.Row(label, cells) for label, cells in rows], [2025, 2024])


def test_a_total_under_its_list_is_not_moved() -> None:
    """Two lists of one revenue, each with its total below: the first list's total also adds up the
    second list, and belongs to the first."""
    two = _rows(
        ("Goods", ["60", "50"]), ("Services", ["40", "30"]), ("Total", ["100", "80"]),
        ("Asia", ["70", "45"]), ("Europe", ["30", "35"]), ("", ["100", "80"]),
    )  # fmt: skip
    assert pt.totals_below(two) is two
    # In one year only it is a coincidence, and a line without figures ends the list.
    one_year = _rows(("A", ["100", "90"]), ("B", ["60", "50"]), ("C", ["40", "30"]))
    assert pt.totals_below(one_year) is one_year
    parted = _rows(("A", ["100", "80"]), ("B", ["60", "50"]), ("By place", []), ("C", ["40", "30"]))
    assert pt.totals_below(parted) is parted


def test_a_total_over_a_list_heads_it() -> None:
    listed = _rows(
        ("Related parties", ["7", "5"]), ("Revenue by region", ["100", "80"]),
        ("Asia", ["70", "45"]), ("Europe", ["30", "35"]),
    )  # fmt: skip
    assert [(r.label, r.cells) for r in pt.totals_below(listed).rows] == [
        ("Related parties", ["7", "5"]), ("Revenue by region", []),
        ("Asia", ["70", "45"]), ("Europe", ["30", "35"]), ("Total", ["100", "80"]),
    ]  # fmt: skip


def test_the_revenue_note_does_not_take_its_kind_from_the_note_before() -> None:
    """Tianli's segment note ends on `Information about major customers`, a kind of table that is
    skipped, and its next note is `5. REVENUE, OTHER INCOME AND GAINS`."""
    assert split(read("tianli_fy2026"), "products", "revenue", "2026-08-31") == {
        "Comprehensive educational services": 1_908, "Sale of products": 1_211,
        "Comprehensive logistical services": 602, "Management and franchise fees": 114,
    }  # fmt: skip


def test_a_revenue_list_goes_to_the_split_still_missing() -> None:
    """Alibaba Health lists its revenue by four businesses, then by type of goods or services."""
    note = read("alibaba_health_fy2021")
    assert split(note, "segments", "revenue", "2021-03-31") == {
        "Pharmaceutical direct sales business": 13_216,
        "Pharmaceutical e-commerce platform business": 1_965,
        "Medical and healthcare services business": 284, "Digital infrastructure business": 53,
    }  # fmt: skip
    assert split(note, "products", "revenue", "2021-03-31") == {
        "Sale of products": 12_536, "Provision of services": 2_983,
    }  # fmt: skip


def test_last_year_s_split_is_no_answer_for_this_year_s() -> None:
    """MicroPort: 2018's three products read at once, and 2019's come short by the rental income
    until the table's parts are read as one list."""
    assert split(read("microport_fy2019"), "products", "revenue", "2019-12-31") == {
        "Sales of medical devices": 780, "Revenue from post-sales services": 14,
        "Gross rentals from investment properties": 0,
    }  # fmt: skip


def test_a_part_of_a_list_is_split_where_the_whole_is_not() -> None:
    """Xinyi Solar places its glass (3,911 m of 4,750 m), and not its power or its services."""
    note = read("xinyi_solar_fy2015")
    assert split(note, "geography", "revenue", "2015-12-31") == {
        "The PRC": 3_210, "Other countries": 701,
    }  # fmt: skip
    assert {round(f.reconciled_to / 1e6) for f in note.note.facts
            if f.axis == "hkex:geography" and f.reconciled_to} == {3_911, 2_379}  # fmt: skip


def test_a_later_reading_keeps_the_years_it_does_not_place() -> None:
    first, again = note_of(("A", 60, 60, 1)), note_of(("B", 40, 40, 1), ("C", 5, 0, 0))
    first.facts[0] = replace(first.facts[0], period_ending="2024-12-31")
    en_note._take(first, again, {"hkex:products"})
    assert [(f.member_code, f.period_ending) for f in first.facts] == [
        ("hkex:A", "2024-12-31"), ("hkex:B", "2025-12-31"), ("hkex:C", "2025-12-31"),
    ]  # fmt: skip


def _supplied(*blocks: pt.Block) -> list[str]:
    headed = en_note._headed(blocks, en_note.SEGMENT_NOTE, VOCABULARY.note)
    return [b for b in headed if isinstance(b, str) and b.startswith("Supplied")]


def test_a_list_under_when_revenue_is_recognised_says_what_earns_it() -> None:
    """Ocumension's three kinds of sale stand under `At a point in time`."""
    sales = _rows(("Sales of ophthalmic products", ["109", "44"]), ("Royalty", ["27", "11"]))
    when = ["Timing of revenue recognition", "At a point in time"]
    assert _supplied(*when, sales) == [en_note.REVENUE_NOTE]
    assert _supplied("Information about major customers", sales) == []
    assert _supplied("Information about major customers", "5. REVENUE", sales) == [
        en_note.REVENUE_NOTE
    ]
    # Alibaba Health's lines name themselves businesses, beside its goods and services.
    lines = ("Direct sales business", ["26", "23"]), ("E-commerce platform business", ["4", "3"])
    assert _supplied("5. REVENUE", _rows(*lines, ("Others", ["1", "1"]))) == [en_note.SEGMENT_NOTE]


def test_the_group_before_a_merger_is_no_line_of_business() -> None:
    """Tong Ren Tang restates its revenue for a business it merged with."""
    merged = ("The Group before acquired business", ["2,898", "2,430"])
    assert en_note._of_recognition(_rows(merged, ("Acquired subsidiary", ["13", "9"])))
    assert not en_note._of_recognition(_rows(("Tea", ["2,898", "2,430"]), ("Acquired", ["1", "1"])))
    across = pt.Grid(
        ["The Group before acquired business", "Acquired subsidiary"], [], [None, None]
    )
    assert en_note._of_recognition(across)


def test_a_day_in_figures_over_a_column_is_its_year() -> None:
    """China Foods heads its columns `31/12/2019` and `31/12/2018`."""
    juices = pt.Grid(["31/12/2019", "31/12/2018"], [pt.Row("Juices", ["2", "3"])], [None, None])
    en_note._years_in_words(juices, 2019)
    assert (juices.names, juices.years) == (["", ""], [2019, 2018])


def test_section_names_under_a_statement_s_title_do_not_make_it_a_review() -> None:
    """TVB prints `Financials Overview Governance Management Discussion and Analysis` under the
    title of its income statement."""
    lines = (
        "Revenue 5 2,898,622 2,724,200\nCost of sales (2,176,788) (1,876,968)\n"
        "Gross profit 721,834 847,232\nOther revenues 5 14,183 223,399\n"
        "Interest income 5 153,204 160,585\nIncome tax expense (9,340) (28,161)\n"
    )
    tabs = "Financials Overview Governance Management Discussion and Analysis\n"
    title = "CONSOLIDATED INCOME STATEMENT\nFor the year ended 31 December 2021\n"
    assert en_note._statement_rank(title + tabs + lines) == 0
    assert en_note._statement_rank(tabs + title + lines) is None
    assert en_note._statement_rank(tabs + lines) is None
    mmg = "MANAGEMENT\nDISCUSSION & ANALYSIS\nDIRECTORS'\nREPORT\n"
    assert en_note._statement_rank(mmg + title + lines) == 0


def test_the_notes_a_first_line_refers_to_are_no_part_of_its_name() -> None:
    """Hainan Meilan Airport: `1. Revenue 4(33), 16(5)`, and `(33)(5)` on the row itself."""
    figures = ["2,085,679,527", "1,141,461,624"]
    table = pt.Grid(["", ""], [pt.Row("(33)(5)", figures)], [2023, 2022])
    table.stub = "1. Revenue 4(33), 16(5)"
    assert en_note._statement_figures([table]) == [
        ("Revenue", 2_085_679_527.0, 0), ("Revenue", 1_141_461_624.0, 1),
    ]  # fmt: skip


def _year_end(
    page: str, elsewhere: str = "", published: tuple[int, int, int] | None = None
) -> tuple[int, int, int] | None:
    report = en_note.Report([page, elsewhere], lambda _: [])
    statement = en_note.Statement(0, en_note.Unit("HKD", 1e3), [])
    return en_note.fiscal_year_end(report, statement, published)


def test_the_year_end_is_the_day_the_period_ended() -> None:
    """Every page here also prints a day that is no year end, which is what was filed."""
    link = "For the year ended 31 March 2016\n2016\nFinal distribution paid on 7 July 2016"
    assert _year_end(link) == (2016, 3, 31)
    # CK Infrastructure: the year is over the columns, and the page is signed in March.
    page = "18th March, 2026\nfor the year ended 31st December\nHK$ million Notes 2025 2024"
    notes = "at 31st December, 2025 " * 5 + "at 31st December, 2024 " * 2 + "31st March, 2026"
    assert _year_end(page, notes) == (2025, 12, 31)
    # Meitu: the only year said to have ended is a footnote's.
    meitu = "Year ended December 31,\nNote 2019 2018*\n* for the year ended December 31, 2018"
    assert _year_end(meitu, "December 31, 2019 " * 8 + "December 31, 2018 ") == (2019, 12, 31)
    # GBA Holdings: the older year first.
    assert _year_end("For the year ended 31 March 2020 2021") == (2021, 3, 31)
    assert _year_end("the eight months ended 31 August 2018") == (2018, 8, 31)
    # A year that does not follow the one before it is something else.
    assert _year_end("for the year ended 31 December 2025 2042 shares") == (2025, 12, 31)


def test_the_year_end_comes_before_the_report() -> None:
    """First Pacific's 2020 report writes 31 December 2022, when its supply agreements end, as
    often as its own year end, and was filed under 2022."""
    text = "31 December 2020 " * 4 + "31 December 2022 " * 3
    assert _year_end("", text, published=(2021, 4, 28)) == (2020, 12, 31)
    page = "for the year ended 31 December 2020 and the year ending 31 December 2021"
    assert _year_end(page, published=(2021, 4, 28)) == (2020, 12, 31)
    # A statement that names no period's end: its own month end, before the report's.
    assert _year_end("31 December 2024 31 December 2023", "30 June 2024 " * 9) == (2024, 12, 31)
    # Nothing on the statement: the month end the report writes most, not the day it was signed.
    text = "31 December 2024 " * 3 + "13 March 2025 " * 9
    assert _year_end("", text) == (2024, 12, 31)
    assert _year_end("", "signed on 13 March 2025") == (2025, 3, 13)
    assert _year_end("", "") is None


def test_a_period_over_a_table_s_rows_names_no_group() -> None:
    """China Overseas Grand Oceans: a product called `For the year ended 31 December 2019`."""
    assert en_note._group_name(["For the year ended 31 December 2019"]) == ""
    assert en_note._group_name(["As at 31 December 2019", "Hotel properties"]) == "Hotel properties"


def test_a_year_without_a_29_february_ends_on_the_28th() -> None:
    """Topsports: `FOR THE YEAR ENDED 28 FEBRUARY 2025 AND 29 FEBRUARY 2024`, and once the other
    way round, which is a day no database stores."""
    assert en_note.dates("29 February 2024 and 2025") == [(2024, 2, 29), (2025, 2, 28)]


def test_every_year_of_a_date_is_read() -> None:
    assert en_note.dates("DECEMBER 31, 2023, 2024 AND 2025") == [
        (2023, 12, 31), (2024, 12, 31), (2025, 12, 31),
    ]  # fmt: skip
    # A number after a date is no year of it.
    assert en_note.dates("at 31 December 2025 2042 shares") == [(2025, 12, 31)]


def test_segments_stacked_under_their_names_are_read_side_by_side() -> None:
    assert split(read("ke_holdings_fy2025"), "segments", "revenue", "2025-12-31") == {
        "Existing home transaction services": 25_020, "New home transaction services": 30_597,
        "Home renovation and furnishing": 15_426, "Home rental services": 21_900,
        "Emerging and other services": 1_636,
    }  # fmt: skip
    # Only where they come to the company's own revenue.
    groups: list[str] = []
    parts = [pt.Grid(["", ""], [pt.Row("Net revenues", [v, v])], [2025, 2024], groups=groups)
             for v in ("60", "40")]  # fmt: skip
    page: list[pt.Block] = ["Homes", parts[0], "Rentals", parts[1]]
    assert len(en_note._side_by_side(page, {100.0}, VOCABULARY.note)) == 2
    assert en_note._side_by_side(page, {150.0}, VOCABULARY.note) == []
    assert en_note._side_by_side(page[:2], {60.0}, VOCABULARY.note) == []  # one heading, no split


def test_a_statement_s_footer_does_not_make_it_a_note() -> None:
    """`The accompanying notes to the financial statements form part of ...`, on a bank's short
    page (Bohai Bank)."""
    page = "Consolidated income statement\n" + STATEMENT
    assert (
        en_note._statement_rank(page + "The accompanying notes to the financial statements\n") == 0
    )
    assert en_note._statement_rank(page + "Notes to the financial statements\n") is None
    assert stated("bohai_bank_fy2025")[1] == [
        ("TotalIncome", 25_969_603.0, 0), ("TotalIncome", 25_481_589.0, 1),
    ]  # fmt: skip


def test_lines_that_end_in_when_they_are_recognised_still_name_what_is_sold() -> None:
    assert split(read("hansoh_fy2024"), "segments", "revenue", "2024-12-31") == {
        "Sales of goods \u2013 at a point in time": 10_688,
        "Collaboration revenue \u2013 at a point in time": 1_573,
    }  # fmt: skip
    assert en_note._only_when(["Goods transferred at a point in time", "Services over time"]) == [
        "Goods transferred at a point in time", "Services over time",
    ]  # fmt: skip
    assert en_note._only_when(["Customer A", "Customer B", "Freight"]) == [
        "Customer A",
        "Customer B",
    ]


@pytest.mark.parametrize(
    ("name", "axis", "year", "expected"),
    [
        ("shenzhen_international_fy2025", "segments", 2025, [0, 160, 370, 1_661, 4_059, 10_095]),
        ("travelsky_fy2024", "products", 2024, [465, 591, 624, 937, 1_888, 4_319]),
        ("china_lesso_fy2025", "geography", 2025, [2_336, 10_926, 11_054]),
    ],
)
def test_a_split_no_reading_found_before(
    name: str, axis: str, year: int, expected: list[int]
) -> None:
    assert sorted(split(read(name), axis, "revenue", f"{year}-12-31").values()) == expected


def test_a_list_of_a_table_stands_under_the_table_s_own_heading() -> None:
    """Swire's `Expenses by Nature` is printed in sections (`Amortisation of`, `Auditors'
    remuneration`), whose titles pushed the table's heading out of what was looked at, and its costs
    were read as revenue by type."""
    sections = ["Depreciation of", "Amortisation of", "Impairment of", "Lease rentals", "Audit"]
    groups: list[str] = []

    def rows(*names: str) -> pt.Grid:
        body = [pt.Row(name, ["2", "2"]) for name in names]
        return pt.Grid(["", ""], body, [2019, 2018], "", groups)

    def folded(heading: str) -> list[pt.Block]:
        page: list[pt.Block] = [heading, "The details", "as follows:", rows("Stocks", "Staff")]
        for title in sections:
            page += [title, rows("land", "plant")]
        page += [pt.ONE_LIST, rows("Stocks", "Staff", *sections)]
        return en_note._read_as(page, 2019, {14.0}, VOCABULARY.note, folded=True)[0]

    assert en_note.DOWN_THE_ROWS not in folded("6. Expenses by Nature")
    assert en_note.DOWN_THE_ROWS in folded("6. Revenue")
    # TravelSky's services stand under how their revenue is recognised.
    assert en_note.DOWN_THE_ROWS in folded("Timing of revenue recognition: over time")


def test_a_list_goes_on_under_its_subtotal() -> None:
    blocks = pt.by_section(conch_venture())
    lists = [[r.label for r in b.rows] for b in blocks if isinstance(b, pt.Grid)]
    contracts = ["Construction", "Operation", "Subtotal", "Port logistics", "Total"]
    assert contracts in lists
    assert lists[-1] == ["Construction", "Operation", "Port logistics", "Finance income", "Total"]


def test_the_list_that_reaches_the_revenue_stands_for_its_parts() -> None:
    """Read first, the contracts with customers take the split and leave finance income out."""
    blocks = pt.by_section(conch_venture())
    whole = blocks[blocks.index(pt.ONE_LIST) + 1]
    grids = [
        b for b in en_note._read_as(blocks, 2025, {5_060.0}, VOCABULARY.note, folded=True)[0]
        if isinstance(b, pt.Grid)
    ]  # fmt: skip
    assert grids == [whole]
    # Where it adds up to something else, its parts are read as they are printed.
    others = en_note._read_as(blocks, 2025, {9_999.0}, VOCABULARY.note, folded=True)[0]
    assert len([b for b in others if isinstance(b, pt.Grid)]) > 1


def note_of(*facts: tuple[str, float, float, int]) -> sn.NoteRead:
    """(member, value, the total its split adds up to, the partition), of the year 2025."""
    return sn.NoteRead(
        facts=[
            SegmentFact("hkex:products", f"hkex:{m}", "revenue", "annual", "2025-01-01",
                        "2025-12-31", v, "CNY", None, None, t, p)
            for m, v, t, p in facts
        ]
    )  # fmt: skip


def test_the_lines_of_a_split_are_counted_where_it_reaches_the_revenue() -> None:
    part = note_of(("A", 60, 90, 1), ("B", 30, 90, 1), ("C", 0, 90, 1), ("D", 10, 0, 0))
    assert en_note._lines(part, "hkex:products", 2025) == 2
    assert en_note._lines(part, "hkex:products", 2025, {100.0}) == 0
    assert en_note._lines(part, "hkex:products", 2025, {90.0}) == 2
    assert en_note._lines(part, "hkex:segments", 2025) == 0
    assert en_note._lines(part, "hkex:products", 2026) == 0


def test_a_table_the_reader_found_no_kind_for_is_given_one() -> None:
    """C&D's list of revenues comes after `no geographical information is presented`."""
    grid = pt.Grid(["", ""], [pt.Row("Property development", ["132", "138"])], [2025, 2024])
    page: list[pt.Block] = ["substantially located inside the PRC, no geographical", grid]
    unnamed = {en_note._printed_rows(pt.to_rows(grid))}
    headed = list(en_note._headed(page, "Supplied", VOCABULARY.note, unnamed))
    assert headed == [page[0], "Supplied", grid]
    assert list(en_note._headed(page, "Supplied", VOCABULARY.note)) == page


def test_what_a_line_includes_is_a_list_of_its_own() -> None:
    """TravelSky lists parts of `Other income` after it: counted again, nothing added up."""
    grid = pt.Grid(
        ["", ""],
        [pt.Row("Aviation services", ["70", "66"]), pt.Row("Other income", ["30", "28"]),
         pt.Row("Including: Payment business", ["12", "11"]), pt.Row("Leasing", ["9", "8"]),
         pt.Row("Total", ["100", "94"])],
        [2025, 2024],
    )  # fmt: skip
    lists = [b for b in pt.by_section(grid) if isinstance(b, pt.Grid)]
    assert [[r.label for r in b.rows] for b in lists] == [
        ["Aviation services", "Other income", "Total"],
        ["Including: Payment business", "Leasing"],
    ]


def test_text_that_comes_last_word_first_is_turned_round() -> None:
    backwards = "2025 December 31 ended year the For\nCompany the of Directors the of Report"
    assert pages(backwards).texts == [
        "For the year ended 31 December 2025\nReport of the Directors of the Company"
    ]
    assert pages("the profit of the year").texts == ["the profit of the year"]


def test_a_figure_left_of_the_names_is_no_part_of_them() -> None:
    """Shenzhen International sets renminbi, for reference, left of the names."""
    statement = pt.Grid(
        ["RMB'000", "", "HKD'000", "HKD'000"],
        [pt.Row("15,000,125 Revenue", ["", "29", "16,345,347", "15,570,615"]),
         pt.Row("(11,845,930) Cost of sales", ["", "", "(12,908,281)", "(12,012,658)"])],
        [2025, None, 2025, 2024],
    )  # fmt: skip
    assert en_note._statement_figures([statement]) == [
        ("Revenue", 16_345_347.0, 0), ("Revenue", 15_570_615.0, 1),
    ]  # fmt: skip


def test_a_list_crossing_two_splits_is_for_a_later_reading() -> None:
    """First Pacific lists its divisions under each kind of sale, before the segment table that
    states the divisions themselves; read first, `Sale of goods - Infrastructure` was served."""
    sales = pt.Grid(
        ["", ""],
        [pt.Row("Sale of goods", []), pt.Row("Food", ["70", "68"]), pt.Row("Power", ["6", "5"]),
         pt.Row("Rendering of services", []), pt.Row("Food", ["10", "9"]),
         pt.Row("Power", ["14", "12"]), pt.Row("Total", ["100", "94"])],
        [2025, 2024],
    )  # fmt: skip
    blocks = pt.by_section(sales)
    whole = blocks[blocks.index(pt.ONE_LIST) + 1]
    assert isinstance(whole, pt.Grid)
    assert [r.label for r in whole.rows] == [
        "Sale of goods \u2013 Food", "Sale of goods \u2013 Power",
        "Rendering of services \u2013 Food", "Rendering of services \u2013 Power", "Total",
    ]  # fmt: skip
    first = en_note._read_as(blocks, 2025, {100.0}, VOCABULARY.note)[0]
    assert whole not in first
    # What the page prints is still there, list by list.
    assert [[r.label for r in b.rows] for b in first if isinstance(b, pt.Grid)] == [
        ["Food", "Power"], ["Food", "Power"],
    ]  # fmt: skip
    assert whole in en_note._read_as(blocks, 2025, {100.0}, VOCABULARY.note, folded=True)[0]


def test_a_note_number_may_have_a_decimal() -> None:
    row = pt.Row("Revenue", ["17.4", "6,870,957,074.51", "7,057,403,684.42"])
    assert en_note._pair(pt.Grid([""] * 3, [row], [None] * 3), row) == (
        6_870_957_074.51, 7_057_403_684.42,
    )  # fmt: skip


def test_an_asset_manager_s_total_is_its_total_income() -> None:
    cinda = pt.Grid(
        ["", ""],
        [pt.Row("Interest income", ["27", "32"]), pt.Row("Commission and fee income", ["5", "4"]),
         pt.Row("Total", ["32", "36"]), pt.Row("Interest expense", ["(37)", "(42)"])],
        [2025, 2024],
    )  # fmt: skip
    assert en_note._statement_figures([cinda]) == [
        ("TotalIncome", 32.0, 0),
        ("TotalIncome", 36.0, 1),
    ]


def test_a_grand_total_over_two_totalled_lists_is_one_list_for_a_later_reading() -> None:
    airport = pt.Grid(
        ["", ""],
        [pt.Row("Aeronautical:", []), pt.Row("Landing", ["14", "13"]),
         pt.Row("Passengers", ["13", "12"]), pt.Row("", ["27", "25"]),
         pt.Row("Non-aeronautical:", []), pt.Row("Rental", ["10", "9"]),
         pt.Row("Concessions", ["15", "15"]), pt.Row("", ["25", "24"]),
         pt.Row("Total revenue", ["52", "49"])],
        [2025, 2024],
    )  # fmt: skip
    blocks = pt.by_section(airport)
    at = blocks.index(pt.ONE_LIST)
    whole = blocks[at + 1]
    assert isinstance(whole, pt.Grid)
    assert [r.label for r in whole.rows] == [
        "Landing", "Passengers", "Rental", "Concessions", "Total",
    ]  # fmt: skip
    # No table of the page: the first reading leaves it out.
    assert whole not in en_note._read_as(blocks, 2025, {52.0}, VOCABULARY.note)[0]
    assert whole in en_note._read_as(blocks, 2025, {52.0}, VOCABULARY.note, folded=True)[0]


def line(y: float, *words: tuple[str, float, float]) -> pt.Line:
    return pt.Line(y, 10, [pt.Word(w, x0, x1, y, 10) for w, x0, x1 in words])


def test_a_figure_at_the_foot_of_the_page_is_no_row_of_the_table_above() -> None:
    """CITIC's `Annual Report 211`: as a row, it moved the labels' edge over the first segment."""
    table = [
        line(600 - 15 * n, (name, 100, 150), ("10", 238, 255), ("20", 281, 298))
        for n, name in enumerate(("Steel", "Property", "Total"))
    ]
    foot = line(29, ("Annual", 200, 230), ("Report", 233, 256), ("211", 281, 298))
    blocks = pt.page_blocks([*table, foot])
    grids = [b for b in blocks if isinstance(b, pt.Grid)]
    assert [r.label for r in grids[0].rows] == ["Steel", "Property", "Total"]
    # A table set as far apart as that, with rows still to come, is one table (Geely's).
    apart = line(450, ("Europe", 100, 150), ("10", 238, 255), ("20", 281, 298))
    more = line(300, ("Asia", 100, 150), ("10", 238, 255), ("20", 281, 298))
    rows = [r.label for b in pt.page_blocks([*table, apart, more]) if isinstance(b, pt.Grid)
            for r in b.rows]  # fmt: skip
    assert rows == ["Steel", "Property", "Total", "Europe", "Asia"]


def test_the_number_of_a_note_closing_a_label_is_no_figure() -> None:
    """`Non-underlying items (Note 8)`: read as one, it made a column of its own."""
    noted = line(600, ("items", 90, 120), ("(Note", 123, 140), ("8)", 142, 150), ("(83)", 460, 480))
    assert pt._figures_from(noted) == 3
    assert [w.s for w in pt._before_note(noted.words[:3])] == ["items"]


NAMES = (
    ("Britain", 165, 200),
    ("Australia", 258, 300),
    ("Others", 370, 400),
    ("Total", 478, 500),
)


def test_a_first_year_in_the_header_dates_the_rows_above_the_second() -> None:
    """Wharf's `For the year ended 2010` stands among the units over its table and `For the year
    ended 2009` over the lower half of it: 2010's figures were stored under 2009."""

    def years(groups: list[str], stub: str) -> list[tuple[list[str], list[str]]]:
        rows = [
            pt.Row("Property", ["8,669", "6,545"]),
            pt.Row("Logistics", ["3,426", "1,792"]),
            pt.Row("For the year ended 2009", []),
            pt.Row("Property", ["8,192", "6,191"]),
            pt.Row("Logistics", ["3,091", "1,418"]),
        ]
        grid = pt.Grid(["Turnover", "Operating profit"], rows, [None, None], stub, groups)
        return [
            (g.groups, [r.cells[0] for r in g.rows if r.cells]) for g in en_note._years_down(grid)
        ]

    apart = [
        (["For the year 2010"], ["8,669", "3,426"]),
        (["For the year 2009"], ["8,192", "3,091"]),
    ]
    assert years([], "For the year ended 2010") == apart
    assert years(["For the year ended 2010"], "") == apart
    # With no year over it, or two, nothing says when the first half is of.
    whole = ["8,669", "3,426", "8,192", "3,091"]
    assert years([], "") == [([], whole)]
    assert years(["2010 and 2009"], "") == [(["2010 and 2009"], whole)]


#: Wharf's segments for 2010, each over what it is made of (some lines and columns left out).
WHARF = [
    ("Property investment", ["8,669", "6,545", "87", "35,491"]),
    ("Hong Kong", ["7,043", "5,991", "\u2014", "32,618"]),
    ("Mainland China", ["470", "223", "87", "2,550"]),
    ("Hotels", ["1,156", "331", "\u2014", "323"]),
    ("Logistics", ["3,426", "1,792", "447", "2,477"]),
    ("Terminals", ["3,252", "1,712", "10", "1,805"]),
    ("Others", ["174", "80", "437", "672"]),
    ("CME", ["3,682", "(62)", "1", "(102)"]),
    ("i-CABLE", ["2,002", "(250)", "1", "(290)"]),
    ("Telecommunications", ["1,680", "201", "\u2014", "201"]),
    ("Others", ["\u2014", "(13)", "\u2014", "(13)"]),
    ("Investment and others", ["291", "188", "116", "(18)"]),
    ("Inter-segment revenue", ["(297)", "\u2014", "\u2014", "\u2014"]),
    ("Group total", ["15,771", "8,463", "651", "37,848"]),
]
WHARF_COLUMNS = ["Turnover", "Operating profit", "Other", "Profit before taxation"]


def over_parts(table: pt.Grid, revenue: float = 15_771.0) -> dict[str, list[str]]:
    found = en_note._lines_over_their_parts(table, {revenue}, VOCABULARY.note)
    return {whole.label: [p.label for p in parts] for whole, parts in found}


def test_a_segment_printed_over_its_parts_keeps_the_split_and_its_parts_stand_beside_it() -> None:
    """Wharf's `Logistics` stands over `Terminals` and `Others`: read as one list, the segments
    came to the revenue only by leaving some out and counting parts of others."""
    statement = en_note.Statement(0, en_note.Unit("HKD", 1e6), [("Revenue", 15_771.0, 0)])
    table: pt.Block = grid(WHARF_COLUMNS, WHARF)
    blocks = ["Segment information", "Year ended 31 December 2010", table]
    note = en_note._read_blocks(
        blocks, VOCABULARY.note, statement, statement.unit, (2010, 12, 31), "hkex:",
        dict(VOCABULARY.axes),
    )  # fmt: skip
    stored = {
        (f.member_code.removeprefix("hkex:"), f.partition_id): round(f.value / 1e6)
        for f in note.facts
        if f.metric_code == "revenue"
    }
    assert {name: v for (name, placed), v in stored.items() if placed} == {
        "Property investment": 8_669, "Logistics": 3_426, "CME": 3_682,
        "Investment and others": 291,
    }  # fmt: skip
    assert {name: v for (name, placed), v in stored.items() if not placed} == {
        "Property investment \u2013 Hong Kong": 7_043,
        "Property investment \u2013 Mainland China": 470,
        "Property investment \u2013 Hotels": 1_156,
        "Logistics \u2013 Terminals": 3_252,
        "Logistics \u2013 Others": 174,
        "CME \u2013 i-CABLE": 2_002,
        "CME \u2013 Telecommunications": 1_680,
        "Inter-segment revenue elimination": -297,
    }
    # Every row the page prints is kept as printed.
    assert [r[0] for r in note.printed[0].rows if r[0]] == [label for label, _ in WHARF]


def test_a_line_worth_the_same_in_two_years_has_each_year_s_own_parts() -> None:
    """Wharf's depreciation of CME is 890 in 2008 and in 2007, and its parts are not the same."""
    rows = [
        ("CME", ["890", "700", "890", "600"]),
        ("Pay television", ["328", "400", "318", "350"]),
        ("Telecommunications", ["562", "300", "572", "250"]),
    ]
    table = pt.Grid(
        ["Depreciation", "Capital expenditure"] * 2, [pt.Row(a, b) for a, b in rows],
        [2008, 2008, 2007, 2007],
    )  # fmt: skip

    def parts(blocks: list[pt.Block], *facts: tuple[str, str, float]) -> dict[str, float]:
        note = sn.NoteRead()
        note.facts = [
            SegmentFact(
                axis="hkex:segments",
                member_code="hkex:CME",
                metric_code=metric,
                period_type="annual",
                period_start="",
                period_ending=end,
                value=value * 1e6,
                currency="HKD",
                parent_axis=None,
                parent_member=None,
                reconciled_to=None,
                partition_id=1,
            )
            for metric, end, value in facts
        ]
        kept = en_note._parts_of(blocks, 2008, {9_999.0}, VOCABULARY.note, note, "hkex:", 1e6)
        return {
            f"{str(f.period_ending)[:4]} {f.member_code[5:]}": round(f.value / 1e6) for f in kept
        }

    assert parts([table], ("depreciation", "2007-12-31", 890.0)) == {
        "2007 CME \u2013 Pay television": 318, "2007 CME \u2013 Telecommunications": 572,
    }  # fmt: skip
    assert parts([table], ("depreciation", "2008-12-31", 890.0)) == {
        "2008 CME \u2013 Pay television": 328, "2008 CME \u2013 Telecommunications": 562,
    }  # fmt: skip
    # The figure decides between two of one year; a year no column has leaves two answers, so none.
    level = [pt.Row(r.label, [r.cells[0], r.cells[2]]) for r in table.rows]
    same = pt.Grid(["Depreciation", "Capital expenditure"], level, [2008, 2008])
    assert parts([same], ("capital_expenditure", "2008-12-31", 890.0)) == {
        "2008 CME \u2013 Pay television": 318, "2008 CME \u2013 Telecommunications": 572,
    }  # fmt: skip
    assert parts([table], ("depreciation", "2005-12-31", 890.0)) == {}


def test_a_line_stands_over_the_rows_that_add_up_to_it_in_every_column() -> None:
    names = ["Hong Kong", "Mainland China", "Hotels"]
    # The run nearest the line: CME's third part is all dashes but a result of (13).
    assert over_parts(grid(WHARF_COLUMNS, WHARF)) == {
        "Property investment": names,
        "Logistics": ["Terminals", "Others"],
        "CME": ["i-CABLE", "Telecommunications", "Others"],
    }
    # Two rows that come to a third in one column say nothing: 100 is 60 and 40 by chance.
    chance = [("A", ["100", "20"]), ("B", ["60", "30"]), ("C", ["40", "10"])]
    assert over_parts(grid(["Turnover", "Operating profit"], chance)) == {}
    one_figure = [("A", ["100", "\u2014"]), ("B", ["60", "\u2014"]), ("C", ["40", "\u2014"])]
    assert over_parts(grid(["Turnover", "Operating profit"], one_figure)) == {}
    # The nearest run, not the first: 2014's two parts come to 212 for 211, and a third is (1).
    nearest = [
        ("CME", ["3,616", "211"]), ("i-CABLE", ["1,666", "(140)"]),
        ("Telecommunications", ["1,950", "352"]), ("Others", ["\u2014", "(1)"]),
    ]  # fmt: skip
    assert over_parts(grid(["Turnover", "Operating profit"], nearest)) == {
        "CME": ["i-CABLE", "Telecommunications", "Others"]
    }
    # Lines that are figures themselves are what a segment earned, not parts of it.
    sales = [("Food", ["100", "20"]), ("External sales", ["60", "15"]), ("Fees", ["40", "5"])]
    assert over_parts(grid(["Turnover", "Operating profit"], sales)) == {}
    # A column where a part prints nothing is not compared (Wharf's 2009, a figure lost).
    lost = [("A", ["100", "20", "9"]), ("B", ["60", "15", ""]), ("C", ["40", "5", "4"])]
    assert over_parts(grid(["Turnover", "Operating profit", "Other"], lost)) == {"A": ["B", "C"]}
    # The company's own revenue over its segments is no segment over its parts.
    assert over_parts(grid(["Turnover", "Operating profit"], [*lost]), 100.0) == {}
    # Years down the columns, or segments across them: the rows are lists, and `_read_as` has
    # rules of its own for those.
    assert over_parts(grid(["2010", "2009", ""], lost)) == {}


def test_what_segments_sell_each_other_is_taken_out_only_where_they_are_the_rows() -> None:
    def label(name: str, cells: list[str]) -> str:
        return en_note._taken_out(pt.Row(name, cells), VOCABULARY.note).label

    assert (
        label("Inter-segment revenue", ["(297)", "\u2014"]) == "Inter-segment revenue elimination"
    )
    # A sale, not what is taken out; nothing at all; and a segment that lost money.
    assert label("Inter-segment revenue", ["297", "\u2014"]) == "Inter-segment revenue"
    assert label("Inter-segment revenue", ["\u2014", "\u2014"]) == "Inter-segment revenue"
    assert label("CME", ["(62)", "(102)"]) == "CME"


def names_under(*header: pt.Line) -> tuple[list[str], list[str]]:
    """The names and the titles of a table of four columns ending at 200, 300, 400 and 500."""
    lines = {"Revenue": "1,234", "Profit": "5,678", "Assets": "9,012"}
    rows = [
        line(500 - 15 * n, (name, 40, 80), *((v, x - 25, x) for x in (200, 300, 400, 500)))
        for n, (name, v) in enumerate(lines.items())
    ]
    (grid,) = [b for b in pt.page_blocks([*header, *rows]) if isinstance(b, pt.Grid)]
    return grid.names, grid.groups


def test_a_title_over_several_columns_is_no_part_of_the_name_under_it() -> None:
    """`Investments`, over three columns, fell on `Australia` alone (Power Assets FY2024)."""
    names = [word for word, _, _ in NAMES]
    title = line(545, ("Investments", 238, 290))
    assert names_under(title, line(530, *NAMES)) == (names, ["Investments"])
    # The first line of a name shares an edge, or its middle, with the rest of it.
    for first in (("South", 275, 300), ("New", 258, 276), ("Eastern", 262, 296)):
        found, titles = names_under(line(545, first), line(530, *NAMES))
        assert (found[1], titles) == (f"{first[0]} Australia", []), first
    # A unit under the names is no name, however it is spaced: what stands over it is its column's.
    named = line(530, ("Britain", 160, 192), *NAMES[1:])
    for unit in ("$m", "HK$\u2019000", "H K$\u2019000"):
        units = line(515, *((unit, x - 12, x) for x in (200, 300, 400, 500)))
        assert names_under(named, units)[0][0].startswith("Britain"), unit


def test_a_line_that_goes_on_with_the_name_above_it_is_no_title() -> None:
    """`and watches` ends where `Retail of jewellery` over it does, and not where a bare `Note`
    under it does (Chow Sang Sang FY2021): it was dropped for a title."""
    rest = [NAMES[0], *NAMES[2:]]
    lines = [
        line(560, ("Retail", 255, 300)),
        line(545, ("and", 262, 276), ("watches", 278, 300)),
        line(530, rest[0], ("Note", 250, 266), *rest[1:]),
    ]
    assert names_under(*lines) == (
        [NAMES[0][0], "Retail and watches Note", *(word for word, _, _ in NAMES[2:])], []
    )  # fmt: skip


@pytest.mark.parametrize(("dash", "edge"), [(300, 300), (297, 303), (288, 303)])
def test_a_dash_a_bracket_short_of_a_loss_moves_no_column(
    dash: float, edge: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    """AMS Public Transport (FY2008): a dash ends 3 points before `(1,321)` does. A dash in the
    middle of its column (Klabin) ends well before, and is moved."""
    seen: list[float] = []
    monkeypatch.setattr(pt, "_name_columns", lambda *a: seen.extend(a[3]))
    rows = [
        line(500, ("Revenue", 40, 80), ("1,234", 175, 200), ("\u2013", dash - 4, dash)),
        line(485, ("Profit", 40, 80), ("5,678", 175, 200), ("\u2013", dash - 4, dash)),
        line(470, ("Assets", 40, 80), ("9,012", 175, 200), ("(1,321)", 270, 303)),
    ]
    list(pt.page_blocks([line(515, ("Bus", 180, 200), ("Coach", 275, 300)), *rows]))
    assert seen == [200, edge]


def test_a_boundary_stands_before_a_name_and_not_in_a_gap_of_it() -> None:
    """`Property` over `Mainland` and `Hong Kong` (CITIC Pacific FY2013): the one gap that cut no
    word was the one inside `Hong Kong`, whose column was left without a name."""
    title = line(545, ("Property", 296, 356))
    under = line(530, NAMES[0], NAMES[1], ("Hong", 350, 362), ("Kong", 366, 400), NAMES[3])
    names, titles = names_under(title, under)
    assert names == [NAMES[0][0], NAMES[1][0], "Hong Kong", NAMES[3][0]]
    assert titles == ["Property"]


def test_a_title_cut_by_a_boundary_is_one_title() -> None:
    """`Hong Kong banking operations`, over six columns of Bank of East Asia (FY2018), was cut in
    two and its first half read as part of `Treasury markets`."""
    title = line(545, ("Hong", 265, 283), ("Kong", 285, 304), ("banking", 307, 335),
                 ("operations", 338, 398))  # fmt: skip
    assert names_under(title, line(530, *NAMES))[0] == [word for word, _, _ in NAMES]


def test_a_first_name_wider_than_its_figures_names_the_first_column() -> None:
    wide = ("Bulk", 70, 95), ("Materials", 98, 200)
    assert names_under(line(530, *wide, *NAMES[1:]))[0][0] == "Bulk Materials"


def test_a_statement_of_changes_in_equity_is_no_split() -> None:
    """MTR's FY2010 total comprehensive income, 12,459 m by reserve and retained profits, came
    within half a percent of a revenue its notes print."""
    grid = pt.Grid(["Share capital", "Hedging reserve", "Retained profits", "Total equity"], [])
    assert en_note._of_equity(grid)
    assert not en_note._of_equity(pt.Grid(["Property", "Equity trading", "Reserves", "Total"], []))


def test_a_row_label_level_with_the_units_makes_no_title_of_a_name() -> None:
    """`Turnover` over `HK$ Million`, on the line `For the year ended 2010` starts (Wharf)."""
    said = (
        ("For", 40, 55),
        ("the", 57, 70),
        ("year", 72, 90),
        ("ended", 92, 118),
        ("2010", 120, 138),
    )
    units = line(515, *said, *(("$m", x - 14, x) for x in (200, 300, 400, 500)))
    first = ("Turnover", 150, 192)
    assert names_under(line(530, first, *NAMES[1:]), units)[0][0].startswith("Turnover")


def test_a_footnote_mark_under_a_name_is_no_name() -> None:
    """`Others *` with a second `*` set just under it (Asia Commercial FY2007): the mark put a
    boundary through the name, and made a title of the name beside it."""
    marked = line(530, NAMES[0], ("Others", 270, 296), ("*", 296.5, 299), *NAMES[2:])
    names, titles = names_under(marked, line(522, ("*", 301, 303)))
    assert [names[1][:6], *names[2:]] == ["Others", *(word for word, _, _ in NAMES[2:])]
    assert titles == []
    # Nor is the name over it a title, where the mark stands under no edge of it.
    assert names_under(line(530, *NAMES), line(522, ("*", 391, 393)))[1] == []


def test_a_name_whose_column_holds_nothing_is_no_part_of_the_next_ones() -> None:
    """`Eliminated` and `Total` (Sinofert FY2007): the results of the segments print nothing under
    the first, and the total was `Eliminated Total`, a third segment."""
    header = line(530, *NAMES[:3], ("Eliminated", 425, 455), ("Total", 482, 500))
    assert names_under(header)[0] == [*(word for word, _, _ in NAMES[:3]), "Total"]
    # Two words of one name stand closer than two names do.
    header = line(530, *NAMES[:3], ("Mainland", 445, 474), ("China", 480, 500))
    assert names_under(header)[0][3] == "Mainland China"


def test_a_page_number_in_the_margin_is_no_column() -> None:
    """`68 69`, printed beside two rows of a table (Asia Commercial FY2010), made a first column,
    which took a line of the rows' names (`The People's Republic of`) for its name."""
    rows = [
        line(500 - 15 * n, (name, 40, 80), *(("1,234", x - 25, x) for x in (200, 300, 400, 500)))
        for n, name in enumerate(("Revenue", "Profit", "Assets"))
    ]
    header = line(530, *NAMES)
    (grid,) = pt.page_blocks(
        [header, *rows[:2], line(478, ("68", 10, 20), ("69", 120, 130)), rows[2]]
    )
    assert isinstance(grid, pt.Grid)
    assert grid.names == [word for word, _, _ in NAMES]
    assert [r.label for r in grid.rows] == ["Revenue", "Profit", "Assets"]
    # A row's one figure, under the others of its column, is a figure.
    (grid,) = pt.page_blocks([header, *rows[:2], line(478, ("69", 290, 300)), rows[2]])
    assert isinstance(grid, pt.Grid)
    assert ["", "69", "", ""] in [r.cells for r in grid.rows]


def words_of_a_page(*texts: tuple[str, float]) -> list[str]:
    """The words read off a page 300 points wide with each text set at its x."""
    document = pdfium.PdfDocument.new()
    page = document.new_page(300, 200)
    font = pdfium_c.FPDFText_LoadStandardFont(document.raw, b"Helvetica")
    for text, x in texts:
        shape = pdfium_c.FPDFPageObj_CreateTextObj(document.raw, font, 10)
        pdfium_c.FPDFText_SetText(shape, (ctypes.c_ushort * (len(text) + 1))(*map(ord, text), 0))
        pdfium_c.FPDFPageObj_Transform(shape, 1, 0, 0, 1, x, 100)
        pdfium_c.FPDFPage_InsertObject(page.raw, shape)
    pdfium_c.FPDFPage_GenerateContent(page.raw)
    return [w.s for w in pt.page_words(document, 0)]


def test_a_few_words_off_the_page_are_not_read() -> None:
    """Sino Land's report of 2021 keeps its layout's style names left of the paper: they were the
    page's left edge, so the heading above a table read as part of its header."""
    printed = [("Revenue" * 6, 5), ("Profit" * 6, 5)]
    assert len(words_of_a_page(("Body", -80), *printed, ("X", 320))) == 2


def test_the_other_half_of_a_spread_is_read() -> None:
    """NWS Holdings saves a spread as two pages, each with the words of both (FY2020 to FY2023):
    its segments' columns run from one to the other."""
    assert words_of_a_page(("Roads", 40), ("Construction", 340)) == ["Roads", "Construction"]


def test_a_total_without_a_label_is_what_its_column_comes_to() -> None:
    """Asia Commercial's places (FY2010) end in a line of totals with no label: its non-current
    assets add up to theirs and stood beside the split."""
    places = [("China", ["646", "20"]), ("Hong Kong", ["130", "61"]), ("Switzerland", ["1", "22"])]
    names = ["Revenues from external customers", "Non-current assets"]

    def found_in(rows: list[tuple[str, list[str]]], revenue: float) -> dict[str, tuple[int, float]]:
        return en_note._totals_down(grid(names, rows), VOCABULARY.note, revenue)

    found = found_in([*places, ("", ["777", "103"])], 777)
    assert found["long_lived_assets"] == (3, 103)
    # One that adds up nothing is a place whose name is lost.
    lost = [*places, ("", ["223", "7"]), ("Total", ["1,000", "110"])]
    found = found_in(lost, 1000)
    assert found["long_lived_assets"] == (4, 110)
    # A place that happens to equal the ones above it has a name.
    equal = [*places[:2], ("Switzerland", ["776", "81"]), ("Total", ["1,552", "162"])]
    found = found_in(equal, 1000)
    assert found["long_lived_assets"] == (3, 162)
    # Kerry's results by market (FY2025) have one under each kind of property, and one of all.
    kinds = [("China", ["3,760", "20"]), ("Hong Kong", ["1,040", "61"]), ("", ["4,800", "81"])]
    found = found_in([*kinds, *kinds, ("", ["9,600", "162"])], 9_600)
    assert "long_lived_assets" not in found
    # With more places after it, it is a part of the company.
    found = found_in([*kinds, ("Japan", ["4,800", "5"])], 4_800)
    assert "long_lived_assets" not in found
    # What a new standard adds to each segment (Hong Kong and China Gas FY2019) is no split.
    assert "long_lived_assets" not in found_in([*places, ("", ["777", "103"])], 40_628)


def test_a_first_line_that_ends_where_the_figures_do_is_no_title() -> None:
    """Kerry's `Non current` over `assets*` (FY2009): the mark hangs out of the column, so the two
    lines share no edge."""
    header = line(530, *NAMES[:3], ("assets*", 474, 506))
    names, titles = names_under(line(545, ("Non", 448, 466), ("current", 469, 500)), header)
    assert (names[3], titles) == ("Non current assets*", [])


def test_columns_named_alike_are_told_apart_by_their_titles() -> None:
    """Hopson sets `SC` and `NC` under `Property development` and under `Commercial properties`."""
    names = [("SC", 188, 200), ("NC", 288, 300), ("SC", 388, 400), ("NC", 488, 500)]
    titles = line(545, ("Property", 200, 235), ("development", 238, 290),
                  ("Commercial", 402, 440), ("properties", 443, 485))  # fmt: skip
    rows = [
        line(500 - 15 * n, (name, 40, 80), *(("1,234", x - 25, x) for x in (200, 300, 400, 500)))
        for n, name in enumerate(("Revenue", "Profit", "Assets"))
    ]

    def named(*columns: tuple[str, float, float]) -> list[str]:
        # The unit over the figures, and one title of them all, stand between.
        units = line(515, *(("HK$\u2019000", x - 24, x) for x in (200, 300, 400, 500)))
        whole = line(538, ("Reportable", 270, 330), ("segments", 333, 380))
        page = pt.page_blocks([titles, whole, line(530, *columns), units, *rows])
        report = cast("en_note.Report", SimpleNamespace(blocks=lambda _: page))
        (table,) = en_note.note_blocks(report, [0], 2025)
        assert isinstance(table, pt.Grid)
        return table.names

    one, two = "Property development \u2013 ", "Commercial properties \u2013 "
    assert named(*names) == [f"{one}SC", f"{one}NC", f"{two}SC", f"{two}NC"]
    # Two figures of each segment, and names that differ already, are left as they are.
    figures = [("Revenue", 170, 200), ("Results", 270, 300), ("Revenue", 370, 400),
               ("Results", 470, 500)]  # fmt: skip
    assert named(*figures) == ["Revenue", "Results", "Revenue", "Results"]
    assert named(*NAMES) == [word for word, _, _ in NAMES]


def test_a_name_printed_in_two_columns_is_one_name() -> None:
    assert en_note._labelled("Giordano Ladies Giordano Ladies") == "Giordano Ladies"
    assert en_note._labelled("BSX BSX") == "BSX"
    assert en_note._labelled("Hong Kong") == "Hong Kong"


def test_a_year_in_the_sentence_above_does_not_undo_the_line_of_years() -> None:
    """Seazen's revenue (FY2013): the sentence that introduces it, set wide, ends in `2013`, over
    the column of 2012."""
    rows = [
        line(500 - 15 * n, (name, 40, 80), ("1,234", 175, 200), ("5,678", 275, 300))
        for n, name in enumerate(("Sales", "Rents", "Others"))
    ]
    years = line(530, ("2013", 180, 200), ("2012", 280, 300))
    said = line(545, ("ended", 178, 200), ("2013", 280, 300))
    (table,) = pt.page_blocks([said, years, *rows])
    assert isinstance(table, pt.Grid)
    assert table.years == [2013, 2012]


@pytest.mark.parametrize(("gap", "columns"), [(2.0, 1), (24.0, 2)])
def test_a_gutter_is_wider_than_a_space(gap: float, columns: int) -> None:
    """Longfor's page (FY2022): its English is running text set to the right of a table's labels,
    and one space ran down through them."""
    words: list[pt.Word] = []
    for n in range(12):
        y = 700 - 15 * n
        words += [pt.Word("Additions", 60, 110, y, 8), pt.Word("to", 113, 125, y, 8),
                  pt.Word("current", 128, 250, y, 8)]  # fmt: skip
        words += [pt.Word("assets", 250 + gap + 30 * k, 276 + gap + 30 * k, y, 8) for k in range(8)]
    assert len(pt.page_columns(words)) == columns


def test_a_sentence_set_wide_is_no_line_of_names() -> None:
    """Seazen's `Turnover of the Group consists of the following` (FY2013) is stretched to its
    column, each word a space and a half from the next: seven names over the table."""
    said = ["Turnover", "of", "the", "group", "consists", "of", "the", "following"]
    stretched = [(w, 60 + 55 * n, 60 + 55 * n + 49.0) for n, w in enumerate(said)]
    assert pt._prose(line(545, *stretched), 1000)
    # Names set as close (Henderson Land FY2011) have none of a sentence's small words.
    names = ["Property", "development", "Property", "leasing", "Hotel", "operation",
             "Department", "store"]  # fmt: skip
    close = [(w, 60 + 55 * n, 60 + 55 * n + 49.0) for n, w in enumerate(names)]
    assert not pt._prose(line(545, *close), 1000)
    # Names stand further apart than that.
    apart = [(w, 60 + 65 * n, 60 + 65 * n + 49.0) for n, w in enumerate(said)]
    assert not pt._prose(line(545, *apart), 1000)


def test_a_list_of_expenses_is_given_no_heading_of_revenue() -> None:
    """Swire's `Expenses by Nature` (FY2019), 75,263 m of a revenue of 85,652 m, was read as what
    its revenue is earned from, under the heading of the page before it."""
    costs = grid([""], [("Cost of goods sold", ["36,285"]), ("Staff costs", ["17,656"])])
    titles = ["6. Expenses by Nature", "Expenses included in cost of sales are as follows:"]
    for title in (titles[0], "COSTS AND EXPENSES BY NATURE"):
        over = [title, titles[1]]
        page: list[pt.Block] = [*over, costs]
        assert list(en_note._headed(page, en_note.REVENUE_NOTE, VOCABULARY.note)) == page
        assert sn.kind_of_headings([en_note.REVENUE_NOTE, *over], VOCABULARY.note) == "skip"
    assert sn.kind_of_headings(["Revenue by nature"], VOCABULARY.note) == "product"


@pytest.mark.parametrize(("words_left", "columns"), [(2, 1), (0, 2), (6, 2)])
def test_a_table_of_two_years_beside_prose_is_not_cut_from_its_names(
    words_left: int, columns: int
) -> None:
    """Haidilao's note (FY2023) is prose over a table with its names on the left, two years on the
    right and Chinese between them, which is left out. A page of prose in two columns, with figures
    down the right one, stays two."""
    words: list[pt.Word] = []
    for n in range(12):
        y = 700 - 15 * n
        for x in (60, 420):
            words += [pt.Word("revenue", x + 36 * k, x + 34 + 36 * k, y, 8) for k in range(6)]
    for n in range(4):
        y = 500 - 15 * n
        words += [pt.Word("delivery", 60 + 36 * k, 94 + 36 * k, y, 8) for k in range(words_left)]
        words += [pt.Word("1,041,475", 420, 460, y, 8), pt.Word("1,280,100", 480, 520, y, 8)]
    assert len(pt.page_columns(words)) == columns


def _over_a_list(*above: str) -> list[pt.Block]:
    listed = pt.Grid(
        ["", ""], [pt.Row("Tea", ["9", "8"]), pt.Row("Rice", ["5", "4"])], [2020, 2019]
    )
    printed = pt.Grid(["", ""], [pt.Row("Tea", ["9", "8"])], [2020, 2019], "", listed.groups)
    page: list[pt.Block] = [*above, printed, pt.ONE_LIST, listed]
    return en_note._read_as(page, 2020, {99.0}, VOCABULARY.note, folded=True)[0]


def test_what_introduces_the_revenue_ends_what_stands_over_it() -> None:
    """SY Holdings FY2020: `Information about major customers`, a sentence on them, then `An
    analysis of the Group's revenue is as follows` over its list. And Poly Property's list stands
    under `Timing of revenue recognition`."""
    customers = "Information about major customers"
    said = "(i) An analysis of the Group\u2019s revenue for the period is as follows:"
    assert en_note.DOWN_THE_ROWS not in _over_a_list(customers, "None is over 10%.")
    assert en_note.DOWN_THE_ROWS in _over_a_list(customers, "None is over 10%.", said)
    assert en_note.DOWN_THE_ROWS not in _over_a_list(said, customers)
    assert en_note.DOWN_THE_ROWS in _over_a_list("Timing of revenue recognition", "Management")


def test_a_service_recognised_in_two_ways_is_one_line() -> None:
    """Poly Property FY2025 prints each service as a heading over when it is recognised."""
    table = _rows(
        ("Property management", []), ("Over time", ["13,150", "11,674"]),
        ("Value-added services", []), ("Over time", ["1,399", "1,647"]),
        ("Over the lease term", ["237", "313"]),
        ("Community services", []), ("Over time", ["1,973", "1,909"]),
        ("At a point in time", ["367", "799"]),
        ("", ["17,126", "16,342"]),
    )  # fmt: skip
    blocks = pt.by_section(table)
    listed = blocks[blocks.index(pt.ONE_LIST) + 1]
    assert isinstance(listed, pt.Grid)
    assert {r.label: r.cells[0] for r in listed.rows} == {
        "Property management": "13,150", "Value-added services": "1,636",
        "Community services": "2,340", "Total": "17,126",
    }  # fmt: skip


def test_one_line_of_contracts_does_not_make_a_list_of_sales_one_of_recognition() -> None:
    """Haichang (FY2018) lists its sales of 2017 under its `Revenue from contracts with customers`
    of 2018. Alone beside rent, that line says how revenue is recognised."""
    contracts = ("Revenue from contracts with customers", ["1,696", "\u2013"])
    rent = ("Gross rental income", ["94", "96"])
    sales = [(name, ["\u2013", "100"]) for name in ("Tickets", "Property", "Food", "Goods")]
    assert en_note._of_recognition(_rows(contracts, rent), some=True)
    assert not en_note._of_recognition(_rows(contracts, *sales, rent), some=True)
    # Kingboard lists its eight kinds of income beside its segments, one of them `Revenue recognised
    # over time`: only where a note gave no split is such a list read.
    assert en_note._of_recognition(_rows(contracts, *sales, rent))
    # So the first reading leaves it out, and the later ones, for a kind of split still missing, do
    # not.
    listed = _rows(contracts, *sales, rent)
    report = cast("en_note.Report", SimpleNamespace(blocks=lambda _: [listed]))
    assert en_note.note_blocks(report, [0], 2025) == []
    assert en_note.note_blocks(report, [0], 2025, totals_first=True) != []


def test_a_table_whose_only_figure_column_is_its_total_has_no_segments_down_it() -> None:
    """Sands China sets its casinos, rooms and malls across, with their total, and its resorts
    down; Wharf sets figures across, most of them ones the reader has no name for."""
    resorts = grid(["Casino", "Rooms", "Mall", "Food and beverage", "Total net revenues"], [])
    assert not en_note._figures_across(resorts, VOCABULARY.note)
    assert en_note._figures_across(grid(WHARF_COLUMNS, WHARF), VOCABULARY.note)
    wharf = ["Revenue", "Operating profit", "Decrease in fair value of investment properties",
             "Other net charge", "Net finance costs", "Joint ventures", "Associates"]  # fmt: skip
    assert en_note._figures_across(grid(wharf, []), VOCABULARY.note)


def test_a_subtotal_is_no_segment_over_its_parts() -> None:
    """AK Medical FY2022 prints `Subtotal from main operation` over the same products by kind."""

    def table(name: str) -> pt.Grid:
        rows = [(name, ["1,199", "724"]), ("Hips", ["912", "560"]), ("Knees", ["287", "164"])]
        return grid(["Revenue", "Operating profit"], rows)

    def over(name: str) -> int:
        return len(en_note._lines_over_their_parts(table(name), {1_202.0}, VOCABULARY.note))

    assert (over("Joint products"), over("Subtotal from main operation")) == (1, 0)
