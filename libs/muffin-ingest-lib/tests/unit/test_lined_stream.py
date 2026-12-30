"""A page that is one run of text, read as tables (`facets.lined`), and short placed notes.

The markup is the converters' own, cut to what matters: a spacer holding a space parts two cells, an
empty one is a kern inside a word or a figure, and nothing marks where a line ends. Each test is a
report that was unread, or misread, on 2026-12-30.
"""

from __future__ import annotations

import gzip
import html as htmllib
import re
from collections import defaultdict
from pathlib import Path

import pytest

from muffin_ingest.facets import esef, lined, positioned
from tests.unit import esef_rules

FIXTURES = Path(__file__).parent.parent / "fixtures" / "esef"

GAP = '<span class="_ _2bf"> </span>'
KERN = '<span class="_ _25"></span>'
WORD = '<span class="_ _9"> </span>'


def _page(*cells: str) -> str:
    """Cells as Johnson Service's report sets them, a kern inside each longer one. Eight more gaps
    than a short page has, so that it is known for a converted one."""
    kerned = [c if len(c) < 4 or c == "Total" else c[:2] + KERN + c[2:] for c in cells]
    return f"<span>{GAP.join([*kerned, *[''] * 24])}</span>"


def _tables(html: str) -> list[list[list[str]]]:
    """Each table's rows, a spanning cell repeated over its columns."""
    out = []
    for table in re.findall(r"<table>(.*?)</table>", html):
        rows = []
        for row in re.findall(r"<tr>(.*?)</tr>", table):
            cells = re.findall(r'<td(?: colspan="(\d+)")?>(.*?)</td>', row)
            rows.append([htmllib.unescape(c) for n, c in cells for _ in range(int(n or 1))])
        out.append(rows)
    return out


def test_a_row_is_a_label_and_the_figures_after_it() -> None:
    """Travis Perkins: names over a year each, and no line anywhere."""
    page = _page(
        "4. Segmental information", "£m", "Merchanting", "Toolstation", "Total",
        "2025 revenue", "3,722.2", "842.4", "4,564.6",
        "Segment assets", "2,888.0", "726.6", "3,614.6",
    )  # fmt: skip
    assert lined.is_lined(page)
    assert _tables(lined.rebuild(page)) == [
        [
            ["", "Merchanting", "Toolstation", "Total"],
            ["2025 revenue", "3,722.2", "842.4", "4,564.6"],
            ["Segment assets", "2,888.0", "726.6", "3,614.6"],
        ]
    ]


def test_a_name_s_second_line_unnames_the_whole_header() -> None:
    """Chesnara prints `Other Group` above its other names and `activities` under it. Taken in
    reading order the names number the columns exactly, every one over its neighbour's figures, and
    the split still adds up. The control is the same page with the name on one line."""
    rows = ("Insurance revenue", "72.6", "79.5", "40.9", "186.3")  # fmt: skip
    more = ("Net result", "1.0", "2.0", "3.0", "7.0", "Costs", "1", "2", "3", "9")
    wrapped = ("Other Group", "UK", "Sweden" + WORD + "activities", "Total")
    prose = ("the terms" + WORD + "of the contracts" + WORD + "are as set out" + WORD + "below.",)
    assert not _tables(lined.rebuild(_page(*prose, *wrapped, *rows, *more)))
    named = ("UK", "Sweden", "Other Group activities", "Total")
    assert _tables(lined.rebuild(_page(*prose, *named, *rows, *more)))[0][0] == ["", *named]


def test_names_on_two_lines_are_joined_only_where_they_say_so() -> None:
    """discoverIE: `Magnetics | Sensing & | Unallocated` over `& Controls | Connectivity | Costs`.
    Without the ampersands the same six could be paired either way, and are not."""
    rows = ("Revenue", "267.0", "176.3", "-", "443.3", "Result", "41.7", "31.4", "(12)", "61.1")
    says = ("Magnetics", "Sensing &", "Unallocated", "& Controls", "Connectivity", "Costs", "Total")
    assert _tables(lined.rebuild(_page(*says, *rows)))[0][0] == [
        "", "Magnetics & Controls", "Sensing & Connectivity", "Unallocated Costs", "Total",
    ]  # fmt: skip
    silent = tuple(n.replace(" &", "").replace("& ", "") for n in says)
    assert not _tables(lined.rebuild(_page(*silent, *rows)))


def test_a_header_off_by_one_is_refused_by_its_figures() -> None:
    """Neste's regions: the line before the names ends in a figure with nothing after it, and the
    total's name runs into the next label. Six names stand over six figures, each a column off."""
    glued = (
        "2 218Pohjois- ja 2021", "Suomi", "Muut Pohjoismaat", "Muut Euroopan maatEtelä-Amerikka",
        "Muut maat", "KonserniLiikevaihto", "4 877", "2 603", "3 122", "3 230", "162", "13 994",
        "Pitkäaikaiset varat", "2 666", "2", "78", "1 027", "3 773", "7 546",
    )  # fmt: skip
    assert not _tables(lined.rebuild(_page(*glued)))
    # And where nothing is glued: the rows end in a total that no name says.
    rows = ("Revenue", "10", "20", "5", "35", "Assets", "7", "8", "9", "24")
    assert not _tables(lined.rebuild(_page("Notes", "North", "South", "West", *rows)))
    named = _tables(lined.rebuild(_page("North", "South", "West", "Group total £m", *rows)))
    assert named[0][0] == ["", "North", "South", "West", "Group total £m"]
    whole = (
        "Revenue",
        "10",
        "20",
        "5",
        "9",
        "Assets",
        "7",
        "8",
        "9",
        "2",
    )  # Four regions, no total.
    assert _tables(lined.rebuild(_page("North", "South", "West", "East", *whole)))


def test_a_total_glued_to_the_first_label_is_the_last_name() -> None:
    """Ebro's `España | Europa | Resto | TOTALIngresos del segmento`, over four figures."""
    page = _page(
        "España", "Europa", "Resto", "TOTALIngresos del segmento", "262.767", "1.190.206",
        "780.843", "2.233.816", "Ventas entre segmentos", "-16.267", "-75.809", "-1", "-92.077",
    )  # fmt: skip
    table = _tables(lined.rebuild(page))[0]
    assert table[0] == ["", "España", "Europa", "Resto", "TOTAL"]
    assert table[1][:2] == ["Ingresos del segmento", "262.767"]


def test_a_year_over_two_calendar_ones_does_not_break_off() -> None:
    page = _page("2022/23", "2021/22", "Germany", "117.5", "35.2", "Other", "20.0", "6.4")
    assert _tables(lined.rebuild(page))[0][0] == ["", "2022/23", "2021/22"]


def test_a_total_spelt_out_and_glued_is_a_name_of_its_own() -> None:
    """Elopak's `To talCartons and closures`: the last column and the first row."""
    page = _page(
        "EMEA", "Americas", "To" + WORD + "talCartons and closures", "671,025", "256,522",
        "927,547", "Equipment", "36,307", "2,183", "38,490",
    )  # fmt: skip
    table = _tables(lined.rebuild(page))[0]
    assert [row[0] for row in table] == ["", "Cartons and closures", "Equipment"]
    assert table[0][1:3] == ["EMEA", "Americas"]


def test_the_word_for_the_labels_is_no_column() -> None:
    """Acciona's `División | Ventas` over two figures a row: `Ventas` stood over the profits."""
    rows = ("Generación", "1.510", "1.561", "Construcción", "6.949", "478")
    assert not _tables(lined.rebuild(_page("División", "Ventas", *rows)))
    named = _tables(lined.rebuild(_page("División", "Ventas", "Resultado", *rows)))
    assert named[0][0] == ["", "Ventas", "Resultado"]


def test_names_begun_on_the_line_above_leave_the_header_unread() -> None:
    """Neste: `Other | Other | North and | Other`, the year, then `Finland | Nordic countries |
    European countries | South America | Group`."""
    page = _page(
        "Other", "Other", "North and", "2023", "Finland", "Nordic countries", "South America",
        "Group", "Revenue", "6,515", "3,278", "6,437", "16,230", "Assets", "2", "3", "4", "9",
    )  # fmt: skip
    assert not _tables(lined.rebuild(page))


def test_a_figure_glued_to_the_next_label_ends_its_row() -> None:
    """RCS MediaGroup's `7,4 | 845,0Incidenza %`: the total stood in the next row's label."""
    page = _page(
        "Italia", "Spagna", "Totale", "Ricavi netti", "610,4", "227,2",
        "837,6Incidenza sul totale", "72,2%", "27,8%", "100,0%",
    )  # fmt: skip
    assert _tables(lined.rebuild(page))[0] == [
        ["", "Italia", "Spagna", "Totale"],
        ["Ricavi netti", "610,4", "227,2", "837,6"],
        ["Incidenza sul totale", "72,2%", "27,8%", "100,0%"],
    ]


def test_a_year_over_the_labels_is_no_name() -> None:
    """Indutrade: `2023 | Benelux | DACH | Elim.` over four, the total named elsewhere."""
    rows = ("Net sales", "5 178", "2 656", "-108", "7 726", "Result", "588", "385", "15", "988")
    assert not _tables(lined.rebuild(_page("2023", "Benelux", "DACH", "Elim.", *rows)))


def test_a_total_every_row_adds_up_to_needs_no_name() -> None:
    """Buzzi's countries over cement and concrete, whose names stand on three lines each. The last
    figure of every row is the sum of the others; one that is not leaves the page as text."""
    names = ("Calcestruzzo", "Cemento", "E aggregati", "E clinker", "Naturali", "Totale")
    rows = (
        "Italia", "478.441", "327.450", "805.891",
        "Germania", "445.111", "320.416", "765.527",
        "Polonia", "114.502", "59.213", "173.715",
        "Russia", "294.011", "-", "294.011",
        "1.332.065", "707.079", "2.039.144",
    )  # fmt: skip
    table = _tables(lined.rebuild(_page("2024", *names, *rows)))[0]
    # The others are kept, unnamed: nothing a report prints is dropped.
    assert table[0] == ["", "", "", "Total"]
    assert table[1] == ["Italia", "478.441", "327.450", "805.891"]
    assert table[-1] == ["", "1.332.065", "707.079", "2.039.144"]
    wrong = tuple("999.527" if c == "765.527" else c for c in rows)
    assert not _tables(lined.rebuild(_page("2024", *names, *wrong)))


def test_a_name_spans_whole_rounds_of_the_years_under_it() -> None:
    """Lindab: `2025 | 2024` six times over. Four names of three columns each divide the twelve, and
    would give each two and a half segments' figures."""
    years = ("2025", "2024") * 6
    row = ("Nettoomsättning", *(str(n) for n in range(101, 113)))
    more = ("Rörelseresultat", *(str(n) for n in range(201, 213)))
    four, six = ("Övrigt", "Totalt", "Eliminering", "Summa"), tuple("ABCDEF")
    assert not _tables(lined.rebuild(_page(*four, *years, *row, *more)))
    assert _tables(lined.rebuild(_page(*six, *years, *row, *more)))[0][0] == [
        "", *(n for n in six for _ in range(2)),
    ]  # fmt: skip


def test_the_years_may_stand_over_the_names_and_close_the_table_before() -> None:
    """Electrolux Professional: two years over the segments of each, then a table of countries. The
    second row of years begins it, and read as one the two gave neither."""
    names = ("Storkök", "Tvätt", "Totalt") * 2
    page = _page(
        "2025", "2024", "Mkr", *names,
        "Nettoomsättning", "7 317", "4 852", "12 169", "7 585", "4 998", "12 583",
        "Resultat", "450", "725", "1 175", "637", "752", "1 389",
        "Geografisk information", "2025", "2024",
        "USA", "2 746", "2 946", "Italien", "1 546", "1 591", "Övriga", "7 877", "8 046",
    )  # fmt: skip
    business, countries = _tables(lined.rebuild(page))
    assert business[0] == ["", *["2025"] * 3, *["2024"] * 3] and business[1] == ["", *names]
    assert countries[0] == ["", "2025", "2024"] and countries[1] == ["USA", "2 746", "2 946"]


def test_a_caption_after_the_last_column_and_a_footnote_are_no_names() -> None:
    """Johnson Service prints `To ta l | Balance sheet information`; Axfood `City Gross | 1)`."""
    page = _page(
        "HORECA", "Workwear", "1)", "To ta l", "Balance sheet information",
        "Segment assets", "397.2", "164.2", "561.4", "Additions", "28.3", "5.3", "33.6", "1)",
    )  # fmt: skip
    assert _tables(lined.rebuild(page))[0] == [
        ["", "HORECA", "Workwear", "Total"],
        ["Segment assets", "397.2", "164.2", "561.4"],
        ["Additions", "28.3", "5.3", "33.6"],
    ]


def test_the_first_name_is_no_caption() -> None:
    """Castellum: nine regions over two years each, and a caption after them. Ten cells over nine
    pairs, and the first was taken for the caption: Väst stood over Stockholm's figures."""
    names = ("Stockholm", "Väst", "Mitt", "Summa segment")
    page = _page(
        *names, "Rörelsesegment, mkr", *("2025", "2024") * 4,
        "Intäkter", "2 378", "2 541", "1 826", "1 835", "1 804", "1 752", "6 008", "6 128",
        "Kostnader", "666", "678", "571", "521", "529", "501", "1 766", "1 700",
    )  # fmt: skip
    table = _tables(lined.rebuild(page))[0]
    assert table[0] == ["", *(n for n in names for _ in range(2))]
    assert table[2][:3] == ["Intäkter", "2 378", "2 541"]


def test_a_first_name_is_the_caption_where_the_rest_run_to_the_total() -> None:
    """Balder sets `Regioner` over its labels, then seven regions and `Koncernen`, by year."""
    lines = (
        ("Regioner", "Helsingfors", "Stockholm", "Koncernen"),
        ("Mkr", *("2023", "2022") * 3),
        ("Hyresintäkter", "2 859", "2 606", "1 795", "1 618", "4 654", "4 224"),
        ("Fastighetskostnader", "940", "813", "420", "393", "1 360", "1 206"),
    )
    table = _tables(lined._assemble([lined._Line(list(line)) for line in lines]))[0]
    assert table[0] == ["Regioner", *(n for n in lines[0][1:] for _ in range(2))]


def test_strays_do_not_make_a_page_a_placed_one() -> None:
    """Endesa's classes lay its page out, and a few of its lines are placed besides. Read by those
    few alone, its table of countries was lost."""
    stray = '<span style="position:absolute;left:1px;top:1px;">x</span>' * 6
    page = _page("Alfa", "Beta", "Total", "Ventas", "1", "2", "3", "Gastos", "4", "5", "9")
    assert positioned.is_positioned(page + stray) and not _tables(positioned.rebuild(page + stray))
    assert _tables(esef._as_tables(page + stray))[0][0] == ["", "Alfa", "Beta", "Total"]


def test_a_second_year_printed_after_the_first_stays_its_row() -> None:
    """Vitrolife's eight figures a row are four regions in two years, not a row and its total."""
    names = ("EMEA", "Americas", "APAC", "Total") * 2
    rows = (
        "Nettoomsättning", "1 302", "1 141", "997", "3 440", "1 376", "1 148", "1 085", "3 609",
        "Resultat", "463", "309", "419", "1 190", "497", "366", "523", "1 385",
    )  # fmt: skip
    table = _tables(lined.rebuild(_page("2025", "2024", *names, *rows)))[0]
    assert table[2] == list(rows[:9]) and table[3] == list(rows[9:])


def test_a_page_whose_every_cell_is_its_own_line_is_one_run() -> None:
    """Buzzi sets each cell as a cleared span, with no spacer at all."""
    cells = ("Milioni", "Italia", "USA", "Totale", "Ricavi", "818", "1.726", "2.544") + ("",) * 20
    page = "".join(f'<span style="display:inherit;clear:left;">{c}</span>' for c in cells)
    assert (
        _tables(lined.rebuild(page + page))
        == [[["", "Italia", "USA", "Totale"], ["Ricavi", "818", "1.726", "2.544"]]] * 2
    )


def test_two_figures_in_one_cell_are_two() -> None:
    """Wetherspoon: `Bar | 1,218,543 1,167,450`."""
    page = _page("2025", "2024", "Bar", "1,218,543 1,167,450", "Food", "807,868", "773,002")
    assert _tables(lined.rebuild(page))[0][1:] == [
        ["Bar", "1,218,543", "1,167,450"],
        ["Food", "807,868", "773,002"],
    ]


def test_a_stated_width_parts_cells_as_a_class_does() -> None:
    """Diös: a spacer 43 px wide is a gap, one of 2 px a space between words."""

    def spacer(px: float) -> str:
        return f'<span style="width: {px}px; font-size: 9.75px;"><span> </span></span>'

    cells = ("Dalarna", "Gävle", "Totalt", "Hyres" + spacer(2) + "intäkter", "475", "464", "939")
    page = f"<span>{spacer(43.7).join([*cells, *['Drift', '1', '2', '3'], *[''] * 24])}</span>"
    assert _tables(lined.rebuild(page))[0] == [
        ["", "Dalarna", "Gävle", "Totalt"],
        ["Hyres intäkter", "475", "464", "939"],
        ["Drift", "1", "2", "3"],
    ]


def test_a_short_note_and_one_placed_in_em_are_rebuilt() -> None:
    """Harvia's table of regions is seven placed lines; ChemoMetec's lines are placed in em."""

    def line(top: float, *cells: tuple[float, str], unit: str) -> str:
        return "".join(
            f'<div style="position:absolute;left:{x}{unit};top:{top}{unit};">{text}</div>'
            for x, text in cells
        )

    def note(unit: str, per: float) -> str:
        return f'<div style="position:relative">{
            "".join(
                line(top / per, (0, name), (200 / per, a), (300 / per, b), unit=unit)
                for top, name, a, b in (
                    (0, "EUR thousand", "2025", "2024"),
                    (20, "Europe", "46,560", "43,757"),
                    (40, "Asia", "55,596", "52,686"),
                )
            )
        }</div>'

    for page in (note("px", 1), note("em", 10)):
        assert positioned.is_positioned(page)
        table = re.findall(r"<tr>(.*?)</tr>", positioned.rebuild(page))
        assert ["Europe" in r and "46,560" in r and "43,757" in r for r in table].count(True) == 1


def test_a_footnote_s_stars_are_no_part_of_a_name() -> None:
    page = _page("2025", "2024", "APAC***", "21,218.5", "17,167.4", "EMEA", "7,807.8", "3,773.0")
    assert "<td>APAC</td>" in esef._as_tables(page)


# ── Placed pages whose text or tables stand side by side ───────────────────────────────────────


def _placed(*lines: tuple[float, float, str]) -> str:
    """Lines as `(left, top, text)`, each a placed element, in one page."""
    spans = "".join(
        f'<div style="position:absolute;left:{x}px;top:{y}px;font-size:10px;">{text}</div>'
        for x, y, text in lines
    )
    return f'<div style="position:relative">{spans}</div>'


def _rows(*rows: tuple[float, tuple[tuple[float, str], ...]]) -> str:
    return _placed(*((x, y, text) for y, row in rows for x, text in row))


PROSE = "Revenue is measured at the fair value of the consideration"


def test_two_tables_side_by_side_are_two() -> None:
    """Bavarian Nordic's products beside its countries: `Rabipur` had the USA's sales, and as both
    lists come to the same total the split added up."""
    page = _rows(
        (0, ((0, "DKK thousand"), (150, "2023"), (200, "2022"), (300, "DKK thousand"),
             (450, "2023"), (500, "2022"))),
        (20, ((0, "Rabipur"), (150, "1,161"), (200, "879"), (300, "USA"), (450, "2,577"),
              (500, "841"))),
        (40, ((0, "Encepur"), (150, "416"), (200, "298"), (300, "Canada"), (450, "1,556"),
              (500, "197"))),
        (60, ((0, "Vivotif"), (150, "118"), (200, "44"), (300, "France"), (450, "740"),
              (500, "268"))),
    )  # fmt: skip
    products, countries = (
        [[cell for cell in row if cell] for row in table]
        for table in _tables(positioned.rebuild(page))
    )
    assert products[1] == ["Rabipur", "1,161", "879"] and len(products) == 4
    assert countries[1] == ["USA", "2,577", "841"] and len(countries) == 4


def test_text_beside_a_table_is_no_part_of_its_names() -> None:
    """Ambu's accounting policy, and NTG's: the text above the table is its heading, and the rest
    of it (`Major customers`) comes after. The table over both columns keeps its own names."""
    page = _rows(
        (0, ((0, "Result"), (400, "7"), (500, "8"))),
        (20, ((0, "Segment information"),)),
        (40, ((0, PROSE), (300, "(DKKm)"), (400, "2023"), (500, "2022"))),
        (60, ((0, PROSE), (300, "Endoscopy"), (400, "2,687"), (500, "2,324"))),
        (80, ((0, PROSE), (300, "Anaesthesia"), (400, "1,093"), (500, "1,126"))),
        (100, ((0, PROSE), (300, "Monitoring"), (400, "995"), (500, "994"))),
        (120, ((0, "Major customers"),)),
    )
    html = positioned.rebuild(page)
    tables = _tables(html)
    assert tables[0] == [["Result", "7", "8"]]
    assert [row[0] for row in tables[1]] == ["(DKKm)", "Endoscopy", "Anaesthesia", "Monitoring"]
    assert html.index("Segment information") < html.index("Endoscopy")
    assert html.index("Major customers") > html.index("Monitoring")


def test_a_header_printed_again_begins_the_next_table() -> None:
    """Lerøy's sales by product and, under them, by currency."""
    head = ((0, "Operating revenue"), (150, "2024"), (200, "2023"))
    page = _rows(
        (0, head),
        (20, ((0, "Salmon"), (150, "13"), (200, "14"))),
        (40, ((0, "Total"), (150, "31"), (200, "30"))),
        (60, ((0, "Information on currency"),)),
        (80, head),
        (100, ((0, "NOK"), (150, "77"), (200, "92"))),
    )
    html = positioned.rebuild(page)
    assert [[row[0] for row in table] for table in _tables(html)] == [
        ["Operating revenue", "Salmon", "Total"],
        ["Operating revenue", "NOK"],
    ]
    assert "<p>Information on currency</p>" in html


def test_a_repeated_header_takes_its_first_line_with_it() -> None:
    """Vicat's `Béton` stands over `et granulats`, on a line too short to be known by itself."""
    head = ((150, "Ciment"), (300, "granulats"), (450, "Total"))

    def page(year: str, *between: tuple[int, tuple[tuple[int, str], ...]]) -> str:
        return _rows(
            (0, ((150, "2023"), (300, "Béton"))), (10, head),
            (20, ((0, "Ventes"), (150, "1 964"), (300, "1 363"), (450, "3 327"))),
            *between,
            (50, ((150, year), (300, "Béton"))), (60, head),
            (70, ((0, "Actifs"), (150, "2 153"), (300, "1 470"), (450, "3 623"))),
        )  # fmt: skip

    title = (40, ((0, "Exercice"), (150, "précédent")))
    # The year over the header is title enough.
    for html in (page("2023", title), page("2022")):
        tables = _tables(positioned.rebuild(html))
        assert len(tables) == 2
        assert all("Béton" in table[0] and "granulats" in table[1] for table in tables)
    # With nothing between them, and nothing new above them, it is one table going on.
    assert len(_tables(positioned.rebuild(page("2023")))) == 1


def test_a_table_whose_names_hold_sentences_is_left_as_text() -> None:
    """ALK's `Sale of goods | up-front payments, …` leaves no telling whose name is whose."""
    rows = tuple(
        (y, ((0, name), (90, PROSE), (400, "4,723"), (500, "4,411")))
        for y, name in ((0, "Sale of goods"), (20, "Royalties"))
    )
    assert not _tables(positioned.rebuild(_rows(*rows)))
    # One such row says no more than itself: the name is the part that is one.
    page = _rows(*rows[:1], (20, ((0, "Royalties"), (400, "99"), (500, "93"))))
    assert [row[0] for row in _tables(positioned.rebuild(page))[0]] == [
        "Sale of goods",
        "Royalties",
    ]


# ── Real reports, cut on 2026-12-30 to what the reader opens ─────────────────────────────────────


def _revenue(name: str) -> dict[tuple[str, str], dict[str, float]]:
    """Every placed split of revenue or total income: (axis, year) -> member -> millions."""
    body = gzip.decompress((FIXTURES / f"{name}.json.gz").read_bytes())
    out: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
    for f in esef.read_report(body, esef_rules.vocabulary()).note.facts:
        learned = f.metric_code in ("revenue", "total_income")
        if f.partition_id == 1 and learned and f.parent_member is None:
            key = (f.axis.removeprefix("esef:"), str(f.period_ending)[:4])
            out[key][f.member_code.removeprefix("esef:")] = round(f.value / 1e6, 1)
    return dict(out)


@pytest.mark.parametrize(
    ("name", "axis", "year", "split"),
    [
        ("travis_perkins_2025-12-31", "segments", "2025",
         {"Merchanting": 3722.2, "Toolstation": 842.4}),
        ("electrolux_professional_2025-12-31", "segments", "2024",
         {"Storkök och dryck": 7585.0, "Tvätt": 4998.0}),
        ("sectra_2026-04-30", "segments", "2026",
         {"Imaging IT Solutions": 3042.6, "Secure Communications": 452.8,
          "Business Innovation": 46.2, "Övrig verksamhet": 0.1}),
        ("castellum_2025-12-31", "segments", "2025",
         {"Stockholm": 2378.0, "Väst": 1826.0, "Mitt": 1804.0, "Mälardalen": 1344.0,
          "Öresund": 1438.0, "Finland": 673.0, "Coworking": 204.0}),
        ("dios_2025-12-31", "segments", "2024",
         {"Dalarna": 464.0, "Gävle": 269.0, "Sundsvall": 381.0, "Åre/Östersund": 419.0,
          "Umeå": 356.0, "Skellefteå": 207.0, "Luleå": 430.0}),
        ("buzzi_2024-12-31", "geography", "2024",
         {"Italia": 805.9, "Stati Uniti d'America": 1726.8, "Germania": 765.5,
          "Lussemburgo e Paesi Bassi": 181.5, "Polonia": 173.7, "Russia": 294.0,
          "Repubblica Ceca e Slovacchia": 208.4, "Ucraina": 71.3, "Brasile": 85.8}),
        ("harvia_2025-12-31", "geography", "2025",
         {"Northern Europe": 46.6, "Continental Europe": 55.6, "North America": 75.8,
          "APAC & MEA": 21.0}),
        ("ntg_2024-12-31", "segments", "2024",
         {"Road & Logistics": 6618.0, "Air & Ocean": 2734.0}),
        ("ntg_2024-12-31", "geography", "2023",
         {"Denmark": 2884.0, "USA": 1124.0, "Sweden": 1440.0, "Germany": 499.0, "Finland": 620.0,
          "Other": 1771.0}),
        ("bavarian_nordic_2023-12-31", "segments", "2023",
         {"Rabipur/RabAvert": 1161.2, "Encepur": 416.8, "Vivotif": 118.9, "Vaxchora": 23.7,
          "Other product sale": 156.5, "Mpox/smallpox vaccine sale": 5027.0,
          "Contract work": 158.3}),
        # Products over the traffic areas they are sold in, as the heading says.
        ("finnair_2025-12-31", "products", "2025",
         {"Matkustajatuotot": 2445.8, "Lisämyynti": 200.4, "Rahti": 205.1, "Matkapalvelut": 254.8}),
        # Its regions are what the revenue note splits; its divisions stand across them.
        ("nolato_2025-12-31", "geography", "2025",
         {"Europa": 5649.0, "Nordamerika": 2737.0, "Asien": 909.0, "Övriga Världen": 167.0}),
        # And its markets, read as such, came to nothing: the note is about the two divisions.
        ("hexpol_2024-12-31", "segments", "2024",
         {"Compounding": 18921.0, "Engineered Products": 1516.0}),
        # Another year of the segments, from a table that was taken for regions.
        ("schouw_2025-12-31", "segments", "2024",
         {"BioMar": 16616.0, "GPV": 8929.0, "Hydra-Specma": 3031.0, "Borg Automotive": 1971.0,
          "Fibertex Personal Care": 1871.0, "Fibertex Nonwovens": 2247.0, "Parent company": 0.0}),
        # Regions that ARE the segments keep their place: `Air` and `Rail` stand beside them.
        ("ssp_2025-09-30", "segments", "2025",
         {"North America": 852.3, "Continental Europe": 1204.5, "UK": 961.7, "APAC & EEME": 620.0,
          "Non": 0.0}),
        # The year alone parts two tables under one header.
        ("instalco_2024-12-31", "geography", "2023",
         {"Sverige": 9962.0, "Övriga Norden": 4317.0}),
        # `2022` stands alone over the third segment, and is no part of its name.
        ("norbit_2022-12-31", "segments", "2022",
         {"Oceans": 443.0, "Connectivity": 308.0, "PIR": 456.5}),
        # The next table's header, printed under its own title: orders, then sales.
        ("alfa_laval_2023-12-31", "segments", "2023",
         {"Energy": 19269.0, "Food & Water": 25280.0, "Marine": 19049.0,
          "Operations & Övrigt": 0.0}),
        ("vicat_2023-12-31", "segments", "2022",
         {"Ciment": 1964.4, "Béton et granulats": 1362.7, "Autres produits et services": 315.1}),
        # A header printed twice over one table: four divisions, one below the other.
        ("hikma_2022-12-31", "segments", "2022",
         {"Injectables": 1141.0, "Generics": 672.0, "Branded": 691.0, "Others": 13.0}),
        # Held to a balance-sheet figure of the same table until its flows had to be a year's.
        ("kbc_2023-12-31", "segments", "2022",
         {"Belgium Business Unit": 6039.0, "Czech Republic Business Unit": 2023.0,
          "International Markets Business Unit": 1837.0, "Group Centre": 136.0}),
    ],
)  # fmt: skip
def test_a_report_with_no_table_of_its_own_is_read(
    name: str, axis: str, year: str, split: dict[str, float]
) -> None:
    assert _revenue(name)[(axis, year)] == split


def test_a_header_that_cannot_be_matched_to_its_columns_gives_no_split() -> None:
    """Chesnara's names stand on two lines, and the page does not say which half is whose."""
    assert _revenue("chesnara_2025-12-31") == {}
