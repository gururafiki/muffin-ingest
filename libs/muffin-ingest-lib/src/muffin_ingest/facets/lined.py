"""A page converted to positioned text whose stylesheet the report does not carry, as tables.

SOME EUROPEAN NOTES PLACE THEIR TEXT BY CSS CLASS ALONE. Measured 2026-12-24 over every ESEF report
held, 173 unread segment notes hold no `<table>` and state no distance `positioned` could read: the
classes that place each piece (`l3878 t5543`, `sht6497 shl154956`, `y1fbe x28c`) point into a
stylesheet outside the tagged block. A class still says WHICH PIECES SHARE A LINE, and the order of
the pieces along a line is the order of its columns:

  - `po0 … l<left> t<top>`: a cell a `div`, one `t` class a line (Acciona, Wärtsilä, Aker);
  - `sht<top> shl<left>`: a cell a paragraph, one `sht` class a line (Reply, Acea);
  - `t m0 … y<top>`: a line a `div`, or a cell a `div` with one `y` class a line, and a wide gap
    a spacer holding a space (Generali, Storebrand).

  - no line at all (measured 2026-12-30: 25 of the 555 companies looked at; Travis Perkins, Axfood,
    Nexi, Castellum): the whole page is one run of text, and a cell ends at a spacer, held by a
    class or a stated width. A row is then a label and the figures after it (`_streamed`).

COLUMNS ARE PLACED BY COUNTING, NEVER GUESSED. A table's width is the number of figures most of its
rows hold. A row holding fewer cannot say which columns it leaves empty, so it is kept as text after
the table and is no row of it; a header row must hold one name a column, or one over each equal
group of them (segments over years). A table whose header holds any other number is not rebuilt.
"""

from __future__ import annotations

import html as htmllib
import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from html.parser import HTMLParser
from itertools import pairwise

from .positioned import is_figure

_TAG = re.compile(r"<[^>]*>")
_CELL_DIV = re.compile(
    r'<div class="po\d+ [^"]*?\bt(?P<line>\d+)"[^>]*>'
    r'(?P<text>(?:[^<]|<div class="d\d[^>]*>\s*</div>'
    r"|<(?!/?div)[^>]*>)*)</div>"
)
_PARAGRAPH = re.compile(r"<p\b[^>]*>(?P<text>.*?)</p>", re.S)
_SHT = re.compile(r"\bsht(\d+)")
_LINE_DIV = re.compile(
    r'<div class="t(?:_\d+)? m\w+ (?P<classes>[^"]*)"[^>]*>(?P<text>.*?)</div>', re.S
)
_Y = re.compile(r"\by([0-9a-f]+)\b")
#: A spacer holding a space: a gap between two pieces of a line, by its width's class.
_GAP = re.compile(r'<span class="_+\d* (_\w+)"[^>]*>\s+</span>')
#: How many placed pieces make a block a converted page.
PLACED = 20
#: A line longer than this is prose.
PROSE = 90
#: A spacer this wide (px) parts two cells; a narrower one, two words.
WIDE = 12.0
_YEARS = re.compile(r"^(19|20)\d\d\*?$")
#: A cell that captions the labels, not a column: a unit or a date.
_CAPTION = re.compile(
    r"(?i)[€£$%()]|\d|\b(millions?|milioni|millones|miljoner|millioner|thousands?|migliaia|miles"
    r"|milliers|tusental|euros?|eur|[mt]?sek|[mt]?nok|[mt]?dkk|m?eur|mkr|tkr|mill|mio)\b"
)
_OUTLINE = re.compile(r"^\d{1,2}(\.\d{1,2})*$")
_DATED = re.compile(r"\b(19|20)?\d\d\*?$")


@dataclass(slots=True)
class _Line:
    cells: list[str]


#: A spacer's class in a page with no lines: `_ _2bf`, `__10 _1a7`, `__14 gs30_3`.
_SPACER = re.compile(r"^_+\d*\s+(\w+)$")
_WIDTH = re.compile(r"(?<![\w-])width\s*:\s*([\d.]+)px")
_CLEARED = re.compile(r"clear\s*:\s*left")
_SIZE = re.compile(r"(?<![\w-])font-size\s*:\s*([\d.]+)px")
#: A heading, a sentence or a unit among a header's names: never a column's name itself.
_NAME = 45
_ENDED = re.compile(r"[.:;]$")
#: `Summa segment`, `Totale segmenti`.
_TOTAL_OF = re.compile(
    r"(?i)^((total|totalt|totale|summa|sum) [^\W\d_]+( [^\W\d_]+)?"
    r"|(the )?(group|koncernen|konsernet|konserni) (total|totalt|yhteensä))$"
)
_MONEY = re.compile(
    r"(?i)\(?([€£$]['\u2019]?(000s?|m|k|bn|million)?|\bmeur|\bmsek|\bmnok|\bmdkk)\)?(?!\w)"
)
#: A name that begins with a figure, no year: the end of the line before the names.
_FIGURED = re.compile(r"^\(?-?\d{1,3}([ .,\u00a0]\d{3})+")
#: A titled section, `3. Segmentsrapportering`, and a footnote's mark standing as a cell, `1)`.
_TITLED = re.compile(r"^\d{1,2}(\.\d{1,2})*\.?\s+[^\W\d]")
_MARK = re.compile(r"^(\d{1,2}\)|\*+)$")
#: Two or more figures in one cell, each with its thousands or decimals marked:
#: `1,218,543 1,167,450`.
_RUN_ON = re.compile(
    r"^(\(?-?\d{1,3}([.,]\d{3})*[.,]\d+\)?\s+)+\(?-?\d{1,3}([.,]\d{3})*[.,]\d+\)?$"
)
_GLUED = re.compile(
    r"^(\(?-?(?:\d{1,3}(?:[ .,\u00a0]\d{3})+(?:[.,]\d{1,2})?|\d+[.,]\d{1,2})\)?\s?%?)([^\W\d_].*)$"
)
#: What a table's labels are, over them.
_LABELS = re.compile(
    r"(?i)^(divisi[oó]n(es|s|i)?|segment(o|os|e|s|er|i)?|regions?|regioner|regi[oó]n(es)?|countr(y|ies)"
    r"|pa[ií]s(es)?|paes[ei]|land|marknad(er)?|[aá]reas?( geogr[aá]ficas?)?|business units?"
    r"|(rörelse)?segment)$"
)
#: And a header's total with the first row's label: Ebro's `TOTALIngresos del segmento`.
_GLUED_TOTAL = re.compile(
    r"^(TOTAL|Totalt|Totale|Total(?!Energies)|Summa|Koncernen|Konsern|Konserni|Group|Yhteensä)"
    r"([A-ZÅÄÖÉ].+)$"
)
#: Elopak's `To talCartons and closures`.
_GLUED_SPACED = re.compile(r"^(?:To[ \x1f]ta[ \x1f]?l|T[ \x1f]otal)([A-Z][a-z].+)$")
#: How a name broken over two lines shows it: the first part ends so, or the second begins so.
_GOES_ON = re.compile(r"(&|/|-|(?<=\s)(and|och|og|ja|e|et|y|und))$", re.I)
_CARRIED = re.compile(r"^(&|/|[a-zà-ÿ])")
#: Stands where two pieces were joined because the second goes on in lower case. In a sentence that
#: is what it is. IN A HEADER IT IS A NAME'S SECOND LINE, and whose cannot be told: Chesnara's
#: `activities` belongs to `Other Group`, printed above the others, and joined to its neighbour it
#: gave every division the figures of the one beside it. The split still added up.
_JOIN = "\x1f"
#: What a header calls its last column, spaces and case aside (`To ta l`).
_TOTAL = re.compile(
    r"^(total|totalt|totale|totals|totaal|i ?alt|summa|sum|group|gruppo|grupo|groupe|koncern(en)?"
    r"|konsern(et|i)?|consolidated|consolidato|yhteensä)$"
)
_UNIT = re.compile(
    r"(?i)^\(?\s*(in\s+|i\s+|amounts in\s+)?([€£$%]\s?(m|k|000|million|bn)?|[€£$]?'?000|"
    r"([mtk]?(sek|nok|dkk|eur|gbp|usd|isk)|mkr|tkr|kr|mnkr|m€|k€)"
    r"(\s?(m|mn|million|thousand))?"
    r"|(millions?|milioni|miljoner|millioner|migliaia|miles|thousands?)"
    r"(\s+(of|di|de|d')\s*\w+)?|note)\s*\)?$"
)


def is_lined(html: str) -> bool:
    """A block with no table whose text is placed by class, or parted by spacers alone."""
    return "<table" not in html and (_family(html) is not None or _is_stream(html))


def _is_stream(html: str) -> bool:
    wide = sum(float(w) >= WIDE for w in _WIDTH.findall(html))
    # Or each piece of text its own line, a cell or a whole row (Buzzi, Hill & Smith).
    pieces = len(_CLEARED.findall(html))
    return max(len(_GAP.findall(html)), wide, pieces) > PLACED


def _family(html: str) -> str | None:
    counts = {
        "cells": len(re.findall(r'<div class="po\d+ ', html)),
        "paragraphs": len(_SHT.findall(html)),
        "lines": len(re.findall(r'<div class="t(?:_\d+)? m\w+ ', html)),
    }
    family = max(counts, key=lambda k: counts[k])
    return family if counts[family] > PLACED else None


def rebuild(html: str) -> str:
    """The block as paragraphs and the tables its lines count out to, or those its cells do read as
    one run: whichever finds more rows."""
    family = _family(html)
    read = _assemble(_lines(html, family)) if family is not None else ""
    streamed = _assemble(_streamed(html), counted=True) if _is_stream(html) else ""
    return streamed if not read or streamed.count("<tr") > read.count("<tr") else read


def _lines(html: str, family: str) -> list[_Line]:
    return (
        _keyed([(m["line"], _clean(m["text"])) for m in _CELL_DIV.finditer(html)])
        if family == "cells"
        else _keyed(
            [
                (key[1], _clean(m["text"]))
                for m in _PARAGRAPH.finditer(html)
                if (key := _SHT.search(m["text"])) is not None
            ]
        )
        if family == "paragraphs"
        else _spaced(html)
    )


def _assemble(lines: list[_Line], counted: bool = False) -> str:
    """The lines as paragraphs and tables. `counted`: the page says nothing of where a line ends, so
    its rows and header were counted out, and a header must name its total to be believed."""
    out: list[str] = []
    block: list[_Line] = []
    for line in lines:
        if len(line.cells) == 1 and len(line.cells[0]) > PROSE:
            out.append(_block(block, counted))
            block = []
            out.append(_text(line))
        else:
            block.append(line)
    out.append(_block(block, counted))
    return "".join(out)


def _clean(html: str) -> str:
    return re.sub(r"\s+", " ", htmllib.unescape(_TAG.sub("", html))).strip()


def _text(line: _Line) -> str:
    return f"<p>{htmllib.escape(' '.join(line.cells))}</p>"


def _keyed(pieces: Sequence[tuple[str, str]]) -> list[_Line]:
    """Consecutive pieces of one line class, as lines."""
    lines: list[_Line] = []
    last: str | None = None
    for key, text in pieces:
        if not text:
            continue
        if key != last or not lines:
            lines.append(_Line([]))
        lines[-1].cells.append(text)
        last = key
    return lines


def _spaced(html: str) -> list[_Line]:
    """Lines whose cells are parted by spacers. A spacer's class names its width and no more, so
    which widths part words is learnt from the prose: the gaps inside a long line with no figure
    whose pieces mostly go on in lower case, as a header's names and dates do not."""
    raw: list[tuple[str | None, list[tuple[str, str]]]] = []  # (line class, [(gap before, text)])
    for m in _LINE_DIV.finditer(html):
        pieces: list[tuple[str, str]] = []
        gap, at = "", 0
        for g in _GAP.finditer(m["text"]):
            pieces.append((gap, m["text"][at : g.start()]))
            gap, at = g[1], g.end()
        pieces.append((gap, m["text"][at:]))
        cleaned = [(g, t) for g, p in pieces if (t := _clean(p))]
        if cleaned:
            y = _Y.search(m["classes"])
            raw.append((y[1] if y else None, cleaned))
    words: set[str] = set()
    for _, pieces in raw:
        texts = [t for _, t in pieces]
        goes_on = sum(t[:1].islower() for t in texts[1:])
        prose = sum(map(len, texts)) > PROSE and 2 * goes_on > len(texts) - 1
        if prose and not any(is_figure(t) for t in texts):
            words |= {g for g, _ in pieces if g}
    lines: list[_Line] = []
    last: str | None = None
    for key, pieces in raw:
        cells: list[str] = []
        for gap, text in pieces:
            apart = not cells or is_figure(text) or is_figure(cells[-1])
            if gap in words and not apart:
                cells[-1] += " " + text
            else:
                cells.append(text)
        if key is not None and key == last and lines:
            lines[-1].cells += cells
        else:
            lines.append(_Line(cells))
        last = key
    return lines


class _Pieces(HTMLParser):
    """A page's text and its gaps, in order: `("t", text)` and `("g", which gap)`."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.pieces: list[tuple[str, str]] = []
        self.open: list[tuple[str, int, str | None]] = []  # (tag, first piece, gap if it is blank)

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in ("br", "img", "hr"):
            self.pieces.append(("g", "line"))
            return
        given = dict(attrs)
        style = given.get("style") or ""
        gap: str | None = None
        if (spacer := _SPACER.match((given.get("class") or "").strip())) is not None:
            gap = spacer[1]
        elif (width := _WIDTH.search(style)) is not None:
            size = _SIZE.search(style)
            gap = "wide" if float(width[1]) >= max(WIDE, float(size[1]) if size else 0) else ""
        if tag in ("div", "p", "li") or "clear:left" in style.replace(" ", ""):
            self.pieces.append(("g", "line"))
        self.open.append((tag, len(self.pieces), gap))

    def handle_endtag(self, tag: str) -> None:
        at = next((i for i in range(len(self.open) - 1, -1, -1) if self.open[i][0] == tag), None)
        if at is None:
            return
        _, first, gap = self.open[at]
        del self.open[at:]
        if gap is None or any(kind == "g" or t.strip() for kind, t in self.pieces[first:]):
            return
        # A SPACER HOLDING A SPACE IS A GAP; AN EMPTY ONE, A KERN INSIDE A WORD, unless it is wide.
        blank = "".join(t for _, t in self.pieces[first:])
        del self.pieces[first:]
        if gap == "wide" or (gap and blank):
            self.pieces.append(("g", gap))
        elif blank:
            self.pieces.append(("t", " "))

    def handle_data(self, data: str) -> None:
        self.pieces.append(("t", data))


def _cells(html: str) -> list[str]:
    """The page's cells, in reading order."""
    parser = _Pieces()
    parser.feed(html)
    raw: list[tuple[str, str]] = []  # (the gap before it, its text)
    gap, text = "line", ""
    for kind, value in [*parser.pieces, ("g", "line")]:
        if kind == "t":
            text += value
            continue
        if cleaned := re.sub(r"\s+", " ", text).strip():
            raw.append((gap, cleaned))
            gap = value
        elif value == "line":
            gap = value
        text = ""
    # WHICH GAPS PART WORDS is learnt from what follows them: text goes on in lower case after a
    # justified line's spaces, and a cell mostly begins with a capital or a figure.
    follows: dict[str, Counter[bool]] = {}
    for (_, before), (key, after) in pairwise(raw):
        if key != "line" and not is_figure(before) and not is_figure(after):
            follows.setdefault(key, Counter())[after[:1].islower()] += 1
    words = {key for key, n in follows.items() if n[True] > n[False]}
    cells: list[str] = []
    for key, cell in raw:
        if _MARK.match(cell):
            continue
        if cells and cell[:1].islower() and re.search(r"[^\W\d]-$", cells[-1]):
            cells[-1] = cells[-1][:-1] + cell  # A name hyphenated over two lines.
        elif key in words and cells and not is_figure(cell) and not is_figure(cells[-1]):
            cells[-1] += _JOIN + cell
        else:
            cells.append(cell)
    return cells


def _parted(cell: str) -> list[str]:
    """What ends a line and what begins the next, set with nothing between them, as two cells. A
    total's figure and a name, `2 218Pohjois- ja`; or a total's name and a label,
    `TOTALIngresos del segmento`: left as one, the header is a name short or a stray one long."""
    if (spaced := _GLUED_SPACED.match(cell)) is not None:
        return ["Total", spaced[1]]
    glued = _GLUED.match(cell) or _GLUED_TOTAL.match(cell)
    return [glued[1], glued[2]] if glued is not None else [cell]


def _streamed(html: str) -> list[_Line]:
    """A page with no lines, as lines: a row is a label and the figures after it, up to the next
    label; the texts before the label are the header's names, or a heading."""
    lines: list[_Line] = []
    texts: list[str] = []
    figures: list[str] = []

    def flush() -> None:
        nonlocal texts, figures
        if figures and all(map(_YEARS.match, figures)):
            # Years are a header's, and one alone is a caption: no row's figure.
            lines.extend(_headed(texts))
            lines.append(_Line(figures))
        else:
            after = figures.pop() if len(figures) > 2 and _YEARS.match(figures[-1]) else None
            label = texts.pop() if texts and figures else ""
            while texts and label[:1].islower():
                label = f"{texts.pop()} {label}"  # A label wrapped over two lines.
            lines.extend(_headed(texts))
            if figures:
                lines.extend(_halves(label.replace(_JOIN, " "), figures, lines))
            if after is not None:
                # The year of the next table, unless the row above says it is this one's column.
                if lines and len(_figures(lines[-1])[1]) + 1 == _width_above(lines):
                    lines[-1].cells.append(after)
                else:
                    lines.append(_Line([after]))
        texts, figures = [], []

    for cell in (part for whole in _cells(html) for part in _parted(whole)):
        if _RUN_ON.match(cell):
            figures += cell.split()
            continue
        if is_figure(cell):
            if figures and _YEARS.match(figures[0]) and not _YEARS.match(cell):
                flush()
            figures.append(cell)
            continue
        if figures:
            flush()
        texts.append(cell)
    flush()
    return lines


def _headed(texts: list[str]) -> list[_Line]:
    """The texts before a row, as lines: each run of names one line, a heading, a sentence or a unit
    its own. A unit goes before the names it stands under, or it would part them from their row."""
    lines: list[_Line] = []
    names: list[str] = []
    for raw in texts:
        spaced = raw.count(" ") > 1 and _TOTAL.match(raw.replace(" ", "").lower())
        text = "Total" if spaced else raw  # `To ta l`
        whole = text.replace(_JOIN, " ")
        if _UNIT.match(text):
            if not lines or lines[-1].cells != [whole]:
                lines.append(_Line([whole]))
        elif (
            len(text) > _NAME
            or _ENDED.search(text)
            or (_TITLED.match(text) and not _DATED.search(text))
        ):
            lines += [_Line(names)] if names else []
            lines.append(_Line([whole]))
            names = []
        else:
            names.append(text)
    if any(_JOIN in n for n in names):
        return [*lines, _Line([" ".join(names).replace(_JOIN, " ")])]
    # SECTIONS' CAPTIONS AFTER THE LAST COLUMN: `Workwear | Segments | Total | Balance sheet`.
    last = max((i for i, n in enumerate(names) if _is_total(n)), default=0)
    if last >= 2:
        return [*lines, _Line(names[: last + 1]), *(_Line([n]) for n in names[last + 1 :])]
    return lines + ([_Line(names)] if names else [])


def _bare(name: str) -> str:
    """A column's name without its unit: `Total £m`, `(£000s) Consolidated (£000s)`."""
    return _MONEY.sub("", name).strip()


def _is_total(name: str) -> bool:
    bare = _bare(name)
    return bool(_TOTAL.match(bare.replace(" ", "").lower()) or _TOTAL_OF.match(bare))


def _unwrapped(names: list[str], width: int) -> list[str] | None:
    """A header set on two lines, read line by line: `Magnetics | Sensing & | Costs | & Controls |
    Connectivity | central | Total` is four columns. Only where the parts themselves say so: one
    ends or begins as half a name does, and none says otherwise."""
    m = width - 1
    if m < 2 or len(names) < 2 * m + 1 or not _is_total(names[-1]):
        return None
    first, second = names[-2 * m - 1 : -m - 1], names[-m - 1 : -1]
    says = any(map(_GOES_ON.search, first)) or any(map(_CARRIED.match, second))
    if not says or any(map(_CARRIED.match, first)) or any(map(_GOES_ON.search, second)):
        return None
    return [*(f"{a} {b}" for a, b in zip(first, second, strict=True)), names[-1]]


def _width_above(lines: list[_Line]) -> int:
    """How many figures the row before the last one holds."""
    return len(_figures(lines[-2])[1]) if len(lines) > 1 else 0


def _halves(label: str, figures: list[str], above: list[_Line]) -> list[_Line]:
    """A row twice as long as the one above it is two: the second is a total with no label."""
    half = len(figures) // 2
    if half >= 2 and len(figures) == 2 * half and above and len(_figures(above[-1])[1]) == half:
        return [_Line([label, *figures[:half]] if label else figures[:half]), _Line(figures[half:])]
    return [_Line([label, *figures] if label else figures)]


def _figures(line: _Line) -> tuple[str, list[str]]:
    """A line as its label and its figures; no figures where text follows one."""
    outline = len(line.cells) > 1 and _OUTLINE.match(line.cells[0]) and not is_figure(line.cells[1])
    skip = 1 if outline else 0  # Generali numbers its lines: `3.1`, then the name.
    k = next((i for i, c in enumerate(line.cells) if i >= skip and is_figure(c)), len(line.cells))
    rest = line.cells[k:]
    if not all(is_figure(c) for c in rest):
        return " ".join(line.cells), []
    return " ".join(line.cells[:k]), rest


def _block(lines: list[_Line], counted: bool = False) -> str:
    """The lines between two paragraphs: each run of figure rows under its header as a table."""
    rows = [_figures(line) for line in lines]
    data = [bool(label) and len(f) >= 2 and not all(map(_YEARS.match, f)) for label, f in rows]
    out: list[str] = []
    start = 0
    while start < len(lines):
        first = next((i for i in range(start, len(lines)) if data[i]), None)
        if first is None:
            out += [_text(line) for line in lines[start:]]
            break
        end = first
        gap = 0
        for i in range(first, len(lines)):
            # Two lines in a row with no figure at all close a table: the next one's title.
            gap = 0 if rows[i][1] else gap + 1
            if i > first and len(lines[i].cells) > 1 and all(map(_YEARS.match, lines[i].cells)):
                break  # A row of years is the next table's header.
            if gap > 2 or (i > first and not rows[i][1] and len(lines[i].cells) > 2):
                # Or a line of names: the header of the next (Reply sets 2025, then 2024).
                break
            if data[i]:
                end = i
        if end + 1 < len(rows) and not rows[end + 1][0]:
            end += len(rows[end + 1][1]) == len(rows[end][1])  # A total printed with no label.
        widths = Counter(len(rows[i][1]) for i in range(first, end + 1) if data[i])
        # THE COMMONEST WIDTH A HEADER AGREES WITH: most of Reply's rows leave its intersegment
        # column empty, and only the header and the revenue row hold all nine.
        tables = (
            _table(lines, rows, start, first, end, w, counted) for w, _ in widths.most_common()
        )
        out.append(
            next((t for t in tables if t), None)
            or _by_total(lines, rows, start, first, end, widths)
            or "".join(_text(line) for line in lines[start : end + 1])
        )
        start = end + 1
    return "".join(out)


def _amount(figure: str) -> float | None:
    """A printed figure, its last mark a decimal one when one or two digits follow it."""
    bare = re.sub(r"[()\s\u00a0%]", "", figure)
    if bare in ("-", "\u2013", "\u2014"):
        return 0.0
    sign = -1.0 if figure.strip().startswith("(") or bare[:1] in "-\u2013\u2212" else 1.0
    bare = bare.lstrip("-\u2013\u2212")
    if (m := re.match(r"^([\d.,]*?)[.,](\d{1,2})$", bare)) is not None:
        whole, part = re.sub(r"[.,]", "", m[1]), m[2]
    else:
        whole, part = re.sub(r"[.,]", "", bare), "0"
    return sign * float(f"{whole or 0}.{part}") if (whole + part).isdigit() else None


def _period(cells: list[str]) -> int:
    """After how many cells a row repeats itself; its length where it does not."""
    n = len(cells)
    return next(p for p in range(1, n + 1) if n % p == 0 and cells == cells[:p] * (n // p))


def _by_total(
    lines: list[_Line],
    rows: list[tuple[str, list[str]]],
    start: int,
    first: int,
    end: int,
    widths: Counter[int],
) -> str:
    """The rows with their last column alone named, where every row says it is the total: the sum of
    the others. The header names more or fewer columns than there are, so no other can be, and none
    needs to be for the rows to be read (Buzzi's countries, over cement and concrete)."""
    width = next(iter(w for w, _ in widths.most_common()), 0)
    held = [i for i in range(first, end + 1) if len(rows[i][1]) == width]
    if width < 3 or len(held) < 4:
        return ""
    if not all(_sums(rows[i][1]) or _alone(rows[i][1]) for i in held):
        return ""
    if not any(sum(1 for a in rows[i][1] if _amount(a)) > 2 for i in held):
        return ""  # One part a row is no evidence of a sum.
    html = "".join(
        f"<tr>{''.join(f'<td>{htmllib.escape(c)}</td>' for c in (rows[i][0], *rows[i][1]))}</tr>"
        for i in held
    )
    return (
        "".join(_text(line) for line in lines[start:first])
        + f"<table><tr>{'<td></td>' * width}<td>Total</td></tr>{html}</table>"
        + "".join(_text(lines[i]) for i in range(first, end + 1) if i not in held)
    )


def _sums(figures: list[str]) -> bool:
    """Whether the last figure is the sum of the others, each rounded by itself."""
    amounts = [a for f in figures if (a := _amount(f)) is not None]
    if len(amounts) < len(figures):
        return False
    *parts, total = amounts
    decimals = (re.search(r"[.,](\d{1,2})\)?$", f) for f in figures)
    place = 10.0 ** -max(len(m[1]) if m else 0 for m in decimals)
    return sum(p != 0 for p in parts) > 1 and abs(sum(parts) - total) <= place * len(parts)


def _alone(figures: list[str]) -> bool:
    """Whether a row holds one part and its total, or nothing."""
    amounts = [_amount(f) for f in figures]
    return (
        None not in amounts
        and sum(1 for a in amounts[:-1] if a) < 2
        and (amounts[-1] == sum(a or 0 for a in amounts[:-1]))
    )


def _breaks_off(name: str) -> bool:
    """Whether a name ends as half of one does, the year after it aside: `Pohjois- ja 2021`, but
    not Whitbread's `2022/23`."""
    stem = _DATED.sub("", name).strip()
    return bool(_GOES_ON.search(stem)) and any(map(str.isalpha, stem))


def _astray(header: list[list[str]], rows: list[tuple[str, list[str]]]) -> bool:
    """Whether a counted header cannot stand over the figures it was counted onto: the rows end in
    their total and no name says so, or a name begins with a figure or breaks off. Neste's header
    lost `Konserni` and gained the end of the line before it, `2 218Pohjois- ja`: as many names as
    columns, each over its neighbour's figures, and the split still added up."""
    names = [n for line in header for n in line]
    if any(map(_FIGURED.match, names)) or any(map(_breaks_off, names)):
        return True
    if any(map(_is_total, names)) or all(_DATED.search(_bare(n)) for n in names):
        return False
    width = max(map(len, header), default=0)
    full = [f for _, f in rows if len(f) == width > 2 and not _alone(f)]
    return 2 * sum(map(_sums, full)) > len(full)


def _table(
    lines: list[_Line],
    rows: list[tuple[str, list[str]]],
    start: int,
    first: int,
    end: int,
    width: int,
    counted: bool,
) -> str:
    """The rows `first` to `end` as a table of `width` columns under the header above them; empty
    when no header of that width stands there."""
    header: list[tuple[str, list[str], int]] = []  # (label cell, names, columns each spans)
    top = first
    captions = 0
    while top > start:
        cells = lines[top - 1].cells
        n = len(cells)
        captioned = _YEARS.match(cells[0]) and not all(map(_YEARS.match, cells))
        if counted and n > 1 and (captioned or _LABELS.match(cells[0])):
            # The year or the word for what the labels are stands over them, and is no column's
            # name (Indutrade's `2023 | Benelux`; Acciona's `División | Ventas`, two figures a row).
            cells, n = cells[1:], n - 1
        if n == 1 and captions < 3 and (_YEARS.match(cells[0]) or not is_figure(cells[0])):
            if len(cells[0]) > _NAME:
                break
            captions += (
                1  # A section's caption, a unit or the year, between the names and the rows.
            )
            top -= 1
            continue
        if not header and (whole := _unwrapped(cells, width)) is not None:
            cells, n = whole, width
        if any(is_figure(c) and not _YEARS.match(c) for c in cells):
            break  # A row of figures whose label stands on another line.
        # Names over groups of columns only above a full row of dates: Acea's last header line
        # holds two of its ten names, the others wrapped on the lines above it.
        dated = bool(header) and header[0][2] == 1 and all(map(_DATED.search, header[0][1]))
        # And a name spans whole rounds of the dates. Lindab's `2025 | 2024` six times over cannot
        # stand under four names of three columns each.
        period = _period(header[0][1]) if dated else 1
        if n == width:
            placed = ("", cells, 1)
        elif n == width + 1 and (_CAPTION.search(cells[0]) or all(map(_DATED.search, cells[1:]))):
            # One name more than the columns: the first is the labels' caption only where it reads
            # as one. Storebrand's five countries stand over rows whose fourth is empty, and read
            # as a caption `Norge` gave every country the figures of the one before it.
            placed = (cells[0], cells[1:], 1)
        elif dated and 2 <= n < width and width % n == 0 and (width // n) % period == 0:
            placed = ("", cells, width // n)
        elif header and 2 <= n < width and width % n == 0 and all(map(_YEARS.match, cells)):
            placed = ("", cells, width // n)  # The years over the names, not under them.
        elif (
            # The first is the labels' caption, not a name: it says so, or the rest run to the total
            # over a round of the dates each (Balder: `Regioner`, seven regions and `Koncernen`).
            # Else the others are one short.
            dated
            and 3 <= n <= width
            and (
                _CAPTION.search(cells[0])
                or (_is_total(cells[-1]) and width == period * (n - 1) and period > 1)
            )
            and width % (n - 1) == 0
            and (width // (n - 1)) % period == 0
        ):
            placed = (cells[0], cells[1:], width // (n - 1))
        else:
            break
        header.insert(0, placed)
        top -= 1
    above = lines[top - 1].cells if top > start else []
    if counted and header and len(above) > 1 and any(map(_breaks_off, above)):
        # HALF THE NAMES ARE ON THE LINE ABOVE, and whose they are it does not say: Neste's `Other |
        # Other | North and | Other` over `Nordic countries | European countries | South America`.
        return ""
    before = [_text(line) for line in lines[start:top]]
    before += [_text(line) for line in lines[top:first] if len(line.cells) == 1]
    named = [name for _, names, _ in header for name in names]
    if counted and _astray([names for _, names, _ in header], rows[first : end + 1]):
        return ""
    if not any(name for name in named if not _YEARS.match(name)) and not (
        len(named) == width == len(set(named))  # One column a year says all there is to say.
    ):
        return ""
    html = ["<table>"]
    for label, names, span in header:
        cells_html = "".join(f'<td colspan="{span}">{htmllib.escape(n)}</td>' for n in names)
        html.append(f"<tr><td>{htmllib.escape(label)}</td>{cells_html}</tr>")
    after: list[str] = []
    for i in range(first, end + 1):
        label, figures = rows[i]
        if len(figures) == width:
            cells_html = "".join(f"<td>{htmllib.escape(f)}</td>" for f in figures)
            html.append(f"<tr><td>{htmllib.escape(label)}</td>{cells_html}</tr>")
        else:
            after.append(_text(lines[i]))
    return "".join([*before, *html, "</table>", *after])
