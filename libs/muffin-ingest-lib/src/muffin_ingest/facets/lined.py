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


def is_lined(html: str) -> bool:
    """A block with no table whose text is placed by class."""
    return "<table" not in html and _family(html) is not None


def _family(html: str) -> str | None:
    counts = {
        "cells": len(re.findall(r'<div class="po\d+ ', html)),
        "paragraphs": len(_SHT.findall(html)),
        "lines": len(re.findall(r'<div class="t(?:_\d+)? m\w+ ', html)),
    }
    family = max(counts, key=lambda k: counts[k])
    return family if counts[family] > PLACED else None


def rebuild(html: str) -> str:
    """The block as paragraphs and the tables its lines count out to."""
    family = _family(html)
    lines = (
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
    out: list[str] = []
    block: list[_Line] = []
    for line in lines:
        if len(line.cells) == 1 and len(line.cells[0]) > PROSE:
            out.append(_block(block))
            block = []
            out.append(_text(line))
        else:
            block.append(line)
    out.append(_block(block))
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


def _figures(line: _Line) -> tuple[str, list[str]]:
    """A line as its label and its figures; no figures where text follows one."""
    outline = len(line.cells) > 1 and _OUTLINE.match(line.cells[0]) and not is_figure(line.cells[1])
    skip = 1 if outline else 0  # Generali numbers its lines: `3.1`, then the name.
    k = next((i for i, c in enumerate(line.cells) if i >= skip and is_figure(c)), len(line.cells))
    rest = line.cells[k:]
    if not all(is_figure(c) for c in rest):
        return " ".join(line.cells), []
    return " ".join(line.cells[:k]), rest


def _block(lines: list[_Line]) -> str:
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
            if gap > 2 or (i > first and not rows[i][1] and len(lines[i].cells) > 2):
                # Or a line of names: the header of the next (Reply sets 2025, then 2024).
                break
            if data[i]:
                end = i
        widths = Counter(len(rows[i][1]) for i in range(first, end + 1) if data[i])
        # THE COMMONEST WIDTH A HEADER AGREES WITH: most of Reply's rows leave its intersegment
        # column empty, and only the header and the revenue row hold all nine.
        tables = (_table(lines, rows, start, first, end, w) for w, _ in widths.most_common())
        out.append(
            next((t for t in tables if t), None)
            or "".join(_text(line) for line in lines[start : end + 1])
        )
        start = end + 1
    return "".join(out)


def _table(
    lines: list[_Line],
    rows: list[tuple[str, list[str]]],
    start: int,
    first: int,
    end: int,
    width: int,
) -> str:
    """The rows `first` to `end` as a table of `width` columns under the header above them; empty
    when no header of that width stands there."""
    header: list[tuple[str, list[str], int]] = []  # (label cell, names, columns each spans)
    top = first
    while top > start:
        cells = lines[top - 1].cells
        n = len(cells)
        if any(is_figure(c) and not _YEARS.match(c) for c in cells):
            break  # A row of figures whose label stands on another line.
        # Names over groups of columns only above a full row of dates: Acea's last header line
        # holds two of its ten names, the others wrapped on the lines above it.
        dated = bool(header) and header[0][2] == 1 and all(map(_DATED.search, header[0][1]))
        if n == width:
            placed = ("", cells, 1)
        elif n == width + 1 and (_CAPTION.search(cells[0]) or all(map(_DATED.search, cells[1:]))):
            # One name more than the columns: the first is the labels' caption only where it reads
            # as one. Storebrand's five countries stand over rows whose fourth is empty, and read
            # as a caption `Norge` gave every country the figures of the one before it.
            placed = (cells[0], cells[1:], 1)
        elif dated and 2 <= n < width and width % n == 0:
            placed = ("", cells, width // n)
        elif dated and 3 <= n <= width and width % (n - 1) == 0:
            placed = (cells[0], cells[1:], width // (n - 1))
        else:
            break
        header.insert(0, placed)
        top -= 1
    before = [_text(line) for line in lines[start:top]]
    if not any(name for _, names, _ in header for name in names if not _YEARS.match(name)):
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
