"""Tables of an English PDF page, rebuilt from where each WORD stands.

`cn_pdf.page_items` itemises a page as pdf.js does, which joins words set a space apart. In a
financial note's narrow columns that joins neighbours: China Travel's header line reads
`operations operations operations operations`, four columns in one item, and its figures
`- 4,388,443 1,256,254` three. No rule over such items can say which column a word belongs to, so
this module keeps every word with its own extent and lets the figures say where the columns are.

  - a DATA line ends in figures; a column is a cluster of the figures' right edges;
  - the boundary between two columns is the place between their figures that cuts the fewest header
    words, so headers set left, right or centred over their figures all fall on the right side;
  - a header phrase crossing a boundary names a GROUP of columns, never one of them;
  - a line set across the page is prose or a heading, and ends the table.

What comes out is plain `<p>` and `<table>` HTML for `segment_note.read_note`. Nothing here decides
what a table means.
"""

from __future__ import annotations

import ctypes
import html as htmllib
import re
import statistics
from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from itertools import pairwise

# ── Words ──────────────────────────────────────────────────────────────────────────────────────

#: Ideographs, kana and full-width punctuation: a bilingual report sets Chinese beside each label.
CJK = re.compile(
    r"[\u2e80-\u303f\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff\uff00-\uffef]"
)
#: A gap over this share of the font size parts two words.
WORD_GAP = 0.16
#: A gap up to this share is an ordinary space: words that close are one phrase.
PHRASE_GAP = 0.42


@dataclass(slots=True)
class Word:
    s: str
    x0: float
    x1: float
    y: float
    size: float


def page_words(document: object, index: int) -> list[Word]:
    """One page's words, y growing upward.

    TEXT SET SIDEWAYS IS DROPPED (page tabs down a margin), unless most of the page is: a wide
    table is often printed turned, and is turned back here. SO ARE A FEW WORDS OFF THE PAGE, which
    nobody sees: Sino Land keeps its layout's style names left of the paper (FY2021). Many are the
    other half of a spread saved as two pages (NWS Holdings), and its tables run on there."""
    import pypdfium2 as pdfium
    import pypdfium2.raw as raw

    assert isinstance(document, pdfium.PdfDocument)
    page = document[index]
    west, south, east, north = page.get_cropbox()
    textpage = page.get_textpage()
    try:
        handle = textpage.raw
        x, y = ctypes.c_double(), ctypes.c_double()
        box, matrix = raw.FS_RECTF(), raw.FS_MATRIX()
        #: (char, x0, x1, y, size, quarter turns); a break is a None.
        chars: list[tuple[str, float, float, float, float, int] | None] = []
        turns: Counter[int] = Counter()
        off_page: list[int] = []
        for i in range(raw.FPDFText_CountChars(handle)):
            code = raw.FPDFText_GetUnicode(handle, i)
            ch = chr(code) if 0x20 <= code < 0x110000 and code not in (0xFFFE, 0xFFFF) else ""
            if not ch or ch.isspace() or raw.FPDFText_IsGenerated(handle, i) == 1:
                chars.append(None)
                continue
            raw.FPDFText_GetCharOrigin(handle, i, x, y)
            if not (west <= x.value <= east and south <= y.value <= north):
                off_page.append(len(chars))
            raw.FPDFText_GetLooseCharBox(handle, i, box)
            size, turn = float(raw.FPDFText_GetFontSize(handle, i)), 0
            if raw.FPDFText_GetMatrix(handle, i, matrix):
                a, b, c, d = matrix.a, matrix.b, matrix.c, matrix.d
                size *= max((c * c + d * d) ** 0.5, 1e-6)
                turn = (0 if a > 0 else 2) if abs(a) >= abs(b) else (1 if b > 0 else 3)
            turns[turn] += 1
            if turn == 1:  # reads upward: turned back, x grows with the page's y
                chars.append((ch, y.value, max(box.top, y.value), -x.value, size, turn))
            elif turn == 3:
                chars.append((ch, -y.value, max(-box.bottom, -y.value), x.value, size, turn))
            else:
                chars.append((ch, x.value, max(box.right, x.value), y.value, size, turn))
        if not turns:
            return []
        upright = turns.most_common(1)[0][0]
        if len(off_page) < 0.1 * turns.total():
            for i in off_page:
                chars[i] = None
    finally:
        textpage.close()
        page.close()
    words: list[Word] = []
    open_word = False
    for c in chars:
        if c is None:
            open_word = False
            continue
        ch, x0, x1, base, size, turn = c
        if turn != upright:
            open_word = False
            continue
        if open_word:
            w = words[-1]
            gap = x0 - w.x1
            # Dashes side by side are one column's nothing each (`\u2013\u2013\u2013\u2013\u2013`).
            apart = ch in _DASHES and w.s[-1] in _DASHES
            if abs(base - w.y) < 0.2 * size and -0.6 * size < gap <= WORD_GAP * size and not apart:
                w.s += ch
                w.x1 = max(w.x1, x1)
                continue
        words.append(Word(ch, x0, x1, base, size))
        open_word = True
    return [w for w in (_english(w) for w in words) if w is not None]


_DASHES = frozenset("-\u2010\u2013\u2014\u2212\u2015")


def _english(word: Word) -> Word | None:
    """The word without its Chinese; None when nothing is left of it."""
    if not CJK.search(word.s):
        return word
    # `2024\u5e7412\u670831\u65e5` is a Chinese date, not the figure 20241231.
    kept = CJK.sub("", re.sub(rf"\d+(?=\s*(?:{CJK.pattern}))", "", word.s))
    if not re.search(r"[A-Za-z0-9]", kept):
        return None
    # Its English stands at one end: take that end's share of the extent.
    share = (word.x1 - word.x0) * len(kept) / (len(word.s) + len(CJK.findall(word.s)))
    if CJK.match(word.s):
        return Word(kept, word.x1 - share, word.x1, word.y, word.size)
    return Word(kept, word.x0, word.x0 + share, word.y, word.size)


# ── Lines ──────────────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class Line:
    y: float
    size: float
    words: list[Word]
    #: The widest gap between two words of one phrase on this page, in shares of the font size.
    space: float = PHRASE_GAP

    @property
    def phrases(self) -> list[list[Word]]:
        out: list[list[Word]] = []
        for w in self.words:
            if out and w.x0 - out[-1][-1].x1 <= self.space * w.size:
                out[-1].append(w)
            else:
                out.append([w])
        return out

    @property
    def text(self) -> str:
        return " ".join(w.s for w in self.words)

    @property
    def x0(self) -> float:
        return self.words[0].x0

    @property
    def x1(self) -> float:
        return self.words[-1].x1


def page_columns(words: Sequence[Word]) -> list[list[Word]]:
    """The page's words, a page of two text columns as the left one, then the right one.

    PACIFIC BASIN SETS ITS NOTES IN TWO COLUMNS, and read across, the prose on the left became the
    row labels of the table on the right. A table has a gap down the middle too, so the gap counts
    only when one side of it is running text (eight or more lines of words filling that side), or
    when both sides have labels of their own (Rusal prints its two statements side by side)."""
    if len(words) < 60:
        return [list(words)]
    left, right = min(w.x0 for w in words), max(w.x1 for w in words)
    width = right - left
    steps = [left + width * n / 100 for n in range(35, 66)]
    cuts = [sum(1 for w in words if w.x0 < x < w.x1) for x in steps]
    if min(cuts) > max(2, len(words) // 100):
        return [list(words)]
    at = steps[max((c == min(cuts), -abs(n - 15), n) for n, c in enumerate(cuts))[2]]
    sides = [
        [w for w in words if (w.x0 + w.x1) / 2 < at],
        [w for w in words if (w.x0 + w.x1) / 2 >= at],
    ]
    if min(map(len, sides)) < 30:
        return [list(words)]

    # A GUTTER IS WIDER THAN A SPACE. Longfor prints Chinese beside its English, whose lines are
    # running text, and one gap ran through its table's labels (`Additions to non-current` and
    # `assets`).
    def crossed(ln: Line) -> bool:
        return any(w.x0 < at < w.x1 for w in ln.words) or any(
            a.x1 <= at <= b.x0 and b.x0 - a.x1 < 0.6 * ln.size for a, b in pairwise(ln.words)
        )

    if sum(1 for ln in page_lines(words) if crossed(ln)) > 3:
        return [list(words)]
    if all(_labelled_lines(side) >= 8 for side in sides):
        return sides
    if sum(1 for ln in page_lines(sides[1]) if _figures_alone(ln)) >= 4:
        return [list(words)]  # a table across the page, its labels on the left (Greentown)
    if sum(1 for ln in page_lines(words) if _named_across(ln, at, sides[0])) >= 3:
        return [list(words)]  # and one of two years beside prose (Haidilao, its Chinese left out)
    if any(sum(1 for w in side if is_figure(w.s)) > 0.5 * len(side) for side in sides):
        return [list(words)]  # the figures of a table fill one side; its long labels, the other
    for side in sides:
        extent = max(w.x1 for w in side) - min(w.x0 for w in side)
        full = [
            ln for ln in page_lines(side)
            if ln.x1 - ln.x0 > 0.75 * extent
            and sum(1 for w in ln.words if re.fullmatch(r"[a-z]{2,}[,;.]?", w.s)) >= 5
        ]  # fmt: skip
        if len(full) >= 8:
            return sides
    return [list(words)]


def _figures_alone(line: Line) -> bool:
    return len(line.words) >= 3 and all(is_figure(w.s) or w.s in _DASHES for w in line.words)


def _named_across(line: Line, at: float, side: Sequence[Word]) -> bool:
    """A row whose name stands left of `at`, short of filling that side as prose does, and whose
    figures alone stand right of it."""
    name = [w for w in line.words if (w.x0 + w.x1) / 2 < at]
    figures = line.words[len(name) :]
    if not name or len(figures) < 2 or not all(is_figure(w.s) or w.s in _DASHES for w in figures):
        return False
    extent = max(w.x1 for w in side) - min(w.x0 for w in side)
    return (
        name[-1].x1 - name[0].x0 < 0.75 * extent
        and re.search(r"[A-Za-z]{2}", " ".join(w.s for w in name)) is not None
        and not any(is_figure(w.s) for w in name)
    )


def _labelled_lines(side: Sequence[Word]) -> int:
    """Lines of the side that begin at its left edge with a word and hold a figure."""
    edge = min(w.x0 for w in side)
    return sum(
        1 for ln in page_lines(side)
        if ln.x0 < edge + 2 * ln.size and re.match(r"[(\u2013\u2014-]?[A-Za-z]{2,}", ln.words[0].s)
        and is_figure(ln.words[-1].s)
    )  # fmt: skip


def page_lines(words: Iterable[Word]) -> list[Line]:
    """Words sharing a baseline, top of the page first, raised footnote marks dropped."""
    lines: list[Line] = []
    for w in sorted(words, key=lambda w: (-w.y, w.x0)):
        if lines and abs(lines[-1].y - w.y) <= 0.35 * max(w.size, lines[-1].size):
            lines[-1].words.append(w)
        else:
            lines.append(Line(w.y, w.size, [w]))
    out = []
    for line in lines:
        line.words.sort(key=lambda w: w.x0)
        size = max(w.size for w in line.words)
        line.size = size
        kept = [w for w in line.words if w.size >= 0.75 * size or not _MARK.match(w.s)]
        line.words = _unspaced(_closed(kept or line.words))
        out.append(line)
    return out


_MARK = re.compile(r"^[\d*#^†‡()（）\[\]a-z,]{1,4}$|^[ivx]{1,4}$")


def _closed(words: list[Word]) -> list[Word]:
    """A closing bracket hung a little right of its figure (`(105 )`) is the figure's."""
    out: list[Word] = []
    for w in words:
        if (
            out
            and w.s in (")", "%", ")%")
            and out[-1].s[-1:].isdigit()
            and w.x0 - out[-1].x1 < w.size
        ):
            out[-1] = Word(out[-1].s + w.s, out[-1].x0, w.x1, out[-1].y, out[-1].size)
        else:
            out.append(w)
    return out


def _unspaced(words: list[Word]) -> list[Word]:
    """LETTER-SPACED TEXT (`S e g m e n t`): five or more single letters in a row are words again,
    parted where the gap is clearly wider than the letters' own."""
    out: list[Word] = []
    i = 0
    while i < len(words):
        j = i
        while (
            j < len(words) and len(words[j].s) == 1
            and not words[j].s.isdigit() and words[j].s not in _DASHES
        ):  # fmt: skip
            j += 1
        if j - i < 5:
            out.append(words[i])
            i += 1
            continue
        gaps = [words[k + 1].x0 - words[k].x1 for k in range(i, j - 1)]
        usual = statistics.median(gaps)
        merged = [words[i]]
        for k in range(i + 1, j):
            w = words[k]
            if gaps[k - i - 1] > max(1.7 * usual, usual + 0.12 * w.size):
                merged.append(w)
            else:
                last = merged[-1]
                merged[-1] = Word(last.s + w.s, last.x0, w.x1, last.y, last.size)
        out.extend(merged)
        i = j
    return out


# ── Figures ────────────────────────────────────────────────────────────────────────────────────

#: An amount, a dash for nothing, or a percentage. `$` may be glued to it.
_FIGURE = re.compile(
    r"^[(\-\u2013\u2014\u2212]?\s*(?:HK|US|RMB)?\$?\s*[(\-\u2013\u2212]?"
    r"(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\)?%?\)?$|^[-\u2010\u2013\u2014\u2212\u2015]+$|^(?:nil|n/a)$",
    re.I,
)
YEAR = re.compile(r"^(?:19|20)\d\d(?:/\d\d(?:\d\d)?)?$")


def is_figure(s: str) -> bool:
    return bool(_FIGURE.match(s))


def _usual_space(lines: Sequence[Line]) -> float:
    """What parts two phrases on this page. A font can set its ordinary space wider than the usual
    third of its size (XtalPi's 0.44), and every word of a sentence then stood alone."""
    gaps = [
        (b.x0 - a.x1) / b.size
        for ln in lines
        if len(ln.words) >= 8
        for a, b in pairwise(ln.words)
        if not is_figure(b.s)
    ]
    return (
        max(PHRASE_GAP, min(1.4 * statistics.median(gaps), 0.75)) if len(gaps) > 20 else PHRASE_GAP
    )


def _text(words: Sequence[Word]) -> str:
    return " ".join(w.s for w in words)


_NOTE_WORD = re.compile(r"(?i)^\(?notes?\.?$")
_FOOTNOTE = re.compile(r"^\(\d{1,2}\)$")


def _before_note(label: Sequence[Word]) -> Sequence[Word]:
    at = next((n for n, w in enumerate(label) if n and _NOTE_WORD.match(w.s)), None)
    return label if at is None else label[:at]


def _marks_alone(words: Sequence[Word]) -> bool:
    """A line of footnote marks under the names they mark (Bradesco's `(1)` and `(2)`): numbered one
    after another, which a line of small losses is not."""
    if not all(_FOOTNOTE.match(w.s) for w in words):
        return False
    marks = [int(w.s[1:-1]) for w in words]
    return all(b == a + 1 for a, b in pairwise(marks))


def _figures_from(line: Line) -> int | None:
    """Where the line's closing run of figures starts, or None when it is no line of a table: a
    sentence can end in a number, so one figure alone has to stand apart from what precedes it."""
    k = len(line.words)
    while k > 0 and is_figure(line.words[k - 1].s):
        k -= 1
    # `(Note 8)` closes a label: its number is no figure (Budweiser APAC's non-underlying items).
    while 0 < k < len(line.words) and _NOTE_WORD.match(line.words[k - 1].s):
        k += 1
    # A YEAR OR A FOOTNOTE'S MARK CLOSING THE LABEL (`Total assets - 2025`, `Costs (2)`), an
    # ordinary space after it, is no figure; nor is a mark alone at the end of a line of names
    # (Cemig's `Holding (1)`).
    for n in (k + 1, k):
        if (
            k > 0 and n + 1 < len(line.words)
            and (YEAR.match(line.words[n].s) or (n == k and _FOOTNOTE.match(line.words[n].s)))
            and all(w.s in _DASHES for w in line.words[k:n])
            and all(b.x0 - a.x1 < 0.6 * line.size for a, b in pairwise(line.words[k - 1 : n + 1]))
            and not all(YEAR.match(w.s) for w in line.words[n + 1 :])
        ):  # fmt: skip
            k = n + 1
            break
    if _marks_alone(line.words):
        return None
    alone = 0 < k == len(line.words) - 1 and _FOOTNOTE.match(line.words[k].s)
    if alone and len(line.phrases) > 3:
        return None
    # A NOTE NUMBER (`5`, `4(a)`) before the figures belongs to the label; the caller drops it.
    figures = line.words[k:]
    if not figures or all(YEAR.match(w.s) for w in figures):
        return None
    if all(re.fullmatch(r"[-\u2010\u2013\u2014\u2212\u2015]+", w.s) for w in figures) and k == 0:
        return None
    if k == 0:
        return k
    gap = figures[0].x0 - line.words[k - 1].x1
    wide = [b.x0 - a.x1 for a, b in pairwise(figures)]
    if gap >= 0.9 * line.size or (wide and max(wide) >= 0.9 * line.size):
        return k
    return None


# ── Tables ─────────────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class Row:
    label: str
    cells: list[str]


@dataclass(slots=True)
class Grid:
    """One table: a name for each column, and its rows."""

    names: list[str]
    rows: list[Row]
    #: The year over each column, when one is printed there.
    years: list[int | None] = field(default_factory=list)
    #: What names the rows' own column, and every phrase over several columns.
    stub: str = ""
    groups: list[str] = field(default_factory=list)
    #: The title over each column, where one line of the header sets two or more titles.
    titles: list[str] = field(default_factory=list)


Block = str | Grid
#: Right edges this close, in shares of the font size, are one column.
COLUMN = 0.8
MAX_HEADER_LINES = 12


def page_blocks(lines: Sequence[Line]) -> list[Block]:
    """The page as paragraphs and grids, in reading order."""
    lines = _without_page_number(lines)
    if not lines:
        return []
    space = _usual_space(lines)
    for ln in lines:
        ln.space = space
    left = min(ln.x0 for ln in lines)
    width = max(ln.x1 for ln in lines) - left
    starts = [_figures_from(ln) for ln in lines]
    out: list[Block] = []
    i = 0
    emitted = 0
    while i < len(lines):
        if starts[i] is None:
            i += 1
            continue
        end = _table_end(lines, starts, i, left, width)
        data = [(ln, starts[n]) for n, ln in enumerate(lines[i:end], i)]
        first = min(ln.words[k].x0 for ln, k in data if k is not None)
        grid_top = _header_top(lines, emitted, i, first, left, width)
        out.extend(ln.text for ln in lines[emitted:grid_top])
        # Between the header and the first figures stand the headings of the rows (`Revenues`).
        body = i
        while body > grid_top and not _over_columns(lines[body - 1], first - 6 * lines[i].size):
            body -= 1
        headings: list[tuple[Line, int | None]] = [(ln, None) for ln in lines[body:i]]
        out.append(_grid(lines[grid_top:body], [*headings, *data]))
        i = emitted = end
    out.extend(ln.text for ln in lines[emitted:])
    return out


def _without_page_number(lines: Sequence[Line]) -> list[Line]:
    """The page without the NUMBER PRINTED IN ITS MARGIN between two rows (`68 69` for a spread): a
    line of short numbers that no other figure of the page ends under. Asia Commercial's made a
    first column of its own, which took a line of the rows' names for its name."""

    def stands_alone(w: Word, line: Line) -> bool:
        return re.fullmatch(r"\d{1,3}", w.s) is not None and not any(
            abs(end - w.x1) <= COLUMN * line.size for end, other in ends if other is not line
        )

    ends = [(w.x1, ln) for ln in lines for w in ln.words if is_figure(w.s)]
    return [ln for ln in lines if not all(stands_alone(w, ln) for w in ln.words)]


_JOINING = re.compile(r"(?i)^(?:of|the|for|and|to|in|is|are|was|were|by|from|with|as|at|on|a|an)$")


def _prose(line: Line, width: float) -> bool:
    """A line of a sentence: one phrase over most of the page, or many words in few phrases. The
    second is what a BILINGUAL page prints, its English set in half the width; and JUSTIFIED text
    stretches its spaces, so a sentence can hold a gap or two that would part two cells, or be all
    gaps, none of them as wide as a letter is high (Seazen). Such a line has the small words of a
    sentence, which a line of names set close has not (`Property development Property leasing`)."""
    phrases = line.phrases
    longest = max(phrases, key=lambda p: p[-1].x1 - p[0].x0)
    if longest[-1].x1 - longest[0].x0 > 0.55 * width:
        return True
    lower = sum(1 for w in line.words if re.fullmatch(r"[a-z\u2019']{2,}[,;.]?", w.s))
    if len(line.words) >= 7 and lower >= 4 and len(phrases) <= len(line.words) / 4:
        return True
    gap = max((b.x0 - a.x1 for a, b in pairwise(line.words)), default=0.0)
    joining = sum(1 for w in line.words if _JOINING.match(w.s))
    if len(line.words) >= 7 and joining >= 3 and gap < line.size:
        return True
    # The last line of a paragraph.
    return len(phrases) == 1 and lower >= 2 and line.words[-1].s.endswith((".", ":", ";"))


def _over_columns(line: Line, columns_from: float) -> bool:
    """A long label alone on its line reaches over the columns and is still a label."""
    phrases = line.phrases
    return any(p[0].x0 >= columns_from for p in phrases) or (
        len(phrases) > 1 and phrases[-1][-1].x1 > columns_from + 8 * line.size
    )


def _table_end(
    lines: Sequence[Line], starts: Sequence[int | None], i: int, left: float, width: float
) -> int:
    """The line after the table starting at `i`. Label-only lines stay in while figures follow; a
    line of names or years over the columns starts another table."""
    first = min(ln.words[k].x0 for ln, k in _data(lines, starts, i))
    j, last = i, i
    while j < len(lines):
        if starts[j] is not None:
            # `Annual Report 211` at the foot of the page is no row of the table far above it.
            far = lines[last].y - lines[j].y > 8 * lines[j].size
            if far and all(k is None for k in starts[j + 1 :]):
                break
            last = j
            j += 1
            continue
        line = lines[j]
        # A long label is no sentence while it keeps to the labels' side.
        sentence = _prose(line, width) and line.x1 > first
        if sentence or _over_columns(line, first - 1.5 * line.size):
            break
        if j - last > 3 or lines[j - 1].y - line.y > 5 * line.size:
            break
        j += 1
    return last + 1


def _data(lines: Sequence[Line], starts: Sequence[int | None], i: int) -> list[tuple[Line, int]]:
    """The first few data lines from `i`: enough to know where the figures start."""
    out: list[tuple[Line, int]] = []
    for ln, k in zip(lines[i : i + 12], starts[i : i + 12], strict=True):
        if k is not None:
            out.append((ln, k))
    return out


_NUMBERED = re.compile(r"^\(?(?:\d{1,2}(?:\.\d+)*|[a-z]|[ivx]+)[.)]*$", re.I)


def _header_top(
    lines: Sequence[Line], floor: int, i: int, first: float, left: float, width: float
) -> int:
    """The first line of the header above data line `i`: lines with something over the columns,
    and label-only lines between them. A heading or a sentence above them is not one of them."""
    columns_from = first - 6 * lines[i].size
    top = i
    j = i - 1
    while j >= floor and i - j <= MAX_HEADER_LINES:
        line = lines[j]
        # A label that wraps before its figures is no sentence while it keeps to its own side
        # (China Lesso's `Sale of goods relating to building materials / and home improvement`).
        # Above the columns' names there is no such label, only the text before the table (Bank of
        # East Asia: `with special risks associated with` named two of its places).
        sentence = _prose(line, width) and (line.x1 > first or top < i)
        if lines[j].y - lines[j + 1].y > 6.5 * line.size or sentence:
            break
        phrases = line.phrases
        over = [
            p
            for p in phrases
            if p[0].x0 >= columns_from - 0.5 or p[-1].x1 >= columns_from + 6 * line.size
        ]
        from_margin = phrases[0][0].x0 < left + 3 * line.size
        # `6   Segment information (Continued)`: a number, then the heading it numbers.
        alone = len(phrases) == 1 or (len(phrases) == 2 and _NUMBERED.match(_text(phrases[0])))
        if over and not (from_margin and alone):
            top = j
        elif top != i and from_margin:
            break  # a heading above the header
        j -= 1
    return top


def _grid(header: Sequence[Line], data: Sequence[tuple[Line, int | None]]) -> Grid:
    size = statistics.median(ln.size for ln, _ in data)
    figures = [w for ln, k in data if k is not None for w in ln.words[k:]]
    # A DASH SET IN THE MIDDLE OF ITS COLUMN (Klabin) ends left of the column's figures and is no
    # column of its own: it ends where the figures it stands under do. One that ends a bracket's
    # width before a loss does stands where it should.
    amounts = [w for w in figures if w.s not in _DASHES]
    for ln, k in data:
        for n in range(k if k is not None else len(ln.words), len(ln.words)):
            w = ln.words[n]
            if w.s in _DASHES and (under := [a for a in amounts if a.x0 <= w.x0 and w.x1 <= a.x1]):
                edge = statistics.median(a.x1 for a in under)
                if edge - w.x1 > 0.5 * size:
                    ln.words[n] = Word(w.s, w.x0, edge, w.y, w.size)
    figures = [w for ln, k in data if k is not None for w in ln.words[k:]]
    rights = _right_edges(figures, size)
    while True:
        alone = _dashes_alone(data, rights)
        if alone is None:
            break
        # A COLUMN OF DASHES beside figures that stand on none of its lines is theirs, its dashes
        # set at the other side of the column (Caixa Seguridade).
        at, into = alone
        for ln, k in data:
            for n in range(k if k is not None else len(ln.words), len(ln.words)):
                w = ln.words[n]
                if _nearest(rights, w.x1) == at:
                    ln.words[n] = Word(
                        w.s, min(w.x0, rights[into] - 0.1), rights[into], w.y, w.size
                    )
        figures = [w for ln, k in data if k is not None for w in ln.words[k:]]
        rights = _right_edges(figures, size)
    # A NOTE COLUMN: small whole numbers left of the first amounts.
    columns: list[list[Word]] = [[] for _ in rights]
    for w in figures:
        columns[_nearest(rights, w.x1)].append(w)
    if len(columns) > 2 and all(re.fullmatch(r"\d{1,2}", w.s) for w in columns[0]):
        note_right = rights[0] + COLUMN * size
        rights, columns = rights[1:], columns[1:]
    else:
        note_right = None
    lefts = [min(w.x0 for w in c) for c in columns]
    # A label's own end, before a `(Note 32)` closing it: that reaches under the first name.
    label_right = max(
        (_before_note(ln.words[:k])[-1].x1 for ln, k in data if k), default=lefts[0] - 3 * size
    )
    bounds = _boundaries(header, rights, lefts, min(label_right, lefts[0] - 1), size)
    rows = _rows(data, rights, note_right, lefts[0], len(columns), size)
    grid = Grid([""] * len(columns), rows, [None] * len(columns))
    _name_columns(grid, header, bounds, rights)
    return grid


def _right_edges(figures: Sequence[Word], size: float) -> list[float]:
    clusters: list[list[float]] = []
    for e in sorted(w.x1 for w in figures):
        if clusters and e - clusters[-1][-1] <= COLUMN * size:
            clusters[-1].append(e)
        else:
            clusters.append([e])
    return [statistics.median(c) for c in clusters]


def _dashes_alone(
    data: Sequence[tuple[Line, int | None]], rights: Sequence[float]
) -> tuple[int, int] | None:
    """A column holding nothing but dashes, and the one beside it, right before left, that has a
    figure on none of its lines."""
    lines = [{_nearest(rights, w.x1): w.s for w in ln.words[k:]} for ln, k in data if k is not None]
    for at in range(len(rights)):
        with_it = [cells for cells in lines if at in cells]
        if any(cells[at] not in _DASHES for cells in with_it):
            continue
        for into in (at + 1, at - 1):
            if 0 <= into < len(rights) and not any(into in cells for cells in with_it):
                return at, into
    return None


def _nearest(points: Sequence[float], x: float) -> int:
    return min(range(len(points)), key=lambda k: abs(points[k] - x))


def _boundaries(
    header: Sequence[Line],
    rights: Sequence[float],
    lefts: Sequence[float],
    label_right: float,
    size: float,
) -> list[float]:
    """Where each column starts, then where the last one ends. Between two columns' figures the
    boundary goes through the gap that cuts the fewest header words, the widest such gap."""
    # A PERIOD OVER THE COLUMNS names none of them, so its words mark no boundary.
    phrases = [
        (phrase, len(ln.phrases) == 1)
        for ln in header for phrase in ln.phrases
        if not PERIOD.match(_text(phrase)) and re.search(r"\w", _text(phrase))
    ]  # fmt: skip
    words = [w for phrase, _ in phrases for w in phrase]
    # NOR DOES A TITLE ALONE ON ITS LINE: where every boundary would cut a word, its words are left
    # out (Banco do Brasil's `Informações Gerenciais por Segmento` over eight names). A long word of
    # one name is no title (`transportation`).
    naming = [w for phrase, alone in phrases if not (alone and len(phrase) >= 3) for w in phrase]
    out = []
    for k in range(len(rights)):
        lo, hi = (rights[k - 1], lefts[k]) if k else (min(label_right, lefts[0] - size), lefts[0])
        # A NAME BETWEEN ONE COLUMN'S RIGHT EDGE AND THE NEXT'S IS THE NEXT'S, so the boundary
        # stands before it: CITIC's went through the gap in `Hong Kong`, which left the column
        # without a name.
        hi = min(
            [
                hi,
                *(p[0].x0 for p, _ in phrases if k and lo <= p[0].x0 and p[-1].x1 <= rights[k] + 1),
            ]
        )
        lo, hi = min(lo, hi - 0.5), max(hi, lo + 0.5)
        steps = [lo + (hi - lo) * n / 24 for n in range(25)]
        cuts = [sum(1 for w in words if w.x0 + 0.3 < x < w.x1 - 0.3) for x in steps]
        if min(cuts):
            fewer = [sum(1 for w in naming if w.x0 + 0.3 < x < w.x1 - 0.3) for x in steps]
            cuts = cuts if min(fewer) else fewer
        least = min(cuts)
        runs: list[list[float]] = []
        for x, c in zip(steps, cuts, strict=True):
            if c == least:
                if runs and x - runs[-1][-1] <= (hi - lo) / 24 + 1e-6:
                    runs[-1].append(x)
                else:
                    runs.append([x])
        best = max(runs, key=lambda r: r[-1] - r[0])
        out.append((best[0] + best[-1]) / 2)
    out.append(rights[-1] + 4 * size)
    return out


def _rows(
    data: Sequence[tuple[Line, int | None]],
    rights: Sequence[float],
    note_right: float | None,
    first_left: float,
    n: int,
    size: float,
) -> list[Row]:
    rows: list[Row] = []
    pending: list[str] = []
    for line, k in data:
        if k is None:
            pending.append(line.text)
            continue
        words = line.words
        cells: list[list[str]] = [[] for _ in range(n)]
        for w in words[k:]:
            if note_right is not None and w.x1 <= note_right:
                continue
            cells[_nearest(rights, w.x1)].append(w.s)
        label = _text(_without_note(words[:k], first_left, size))
        # A WRAPPED LABEL goes on in lower case, or has its figures on a line of their own under it;
        # anything else above a row heads the rows below.
        if pending and (not label or label[:1].islower() or label[:1] in "(&"):
            label = " ".join([pending.pop(), label]).strip()
        rows.extend(Row(p, []) for p in pending)
        pending = []
        rows.append(Row(label, [" ".join(c) for c in cells]))
    return rows


_NOTE_REF = re.compile(
    r"^\(?(?:\d{1,2}(?:,\d{1,2})*|[a-z]|[ivx]+)(?:\.\d+)?\.?\)?(?:\([a-z\divx]+\))*[,&]?$|^(?:&|and)$",
    re.I,
)


def _without_note(label: Sequence[Word], first_left: float, size: float) -> Sequence[Word]:
    """The label without a note reference standing apart from it (`Revenue      4(a)`)."""
    out = list(label)
    while len(out) > 1 and _NOTE_REF.match(out[-1].s):
        apart = out[-1].x0 - out[-2].x1 > 1.2 * size or _NOTE_REF.match(out[-2].s)
        if not apart:
            break
        out.pop()
    return out


def _name_columns(
    grid: Grid, header: Sequence[Line], bounds: Sequence[float], rights: Sequence[float]
) -> None:
    n = len(grid.names)
    header = _one_line_of_years(header, bounds[0])
    names: list[list[str]] = [[] for _ in range(n)]
    named: list[list[Sequence[Word]]] = [[] for _ in range(n)]
    before: list[str] = []
    stub: list[str] = []
    years = [_years_over(line, bounds) for line in header]
    repeated = next((y for y in years if y is not None), None)
    # YEARS UNDER EACH NAME (`Cement` over 2025 and 2024): a name above the years belongs to its
    # whole group of columns.
    per = len(set(repeated)) if repeated and len(set(repeated)) < n else 1
    if repeated and (n % per or repeated != repeated[:per] * (n // per)):
        per = 1
    if repeated:
        grid.years = list(repeated)

    def column(x: float) -> int:
        return max([0, *(k for k in range(n) if x >= bounds[k])])

    def titles_several(phrase: Sequence[Word], at: int, near: float = 0.5) -> bool:
        over = column((phrase[0].x0 + phrase[-1].x1) / 2)
        lower = [
            p for ln in header[at + 1 :] for p in ln.phrases
            if (middle := (p[0].x0 + p[-1].x1) / 2) >= bounds[0] and column(middle) == over
            and not PERIOD.match(_text(p))
        ]  # fmt: skip
        # A line set under a line of the name goes on with it (`Retail of jewellery`, `and watches`
        # over a bare `Note`).
        near *= header[at].size
        # One that ends where its column's figures do is that column's (Kerry's `Non current` over
        # `assets*`, whose mark hangs out).
        if abs(phrase[-1].x1 - rights[over]) <= near:
            return False
        return not _lines_up(phrase, named[over], near) and _over_a_group(phrase, lower, near)

    def beside_the_name(phrase: Sequence[Word], line: Line) -> bool:
        """`Eliminated` and `Total` set well apart on one line name two columns. Where the first has
        no figure in this part of the table (Sinofert's results), it names none of them."""
        over = column((phrase[0].x0 + phrase[-1].x1) / 2)
        return any(
            column((p[0].x0 + p[-1].x1) / 2) == over
            and abs(p[-1].x1 - rights[over]) <= 0.6 * line.size
            and p[0].x0 - phrase[-1].x1 > 2 * line.size
            for p in line.phrases
        )

    for at, (line, own) in enumerate(zip(header, years, strict=True)):
        if own is not None:
            continue
        titles: list[Sequence[Word]] = []
        for whole in line.phrases:
            if whole[0].x0 >= bounds[0] and beside_the_name(whole, line):
                continue
            if PERIOD.match(_text(whole)):
                grid.groups.append(_text(whole))
                continue
            pieces = _parted(whole, bounds, rights, line.size) if per == 1 else [whole]
            # A TITLE CUT BY A BOUNDARY is one title still (`Hong Kong banking operations` over six
            # columns of Bank of East Asia): its halves only come near the names they fall on.
            if len(pieces) > 1 and any(titles_several(part, at, 0.25) for part in pieces):
                pieces = [whole]
            for phrase in pieces:
                x0, x1 = phrase[0].x0, phrase[-1].x1
                if x1 <= bounds[0] + 0.3 * line.size or (x0 + x1) / 2 < bounds[0]:
                    stub.append(_text(phrase))
                    continue
                if per > 1 and x0 >= bounds[0] - line.size:
                    first = column((x0 + x1) / 2) // per * per
                    for k in range(first, first + per):
                        names[k].append(_text(phrase))
                    continue
                cut = any(x0 + 0.5 < b < x1 - 0.5 for b in bounds[1:-1])
                crosses = cut or titles_several(phrase, at)
                if crosses or x0 < bounds[0] - 1.25 * line.size:
                    grid.groups.append(_text(phrase))
                    if crosses:
                        titles.append(phrase)
                    else:
                        before.append(_text(phrase))
                    continue
                names[column((x0 + x1) / 2)].append(_text(phrase))
                named[column((x0 + x1) / 2)].append(phrase)
        if len(titles) > 1:
            middles = [(p[0].x0 + p[-1].x1) / 2 for p in titles]
            columns = [(a + b) / 2 for a, b in pairwise([*bounds[:-1], rights[-1]])]
            grid.titles = [_text(titles[_nearest(middles, c)]) for c in columns]
    # A NAME WIDER THAN ITS FIGURES starts left of the first column (Alupar's segments of 2011):
    # the one column without a name, where every other has one, is what it names.
    if len(before) == 1 and n > 2 and not names[0] and all(names[1:]):
        names[0].append(before[0])
        grid.groups.remove(before[0])
    for k, parts in enumerate(names):
        # A line of years over the columns is not undone by a year above it, in the sentence that
        # introduces the table (Seazen's `for the years ended 31 December 2013 and 2012`).
        for part in [p for p in parts if YEAR.match(p)] if grid.years[k] is None else []:
            grid.years[k] = int(part[:4])
        grid.names[k] = _joined([p for p in parts if not YEAR.match(p)])
    grid.stub = " ".join(stub)
    _years_of_the_halves(grid)


#: What a header sets under a name that is no name: a unit, a year, a mark.
_NO_NAME = re.compile(
    r"(?i)^\W+$|^\W*(?:(?:H\s?K|US|RMB|R)?\s?\$|RMB|HKD|USD|milli?on|mn|bn|mil\b|milh|audited|unaudited|\d)"
)


def _lines_up(phrase: Sequence[Word], others: Sequence[Sequence[Word]], near: float) -> bool:
    """Whether a phrase shares an edge or its middle with another, as the lines of one name do."""
    x0, x1 = phrase[0].x0, phrase[-1].x1
    return any(
        min(abs(p[0].x0 - x0), abs(p[-1].x1 - x1), abs(p[0].x0 + p[-1].x1 - x0 - x1) / 2) <= near
        for p in others
        if not _NO_NAME.match(_text(p))
    )


def _over_a_group(phrase: Sequence[Word], lower: Sequence[Sequence[Word]], near: float) -> bool:
    """Whether a phrase short enough to stand over one column is the title of several:
    `Investments`, centred over four columns, lines up with nothing of the `Australia` it happens to
    fall on (Power Assets)."""
    return (
        any(not _NO_NAME.match(_text(p)) for p in lower)
        and not YEAR.match(_text(phrase))
        and not _lines_up(phrase, lower, near)
    )


def _one_line_of_years(header: Sequence[Line], left: float) -> list[Line]:
    """YEARS SET AT TWO HEIGHTS IN ONE ROW are one line of years: a year with `(restated)` under it
    stands half a line above its neighbours (Totvs), and alone names only its own columns."""
    out: list[Line] = []
    for line in header:
        over = [w for w in line.words if (w.x0 + w.x1) / 2 >= left]
        before = [w for w in out[-1].words if (w.x0 + w.x1) / 2 >= left] if out else []
        if (
            over
            and before
            and all(YEAR.match(w.s) for w in (*over, *before))
            and abs(out[-1].y - line.y) < line.size
            and not any(a.x0 < b.x1 and b.x0 < a.x1 for a in over for b in before)
        ):
            words = sorted((*out[-1].words, *line.words), key=lambda w: w.x0)
            out[-1] = Line(line.y, line.size, words, line.space)
        else:
            out.append(line)
    return out


def _years_of_the_halves(grid: Grid) -> None:
    """A YEAR OVER EACH HALF OF A TABLE THAT NAMES ITS COLUMNS TWICE is every column's of that half,
    wherever it stands: Motiva sets `2024` a line above `2025`, over `(restated)`, and each year was
    taken for the one column under it."""
    half = len(grid.names) // 2
    bare = [re.sub(r"\s*\([^)]*\)\s*", " ", name).strip() for name in grid.names]
    sides = [{y for y in side if y is not None} for side in (grid.years[:half], grid.years[half:])]
    if (
        half > 1
        and all(bare)
        and bare[:half] == bare[half:]
        and [len(side) for side in sides] == [1, 1]
        and sides[0] != sides[1]
    ):
        grid.years = [y for side in sides for y in list(side) * half]


_YEAR_WORD = re.compile(r"(?i)^(?:year|fy)$")


def _years_over(line: Line, bounds: Sequence[float]) -> list[int | None] | None:
    """The line's year for each column, when the line prints nothing else over the columns."""
    # `Year 2025`, `FY 2024`: the word says nothing the number does not (a mainland company's).
    over = [w for w in line.words if (w.x0 + w.x1) / 2 >= bounds[0] and not _YEAR_WORD.match(w.s)]
    if len(over) < 2 or not all(YEAR.match(w.s) for w in over):
        return None
    out: list[int | None] = [None] * (len(bounds) - 1)
    for w in over:
        k = max(k for k in range(len(out)) if (w.x0 + w.x1) / 2 >= bounds[k])
        out[k] = int(w.s[:4])
    # ONE YEAR OVER SEVERAL COLUMNS (Hang Lung's `2025` over leasing, hotels, sales and total): set
    # in the middle of its group, it is every column's. Over the first of them (`2025`, `Change`)
    # it is that one's alone.
    each, uneven = divmod(len(out), len(over))
    if each > 1 and not uneven:
        spans = [(bounds[n * each], bounds[(n + 1) * each]) for n in range(len(over))]
        if all(
            abs((w.x0 + w.x1) / 2 - (lo + hi) / 2) < 0.2 * (hi - lo)
            for w, (lo, hi) in zip(over, spans, strict=True)
        ):
            return [int(over[k // each].s[:4]) for k in range(len(out))]
    return out


def _parted(
    phrase: list[Word], bounds: Sequence[float], rights: Sequence[float], size: float
) -> list[list[Word]]:
    """Two columns' header words set a space apart (`mance generation`: the end of `performance`
    and `generation`) are parted at the boundary between them, when no word is cut by it and each
    part ends where its column does. A phrase centred over several columns does neither."""
    parts: list[list[Word]] = [[phrase[0]]]
    at = [
        max([-1, *(k for k in range(len(bounds) - 1) if (w.x0 + w.x1) / 2 >= bounds[k])])
        for w in phrase
    ]
    for w, k, before in zip(phrase[1:], at[1:], at[:-1], strict=True):
        if k == before:
            parts[-1].append(w)
        else:
            parts.append([w])
    if len(parts) == 1:
        return [phrase]
    for part in parts:
        k = max(
            [
                -1,
                *(k for k in range(len(bounds) - 1) if (part[0].x0 + part[-1].x1) / 2 >= bounds[k]),
            ]
        )
        if k < 0 or abs(part[-1].x1 - rights[k]) > 0.6 * size:
            return [phrase]
    return parts


#: A period printed over columns: never part of a name, wherever it falls.
_MONTHS = "january|february|march|april|may|june|july|august|september|october|november|december"
PERIOD = re.compile(
    rf"(?i)^\(?(?:for\s+the\s+)?(?:financial\s+)?(?:years?|periods?|\w+\s+months)\s+ended\b"
    rf"|^(?:as\s+)?at\s+(?:\d{{1,2}}\s+)?(?:{_MONTHS})\b|^\d{{1,2}}\s+(?:{_MONTHS})\b"
    rf"|^(?:{_MONTHS})\s+\d"
    # Portuguese, and the unit set beside it: `Exercício/2025`, `31 de dezembro de 2025`, `R$ mil`.
    r"|^(?:no\s+)?exerc[ií]cios?\b(?:\s*/|\s+(?:de|findos?|encerrados?|social)\b|$)"
    r"|^(?:em\s+)?\d{1,2}\s+de\s+[a-zç]+(?:\s+de\s+(?:19|20)\d\d)?$"
    r"|^\(?(?:em\s+)?R\$\s+(?:mil|milh)"
    r"|^\(?(?:valores\s+)?(?:expresso\w*\s+)?em\s+milh"
)


def _joined(parts: Sequence[str]) -> str:
    """A wrapped header's pieces as one name: `trans-` over `portation` is `transportation`."""
    out = ""
    for part in parts:
        if out.endswith("-") and part[:1].islower():
            out = out[:-1] + part
        else:
            out = f"{out} {part}".strip()
    return out


# ── Shapes ─────────────────────────────────────────────────────────────────────────────────────


def amount(cell: str) -> float | None:
    """The cell's figure; a dash is None, as nothing is printed there."""
    text = re.sub(
        r"(?i)^\(?(?:hk|us|rmb)?\$|rmb", lambda m: "(" if m.group(0)[0] == "(" else "", cell
    )
    text = text.replace(",", "").replace(" ", "")
    negative = text.startswith(("(", "-", "\u2010", "\u2013", "\u2212"))
    text = text.strip("()-\u2010\u2013\u2212")
    if not re.fullmatch(r"\d+(?:\.\d+)?", text):
        return None
    return -float(text) if negative else float(text)


def by_year(grid: Grid) -> list[Grid]:
    """A grid with several years under each name, as one grid a year."""
    years = [y for y in dict.fromkeys(grid.years) if y is not None]
    if len(years) < 2 or not any(grid.names) or len(years) == len(grid.names):
        return [grid]
    out = []
    for year in years:
        at = [k for k, y in enumerate(grid.years) if y == year]
        out.append(
            Grid(
                [grid.names[k] for k in at],
                [Row(r.label, [r.cells[k] for k in at] if r.cells else []) for r in grid.rows],
                [None] * len(at),
                grid.stub,
                [*grid.groups, str(year)],
            )
        )
    return out


#: Heads the lines of lists each totalled on its own, put together under their grand total: no
#: table of the page, so a reader takes it only where the lists themselves give nothing.
ONE_LIST = "Of the lists above, one list"


@dataclass(slots=True)
class _Line:
    """A row of figures, and the rows printed under it that it is the total of."""

    row: Row
    parts: list[_Line] = field(default_factory=list)

    def leaves(self) -> list[Row]:
        return [r for p in self.parts for r in p.leaves()] if self.parts else [self.row]


def _sums_to(rows: Sequence[Row], total: Row) -> bool:
    """Every figure of `total` is its column's sum, to one unit of rounding."""
    stated = [amount(c) for c in total.cells]
    sums = [sum(amount(r.cells[k]) or 0.0 for r in rows) for k in range(len(stated))]
    return any(stated) and all(
        abs((v or 0.0) - summed) <= 1 for v, summed in zip(stated, sums, strict=True)
    )


def _run_that_sums(rows: Sequence[Row], total: Row) -> int:
    """How many of the first `rows`, two at least, add up to `total`; 0 where none do."""
    for n, row in enumerate(rows, 1):
        if not row.cells or not row.label:
            return 0
        if n > 1 and _sums_to(rows[:n], total):
            return n
    return 0


def totals_below(grid: Grid) -> Grid:
    """A list of rows by years with each total under its parts, where it is printed over them.

    Rusal prints `Total revenue by primary regions 11,994` and then the five regions. AsiaInfo
    prints `Provision of services 6,073,668` over the two kinds of service it is, inside a list
    whose own total stands below: there the parts take the line's place. A total that adds up what
    is ABOVE it is left alone, since the next list may come to the same revenue."""
    lines: list[_Line] = []
    for n in reversed(range(len(grid.rows))):
        row = grid.rows[n]
        line = _Line(row)
        if row.cells and row.label and not _run_that_sums(grid.rows[:n][::-1], row):
            under = _run_that_sums([other.row for other in lines], row)
            line.parts, lines = lines[:under], lines[under:]
        lines.insert(0, line)
    if not any(line.parts for line in lines):
        return grid
    #: The lines of a list that ends in a total of its own.
    listed: set[int] = set()
    for n, line in enumerate(lines):
        if line.row.cells and (not line.row.label or _TOTAL.match(line.row.label)):
            listed.update(
                range(n - _run_that_sums([other.row for other in lines[:n][::-1]], line.row), n)
            )
    rows: list[Row] = []
    for n, line in enumerate(lines):
        if not line.parts or n in listed:
            rows.extend(line.leaves())
        else:
            rows += [Row(line.row.label, []), *line.leaves(), Row("Total", line.row.cells)]
    return Grid(grid.names, rows, grid.years, grid.stub, grid.groups)


def by_section(grid: Grid) -> list[Block]:
    """A grid of rows by years, cut where one list ends and another begins: at a row of figures with
    no name that adds up the rows above it, and at a row with a name and no figures.

    A NOTE STACKS ITS LISTS IN ONE TABLE (Geely's `Revenue from external customers` by place, then
    its `Specified non-current assets` by place), and read as one list they add up to nothing."""
    out: list[Block] = []
    #: The lists read since the last total: (heading, rows).
    sections: list[tuple[str, list[Row]]] = [("", [])]
    whole: list[Row] = []

    def emit(heading: str, rows: Sequence[Row]) -> None:
        if heading:
            out.append(heading)
        if rows:
            out.append(Grid(list(grid.names), list(rows), list(grid.years), grid.stub, grid.groups))

    for row in grid.rows:
        if not row.cells:
            sections.append((row.label, []))
            continue
        current = sections[-1][1]
        if not row.label or _TOTAL.match(row.label):
            total = Row("Total", row.cells)
            lines_above = [r for r in current if not _SUBTOTAL.match(r.label)]
            if _SUBTOTAL.match(row.label) and len(lines_above) > 1:
                current.append(row)  # the list goes on under it (Conch Venture's)
                continue
            if len(lines_above) > 1 and adds_up(lines_above, row):
                current.append(total)
                sections.append(("", []))
                continue
            # WHAT ONE LINE INCLUDES, listed under it (TravelSky's `Including: Payment business
            # income` after `Other income`), is counted in that line: a list of its own.
            inside = next((n for n, r in enumerate(current) if _INCLUDING.match(r.label)), 0)
            if inside > 1 and adds_up(current[:inside], row):
                heading, rows = sections[-1]
                sections[-1] = (heading, [*rows[:inside], total])
                sections.extend([("", rows[inside:]), ("", [])])
                continue
            # A LIST UNDER SEVERAL HEADINGS with one total: its rows are one list. So are the lines
            # of lists each already totalled, under a grand total (Beijing Capital Airport's
            # aeronautical and non-aeronautical revenue), read after them.
            every = [r for _, rows in sections for r in rows]
            lines = [
                (h, r)
                for h, rows in sections
                for r in rows
                if r.label != "Total" and not _SUBTOTAL.match(r.label)
            ]
            if len({r.label for _, r in lines}) < len(lines) and all(
                _TIMING.search(h) for h, _ in lines
            ):
                # The same service `over time` and `at a point in time` (Sunac Services) is one.
                lines = [("", r) for r in _merged([r for _, r in lines])]
            if len(lines) > 1 and all(h and _TIMING_LINE.search(r.label) for h, r in lines):
                # And so is one heading over `Over time` and `At a point in time` (Poly Property).
                lines = [("", r) for r in _merged([Row(h.rstrip(": "), r.cells) for h, r in lines])]
            crossed = len({r.label for _, r in lines}) < len(lines)
            if crossed:
                # `Casino`, `Rooms` ... under `Wynn Palace:` and again under `Wynn Macau:`.
                lines = [
                    (h, Row(f"{h.rstrip(': ')} \u2013 {r.label}" if h else r.label, r.cells))
                    for h, r in lines
                ]
            listed = [r for _, r in lines]
            if 1 < len(listed) < len(every) and adds_up(listed, row):
                whole = [*listed, total]
                continue
            every = listed if len(listed) == len(every) else every
            if crossed and len(every) > 1 and adds_up(every, row):
                # Two splits at once, so finer than either: read after every table that states one
                # (First Pacific's divisions, which its revenue note lists under each kind of sale).
                for heading, rows in sections:
                    emit(heading, rows)
                emit(ONE_LIST, [*every, total])
                sections = [("", [])]
                continue
            if len(every) > 1 and adds_up(every, row):
                # The heading nearest the first row: `31 December 2025`, then `Types of goods`.
                first = next(n for n, (_, rows) in enumerate(sections) if rows)
                emit(
                    next((h for h, _ in reversed(sections[: first + 1]) if h), ""), [*every, total]
                )
                sections = [("", [])]
                continue
        current.append(row)
    for heading, rows in sections:
        emit(heading, rows)
    if whole:
        emit(ONE_LIST, whole)
    return out


_SUBTOTAL = re.compile(r"(?i)^sub[- ]?total\b")
_INCLUDING = re.compile(r"(?i)^(?:including|incl\.|of which)\b")
_TIMING = re.compile(r"(?i)\bover\s+time\b|\bpoint\s+(?:in|of)\s+time\b")


#: A line that says when alone, and not of what.
_TIMING_LINE = re.compile(
    r"(?i)^\W*(?:(?:recogni[sz]ed|transferred|satisfied|rendered)\s+)?"
    r"(?:over\s+(?:time|the\s+lease(?:\s+terms?)?)|(?:at\s+)?(?:a\s+)?point\s+(?:in|of)\s+time)\W*$"
)


def _merged(rows: Sequence[Row]) -> list[Row]:
    """The rows with those of one name added up."""
    out: dict[str, Row] = {}
    for row in rows:
        held = out.get(row.label)
        cells = [
            f"{(amount(a) or 0) + (amount(b) or 0):,.2f}".removesuffix(".00")
            for a, b in zip(held.cells, row.cells, strict=True)
        ] if held else row.cells  # fmt: skip
        out[row.label] = Row(row.label, list(cells))
    return list(out.values())


#: A row whose name says it adds up the ones above it.
_TOTAL = re.compile(r"(?i)^(?:(?:sub-?)?total|consolidated|group)\b")


def adds_up(rows: Sequence[Row], total: Row) -> bool:
    checked = 0
    for k, cell in enumerate(total.cells):
        stated = amount(cell)
        if stated is None:
            continue
        parts = [amount(r.cells[k]) or 0.0 for r in rows]
        if abs(sum(parts) - stated) > len(parts) + 1:
            return False
        checked += 1
    return checked > 0


def to_rows(grid: Grid) -> list[list[str]]:
    """The grid as printed: its header, then its rows, each with its label first."""
    header = [" ".join(x for x in (n, str(y) if y else "") if x)
              for n, y in zip(grid.names, grid.years, strict=True)]  # fmt: skip
    blank = [""] * len(grid.names)
    return [[grid.stub, *header], *([r.label, *(r.cells or blank)] for r in grid.rows)]


def to_html(blocks: Iterable[Block]) -> str:
    """The blocks as the HTML the note readers read."""
    out = []
    for b in blocks:
        if isinstance(b, str):
            out.append(f"<p>{htmllib.escape(b)}</p>")
            continue
        # What stands over several columns, or over the labels, may say what the table lists.
        out.extend(f"<p>{htmllib.escape(t)}</p>" for t in [*b.groups, b.stub] if t)
        rows = ("".join(f"<td>{htmllib.escape(c)}</td>" for c in row) for row in to_rows(b))
        out.append(f"<table>{''.join(f'<tr>{row}</tr>' for row in rows)}</table>")
    return "".join(out)
