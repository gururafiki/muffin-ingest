"""A Brazilian annual report's segment note, from the filing CVM publishes (a DFP).

THE FILING STATES ITS OWN FIGURES TWICE. A DFP is one ZIP: an XML with the balance sheet, income
statement and cash flow of three years under CVM's fixed chart of accounts, and, inside that XML,
the company's notes as the PDF it wrote. The segments are only in the PDF. So the note is read as a
Hong Kong report is (`en_note`), and its splits are held to the XML's figures, which are exact and
need no finding.

What differs from an English report:
  * figures are written `40.804.110` and `5,3`, and are turned into `40,804,110` and `5.3` before
    anything reads them;
  * the year end over a column is `31/12/25` or `31.12.2025`, and becomes its year;
  * the words are Portuguese: the vocabulary's rows are the regulator's own (`cvm`).
"""

from __future__ import annotations

import base64
import copy
import io
import re
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from types import MappingProxyType

from muffin_ingest.facets import en_note
from muffin_ingest.facets import pdf_tables as pt
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.cn_pdf import CnParseResult

#: The attachment holding the notes (`NumeroGrupoRelacionado`); 1653 is the management's report.
NOTES = "412"
#: Accounts of CVM's chart.
REVENUE, TOTAL_ASSETS, OPERATING_RESULT = "3.01", "1", "3.05"
#: `TipoEmpresa` of a bank.
BANK = "2"
#: `EscalaMoeda`: 1 in reais, 2 in thousands of reais.
SCALES = {"1": 1.0, "2": 1e3}


class DfpUnreadable(ValueError):
    """The body is not a DFP this reader knows."""


@dataclass(slots=True)
class Dfp:
    year_end: tuple[int, int, int]
    scale: float
    #: CVM's kind of company: 1 commercial, 2 a bank, 3 an insurer.
    company_type: str
    #: Account code -> (name, [this year, last year, the year before]), the consolidated statements
    #: where there are any.
    accounts: dict[str, tuple[str, list[float]]] = field(default_factory=dict)
    notes: list[bytes] = field(default_factory=list)


def _amount(text: str | None) -> float:
    """`40.804.110`, `40804110`, `-27.122.477,50`, and `6896102.0000000000` as packed. A DOT BEFORE
    THREE ZEROS IS NO DECIMAL POINT: Vibra's revenue is written `189.075.000`."""
    value = (text or "0").strip()
    if re.fullmatch(r"-?\d+\.\d{10}", value):
        return float(value)
    if "," in value or re.fullmatch(r"-?\d{1,3}(?:\.\d{3})+", value):
        value = value.replace(".", "").replace(",", ".")
    return float(value or 0)


def _accounts(statements: ET.Element) -> dict[str, tuple[str, list[float]]]:
    out: dict[str, tuple[str, list[float]]] = {}
    for account in statements.iter("Conta"):
        code = account.findtext("CodigoConta")
        values = [
            _amount(account.findtext(k))
            for k in ("UltimoExercicio", "PenultimoExercicio", "AntepenultimoExercicio")
        ]
        if code and any(values):
            out.setdefault(code, (account.findtext("DescricaoConta") or "", values))
    return out


def parse_dfp(body: bytes) -> Dfp:
    try:
        archive = zipfile.ZipFile(io.BytesIO(body))
    except zipfile.BadZipFile as exc:
        raise DfpUnreadable("not a ZIP") from exc
    named = [n for n in archive.namelist() if re.match(r"\d+DFP.*\.xml$", n)]
    packed = [n for n in archive.namelist() if n.endswith(".dfp")]
    if not named and packed:
        return _parse_packed(archive.read(packed[0]))
    if not named:
        raise DfpUnreadable(f"no statements in it: {archive.namelist()[:6]}")
    root = ET.fromstring(archive.read(named[0]))
    day, month, year = (int(x) for x in str(root.findtext(".//DataReferencia")).split("/"))
    out = Dfp(
        (year, month, day),
        SCALES.get(str(root.findtext(".//EscalaMoeda")), 1e3),
        str(root.findtext(".//TipoEmpresa")),
    )
    # THE CONSOLIDATED STATEMENTS, or the company's own where it consolidates nothing this year:
    # TIM's consolidated ones hold 2023 alone, with zeros for 2024 and 2025.
    for statements in (root.find(".//DfConsolidadas"), root.find(".//DfIndividuais")):
        accounts = {} if statements is None else _accounts(statements)
        if accounts.get(TOTAL_ASSETS, ("", [0.0]))[1][0]:
            out.accounts = accounts
            break
    for attached in root.iter("XmlDemonstracoesFinanceirasDadosDFPAnexoDocumento"):
        if attached.findtext("NumeroGrupoRelacionado") == NOTES:
            out.notes.append(base64.b64decode(attached.findtext("ImagemObjetoArquivoPdf") or ""))
    return out


def _parse_packed(body: bytes) -> Dfp:
    """A DFP as CVM's earlier program packed it, a ZIP of tables in the ZIP: the same accounts under
    the same chart, and the same notes."""
    try:
        archive = zipfile.ZipFile(io.BytesIO(body))
        document = ET.fromstring(archive.read("Documento.xml"))
        lines = ET.fromstring(archive.read("InfoFinaDFin.xml"))
        attached = ET.fromstring(archive.read("AnexoDocumento.xml"))
    except (zipfile.BadZipFile, KeyError) as exc:
        raise DfpUnreadable(f"its packed statements are not: {exc}") from exc
    year, month, day = (
        int(x) for x in str(document.findtext("DataReferenciaDocumento"))[:10].split("-")
    )
    #: By whose statements they are: the company's own (1), the group's (2).
    of: dict[str, dict[str, tuple[str, list[float]]]] = {"1": {}, "2": {}}
    company_type = ""
    for line in lines:
        code = line.findtext("PlanoConta/NumeroConta")
        whose = line.findtext("PlanoConta/VersaoPlanoConta/CodigoTipoInformacaoFinanceira") or ""
        company_type = company_type or str(next(line.iter("TipoEmpresa"), ET.Element("x")).text)
        values = [_amount(line.findtext(f"ValorConta{n}")) for n in (1, 2, 3)]
        if code and whose in of and any(values):
            of[whose].setdefault(code, (line.findtext("DescricaoConta1") or "", values))
    out = Dfp(
        (year, month, day),
        SCALES.get(str(document.findtext("CodigoEscalaMoeda")), 1e3),
        company_type,
        of["2"] if of["2"].get(TOTAL_ASSETS, ("", [0.0]))[1][0] else of["1"],
    )
    for one in attached:
        if one.findtext("NumeroGrupoRelacionado") == NOTES:
            out.notes.append(base64.b64decode(one.findtext("ImagemObjetoArquivoPdf") or ""))
    return out


_FIGURE = re.compile(
    r"(?<![\d.,])(\d{1,3}(?:\.\d{3})+)(?:,(\d+))?(?![\d,.]*\d)|(?<![\d.,])(\d+),(\d+)(?![\d,.]*\d)"
)
_YEAR_END = re.compile(r"\b(?:31|30|28|29)[/.](?:0?[1-9]|1[0-2])[/.](?:20)?(\d\d)\b")


def plain(text: str) -> str:
    """Figures and year ends as an English report prints them."""

    def figure(m: re.Match[str]) -> str:
        if m[1]:
            return m[1].replace(".", ",") + (f".{m[2]}" if m[2] else "")
        return f"{m[3]}.{m[4]}"

    return _FIGURE.sub(figure, _YEAR_END.sub(lambda m: f"20{m[1]}", text))


#: A BANK'S NOTE MAY STATE THE PARTS OF ITS TOTAL INCOME AND NOT THEIR SUM: net interest and the
#: rest (Banco do Brasil), or net interest, the result of insurance and fees (Bradesco).
_NET_INTEREST = re.compile(
    r"(?i)^(?:(?:receitas?|resultado)\s+l[ií]quid[oa]s?\s+(?:de|com)\s+juros|margem\s+financeira)$"
)
_OTHER_INCOME = re.compile(r"(?i)^receitas?\s+n[ãa]o\s+de\s+juros$")
_INCOME_LINE = re.compile(
    r"(?i)^(?:resultado\s+(?:das|de)\s+opera[çc][õo]es\s+(?:de|com)\s+seguros"
    r"|receitas?\s+(?:de|com)\s+presta[çc][ãa]o\s+de\s+servi[çc]os"
    r"|resultado\s+l[ií]quido\s+de\s+servi[çc]os\s+e\s+comiss[õo]es"
    r"|resultado\s+de\s+seguros\s+e\s+previd[êe]ncia"
    r"|ganhos\s*/?\s*\(?perdas\)?\s+l[ií]quidos\b)"
)
_PRINTED_TOTAL = re.compile(r"(?i)^(?:produto\s+banc[áa]rio|total\s+d[ea]s?\s+receitas)$")
#: What this reader calls the sum it makes.
TOTAL_INCOME = "Margem financeira + demais receitas"


#: The two sets of figures most tables print side by side: the company alone, and the group.
_PARENT = re.compile(r"(?i)^controladora\b")
_GROUP = re.compile(r"(?i)^consolidado\b")


class NotesReport(en_note.Report):
    """A company's notes, its tables told apart where one prints the company beside the group."""

    def blocks(self, index: int) -> list[pt.Block]:
        if index in self.instead:
            return copy.deepcopy(self.instead[index])
        return [
            part
            for block in super().blocks(index)
            for part in ([block] if isinstance(block, str) else _apart(_unmarked(block), self.year))
        ]

    #: The year the notes are for: two pairs of columns under no year are it and the one before.
    year: int = 0
    #: Pages read as something other than printed (`of_sales`).
    instead: Mapping[int, list[pt.Block]] = MappingProxyType({})


class BankReport(NotesReport):
    """A bank's notes, a table stating the parts of its total income given their sum as a line."""

    def blocks(self, index: int) -> list[pt.Block]:
        out = super().blocks(index)
        for grid in out:
            if not isinstance(grid, str) and (parts := _income_parts(grid)):
                grid.rows.append(
                    pt.Row(TOTAL_INCOME, [_sum(cells) for cells in zip(*parts, strict=True)])
                )
        return out


def _income_parts(grid: pt.Grid) -> list[list[str]]:
    """The rows whose sum is the table's total income, or none where it prints that itself."""

    def rows(named: re.Pattern[str]) -> list[list[str]]:
        return [r.cells for r in grid.rows if r.cells and named.match(r.label)]

    interest = rows(_NET_INTEREST)[:1]
    rest = rows(_OTHER_INCOME)[:1] or rows(_INCOME_LINE)
    if not interest or not rest or rows(_PRINTED_TOTAL):
        return []
    return [*interest, *rest]


_OWNER = re.compile(
    r"(?i)^(controladora|consolidado)\s+(?!ifrs|cont[áa]bil|gerencial|total|\d)(?=\w)"
)
_MARK = re.compile(
    r"\s*\((?:\d{1,2}|[a-z]|[ivx]+|(?i:re-?\s?(?:apresentad|classificad)\s?[oa]s?))\)(?=\s|$)"
)
#: The end of a word a narrow column broke with no hyphen (`Comercializa ção`, Energisa).
_BROKEN = re.compile(r"(?<=[a-zà-ú])\s(?=(?:ção|ções|zação|mento|mentos|dade|dades)\b)")


def _unmarked(grid: pt.Grid) -> pt.Grid:
    """The table's names without the marks of its footnotes (`Outros (1) (2)`) and the word that a
    year is restated (`(Reapresentado)`)."""
    names = [_BROKEN.sub("", _MARK.sub("", name).strip()) for name in grid.names]
    rows = [pt.Row(_MARK.sub("", r.label).strip() or r.label, r.cells) for r in grid.rows]
    # WHOSE FIGURES THEY ARE, set in the middle of the columns, runs into the name under it
    # (`Consolidado Outros`, Copasa): it stands over them all.
    owners = [m[1] for name in names if (m := _OWNER.match(name))]
    return replace(
        grid,
        names=[_OWNER.sub("", name) for name in names],
        rows=rows,
        groups=[*grid.groups, *owners],
    )


def _apart(grid: pt.Grid, year: int) -> list[pt.Grid]:
    """THE COMPANY'S TABLE BESIDE THE GROUP'S, one grid each. The same names twice over, under
    `Controladora` and `Consolidado`, are two tables (Caixa Seguridade's segments). Under those two
    names twice over and no year, they are this year's pair and the last's."""
    n = len(grid.names)
    half = n // 2
    sides = [g for g in grid.groups if _PARENT.match(g) or _GROUP.match(g)]
    if sides and all(_PARENT.match(s) for s in sides) and all(grid.names):
        return [replace(grid, names=[f"{sides[0]}: {name}" for name in grid.names])]
    if n < 4 or n % 2 or grid.names[:half] != grid.names[half:]:
        return [grid]
    if half == 2 and _PARENT.match(grid.names[0]) and _GROUP.match(grid.names[1]):
        if not any(grid.years) and year:
            grid.years = [year, year, year - 1, year - 1]
        return [grid]
    if len(sides) < 2 or not all(grid.names):
        return [grid]
    rest = [g for g in grid.groups if g not in sides]
    return [
        pt.Grid(
            # THE COMPANY'S OWN COLUMNS SAY SO, and the vocabulary skips a column that does.
            [
                f"{side}: {name}" if _PARENT.match(side) else name
                for name in grid.names[at : at + half]
            ],
            [pt.Row(r.label, r.cells[at : at + half]) for r in grid.rows],
            grid.years[at : at + half],
            grid.stub,
            [*rest, side],
        )
        for at, side in ((0, sides[0]), (half, sides[1]))
    ]


def _sum(cells: Sequence[str]) -> str:
    total = sum(pt.amount(cell) or 0.0 for cell in cells)
    return f"({-total:,.0f})" if total < 0 else f"{total:,.0f}"


@dataclass(frozen=True)
class Notes:
    """The notes' PDF as this reader takes it: each page's text, and a page's words with their
    places."""

    texts: list[str]
    words_of: Callable[[int], list[pt.Word]]


def open_notes(document: object) -> Notes:
    texts = []
    for i in range(len(document)):  # type: ignore[arg-type]
        page = document[i]  # type: ignore[index]
        textpage = page.get_textpage()
        texts.append(str(textpage.get_text_bounded()).replace("\r", "").replace("\u00a0", " "))
        textpage.close()
        page.close()
    return Notes(texts, lambda i: pt.page_words(document, i))


#: On a page whose words are broken, a gap no wider than this is inside one, in shares of the font
#: size: Klabin's letters stand 0.15 of it apart and its words 0.27 or more.
INSIDE = 0.22
_OF_A_FIGURE = re.compile(r"^[\d.,()]+$")
#: The words of one letter Portuguese has.
_ONE_LETTER = frozenset("aeoyéàó")


def whole_words(words: Sequence[pt.Word]) -> list[pt.Word]:
    """THE WORDS OF A PAGE THAT BREAKS THEM, put together again: `Conv ersã o` and `3 .3 5 3 .4 07`
    (Klabin's notes of 2017). Such a page is known by its pieces of one character, over a third of
    its words there; no page of 42 other reports has over 14% (measured 2026-12-25). THE GAPS ALONE
    DO NOT TELL: a third of those reports set whole words as close."""
    alone = sum(1 for w in words if len(w.s) == 1 and w.s.isalnum() and w.s not in _ONE_LETTER)
    if alone <= 0.2 * len(words):
        return list(words)
    out: list[pt.Word] = []
    for w in words:
        last = out[-1] if out else None
        # Two pieces of a figure stand a little further apart, and two figures far more.
        digits = last is not None and _OF_A_FIGURE.match(last.s) and _OF_A_FIGURE.match(w.s)
        if (
            last is not None
            and abs(last.y - w.y) < 0.1 * w.size
            and -0.1 * w.size < w.x0 - last.x1 <= (0.35 if digits else INSIDE) * w.size
        ):
            out[-1] = pt.Word(last.s + w.s, last.x0, w.x1, last.y, last.size)
        else:
            out.append(w)
    return out


def report_of(notes: Notes, year: int = 0, kind: type[NotesReport] = NotesReport) -> NotesReport:
    """The notes with figures and dates as an English report prints them (`plain`)."""

    def lines(i: int) -> list[list[pt.Line]]:
        words = [
            pt.Word(plain(w.s), w.x0, w.x1, w.y, w.size) for w in whole_words(notes.words_of(i))
        ]
        return [pt.page_lines(c) for c in pt.page_columns(words)]

    report = kind([plain(text) for text in notes.texts], lines)
    report.year = year
    return report


#: The accounts whose figures show in which unit the notes print them: revenue, gross profit, the
#: operating result, total assets.
_WITNESSES = (REVENUE, "3.03", OPERATING_RESULT, TOTAL_ASSETS)


def printed_scale(dfp: Dfp, texts: Sequence[str]) -> float:
    """The unit the notes print their figures in. THE FILING'S STATEMENTS ARE NOT ALWAYS IN THE
    NOTES' UNIT: Petrobras and Vale file thousands of reais and write millions. So it is the unit in
    which the statements' own figures stand on the most pages of the notes, the filing's where that
    says
    nothing."""
    found = {}
    for scale in (1e3, 1e6, 1.0):
        printed = {
            f"{abs(value) * dfp.scale / scale:,.0f}"
            for code in _WITNESSES
            for value in dfp.accounts.get(code, ("", []))[1][:2]
            if abs(value) * dfp.scale / scale >= 1000
        }
        found[scale] = sum(1 for text in texts if any(_holds(text, p) for p in printed))
    best = max(found, key=lambda s: (found[s], s == dfp.scale))
    return best if found[best] else dfp.scale


def _holds(text: str, figure: str) -> bool:
    return re.search(rf"(?<![\d,.]){re.escape(figure)}(?![\d,]*\d)", text) is not None


#: The segment note's own heading, on a line of its own: `38) SEGMENTOS OPERACIONAIS`.
_HEADING = re.compile(
    r"(?im)^\W*(?:nota\s+)?\d{1,2}(?:\.\d{1,2})?\W{0,4}"
    r"(?:informa[çc][õo]es\s+(?:por|dos|sobre\s+os)\s+segmentos?|segmentos?\s+(?:operaciona|de\s+neg))"
    r"[^\n.]{0,60}$"
)
#: How many pages after its heading the note is looked for: Bradesco's tables stand on the two
#: after.
PAGES_AFTER = 2


def pages_of_the_note(texts: Sequence[str]) -> tuple[int, ...]:
    """The pages the segment note's heading opens. A table on the page after it may never say
    `segmento` (Bradesco)."""
    return tuple(
        page
        for i, text in enumerate(texts)
        if _HEADING.search(text)
        for page in range(i, min(i + PAGES_AFTER + 1, len(texts)))
    )


def is_financial(dfp: Dfp) -> bool:
    """A bank, whose statement opens with gross interest income and whose note splits its total
    income; or a holding with no revenue at all (BB Seguridade)."""
    return dfp.company_type == BANK or not dfp.accounts.get(REVENUE, ("", [0.0]))[1][0]


def statement_of(dfp: Dfp, scale: float) -> en_note.Statement:
    unit = en_note.Unit("BRL", scale)
    if is_financial(dfp):
        return en_note.Statement(-1, unit, unmeasured=True)
    revenue = dfp.accounts[REVENUE][1]
    figures = [
        (en_note.REVENUE, v * dfp.scale / scale, back) for back, v in enumerate(revenue[:2]) if v
    ]
    return en_note.Statement(-1, unit, figures)


#: The line every bank's statement opens with: gross interest, no more than half of what it earns.
GROSS_INTEREST = "Receitas da intermediação financeira"


def of_total_income(vocabulary: sn.NoteVocabulary, *, gross: bool) -> sn.NoteVocabulary:
    """The vocabulary for a bank: what it calls its revenue is its total income, as every other
    regulator's banks are filed. Its gross interest is read as that only where asked (`gross`)."""
    labels = [
        sn.Label(label.pattern, "total_income" if label.role == "revenue" else label.role)
        for label in vocabulary.labels
        if gross or not re.search(label.pattern, GROSS_INTEREST)
    ]
    return replace(
        vocabulary, labels=(sn.Label(rf"^{re.escape(TOTAL_INCOME)}$", "total_income"), *labels)
    )


#: Revenue before sales taxes and returns, a tenth to a third above the statement's.
_GROSS_REVENUE = sn.Label(
    r"(?i)^(?:total\s+d[ae]s?\s+)?receitas?\s+(?:operaciona(?:l|is)\s+)?brutas?"
    r"(?:\s+(?:de|das|com|total)\b[^%]*)?$",
    "revenue",
)


def of_gross_revenue(vocabulary: sn.NoteVocabulary) -> sn.NoteVocabulary:
    """The vocabulary for a note that splits nothing net: its segments' gross revenue (Motiva), held
    to the total its own table prints."""
    return replace(vocabulary, labels=(_GROSS_REVENUE, *vocabulary.labels))


#: A line that takes sales down to net revenue: a tax on them, a return or discount, or one of the
#: levies on the sale of power.
DEDUCTION = re.compile(
    r"(?i)^(?:\(\s*[-\u2013]\s*\)|(?:pis|cofins|icms|iss(?:qn)?|ipi|inss|cprb)\b|programa\s+de\s+integra"
    r"|contribui[çc][ãa]o\s+(?:para|social)|(?:impostos?|tributos?|dedu[çc][õo]es|devolu[çc][õo]es"
    r"|cancelamentos?|abatimentos|descontos)\b|encargos?\s+(?:setoriais|regulat|do\s+consumidor)"
    r"|quotas?\s+para\b|taxa\s+de\s+(?:fiscaliza|regula))"
)
_SALES = re.compile(r"(?i)\b(?:receitas?|vendas)\b.*\bbrutas?\b")


def sales_part(grid: pt.Grid, net: Mapping[int, int]) -> tuple[pt.Grid, dict[int, float]] | None:
    """THE SALES A TABLE STARTS FROM, WHERE IT COMES DOWN TO THE STATEMENT'S REVENUE: most Brazilian
    companies list their sales by kind, then the taxes on them, then the net figure. Its rows down
    to the first deduction, closed by their total, and that total by how many years back.

    THE TABLE PROVES THE TOTAL: it is printed, or it is the sum that less every deduction comes to
    the audited revenue (Sabesp prints none). `net` is that revenue, by figure."""
    values = [[pt.amount(cell) or 0.0 for cell in row.cells] for row in grid.rows]
    end = next((i for i, row in enumerate(values) if any(round(v) in net for v in row)), None)
    first = next((i for i, row in enumerate(grid.rows[:end]) if DEDUCTION.match(row.label)), None)
    if end is None or first is None:
        return None
    rows = list(grid.rows[:first])
    at = next((i for i, row in enumerate(rows) if row.cells and _SALES.search(row.label)), None)
    if at is None and rows and rows[-1].cells and not rows[-1].label:
        at = len(rows) - 1
    printed = rows.pop(at).cells if at is not None else None
    total = printed or _column_sums(rows)
    years = {k: net[round(v)] for k, v in enumerate(values[end]) if round(v) in net}
    for k in years:
        start = pt.amount(total[k]) or 0.0 if k < len(total) else 0.0
        steps = [
            (grid.rows[i].label, values[i][k] if values[i] else 0.0) for i in range(first, end)
        ]
        left, more = _come_down(start, steps)
        proven = abs(left - values[end][k]) <= end
        if not proven and (printed is None or start < values[end][k]):
            return None
        if proven and more and k == min(years, key=lambda c: years[c]):
            # SALES NOT TAXED ARE LISTED UNDER THE TAXES (Engie's concession income).
            rows += [grid.rows[first + i] for i in more]
            total = _column_sums([pt.Row("", total), *(grid.rows[first + i] for i in more)])
    figures = {back: pt.amount(total[k]) or 0.0 for k, back in years.items()}
    if sum(1 for row in rows if row.cells) < 2:
        return None
    return replace(grid, rows=[*rows, pt.Row("Total", total)]), figures


def _column_sums(rows: Sequence[pt.Row]) -> list[str]:
    return [_sum(cells) for cells in zip(*(r.cells for r in rows if r.cells), strict=False)]


def _come_down(start: float, steps: Sequence[tuple[str, float]]) -> tuple[float, list[int]]:
    """What is left of `start` after a column's lines, and which of them add sales: those listed
    once the deductions are closed by their total. A total of the lines above it takes nothing."""
    left, run, closed, more = start, 0.0, False, []
    for i, (label, value) in enumerate(steps):
        if not value:
            continue
        if run and (abs(value - run) < 2 or abs(value - left) < 2):
            run, closed = 0.0, True
            continue
        run += value
        left += value
        if closed and value > 0 and not DEDUCTION.match(label):
            more.append(i)
    return left, more


#: Set over a list of sales, whose own heading may be the segment note's or none: it is by kind.
SALES_BY_KIND = "Composição da receita"


def of_kinds_of_sales(vocabulary: sn.NoteVocabulary) -> sn.NoteVocabulary:
    """The vocabulary for those lists: every line over the total is a kind of sale, whatever a line
    of that name means elsewhere (`Receita de serviços`, Sabesp)."""
    structure = {"total", "subtotal", "adjustment", "skip", "subset"}
    return replace(vocabulary, labels=tuple(x for x in vocabulary.labels if x.role in structure))


def of_sales(
    report: NotesReport, statement: en_note.Statement
) -> tuple[NotesReport, en_note.Statement, tuple[int, ...]] | None:
    """The report with those tables cut to their sales, the statement holding what they add up to,
    and the pages they stand on. None where no table comes down to the revenue."""
    net = {round(v): back for concept, v, back in statement.figures if concept == en_note.REVENUE}
    figures: dict[int, float] = {}
    instead: dict[int, list[pt.Block]] = {}
    for page, text in enumerate(report.texts):
        if not any(_holds(text, f"{v:,}") for v in net):
            continue
        blocks: list[pt.Block] = []
        for block in report.blocks(page):
            found = None if isinstance(block, str) else sales_part(block, net)
            blocks.append(block if found is None else replace(found[0], stub=SALES_BY_KIND))
            if found is not None:
                figures = {**found[1], **figures}
                instead[page] = blocks
    if not figures:
        return None
    cut = copy.copy(report)
    cut.instead = instead
    stated = [(en_note.REVENUE, v, back) for back, v in sorted(figures.items())]
    return cut, replace(statement, figures=stated), tuple(sorted(instead))


def read(
    dfp: Dfp,
    notes: Notes,
    vocabulary: sn.NoteVocabulary,
    *,
    axis_prefix: str,
    axes: dict[str, str],
) -> en_note.Read:
    financial = is_financial(dfp)
    vocabulary = replace(vocabulary, exact=True)
    report = report_of(notes, dfp.year_end[0], BankReport if financial else NotesReport)
    scale = printed_scale(dfp, report.texts)
    stated = en_note.Stated(statement_of(dfp, scale), dfp.year_end, pages_of_the_note(report.texts))

    def once(words: sn.NoteVocabulary) -> en_note.Read:
        return en_note.read(
            report,
            words,
            axis_prefix=axis_prefix,
            axes=axes,
            stated=stated,
        )

    if not financial:
        found = once(vocabulary)
        en_note.add_missing(found.note, once(of_gross_revenue(vocabulary)).note, axes)
        if (sales := of_sales(report, stated.statement)) is not None:
            cut, statement, pages = sales
            again = en_note.read(
                cut,
                of_kinds_of_sales(vocabulary),
                axis_prefix=axis_prefix,
                axes=axes,
                stated=replace(stated, statement=statement, pages=(*stated.pages, *pages)),
            )
            en_note.add_missing(found.note, again.note, axes)
        return found
    # ITS TOTAL INCOME FIRST, ITS GROSS INTEREST WHERE THE NOTE SPLITS NOTHING ELSE.
    found = once(of_total_income(vocabulary, gross=False))
    en_note.add_missing(found.note, once(of_total_income(vocabulary, gross=True)).note, axes)
    return _marked(found, scale)


def _marked(found: en_note.Read, scale: float) -> en_note.Read:
    """The sums this reader made, marked computed, and the tables as the bank printed them."""
    made: set[float] = set()
    for table in found.note.printed:
        for row in table.rows:
            if row and row[0] == TOTAL_INCOME:
                made |= {v * scale for cell in row[1:] if (v := pt.amount(cell)) is not None}
    found.note.printed = [
        replace(table, rows=[row for row in table.rows if not row or row[0] != TOTAL_INCOME])
        for table in found.note.printed
    ]
    found.note.facts = [
        replace(f, computed=True) if f.metric_code == "total_income" and f.value in made else f
        for f in found.note.facts
    ]
    return found


def segment_facts_from_dfp(
    body: bytes, vocabulary: sn.NoteVocabulary, *, axis_prefix: str, axes: dict[str, str]
) -> CnParseResult:
    dfp = parse_dfp(body)
    if not dfp.notes:
        return CnParseResult([], None, "{:04d}-{:02d}-{:02d}".format(*dfp.year_end), "note", ())
    import pypdfium2 as pdfium

    document = pdfium.PdfDocument(dfp.notes[0])
    try:
        found = read(dfp, open_notes(document), vocabulary, axis_prefix=axis_prefix, axes=axes)
    finally:
        document.close()
    return CnParseResult(
        found.note.facts,
        found.pages[0] + 1 if found.pages else None,
        "{:04d}-{:02d}-{:02d}".format(*dfp.year_end),
        "note",
        tuple(found.note.printed),
    )
