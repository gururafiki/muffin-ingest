"""Brazil's segment note, read from the filing CVM publishes (Phase 6c step 11).

The fixtures are pages of real notes, filed for 2025: each page's text and its words with their
positions, as `br_note.open_notes` gave them on 2026-12-25, with the filing's own accounts
(tests/fixtures/capture.md, `br_note`). Every figure asserted here was read off the page.
  - WEG: segments in Brazil and abroad with eliminations between them, and regions;
  - Petrobras: thousands in the statements, millions in the notes;
  - Klabin: a dash in the middle of its column, a year closing a label, a year over one column;
  - Banco do Brasil: net interest and other income apart, a title over eight names;
  - Bradesco: margin, insurance and fees by business, footnote marks alone on a line;
  - BB Seguridade: no revenue at all, a period line set over a column's name;
  - Caixa Seguridade: the company's table beside the group's;
  - Cosan: a joint venture reported as a segment and taken out again;
  - Cemig: a footnote mark at the end of a line of names;
  - Motiva: gross revenue only, two years on two lines.
"""

from __future__ import annotations

import base64
import io
import json
import zipfile
from pathlib import Path

import pytest

from muffin_ingest.facets import br_note, cn_child, en_note
from muffin_ingest.facets import pdf_tables as pt

from . import cvm_note_rules as rules

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "br_note"
VOCABULARY = rules.vocabulary()


def filed(name: str) -> tuple[br_note.Dfp, br_note.Notes]:
    data = json.loads((FIXTURES / f"{name}.json").read_text())
    year, month, day = data["year_end"]
    dfp = br_note.Dfp(
        (year, month, day),
        data["scale"],
        data["company_type"],
        {code: (label, values) for code, (label, values) in data["accounts"].items()},
    )
    words = [[pt.Word(*w) for w in page] for page in data["words"]]
    return dfp, br_note.Notes(data["texts"], lambda i: words[i])


def read(name: str) -> en_note.Read:
    dfp, notes = filed(name)
    return br_note.read(
        dfp, notes, VOCABULARY.note, axis_prefix="cvm:", axes=dict(VOCABULARY.axes)
    )


def split(
    found: en_note.Read, axis: str, metric: str, year: int, *, placed: bool = True
) -> dict[str, float]:
    """A split in millions of reais: member -> value."""
    return {
        f.member_code.removeprefix("cvm:"): round(f.value / 1e6, 1)
        for f in found.note.facts
        if (f.axis, f.metric_code, str(f.period_ending)) == (f"cvm:{axis}", metric, f"{year}-12-31")
        and bool(f.partition_id) == placed
    }


# ── What a note splits ─────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("name", "axis", "metric", "year", "expected"),
    [
        (
            "weg_2025",
            "segments",
            "revenue",
            2025,
            {"Brasil Indústria": 17730.1, "Energia": 6583.4, "Exterior": 35400.8},
        ),
        (
            "weg_2025",
            "geography",
            "revenue",
            2025,
            {
                "Mercado interno": 16504.5,
                "América do Norte": 11770.3,
                "América do Sul e Central": 2155.7,
                "Europa": 6142.0,
                "África": 1363.0,
                "Ásia-Pacífico": 2868.7,
            },
        ),
        # REVENUE FROM OUTSIDE THE GROUP, not the line above it with sales between segments.
        (
            "petrobras_2025",
            "segments",
            "revenue",
            2025,
            {
                "E&P": 1289.0,
                "RTC": 463503.0,
                "G&EBC": 30903.0,
                "Corporativo e outros negócios": 1854.0,
            },
        ),
        (
            "klabin_2025",
            "segments",
            "revenue",
            2025,
            {"Florestal": 687.8, "Celulose": 5802.5, "Papéis": 6820.7, "Embalagens": 7428.2},
        ),
        (
            "klabin_2025",
            "segments",
            "revenue",
            2024,
            {"Florestal": 587.8, "Celulose": 6034.9, "Papéis": 6455.2, "Embalagens": 6608.6},
        ),
        # Net interest and the rest of its income, by segment: 97,530 + 33,939 for the first.
        (
            "banco_do_brasil_2025",
            "segments",
            "total_income",
            2025,
            {
                "Bancário": 131468.7,
                "Investimentos": 1170.8,
                "Gestão de Recursos": 4584.1,
                "Seguridade": 12182.6,
                "Meios de Pagamento": 2636.9,
                "Outros segmentos": 7262.8,
            },
        ),
        # 80,632 + 0 + 39,564 for banking; 8,489 + 13,888 + 2,061 for insurance.
        (
            "bradesco_2025",
            "segments",
            "total_income",
            2025,
            {
                "Atividade Bancária": 120196.0,
                "Seguros, Previdência e Capitalização": 24437.3,
                "Outras Atividades": 498.0,
            },
        ),
        (
            "bb_seguridade_2025",
            "segments",
            "total_income",
            2025,
            {"Seguridade": 5332.0, "Corretagem": 5003.5},
        ),
        (
            "bb_seguridade_2025",
            "segments",
            "total_income",
            2024,
            {"Seguridade": 5304.5, "Corretagem": 4875.5},
        ),
        # THE GROUP'S, not the company's beside it (428.8, 2,840.0 and 1,115.9).
        (
            "caixa_seguridade_2025",
            "segments",
            "total_income",
            2025,
            {"Run-off / Mar Aberto": 692.4, "Seguridade": 2587.5, "Distribuição": 2457.4},
        ),
        (
            "cosan_2025",
            "segments",
            "revenue",
            2025,
            {
                "Raízen": 232246.6,
                "Compass": 16604.1,
                "Moove": 9320.1,
                "Rumo": 13847.8,
                "Radar": 653.8,
                "Cosan Corporativo": 3.4,
            },
        ),
        (
            "cemig_2025",
            "segments",
            "revenue",
            2025,
            {
                "Geração": 1599.2,
                "Transmissão": 872.5,
                "Comercialização": 8419.7,
                "Distribuição": 28951.1,
                "Gás": 2789.3,
                "Participações / Holding": 119.6,
            },
        ),
        ("motiva_2025", "segments", "revenue", 2025, {"Rodovias": 13737.0, "Trilhos": 6026.6}),
        ("motiva_2025", "segments", "revenue", 2024, {"Rodovias": 11774.5, "Trilhos": 7213.5}),
    ],
)
def test_the_note_s_split_as_the_page_prints_it(
    name: str, axis: str, metric: str, year: int, expected: dict[str, float]
) -> None:
    assert split(read(name), axis, metric, year) == expected


def test_a_split_adds_up_to_the_unit() -> None:
    """BANCO DO BRASIL'S SIX SEGMENTS LESS ONE come within 0.05% of its total: half a percent, which
    other notes are allowed, read it as five."""
    found = [
        f
        for f in read("banco_do_brasil_2025").note.facts
        if f.axis == "cvm:segments" and f.metric_code == "total_income" and f.partition_id
        and str(f.period_ending) == "2025-12-31"
    ]  # fmt: skip
    assert sum(f.value for f in found) == {f.reconciled_to for f in found}.pop()


def test_a_sum_this_reader_makes_is_marked_and_not_printed() -> None:
    found = read("bradesco_2025").note
    income = [f for f in found.facts if f.metric_code == "total_income"]
    assert income and all(f.computed for f in income)
    assert not [r for t in found.printed for r in t.rows if r and r[0] == br_note.TOTAL_INCOME]
    # BB Seguridade prints its own.
    printed = [
        f for f in read("bb_seguridade_2025").note.facts if f.metric_code == "total_income"
    ]
    assert printed and not any(f.computed for f in printed)


def test_the_company_s_own_columns_are_kept_and_say_so() -> None:
    tables = [t for t in read("caixa_seguridade_2025").note.printed if t.outcome != "read"]
    assert any("Controladora: Seguridade" in row for t in tables for row in t.rows)


# ── The filing ─────────────────────────────────────────────────────────────────────────────────


def account(code: str, *values: str) -> str:
    names = ("UltimoExercicio", "PenultimoExercicio", "AntepenultimoExercicio")
    cells = "".join(f"<{n}>{v}</{n}>" for n, v in zip(names, values, strict=True))
    return f"<Conta><CodigoConta>{code}</CodigoConta><DescricaoConta>x</DescricaoConta>{cells}</Conta>"


def a_filing(consolidated: str, own: str, *, notes: bytes = b"%PDF-1.7", scale: str = "2") -> bytes:
    attached = base64.b64encode(notes).decode()
    tag = "XmlDemonstracoesFinanceirasDadosDFPAnexoDocumento"
    xml = (
        f"<D><DadosDFP><DataReferencia>31/12/2025</DataReferencia><EscalaMoeda>{scale}</EscalaMoeda>"
        f"<TipoEmpresa>1</TipoEmpresa></DadosDFP><DfConsolidadas>{consolidated}</DfConsolidadas>"
        f"<DfIndividuais>{own}</DfIndividuais>"
        f"<{tag}><NumeroGrupoRelacionado>1653</NumeroGrupoRelacionado></{tag}>"
        f"<{tag}><NumeroGrupoRelacionado>412</NumeroGrupoRelacionado>"
        f"<ImagemObjetoArquivoPdf>{attached}</ImagemObjetoArquivoPdf></{tag}></D>"
    )
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w") as archive:
        archive.writestr("00541020251231401.pdf", b"")
        archive.writestr("005410DFP31-12-2025v1.xml", xml)
    return body.getvalue()


def test_the_filing_gives_its_figures_its_unit_and_its_notes() -> None:
    dfp = br_note.parse_dfp(
        a_filing(
            account("1", "50.000.000", "45000000", "0")
            + account("3.01", "40.804.110", "37.986.941,50", "-32.503.601")
            + account("3.02", "0", "0", "0"),
            account("3.01", "1", "1", "1"),
        )
    )
    assert (dfp.year_end, dfp.scale, dfp.company_type) == ((2025, 12, 31), 1000.0, "1")
    assert dfp.accounts["3.01"][1] == [40804110.0, 37986941.5, -32503601.0]
    assert "3.02" not in dfp.accounts
    assert dfp.notes == [b"%PDF-1.7"]


def test_a_company_consolidating_nothing_this_year_is_read_by_its_own_statements() -> None:
    """TIM's consolidated statements hold 2023 alone, with zeros for the two years since."""
    dfp = br_note.parse_dfp(
        a_filing(
            account("1", "0", "0", "55.000.000") + account("3.01", "0", "0", "23.833.892"),
            account("1", "56.000.000", "55.000.000", "0")
            + account("3.01", "26.624.721", "25.447.863", "0"),
        )
    )
    assert dfp.accounts["3.01"][1][0] == 26624721.0


@pytest.mark.parametrize("body", [b"<html>erro</html>", b""])
def test_what_is_no_filing_is_unreadable(body: bytes) -> None:
    with pytest.raises(br_note.DfpUnreadable):
        br_note.parse_dfp(body)
    assert isinstance(
        cn_child.read(
            body,
            note=VOCABULARY.note,
            english=cn_child.English("cvm:", dict(VOCABULARY.axes), dfp=True),
        ),
        cn_child.Unreadable,
    )


# ── Figures and dates ──────────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("printed", "plain"),
    [
        ("40.804.110", "40,804,110"),
        ("(18.910.109)", "(18,910,109)"),
        ("1.234,56", "1,234.56"),
        ("5,3%", "5.3%"),
        ("31/12/25", "2025"),
        ("31.12.2025", "2025"),
        # A note's number and a law's are not figures.
        ("6.1. Resultados", "6.1. Resultados"),
        ("Lei 6.404/76", "Lei 6,404/76"),
    ],
)
def test_figures_as_an_english_report_prints_them(printed: str, plain: str) -> None:
    assert br_note.plain(printed) == plain


def test_the_unit_is_the_one_the_notes_print_the_statements_in() -> None:
    dfp = br_note.Dfp((2025, 12, 31), 1e3, "1", {"3.01": ("Receita", [497549000.0, 490829000.0])})
    assert br_note.printed_scale(dfp, ["Total 497,549 490,829"]) == 1e6
    assert br_note.printed_scale(dfp, ["Total 497,549,000 490,829,000"]) == 1e3
    # `497,549` inside a longer figure is not it, and nothing found leaves the filing's own unit.
    assert br_note.printed_scale(dfp, ["1,497,549 497,549,123"]) == 1e3


def test_the_pages_after_the_note_s_heading_are_read() -> None:
    texts = ["Sumário\n38) SEGMENTOS OPERACIONAIS.......235", "x", "38)SEGMENTOS OPERACIONAIS\nTodas", "", "", ""]
    assert br_note.pages_of_the_note(texts) == (2, 3, 4)
