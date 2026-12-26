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
  - Motiva: gross revenue only, two years on two lines;
  - ISA, Engie, Sabesp, Vivo: sales by kind, then the taxes on them, then net revenue;
  - Totvs: years at two heights in one row;
  - Energisa: eliminations and business combinations in one column;
  - Santander 2017: a bank's list of receivables beside its segment note;
  - Klabin 2017: words and figures broken into pieces;
  - Suzano: two segments across, regions down;
  - Vale 2011: a first name that starts left of its figures;
  - Localiza 2011: another dash for nothing;
  - Bradesco 2011: the older wording of a bank's income.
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
from muffin_ingest.facets import segment_note as sn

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
    return br_note.read(dfp, notes, VOCABULARY.note, axis_prefix="cvm:", axes=dict(VOCABULARY.axes))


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
        # SALES BEFORE TAXES, where the list comes down to the audited revenue: 10,574 for 9,411.
        (
            "isa_2025",
            "products",
            "revenue",
            2025,
            {
                "Receita de infraestrutura": 6330.0,
                "Ganho (perda) de eficiência na implementação de infraestrutura": -10.5,
                "Remuneração dos ativos da concessão": 2949.2,
                "Operação e Manutenção": 1264.9,
                "Receita de aluguéis e prestação de serviços": 40.5,
            },
        ),
        # Three kinds of sale are listed under the taxes, because none is taken from them.
        (
            "engie_2025",
            "products",
            "revenue",
            2024,
            {
                "Ambiente de Contratação Regulado": 4456.9,
                "Ambiente de Contratação Livre": 4305.1,
                "Transações de energia no mercado de curto prazo": 532.9,
                "Operações de trading": 314.8,
                "Serviços prestados": 270.3,
                "Indenizações": 286.6,
                "Outras receitas": 32.6,
                "Receita de construção de infraestrutura de transmissão": 499.5,
                "Remuneração de ativo de contrato": 934.6,
                "Remuneração de ativo financeiro de concessão": 498.8,
            },
        ),
        # No total of the sales is printed: their sum less the deductions is the revenue.
        (
            "sabesp_2025",
            "products",
            "revenue",
            2025,
            {
                "Receita de serviços de saneamento": 24761.1,
                "Receita de construção": 14437.4,
                "FAUSP": -966.2,
                "Ativo financeiro (indenização)": 1676.4,
            },
        ),
        # Each deduction is split into the same two kinds under its own total.
        (
            "vivo_2025",
            "products",
            "revenue",
            2025,
            {"Serviços": 74099.4, "Mercadorias": 8265.8},
        ),
        (
            "totvs_2025",
            "segments",
            "revenue",
            2025,
            {"TOTVS Gestão": 5118.4, "RD Station": 653.5, "TOTVS Techfin": 271.0},
        ),
        (
            "totvs_2025",
            "segments",
            "revenue",
            2024,
            {"TOTVS Gestão": 4356.0, "RD Station": 558.8, "TOTVS Techfin": 223.3},
        ),
        (
            "energisa_2025",
            "segments",
            "revenue",
            2025,
            {
                "Distribuição de energia elétrica": 31365.6,
                "Transmissão de energia elétrica": 1109.1,
                "Geração Hidráulica, solar e distribuída": 672.7,
                "Comercialização": 1771.6,
                "Distribuição de Gás Canalizado": 795.6,
                "Holding e Serviços": 750.4,
            },
        ),
        # Segments across and regions down: most of the table's names are places.
        (
            "suzano_2025",
            "segments",
            "revenue",
            2025,
            {"Celulose": 37816.1, "Papel": 12299.5},
        ),
        # Its first name starts left of the figures it is over.
        (
            "vale_2011",
            "segments",
            "revenue",
            2011,
            {
                "Bulk Materials": 76405.0,
                "Metais Básicos": 16101.0,
                "Fertilizantes": 5552.0,
                "Logística": 3120.0,
                "Outras": 2017.0,
            },
        ),
        # Its nil is a hyphen of another kind, which is no part of a name (`Frotas - -`).
        (
            "localiza_2011",
            "products",
            "revenue",
            2011,
            {
                "Carros": 980.7,
                "Frotas": 455.0,
                "Franchising": 14.3,
                "Carros alienados para renovação da frota": 1468.1,
            },
        ),
        # The older wording of a bank's income: net interest, fees, gains and insurance.
        (
            "bradesco_2011",
            "segments",
            "total_income",
            2011,
            {"Setor bancário": 45167.8, "Seguros, previdência e capitalização": 7641.9},
        ),
        # Its PDF breaks every word and figure: `Conv ersã o`, `1 .6 3 7 .1 9 3`.
        (
            "klabin_2017",
            "segments",
            "revenue",
            2017,
            {"Florestal": 330.0, "Papéis": 2950.8, "Conversão": 2674.8, "Celulose": 2422.5},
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
    printed = [f for f in read("bb_seguridade_2025").note.facts if f.metric_code == "total_income"]
    assert printed and not any(f.computed for f in printed)


def test_a_bank_s_list_of_receivables_is_no_split_of_its_income() -> None:
    # With no revenue to hold a list to, any list with a total would do: 54,527 of `other credits`.
    facts = read("santander_2017").note.facts
    assert "revenue" not in {f.metric_code for f in facts}
    assert split(read("santander_2017"), "segments", "total_income", 2017) == {
        "Banco Comercial": 43142.7,
        "Banco de Atacado Global": 5582.4,
    }


def test_the_company_s_own_columns_are_kept_and_say_so() -> None:
    tables = [t for t in read("caixa_seguridade_2025").note.printed if t.outcome != "read"]
    assert any("Controladora: Seguridade" in row for t in tables for row in t.rows)


def test_whole_words_are_not_joined_because_they_stand_close() -> None:
    # Ultrapar's words are 0.2 of their size apart, as a broken word's pieces are elsewhere.
    line = [pt.Word("receita", 0, 30, 0, 10), pt.Word("de", 32, 40, 0, 10)] * 30
    assert br_note.whole_words(line) == line


# ── Sales before the taxes on them ─────────────────────────────────────────────────────────────


def table(*rows: tuple[str, str]) -> pt.Grid:
    return pt.Grid([""], [pt.Row(name, [cell] if cell else []) for name, cell in rows], [2025])


def sales(*rows: tuple[str, str], net: int = 900) -> list[tuple[str, ...]] | None:
    found = br_note.sales_part(table(*rows), {net: 0})
    return found and [(row.label, *row.cells) for row in found[0].rows]


def test_a_table_of_sales_is_cut_at_the_first_deduction_and_closed_by_its_total() -> None:
    printed = [("Produtos", "700"), ("Serviços", "300"), ("Receita bruta", "1,000")]
    assert sales(*printed, ("ICMS", "(100)"), ("Receita líquida", "900")) == [
        ("Produtos", "700"),
        ("Serviços", "300"),
        ("Total", "1,000"),
    ]
    # The total over its parts, and unnamed: the same list.
    over = [printed[2], *printed[:2]]
    assert sales(*over, ("Impostos", "(100)"), ("Receita líquida", "900")) == [
        ("Produtos", "700"),
        ("Serviços", "300"),
        ("Total", "1,000"),
    ]
    unnamed = [*printed[:2], ("", "1,000")]
    assert sales(*unnamed, ("PIS", "(60)"), ("COFINS", "(40)"), ("Receita líquida", "900"))


def test_sales_with_no_printed_total_must_come_down_to_the_revenue() -> None:
    parts = [("Produtos", "700"), ("Serviços", "300")]
    assert sales(*parts, ("PIS", "(60)"), ("ICMS", "(40)"), ("", "(100)"), ("Líquida", "900"))
    # 1,000 less 60 is not 900: a line of this table is not understood, so none of it is read.
    assert sales(*parts, ("PIS", "(60)"), ("Receita líquida", "900")) is None


def test_a_sale_listed_under_the_closed_deductions_is_one_of_the_sales() -> None:
    rows = [("Energia", "700"), ("Serviços", "100"), ("", "800"), ("PIS", "(60)"), ("ICMS", "(40)")]
    assert sales(*rows, ("", "(100)"), ("Construção", "200"), ("Receita líquida", "900")) == [
        ("Energia", "700"),
        ("Serviços", "100"),
        ("Construção", "200"),
        ("Total", "1,000"),
    ]
    # Among the deductions, a positive line gives some of them back: it is no sale.
    back = ("RGR diferido", "20")
    assert sales(
        ("Energia", "700"), ("Serviços", "300"), ("", "1,000"), ("PIS", "(120)"), back,
        ("", "(100)"), ("Receita líquida", "900"),
    ) == [("Energia", "700"), ("Serviços", "300"), ("Total", "1,000")]  # fmt: skip


@pytest.mark.parametrize(
    "rows",
    [
        # One line of sales splits nothing (Ambev).
        [("Receita bruta", "1,000"), ("Tributos", "(100)"), ("Receita líquida", "900")],
        # Costs under the revenue come to it from below.
        [("Pessoal", "(300)"), ("Energia", "(200)"), ("", "(500)"), ("Impostos", "(40)"),
         ("Receita líquida", "900")],
        # Nothing is taken from these: the ordinary reading has them.
        [("Produtos", "600"), ("Serviços", "300"), ("Receita líquida", "900")],
        # The table never reaches the audited revenue.
        [("Produtos", "700"), ("Serviços", "300"), ("ICMS", "(90)"), ("Líquida", "910")],
    ],
    ids=["one_line", "costs", "no_deduction", "another_figure"],
)  # fmt: skip
def test_other_tables_are_left_as_they_are(rows: list[tuple[str, str]]) -> None:
    assert sales(*rows) is None


def test_the_printed_table_is_kept_whole() -> None:
    printed = [row[0] for t in read("isa_2025").note.printed for row in t.rows]
    assert "COFINS" in printed and br_note.SALES_BY_KIND not in printed


# ── The filing ─────────────────────────────────────────────────────────────────────────────────


def account(code: str, *values: str) -> str:
    names = ("UltimoExercicio", "PenultimoExercicio", "AntepenultimoExercicio")
    cells = "".join(f"<{n}>{v}</{n}>" for n, v in zip(names, values, strict=True))
    return (
        f"<Conta><CodigoConta>{code}</CodigoConta><DescricaoConta>x</DescricaoConta>{cells}</Conta>"
    )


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


def a_packed_filing(*lines: tuple[str, str, str, tuple[str, str, str]]) -> bytes:
    """A filing as CVM's earlier program wrote it: a ZIP of tables inside the ZIP. Each line is
    (whose statements, account, name, three years)."""

    def line(whose: str, code: str, name: str, values: tuple[str, str, str]) -> str:
        cells = "".join(
            f"<ValorConta{n}>{v}.0000000000</ValorConta{n}>" for n, v in enumerate(values, 1)
        )
        return (
            "<InfoFinaDFin><PeriodoDemonstracaoFinanceira><TipoEmpresa>1</TipoEmpresa>"
            "</PeriodoDemonstracaoFinanceira><PlanoConta><VersaoPlanoConta>"
            f"<CodigoTipoInformacaoFinanceira>{whose}</CodigoTipoInformacaoFinanceira>"
            f"</VersaoPlanoConta><NumeroConta>{code}</NumeroConta></PlanoConta>"
            f"<DescricaoConta1>{name}</DescricaoConta1>{cells}</InfoFinaDFin>"
        )

    notes = base64.b64encode(b"%PDF-1.5").decode()
    tables = {
        "Documento.xml": "<Documento><DataReferenciaDocumento>2017-12-31T00:00:00"
        "</DataReferenciaDocumento><CodigoEscalaMoeda>2</CodigoEscalaMoeda></Documento>",
        "InfoFinaDFin.xml": f"<A>{''.join(line(*x) for x in lines)}</A>",
        "AnexoDocumento.xml": "<A><AnexoDocumento><NumeroGrupoRelacionado>1653"
        "</NumeroGrupoRelacionado></AnexoDocumento><AnexoDocumento><NumeroGrupoRelacionado>412"
        f"</NumeroGrupoRelacionado><ImagemObjetoArquivoPdf>{notes}</ImagemObjetoArquivoPdf>"
        "</AnexoDocumento></A>",
    }
    inner, body = io.BytesIO(), io.BytesIO()
    with zipfile.ZipFile(inner, "w") as archive:
        for name, xml in tables.items():
            archive.writestr(name, xml)
    with zipfile.ZipFile(body, "w") as archive:
        archive.writestr("005410201712310401.dfp", inner.getvalue())
        archive.writestr("FormularioDemonstracaoFinanceiraDFP.xml", "<x/>")
    return body.getvalue()


def test_a_filing_packed_by_the_earlier_program_holds_the_same_things() -> None:
    own = ("1", "3.01", "Receita", ("7", "7", "7")), ("1", "1", "Ativo", ("5", "5", "5"))
    group = (
        # Neither the company's statements nor the group's.
        ("3", "3.01", "x", ("1", "1", "1")),
        ("2", "3.01", "Receita", ("9523830", "9367008", "-1")),
        ("2", "1", "Ativo", ("13985987", "13509331", "14261541")),
    )
    found = br_note.parse_dfp(a_packed_filing(*own, *group))
    assert (found.year_end, found.scale, found.company_type) == ((2017, 12, 31), 1e3, "1")
    assert found.accounts["3.01"] == ("Receita", [9523830.0, 9367008.0, -1.0])
    assert found.notes == [b"%PDF-1.5"]
    # The company's own, where it consolidates nothing.
    assert br_note.parse_dfp(a_packed_filing(*own)).accounts["3.01"] == ("Receita", [7.0] * 3)


def test_a_dot_before_three_zeros_is_no_decimal_point() -> None:
    lines = account("1", "1", "1", "1") + account("3.01", "189.075.000", "-950.000", "-27.122,50")
    assert br_note.parse_dfp(a_filing(lines, "")).accounts["3.01"][1] == [
        189_075_000.0,
        -950_000.0,
        -27_122.5,
    ]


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
    texts = [
        "Sumário\n38) SEGMENTOS OPERACIONAIS.......235",
        "x",
        "38)SEGMENTOS OPERACIONAIS\nTodas",
        "",
        "",
        "",
    ]
    assert br_note.pages_of_the_note(texts) == (2, 3, 4)


def test_expenses_by_nature_are_no_revenue_by_nature() -> None:
    """Every report has a note of `Despesas por natureza`; `por natureza` heads revenue too."""
    for title in ("28. Despesas por natureza", "CUSTOS E DESPESAS POR NATUREZA"):
        assert sn.kind_of_headings(["Receita líquida", title], VOCABULARY.note) == "skip"
    assert sn.kind_of_headings(["Receita por natureza"], VOCABULARY.note) == "product"
