"""CVM's `market.segment_note_rule` rows (Brazil's segment note), as muffin-deployment seeds them.

KEEP IN STEP WITH THE MIGRATION that seeds them (muffin-deployment,
`…_brazil_s_segment_note_is_read_by_rule.sql`): the lane reads the table, and these tests read this
copy. Each row is (rule, pattern, role, priority); within a rule the highest priority is tried
first, and a label takes the first pattern it matches.
"""

from muffin_ingest.facets import hkex

RULES: tuple[tuple[str, str, str, int], ...] = (
    ("concept", r"^Revenue$", "revenue", 70),
    ("concept", r"^TotalIncome$", "total_income", 60),
    ("concept", r"^SegmentResult$", "operating_income", 50),
    ("concept", r"^SegmentAssets$", "total_assets", 40),
    ("concept", r"^CapitalExpenditure$", "capital_expenditure", 30),
    ("concept", r"^Depreciation$", "depreciation", 20),
    ("concept", r"^NonCurrentAssets$", "long_lived_assets", 10),
    ("heading", r"(?i)^controladora$", "skip", 50),
    (
        "heading",
        r"(?i)(?<=despesas\s)por\s+natureza|(?<=custos\s)por\s+natureza|(?<=gastos\s)por\s+natureza",
        "skip",
        45,
    ),
    (
        "heading",
        r"(?i)principais\s+clientes|clientes?\s+(?:relevantes|individua)|concentra[çc][ãa]o\s+de\s+(?:clientes|receita|cr[ée]dito)|obriga[çc][õo]es\s+de\s+(?:desempenho|performance)|momento\s+do\s+reconhecimento",
        "skip",
        40,
    ),
    (
        "heading",
        r"(?i)geogr[áa]fic|por\s+(?:regi[ãa]o|regi[õo]es|pa[íi]s|pa[íi]ses|localidade|localiza[çc][ãa]o|mercado)|mercados?\s+(?:interno|externo)",
        "geography",
        30,
    ),
    (
        "heading",
        r"(?i)(?:por|tipos?\s+de|linhas?\s+de|principais)\s+(?:produtos?|servi[çc]os?|categorias?|natureza)|desagrega[çc][ãa]o|receita\s+(?:operacional\s+)?(?:l[íi]quida|bruta|de\s+vendas)|composi[çc][ãa]o\s+da\s+receita",
        "product",
        20,
    ),
    (
        "heading",
        r"(?i)segment|unidades?\s+de\s+neg[óo]cio|[áa]reas?\s+de\s+neg[óo]cio|linhas?\s+de\s+neg[óo]cio|divis(?:[ãa]o|[õo]es)\s+(?:operaciona|de\s+neg)",
        "business",
        10,
    ),
    ("label", r"(?i)^[\u2013\u2014-]?\s*(?:d[oa]s\s+quais|sendo|inclu(?:i|indo))\b", "subset", 130),
    (
        "label",
        r"(?i)^(?:controladora\b.*|(?:banco|companhia|empresa)\s+individual|individual|banco\s+m[úu]ltiplo)$",
        "skip",
        125,
    ),
    (
        "label",
        r"(?i)^opera[çc][õo]es\s+(?:em\s+continuidade|continuadas)$|^receita\s+(?:operacional\s+)?bruta|^margem\b|%",
        "skip",
        120,
    ),
    (
        "label",
        r"(?i)^(?:n[ãa]o\s+)?circulantes?$|^(?:curto|longo)\s+prazo$|^(?:at[ée]|acima\s+de|de)\s+\d+.*\b(?:dias|meses|anos?)$",
        "skip",
        118,
    ),
    (
        "label",
        r"(?i)^(?:(?:transa[çc][õo]es|opera[çc][õo]es|vendas|receitas?)\s+)?(?:(?:entre|inter)[\s-]*segmentos)(?:\s*/.*)?$",
        "adjustment",
        115,
    ),
    (
        "label",
        r"(?i)^(?!.*elimina).*(?:\b(?:inter|intra)-?\s?(?:segmentos?|companhias?|grupo|company)\b|\bentre\s+(?:os\s+)?segmentos\b)|^partes\s+relacionadas$",
        "skip",
        110,
    ),
    (
        "label",
        r"(?i)^(?:total\s+(?:d[eo]s?\s+)?segmentos?(?:\s+(?:operacionais|report[áa]veis|divulg[áa]veis))?|sub-?\s?total(?:\s+(?:d[eo]s?\s+)?segmentos?)?|total\s+(?:report[áa]vel|gerencial|combinado)|(?:consolidado|dre|resultado)\s+gerencial|gerencial)$",
        "subtotal",
        100,
    ),
    (
        "label",
        r"(?i)^(?:(?:total\s+)?(?:do\s+)?consolidado(?:\s+(?:ifrs|cont[áa]bil|total))?|total(?:\s+(?:geral|consolidado|do\s+grupo|cont[áa]bil))?|grupo|saldo\s+consolidado|(?:dre\s+)?cont[áa]bil(?:\s+(?:ifrs|consolidado))?|ifrs(?:\s+consolidado)?)$",
        "total",
        90,
    ),
    (
        "label",
        r"(?i)^(?:\(\s*[-\u2013]\s*\)\s*)?(?:(?:pis|cofins|icms|iss(?:qn)?|ipi|inss|cprb|cde|proinfa)\b|(?:impostos?|tributos?|dedu[çc][õo]es|devolu[çc][õo]es|abatimentos|descontos)\b|encargos?\s+(?:setoriais|regulat\w+|do\s+consumidor)|(?:programa\s+de\s+)?pesquisa\s+e\s+desenvolvimento|quotas?\s+(?:para|de)\b|taxa\s+de\s+fiscaliza|conta\s+de\s+desenvolvimento\s+energ)",
        "skip",
        85,
    ),
    (
        "label",
        r"(?i)\belim(?:inad[oa]s?|ina[çc]\w*)?\b|^desconsolida[çc]|^opera[çc][õo]es\s+descontinuadas|^empresas?\s+(?:proporciona|controladas?\s+em\s+conjunto)|^(?:ajustes?|reconcilia[çc][ãa]o|reclassifica[çc][õo]es|n[ãa]o\s+(?:alocad|distribu[íi])\w*|outros\s+ajustes)\b|\bn[ãa]o\s+alocad\w*",
        "adjustment",
        80,
    ),
    (
        "label",
        r"(?i)^(?:(?:total\s+(?:d[ae]s?\s+)?)?receitas?(?:\s+(?:operacional|operacionais|l[íi]quidas?|consolidadas?|externas?))*(?:\s+(?:de|das|com|para|por)\s+(?:vendas?|clientes|bens|servi[çc]os?\b(?!\s+e\s+tarifas)|contratos?|terceiros|segmentos?)[^%]*)?|vendas(?:\s+(?:l[íi]quidas?|externas?|totais|a\s+terceiros))*|(?:receitas?\s+)?(?:de\s+)?clientes\s+externos|faturamento(?:\s+l[íi]quido)?|terceiros)$",
        "revenue",
        70,
    ),
    ("label", r"(?i)^receitas?\s+d[ae]\s+intermedia[çc][ãa]o\s+financeira$", "revenue", 65),
    (
        "label",
        r"(?i)^(?:produto\s+banc[áa]rio|total\s+d(?:e|as)\s+receitas(?:\s+operacionais)?|receitas?\s+tota(?:l|is))$",
        "total_income",
        60,
    ),
    (
        "label",
        r"(?i)^(?:(?:resultado|lucro)(?:\s*/?\s*\(?preju[íi]zo\)?)?\s+(?:operacional|antes\s+do\s+resultado\s+financeiro.*|antes\s+das\s+receitas.*)(?:\s+(?:antes|por|do)\s+.*)?|ebit)$",
        "operating_income",
        50,
    ),
    (
        "label",
        r"(?i)^(?:(?:total\s+(?:d[eo]s?\s+)?)?ativos?(?:\s+(?:tota(?:l|is)|identific[áa]veis|consolidados?|operacionais|por\s+segmentos?|d[eo]s?\s+segmentos?.*))?)$",
        "total_assets",
        40,
    ),
    (
        "label",
        r"(?i)^(?:capex|adi[çc][õo]es\s+(?:ao|de|em|no)\b.*(?:imobilizado|intang[íi]vel|n[ãa]o\s+circulante).*|investimentos?\s+(?:em|no|de)\s+(?:imobilizado|capital|ativo).*)$",
        "capital_expenditure",
        30,
    ),
    (
        "label",
        r"(?i)^deprecia[çc][ãa]o(?:\s*[,/e]?\s*(?:e\s+)?amortiza[çc][ãa]o)?(?:\s*[,/]?\s*(?:e\s+)?exaust[ãa]o)?(?:\s+do\s+.*)?$|^deprecia[çc][õo]es\b.*$",
        "depreciation",
        20,
    ),
    ("label", r"(?i)^ativos?\s+n[ãa]o\s+circulantes?.*$", "long_lived_assets", 10),
    (
        "member",
        r"(?i)^(?:(?:mercado\s+)?(?:brasil|brasileiro|exterior|interno|externo|dom[ée]stico|internacional)|no\s+(?:brasil|exterior|pa[íi]s))$",
        "geography",
        30,
    ),
    (
        "member",
        r"(?i)^(?:(?:outros|demais)\s+pa[íi]ses|am[ée]rica(?:s|\s+(?:do\s+(?:norte|sul)|latina|central))?.*|europa.*|[áa]sia.*|[áa]frica.*|oceania.*|oriente\s+m[ée]dio.*|norte|nordeste|sul|sudeste|centro-?\s?oeste)$",
        "geography",
        20,
    ),
    (
        "member",
        r"(?i)^(?:argentina|chile|m[ée]xico|col[ôo]mbia|peru|uruguai|paraguai|bol[íi]via|equador|venezuela|estados\s+unidos.*|eua|canad[áa]|china|jap[ãa]o|coreia.*|[íi]ndia|alemanha|fran[çc]a|it[áa]lia|espanha|portugal|holanda|pa[íi]ses\s+baixos|reino\s+unido|su[íi][çc]a|[áa]ustria|turquia|singapura|[áa]frica\s+do\s+sul|angola|panam[áa]|s[ãa]o\s+paulo|rio\s+de\s+janeiro|minas\s+gerais|paran[áa]|santa\s+catarina|rio\s+grande\s+do\s+sul|bahia|pernambuco|cear[áa])$",
        "geography",
        10,
    ),
)

AXES = (
    ("business", "cvm:segments"),
    ("geography", "cvm:geography"),
    ("product", "cvm:products"),
)


def vocabulary() -> hkex.Vocabulary:
    ordered = sorted(RULES, key=lambda row: (row[0], -row[3], row[1]))
    found = hkex.build_vocabulary([(rule, p, role) for rule, p, role, _ in ordered], AXES)
    assert found is not None
    return found
