# ruff: noqa: RUF001
"""ESEF's `market.segment_note_rule` rows as muffin-deployment seeds them (Phase 6c step 7).

KEEP IN STEP WITH THE MIGRATION that seeds them (muffin-deployment,
`…_europe_s_segment_notes_are_read_by_rule.sql`): the lane reads the table, and these tests read
this copy. Each row is (rule, pattern, role, priority); within a rule the highest priority is
tried first, and a label takes the first pattern it matches. Labels are matched NFKC-normalised,
with their single spaces kept (`spaced`).

THE LANGUAGES ARE THE REPORTS'. An ESEF note is in its filer's language: French, Spanish,
Swedish, Italian, Danish, Dutch, English, German, Portuguese, Greek, Hungarian, Icelandic. The
first patterns came from tables read in the gate over the nine captured reports (2026-11-28).
"""

from muffin_ingest.facets import esef
from tests.unit.esef_countries import COUNTRY_NAMES, MORE_PLACES


def _any(flags: str, *alternatives: str) -> str:
    """A pattern written one alternative per line: `flags` then `a|b|c`."""
    return flags + "|".join(alternatives)


def _unless_elimination(flags: str, *alternatives: str) -> str:
    """`_any`, but never for a label naming an elimination: `Inter-segment eliminations` is an
    elimination column to keep as a figure, not an intersegment revenue row to skip. Anchored at
    the start, so a later alternative (`intra-groupe`) cannot match past `Éliminations`."""
    return flags + "^(?!.*\\b[ée]limin).*?(?:" + "|".join(alternatives) + ")"


def _group(before: str, after: str, *alternatives: str) -> str:
    """One alternative that is itself a group: `before(a|b|c)after`."""
    return f"{before}({'|'.join(alternatives)}){after}"


RULES: tuple[tuple[str, str, str, int], ...] = (
    ("block", "^DisclosureOfEntitysReportableSegmentsExplanatory$", "consolidated", 100),
    ("block", "^DisclosureOfOperatingSegmentsExplanatory$", "consolidated", 90),
    # The revenue note, read only where the segment note states no split (H&M, Moncler).
    ("block", "^DisclosureOfDisaggregationOfRevenueFromContractsWithCustomers", "revenue", 80),
    ("block", "^DisclosureOfRevenueFromContractsWithCustomers", "revenue", 70),
    ("block", "^DisclosureOfRevenueExplanatory$", "revenue", 60),
    (
        "heading",
        _any(
            "(?i)",
            _group(
                "",
                "",
                "principaux",
                "grands",
                "importants",
                "major",
                "main",
                "significant",
                "largest",
                "key",
                "principales",
                "importantes",
                "större",
                "stora",
                "viktiga",
                "principali)\\s+(clients?",
                "customers?",
                "clientes",
                "kunder",
                "clienti",
            ),
            "clients? (principaux|importants)",
            "single (external )?customer",
            "un seul client",
            "un único cliente",
            "réconciliation",
            "rapprochement",
            "reconcil",
            "conciliaci",
            "avstämning",
            "riconciliaz",
        ),
        "skip",
        60,
    ),
    (
        "heading",
        _any(
            "(?i)",
            "géograph",
            "geograph",
            "geográf",
            "geografi",
            "par zone",
            "par région",
            "by region",
            "area geogr",
            "áreas? geogr",
            "områden",
            "per area",
        ),
        "geography",
        40,
    ),
    (
        "heading",
        _any(
            "(?i)",
            "par métiers?\\b",
            "par produits?",
            "par catégories? de produits?",
            "by product",
            "by category",
            "product (line|categor)",
            "por productos?",
            "per prodotto",
            "per categoria",
        ),
        "product",
        35,
    ),
    (
        "heading",
        "(?i)(per|efter|fördelat på|fordelt på) produkt(grupp|kategori)|tuoteryhmittäin",
        "product",
        35,
    ),
    (
        "heading",
        _any(
            "(?i)",
            "sectori",
            "secteur",
            "segment",
            "division",
            "activit",
            "negocio",
            "settor",
            "business line",
        ),
        "business",
        30,
    ),
    ("concept", "^(Revenue|RevenueFromContractsWithCustomers)$", "revenue", 100),
    # A bank's total income (muffin-deployment 20261220190000): eleven languages' labels, the
    # banks' extensions, and RevenueAndOperatingIncome in a bank's report only.
    (
        "label",
        "(?i)^(margen bruto|produit net bancaire|summa intäkter|summa rörelseintäkter|total income"
        "|total operating income|net banking income|margine di intermediazione|gross income"
        "|net operating income|totale proventi operativi|proventi operativi netti"
        "|totale ricavi netti|samlede indtægter|indtægter i alt|totale inntekter|sum inntekter"
        "|sum driftsinntekter|tuotot yhteensä|totale baten|totaal baten"
        "|totale bedrijfsopbrengsten)$",
        "total_income",
        97,
    ),
    ("concept", "^(NetBankingIncome|GrossIncome|MargineDiIntermediazione)$", "total_income", 99),
    ("concept", "^RevenueAndOperatingIncome$", "revenue", 98),
    ("bank_concept", "^RevenueAndOperatingIncome$", "total_income", 99),
    ("bank_signal", "^(InterestRevenueExpense|FeeAndCommissionIncomeExpense)$", "total_income", 99),
    (
        "label",
        _unless_elimination(
            "(?i)",
            _group(
                "^",
                "",
                "ventes",
                "chiffre d.affaires",
                "revenus?",
                "ingresos",
                "ventas",
                "intäkter",
                "ricavi",
                "omsætning",
                "omsättning) (internes?",
                "intra",
                "inter",
                "interna",
                "interni",
                "intersegment",
                "entre",
            ),
            "^(internal|intersegment|inter-segment|interne|interna|interni|interna intäkter) ",
            "intragroupe",
            "intra-groupe",
            "entre segments",
            "entre secteurs",
            "mellan segment",
            "(transactions with|from) other segments",
            "inter-?segment (revenue|sales)",
        ),
        "skip",
        120,
    ),
    (
        "label",
        _any(
            "(?i)",
            "^[\u2013-]?\\s*(dont|of which|varav|de los cuales|de las cuales|di cui|heraf"
            "|hiervan)\\b",
        ),
        "subset",
        125,
    ),
    (
        "label",
        _any(
            "(?i)",
            "^total (des |de los )?(divisions|secteurs|segments|segmentos|activités)",
            "^total (reporting|reportable|operating) segments?",
            "^sous-?total",
            "^sub ?total",
            "^summa segment",
            "^segmentit yhteensä",
            "^koncernen segment",
            "^justerad total",
            "^(operating )?segments? totals?$",
        ),
        "subtotal",
        115,
    ),
    (
        "label",
        _any(
            "(?i)",
            _group(
                "^",
                "$",
                "total",
                "totaux",
                "totales",
                "total general",
                "total groupe",
                "total du groupe",
                "groupe",
                "gruppen",
                "koncernen",
                "total grupo",
                "totale",
                "totale gruppo",
                "gruppo",
                "consolidated",
                "group",
                "total group",
                "konsolideret",
                "koncern",
                "summa",
                "total consolidado",
                "consolidado",
                "koncernen totalt",
                "yhteensä",
                "(.+ )?group,? total",
            ),
        ),
        "total",
        110,
    ),
    (
        "label",
        _any(
            "(?i)",
            "^(éliminations?|elimineringar|eliminaciones|eliminazioni|eliminations?|eliminering)\\b",
            _group(
                "^",
                "$",
                "ajustes y eliminaciones",
                "consolidation adjustments",
                "inter-?seg ?mentos",
                "intersegment(o|os)?",
                "coûts des fonctions centrales.*",
                "gruppgemensamma funktioner",
                "other,? (eliminations?|adjustments?).*",
                "operaci[oó]n(es)? discontinuadas?",
                "discontinued operations?",
                "activités abandonnées",
            ),
        ),
        "adjustment",
        105,
    ),
    (
        # NORDIC GROUP ITEMS, RECONCILIATIONS AND ANY ELIMINATION, measured over every held ESEF
        # report on 2026-12-12: read as segments, they put `Koncern- justeringar`, AQ Group's
        # elimination column and Skanska's accounting-principle difference inside the split. A label
        # is judged on its rejoined form too (`Elimine- ringar`, `segment_note._rejoined`).
        "label",
        _any(
            "(?i)",
            "\\b[ée]limin",
            "^(koncern|konsern|konserni)[\\s/\u2013-]*(gemensam|gemen|justering|funktion|poster"
            "|kost|intern|eliminering|övrig|hallinto|toimin)",
            "\\bkoncern[\\s-]*gemen",
            "\\bkoncernposter\\b",
            "justering",
            "avstämning",
            "jämförelse[\\s-]*störande",
            "^(unallocated|non-?allocated|ofördelade?|ej fördelade|corporate[ &/]+unallocated"
            "|others? \\(unallocated\\))",
            "^skillnad(er)? (i )?redovisningsprincip",
            "^omklassificering\\b",
            "^omräkning\\b",
        ),
        "adjustment",
        104,
    ),
    (
        "label",
        _any(
            "(?i)",
            _group(
                "^",
                "$",
                "chiffre d.affaires",
                "ventes",
                "ventes nettes",
                "revenue",
                "revenues",
                "net sales",
                "total net sales",
                "sales",
                "total revenue",
                "total revenues",
                "net revenue",
                "ingresos",
                "importe neto de la cifra de negocios",
                "cifra de negocios",
                "ventas",
                "ventas a terceros",
                "ingresos ordinarios",
                "intäkter",
                "intäkter från externa kunder",
                "nettoomsättning",
                "omsättning",
                "ricavi",
                "totale ricavi",
                "omsætning",
                "nettoomsætning",
                "revenue from external customers",
                "external revenue",
                "external sales",
                "ventes externes",
                "ventes hors groupe",
                "chiffre d.affaires (externe|hors groupe)",
                "revenue and other income from third parties",
            ),
        ),
        "revenue",
        100,
    ),
    (
        "label",
        _any(
            "(?i)",
            _group(
                "^",
                "$",
                "résultat d.exploitation",
                "résultat opérationnel",
                "operating (income|profit|result)",
                "resultado de explotación",
                "resultado operativo",
                "rörelseresultat",
                "risultato operativo",
                "ebit",
                "resultat af primær drift",
            ),
        ),
        "operating_income",
        90,
    ),
    (
        "member",
        _any(
            "(?i)",
            _group(
                "^",
                "\\b",
                "europe",
                "europa",
                "amérique",
                "america",
                "americas",
                "amériques",
                "américa",
                "nordamerika",
                "asie",
                "asia",
                "asien",
                "afrique",
                "africa",
                "afrika",
                "moyen.orient",
                "middle east",
                "oceania",
                "océanie",
                "norden",
                "nordic",
                "nordics",
                "emea",
                "apac",
                "latam",
            ),
        ),
        "geography",
        100,
    ),
    (
        "member",
        _any(
            "(?i)",
            _group(
                "^",
                "\\b",
                "france",
                "españa",
                "spain",
                "espagne",
                "italia",
                "italy",
                "sverige",
                "sweden",
                "united states",
                "etats.unis",
                "états.unis",
                "estados unidos",
                "usa",
                "u\\.s\\.",
                "chine",
                "china",
                "kina",
                "japon",
                "japan",
                "reino unido",
                "united kingdom",
                "royaume.uni",
                "brasil",
                "brazil",
                "brésil",
                "méxico",
                "mexico",
                "deutschland",
                "germany",
                "allemagne",
                "alemania",
                "danmark",
                "denmark",
                "norge",
                "norway",
                "finland",
                "suomi",
                "nederland",
                "netherlands",
                "pays.bas",
                "países bajos",
                "portugal",
                "india",
                "inde",
            ),
        ),
        "geography",
        100,
    ),
    (
        "member",
        _any(
            "(?i)",
            "rest of (the )?world",
            "reste du monde",
            "resto del mundo",
            "övriga världen",
            "resto del mondo",
            "autres pays",
            "other countries",
            _group(
                "^",
                "",
                "rest",
                "reste",
                "resto",
                "övriga",
                "resten)\\s+(of\\s+",
                "de\\s+",
                "du\\s+",
                "del\\s+",
                "av\\s+)?(the\\s+)?(europe",
                "europa",
                "asia",
                "asie",
                "world",
                "monde",
                "mundo",
                "america",
                "amérique",
                "américa",
                "norden",
                "countries",
            ),
        ),
        "geography",
        100,
    ),
    (
        "member",
        _any(
            "(?i)",
            _group(
                "^",
                "\\b",
                "iberia",
                "argentina",
                "argentine",
                "chile",
                "chili",
                "colombia",
                "colombie",
                "peru",
                "pérou",
                "canada",
                "korea",
                "south korea",
                "corée",
                "singapore",
                "singapour",
                "taiwan",
                "taïwan",
                "hong kong",
                "australia",
                "australie",
                "switzerland",
                "suisse",
                "belgium",
                "belgique",
                "poland",
                "pologne",
                "turkey",
                "turquie",
                "russia",
                "russie",
                "central america",
                "north america",
                "south america",
                "latin america",
                "amérique (du nord|du sud|latine)",
                "asie.pacifique",
                "asia.pacific",
                "western europe",
                "europe de l.ouest",
                "eastern europe",
                "europe de l.est",
            ),
        ),
        "geography",
        100,
    ),
    # Read in the gate of 2026-11-28 over every held report: DCC's `Ireland, UK, Southern
    # Europe`, a Swedish filer's `Amerika2`.
    ("member", "(?i)^(uk|ireland|southern europe|amerika)\\b", "geography", 100),
    # A name alone: `Georgia` or `Jordan` within a longer one is no country.
    *(("revenue_member", f"(?i)^({names})$", "geography", 100) for names in COUNTRY_NAMES),
    # Regions the segment note's rules lack: Volvo Cars' `US`, Truecaller's `Mellanöstern och
    # Afrika`, Mondadori's `Paesi UE`, JDE Peet's `LARMEA`, Akzo Nobel's `The Netherlands`.
    (
        "revenue_member",
        "(?i)^((the|rest( of| van)?|other|north|south|east|west|övriga|resten av|øvrige|muut?"
        "|altri|de) )*(us|u\\.s\\.|netherlands|mellanöstern|larmea|latam|dach|benelux|nordics?"
        "|emea|asia|nord america|sud america|(pohjois|etelä|manner|länsi|itä)-\\w+|maat|maailma"
        "|paesi|mercato nazionale|verden|wereld|europa)(?!\\w)",  # Postgres has no \\b
        "geography",
        90,
    ),
    # ── Austria, Greece, Portugal, Hungary, Luxembourg, Ireland, Iceland (2026-12-29) ─────────────
    # From the wordings of some two hundred reports of those countries, fetched that day.
    # German
    (
        "label",
        "(?i)^davon\\b",
        "subset",
        124,
    ),
    (
        "label",
        "(?i)^(innenums[aä]tz|innenerlös|ums[aä]tz(e|erlöse)? mit anderen segmenten|"
        "konzerninterne ums)",
        "skip",
        119,
    ),
    (
        "label",
        "(?i)^(summe|gesamt) (der )?(berichts|geschäfts)?segmente|^zwischensumme\\b",
        "subtotal",
        114,
    ),
    (
        "label",
        "(?i)^((.+ )?gesamt|summe|konzern|summe konzern|gesamtkonzern|\\S+ konzern|gruppe)$",
        "total",
        109,
    ),
    (
        "label",
        "(?i)^(über-?leitung|konsoli-?dierung|eliminierung)",
        "adjustment",
        103,
    ),
    (
        "label",
        "(?i)^(umsatz|umsätze|umsatzerlöse|außenums[aä]tz(e|erlöse)?|segmentumsätze|"
        "gesamtumsatz|(umsätze|umsatzerlöse) mit (dritten|externen kund\\S*)|(externe|"
        "summe der) umsatzerlöse)( \\d(, ?\\d)*)?$",
        "revenue",
        99,
    ),
    (
        "label",
        "(?i)^(betriebserträge|operative erträge)( \\d(, ?\\d)*)?$",
        "total_income",
        96,
    ),
    (
        "label",
        "(?i)^(betriebsergebnis|operatives ergebnis|"
        "ergebnis der betrieblichen (geschäfts)?tätigkeit)( \\d(, ?\\d)*)?$",
        "operating_income",
        89,
    ),
    (
        "heading",
        "(?i)überleitungsrechnung|(wichtige|wesentliche|große) kunden|großkunden",
        "skip",
        59,
    ),
    # Portuguese
    (
        "label",
        "(?i)^(vendas|receitas|réditos?|rendimentos) (inter|intra)-?\\s?(segment|grupo)|"
        "^inter-segmentos$|^(vendas|receitas) (a )?outros segmentos",
        "skip",
        118,
    ),
    (
        "label",
        "(?i)^(vendas|vendas e (prestaç(ão|ões) de )?serviços( prestados)?|"
        "volume de negócios|(vendas (a )?)?clientes (externos|exterior(es)?)|réditos?|"
        "receitas)$",
        "revenue",
        98,
    ),
    (
        "label",
        "(?i)^produto bancário$",
        "total_income",
        95,
    ),
    (
        "label",
        "(?i)^resultados? operaciona(l|is)$",
        "operating_income",
        88,
    ),
    (
        "label",
        "(?i)^(grupo|consolidado)$",
        "total",
        108,
    ),
    (
        "label",
        "(?i)^(ajustament|anulaç)",
        "adjustment",
        100,
    ),
    (
        "label",
        "(?i)^d[oae]s? (quais|qual)\\b",
        "subset",
        123,
    ),
    # English, Galp's
    (
        "label",
        "(?i)^sales and services rendered$",
        "revenue",
        95,
    ),
    # Greek
    (
        "heading",
        "(?i)τομ(ε(ίς|ακή|ων)|έ(ας|α|ων|ις))|δραστηριότητ",
        "business",
        29,
    ),
    (
        "heading",
        "(?i)γεωγραφικ",
        "geography",
        39,
    ),
    (
        "label",
        "(?i)^(διατομεακ|ενδοομιλικ|(πωλήσεις|έσοδα) (μεταξύ|από άλλους) τομέ?)",
        "skip",
        117,
    ),
    (
        "label",
        "(?i)^([οό]μιλος( σ[υύ]νολο)?|σ[υύ]νολο( ομίλου)?|ενοποιημέν[αο])$",
        "total",
        107,
    ),
    (
        "label",
        "(?i)^(απαλοιφ[έε]ς|προσαρμογ[έε]ς|εγγραφ[έε]ς ενοποίησης)",
        "adjustment",
        102,
    ),
    (
        "label",
        "(?i)^((συνολικ[έε]ς |σ[υύ]νολο )?πωλ[ήη]σε(ις|ων)|κύκλος εργασιών|(πωλήσεις σε|"
        "έσοδα από) τρίτους|έσοδα από πελάτες)$",
        "revenue",
        97,
    ),
    (
        "label",
        "(?i)^((συνολικά )?καθαρά (λειτουργικά )?έσοδα|συνολικά έσοδα|σύνολο (καθαρών )?εσόδων)$",
        "total_income",
        94,
    ),
    # Hungarian
    (
        "heading",
        "(?i)szegmens|üzletág",
        "business",
        28,
    ),
    (
        "heading",
        "(?i)földrajzi|országonként",
        "geography",
        38,
    ),
    (
        "label",
        "(?i)^(értékesítés szegmensek|szegmensek közötti (értékesítés|árbevétel)|"
        "csoporton belüli|belső árbevétel)",
        "skip",
        116,
    ),
    (
        "label",
        "(?i)^(összesen|(csoport )?(mind)?összesen|csoport|konszolidált)$",
        "total",
        106,
    ),
    (
        "label",
        "(?i)^(kiszűrések|szegmensek közötti (átadás|kiszűrés)|konszolidációs)",
        "adjustment",
        101,
    ),
    (
        "label",
        "(?i)^(összes árbevétel|(nettó |külső )?árbevétel|"
        "értékesítés nettó árbevétele( összesen)?|értékesítés csoporton kívüli\\b.*)$",
        "revenue",
        96,
    ),
    (
        "label",
        "(?i)^((üzleti|üzemi) tevékenység (nyeresége|eredménye)\\b.*|működési eredmény|"
        "üzemi eredmény)$",
        "operating_income",
        87,
    ),
    # Icelandic
    (
        "heading",
        "(?i)starfsþ[áæ]tt",
        "business",
        27,
    ),
    (
        "heading",
        "(?i)landsvæð|landfræðileg|markaðssvæð",
        "geography",
        37,
    ),
    (
        "label",
        "(?i)^(innbyrðis|millistarfsþátta|(sala|tekjur) milli)",
        "skip",
        115,
    ),
    (
        "label",
        "(?i)^(samtals|alls|samstæða( samtals)?)$",
        "total",
        105,
    ),
    (
        "label",
        "(?i)^(jöfnunarfærsl|milliviðskipti|eyðing)",
        "adjustment",
        99,
    ),
    (
        "label",
        "(?i)^(rekstrartekjur( og aðrar tekjur)?|seldar vörur( og þjónusta)?|"
        "tekjur( frá (ytri )?viðskiptavinum)?|leigutekjur|tekjur af vátryggingasamningum)$",
        "revenue",
        94,
    ),
    (
        "label",
        "(?i)^rekstrarhagnaður$",
        "operating_income",
        86,
    ),
    # Finnish: Harvia's `Liikevaihto maantieteellisesti`, Wärtsilä's countries.
    (
        "heading",
        "(?i)maantieteelli|(?<!liiketoiminta-)(?<!liiketoiminta)(?<!liikenne)alueittain|maittain",
        "geography",
        26,
    ),
    # Valmet's lines of business follow a sentence on its regions.
    ("heading", "(?i)liiketoimintalinjoittain|tuotelinjoittain|tuotteittain", "product", 25),
    ("heading", "(?i)liiketoiminta-?alueittain|liiketoiminnoittain", "business", 24),
    (
        "member",
        "(?i)^(muut? )?(suomi|eurooppa|euroopan|aasia|amerikka|afrikka|pohjoismaat|"
        "itämeren alue|pohjois-amerikka|etelä-amerikka|ruotsi|norja|tanska|saksa|puola|kiina|"
        "japani|yhdysvallat|viro|venäjä|ranska|maat)\\b",
        "geography",
        90,
    ),
    # Neste, in English: `Nordic countries`, `Baltic rim`, `European countries`.
    (
        "member",
        "(?i)^(other )?(nordic|baltic|european|asian|african|american) (countries|rim|region)\\b",
        "geography",
        89,
    ),
    # A German or Austrian company's home market and the rest.
    ("member", "(?i)^(inland|ausland)$", "geography", 88),
    ("member", "(?i)^skandinavia\\b", "geography", 86),  # YIT
    # Thule's `Region Europe & RoW` and `Region Americas`.
    (
        "member",
        "(?i)^region(en)? (europ|nord|syd|ameri|rest|asi|väst|öst|cent|mid|mitt|"
        "south|north|east|west)",
        "geography",
        87,
    ),
    *(("revenue_member", names, "geography", rank) for rank, names in MORE_PLACES),
    # Regions as the reports print them, in every language: AAK's `Nord- och Sydamerika`.
    (
        "revenue_member",
        "(?i)^((the|les|(all )?other( individually immaterial)?|rest of( the)?|övriga|øvrige|"
        "andra|autres?|reste de l.|resto( de| del)?|otros|altri|muut?|north(ern)?( and)?|"
        "south(ern)?( and)?|east(ern)?( and)?|west(ern)?( and)?|central( and| &)?|"
        "continental|mainland|kontinental) ?)*(europe(an( union)? countries)?|european union|"
        "eu( countries)?|americas?|australasia|africa|pacific region|"
        "nord-? ?(och syd)?amerika|sydamerika|syd- & centralamerika|latinamerika|"
        "central- och sydamerika|nord- och sydamerika|sør-amerika|nord-amerika|oceanien|"
        "skandinavien|scandinavia|baltikum|the baltics|baltic states|länder( inom eu|"
        " utanför eu| inom europa| utanför europa)?|marknader|europeiska länder|"
        "(?<=øvrige )land|sudam[ée]rica|norteam[ée]rica|ibero-?am[ée]rica|europe|"
        "uni[óo]n europea|pa[íi]ses( ocde)?|áfrica|asie|oriente medio|medio oriente|americhe|"
        "europa u\\.?e\\.?|union européenne|amériques?|afrique|pays nordiques|méditerranée|"
        "étranger|moyen-? ?orient( et afrique)?|république tchèque|czech republic|"
        "republic of ireland|united states( of america)?|southeast asia|"
        "middle east( and africa| & africa)?|eu maat|eurooppa|amerikat|pays (matures|"
        "émergents)|amerikas|(asien|australien)/ ?pazifik|nouvelles économies|(mature|"
        "emerging|developed) (markets|countries|economies)) ?[*†]?$",
        "geography",
        86,
    ),
)
AXES = (
    ("business", "esef:segments"),
    ("product", "esef:products"),
    ("geography", "esef:geography"),
)
PARSER_VERSION = 5


def vocabulary() -> esef.Vocabulary:
    ordered = sorted(RULES, key=lambda r: (r[0], -r[3], r[1]))
    return esef.build_vocabulary([(r, p, k) for r, p, k, _ in ordered], AXES, PARSER_VERSION)
