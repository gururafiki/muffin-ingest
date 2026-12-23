"""EDINET's `market.segment_note_rule` rows as muffin-deployment seeds them, for the tests.

KEEP IN STEP WITH THE MIGRATION that seeds them (muffin-deployment,
`…_japan_s_segment_notes_are_read_by_rule.sql`): the lane reads the table, and these tests read
this copy. Each row is (rule, pattern, role, priority); within a rule the highest priority is tried
first, and a label takes the first pattern it matches.
"""

from muffin_ingest.facets import edinet

RULES: tuple[tuple[str, str, str, int], ...] = (
    # The note's block: consolidated where the company has subsidiaries, its own otherwise.
    (
        "block",
        r"^NotesSegmentInformation(Etc)?ConsolidatedFinancialStatements(IFRS|USGAAP)?TextBlock$",
        "consolidated",
        20,
    ),
    (
        "block",
        r"^NotesSegmentInformation(Etc)?FinancialStatementsTextBlock$",
        "nonconsolidated",
        10,
    ),
    # Headings: the kind of the tables beneath. Within one heading line a `skip` wins.
    ("heading", r"主要な顧客", "skip", 60),
    ("heading", r"差異|差額", "skip", 60),
    ("heading", r"減損損失|のれん", "skip", 60),
    # An IFRS filer names its segments its own way: Honda and SUBARU 「事業の種類別セグメント
    # 情報」, Kubota 「事業別」; Honda and Daicel write 「製品およびサービス」 in hiragana. Each
    # alternative is one at least one held report reads differently without (2026-11-29).
    ("heading", r"報告セグメント|事業の種類別|事業別", "business", 30),
    # A US GAAP filer's segment note (2026-12-23): オムロン heads its segment table 「【オペレー
    # ティング・セグメント情報】」, 富士フイルム 「(1) 事業セグメント」, and キヤノン introduces
    # them with 「…におけるセグメント情報は以下のとおりであります。」, its regions with 「…における
    # 地域別セグメント情報は以下の…」.
    # 事業セグメント only as a whole heading: Nissan's 「(3) 自動車事業セグメントと販売金融事業
    # セグメントを区分した要約連結キャッシュ・フロー計算書」 names no segment table, and its kind
    # carried onto the regional table after it (2026-12-23 gate). 富士フイルム heads its reports
    # to FY2022 「(1) オペレーティングセグメント」, with no middle dot.
    (
        "heading",
        r"(?<![ぁ-んァ-ヶー一-龥])事業セグメント(情報)?$|オペレーティング・?セグメント",
        "business",
        30,
    ),
    ("heading", r"(?<!地域別)(?<!地域)セグメント情報は以下", "business", 30),
    ("heading", r"製品(及び|および)サービス", "product", 20),
    # Nidec heads its products 「・製品別売上高情報」, and a bank its services 「1.サービスごとの
    # 情報」 (ゆうちょ銀行, 秋田銀行).
    ("heading", r"製品別|サービスごと|サービス別", "product", 20),
    ("heading", r"地域", "geography", 10),
    # Labels: structure first, then the metrics, capital expenditure before long-lived assets.
    ("label", r"^うち", "subset", 130),
    # 「北米のうち、米国」 is part of 北米, never a region beside it (E01739, whose FY2025 split
    # counted both and reconciled within the 0.5% tolerance). A label naming a metric is a line.
    ("label", r"^(?!.*(売上|収益|利益|損益|資産|負債|費)).+のうち", "subset", 130),
    (
        "label",
        r"顧客との契約から生じる収益|^その他の収益|一時点で移転|一定の期間にわたり移転",
        "skip",
        125,
    ),
    ("label", r"セグメント間", "skip", 120),
    # A share of the total is no member: Nagase heads a column 「構成比率(%)」.
    ("label", r"構成比", "skip", 119),
    ("label", r"小計", "subtotal", 115),
    # Kokusai Electric sets 「海外計」 between its overseas regions and 「合計」.
    # 「海外合計」 is not one: E02322 splits its revenue into 日本 and 海外合計 alone (the
    # 2026-12-23 gate).
    ("label", r"^海外(計|小計)$", "subtotal", 115),
    (
        "label",
        r"^\(?(連結|連結合計|連結計|合計|合計額|総計|計)\)?$|計上額$|^(報告)?セグメント(合)?計$",
        "total",
        110,
    ),
    # Nidec closes its tables with 「連結売上高」, and IIJ heads its total column 「連結損益計算書」
    # with no 計上額.
    (
        "label",
        r"^連結(売上高|売上収益|営業収益|経常収益)(合計)?$|^連結(損益計算書|財務諸表)$",
        "total",
        110,
    ),
    ("label", r"消去|調整|全社", "adjustment", 105),
    (
        "label",
        r"外部顧客(への|に対する)(売上高|営業収益|売上収益)|^(売上高|営業収益|売上収益|外部収益)$",
        "revenue",
        100,
    ),
    # キヤノン labels its external sales 「外部顧客向け」: a line labelled as revenue may add up to
    # revenue less its adjustment column, and only such a line.
    ("label", r"^外部顧客向け(売上高|売上収益|営業収益)?$", "revenue", 100),
    # A bank's business lines are its gross operating profit, a total income (the user's decision
    # of 2026-11-27), never revenue; any other gross profit stays skipped.
    ("label", r"^(業務粗利益|連結粗利益|実質業務粗利益)$", "total_income", 96),
    ("label", r"粗利益", "skip", 95),
    (
        "label",
        r"^(セグメント利益|営業利益|セグメント利益又は損失|営業損益)",
        "operating_income",
        90,
    ),
    ("label", r"^(セグメント資産|資産合計)$", "total_assets", 85),
    ("label", r"減価償却費", "depreciation", 80),
    (
        "label",
        r"有形固定資産((及び|および)無形固定資産)?の増加額|^資本的支出$",
        "capital_expenditure",
        75,
    ),
    ("label", r"有形固定資産|非流動資産", "long_lived_assets", 70),
    # Places: a geography table with not one among its members is no geography table (version 4).
    # The list is broad, not complete; one known place is enough.
    ("member", r"^(日本|国内|海外|本邦|外国)$|^その他(の)?(地域|海外|国)", "geography", 20),
    # Regions a Japanese filer names in English or katakana (migration 20261213160000).
    ("member", r"EMEA|APAC|アセアン|ASEAN", "geography", 10),
    (
        "member",
        r"米国|アメリカ|北米|南米|中南米|北中米|中米|米州|米大陸|欧州|ヨーロッパ|欧米|アジア|中国|"
        r"オセアニア|豪州|オーストラリア|中東|中近東|アフリカ|ロシア|インド|韓国|台湾|香港|タイ|"
        r"ベトナム|インドネシア|シンガポール|マレーシア|フィリピン|ブラジル|メキシコ|カナダ|ドイツ|"
        r"英国|イギリス|フランス|イタリア|スペイン|オランダ|スイス|北欧|西欧|東欧",
        "geography",
        10,
    ),
    # A line with no label of its own earns a metric from the concept its members sum to.
    (
        "concept",
        r"^(?!.*(Gain|Loss|Proceeds|Cost|Receivable|Payable|Expense|Allowance|Tax|Deferred|Unearned))"
        r".*(NetSales|Revenue)",
        "revenue",
        10,
    ),
    # A bank's revenue is its 経常収益, `OrdinaryIncomeBNK`: ゆうちょ銀行 tags nothing else its
    # services add up to. As a concept it names a line only when the members sum to it; a
    # label (外部顧客に対する経常収益) would also name 武蔵野銀行's line, which adds up to its
    # segment total and not to that figure. `OrdinaryIncome` alone is an industrial's ordinary
    # PROFIT.
    ("concept", r"^OrdinaryIncomeBNK$", "revenue", 10),
)

AXES = (
    ("business", "edinet:報告セグメント"),
    ("geography", "edinet:地域"),
    ("product", "edinet:製品及びサービス"),
)


def vocabulary(parser_version: int = 1) -> edinet.Vocabulary:
    """The vocabulary built as `facets.edinet.vocabulary` builds it, from these rows."""
    ordered = sorted(RULES, key=lambda r: (r[0], -r[3], r[1]))
    return edinet.build_vocabulary(
        [(r, p, role) for r, p, role, _ in ordered], AXES, parser_version
    )
