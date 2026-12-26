"""MOPS's `market.segment_note_rule` rows (Taiwan's segment note) as muffin-deployment seeds them.

KEEP IN STEP WITH THE MIGRATION that seeds them (muffin-deployment,
`…_taiwan_s_segment_note_is_read_by_rule.sql`): the lane reads the table, and these tests read this
copy. Each row is (rule, pattern, role, priority); within a rule the highest priority is tried
first, and a label takes the first pattern it matches. Labels are matched NFKC-normalised.
"""

from muffin_ingest.facets import segment_note as sn

RULES: tuple[tuple[str, str, str, int], ...] = (
    # Headings: the kind of the tables beneath. `調節` is NOT a skip: Formosa introduces its segment
    # table with 「營運部門資訊及調節如下」, and a reconciliation table names no segment heading.
    ("heading", r"重要客戶|主要客戶|減損|商譽", "skip", 60),
    # `主要產品`, `地區市場`: the sections of the revenue note (IFRS 15's 收入之細分), where a
    # one-segment company states its split.
    ("heading", r"部門(別)?(財務)?資訊|營運部門|應報導部門", "business", 30),
    ("heading", r"產品別|勞務別|主要產品|產品及勞務", "product", 20),
    ("heading", r"地區別|地理區域|地區資訊|地區財務資訊|地區市場", "geography", 10),
    # Labels: structure first, then the metrics.
    ("label", r"^其中", "subset", 130),
    ("label", r"部門間|內部收入|^內部", "skip", 120),
    # `營運部門合計` stands before SinoPac's `金控`, which is no operating segment.
    ("label", r"小計$|部門合計$", "subtotal", 115),
    ("label", r"^(合計|合併|總計|合併總計|合計數|金控合併)$", "total", 110),
    (
        "label",
        # `調整及銷除`, `調節及銷除` (Asia Vital), `調節沖銷` (Unimicron), `沖銷數`, `調整`...
        r"^(調整|調節)?(及|與)?(沖銷|銷除|調整|調節)數?$|^(調整|調節)(及|與)$",
        "adjustment",
        105,
    ),
    (
        "label",
        r"^(來自外部客戶(之)?收入|外部(客戶)?收入|對外(營業)?收入|收入|營業收入|收入總計"
        r"|部門收入|收入合計|營業收入淨額|營業收入合計)$",
        "revenue",
        100,
    ),
    (
        "label",
        r"^(應報導部門損益|應報導營運部門損益|部門損益|部門營業利益|部門營業\(損\)益|部門利益"
        r"|部門營業損益|營業利益|營業\(損\)益)",
        "operating_income",
        90,
    ),
    # A bank's or a financial holding's: net interest and all other net revenue, `淨收益(損失)`.
    (
        "label",
        r"^(合併)?(淨收益|收益淨額)(合計|淨額)?(\(損失?\))?$",
        "total_income",
        85,
    ),
    ("label", r"^折舊", "depreciation", 80),
    # Places: a geography table with not one among its members is no geography table.
    (
        "member",
        r"台灣|臺灣|中國|大陸|香港|澳門|美國|美洲|北美|南美|中南美|亞洲|亞太|歐洲|歐美|日本|韓國|"
        r"印度|越南|泰國|新加坡|馬來西亞|印尼|菲律賓|墨西哥|巴西|加拿大|德國|英國|法國|荷蘭|"
        r"愛爾蘭|澳洲|澳大利亞|紐西蘭|中東|非洲|大中華|東南亞|其他國家|其他地區|^國內$|^國外$|"
        r"內銷|外銷",
        "geography",
        10,
    ),
)


def vocabulary() -> sn.NoteVocabulary:
    ordered = sorted(RULES, key=lambda r: (r[0], -r[3], r[1]))
    return sn.NoteVocabulary(
        headings=tuple(sn.Heading(p, role) for rule, p, role, _ in ordered if rule == "heading"),
        labels=tuple(sn.Label(p, role) for rule, p, role, _ in ordered if rule == "label"),
        members=tuple(sn.Heading(p, role) for rule, p, role, _ in ordered if rule == "member"),
    )
