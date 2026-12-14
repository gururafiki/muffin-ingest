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
    ("heading", r"部門資訊|營運部門|應報導部門", "business", 30),
    ("heading", r"產品別|產品及勞務別|勞務別", "product", 20),
    ("heading", r"地區別|地理區域", "geography", 10),
    # Labels: structure first, then the metrics.
    ("label", r"^其中", "subset", 130),
    ("label", r"部門間|內部收入|^內部", "skip", 120),
    ("label", r"小計$", "subtotal", 115),
    ("label", r"^(合計|合併|總計|合併總計|合計數)$", "total", 110),
    (
        "label",
        r"^(調整及銷除|調整及沖銷|調整與沖銷|調節及沖銷|沖銷數|沖銷|銷除|調整|調整數)$",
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
    ("label", r"^折舊", "depreciation", 80),
    # Places: a geography table with not one among its members is no geography table.
    (
        "member",
        r"台灣|臺灣|中國|大陸|香港|澳門|美國|美洲|北美|南美|中南美|亞洲|亞太|歐洲|歐美|日本|韓國|"
        r"印度|越南|泰國|新加坡|馬來西亞|印尼|菲律賓|墨西哥|巴西|加拿大|德國|英國|法國|荷蘭|"
        r"愛爾蘭|澳洲|紐西蘭|中東|非洲|其他國家|其他地區|^國內$|^國外$|內銷|外銷",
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
