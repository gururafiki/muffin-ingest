"""HKEXnews's `market.segment_note_rule` rows (Hong Kong's segment note), as muffin-deployment seeds
them.

KEEP IN STEP WITH THE MIGRATIONS that seed them (muffin-deployment,
`…_hong_kong_s_segment_note_is_read_by_rule.sql`, then
`…_hong_kong_s_grouped_tables_are_read.sql`): the lane reads the table, and these tests read this
copy. Each row is (rule, pattern, role, priority); within a rule the highest priority is tried
first, and a label takes the first pattern it matches.
"""

from muffin_ingest.facets import hkex

RULES: tuple[tuple[str, str, str, int], ...] = (
    (
        "concept",
        r"^Revenue$",
        "revenue",
        70,
    ),
    (
        "concept",
        r"^TotalIncome$",
        "total_income",
        60,
    ),
    (
        "concept",
        r"^SegmentResult$",
        "operating_income",
        50,
    ),
    (
        "concept",
        r"^SegmentAssets$",
        "total_assets",
        40,
    ),
    (
        "concept",
        r"^CapitalExpenditure$",
        "capital_expenditure",
        30,
    ),
    (
        "concept",
        r"^Depreciation$",
        "depreciation",
        20,
    ),
    (
        "concept",
        r"^NonCurrentAssets$",
        "long_lived_assets",
        10,
    ),
    (
        "heading",
        r"(?i)(?<=expenses\s)by nature|(?<=costs\s)by nature",
        "skip",
        50,
    ),
    (
        "heading",
        r"(?i)major customers?|timing of (?:revenue )?recognition"
        r"|performance obligations?|contract (?:liabilities|balances|assets)"
        r"|other segment information",
        "skip",
        40,
    ),
    (
        "heading",
        r"(?i)geograph|by (?:region|location|country|territory)"
        r"|location of (?:the )?(?:customers|assets|operations)|place of domicile",
        "geography",
        30,
    ),
    (
        "heading",
        r"(?i)by (?:major )?(?:product|service|categor|nature|type)|major products?"
        r"|products? (?:and|or) services?|disaggregat|categories of revenue"
        r"|service lines?|types? of (?:goods|revenue|customers?|services?|contracts?|products?)",
        "product",
        20,
    ),
    (
        "heading",
        r"(?i)segment|division|business (?:line|unit)|principal activit|(?:turnover"
        r"|revenue).{0,40}by operating activit",
        "business",
        10,
    ),
    (
        "label",
        r"(?i)^[\u2013\u2014-]?\s*(?:of which|including|representing)\b",
        "subset",
        130,
    ),
    (
        "label",
        r"(?i)^(?:\([a-z]+\)\s*)?(?:dis)?continu(?:ing|ed)(?: operations?)?$",
        "skip",
        120,
    ),
    (
        "label",
        r"(?i)\b(?:inter|intra)-?\s?(?:segment|group|company|division)\b(?!.*eliminat)"
        r"|between segments|\b(?:to|from|with|by) (?:the )?other segments\b",
        "skip",
        110,
    ),
    (
        "label",
        r"(?i)^(?:primary|main|principal|core) (?:business(?:es)?|operations?"
        r"|operating activities)$",
        "skip",
        115,
    ),
    (
        "label",
        r"(?i)^(?:total (?:reportable |operating )?segments?|(?:reportable "
        r"|operating )?segments?[\u2019' ]*(?:sub-?)?total|sub-?total)$"
        r"|^total (?:for )?(?:reportable|operating) segments?",
        "subtotal",
        100,
    ),
    (
        "label",
        r"(?i)^(?:(?:the )?(?:consolidated|group)(?: total)?|(?:grand |group "
        r"|consolidated )?totals?(?: consolidated)?)$",
        "total",
        90,
    ),
    (
        "label",
        r"(?i)eliminations?|^less\b|^(?:unallocated|un-allocated|not allocated"
        r"|corporate (?:and|&|/) unallocated|adjustments?|reconcil\w+"
        r"|reclassifications?|consolidation)\b|\bunallocated\b",
        "adjustment",
        80,
    ),
    (
        "label",
        r"(?i)^(?:(?:total|reportable|segment|external|group|consolidated|net"
        r"|gross)\s+)*(?:segment )?(?:revenues?|turnover"
        r"|sales)(?: from external (?:customers?|parties|sales)"
        r"| to external (?:customers?|parties)"
        r"|\s*[\u2013\u2014-]\s*external(?: (?:customers?|sales))?| \(?external\)?"
        r"| from (?:contracts with )?customers| from third parties| from (?:principal"
        r"|main) (?:business|operations))?(?: \(?(?:note|notes)\b.*)?$"
        r"|^external (?:customers?|revenues?|sales|turnover)$|^(?:revenues?|sales"
        r"|turnover) from external .{0,30}$|^company and subsidiaries$"
        r"|^insurance (?:service )?revenue$",
        "revenue",
        70,
    ),
    (
        "label",
        r"(?i)^(?:total (?:net )?(?:operating )?income"
        r"|net operating income(?: before .*)?|total operating income)$",
        "total_income",
        60,
    ),
    (
        "label",
        r"(?i)^(?:results?|(?:reportable |adjusted )?segment (?:results?|profits?|loss"
        r"|operating profit)(?:\s*/\s*\(?loss(?:es)?\)?|\s*\(?/?\(?loss(?:es)?\)?\)?)?"
        r"|(?:adjusted )?operating (?:profit|loss|results?)(?:\s*/?\s*\(loss(?:es)?\))?"
        r"|(?:profit|loss)(?:\s*/?\s*\(loss(?:es)?\))? from operations?"
        r"(?: before (?:changes?|fair value|revaluation)\b.*)?)$",
        "operating_income",
        50,
    ),
    (
        "label",
        r"(?i)^(?:(?:total |reportable |consolidated )*(?:segment )?assets"
        r"|total assets)$",
        "total_assets",
        40,
    ),
    (
        "label",
        r"(?i)^(?:additions? to (?:non-current (?:segment )?assets"
        r"|property, plant and equipment.*|.*non-current assets.*)"
        r"|capital (?:expenditures?|additions?)(?: incurred.*| during.*)?)$",
        "capital_expenditure",
        30,
    ),
    (
        "label",
        r"(?i)^depreciation(?: (?:and|&) amorti[sz]ation)?(?: (?:for the year|charges?"
        r"|expenses?))?$",
        "depreciation",
        20,
    ),
    (
        "label",
        r"(?i)^(?:specified )?non-current assets$",
        "long_lived_assets",
        10,
    ),
    (
        "member",
        r"(?i)^(?:the )?(?:prc|p\.r\.c\.|hong kong|macau|macao|mainland china"
        r"|chinese mainland|china|greater china|people[\u2019']s republic of china"
        r"|taiwan)\b",
        "geography",
        30,
    ),
    (
        "member",
        r"(?i)^(?:overseas|other (?:countries|regions?|locations?|areas?|asian?\b.*"
        r"|parts? of .*)|elsewhere|outside (?:the )?(?:prc|hong kong|china)|domestic"
        r"|(?:north|south|east|west|central|latin|southeast|south-?east|eastern|western"
        r"|northern|southern)\s*-?(?:east)?\s*(?:asia|america|europe|africa|china)"
        r"|asia(?: pacific)?|asia-pacific|europe|(?:the )?(?:united (?:states|kingdom)"
        r"|americas?|usa?|uk|u\.s\.a?\.?)|africa|oceania|middle east|emea|apac)\b",
        "geography",
        20,
    ),
    (
        "member",
        r"(?i)^(?:japan|(?:south |republic of )?korea|singapore|malaysia|thailand"
        r"|vietnam|indonesia|philippines|india|australia|new zealand|canada|germany"
        r"|france|italy|spain|netherlands|switzerland|sweden|norway|denmark|finland"
        r"|poland|russia|turkey|brazil|mexico|argentina|chile|peru|south africa|nigeria"
        r"|egypt|israel|saudi arabia|u\.?a\.?e\.?|cambodia|myanmar|laos|pakistan"
        r"|bangladesh|sri lanka|kazakhstan|mongolia|ireland|belgium|austria|portugal"
        r"|greece|czech\w*|hungary|romania|ukraine)\b",
        "geography",
        10,
    ),
)

AXES = (
    ("business", "hkex:segments"),
    ("product", "hkex:products"),
    ("geography", "hkex:geography"),
)


def vocabulary() -> hkex.Vocabulary:
    """What `hkex.note_vocabulary` builds from the table, in the order its query gives."""
    ordered = sorted(RULES, key=lambda r: (r[0], -r[3], r[1]))
    found = hkex.build_vocabulary([(rule, p, role) for rule, p, role, _ in ordered], AXES)
    assert found is not None
    return found
