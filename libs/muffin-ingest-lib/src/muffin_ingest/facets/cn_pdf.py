"""China's segment split, read out of the annual report PDF (a port of the edge's `cn-pdf.ts`).

WHY A PDF PARSER EXISTS HERE AT ALL. CNINFO publishes only PDFs, but they are TEXT PDFs, and the
CSRC MANDATES `主营业务分行业/分产品/分地区情况` in every A-share annual report, so this reads a
standard form rather than scraping per company. China Yangtze Power's industry split reconciles to
99.7% of its consolidated revenue (the gap is 其他业务, incidental revenue); LONGi's five products
reconcile exactly to its industry total.

WHY POSITIONS AND NOT TEXT. Yangtze writes its first segment as `境内水电` on one visual line, the
money on the next, and `行业` on a third, so a line-based reading names the segment `行业`
("industry") beside the right number. Rows are rebuilt from item COORDINATES.

Everything after `segment_facts_from_pdf` is the XBRL path's: it produces `SegmentFact`s, so the
partitions, the reconciliation, the retraction and the serving layer behave exactly as for SEC.

THE TEXT ITEMS. The edge read pdf.js's `getTextContent` items. `page_items` rebuilds them from
pdfium's characters with pdf.js's own rules (through pypdfium2, a pdfplumber dependency already
installed), close enough that 91% of the edge's rows came back identical before the fixes below.

NOT A LINE-FOR-LINE PORT, by decision (2026-11-15). Golden parity over 716 reports (2026-11-16)
found 355 of the 516 the edge read carrying at least one defect: a 万元 table stored as yuan
(73 reports), total rows stored as segments (118), the sales-model table read as rows (131), a
money cell set on two lines kept as its last line (fragments in 47, names glued or cut in 119),
a margin read as money (20). Each is fixed here, the table is read across the page break (256 of
537 tables run onto the next page), and every report the edge read is read again by this reader,
so all China segments come from one. Every difference from the edge is classified, never assumed:
docs/specs/2026-11-09-segments-and-regulators.md (step 4) in the umbrella.
"""

from __future__ import annotations

import ctypes
import re
import unicodedata
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Any

from muffin_ingest.facets import cn_script
from muffin_ingest.facets.segment_note import NoteTable, NoteVocabulary
from muffin_ingest.facets.segments import SegmentFact, assign_partitions

#: A report is refused above this, unread. The edge set 12 MB where a 9.15 MB report fitted its
#: 384 MB worker, and that refused the largest companies' reports: 26 of the 88 large companies
#: read for the segment note (Phase 6c step 6) file over 12 MB, banks 20-36 MB. Measured
#: 2026-11-27 in `cn_child` at its 768 MB limit, all 88 read, the largest (36.1 MB, 454 pages) in
#: 5.1 s and none slower than 9.4 s. Each report is read in its own capped process, so the gate
#: bounds a fetch, not the reader's memory.
MAX_PDF_BYTES = 48 * 1024 * 1024

#: A money cell: thousands-separated with one or two decimals, as every one of these tables uses.
NUM = re.compile(r"^-?[\d,]+\.\d{1,2}$")
#: A MONEY CELL TOO WIDE FOR ITS COLUMN IS SET ON SEVERAL LINES, AND MAY BREAK ANYWHERE: before
#: the point (`315,802,261` / `.25`), after it (`59,507,780.` / `23`), between the decimals
#: (`34,281,472.0` / `9`) or inside a group (`6,745,344,4` / `86.37`). Measured 2026-11-15, the edge
#: kept only the last line, so 储能行业 was stored at 194.20 yuan for 2,660,336,194.20; 138 of the
#: 516 reports it read carried a fragment or a junk name. A cell is therefore the concatenation of
#: its column's fragments until they form a figure with two decimals, every one of these tables
#: stating yuan and fen: a one-decimal figure is a cell still being set (`619,840,004.7` was `.75`).
_COMPLETE = re.compile(r"^-?\d{1,3}(?:,\d{3})*\.\d{2}$")
#: What a cell can be while it is still being set: a prefix of a `_COMPLETE` figure.
_PREFIX = re.compile(r"^-?(?:\d{1,3}(?:,\d{3})*(?:,\d{0,2}|\.\d?)?)?$")
#: An item that can be part of a money cell at all.
_NUMERIC = re.compile(r"^-?[\d,.]+$")
#: A figure printed to one decimal: whole (`62,389.8`, a trailing zero dropped), or the first part
#: of a cell wrapped after its first decimal.
_ONE_DECIMAL = re.compile(r"^-?\d{1,3}(?:,\d{3})*\.\d$")
#: Money printed to the fen anywhere on a page (a comma group, so no percentage).
_MONEY_TO_THE_FEN = re.compile(r"^-?\d{1,3}(?:,\d{3})+\.\d{2}$")
_DIGITS = re.compile(r"^\d+$")
#: THE UNIT THE TABLE STATES. The edge assumed 元 throughout; measured 2026-11-15, 华微电子 states
#: its table in 万元, so its 75,846.29 is 758,462,900 yuan and was stored ten thousand times too
#: small, in the right currency, looking ordinary. The last statement above or inside a table holds;
#: a page that states none is read as 元, as the edge read every page.
#: `人民币` may be bracketed (深物业 000591 FY2010: `单位：（人民币）万元`); missing it read a
#: 万元 table as yuan, every figure 10,000 times too small.
#: 鲁阳股份 (002088) writes `单元：万元`: read in yuan, its FY2006 to FY2008 were ten thousand times
#: too small (measured 2026-12-26).
#: The colon is optional: older reports print `单位（万元）` (000603 FY2011), and read without it
#: every figure was stored ten thousand times too small.
_UNIT = re.compile(
    r"单[位元]\s*(?:[:：]\s*)?[（(]?\s*(?:人民币)?\s*[)）]?\s*(亿元|千万元|百万元|万元|千元|元)"
)
#: An older table's unit stated in its column header, with no `单位`: `营业收入（万元）`, or a
#: `（万元）（万元）` line under the labels (002020 FY2007-2011, 000636 FY2011; measured
#: 2026-11-26). Read only from the header block, outside the name column. The bracket closes on the
#: unit, so a price's `（元/吨）` is no unit.
_HEADER_UNIT = re.compile(r"[（(]\s*(亿元|千万元|百万元|万元|千元|元)\s*[)）]")
#: A unit in the revenue label's cell of the current form, which may name the currency:
#: `营业收入（人民币百万元）` (中国石化 FY2025). The bracket closes on the unit, as above.
_CELL_UNIT = re.compile(r"[（(]\s*(?:人民币)?\s*(亿元|千万元|百万元|万元|千元|元)\s*[)）]")
_SCALE = {
    "元": 1,
    "千元": 1_000,
    "万元": 10_000,
    "百万元": 1_000_000,
    "千万元": 10_000_000,
    "亿元": 100_000_000,
}

#: A total row restates the rows above it; kept, it would be summed as a segment beside its parts.
#: A total may end in a colon: 伟思医疗 (688626) prints `合计：`, which read as a fifth product, so
#: its split reconciled to twice its revenue (967,742,536.28 against 483,871,268.14). And a row
#: named the company's revenue alone (`营业收入`, `营业总收入`) is a total, never a part of it:
#: 北京华联 (000882) FY2020 states no product or region split, only `营业收入` under 分产品 and
#: 分地区, which read as one-member splits. `主营业务收入` is no total: printed beside
#: `其他业务收入`, the two are a real split of revenue. The other spellings a filer gives its total,
#: each found as a one-member split equal to its target (measured 2026-12-13 over every placed
#: CNINFO split): `合并` 12, `合计数` 5, `合并数` 2, `合计额` 1, and `抵消后`.
_TOTAL = re.compile(
    r"(合计|小计|总计)[数额]?\s*[:：]?$|^(?:营业总?收入|合并数?|抵[消销]后)\s*[:：]?$"
)
#: A row that is part of the row above it (`其中：自产金`), and one deducted (`减：内部抵销数`).
#: A deduction's `减：` is where its name starts wherever it falls: 江苏凤凰 sets a cost-only
#: line, `合同履约成本`, in the cell above `减：合并抵消数`, and the name read
#: `合同履约成本减：合并抵消数`.
_OF_WHICH = re.compile(r"^其中\s*[:：]")
_LESS = re.compile(r"减\s*[:：]\s*")

#: The three mandated tables and the axis each becomes. The axis is the Chinese heading, prefixed,
#: so it cannot drift with a translation; it lands in `security_segment.axis`.
CN_TABLES: tuple[tuple[str, str], ...] = (
    ("主营业务分行业情况", "cninfo:分行业"),
    ("主营业务分产品情况", "cninfo:分产品"),
    ("主营业务分地区情况", "cninfo:分地区"),
    # A SECURITIES FIRM'S FORM: its lines are businesses (`业务类别`), not industries. 广发证券
    # (000776) and 国信证券 (002736) head the table `主营业务分业务情况`.
    ("主营业务分业务情况", "cninfo:分业务"),
)

#: The headings that open the mandated tables: the industry table's, or a securities firm's
#: business table in its place (广发证券 prints no `主营业务分行业情况` at all).
_OPENING_HEADINGS = (CN_TABLES[0][0], "主营业务分业务情况")
#: The axis a securities firm's business table is read on (`segment_facts_from_pdf`).
_BROKER_AXIS = "cninfo:分业务"
_REGION_HEADING, _REGION_AXIS = CN_TABLES[2]
#: How many pages after its business table a securities firm's region table is looked for.
_BROKER_REGION_PAGES = 10
#: A count column's empty cell: `-`, or `---` (国元证券 (000728) FY2016, beside `合计`).
_DASHES = re.compile(r"^[-\uff0d\u2014\u2013]+$")
#: The grand total that ends a region table with no cost column (`costless`, `counts`): its next
#: rows are another table's. 华西证券 (002926) FY2017 follows its regions' revenue with their
#: operating profit, same layout, no heading the reader knows; 天士力 (600436) FY2011 its regions'
#: `合计` with its five largest suppliers, whose purchases fell in the revenue column.
#: A year over a column (`2025年`, or its `年` alone beside the digits): a header's, not a label
#: that starts another table.
_YEAR_LABEL = re.compile(r"^\s*(?:\d{4})?\s*年度?\s*$")
_GRAND_TOTAL = re.compile(r"^(?:合计|总计)\s*[:：]?$")

NAME_HDR = ("分行业", "分产品", "分地区", "业务类别")
#: A region table's name labels when it has no cost column (华能国际 FY2012: `地区`).
REGION_NAME_HDR = ("地区", "分地区")
#: The older form's revenue label, read in this form only as a region table's.
_OLDER_REV_HDR = "主营业务收入"
REV_HDR = "营业收入"
COST_HDR = "营业成本"
#: A SECURITIES FIRM'S LABELS: its revenue is `营业总收入` (fee, interest and investment income,
#: 广发证券, 国信证券) and its cost column is OPERATING EXPENDITURE, `营业支出` (国信证券, 中金公司)
#: or `营业总支出` (广发证券), which is no cost of revenue and is stored as its own metric.
REV_LABELS = (REV_HDR, "营业总收入")
COST_LABELS = (COST_HDR, "营业支出", "营业总支出")
EXPENDITURE_LABELS = ("营业支出", "营业总支出")

#: SHENZHEN'S FORM: ONE TABLE, `营业收入构成` ("revenue composition"). Measured 2026-11-16 in the
#: Dagster drain's first runs: 0 of 562 Shenzhen reports gave rows, against 61 of 163 Shanghai
#: ones, and 11 of 12 sampled Shenzhen reports carry this table instead of the mandated headings.
#: 1,105 of the 2,173 CNINFO filers are Shenzhen's. Its layout, read off the PDFs:
#:   `（1） 营业收入构成`, a unit line, `2025 年 | 2024 年`, then
#:   `金额 | 占营业收入比重 | 金额 | 占营业收入比重 | 同比增减`,
#:   `营业收入合计` (the company's total), then `分行业`, `分产品`, `分地区` and often
#:   `分销售模式`, each a row of its own over its members.
#: Revenue only (no cost column), and the total is CONSOLIDATED revenue, which each group states in
#: full. Read only when a report carries no mandated heading, so every report the mandated tables
#: are read from is read exactly as before.
COMPOSITION = "营业收入构成"
#: The heading's wordings, measured over 624 Shenzhen reports: `营业收入构成`, `营业总收入构成`
#: (东方财富) and `营业收入与构成` (汉钟精机 FY2025).
_COMPOSITION_WORDS = re.compile(r"营业总?收入与?构成")
#: The table's heading as a line of its own (`（1） 营业收入构成`), never a phrase in prose. The
#: numbering may be incomplete: 9900000621 sets its `（` a few points off the line, 9900003921 its
#: `1` (`（ ） 营业收入构成`).
_COMPOSITION_HEADING = re.compile(
    r"^\s*(?:[（(]?\s*[0-9一二三四五六七八九十]*\s*[)）]|[0-9一二三四五六七八九十]+\s*[、.\uff0e])?"
    r"\s*营业总?收入与?构成\s*[:：]?\s*$"
)
#: The rows before the table's first group: its `营业收入合计`, the company's revenue. Never a
#: fact; it is what every group is reconciled against.
_COMPOSITION_AXIS = "cninfo:营业收入构成"
#: The groups, each a row of its own with no figures. `分销售模式` (直销/经销 are channels, not
#: regions) is no split the reader reads: its rows are kept as figures under its label
#: (`CnSegmentRow.kept`). Measured over 44 Shenzhen reports: 分行业 55, 分产品 50, 分地区 33,
#: 分销售模式 25, and no other group label.
GROUPS: dict[str, str | None] = {
    "分行业": "cninfo:分行业",
    "分产品": "cninfo:分产品",
    "分地区": "cninfo:分地区",
    "分销售模式": None,
}
#: A note after a group's label: 9900002724 prints `分销售模式（统计数据仅包含机械制造业务）`.
_GROUP_NOTE = re.compile(r"\s*[（(][^（()）]*[)）]\s*$")
#: The amount column's label. The share column's label starts where the amount column ends: set
#: whole (`占营业收入比重`) or over two lines (`占营业收入`/`比重`, `占营业收`/`入比重`,
#: `占营业`/`收入比重`).
#: A group label the reader does not read as a split: `分` and two to six CJK characters alone on a
#: line (汉威科技 prints `分行业应用`, a second product split, after `分产品`). Its rows are kept
#: as figures on an axis named by the label, never read into the group before it, and never placed
#: (`CnSegmentRow.kept`). Two characters are not enough: `分销` is a member.
_GROUP = re.compile(r"^分[㐀-鿿]{2,6}$")
#: A label printed twice on its line: 9900003602's composition table draws each group's merged
#: cell in two columns (`分行业 分行业`), and joined it named no group, so all three were skipped
#: and the report read nothing.
_TWICE = re.compile(r"(.+?)\1+")


def _single(label: str) -> str:
    """A line's text printed more than once whole, read once (`_TWICE`). Used only to recognise a
    group label, so a member's name is never touched."""
    m = _TWICE.fullmatch(label)
    return m.group(1) if m else label


#: A figure in whole units, which a table stated in thousands or more prints (美的's `456,451,731`
#: 千元): never in a table stated in yuan, where every figure carries its fen.
_WHOLE = re.compile(r"^-?\d{1,3}(?:,\d{3})+$")
AMOUNT_HDR = "金额"
SHARE_HDR = "占营业"
#: What ends the table besides `_TABLE_ENDS`: the next section (`占公司营业收入或营业利润10%
#: 以上的…`), the industry-disclosure notice before the quarterly table (`公司需遵守《深圳证券
#: 交易所…》`), and a new unit line, which opens another table.
_COMPOSITION_ENDS = re.compile(r"占公司营业收入|公司需遵守|单[位元]\s*[:：]")

#: WHAT ENDS A TABLE. The edge kept reading until the next mandated heading, so the explanation
#: under the tables (`…情况的说明`), the next numbered section (`（2）产销量情况分析表`) and
#: the unparsed sales-model table (`主营业务分销售模式情况`, whose 直销/经销 are not regions)
#: were read as rows of the last table: a paragraph became a member name, and a production volume
#: its revenue.
#: And a table of the last three years' revenue by industry (中国建筑 (601668) FY2025's
#: `近三年营业收入及占比情况`), printed under the regions: its rows read as more regions, so the
#: industry split was served twice, the second time as geography.
_TABLE_ENDS = re.compile(r"说明|产销量|成本分析|主营业务分销售模式|近三年")
#: A numbered line: the next section's heading, or a row the filer numbers (广州发展 FY2025 lists
#: `(1)燃煤发电及供热业务`, `(2)天然气发电及供热业务`, `(3)能源物流业务`). Only a heading ends the
#: table, and the difference is the cell: a row's holds its revenue (`_is_a_row`).
_NUMBERED = re.compile(r"^\s*[（(]\s*[0-9一二三四五六七八九十]+\s*[)）]\s*")
#: The tallest cell a numbered row can have: four wrapped name lines at 11 pt, with margins.
_CELL_HEIGHT = 60.0

#: THE OLDER FORMS, FY2007-2014, read only when the current forms give nothing (`older`). Measured
#: 2026-11-23 on 55 reports from CNINFO's second search page (2003-2019): the current reader read
#: none of them. The common layouts, read off the PDFs:
#:   - ONE TABLE FOR INDUSTRY AND PRODUCT, headed `主营业务分行业、产品情况` (also `、分产品`,
#:     `及分产品`): its name column is `分行业或分产品`, set over two or three lines
#:     (`分 行 业 或` / `分产品`, `分行业或分` / `产品`), and `分行业` and `分产品` are rows of
#:     their own above each group
#:     (大同煤业 601001 FY2010, 16 of 31 FY2010-2014 reports);
#:   - one table per axis, headed `主营业务分行业情况`, `主营业务收入分行业情况` or
#:     `分行业经营情况（单位：人民币万元）` (永新股份 002014 FY2010);
#:   - the revenue columns labelled `主营业务收入` and `主营业务成本` as often as `营业收入` and
#:     `营业成本` (太钢不锈 000825 FY2010);
#:   - the region table with a revenue column and no cost (`地区 | 营业收入 | 营业收入比上年增减`).
#: Many of these tables list only the lines at or above 10% of revenue (601001: `注：分别按照行业、
#: 产品列示占营业收入或营业利润10%以上的主要行业和产品`), so a table here is often a part.
#: FY2006 and earlier print the split in too many wordings to read (`占主营业务收入10%以上的主要
#: 产品`, `按产品或业务类别列示…`, `主营业务收入、利润构成情况表`): not read.
_OLDER_HEADING = re.compile(
    r"^\s*(?:[（(]?\s*[0-9一二三四五六七八九十]*\s*[)）]|[0-9一二三四五六七八九十]+\s*[、.\uff0e]"
    r"|[①②③④⑤⑥⑦⑧⑨⑩])?\s*(?:报告期内?)?\s*(?:公司)?\s*(?:主营业务(?:收入)?)?\s*"
    r"(?P<what>分行业[、及和与]\s*分?产品(?:[、及和与][^：:（(]{0,10})?|分(?:行业|产品|地区)"
    r"|按(?:主要)?(?:行业|产品|地区)(?:列示)?的?)"
    r"(?:经营|构成)?情况\s*表?\s*[:：]?\s*"
    r"(?:[（(][^（）()]*单位[^（）()]*[)）]|单位\s*[:：]\s*\S{1,8}|单位\s*[（(][^（）()]{1,8}[)）])?"
    r"\s*[:：]?\s*$"
)
#: WHAT ELSE ENDS AN OLDER TABLE: the next numbered section
#: (`3、主要会计数据及财务指标变动情况表`), which `_NUMBERED` misses because it is not
#: bracketed, and a financial indicator's row, which no segment is named
#: (`营业总收入（元）`, `基本每股收益（元/股）`, `股本（股）`). 雅化集团 (002497) FY2011 sets
#: its key accounting data under its region table, and before 2026-11-26 every row of it was read
#: as a product, this year's figure fused into the name: 41 reports carried such names.
_OLDER_SECTION = re.compile(r"^\s*[0-9一二三四五六七八九十]+\s*[、.\uff0e]")
#: With `headerless`, what else ends a table: a section numbered with no punctuation after its
#: numeral (`4 资产构成变动情况`, 华锦 (000059) FY2005, whose asset table follows its region table
#: and puts last year's receivables in the revenue column), and a note under the table
#: (`注：作为本报告用途，本集团地区分部的定义为`), which otherwise joins the total's name.
_UNPUNCTUATED_SECTION = re.compile(r"^\s*\d{1,2}\s*[㐀-鿿]")
_NOTE = re.compile(r"^\s*注\s*[:：0-9]")
#: A header's sub-column labels (`本年数 | 上年数`), which a narrow table sets under its labels and
#: starting in the name column: read as a name, `本年数` joins the first member (广西桂冠 (600236)
#: FY2002, `本年数广西`). Header lines, and never part of a name label (`_header_axis`).
_SUB_COLUMN = frozenset(
    f"{period}{kind}"
    for period in ("本年", "上年", "本期", "上期")
    for kind in ("", "数", "发生数", "金额", "累计数")
)
#: A section numbered with a circled or bracketed numeral (`③、主要供应商、客户情况`, `⑵`): with
#: `headerless` it ends a table, which no known heading does there. 上海友谊 FY2008 follows its
#: region table with `④、` and a supplier line whose figure falls in the revenue column.
_CIRCLED_SECTION = re.compile(r"^\s*[\u2460-\u2473\u2474-\u2487]")
_INDICATOR_ROW = re.compile(r"[（(]\s*(?:元|股|元\s*/\s*股|%|％)\s*[)）]")
#: A memo line under a row, never a member (永新股份 002014 FY2010: `其中：关联交易 0`).
_RELATED_MEMO = re.compile(r"^其中\s*[:：]?\s*关联交易")
#: The revenue and cost labels the older forms print beside `营业收入` and `营业成本`.
OLDER_REV_HDR = ("营业收入", "主营业务收入")
OLDER_COST_HDR = ("营业成本", "主营业务成本")
#: The name column's label, whole or in the pieces a header set over lines prints it in.
_OLDER_NAME_HDR = frozenset(
    (
        "分行业",
        "分产品",
        "分地区",
        "地区",
        "行业",
        "产品",
        "分行业或分产品",
        "分行业或",
        "分行业或分",
        "或分产品",
        "分产品或分行业",
    )
)
#: A page an older header can be on: it names a revenue label (`OLDER_REV_HDR`).
_OLDER_REVENUE_WORDS = re.compile(r"营业收入|主营业务收入")
#: A table with no cost column: only the region table prints one.
_REVENUE_ONLY_NAME_HDR = frozenset(("地区", "分地区"))


def _older_axis(joined: str) -> str | None:
    """The axis an older form's heading line opens, or None. The combined table opens on industry;
    its `分产品` row moves it."""
    m = _OLDER_HEADING.match(joined)
    if m is None:
        return None
    what = m.group("what")
    if "行业" in what:
        return "cninfo:分行业"
    return "cninfo:分产品" if "产品" in what else "cninfo:分地区"


def _older_header(
    lines: Sequence[Sequence[TextItem]], k: int, heights: Sequence[float]
) -> tuple[float, float, float, float, float] | None:
    """An older form's header on line `k`, as (name_x, name_end, rev_end, cost_end, name_hi), or
    None.

    The line holds a revenue label (`OLDER_REV_HDR`), and a cost label right of it unless the name
    column is the region's; the name label is anywhere in the header block left of the revenue
    label, since 大同煤业 sets `分 行 业 或` 6 pt above the labels and `分产品` 6 pt below them. A
    revenue-only table's revenue column ends where the next label starts."""
    line = lines[k]
    # A LABEL SET GLYPH BY GLYPH IS STILL THE LABEL: 雅化集团 (002497) FY2011 prints `营业收入` as
    # `营` and `业收入`, so looking for it as one item found no header, and its industry and product
    # rows were never read (`_label_spans`).
    revs = sorted((s for h in OLDER_REV_HDR for s in _label_spans(line, h)), key=lambda s: s.x)
    if not revs:
        return None
    rev_h = revs[0]
    cost_h = min(
        (s for h in OLDER_COST_HDR for s in _label_spans(line, h) if s.x > rev_h.x),
        key=lambda s: s.x,
        default=None,
    )
    near = [
        n
        for n in range(max(0, k - 3), min(len(lines), k + 4))
        if abs(heights[n] - heights[k]) <= 15
    ]
    block = [i for n in near for i in lines[n]]
    # Each header line's text left of the revenue label, joined: 永新股份 sets `地` and `区` as two
    # items 10 pt apart. And all of them joined top to bottom: 凤凰光学 (600071) sets
    # `分行业或分产` 6 pt above the labels and `品` 6 pt below them.
    labels: list[tuple[str, float]] = []
    pieces: list[TextItem] = []
    for n in near:
        left = [i for i in lines[n] if _end(i) <= rev_h.x + 1 and i.s.strip()]
        pieces += left
        text = re.sub(r"\s", "", "".join(i.s for i in left))
        if text in _OLDER_NAME_HDR:
            labels.append((text, (left[0].x + _end(left[-1])) / 2))
    whole = re.sub(r"\s", "", "".join(i.s for i in pieces))
    if not labels and pieces and whole in _OLDER_NAME_HDR:
        first = min(pieces, key=lambda i: i.x)
        labels.append((whole, (first.x + _end(first)) / 2))
    if not labels:
        return None
    name_x = min(labels, key=lambda t: t[1])[1]
    if cost_h is None:
        if not any(text in _REVENUE_ONLY_NAME_HDR for text, _ in labels):
            return None
        beyond = [
            i.x
            for i in block
            if i.x > rev_h.x + 1 and _CJK.search(i.s) and not _NUMERIC.match(i.s.strip())
        ]
        if not beyond:
            return None
        return name_x, rev_h.x, min(beyond), min(beyond), _end(rev_h) + _GUTTER
    beyond = [i.x for i in block if i.x > cost_h.x and not _NUMERIC.match(i.s.strip())]
    cost_end = min(beyond) if beyond else cost_h.x + (cost_h.x - rev_h.x)
    return name_x, rev_h.x, cost_h.x, cost_end, _end(cost_h) + _GUTTER


def _header_axis(
    lines: Sequence[Sequence[TextItem]], k: int, heights: Sequence[float]
) -> str | None:
    """The axis an older header on line `k` names by its name label, or None when line `k` holds
    no older header (`_older_header`). `分行业或分产品` opens on industry, as the combined table's
    heading does; its `分产品` row moves it."""
    found = _older_header(lines, k, heights)
    if found is None:
        return None
    rev_x = found[1]
    near = [
        n
        for n in range(max(0, k - 3), min(len(lines), k + 4))
        if abs(heights[n] - heights[k]) <= 15
    ]

    def left(n: int) -> str:
        return re.sub(r"\s", "", "".join(i.s for i in lines[n] if _end(i) <= rev_x + 1))

    # THE NAME LABEL MUST BE A NAME LABEL, whole, on the header's own line: a broker's
    # `地区 | 营业部数量 | 营业收入` sets a count column between the name and the revenue, and its
    # counts join every region's name (`上海市27`, 中信证券 (600030) FY2007). The other lines in the
    # header block may hold the label's pieces (`分行业或` / `分产品`), the sub-column labels, or a
    # member set close under the header (上海友谊's `华东地区`, 14 pt below), which is no label.
    own = left(k)
    if own and own not in _OLDER_NAME_HDR | _SUB_COLUMN:
        return None
    label = "".join(t for n in near if (t := left(n)) in _OLDER_NAME_HDR)
    if "行业" in label:
        return "cninfo:分行业"
    if "产品" in label:
        return "cninfo:分产品"
    if "地区" in label:
        return "cninfo:分地区"
    return None


#: How far the page scan goes. The mandated table is in 管理层讨论与分析: measured on pages 13, 23
#: and 68 (Canadian Solar's 327-page report), and on 95 and 96 of two FY2025 reports set like a
#: Hong Kong one (迈瑞医疗, 联影医疗). A bound is still right: its cost falls on every report with
#: no table.
SCAN_PAGES = 120

_CJK = re.compile(r"[㐀-鿿豈-﫿]")
#: The year before `年度报告`, which older covers letter-space (`2010 年 年 度 报 告`, `2010年 度 报
#: 告`) or write in Chinese numerals (`二○一○年度报告`); read as `2009`, a later page's mention of
#: last year's report, all three FY2010 reports would have filed their splits a year early.
_YEAR = re.compile(r"(\d{4,})\s*年?\s*年\s*度\s*报\s*告")
_CN_YEAR = re.compile(r"([〇○零一二三四五六七八九]{4})\s*年?\s*年\s*度\s*报\s*告")
_CN_DIGIT = {c: str(n) for n, c in enumerate("〇一二三四五六七八九")} | {"○": "0", "零": "0"}


@dataclass(frozen=True, slots=True)
class TextItem:
    """One run of text at its baseline origin, in PDF user space (y grows upward)."""

    s: str
    x: float
    y: float
    #: Where the run's last glyph ends, when known: how far along it a split falls.
    end: float | None = None


@dataclass(frozen=True, slots=True)
class CnSegmentRow:
    """One row of a mandated table, before it becomes facts."""

    axis: str
    name: str
    revenue: float
    cost: float | None
    #: The row an `其中：` ("of which") row is part of; None for a row of the table's own level,
    #: and "" for one whose whole is not a row of the table (it follows a dropped subtotal, or
    #: heads the table).
    parent: str | None = None
    #: A grand total the table states (`合计`, `总计`): never a fact, it is what a split is
    #: reconciled against.
    stated_total: bool = False
    #: A row of a group the reader does not read as a split (a sales mode, a second product split):
    #: kept as a figure in partition 0, in no target and no split (the user, 2026-12-07: every
    #: figure of the disclosure is kept).
    kept: bool = False
    #: What the cost column measures, from its label: `营业成本` is cost of revenue, while a
    #: securities firm's `营业支出` is its operating expenditure (`EXPENDITURE_LABELS`).
    cost_metric: str = "cost_of_revenue"


@dataclass(frozen=True, slots=True)
class CnParseResult:
    facts: list[SegmentFact]
    #: The 1-based page the table was found on, or None: a miss told apart from a bad parse.
    page: int | None
    period_ending: str | None
    #: `note` when the facts came from the segment note (`cn_note`), else "".
    form: str = ""
    #: The note's tables as printed, from a reader that keeps them (`en_note`).
    tables: tuple[NoteTable, ...] = ()
    #: The year's revenue in yuan as the report states it apart from its tables (`stated_revenue`),
    #: and whether that is its key figures' or a sentence's, which may speak of something else.
    revenue_stated: float | None = None
    revenue_is_key: bool = False


#: The report's own revenue: `营业收入 1,254,570,131.23` in its key figures, or in a sentence with
#: its unit, `实现主营业务收入人民币 16,482,183 千元`. 中国神华 sets the unit before the figure.
_REVENUE_STATED = re.compile(
    r"(?:营业总?收入|主营业务收入)\s*(?:[（(]([^（）()]{0,12})[)）])?\s*(?:为|达到?|约)?(?:人民币)?\s*"
    r"(百万元|万元|千元)?\s*"
    # Never a figure cut by a line's end: 长源电力 sets `12,163,965,7` over `39.06`.
    r"(\d{1,3}(?:,\d{3})+(?:\.\d+|(?![\d,.]))|\d+\.\d+)\s*(亿元|千万元|百万元|万元|千元|元)?"
)
#: What stands before a revenue that is not the company's own for the year: a hope for the next, the
#: industry's, a subsidiary's (`大庆油田有限责任公司2016年营业收入`), or one business's
#: (`零售业务营业收入`, `动车组业务实现营业收入`).
_NOT_ITS_OWN = re.compile(
    r"目标|计划|预计|力争|争取|预算|未来|将|行业|全国|全省|全市|规模以上|子公司|参股|控股"
    r"|业务|板块|分部|(?:责任|股份|发展|(?<!本)集团|有限|科技|银行)(?:公司)?\s*(?:\d{4}\s*年)?\s*(?:度)?\s*(?:实现)?\s*$"
)
#: Heads the figures of the year's quarters, whose first is not the year's.
_QUARTERS = re.compile(r"季度")
#: The section of the key figures (`主要会计数据和财务指标`), and how far after its name they stand.
_KEY_FIGURES = re.compile(r"会计数据|财务指标|财务数据|会计资料")
_KEY_FIGURES_REACH = 400
#: How far in the key figures and the year's review stand: by page 30 in the 428 reports whose
#: stored split was in the wrong unit (2026-12-26).
_STATED_PAGES = 40


def stated_revenue(texts: Iterable[str]) -> tuple[float | None, bool]:
    """The first revenue the pages state that says what it is in, and whether it is the report's key
    figure: named within its section, under the unit that section states (中国国航's in thousands),
    or to the fen, which no report prints of ten thousands. Any other is a sentence's, a chart's or
    a subsidiary's, taken only where no page has the first: 云铝股份 draws `营业收入（亿元）` with
    last year's beside this year's, and a report of 2001 states each subsidiary's to the fen.

    ITS TOTAL OPERATING REVENUE BEFORE ITS OPERATING REVENUE, where the key figures state both: a
    trust's fees and a lessor's interest are in `营业总收入` alone (安信信托 FY2012: 475 m, and
    `营业收入` 20 m, a twentieth of what it earned).

    WHY: 346 company-years were stored a thousand or ten thousand times off, the table's unit
    missing, wrong, misspelt, or cut by a line's end (`（单位：人民币万` / `元）`), and before 2019
    no provider states the revenue to hold them against (`cninfo.rescale_misstated_units`)."""
    said: float | None = None
    key: tuple[float, int] | None = None  # the key figure, and the page it stands on
    for page, text in enumerate(texts):
        if key is not None and page > key[1] + 1:
            break
        flat = re.sub(r"[ \t\r\n]+", " ", unicodedata.normalize("NFKC", text))
        for m in _REVENUE_STATED.finditer(flat):
            if _NOT_ITS_OWN.search(flat[max(0, m.start() - 20) : m.start()]):
                continue
            if _QUARTERS.search(flat[max(0, m.start() - 60) : m.start()]):
                continue
            above = flat[max(0, m.start() - _KEY_FIGURES_REACH) : m.start()]
            section = [k.start() for k in _KEY_FIGURES.finditer(above)]
            value = float(m.group(3).replace(",", ""))
            if not value:
                continue
            # `.00` is how some print thousands: 大唐发电's `77,598,143.00` under `单位:千元`.
            to_the_fen = value >= 1e7 and re.search(r"\.(?!00)\d\d$", m.group(3)) is not None
            unit = m.group(2) or next(
                (u for u in sorted(_SCALE, key=len, reverse=True) if u in (m.group(1) or "")), None
            )
            if section and unit is None:
                stated = [u.group(1) for u in _UNIT.finditer(above)]
                unit = stated[-1] if stated else None
                if to_the_fen and unit not in (None, "元"):
                    continue  # ten million of ten thousands, to the fen: one of the two is wrong
            unit = unit or m.group(4) or ("元" if to_the_fen else None)
            if unit is None:
                continue
            if section:
                if "总收入" in m[0]:
                    return value * _SCALE[unit], True
                key = key or (value * _SCALE[unit], page)
            said = said if said is not None else value * _SCALE[unit]
    return (said, False) if key is None else (key[0], True)


def tidy_member_name(raw: str) -> str:
    """A member name with the typesetting taken out: justified CJK is set with space between the
    characters (`光 伏 组 件` for 光伏组件), and the name is the upsert key. Only a gap BETWEEN TWO
    CJK characters goes; one beside a Latin letter or a digit may be real (`A 股`)."""
    out = []
    for i, ch in enumerate(raw):
        prev = raw[i - 1] if i > 0 else ""
        nxt = raw[i + 1] if i + 1 < len(raw) else ""
        if ch.isspace() and _CJK.match(prev) and _CJK.match(nxt):
            continue
        out.append(ch)
    return "".join(out).strip()


#: A figure inside a member name: digits grouped by a comma, or a name ending in a digit
#: (`铝锭3,5`, `上海市27`). A real name may carry a decimal (`32.5 等级水泥`), never these.
_FIGURE_IN_NAME = re.compile(r"\d[,，]\d|\d$")
#: More revenue than any Chinese company has reported in a year, in yuan (Sinopec's peak was
#: ~3.3 trillion): a headerless table past it misstates its unit.
_MOST_REVENUE = 5e12
#: A note marker set beside a name (`注4`), and a row's own numbering (`1.主营业务`).
_NOTE_MARKER = re.compile(r"注\d")
_ROW_NUMBER = re.compile(r"^\d{1,2}\s*[.\uff0e、](?!\d)\s*")
_TOTAL_FIRST = re.compile(r"^(合计|小计|总计)")
#: A note marker alone on a name line (`注`, `注1`).
_NOTE_ONLY = re.compile(r"^注\s*\d?$")
#: What a member name holds only when another line fused into it: a statements note (`注释5.投资
#: 收益`), a section after the name (`酒店业3、公司`, `C.主要客户情况`), the customer table
#: (`前五名客户`), a sub-column label, a glyph from a broken font encoding (`Ç软件`), or two places
#: (`华中地区西北地区`). Measured on the header-row reader's fourth gate (2026-11-29): 12 of 148
#: gained reports.
_FUSED_NAME = re.compile(
    r"注释|前五名|主要客户|本年数|上年数|本期数|上期数"
    r"|[㐀-鿿]\d{1,2}\s*[.\uff0e、](?!\d)|^[A-Z]\s*[.\uff0e、]"
    r"|[\u00c0-\u00ff]"
    r"|(?:地区|省|市).*(?:地区|省|市)$"
)


def _headerless_name(name: str) -> str:
    """A headerless table's member name with what its layout set beside it taken out: note markers
    and the row's numbering (万科 (000002) FY2023, `注42.其他业务` for `2. 其他业务` beside `注4`),
    and anything after a total's label (`合计本公司`, 兰花科创 (600123) FY2003), which is the
    table's stated total, not a member."""
    name = _ROW_NUMBER.sub("", _NOTE_MARKER.sub("", name).lstrip(".\uff0e、")).rstrip("*\uff0a")
    total = _TOTAL_FIRST.match(name)
    return total.group(1) if total else name


def _number(text: str) -> float:
    return float(text.replace(",", ""))


#: Two complete money cells in one item: the first ends at its two decimals, the next starts there.
_TWO_CELLS = re.compile(r"^(-?[\d,]+\.\d{2})(\s*)(-?\d[\d,]*\.\d{1,2})$")
#: Two cells a space apart, where the space marks the split and the first may be one decimal into
#: being set: 彤程's `2,320,408,095.5 1,751,224,956.7` ends page 22, both cells completed on 23.
_SPACED_CELLS = re.compile(r"^(-?[\d,]+\.\d{1,2})(\s+)(-?\d[\d,]*\.\d{1,2})$")
#: A name and the money cell after it in one item: 汾酒's `食品制造业 38,592,734,473.12`.
_NAME_THEN_CELL = re.compile(r"^(.*\D)(\s+)(-?\d{1,3}(?:,\d{3})+\.\d{1,2})$")


def _split_cells(item: TextItem) -> list[TextItem]:
    """An item holding two cells, as two items. Cells set close to each other merge into one run,
    flush (中免's `52,552,697,083.9135,779,710,755.06`, revenue then cost) or a space apart
    (江苏农垦's `3,581,881,091.36 2,832,712,714.37`, and a name filling its cell before the
    revenue, 汾酒's `食品制造业 38,592,734,473.12`), where pdf.js kept them apart for a reason
    pdfium does not expose. The split point is the run's span shared out by character width."""
    text = item.s.strip()
    if item.end is None or item.end <= item.x:
        return [item]
    match = _TWO_CELLS.match(text) or _SPACED_CELLS.match(text) or _NAME_THEN_CELL.match(text)
    if match is None:
        return [item]
    first, gap, second = match.groups()
    # A CJK character is set a full em, a digit or a separator half of one: shared out by those
    # weights, 汾酒's name ends at x 101 in a run from 49.4 to 194.7, inside its column.
    units = [_width(ch) for ch in text]
    per = (item.end - item.x) / sum(units)
    ends = item.x + per * sum(units[: len(first)])
    starts = item.x + per * sum(units[: len(first) + len(gap)])
    return [
        TextItem(first, item.x, item.y, ends),
        TextItem(second, starts, item.y, item.end),
    ]


def _width(ch: str) -> float:
    """A character's set width in half-ems: CJK and full-width forms take a whole em."""
    return 2.0 if _CJK.match(ch) or "\uff00" <= ch <= "\uffef" else 1.0


class _Column:
    """One money column's cell as it is set, line by line."""

    def __init__(self) -> None:
        self.text = ""

    def take(self, fragments: Sequence[str]) -> float | None:
        """The figure once the fragments complete one, else None while it is still being set."""
        for fragment in fragments:
            if fragment in ("-", "—", "－"):
                continue  # an empty cell
            joined = self.text + fragment
            if _COMPLETE.match(joined):
                self.text = ""
                return _number(joined)
            if _PREFIX.match(joined):
                self.text = joined
            elif _COMPLETE.match(fragment):
                self.text = ""
                return _number(fragment)
            else:
                # Not a continuation: whatever was being set was not a cell. Start again here.
                self.text = fragment if _PREFIX.match(fragment) else ""
        return None

    @property
    def open(self) -> bool:
        return bool(self.text)


@dataclass(frozen=True, slots=True)
class Rule:
    """A horizontal line drawn on the page: a table's row border, from `x0` to `x1` at `y`."""

    y: float
    x0: float
    x1: float


@dataclass
class _Row:
    axis: str
    revenue: float
    cost: float | None
    #: The lines its figures span, top and bottom (y grows upward).
    top: float
    bottom: float
    names: list[tuple[float, str]]
    #: A row of a group kept as figures (`CnSegmentRow.kept`).
    kept: bool = False
    #: `CnSegmentRow.cost_metric`.
    cost_metric: str = "cost_of_revenue"


def _distance(row: _Row, y: float) -> float:
    if row.bottom <= y <= row.top:
        return 0.0
    return min(abs(y - row.top), abs(y - row.bottom))


#: A page number in the footer (`- 10 -`, `17 / 291`): never part of a name.
_PAGE_NUMBER = re.compile(r"^[-\s\d/]+$")

#: A name line further than this from every row's figures belongs to none of them.
_NAME_REACH = 24.0

#: Past the cost label, where a table's own columns go on and another page set two-up beside it
#: starts: 上海家化 FY2017's region table has its cost label end at 248.0 and the cost table beside
#: it starts at 657.6.
_GUTTER = 100.0
_NO_EDGE = float("inf")


def parse_segment_page(
    items: Sequence[TextItem],
    rules: Sequence[Rule] = (),
    scale: int = 1,
    composition: bool = False,
    older: bool = False,
    headerless: bool = False,
    read_before: frozenset[str] = frozenset(),
) -> list[CnSegmentRow]:
    """Rebuild the mandated tables from one page's positioned text, or with `composition` the
    Shenzhen `营业收入构成` table (`COMPOSITION`), read with the same machinery: its amount column
    is the revenue column, it has no cost column, and its group rows (`GROUPS`) open each table.
    Without `composition` nothing of that reading runs, so the mandated tables read as before.

    With `older`, the FY2007-2014 forms (`_OLDER_HEADING`): a heading is a line of its own and
    keeps the columns of the header before it (太钢不锈's product table shares its industry
    table's header); a header is found across its block, with the older labels; the region table
    may have no cost column; `分行业`/`分产品` rows move the combined table's axis; and a row of
    labels that is no header (the share table after it) ends the table. Without `older` none of
    it runs.

    With `headerless` as well, AN OLDER HEADER ROW OPENS ITS OWN TABLE where no heading the reader
    knows has: of 240 reports read into no rows (2026-11-29), 26 that state a split held a header
    `_older_header` accepts under a heading it does not (`报告期主营业务收入及主营业务利润的构成`,
    `①、主营业务分行业、产品情况表`, `⑴主营业务分行业、分产品情况表`), and the headings are a
    long tail no list covers. The axis is the header's own name label (`_header_axis`), and each
    axis is read once. Without `headerless` a table opens only at a heading, as before.

    AN ITEM IS PLACED IN A COLUMN BY WHERE IT ENDS, between where two header labels START. A money
    cell is right-aligned, so where it starts depends on its length (中免's 17-digit revenue starts
    left of the name column's centre) while where it ends is inside its column, and so is every
    line of a wrapped cell (昭衍's cost tail `36` sits at the cell's right edge). A centred label
    starts right of its column's left border. The cost column ends where the next label starts, or a
    column further on, so the margin beside it is never read as cost.

    A ROW IS ITS REVENUE CELL. It completes when the column's fragments make a figure; a cost
    completed before it is the row's, and one completed after it, within 16 pt, completes the row
    just emitted.

    A NAME LINE BELONGS TO THE ROW WHOSE CELL HOLDS IT, decided once every row on the page is known.
    The cells are the bands between the row borders the table draws (`rules`): a wrapped name is
    centred on its figures in one table (昭衍's `实验模型` is 14 pt below 临床服务及其他 and 7 pt
    above its own figures) and set from the top in another (a name's second line exactly as far
    from its own figures as from the next row's), and no rule on the text alone reads both. Where
    the page draws no borders across the name column, a name line goes to the row whose figures it
    sits nearest, the upper on a tie, which is how a top-aligned table reads.

    A TABLE ENDS at its explanation, at the next numbered section and at the sales-model table
    (`_TABLE_ENDS`), and a total row (`合计`, `小计`) is not a segment.
    """
    buckets: dict[int, list[TextItem]] = {}
    for item in (part for whole in items for part in _split_cells(whole)):
        # ~3 pt buckets: items on one printed line rarely differ by more than a couple, and
        # consecutive lines are ~11 apart. JS `Math.round` rounds .5 up, Python's to even.
        buckets.setdefault(_js_round(item.y / 3), []).append(item)
    lines = [
        sorted(v, key=lambda i: i.x) for _, v in sorted(buckets.items(), key=lambda kv: -kv[0])
    ]
    if composition:
        lines = [_joined(line) for line in lines]

    tables: list[tuple[list[_Row], list[tuple[float, str]], float, int]] = []
    name_x = 0.0
    rows: list[_Row] = []
    names: list[tuple[float, str]] = []
    axis = ""
    name_end = rev_end = cost_end = 0.0
    rev, cost = _Column(), _Column()
    cost_held: float | None = None
    #: What the open table's cost column measures (`CnSegmentRow.cost_metric`).
    cost_metric = "cost_of_revenue"
    top: float | None = None
    #: The row just emitted is still owed its cost (its cell is being set).
    owed = False
    #: The unit in force when the open table's heading was read.
    opened_at = scale
    #: The axes whose table header has been read: each is read once. `read_before` names those an
    #: earlier page read (a securities firm's business table, pages before its regions).
    read: set[str] = set(read_before)
    #: Reading the composition table (from its heading until it ends), and whether its header has
    #: been read (a second heading after it is another year's table).
    composing = composed = False
    #: The axes of groups kept as figures, not read as splits (`CnSegmentRow.kept`). Named by
    #: their label, so never a read axis: no state to reset when another table starts.
    kept_axes: set[str] = set()
    #: The next revenue completed is negative: its sign was set on a line of its own.
    negate = False
    #: The table's edges, once its header is read: nothing ending left of `name_lo` or starting
    #: right of `name_hi` is the table's (`_GUTTER`).
    name_lo, name_hi = 0.0, _NO_EDGE
    #: A count column between the names and the revenue (a securities firm's `营业部数量`): its
    #: figures are dropped from every line, never read as a name's suffix or as revenue.
    counts: tuple[float, float] | None = None
    #: A region table with no cost column is open (`_REGION_AXIS`, the current form).
    costless = False
    #: Where the older form's header line was: the header's other lines are no rows.
    header_y: float | None = None

    def close() -> None:
        nonlocal rows, names, rev, cost, cost_held, top, owed, negate
        if rows or names:
            tables.append((rows, names, name_x, opened_at))
        rows, names = [], []
        rev, cost = _Column(), _Column()
        cost_held, top, owed, negate = None, None, False, False

    heights = [sum(i.y for i in line) / len(line) for line in lines]
    to_the_fen = any(_MONEY_TO_THE_FEN.match(i.s.strip()) for i in items)
    #: The table states its unit as yuan (`单位：元`), rather than yuan being the default.
    yuan_stated = False
    fen_in: dict[tuple[float, float], bool] = {}

    def column_to_the_fen(lo: float, hi: float) -> bool:
        """Whether a money column prints to the fen anywhere on the page: judged in the column,
        not the page, since a change column's `24,827.63` (%) is no money (中金公司 FY2025)."""
        if (lo, hi) not in fen_in:
            fen_in[(lo, hi)] = any(
                _MONEY_TO_THE_FEN.match(i.s.strip()) for i in items if lo < _end(i) <= hi
            )
        return fen_in[(lo, hi)]

    def column(n: int, lo: float, hi: float) -> list[str]:
        return [i.s.strip() for i in lines[n] if lo < _end(i) <= hi and _NUMERIC.match(i.s.strip())]

    def settle(fragments: list[str], k: int, lo: float, hi: float, pending: str = "") -> list[str]:
        """A one-decimal figure, given its second decimal when it is whole: the next fragment in
        its column is not bare digits continuing it (云天励飞 prints `62,389.8` beside
        `53,608.12`), or nothing follows on a page printing no money to the fen (中海油服's
        百万元 table, `14,898.0`). At the foot of a page that does, it stays incomplete: 彤程's
        `2,320,408,095.5` ends page 22 and its `5` opens page 23.

        `pending` is what the column holds of a cell still being set: a whole figure can wrap, and
        中国中铁 (601390) FY2022 sets 境内's `1,095,921,752` as `1,095,921,7` over `52`."""
        out = []
        for n_fragment, fragment in enumerate(fragments):
            so_far = (pending if n_fragment == 0 else "") + fragment
            if _ONE_DECIMAL.match(fragment):
                following = next(
                    (c for n in range(k + 1, len(lines)) if (c := column(n, lo, hi))), []
                )
                if following and _DIGITS.match(following[0]):
                    out.append(fragment)
                elif following or not to_the_fen:
                    out.append(fragment + "0")
                else:
                    out.append(fragment)
            elif (
                scale > 1
                or (older and not to_the_fen)
                or (yuan_stated and not column_to_the_fen(lo, hi))
            ) and (_WHOLE.match(so_far) or _WHOLE.match(fragment)):
                # A table in 千元 or larger may print whole numbers, the composition table and the
                # mandated one alike (中国中铁 (601390) FY2022 and FY2023, `1,087,585,457` 千元).
                # So may one that STATES yuan, where its money columns print nothing to the fen:
                # TCL科技 (000100) FY2025 and 中金公司 (601995) FY2025 state whole yuan under
                # `单位：元` / `单位：人民币元`. Never on yuan by default: a 千元 table whose unit
                # line is missed would read 1,000 times too small, where the default leaves it.
                # Whole unless the next fragment in its column continues it.
                following = next(
                    (c for n in range(k + 1, len(lines)) if (c := column(n, lo, hi))), []
                )
                if following and (_DIGITS.match(following[0]) or following[0][:1] in ",."):
                    out.append(fragment)
                else:
                    out.append(fragment + ".00")
            else:
                out.append(fragment)
        return out

    def is_a_row(k: int) -> bool:
        """A numbered line is a row when its cell holds a revenue figure: on the line itself
        (`(3)能源物流业务`), or between the borders around it across the name column (广州发展's
        `(1)燃煤发电及` is 6.8 pt above its figures, in a cell 27.8 pt tall). A heading sits between
        two tables, where no figure is, or in no cell a row could fill."""
        if column(k, name_end, rev_end):
            return True
        borders = [r.y for r in rules if r.x0 <= name_x <= r.x1]
        above = [b for b in borders if b > heights[k]]
        below = [b for b in borders if b < heights[k]]
        if not above or not below:
            return False
        lo, hi = max(below), min(above)
        return hi - lo <= _CELL_HEIGHT and any(
            lo < heights[n] < hi and column(n, name_end, rev_end) for n in range(len(lines))
        )

    for k, line in enumerate(lines):
        joined = "".join(i.s for i in line)
        y = heights[k]
        unit = _UNIT.search(joined)
        if unit is not None:
            scale = _SCALE[unit.group(1)]
            yuan_stated = unit.group(1) == "元"
        heading = next((h for h, _ in CN_TABLES if h in joined), None)
        table = None if heading is None else dict(CN_TABLES)[heading]
        if older:
            # A heading line of its own, never a phrase in prose.
            table = _older_axis(joined)
            heading = joined.strip() if table is not None else None
        if table is not None and table in read and joined.strip().endswith(heading or ""):
            # The heading of a table already read is another year's: 厦门钨业 restates 2024 on
            # the page after its 2025 tables (`2024 年（调整后）`, `2024 年（调整前）`), and
            # nothing after it is this year's. A table counts once its header is read, so a
            # section title naming it first (`(1). 主营业务分行业情况`) does not; and only a line
            # ending with the heading is one (`主营业务分行业情况的说明` is not).
            close()
            break
        if table is not None:
            close()
            axis = table
            opened_at = scale
            if not older:
                name_end = rev_end = cost_end = name_lo = 0.0
                name_hi = _NO_EDGE
                counts, costless = None, False
            continue
        if composition and _COMPOSITION_HEADING.match(joined):
            close()
            if composed:
                break  # another year's table, as for a mandated heading read twice
            axis, composing = _COMPOSITION_AXIS, True
            opened_at = scale
            name_end = rev_end = cost_end = name_x = name_lo = 0.0
            name_hi = _NO_EDGE
            counts, costless = None, False
            continue
        if not axis and headerless and older:
            opened = _header_axis(lines, k, heights)
            if opened is not None and opened not in read:
                axis, opened_at = opened, scale
        if not axis:
            continue
        if name_lo > 0 or name_hi < _NO_EDGE:
            # A TWO-UP PAGE PRINTS ANOTHER PAGE BESIDE THE TABLE: 上海家化 (600315) FY2017 sets its
            # cash-flow table and the notes under it at x 56-537, left of a segment table whose
            # names start at 659, and on the next page its region table at x 58-532 beside a cost
            # table at 657-1133. Read with the table, the other page's text joined its member
            # names, and a `说明` there ended the product table before its first row and the
            # region table after its second.
            line = [i for i in line if _end(i) > name_lo and i.x < name_hi]
            if not line:
                continue
            joined = "".join(i.s for i in line)
        if counts is not None:
            line = [
                i
                for i in line
                if not (
                    counts[0] < _end(i) <= counts[1]
                    and (_NUMERIC.match(i.s.strip()) or _DASHES.match(i.s.strip()))
                )
            ]
            if not line:
                continue
            joined = "".join(i.s for i in line)
        if older:
            found = _older_header(lines, k, heights)
            if found is not None and headerless:
                # A HEADER NAMES ITS OWN TABLE'S AXIS when no heading did: 上海友谊 (600827) FY2008
                # heads its tables `①、`/`②、`, so its region table's `地区 | 营业收入` header
                # follows the industry rows with nothing between them. A header of an axis
                # already read is another table of it (the `③、` list of the lines over 10%).
                own = _header_axis(lines, k, heights)
                if own is not None and own != axis:
                    if own in read:
                        close()
                        axis = ""
                        continue
                    axis = own
            if found is not None:
                close()
                read.add(axis)
                name_x, name_end, rev_end, cost_end, name_hi = found
                name_lo = max(0.0, name_x - (name_end - name_x))
                header_y = y
                # A UNIT IN THE HEADER IS THIS TABLE'S, and wins over one stated above it: of 142
                # CNINFO splits stored under 10 m yuan after the history walk (2026-11-26), the
                # older ones state `（万元）` here and nowhere a `单位` line reaches. The header
                # block runs from 15 pt above the labels' line down to the first row (002020 sets
                # its four header lines over 31 pt, the unit 15.6 pt under the revenue label).
                for n in range(max(0, k - 3), min(len(lines), k + 8)):
                    if heights[n] > y + 15:
                        continue
                    if heights[n] < y - 30 or (n > k and column(n, name_end, rev_end)):
                        break
                    stated = _HEADER_UNIT.search(
                        "".join(i.s for i in lines[n] if _end(i) > name_end)
                    )
                    if stated is not None:
                        scale = opened_at = _SCALE[stated.group(1)]
                        break
                continue
            if (
                header_y is not None
                and abs(y - header_y) <= 15
                and not column(k, name_end, rev_end)
                and re.sub(r"\s", "", "".join(i.s for i in line if _end(i) <= name_end))
                in _OLDER_NAME_HDR | {""} | (_SUB_COLUMN if headerless else frozenset())
            ):
                # The header's other lines (`分产品`, `润率(%)`), which hold no figure and no name.
                # Not a row set close under a one-line header: 大同煤业's region table puts `国内`
                # 13.6 pt below it.
                continue
            if rows and any(_labelled(i, h) for i in line for h in OLDER_REV_HDR):
                # A row of labels that is no header, after this table's rows: the next table
                # (太钢不锈's shares by industry and product, `主营业务收入 | 主营业务利润`). Before
                # any row it is the header's upper line: 永新股份 labels its growth columns
                # `营业收入` / `比上年增`, 15.6 pt above the line holding `分产品`.
                close()
                axis = ""
                continue
            if _RELATED_MEMO.match(joined.strip()):
                continue  # `其中：关联交易 0`, a memo under a row (永新股份 002014): no member
            group_row = _GROUP_NOTE.sub("", _label(tidy_member_name(joined)))
            if rev_end and group_row in GROUPS and not column(k, name_end, cost_end):
                # The combined table's `分行业` and `分产品` rows (大同煤业 601001 FY2010).
                close()
                axis = GROUPS[group_row] or ""
                continue
        if rev_end and (
            _TABLE_ENDS.search(joined)
            or (composing and _COMPOSITION_ENDS.search(joined))
            or (_NUMBERED.match(joined) and not is_a_row(k))
            or (older and _OLDER_SECTION.match(joined) and not is_a_row(k))
            or (headerless and _CIRCLED_SECTION.match(joined) and not is_a_row(k))
            or (
                headerless
                and (_UNPUNCTUATED_SECTION.match(joined) or _NOTE.match(joined))
                and not is_a_row(k)
            )
            # A ROW OF LABELS OVER THE MONEY COLUMNS is the next table's header (华锦's
            # `产品名称 | 销售收入 | 销售成本`, then `项目 | 本年末 | 上年末`): with no heading to
            # bound a headerless table, nothing else stops its figures falling in this one's.
            or (
                headerless
                and bool(rows)
                and not column(k, name_end, rev_end)
                and any(_CJK.search(i.s) and _end(i) > name_end and i.x < cost_end for i in line)
            )
            # A NOTE UNDER THE TABLE ends it in every form, not only a headerless one: too short to
            # cross the columns as prose, `注：2025…` was joined onto the last row's name
            # (`其他地区注：2025`, `商品及其他注：2、2015年度…`). A lone marker beside a name
            # (`注`, `注1`) is no note, and a row's own cell holds its revenue.
            or (_NOTE.match(joined) and not _NOTE_ONLY.match(joined.strip()) and not is_a_row(k))
            # In the NAME column only: a growth column's header prints `（%）` too (大同煤业 sets
            # `(%)` on a line of its own, 18 pt under its header).
            or (
                older
                and _INDICATOR_ROW.search("".join(i.s for i in line if _end(i) <= name_end + 1))
                is not None
            )
            # PROSE ENDS A TABLE: text set from the name column across to the next label (the cost
            # label, or the composition table's share label) is no name, which stays in its cell.
            # 中国中铁 (601390) follows its regions with a note and its review of each line, whose
            # figures (`5,928.32` 亿元) fell in the money columns; 华大基因 (300676) FY2020 and
            # 翰宇药业 (300199) follow their composition tables with notes. What starts right of
            # the name column is not prose: the last column's own text (`增加 0.44 个百分点`), a
            # page footer (`第 15 页 / 共 202 页`), and a column header repeated where the table
            # runs onto the next page (粤高速, its `金额 占营业收入比重` between two regions).
            or any(_CJK.search(i.s) and i.x < name_end and _end(i) > rev_end for i in line)
        ):
            close()
            axis = ""
            composing = False
            continue

        if composing:
            if not rev_end:
                # The amount column's label, and the share column's beside it, which a narrow
                # table sets over two lines (`占营业收入` 6 pt above `金额`, `比重` 6 pt below).
                # This year's columns come first, so the FIRST amount label is this year's, set as
                # one item or letter-spaced over several (`_label_starts`).
                if not _label_starts(line, AMOUNT_HDR):
                    continue
                header_lines = [
                    n
                    for n in range(max(0, k - 3), min(len(lines), k + 4))
                    if abs(heights[n] - y) <= 15
                ]
                # THE LEFTMOST AMOUNT LABEL IN THE HEADER BLOCK, not on this line: 舒泰神 (300204)
                # FY2023 sets this year's `金额` 3.3 pt below the line holding last year's, so the
                # line met first named only last year's column (measured 2026-11-22).
                amount_x = min(x for n in header_lines for x in _label_starts(lines[n], AMOUNT_HDR))
                share = [
                    x
                    for n in header_lines
                    for x in _label_starts(lines[n], SHARE_HDR, prefix=True)
                    if x > amount_x
                ]
                if share:
                    close()
                    composed = True
                    name_end, rev_end = amount_x, min(share)
                    cost_end = rev_end  # no cost column
                continue
            # A group row is the label alone on its line, wherever it is set: in the name column,
            # or centred across the table (9900003433's `分行业` at x 283).
            label = _single(
                _GROUP_NOTE.sub("", _label(tidy_member_name("".join(i.s for i in line))))
            )
            if label in GROUPS or _GROUP.match(label):
                # A group the reader does not read as a split (`GROUPS` maps it to None, or it is
                # unknown) keeps its rows as figures, on an axis named by its label.
                close()
                group = GROUPS.get(label)
                axis = group or f"cninfo:{label}"
                if group is None:
                    kept_axes.add(axis)
                continue
            if not name_x:
                first = next((i for i in line if _end(i) <= name_end and i.s.strip()), None)
                if first is not None:
                    name_x = (first.x + _end(first)) / 2
            # A NEGATIVE CELL SET ON SEVERAL LINES CAN CARRY ITS SIGN ON A LINE OF ITS OWN:
            # 9900004624's `合并抵消` is `-` / `6,587,672,187.0` / `4`, the minus at the cell's
            # right edge on a line holding nothing else of the row (its share, -10.04%, is on the
            # figure's line). An empty cell's dash is on its row's line, beside the name: that row
            # has no revenue this year, and its name is no other row's.
            in_amount = [i for i in line if name_end < _end(i) <= rev_end]
            if len(in_amount) == 1 and in_amount[0].s.strip() in _MINUS and not rev.open:
                if any(_end(i) <= name_end for i in line):
                    continue
                negate = True

        name_h = None if composing else next((i for i in line if i.s.strip() in NAME_HDR), None)
        rev_h = next(
            (i for i in line for h in REV_LABELS if _labelled(i, h) or _unit_labelled(i, h)), None
        )
        cost_h = next(
            (i for i in line for h in COST_LABELS if _labelled(i, h) or _unit_labelled(i, h)), None
        )
        if name_h is None and not composing and rev_h is not None and cost_h is not None:
            # THE NAME LABEL ON ANOTHER LINE OF THE HEADER: 中国石化 (600028) FY2025 centres
            # `分行业` 11 pt below the line holding `营业收入（人` and `营业成本（人`, whose cells
            # run onto a second line (`民币百万元）`). Only left of the revenue label, and only
            # where nothing between them names revenue: 海汽集团 (600676) FY2025 heads its values
            # `主营业务收入` on the `分行业` line, and the `营业收入` above heads
            # `营业收入比上年增减`, which opened the table on the changes and read every figure as
            # part of a name. NEVER THE OLDER FORM'S `分行业或分产品` set over two lines (北京医疗
            # 600055 FY2007: `分行业或` above, `分产品` below): read here, its industry table
            # stopped the older forms, which also read the region table printed before it.
            rev_x = rev_h.x
            near = [
                n for n in range(max(0, k - 3), min(len(lines), k + 4)) if abs(heights[n] - y) <= 15
            ]
            split_label = any(j.s.strip().startswith("分行业或") for n in near for j in lines[n])
            name_h = next(
                (
                    i
                    for n in near
                    if n != k and not split_label
                    for i in lines[n]
                    if i.s.strip() in NAME_HDR
                    and _end(i) <= rev_x
                    and not any("收入" in j.s for j in lines[n] if _end(i) <= j.x < rev_x)
                ),
                None,
            )
        #: The region label's left and right edges, on a line of the header block.
        region: tuple[float, float] | None = None
        block: list[TextItem] = []
        if axis == _REGION_AXIS and read and not composing and rev_h is None and cost_h is None:
            # IN THE OLDER FORM'S WORDS: 江西铜业 (600362) FY2013 heads its regions `地区 |
            # 主营业务收入 | 主营业务收入比上年增减（％）` on the page after an industry table this
            # form reads; the older forms read it while this form read nothing, and once the
            # industry table read here (whole yuan) they no longer ran.
            rev_h = next((i for i in line if _labelled(i, _OLDER_REV_HDR)), None)
        if axis == _REGION_AXIS and read and not composing and rev_h is not None and cost_h is None:
            # A REGION TABLE WITH NO COST COLUMN: 华能国际 (600011) FY2012 heads its regions
            # `地区 | 营业收入 | 营业收入比上年增减（％）`; its revenue column runs to the next
            # label. A securities firm's (长江证券 (000783) FY2016) sets `地区` on the line above,
            # letter-spaced by some (西部证券 FY2025, `地 区`), and a count of its branches
            # (`营业部数量`) before the revenue. Only in a report whose tables this form already
            # reads: a row read here stops the older forms' reading, so an older report must read
            # nothing here (大同煤业).
            near = [
                n for n in range(max(0, k - 3), min(len(lines), k + 4)) if abs(heights[n] - y) <= 15
            ]
            block = [i for n in near for i in lines[n]]
            for n in near:
                left = [i for i in lines[n] if _end(i) <= rev_h.x and i.s.strip()]
                if left and re.sub(r"\s", "", "".join(i.s for i in left)) in REGION_NAME_HDR:
                    region = (min(i.x for i in left), max(_end(i) for i in left))
                    break
        if region is not None and rev_h is not None:
            beyond = [i.x for i in line if i.x > rev_h.x and not _NUMERIC.match(i.s.strip())]
            if beyond and axis in read and rows:
                # THE HEADER REPEATED WHERE THE TABLE RUNS ONTO THE NEXT PAGE (华西证券 FY2017,
                # page 41): the table stays open, and the header's lines above it (`2017年`,
                # `地区`) are no name of the row before the break (`湖北年地区`).
                names = [(ny, t) for ny, t in names if ny >= rows[-1].bottom]
                continue
            if beyond:
                close()
                read.add(axis)
                name_end, rev_end = rev_h.x, min(beyond)
                cost_end = rev_end
                name_x = (region[0] + region[1]) / 2
                name_lo = max(0.0, name_x - (name_end - name_x))
                name_hi = rev_end + _GUTTER
                between = [
                    i.x
                    for i in block
                    if region[1] < i.x < rev_h.x and not _NUMERIC.match(i.s.strip())
                ]
                counts = (min(between), rev_h.x) if between else None
                costless = True
                cost_metric = "cost_of_revenue"
                continue
        if name_h is not None and rev_h is not None and cost_h is not None:
            close()
            read.add(axis)
            counts, costless = None, False
            name_end, rev_end = rev_h.x, cost_h.x
            expenditure = any(
                _labelled(cost_h, h) or _unit_labelled(cost_h, h) for h in EXPENDITURE_LABELS
            )
            cost_metric = "operating_expenses" if expenditure else "cost_of_revenue"
            # A UNIT IN THE REVENUE LABEL'S OWN CELL is this table's: 中国石化 states
            # `营业收入（人民币百万元）` there, over two lines, and nowhere a `单位` line reaches.
            cell = "".join(
                i.s
                for n in range(max(0, k - 3), min(len(lines), k + 4))
                if abs(heights[n] - y) <= 15
                for i in lines[n]
                if rev_h.x - 2 <= i.x < cost_h.x
            )
            stated = _CELL_UNIT.search(cell)
            if stated is not None:
                scale = opened_at = _SCALE[stated.group(1)]
            name_x = (name_h.x + _end(name_h)) / 2
            # The name column is no wider to the left of its label's centre than to the right of
            # it, up to where the revenue label starts: a label set at the column's left edge
            # bounds nothing, and one centred in it bounds the column at its own left edge.
            name_lo = max(0.0, name_x - (name_end - name_x))
            # The header is often set on several lines, labels centred in their cells: 嘉泽's
            # `毛利率` sits 6.5 pt above the line holding the others, so the next label is looked
            # for across the header block, or the cost column would reach a column too far.
            block = [
                i
                for n in range(max(0, k - 3), min(len(lines), k + 4))
                if abs(heights[n] - y) <= 15
                for i in lines[n]
            ]
            # Not the table's own title: 茅台 centres `主营业务分行业情况` 15.0 pt above the header,
            # at x 276.8, inside the cost column, whose right-aligned cells end at 291.2.
            beyond = [
                i.x
                for i in block
                if i.x > cost_h.x
                and not _NUMERIC.match(i.s.strip())
                and not any(title in i.s for title, _ in CN_TABLES)
            ]
            cost_end = min(beyond) if beyond else cost_h.x + (cost_h.x - rev_h.x)
            # The table is read from its name column to its cost column, and another page set
            # beside it starts a gutter further on (`_GUTTER`). Its own later columns (margin,
            # changes) are never read.
            name_hi = _end(cost_h) + _GUTTER
            continue
        if not rev_end:
            continue
        if costless and any(
            _CJK.search(i.s) and not _YEAR_LABEL.match(i.s) and name_end < _end(i) <= rev_end
            for i in line
        ):
            # A LABEL IN THE REVENUE COLUMN IS ANOTHER TABLE'S HEADER: 山东海化 (600229) FY2014
            # follows its two regions with its provinces under `主营业务收入 | 主营业务成本 |
            # 毛利率`, no heading the reader knows, and read on as regions they named rows
            # `2014年产品销售省市及地区主营业务收入山东890,581,230.48`. No row of a region table
            # sets words there. What the break between the two set below the last row goes too.
            if rows:
                names = [(ny, t) for ny, t in names if ny >= rows[-1].bottom]
            close()
            axis, counts, costless = "", None, False
            name_end = rev_end = cost_end = name_lo = 0.0
            name_hi = _NO_EDGE
            continue

        here = [s for s in (i.s.strip() for i in line if _end(i) <= name_end) if s]
        # A line of figures alone is no name: a chart's labels below a table (上海家化's `0.24`,
        # `14.39`) or a page number.
        if here and not _PAGE_NUMBER.match("".join(here)) and not _NUMERIC.match("".join(here)):
            names.append((y, "".join(here)))
        in_rev = settle(column(k, name_end, rev_end), k, name_end, rev_end, rev.text)
        in_cost = settle(column(k, rev_end, cost_end), k, rev_end, cost_end, cost.text)
        if (in_rev or in_cost) and top is None:
            top = y
        cost_value = cost.take(in_cost)
        if owed:
            if cost_value is not None and rows and rows[-1].bottom - y < 16:
                rows[-1].cost = _scaled(cost_value, scale)
                cost_value = None
            if cost_value is not None or not cost.open:
                owed = False
        if cost_value is not None:
            cost_held = cost_value
        revenue = rev.take(in_rev)
        if revenue is None:
            continue
        if negate:
            revenue, negate = -abs(revenue), False
        rows.append(
            _Row(
                axis=axis,
                revenue=_scaled(revenue, scale),
                cost=None if cost_held is None else _scaled(cost_held, scale),
                top=top if top is not None else y,
                bottom=y,
                names=[],
                kept=axis in kept_axes,
                cost_metric=cost_metric,
            )
        )
        owed = cost_held is None and cost.open
        if not owed:
            cost = _Column()
        cost_held, top = None, None
        if (counts is not None or costless) and _GRAND_TOTAL.match("".join(here)):
            close()
            axis, counts, costless = "", None, False
            name_end = rev_end = cost_end = name_lo = 0.0
            name_hi = _NO_EDGE
    close()

    out: list[CnSegmentRow] = []
    for table_rows, name_lines, x, table_scale in tables:
        borders = sorted({round(r.y, 1) for r in rules if r.x0 <= x <= r.x1})
        headings: list[tuple[float, str]] = []
        for y, text in name_lines:
            if not table_rows:
                break
            best = _holding_row(table_rows, y, borders)
            if best is not None:
                table_rows[best].names.append((y, text))
            elif _HEADING.search(tidy_member_name(text)):
                headings.append((y, _label(tidy_member_name(text))))
        named = [
            (
                tidy_member_name(
                    "".join(
                        t
                        for _, t in sorted(r.names, key=lambda n: -n[0])
                        # A NOTE MARKER SET AS A LINE OF ITS OWN in the name column (上海石化
                        # FY2023's `注` beside its refined products, 中国建筑 FY2025's beside
                        # `境外`, which was stored as `注境外`): never a name, in any table.
                        if not _NOTE_ONLY.match(t.strip())
                    )
                ),
                r,
            )
            for r in table_rows
        ]
        if table_rows and table_rows[0].axis == _COMPOSITION_AXIS:
            # The composition table's own total (`营业收入合计`), above its first group: what
            # each group is a split of. A row there that is no total belongs to no group.
            out.extend(
                CnSegmentRow(
                    r.axis, n, r.revenue, None, stated_total=True, cost_metric=r.cost_metric
                )
                for n, r in named
                if _TOTAL.search(n)
            )
            continue
        if table_rows and table_rows[0].kept:
            out.extend(
                CnSegmentRow(r.axis, n, r.revenue, r.cost, kept=True, cost_metric=r.cost_metric)
                for n, r in named
                if n and not _TOTAL.search(n)
            )
            continue
        if headerless:
            # A FIGURE IN A NAME IS A FIGURE SPLIT ACROSS THE NAME COLUMN: 云南铝业 (000807) FY2010
            # sets `3,192,152,336` as `3,1` and `92,152,336`, so every value read is a fragment and
            # the fragments reconcile to their own sum. The table is not read.
            if any(_FIGURE_IN_NAME.search(n) for n, _ in named):
                continue
            named = [(_headerless_name(n), r) for n, r in named]
            # A FUSED NAME MEANS THE TABLE'S BOUNDS ARE WRONG, and its other rows are suspect too
            # (`_FUSED_NAME`). And a geography table listing business lines is no geography table
            # (民生银行 (600016) FY2009 follows its regions with `按业务种类划分的分部经营业绩`).
            if any(
                _FUSED_NAME.search(n) or (r.axis == "cninfo:分地区" and n.endswith("业务"))
                for n, r in named
            ):
                continue
        kept = _without_restated_totals([(n, r) for n, r in named if n], headings)
        if composition:
            # A group IS the company's total, so an `其中：` with no row above it in the group is
            # a part of the group, not an orphan: 安科生物 heads its regions `国内销售：` and
            # prints the first `其中：华东（不含安徽）`, which otherwise stood in no split.
            kept = [replace(r, parent=None) if r.parent == "" else r for r in kept]
        out.extend(_nested(kept, step=0.01 * table_scale))
    return out


#: A minus sign set as an item of its own.
_MINUS = ("-", "\uff0d", "\u2014", "\u2013")  # -, full-width, em and en dash
#: How close two items must be to be one figure: flush, either side (Yunda's gaps are ±0.06 pt).
_FLUSH = 1.0


def _joined(line: list[TextItem]) -> list[TextItem]:
    """A line with each figure set in pieces joined into one item.

    MEASURED 2026-11-16 ON THE COMPOSITION TABLES, two ways a figure arrives in pieces, each piece
    flush against the next:
    - AN ELIMINATION'S SIGN AS AN ITEM OF ITS OWN (9900009032's `合并抵消`: `-`@140-143 then
      `41,775,760,323.65`@143-210). Read apart, the sign was an empty cell and the figure positive,
      or the sign fell in the name column and the member was named `合并抵消-`; either way the
      elimination was added where the filing subtracts it.
    - EVERY DIGIT GROUP AS AN ITEM (9900002261, Yunda: `48` `,` `543` `,` `032` `,` `234` `.` `43`).
      A cell is placed by where it ends, and the first groups end left of the amount label, so
      they were read as part of the name and the amount as 32,234.43.

    Only pieces that still make a figure join, so a cell beside its neighbour stays two. An empty
    cell's dash stands alone, apart from any figure, and stays."""
    out: list[TextItem] = []
    for item in line:
        prev = out[-1] if out else None
        text = item.s.strip()
        if prev is not None and prev.end is not None and _NUMERIC.match(text):
            before = prev.s.strip()
            if abs(item.x - prev.end) <= _FLUSH and (
                before in _MINUS
                or (
                    _NUMERIC.match(before)
                    and (_PREFIX.match(before + text) or _COMPLETE.match(before + text))
                )
            ):
                joined = ("-" if before in _MINUS else before) + text
                out[-1] = TextItem(joined, prev.x, item.y, item.end)
                continue
        out.append(item)
    return out


#: How far apart two glyphs of one letter-spaced label may be set: an em.
_LABEL_GAP = 12.0


def _label_starts(line: Sequence[TextItem], label: str, *, prefix: bool = False) -> list[float]:
    """Where each occurrence of a header label starts on its line, in x order: set as one item,
    or LETTER-SPACED, one glyph per item.

    16 of the 22 Shenzhen reports that served last year's figures as this year's print this
    year's `金额` as `金` and `额` (x 167.3 and 176.3, flush) beside last year's `金额` as one
    item (x 326.7), measured 2026-11-22 (鱼跃 002223, 奥赛康 002755 among them). Looking for
    the label as one item found last year's column, so this year's amount and share fell into
    the name column (`其他业务16,327,089.580.36%`) and last year's amount was read as the
    revenue. With `prefix`, the joined glyphs need only start with `label` (`占营业收入比重` for
    `占营业`).
    """
    starts: list[float] = []
    for n, first in enumerate(line):
        text, end = "", first.x
        for item in line[n:]:
            piece = item.s.strip()
            if not piece:
                continue
            if text and item.x - end > _LABEL_GAP:
                break
            text += piece
            end = _end(item)
            if text.startswith(label) if prefix else text == label:
                if not starts or first.x > starts[-1]:
                    starts.append(first.x)
                break
            if not label.startswith(text):
                break
    return starts


def _label_spans(line: Sequence[TextItem], label: str) -> list[TextItem]:
    """Each occurrence of a header label on its line, as one item spanning it: an item that is the
    label (`_labelled`), or the label set glyph by glyph (`_label_starts`), from where its first
    glyph starts to where its last ends."""
    spans = [i for i in line if _labelled(i, label)]
    for start in _label_starts(line, label):
        if any(abs(s.x - start) < 0.5 for s in spans):
            continue
        text, end = "", start
        for item in (i for i in line if i.x >= start - 0.5):
            text += item.s.strip()
            end = _end(item)
            if text == label:
                break
        spans.append(TextItem(label, start, line[0].y, end))
    return sorted(spans, key=lambda i: i.x)


def _unit_labelled(item: TextItem, label: str) -> bool:
    """A header item that is the label followed by its unit in brackets: `营业收入（人` (中国石化
    sets `营业收入（人民币百万元）` over two lines of its cell). Only the bracket may follow, so
    `营业收入比上年增减` is still not the revenue label."""
    text = item.s.strip()
    return text.startswith(label + "（") or text.startswith(label + "(")


def _labelled(item: TextItem, label: str) -> bool:
    """A header item that IS the label, or starts with it as a word: 中科软's FY2025 header sets
    `营业成本 毛利率` as one run (pdf.js kept the two apart), and a column is placed by where its
    label starts, which is where the run starts. Never a label inside a run (`）营业收入` belongs
    to the growth column)."""
    text = item.s.strip()
    return text == label or text.startswith(label + " ")


def _without_restated_totals(
    rows: Sequence[tuple[str, _Row]], headings: Sequence[tuple[float, str]] = ()
) -> list[CnSegmentRow]:
    """A table's rows less the totals that restate rows above them.

    A TOTAL IS DROPPED ONLY WHEN IT RESTATES ROWS: kept, it is summed as a segment beside its own
    parts. But a subtotal can be the only row its group has: 中信建投 lists 北京市…其他地区, 小计,
    公司本部, 境内小计, 境外小计, 合计, and 境外 exists only as `境外小计`. So a total equal to the
    rows since the previous one, or to every row above it, goes; a NAMED total that restates nothing
    is that group's own row, named without the `小计`/`合计` (哈投 prints `热电业务合计` above its
    parts, which `_nested` gives it); an unnamed total that restates nothing (`合计`, `总计`) goes.

    TWO LABELS STATE HOW A ROW ADDS UP, and both readers had ignored them (measured 2026-11-15 over
    700 reports):
    - `减：` ("less") is a deduction, printed positive by some filers and negative by others: 南方
      出版传媒 lists 小计 12,222,732,795.17, `减：内部抵销数` 3,803,338,513.45, and 合计
      8,419,394,281.72. Summed as printed, the split was 16.03 bn, a figure the filing never states.
      It is stored negative, named without the `减：` its sign now carries, as SEC's elimination
      members are.
    - `其中：` ("of which") is part of the row above it, not a row beside it: a child of that row,
      out of every sum at the table's own level. Flat, it double-counts, it stops a 合计 restating
      the real rows from matching (so the total was kept as a segment), and four of them named
      `其中：手续费及佣金收入` under four parents in one table share a key, which fails the upsert.
      After a subtotal that restates rows, it belongs to that subtotal's group, which has no row:
      it is kept, under no parent, and summed nowhere.

    A GROUP HEADING IS A PARENT ROW WITHOUT FIGURES. 湘财 sets `证券业：` and `实业：` in rows of
    their own, each over a run of products closed by a `小计` restating them, and both runs carry
    an `其他`: flat, the two shared a key and the writer kept one. A `小计` that restates the rows
    since the last one, under a heading set above the first of them, becomes that heading's row
    with the subtotal's figures, and the rows its children.
    """
    out: list[CnSegmentRow] = []
    since: list[CnSegmentRow] = []
    above: list[CnSegmentRow] = []
    parent: str | None = None
    run_start, run_heading = 0, ""
    floor = float("inf")  # the bottom of the row before this one: a heading sits between the two
    stated_from = 0  # where the rows since the last stated total start in `out`
    gross: CnSegmentRow | None = None  # the last stated total, when it restates the rows above it
    for name, row in rows:
        if not since:
            run_start = len(out)
            run_heading = next(
                (t for y, t in sorted(headings, key=lambda h: h[0]) if row.top < y < floor), ""
            )
        floor = row.bottom
        if _OF_WHICH.match(name):
            part = CnSegmentRow(
                row.axis,
                _label(name),
                row.revenue,
                row.cost,
                parent=parent or "",
                cost_metric=row.cost_metric,
            )
            out.append(part)
            since.append(part)
            above.append(part)
            continue
        total = _TOTAL.search(name)
        if total is None:
            revenue, cost = row.revenue, row.cost
            less = _LESS.search(name)
            if less is not None:
                name = name[less.end() :].strip() or name
                revenue = -abs(revenue)
                cost = None if cost is None else -abs(cost)
            name = _label(name)
            kept = CnSegmentRow(row.axis, name, revenue, cost, cost_metric=row.cost_metric)
            out.append(kept)
            since.append(kept)
            above.append(kept)
            parent = name
            continue
        parent = None
        group = _label(name[: total.start()].strip()) if total.start() else ""
        restates_since, restates_above = (_restates(part, row.revenue) for part in (since, above))
        word = total.group(1) or "合计"  # `营业收入` alone is an unnamed total
        if _NET.fullmatch(group):
            # THE NET TOTAL, NAMED FOR THE DEDUCTION ABOVE IT: 600987 (航民股份) FY2010 prints
            # its industries, `小 计` 2,736,583,582.34, `抵销` 495,784,604.13 and `抵销后小计`
            # 2,240,798,978.21. Read as a group's own row, `抵销后` was a member beside the parts
            # it nets, and the industry split was served at more than twice the revenue.
            group, word = "", "合计"
        if restates_since and run_heading and word == "小计":
            run = out[run_start:]
            del out[run_start:]
            heading = CnSegmentRow(
                row.axis, run_heading, row.revenue, row.cost, cost_metric=row.cost_metric
            )
            out.append(heading)
            out.extend(
                r if r.parent not in (None, "") else replace(r, parent=run_heading) for r in run
            )
            above = [r for r in above if r not in run] + [heading]
        elif not group and word in ("合计", "总计"):
            out, above, stated_from = _eliminations_deducted(
                out, above, stated_from, gross, row.revenue
            )
            stated = CnSegmentRow(
                row.axis,
                name,
                row.revenue,
                row.cost,
                stated_total=True,
                cost_metric=row.cost_metric,
            )
            level = [r.revenue for r in out[stated_from:] if r.parent is None]
            gross = stated if level and _near(_add_in_order(level), row.revenue) else None
            out.append(stated)
            stated_from = len(out)
        elif group and not (restates_since or restates_above):
            # A named total restating nothing is its group's own row: 中信建投's `境外小计`, and
            # 哈投's `热电业务合计` printed above its parts (which `_nested` then gives it).
            kept = CnSegmentRow(row.axis, group, row.revenue, row.cost, cost_metric=row.cost_metric)
            out.append(kept)
            above.append(kept)
            parent = group
            since = [kept]
            continue
        since = []
    return out


#: An elimination row: `内部抵消`, `内部抵销数`, `合并抵消`, `分部间抵销`, `公司内抵销`.
_ELIMINATION = re.compile(r"抵[消销]")
#: What a total net of the eliminations is named before its `小计`/`合计`: `抵销后小计`, and
#: `抵消合计` with no `后` (600395, 盘江股份, FY2014, after `合计` and `内部抵消`). Matched whole
#: and only before a total's word, so an elimination row named `抵消` alone stays a row: 25 of the
#: 26 such members across the gate were real eliminations (2026-12-13).
_NET = re.compile(r"抵[消销]后?")


def _near(total: float, value: float) -> bool:
    """Whether two sums agree within the tolerance a reconciliation uses."""
    return abs(total - value) <= TOLERANCE_FRACTION * max(1.0, abs(value))


def _eliminations_deducted(
    out: list[CnSegmentRow],
    above: list[CnSegmentRow],
    stated_from: int,
    gross: CnSegmentRow | None,
    total: float,
) -> tuple[list[CnSegmentRow], list[CnSegmentRow], int]:
    """The rows with each ELIMINATION PRINTED POSITIVE stored negative, where the table's own
    arithmetic deducts it; and `stated_from` moved past any gross total that leaves `out`.

    Some tables print the elimination as a positive number between the gross figure and the net
    total. 南方出版传媒 labels it `减：` (handled in `_without_restated_totals`); others do not:
    - 600229 (城市传媒) FY2018 prints its products, then 小计 2,791,761,378.90, `内部抵消数`
      676,484,225.21 and 合计 2,115,277,153.69. The members sum to the 小计, not the 合计, so none
      reconciled; read with `小计：` as a member beside its parts, the split was served double.
    - 600138 (中青旅) FY2006 prints its regions, then `合 计` 2,884,653,681.82, `内部抵消`
      18,846,067.25 and `总 计` 2,865,807,614.57. The gross `合计` is a stated total too, and as
      the largest it became the target, so the industry split, summing exactly to 2,865.81 m,
      stayed unplaced.

    A positive elimination is deducted only when the arithmetic says so: the rows since the last
    stated total, less the eliminations among them, equal this total. Or, when nothing but
    eliminations follows a gross total that restates the rows above it, that gross total less them
    equals this one; the gross total then goes, as a subtotal restating its rows does. Printed as
    an addition the figure cannot satisfy both, so nothing a filer adds is ever subtracted."""
    since = out[stated_from:]
    level = [r for r in since if r.parent is None]
    eliminations = [r for r in level if _ELIMINATION.search(r.name) and r.revenue > 0]
    if not eliminations:
        return out, above, stated_from
    deducted = _add_in_order(r.revenue for r in eliminations)
    parts = [r for r in level if not any(r is e for e in eliminations)]
    drop: CnSegmentRow | None = None
    if parts:
        if not _near(_add_in_order(r.revenue for r in parts) - deducted, total):
            return out, above, stated_from
    elif gross is None or not _near(gross.revenue - deducted, total):
        return out, above, stated_from
    else:
        drop = gross
    negated = {
        id(r): replace(r, revenue=-r.revenue, cost=None if r.cost is None else -abs(r.cost))
        for r in eliminations
    }
    out = [negated.get(id(r), r) for r in out if r is not drop]
    above = [negated.get(id(r), r) for r in above if r is not drop]
    return out, above, stated_from - (drop is not None)


def _restates(rows: Sequence[CnSegmentRow], value: float) -> bool:
    """Whether a total equals these rows: summed as printed, or at the table's own level once the
    parts that sum to a row above them are set aside (a named subtotal after a nested run)."""
    if not rows:
        return False

    def near(total: float) -> bool:
        return abs(total - value) <= 0.005 * max(1.0, abs(value))

    printed = [r.revenue for r in rows if r.parent is None]
    level = [r.revenue for r in _nested(list(rows)) if r.parent is None]
    return near(_add_in_order(printed)) or near(_add_in_order(level))


#: A name line ending in a colon (`证券业：`) heads the rows below it.
_HEADING = re.compile(r"[:：]$")
#: How far below a parent its children may run.
_MAX_CHILDREN = 15


def _label(name: str) -> str:
    """A member's name without the colon a heading-style label ends with (`证券业：`), the number
    a filer gives its rows (`(1)燃煤发电及供热业务`) or the `其中：` a first part carries
    (中远海控's `其中：美洲地区`, its other regions unlabelled): the name is the upsert key, the
    parent says what `其中` said, and a row numbered or labelled one year and not the next is the
    same business."""
    return _NUMBERED.sub("", _OF_WHICH.sub("", name.rstrip(":："))).strip() or name


def _nested(rows: list[CnSegmentRow], step: float = 0.01) -> list[CnSegmentRow]:
    """Rows that sum to the row above them, as that row's children.

    MEASURED 2026-11-15: 13 of 349 reports with a table nest one level in it, the parent row first
    and its parts below it, with no label beyond, at most, a `其中：` on the first. 中远海控's
    geography lists 集装箱航运业务 210,731,494,147.06 and then 美洲, 欧洲, 亚太, 中国大陆 and 其他
    国际 summing to it, then 码头业务 and its four regions. Flat, that table is counted twice; and
    as the largest sum it became the TARGET, so the double count was served as a split while the
    true business split could not reconcile.

    The test is the table's own arithmetic, as for a subtotal written first: a row followed by two
    or more rows summing to it to the fen, or by one carrying the same figures: a business whose
    only line is its interest income (江海证券's `信用业务` and `利息收入`, both 277,448,891.47), or
    one listed again as its only product (广电网络's `其他业务`). Two sibling segments equal to the
    fen are not a thing real tables hold. A row already given a parent by its `其中：` label stays
    a candidate, so the label and the arithmetic agree.
    """
    out = list(rows)
    for i in reversed(range(len(out))):  # the inner level first: 哈投 nests twice
        head = out[i]
        if not head.revenue or head.stated_total:
            continue
        total = 0.0
        taken: list[int] = []
        inside: set[str] = set()
        for k in range(i + 1, len(out)):
            part = out[k]
            if part.stated_total:
                break
            if part.parent in inside:  # a part of a part: counted in its parent already
                continue
            if part.parent not in (None, "", head.name) or len(taken) == _MAX_CHILDREN:
                break
            total += part.revenue
            taken.append(k)
            inside.add(part.name)
            # Each printed figure is rounded to its last digit (`step`: a fen, or 0.01 万元), so
            # the parts may miss their parent by half a step each: 中国电影's regions 1-7 sum to
            # 4,746,459,154.20 under `一、国内` 4,746,459,154.21.
            if abs(total - head.revenue) <= step * (len(taken) + 1) / 2 + 1e-6 and (
                len(taken) >= 2 or (part.revenue == head.revenue and part.cost == head.cost)
            ):
                for t in taken:
                    out[t] = replace(out[t], parent=head.name)
                break
    return out


def _band(y: float, borders: Sequence[float]) -> tuple[float, float] | None:
    """The two borders around `y`, or None outside the drawn table."""
    above = [b for b in borders if b > y]
    below = [b for b in borders if b < y]
    if not above or not below:
        return None
    return (max(below), min(above))


def _holding_row(rows: Sequence[_Row], y: float, borders: Sequence[float]) -> int | None:
    """The row a name line at `y` belongs to: the one whose cell holds it where borders are drawn,
    else the nearest within reach, the upper on a tie."""
    band = _band(y, borders)
    if band is not None:
        sharing = [n for n, r in enumerate(rows) if _band(r.bottom, borders) == band]
        if sharing:
            return min(sharing, key=lambda n: (_distance(rows[n], y), n))
        if any(_band(r.bottom, borders) is not None for r in rows):
            return None  # a drawn cell with no figures in it: not a row's name
    best = min(range(len(rows)), key=lambda n: (_distance(rows[n], y), n))
    return best if _distance(rows[best], y) <= _NAME_REACH else None


def page_rules(document: object, index: int) -> list[Rule]:
    """The horizontal lines a page draws: paths no more than 2 pt high and at least 8 pt wide."""
    import pypdfium2 as pdfium
    import pypdfium2.raw as raw

    assert isinstance(document, pdfium.PdfDocument)
    page = document[index]
    try:
        out = []
        for obj in page.get_objects(max_depth=3):
            if obj.type != raw.FPDF_PAGEOBJ_PATH:
                continue
            left, bottom, right, top = obj.get_bounds()
            if top - bottom <= 2.0 and right - left >= 8.0 and not _clipped_away(raw, obj.raw):
                out.append(Rule((top + bottom) / 2, left, right))
        return out
    finally:
        page.close()


def _end(item: TextItem) -> float:
    """Where an item ends; a fixture that gives no end is read at its start."""
    return item.x if item.end is None else item.end


def unit_stated_last(items: Sequence[TextItem], default: int) -> int:
    """The scale of the last `单位：…` a page states, reading down it, else `default`.

    A UNIT LINE CAN END ONE PAGE AND ITS TABLE START THE NEXT: measured 2026-11-15 on 1225062013,
    `单位：万元` is the last line of page 38 and `主营业务分行业情况` opens page 39. Read from the
    table's page alone, every figure was taken as yuan, ten thousand times too small, by both the
    edge and this reader.

    READ BY LINE, NOT BY ITEM: a report can draw `单位：`, `（人民币）`, `万` and `元` as four items
    (000735 FY2011, measured 2026-11-26), and no one of them names a unit. Read item by item, the
    unit was lost and the table on the next page was stored in yuan, ten thousand times too small.
    Lines are the ~3 pt buckets `parse_segment_page` reads."""
    buckets: dict[int, list[TextItem]] = {}
    for item in items:
        buckets.setdefault(_js_round(item.y / 3), []).append(item)
    scale = default
    for _, line in sorted(buckets.items(), key=lambda kv: -kv[0]):
        for unit in _UNIT.finditer("".join(i.s for i in sorted(line, key=lambda i: i.x))):
            scale = _SCALE[unit.group(1)]
    return scale


def _scaled(value: float, scale: int) -> float:
    """A stated figure in yuan, rounded to the fen it was printed at: `75,846.29` 万元 is
    758,462,900.00, not 758,462,899.99999 from the float product."""
    return value if scale == 1 else round(value * scale, 2)


def fiscal_year_end_from(text: str) -> str | None:
    """The period a report covers, from its own title: `2025年年度报告` is the year to 2025-12-31.
    Read from the document, never from the announcement date (the following April).

    THE YEAR IS THE LAST PLAUSIBLE FOUR DIGITS OF THE RUN BEFORE `年年度报告`. A stock code runs
    into the year on older covers: 002053's FY2010 cover reads `0020532010年年度报告` and 600720's
    `6007202010`, and the first plausible window (`2053`, `2020`) filed twelve reports decades
    ahead of their publication (measured 2026-11-25). Not simply the last four digits either:
    中信建投's running header draws `2025` and then `025` over it, which pdfium reports as
    `2025025年年度报告`, and of its windows only `2025` is a year."""
    found = [(m.start(), m.group(1)) for m in _YEAR.finditer(text)]
    found += [
        (m.start(), "".join(_CN_DIGIT[c] for c in m.group(1))) for m in _CN_YEAR.finditer(text)
    ]
    for _, digits in sorted(found):
        for start in range(len(digits) - 4, -1, -1):
            year = int(digits[start : start + 4])
            if 1990 <= year <= 2100:
                return f"{year}-12-31"
    return None


#: The reporting period as a report's definitions state it: `“报告期” 指 自2025年1月1日起至2025年
#: 12月31日` (中金公司 FY2025, whose cover sets `2025年报` vertically beside its name).
_REPORTING_PERIOD = re.compile(
    r"报告期[”\"」』]?\s*指\s*(?:自\s*)?(\d{4})\s*年\s*0?1\s*月\s*0?1\s*日\s*(?:起)?\s*至\s*"
    r"(\d{4})\s*年\s*12\s*月\s*31\s*日"
)
#: Or as the year alone: `报告期 指 2024 年度` (长江证券 FY2024, whose cover is an image). A year
#: followed by a month opens a date range, which the pattern above reads or refuses.
_REPORTING_YEAR = re.compile(r"报告期[”\"」』]?\s*指\s*(\d{4})\s*年度?(?!\s*\d)")


def reporting_period_from(text: str) -> str | None:
    """The period from a definition of `报告期` spanning one calendar year, for a report whose
    title states no year the reader can read (`fiscal_year_end_from`). Both dates must name the
    same year: a definition spanning two is no annual period."""
    for m in _REPORTING_PERIOD.finditer(text):
        if m.group(1) == m.group(2) and 1990 <= int(m.group(1)) <= 2100:
            return f"{m.group(1)}-12-31"
    for m in _REPORTING_YEAR.finditer(text):
        if 1990 <= int(m.group(1)) <= 2100:
            return f"{m.group(1)}-12-31"
    return None


#: A year as a page states it, in text whose spaces are taken out: `2 0 1 0年 度 报 告` (002088),
#: `二零一四年年度報告` (交通銀行), `2025年年报` (601598). `2024年半年度报告` is no annual title.
_CN_NUMERALS = "〇○零一二三四五六七八九"
_TITLE_YEAR = re.compile(rf"(\d{{4,}}|[{_CN_NUMERALS}]{{4}})年年?度?[报報]")
_YEAR_END = re.compile(rf"(\d{{4,}}|[{_CN_NUMERALS}]{{4}})年(?:12|十二)月(?:31|三十一)日")
#: Pages read to tell which script a report is set in (`cn_script`).
_SCRIPT_PAGES = 10
#: Pages read for the year where the title does not settle it, and how many open pages may state
#: no title before they are.
_YEAR_PAGES = 60
_TITLE_PAGES = 5


def _last_year_of(run: str, before: int) -> int | None:
    """The last plausible four digits of a run (`fiscal_year_end_from`) that come before a year."""
    digits = "".join(_CN_DIGIT.get(c, c) for c in run)
    for start in range(len(digits) - 4, -1, -1):
        if 1990 <= (year := int(digits[start : start + 4])) < before:
            return year
    return None


def fiscal_year_end_of(pages: Iterable[str], published: str, stated: str | None) -> str | None:
    """The year a report covers, from its pages and the day it was published. `stated` is what its
    title gave (`fiscal_year_end_from`), and stands wherever it is the year before publication.

    A TITLE CAN NAME ANOTHER YEAR, AND THEN EVERY FIGURE IS FILED UNDER IT. 云南铝业 (000807) left
    `2021 年年度报告全文` in the header of its FY2025 cover, and 三钢闽光 (002110) `2021年` on
    FY2022's; a bank whose cover is an image is read from the first page that mentions last year's
    report. Of 38,668 reports read, 643 held nothing newer than two years before their publication
    (measured 2026-12-26), and some of those are real: a report corrected years later
    (山河智能's FY2020 to FY2022, published 2024-10-31).

    So the pages decide: the title a running header repeats on half of them, or else the latest
    year end they state about as often as any other. A report states its own year end and the one
    before it throughout, and a date in a contract once or twice. No year as late as the
    publication's own can be the report's."""
    year = int(published[:4])
    if stated is not None and int(stated[:4]) == year - 1:
        return stated
    titles: Counter[int] = Counter()
    ends: Counter[int] = Counter()
    read = 0
    for page in pages:
        read += 1
        text = re.sub(r"\s", "", page)
        for pattern, found in ((_TITLE_YEAR, titles), (_YEAR_END, ends)):
            found.update({y for m in pattern.finditer(text) if (y := _last_year_of(m[1], year))})
    if titles:
        repeated, on = max(titles.items(), key=lambda t: (t[1], t[0]))
        if on * 2 >= read:
            return f"{repeated}-12-31"
    if ends:
        often = max(ends.values())
        return f"{max(y for y, on in ends.items() if on * 3 >= often)}-12-31"
    return stated


#: How close a split must come to its total. The tables are stated to the fen, and a 万元 table to
#: 0.01 万元 a cell (100 yuan), so rounding is at most a few thousand yuan; SEC's 0.5% let five of
#: 1225177612's six products, 18,395.9 m, pass for its stated 18,386.3 m. 0.01% refuses that and
#: leaves room for the rounding of a 20-row 万元 table of 100 m yuan (10,000 against ~2,000).
TOLERANCE_FRACTION = 0.0001

#: `营业收入` and `营业成本` are the two metrics these tables carry.
_METRICS = (("revenue", "revenue"), ("cost", "cost_of_revenue"))
#: Cost-column metrics kept beside the split rather than in it (`CnSegmentRow.cost_metric`).
_BESIDE_THE_SPLIT = frozenset({"operating_expenses"})


def _merged(rows: Sequence[CnSegmentRow]) -> list[CnSegmentRow]:
    """Rows naming one member twice under one parent, as one row carrying their sum.

    1225263103's product table lists 肝病用药, 心脑血管用药 and `其他` (the drugs under its
    manufacturing), then 医药流通业, 化妆品业 and `其他` (the company's other business), all at one
    level: the six reconcile to the industry table's 8,969,064,200.00, and the segment key (axis,
    member, parent) cannot hold two `其他`. Their sum keeps the split whole. A cost is summed only
    when both rows state one. A stated total is never merged: it is no member."""
    out: list[CnSegmentRow] = []
    held: dict[tuple[str, str | None, str], int] = {}
    for r in rows:
        key = (r.axis, r.parent, r.name)
        if r.stated_total or key not in held:
            if not r.stated_total:
                held[key] = len(out)
            out.append(r)
            continue
        first = out[held[key]]
        out[held[key]] = replace(
            first,
            revenue=round(first.revenue + r.revenue, 2),
            cost=None if first.cost is None or r.cost is None else round(first.cost + r.cost, 2),
        )
    return out


#: A total named after what it is of: 中煤能源 ends its industry table with `公司 1,480.57`.
_THE_COMPANY = re.compile(r"^(?:本)?(?:公司|集团)$")


def _company_rows_as_totals(rows: Sequence[CnSegmentRow]) -> list[CnSegmentRow]:
    """The rows, a table's last row called `公司` marked as the total it is. Taken for a line, it
    doubled 中煤能源's revenue in every year's split. Only a last row, and only one at least as
    large as every other: `公司` beside `个人` is a kind of customer."""
    last: dict[str, int] = {}
    largest: dict[str, float] = {}
    for n, row in enumerate(rows):
        if row.parent is None and not row.kept:
            last[row.axis] = n
            largest[row.axis] = max(largest.get(row.axis, 0.0), row.revenue)
    totals = {
        n for axis, n in last.items()
        if _THE_COMPANY.match(rows[n].name) and rows[n].revenue >= largest[axis]
        and sum(r.axis == axis for r in rows) > 1
    }  # fmt: skip
    return [replace(r, stated_total=True) if n in totals else r for n, r in enumerate(rows)]


def facts_from_rows(
    rows: Sequence[CnSegmentRow], period_ending: str, *, partial_lists: bool = False
) -> list[SegmentFact]:
    """Rows -> facts, each table partitioned against the LARGEST table's total.

    The tables cover 主营业务 (main business), while consolidated `营业收入` includes 其他业务, so
    the company's revenue is the wrong target. Every table is a view of the same main-business
    revenue, so one table's total is what all are reconciled against: the total most tables agree
    on, else the largest. Each table's own sum would make every split reconcile with itself by
    construction.

    An `其中：` row is a level below its parent, as a cross-tab cell is in SEC's facts: it carries
    the parent as `parent_member` (on the same axis), and its own split is reconciled against the
    parent's revenue, never against the table's. One whose whole is no row of the table is kept at
    the table's level in partition 0, outside the target.

    With `partial_lists` (the older forms), the target is the largest of the totals tables state
    and the sums of the tables that state none. Those forms list only the lines at or above 10% of
    revenue, so two partial tables can agree with each other: 大同煤业 601001 FY2010 lists one
    coal line of 10,290.0 m in both its industry and its product table, against a region table of
    10,322.2 m, the main-business revenue its text states. The total most tables agree on would
    have served the two partial lists as whole. And a table may state the total of a part:
    新城控股's FY2025 region table covers real estate alone and states `合计` 39.0 bn, while its
    industry table sums to 52.0 bn with property income; the stated total alone would have served
    the industry split as 100% real estate. A table that states a total is judged by it, never
    by its own sum (凤凰光学's positive `合并抵消` sums past its stated `合计`).
    """
    period_start = f"{int(period_ending[:4])}-01-01"
    rows = _company_rows_as_totals(_merged(rows))
    kept = [r for r in rows if r.kept]
    rows = [r for r in rows if not r.kept]
    by_axis: dict[str, list[CnSegmentRow]] = {}
    under: dict[tuple[str, str], list[CnSegmentRow]] = {}
    orphans: list[CnSegmentRow] = []
    # A REGION TABLE WITH NO COST COLUMN STATES 营业收入, all revenue, where the tables with one
    # state 主营业务: 华能国际 (600011) FY2012's regions sum to 132,368.7 m against 131,937.0 m of
    # electricity and heat. Beside a table with a cost column its total never sets the target,
    # or a main-business split that reconciled (山东海化 FY2014, 南通 9900019963 FY2014) would no
    # longer. The older forms' partial lists are judged against the largest table, region tables
    # included (大同煤业), so this is the current form's alone.
    costed = {r.axis for r in rows if r.cost is not None and not r.stated_total}
    costless = set() if partial_lists or not costed else {r.axis for r in rows} - costed
    stated = [round(r.revenue, 2) for r in rows if r.stated_total and r.axis not in costless]
    for row in rows:
        if row.stated_total:
            continue
        if row.parent is None:
            by_axis.setdefault(row.axis, []).append(row)
        elif row.parent == "":
            orphans.append(row)
        else:
            under.setdefault((row.axis, row.parent), []).append(row)
    # Every figure is stated to the fen, so their sum is too: 8,419,394,281.72, not the float
    # 8419394281.719998 that `reconciled_to` would otherwise carry.
    totals = [round(_add_in_order(r.revenue for r in rs), 2) for rs in by_axis.values()]
    # THE TOTAL THE FILING STATES, the largest grand total (`合计`, `总计`) on the page: a
    # partial table's sum is no total (哈投's geography runs onto the next page, 2.79 bn against the
    # 2.72 bn `总计`), nor is one table detailing a part (1225011770's product and geography tables
    # both cover only steel, 37.24 bn, against the industry `合计` of 57.86 bn). With no total
    # stated, the total most tables agree on, the largest of those, else the largest.
    if partial_lists:
        stating = {r.axis for r in rows if r.stated_total}
        # A TOTAL STATED NET OF AN ELIMINATION IS THE COMPANY'S REVENUE, so a table stating none
        # may claim more only as the GROSS figure that total was netted from: 600330 (天通股份)
        # FY2005's industries sum to 640,405,446.07, its regions before `抵销` exactly. Any other
        # sum above the net total is a list the reader cannot place. 600127 (金健米业) FY2006
        # states its regions' `抵销后合计` 832,842,551.88 under `内部抵销`, and its `10%以上`
        # product list sums to 1,026.84 m against a gross of 1,123.23 m. As the largest
        # candidate, that sum became the target, and the partial list was served as whole.
        netted = stating & {r.axis for r in rows if r.revenue < 0 and _ELIMINATION.search(r.name)}
        grosses = [
            _add_in_order(
                r.revenue
                for r in by_axis.get(axis, [])
                if not (r.revenue < 0 and _ELIMINATION.search(r.name))
            )
            for axis in netted
        ]
        candidates = stated + [
            t
            for axis, t in zip(by_axis, totals, strict=True)
            if axis not in stating and (not netted or any(_near(g, t) for g in grosses))
        ]
        target = max(candidates) if candidates else 0.0
    elif stated:
        target = max(stated)
    else:
        ranked = [t for axis, t in zip(by_axis, totals, strict=True) if axis not in costless]
        target = max(ranked, key=lambda t: (ranked.count(t), t)) if ranked else 0.0

    def facts(
        r: CnSegmentRow, parent: str | None, against: float, partition: int
    ) -> list[SegmentFact]:
        return [
            SegmentFact(
                axis=r.axis,
                member_code=f"cninfo:{r.name}",
                # The cost column measures what its label says (`CnSegmentRow.cost_metric`).
                metric_code=code if key == "revenue" else r.cost_metric,
                period_type="annual",
                period_start=period_start,
                period_ending=period_ending,
                value=value,
                # A-share figures are in 元, stated rather than inferred: a 万元 scale error
                # would be four orders of magnitude and look ordinary.
                currency="CNY",
                parent_axis=None if parent is None else r.axis,
                parent_member=None if parent is None else f"cninfo:{parent}",
                # A SECURITIES FIRM'S EXPENDITURE IS KEPT BESIDE THE SPLIT, at partition 0 with no
                # target, as a second revenue line is: shown in "More from the filing", never
                # served as a split of its own or as cost of revenue.
                reconciled_to=against if against > 0 and not beside else None,
                partition_id=0 if beside else partition,
            )
            for key, code in _METRICS
            if (value := r.revenue if key == "revenue" else r.cost) is not None
            for beside in [key != "revenue" and r.cost_metric in _BESIDE_THE_SPLIT]
        ]

    out: list[SegmentFact] = []
    for axis, rs in by_axis.items():
        # A REVENUE TOTAL IS POSITIVE, the rule SEC's path has applied since muffin-ingest#185.
        # Partitioned against a total of zero or less, `assign_partitions` finds a subset adding up
        # to it and places that: China Eastern's FY2020 report read its change column (-75.14%
        # international, -44.58% domestic) as revenue, every table summed below zero, and five
        # members were served as a split totalling -51.48 m (measured 2026-11-22, the only such
        # split in production). Unplaced, the rows stay stored and serve as nothing.
        parts = (
            assign_partitions(
                [(f"cninfo:{r.name}", r.revenue) for r in rs], target, TOLERANCE_FRACTION
            )
            if target > 0
            else {}
        )
        if axis in costless and not all(parts.get(f"cninfo:{r.name}") for r in rs):
            # A TABLE OF ALL REVENUE IS PLACED WHOLE OR NOT AT ALL: matched against a target it
            # did not set, a subset of its regions can add up to the main business by chance.
            # 华西证券 (002926) FY2017's 17 regions sum to 2,669.8 m against business lines of
            # 2,652.5 m, and 15 of them were served as its geography.
            parts = {}
        for r in rs:
            out.extend(facts(r, None, target, parts.get(f"cninfo:{r.name}", 0)))
    for (axis, parent), rs in under.items():
        whole = next((r.revenue for r in by_axis.get(axis, []) if r.name == parent), 0.0)
        parts = (
            assign_partitions(
                [(f"cninfo:{r.name}", r.revenue) for r in rs], whole, TOLERANCE_FRACTION
            )
            if whole > 0
            else {}
        )
        for r in rs:
            out.extend(facts(r, parent, whole, parts.get(f"cninfo:{r.name}", 0)))
    for r in orphans:  # part of a whole the table states as no row: in no split, in no sum
        out.extend(facts(r, None, target, 0))
    for r in kept:  # a group not read as a split: kept as figures, reconciled to nothing
        out.extend(facts(r, None, 0.0, 0))
    return out


#: A page number alone on its line at the foot of a page: `18 / 259`, `- 10 -`, `17`.
_FOLIO = re.compile(r"^[-\u2013\u2014\s]*\d{1,4}(?:\s*/\s*\d{1,4})?[-\u2013\u2014\s]*$")
#: How far up from the bottom of the page a folio is looked for.
_FOOT = 100.0
#: The space left between the table page's lowest line and the next page's highest, read as one.
_PAGE_GAP = 14.0


def join_pages(
    first: Sequence[TextItem],
    first_rules: Sequence[Rule],
    second: Sequence[TextItem],
    second_rules: Sequence[Rule],
) -> tuple[list[TextItem], list[Rule]]:
    """The table page and the page after it, read as one page: the second set below the first.

    A TABLE RUNS ONTO THE NEXT PAGE IN HALF THE REPORTS. Measured 2026-11-16 over the 537 golden
    reports with a table page: in 256 the next page opens with money figures before any heading or
    prose. 上海隧道's geography table ends page 17 at 56,324,226,895.94 and page 18 opens with
    `澳门 1,253,524,048.26`, which brings it to the industry table's 57,577,750,944.20; read one
    page at a time, a partial table is either refused or, with no other table to disagree, served
    as a whole split (the edge served 广州发展's first three industries so). One stream also joins a
    cell the page break splits (彤程's `2,320,408,095.5` and `5`), places a total on the second
    page against rows on the first, and reads a table that only starts on the second page.

    What repeats on every page goes: the second page's running header, which sits where the
    first's does, its underline among the rules, and each page's folio. A table that has ended by
    then ends the stream's reading of it as before (`_TABLE_ENDS`).

    A ROW THE BREAK CUTS IS ONE CELL AGAIN. 彤程's `特种橡胶助剂` and the first part of its figures
    are in page 22's last cell, `行业` and the rest in page 23's first, and a name goes to the row
    whose cell holds it: the cell's half on page 22 holds no row's last line, so the name was
    `行业`. When the table runs to the foot of the first page, the border closing it bounds the
    break, not a row, and goes: with the border opening the second page when that one has nothing
    above it, or alone when the second page opens with figures above its first border (彤程 draws
    none over the cut row's remainder). Only figures: a page opening with prose keeps the border,
    or a paragraph's last line would join the last row's name."""
    if not second:
        return list(first), list(first_rules)

    def folio(item: TextItem, page: Sequence[TextItem]) -> bool:
        """A page number: matching, near the foot, and alone on its line. A table's numbered row
        set near the foot is not (1225121079's `7` and `、华南区` are one line, page 13)."""
        return (
            item.y < _FOOT
            and _FOLIO.match(item.s) is not None
            and not any(o is not item and abs(o.y - item.y) < 3.0 for o in page)
        )

    def top_line(page: Sequence[TextItem]) -> tuple[str, float]:
        """A page's highest line, its text without spaces, and where it sits."""
        if not page:
            return "", 0.0
        y = max(i.y for i in page)
        return re.sub(r"\s", "", "".join(i.s for i in page if y - i.y < 3.0)), y

    on_first = {(i.s.strip(), round(i.x), round(i.y)) for i in first}
    ruled = {(round(r.y), round(r.x0), round(r.x1)) for r in first_rules}
    head = [i for i in first if not folio(i, first)]
    # A RUNNING HEADER SET ON THE OTHER SIDE of each facing page: 长江证券 (000783) FY2016 sets
    # it right on page 35 and left on page 36, so it is no item the first page holds where it
    # holds it, and its words joined the name of the row the break cut (`四川省长江证券股份有限
    # 公司年年度报告`). The second page's highest line, when it reads as the first's, goes too.
    (first_top, _), (second_top, second_y) = top_line(first), top_line(second)
    mirrored = bool(first_top) and first_top == second_top
    tail = [
        i
        for i in second
        if not folio(i, second)
        and (i.s.strip(), round(i.x), round(i.y)) not in on_first
        and not (mirrored and second_y - i.y < 3.0)
    ]
    tail_rules = [r for r in second_rules if (round(r.y), round(r.x0), round(r.x1)) not in ruled]
    if not tail:
        return head, list(first_rules)
    head_rules = list(first_rules)
    closing = min(head_rules, key=lambda r: r.y, default=None)
    if closing is not None and all(i.y > closing.y for i in head):
        opening = max(tail_rules, key=lambda r: r.y, default=None)
        above = [i for i in tail if opening is None or i.y > opening.y]
        if not above and opening is not None:
            head_rules.remove(closing)
            tail_rules.remove(opening)
        elif any(_NUMERIC.match(i.s.strip()) for i in above) and not any(
            _TABLE_ENDS.search(i.s) or any(h in i.s for h, _ in CN_TABLES) for i in above
        ):
            head_rules.remove(closing)
    low = min([i.y for i in head] + [r.y for r in head_rules], default=_FOOT)
    high = max([i.y for i in tail] + [r.y for r in tail_rules])
    shift = low - _PAGE_GAP - high
    return (
        [*head, *(TextItem(i.s, i.x, i.y + shift, i.end) for i in tail)],
        [*head_rules, *(Rule(r.y + shift, r.x0, r.x1) for r in tail_rules)],
    )


#: What a page holding a revenue table read by its columns says (`_by_columns`).
_REVENUE_TABLE = re.compile(r"收入.{0,60}(成本|支出|比重|占)|金额.{0,30}占")
_HOW_IT_SPLITS = re.compile(r"[分按].{0,8}(行业|产品|地区|区域|业务|板块)")


def _older_heading_on(items: Sequence[TextItem]) -> bool:
    """Whether a page sets an older form's heading (`_OLDER_HEADING`) as a line of its own."""
    buckets: dict[int, list[TextItem]] = {}
    for item in items:
        buckets.setdefault(_js_round(item.y / 3), []).append(item)
    return any(
        _older_axis("".join(i.s for i in sorted(line, key=lambda i: i.x))) is not None
        for line in buckets.values()
    )


def _composition_heading_on(items: Sequence[TextItem]) -> bool:
    """Whether a page sets `营业收入构成` as a heading line of its own. A page mentioning it in
    prose is not where the table is, and reading the table from the page before its own would
    miss a table that runs onto the page after."""
    buckets: dict[int, list[TextItem]] = {}
    for item in items:
        buckets.setdefault(_js_round(item.y / 3), []).append(item)
    return any(
        _COMPOSITION_HEADING.match("".join(i.s for i in sorted(line, key=lambda i: i.x)))
        for line in buckets.values()
    )


def segment_facts_from_pdf(
    body: bytes,
    scan_pages: int = SCAN_PAGES,
    items_of: Callable[[object, int], list[TextItem]] | None = None,
    note: NoteVocabulary | None = None,
    published: str | None = None,
) -> CnParseResult:
    """Read one annual report: the period from the first page stating it, held against the day the
    report was `published` (`fiscal_year_end_of`), the tables from the first page carrying the
    industry heading, read with the page after it (`join_pages`).

    A report carrying no mandated heading is read from its `营业收入构成` table (`COMPOSITION`):
    Shenzhen's form, and the only split most Shenzhen reports state. Never both: the mandated
    tables win wherever they are printed, so a report read from them is read exactly as before.
    The phrase also appears in prose, so each page carrying it is tried in order until one holds
    the table.

    A report neither yields anything from is read in the older forms (`_OLDER_HEADING`, FY2007-2014)
    from the first page holding one of their headings that gives rows. Every report the current
    forms read is read exactly as before.

    A report none of those yields anything from is read from its segment NOTE (`cn_note`), when a
    note vocabulary is given: banks, insurers and many state firms state their operating segments
    only there. So is a report whose tables split its business into fewer than two industries: a
    table read once the reader learns its form must never take the note's figures away. 爱普股份
    (GD165419) read its note (日用香精 167.1 m, FY2025) until its tables, stated in whole yuan, were
    read; their one industry line (香精) splits nothing, and its products (日用香精 156.3 m) are
    another measure. 国金证券's note restates its industry table to the yuan, so it stays unread.
    And so is every report whose tables only their figures found (`_by_columns`): its note was read
    before they were, and 顺丰控股's of FY2024 states its segments (速运及大件, 供应链及国际, 同城),
    where its tables state an industry and its products.

    The revenue the report itself states comes with what was read (`stated_revenue`)."""
    import pypdfium2 as pdfium

    itemise = items_of or page_items
    #: EACH PAGE IS ITEMISED ONCE. Placing every character of a page takes about 20 ms, and a report
    #: the current forms do not read was itemised twice over its first ninety pages, by them and
    #: then by the older forms, and again by the note where the two overlap. Over 300 reports drawn
    #: at random it was 16% of the time (572 s of processor against 480), and no report read
    #: differently (2026-12-25).
    itemised: dict[int, list[TextItem]] = {}

    def read_items(document: object, index: int) -> list[TextItem]:
        if index not in itemised:
            found = itemise(document, index)
            if traditional:
                found = [replace(i, s=cn_script.simplified(i.s)) for i in found]
            itemised[index] = found
        return list(itemised[index])

    document = pdfium.PdfDocument(body)
    traditional = cn_script.is_traditional(
        document[i].get_textpage().get_text_range()
        for i in range(min(_SCRIPT_PAGES, len(document)))
    )

    def with_revenue(read: CnParseResult) -> CnParseResult:
        if not read.facts:
            return read
        pages = range(min(_STATED_PAGES, len(document)))
        texts = (turned(document[i].get_textpage().get_text_range()) for i in pages)
        stated, is_key = stated_revenue(texts)
        return replace(read, revenue_stated=stated, revenue_is_key=is_key)

    turned: Callable[[str], str] = cn_script.simplified if traditional else str
    try:
        found = _tables(document, scan_pages, read_items, published)
        if found.period_ending is not None and not any(f.partition_id for f in found.facts):
            columned = _by_columns(document, scan_pages, read_items, found.period_ending)
            if columned is not None:
                found = columned
        # A SECURITIES FIRM'S BUSINESS TABLE IS READ BESIDE ITS NOTE, never instead of it: the
        # note states each segment's operating profit and eliminations, which the business table
        # does not, and reports whose note was read before read as before, with the business lines
        # added (国元证券 FY2018-FY2025, 中信建投 FY2019-FY2020, measured 2026-12-23).
        # Its region table (`broker_regions` in `_tables`) is read with it, and the note still
        # beside both.
        broker = any(f.axis == _BROKER_AXIS for f in found.facts)
        if (
            (
                found.facts
                and not broker
                and found.form != "columns"
                and _splits_the_business(found.facts)
            )
            or note is None
            or found.period_ending is None
        ):
            return with_revenue(found)
        from muffin_ingest.facets import cn_note

        read = cn_note.read_document(document, found.period_ending, note, read_items, turned)
        if not read.facts:
            return with_revenue(found)
        return with_revenue(
            CnParseResult(
                [*read.facts, *found.facts], read.pages[0], found.period_ending, form="note"
            )
        )
    finally:
        document.close()


def _by_columns(
    document: Any,
    scan_pages: int,
    read_items: Callable[[object, int], list[TextItem]],
    period: str,
) -> CnParseResult | None:
    """The page whose tables, read by their columns (`cn_columns`), split the revenue best. Tried
    where no form placed anything, and only for tables that add up."""
    from muffin_ingest.facets import cn_columns

    best: tuple[tuple[int, int], CnParseResult] | None = None
    above = 0  # the unit the page before stated last: an older one is another table's
    for index in range(min(scan_pages, len(document))):
        items = read_items(document, index)
        stated = unit_stated_last(items, 0)
        text = re.sub(r"\s", "", "".join(i.s for i in items))
        if _REVENUE_TABLE.search(text) and _HOW_IT_SPLITS.search(text):
            rules = page_rules(document, index)
            if index + 1 < len(document):
                items, rules = join_pages(
                    items, rules, read_items(document, index + 1), page_rules(document, index + 1)
                )
            for half in _halves(items):
                facts: list[SegmentFact] = []
                for rows in cn_columns.tables_of(half, rules, above or None, int(period[:4])):
                    done = {f.axis for f in facts if f.partition_id}
                    more = [f for f in facts_from_rows(rows, period) if f.axis not in done]
                    better = {f.axis for f in more if f.partition_id}
                    facts = [f for f in facts if f.axis not in better]
                    facts += [f for f in more if f.axis not in {g.axis for g in facts}]
                split = Counter(
                    f.axis for f in facts if f.partition_id and f.metric_code == "revenue"
                )
                if not split or any(abs(f.value) > _MOST_REVENUE for f in facts):
                    continue
                # The page that splits the revenue most ways, then into most parts.
                found = (sum(n > 1 for n in split.values()), sum(split.values()))
                if best is None or found > best[0]:
                    best = found, CnParseResult(facts, index + 1, period, form="columns")
        above = stated
    return best[1] if best else None


def _halves(items: Sequence[TextItem]) -> list[list[TextItem]]:
    """A page's items, or each half's where two pages are set side by side (国货航 FY2025, 上海家化
    FY2017): wider than an A4 page is tall, with nothing across its middle."""
    if not items or max(_end(i) for i in items) < 860:
        return [list(items)]
    middle = 595.0
    if any(i.x < middle - 4 and _end(i) > middle + 4 for i in items):
        return [list(items)]
    return [[i for i in items if i.x < middle], [i for i in items if i.x >= middle]]


def _splits_the_business(facts: Sequence[SegmentFact]) -> bool:
    """Whether the main tables split the business into two or more industries."""
    industry = CN_TABLES[0][1]
    return (
        len({f.member_code for f in facts if f.axis == industry and f.metric_code == "revenue"}) > 1
    )


def _tables(
    document: Any,
    scan_pages: int,
    read_items: Callable[[object, int], list[TextItem]],
    published: str | None = None,
) -> CnParseResult:
    """The mandated, composition and older-form tables: the reader without the note stage."""

    def joined(index: int, items: list[TextItem]) -> tuple[list[TextItem], list[Rule]]:
        rules = page_rules(document, index)
        if index + 1 < len(document):
            return join_pages(
                items, rules, read_items(document, index + 1), page_rules(document, index + 1)
            )
        return items, rules

    def older(period: str) -> CnParseResult | None:
        carried = 1
        #: Pages with no older heading, with the unit in force above each: read for a header row
        #: alone once no heading page gives rows, so a report read from a heading reads as before.
        headerless: list[tuple[int, int]] = []
        for index in range(min(scan_pages, len(document))):
            items = read_items(document, index)
            if _older_heading_on(items):
                rows = parse_segment_page(*joined(index, items), carried, older=True)
                if rows:
                    facts = facts_from_rows(rows, period, partial_lists=True)
                    return CnParseResult(facts, index + 1, period)
            elif _OLDER_REVENUE_WORDS.search("".join(i.s for i in items)):
                headerless.append((index, carried))
            carried = unit_stated_last(items, carried)
        # A HEADERLESS TABLE TAKES ONLY A UNIT ITS OWN PAGE OR HEADER STATES. The unit carried from
        # earlier pages belongs to whatever table stated it: 兰花科创 (600123) FY2003's region
        # table is in the statements' notes, in yuan, and read with the 万元 carried from MD&A it
        # was 10,000 times too large (17 trillion yuan). Five of the first gate's 158 gains were.
        for index, _unit in headerless:
            rows = parse_segment_page(
                *joined(index, read_items(document, index)), 1, older=True, headerless=True
            )
            if any(r.revenue > _MOST_REVENUE for r in rows):
                # A UNIT THE TABLE MISSTATES: 华锦 (000059) FY2005 heads its tables `单位：万元`
                # over yuan figures (its total assets are 4.15 bn yuan on the next page), which
                # read as 32 trillion yuan. No unit is guessed; the page is not read.
                continue
            # A HEADERLESS READ KEEPS ONLY WHAT RECONCILES: with no heading to say what a table is,
            # one that adds up to no total is not trusted (a bank's interest-income lines read
            # under its regions, 2013).
            facts = [f for f in facts_from_rows(rows, period, partial_lists=True) if f.partition_id]
            if facts:
                return CnParseResult(facts, index + 1, period)
        return None

    def broker_regions(index: int, rows: list[CnSegmentRow], carried: int) -> list[CnSegmentRow]:
        """A SECURITIES FIRM'S REGION TABLE, pages after its business table: 长江证券 (000783)
        FY2016 states its business lines on page 32 and `主营业务分地区情况` on page 35, after the
        review of each business. Read alone, the older forms had read it (counts fused into the
        names, `上海市18`); once the business table is read they no longer run, and the regions
        were lost. Only a securities firm's (rows on `_BROKER_AXIS` and none on a region axis),
        and only the region table: anything else on its page stays unread, as before."""
        if not any(r.axis == _BROKER_AXIS for r in rows) or any(
            r.axis == _REGION_AXIS for r in rows
        ):
            return []
        for later in range(index + 2, min(index + 2 + _BROKER_REGION_PAGES, len(document))):
            items = read_items(document, later)
            if _REGION_HEADING in "".join(i.s for i in items):
                found = parse_segment_page(
                    *joined(later, items), carried, read_before=frozenset({_BROKER_AXIS})
                )
                return [r for r in found if r.axis == _REGION_AXIS]
            carried = unit_stated_last(items, carried)
        return []

    def covered(index: int) -> str | None:
        """The period as page `index` states it, or as the whole report does."""
        text = "".join(i.s for i in read_items(document, index))
        stated = fiscal_year_end_from(text) or reporting_period_from(text)
        if published is None or (stated is None and index < _TITLE_PAGES):
            return stated
        pages = (
            document[i].get_textpage().get_text_range()
            for i in range(min(_YEAR_PAGES, len(document)))
        )
        return fiscal_year_end_of(pages, published, stated)

    period: str | None = None
    carried = 1  # the unit the previous page stated last
    #: Pages carrying the composition heading's words, with the unit in force above each.
    candidates: list[tuple[int, int]] = []
    for index in range(min(scan_pages, len(document))):
        items = read_items(document, index)
        text = "".join(i.s for i in items)
        if period is None:
            period = covered(index)
        if not any(h in text for h in _OPENING_HEADINGS):
            if _COMPOSITION_WORDS.search(text) and _composition_heading_on(items):
                candidates.append((index, carried))
            carried = unit_stated_last(items, carried)
            continue
        rows = parse_segment_page(*joined(index, items), carried)
        if period is None:
            return CnParseResult([], index + 1, period)
        if not rows:
            return older(period) or CnParseResult([], index + 1, period)
        rows = [*rows, *broker_regions(index, rows, unit_stated_last(items, carried))]
        return CnParseResult(facts_from_rows(rows, period), index + 1, period)
    for index, unit in candidates:
        rows = parse_segment_page(
            *joined(index, read_items(document, index)), unit, composition=True
        )
        if rows:
            if period is None:
                return CnParseResult([], index + 1, period)
            return CnParseResult(facts_from_rows(rows, period), index + 1, period)
    if period is not None and (found := older(period)) is not None:
        return found
    return CnParseResult([], None, period)


#: pdf.js 4.6.82's thresholds for building text items (`evaluator.js`, `getTextContent`), the
#: version the edge ran (unpdf 0.12.1), as fractions of the item's font size.
NOT_A_SPACE = 0.03
TRACKING = 0.102
NEGATIVE_SPACE = -0.2
SPACE_MAX = 0.6
VERTICAL_SHIFT = 0.25


def page_items(document: object, index: int) -> list[TextItem]:
    """One page's text, itemised as pdf.js 4.6.82 itemised it, from pdfium's characters.

    THE STORED ROWS CAME FROM pdf.js's ITEMS, and the table reader treats an item as a cell, so the
    items have to be the same ones. pdfium's text OBJECTS are not: many reports draw every character
    as an object of its own (measured 2026-11-15 on 掌阅科技's FY2025 report), so `分行业` arrived
    as three items and no header was ever found. pdf.js's rules, each rebuilt here per character:

    - A NEW ITEM ON A FONT CHANGE (`setFont`) AND AT EVERY MARKED-CONTENT BOUNDARY (`BDC`/`EMC`).
      A tagged report wraps each span in one, which is why `增` and `加` are separate items and why
      `CMOS` and `图像`, set in two fonts, are never joined by a space. Read here as a change in the
      character's text object's font, `Tf` size or marks.
    - Between glyphs of one item, by the gap after the last glyph's advance: up to `TRACKING` joins,
      up to `SPACE_MAX` joins with a space, wider starts a new item, and an overlap past
      `NEGATIVE_SPACE` starts one too (two money cells set flush against each other).
    - A vertical move past `VERTICAL_SHIFT` starts a new item.
    - A space GLYPH is not text: it is skipped, its advance counts in the next gap, and a single
      space followed by a tight glyph ends the item (`shouldAddWhitepsace`).

    All in the size a character is drawn at (`_effective_size`): pdf.js measures the gap in text
    space against `Tf`, which is the same ratio.
    """
    import pypdfium2 as pdfium
    import pypdfium2.raw as raw

    assert isinstance(document, pdfium.PdfDocument)
    page = document[index]
    textpage = page.get_textpage()
    try:
        handle = textpage.raw
        items: list[TextItem] = []
        run: list[str] = []
        run_x = run_y = end_x = last_y = size = 0.0
        run_key: tuple[object, ...] | None = None
        last_two = [" ", " "]
        slot = 0
        keys: dict[int | None, tuple[object, ...]] = {}
        x = ctypes.c_double()
        y = ctypes.c_double()
        box = raw.FS_RECTF()
        matrix = raw.FS_MATRIX()

        def flush() -> None:
            nonlocal run_key
            text = "".join(run)
            if text.strip():
                items.append(TextItem(s=_ideographs(text), x=run_x, y=run_y, end=end_x))
            run.clear()
            run_key = None

        def reset_last() -> None:
            nonlocal slot
            last_two[0] = last_two[1] = " "
            slot = 0

        def save_last(ch: str) -> bool:
            nonlocal slot
            nxt = (slot + 1) % 2
            space_before = last_two[slot] != " " and last_two[nxt] == " "
            last_two[slot] = ch
            slot = nxt
            return space_before

        for i in range(raw.FPDFText_CountChars(handle)):
            if raw.FPDFText_IsGenerated(handle, i) == 1:
                continue
            code = raw.FPDFText_GetUnicode(handle, i)
            # A C0 control is a glyph with no Unicode mapping (`\\x02` where pdf.js read `-`), never
            # text: it goes, as the line breaks do.
            if code in (0, 0xFFFE, 0xFFFF) or (code < 0x20 and code != 0x09):
                continue
            ch = chr(code)
            key = _object_key(raw, raw.FPDFText_GetTextObject(handle, i), keys)
            if key[-1] is _CLIPPED:
                continue
            if run and key != run_key:
                flush()
            if ch.isspace():
                save_last(" ")
                continue
            raw.FPDFText_GetCharOrigin(handle, i, x, y)
            raw.FPDFText_GetLooseCharBox(handle, i, box)
            char_size = _effective_size(
                float(raw.FPDFText_GetFontSize(handle, i)),
                matrix if raw.FPDFText_GetMatrix(handle, i, matrix) else None,
            )
            if run:
                gap = x.value - end_x
                dy = abs(y.value - last_y)
                if gap < NEGATIVE_SPACE * size or dy > size:
                    # pdf.js names the two cases (a new line, or an overlap) and does the same.
                    reset_last()
                    flush()
                else:
                    if gap <= NOT_A_SPACE * size:
                        reset_last()
                    if gap <= TRACKING * size:
                        if last_two[slot] != " " and last_two[(slot + 1) % 2] == " ":
                            reset_last()
                            flush()
                    elif gap <= SPACE_MAX * size:
                        reset_last()
                        run.append(" ")
                    else:
                        flush()
                        reset_last()
                    if dy > VERTICAL_SHIFT * size:
                        flush()
            if not run:
                run_x, run_y, size, run_key = x.value, y.value, char_size, key
            if save_last(ch):
                run.append(" ")
            run.append(ch)
            end_x = max(box.right, x.value)
            last_y = y.value
        flush()
        return items
    finally:
        textpage.close()
        page.close()


#: The Kangxi radicals and the CJK radicals supplement.
_RADICAL = re.compile(r"[\u2e80-\u2fdf]")


def _ideographs(text: str) -> str:
    """Text with each radical drawn for an ideograph read as that ideograph.

    MEASURED 2026-11-16: some reports' fonts map common characters to the Kangxi radicals block, so
    9900002701 draws `营业收⼊构成` (U+2F0A for 入) and `⾏业` (U+2F8F for 行), and neither the
    table's heading nor its labels were found. NFKC maps each radical to its ideograph; it is
    applied to those blocks alone, because it would also turn full-width brackets and colons into
    ASCII, changing member names read before. No row the golden reports stored held a radical."""
    return _RADICAL.sub(lambda m: unicodedata.normalize("NFKC", m.group()), text)


def _object_key(
    raw: Any, obj: Any, cache: dict[int | None, tuple[object, ...]]
) -> tuple[object, ...]:
    """What pdf.js would start a new item for: the font, its `Tf` size, and the marked-content
    spans the text object sits in. A span is identified by its mark OBJECT, not its name: pdfium
    shares one mark item among the objects drawn inside one `BDC`/`BMC`, and two consecutive spans
    with the same tag (a run of `/Span`s) are still two items to pdf.js. Cached per object.

    The last element is `_CLIPPED` for an object drawn wholly outside its clip (`_clipped_away`),
    whose characters are skipped."""
    address = ctypes.cast(obj, ctypes.c_void_p).value
    held = cache.get(address)
    if held is not None:
        return held
    if not address:
        key: tuple[object, ...] = (None,)
    else:
        font = ctypes.cast(raw.FPDFTextObj_GetFont(obj), ctypes.c_void_p).value
        tf = ctypes.c_float()
        raw.FPDFTextObj_GetFontSize(obj, tf)
        spans = tuple(
            ctypes.cast(raw.FPDFPageObj_GetMark(obj, k), ctypes.c_void_p).value
            for k in range(max(0, raw.FPDFPageObj_CountMarks(obj)))
        )
        key = (font, round(tf.value, 4), spans, _CLIPPED if _clipped_away(raw, obj) else None)
    cache[address] = key
    return key


#: Marks a text object no reader of the page can see.
_CLIPPED = object()


def _clipped_away(raw: Any, obj: Any) -> bool:
    """True when a text object lies wholly outside its clip path, so nothing of it is drawn.

    MEASURED 2026-11-15 ON 浙商证券's FY2025 REPORT: every page draws its running header from a form
    XObject that is a whole other page (its subsidiary list, `PAGE 08`), clipped to the header band
    at y 719-808. The rest of that page is still in the content stream, under the table, and pdf.js
    and pdfium both report it: `（1）浙商资管持有…` between two table rows ended the table after its
    first row, and `3、浙商资管` became part of a segment's name. The edge stored the same junk.

    The clip's extent is the box around its path points, Bézier control points included, which can
    only be larger than the clip: a test against it can keep a hidden object, never drop a seen one.
    Each path of a clip narrows it further, so the object is hidden if it misses any one of them.
    Invisible TEXT (render mode 3) is kept: in a scanned report it is the only text there is."""
    clip = raw.FPDFPageObj_GetClipPath(obj)
    if not clip:
        return False
    left, bottom, right, top = (ctypes.c_float() for _ in range(4))
    if not raw.FPDFPageObj_GetBounds(obj, left, bottom, right, top):
        return False
    x = ctypes.c_float()
    y = ctypes.c_float()
    for path in range(raw.FPDFClipPath_CountPaths(clip)):
        xs: list[float] = []
        ys: list[float] = []
        for segment in range(raw.FPDFClipPath_CountPathSegments(clip, path)):
            if raw.FPDFPathSegment_GetPoint(
                raw.FPDFClipPath_GetPathSegment(clip, path, segment), x, y
            ):
                xs.append(x.value)
                ys.append(y.value)
        if not xs:
            continue
        slack = 0.5
        if (
            right.value < min(xs) - slack
            or left.value > max(xs) + slack
            or top.value < min(ys) - slack
            or bottom.value > max(ys) + slack
        ):
            return True
    return False


def _effective_size(font_size: float, matrix: object | None) -> float:
    """The size a character is DRAWN at, in points. pdfium reports the `Tf` operand, before the text
    matrix: measured 2026-11-15, 掌阅科技 sets `Tf 180` under a 0.05 matrix, a 9 pt character, so
    every threshold read 20 times too wide and each table row merged into one item."""
    scale = 1.0
    if matrix is not None:
        c = float(getattr(matrix, "c", 0.0))
        d = float(getattr(matrix, "d", 0.0))
        scale = (c * c + d * d) ** 0.5 or 1.0
    return (font_size * scale) or 1.0


def _add_in_order(values: object) -> float:
    total = 0.0
    for v in values:  # type: ignore[attr-defined]
        total += v
    return total


def _js_round(value: float) -> int:
    """JavaScript's `Math.round`: halves round toward +infinity."""
    import math

    return math.floor(value + 0.5)
