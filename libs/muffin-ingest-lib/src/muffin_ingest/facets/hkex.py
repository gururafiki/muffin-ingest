"""Hong Kong's segment lane: HKEXnews's report lists, its filers, and which reports are due.

Phase 6c step 10 (umbrella docs/specs/2026-12-23-hong-kong-segments.md). The PDF reader is
`facets.en_note`; the requests are `providers.hkex`.

A FILER IS A FIVE-DIGIT STOCK CODE (`00700`), the padded stem of a `.HK` provider symbol: it is how
HKEXnews names a company in its lists. THE LIST IS THE WHOLE MARKET'S, one request for a filing
year, so discovery is partitioned by year and only the reports are fetched per company.

A REPORT'S YEAR END IS NOT IN THE LIST (`ANNUAL REPORT 2025/26`), so a filing is listed with no
report date and gets it when its PDF is read (`REPORT_DATE`).
"""

from __future__ import annotations

import html
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal

from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets import segments
from muffin_ingest.providers import hkex

REGULATOR = "hkex"
#: `market.data_source` code of every row this lane writes (filings and segments).
SOURCE = "hkex"
#: `filing_form` code of an annual report.
FORM = "AR"
#: The first filing year HKEXnews lists annual reports for (from June 2007).
FIRST_YEAR = 2007
MEMBER_PREFIX = "hkex:"

# ── The list ───────────────────────────────────────────────────────────────────────────────────

#: Titles filed in the annual-report category that are not one: they restate a page or two.
_NOT_A_REPORT = re.compile(
    r"(?i)supplement|clarif|summary\s+(?:financial\s+)?report|errat|corrigend"
    # Prada files its parent company's own accounts beside the group's annual report.
    r"|\bseparate\s+(?:annual|financial)"
)
_STAMP = re.compile(r"/(\d{4})/(\d{2})(\d{2})/([^/]+)\.pdf$", re.I)


class ListCutShort(ValueError):
    """A list holding fewer rows than it says there are: read, it would look like companies filing
    nothing."""


@dataclass(frozen=True)
class Report:
    """One row of a list."""

    accession: str
    codes: tuple[str, ...]
    title: str
    path: str
    filed: date
    file_type: str

    @property
    def is_annual(self) -> bool:
        """An annual report in one PDF. A report filed as several files behind an index page
        (`Multi-Files`, 120 of our 6,093) is counted and left unread."""
        return self.file_type == "PDF" and not _NOT_A_REPORT.search(self.title)

    @property
    def multi_file(self) -> bool:
        return self.file_type != "PDF"


def parse_list(body: bytes) -> list[Report]:
    """A list answer -> its reports. Raises `ListCutShort` where rows are missing."""
    answer = json.loads(body)
    rows = json.loads(answer["result"]) or []
    if answer.get("hasNextRow") or len(rows) != int(answer.get("recordCnt") or 0):
        raise ListCutShort(f"{len(rows)} rows of {answer.get('recordCnt')}")
    out: list[Report] = []
    for row in rows:
        path = str(row["FILE_LINK"])
        out.append(
            Report(
                # The file's own name: `2026040901231`. An index page keeps its extension's stem.
                accession=path.rsplit("/", 1)[-1].rsplit(".", 1)[0],
                codes=tuple(
                    c.strip() for c in re.split(r"<br\s*/?>", str(row["STOCK_CODE"])) if c.strip()
                ),
                title=html.unescape(str(row["TITLE"])).strip(),
                path=path,
                # Hong Kong's day: `09/04/2026 17:21`.
                filed=datetime.strptime(str(row["DATE_TIME"])[:10], "%d/%m/%Y").date(),
                file_type=str(row["FILE_TYPE"]).strip().upper(),
            )
        )
    return out


def of_our_filers(
    reports: Sequence[Report], filers: Mapping[str, Filer]
) -> list[tuple[Report, tuple[str, ...]]]:
    """The reports one of our filers' codes is on, each with the securities it speaks for. A company
    lists a second counter (`80700`, in renminbi) and its bonds beside its own code."""
    out = []
    for report in reports:
        ids = {sid for c in report.codes if c in filers for sid in filers[c].security_ids}
        if ids:
            out.append((report, tuple(sorted(ids))))
    return out


# ── Queries ────────────────────────────────────────────────────────────────────────────────────

#: Hong Kong's equities and their stock codes, from the `.HK` provider symbol, and whether another
#: regulator already gives each a split (the SEC an ADR's 20-F, CNINFO an H-share's A-share report):
#: one regulator per company (Phase 6c decision 2).
SECURITIES = r"""
select s.security_id::text, min(lpad(substring(p.symbol from '^([0-9]{1,5})\.HK$'), 5, '0')),
       exists (select 1 from market.security_segment g
                where g.security_id = s.security_id and g.source_code <> 'hkex'
                  and g.metric_code = 'revenue' and g.partition_id > 0 and g.parent_member is null
                  and g.period_type = 'annual'
                  and g.period_ending >= current_date - interval '36 months')
  from market.security s
  join market.security_provider_symbol p
    on p.security_id = s.security_id and p.symbol ~ '^[0-9]{1,5}\.HK$'
 where s.security_type_code = 'equity'
 group by s.security_id
"""

FILERS = """
select sf.filer_id, array_agg(distinct sf.security_id::text)
  from market.security_filer sf
 where sf.source_code = 'hkex' and (%s::text[] is null or sf.filer_id = any(%s))
 group by sf.filer_id
"""

_UNREAD = segments.unread_sql(REGULATOR)

#: A filer's reports that are due, or named: each with the securities whose row is unread.
FILINGS = f"""
select f.accession_number, min(f.filing_date), min(f.report_url),
       array_agg(f.security_id::text order by f.security_id) filter (where {_UNREAD}),
       array_agg(f.security_id::text order by f.security_id)
  from market.security_filing f
 where f.source_code = 'hkex' and f.report_type = '{FORM}'
   and f.security_id = any(%s::uuid[])
 group by f.accession_number
having bool_or({_UNREAD}) or f.accession_number = any(%s)
"""

#: How recent a report must be to be asked for while the queue is a history (`due_by_filer`).
RECENT_DAYS = 14

DUE_BY_FILER = f"""
select sf.filer_id, count(distinct f.accession_number),
       bool_or(f.filing_date >= current_date - {RECENT_DAYS})
  from market.security_filing f
  join market.security_filer sf on sf.security_id = f.security_id and sf.source_code = 'hkex'
 where f.source_code = 'hkex' and f.report_type = '{FORM}' and {_UNREAD}
 group by sf.filer_id
"""

#: Annual reports never read that we have held for N days, and those behind the parser.
UNREAD = f"""
select count(distinct f.accession_number) filter (where {{never}}),
       count(distinct f.security_id) filter (where {{never}}),
       count(distinct f.accession_number) filter (where f.segments_parsed_at is not null)
  from market.security_filing f
 where f.source_code = 'hkex' and f.report_type = '{FORM}' and {_UNREAD}
""".format(
    never="f.segments_parsed_at is null and f.as_of <= now() - make_interval(days => %(days)s)"
)

#: The year end a report's PDF states, which its list row does not.
REPORT_DATE = """
update market.security_filing
   set report_date = %s
 where source_code = 'hkex' and accession_number = %s and security_id = any(%s::uuid[])
   and report_date is distinct from %s
"""


@dataclass(frozen=True)
class Filer:
    code: str
    security_ids: tuple[str, ...]


def filers(conn: Any, codes: Sequence[str] | None = None) -> dict[str, Filer]:
    """The filers of these codes, or every one."""
    asked = None if codes is None else list(codes)
    with conn.cursor() as cur:
        cur.execute(FILERS, (asked, asked))
        return {
            str(code): Filer(str(code), tuple(sorted(str(s) for s in ids)))
            for code, ids in cur.fetchall()
        }


@dataclass(frozen=True)
class Filing:
    accession: str
    filing_date: date | None
    url: str
    security_ids: tuple[str, ...]
    due: bool

    @property
    def path(self) -> str:
        return self.url.removeprefix(hkex.ORIGIN)


def filings(conn: Any, security_ids: Sequence[str], named: Sequence[str] = ()) -> list[Filing]:
    """A filer's due reports and any named ones, OLDEST FIRST: a report restates the year before
    it, and the newer one must be written last."""
    if not security_ids:
        return []
    with conn.cursor() as cur:
        cur.execute(FILINGS, (list(security_ids), list(named)))
        found = [
            Filing(str(acc), filed, str(url), tuple(unread or holding), bool(unread))
            for acc, filed, url, unread, holding in cur.fetchall()
        ]
    return sorted(found, key=lambda f: (f.filing_date or date.min, f.accession))


@dataclass(frozen=True)
class Due:
    filings: int
    recent: bool


def due_by_filer(conn: Any) -> dict[str, Due]:
    with conn.cursor() as cur:
        cur.execute(DUE_BY_FILER)
        return {str(c): Due(int(n), bool(r)) for c, n, r in cur.fetchall()}


@dataclass(frozen=True)
class Unread:
    never_read: int
    securities: int
    behind_the_parser: int


def unread(conn: Any, days: int) -> Unread:
    with conn.cursor() as cur:
        cur.execute(UNREAD, {"days": days})
        row = cur.fetchone()
    if row is None:
        return Unread(0, 0, 0)
    return Unread(int(row[0]), int(row[1]), int(row[2]))


def filing_rows(ours: Sequence[tuple[Report, tuple[str, ...]]]) -> list[dict[str, Any]]:
    """`security_filing` rows for our filers' annual reports.

    Only these columns are written, so the read marks and the report date a reading found stand: a
    list read again must never make a report look unread."""
    return [
        {
            "security_id": sid,
            "accession_number": report.accession,
            "report_type": FORM,
            "filing_date": report.filed.isoformat(),
            "report_url": hkex.public_url(report.path),
            "source_code": SOURCE,
            # LOAD-BEARING: the SEC queue selects `is_xbrl` filings to parse.
            "is_xbrl": False,
        }
        for report, ids in ours
        if report.is_annual
        for sid in ids
    ]


# ── Raw ────────────────────────────────────────────────────────────────────────────────────────

#: What stage 1 adds to a document's row, and why each may be added (raw-layer rule):
#:   `accession`    the report's file name, or the list's year: the key to our model;
#:   `http_status`  200 or 404;
#:   `outcome`      how a fetch ENDED (`answered`, `absent`, `too_large`).
CONTEXT_COLUMNS = ("accession", "http_status", "outcome")
MERGE_ON = ("accession",)

ReportOutcome = Literal["answered", "absent", "too_large"]


def list_row(answer: hkex.Answer, *, year: int, run_id: str) -> dict[str, Any]:
    return {
        **answer.document.as_row(run_id),
        "accession": str(year),
        "http_status": answer.status,
        "outcome": "answered" if answer.status == 200 else "absent",
    }


def report_row(answer: hkex.Answer, *, accession: str, run_id: str) -> dict[str, Any]:
    outcome: ReportOutcome = (
        "too_large" if answer.too_large else "absent" if answer.status != 200 else "answered"
    )
    return {
        **answer.document.as_row(run_id),
        "accession": accession,
        "http_status": answer.status,
        "outcome": outcome,
    }


@dataclass(frozen=True)
class Held:
    """A report's stored fetch."""

    outcome: ReportOutcome
    fetched_at: str
    run_id: str


def held_reports(rows: Sequence[Mapping[str, Any]]) -> dict[str, Held]:
    """The newest finished fetch of each report a filer's file holds."""
    out: dict[str, Held] = {}
    for r in sorted(rows, key=lambda r: str(r.get("fetched_at"))):
        if r.get("outcome") in ("answered", "absent", "too_large"):
            out[str(r["accession"])] = Held(
                r["outcome"], str(r["fetched_at"]), str(r.get("run_id") or "")
            )
    return out


# ── The segment note's vocabulary ──────────────────────────────────────────────────────────────

NOTE_RULES = """
select rule, pattern, role
  from market.segment_note_rule
 where regulator = %s and rule in ('heading', 'label', 'member', 'concept')
 order by rule, priority desc, pattern
"""
AXES = "select kind, axis from market.segment_axis where taxonomy = %s order by kind"


@dataclass(frozen=True)
class Vocabulary:
    note: sn.NoteVocabulary
    #: A kind (`business`, `product`, `geography`) to its axis (`hkex:segments`).
    axes: dict[str, str]


def build_vocabulary(
    rules: Sequence[tuple[str, str, str]], axes: Sequence[tuple[str, str]]
) -> Vocabulary | None:
    by_rule: dict[str, list[tuple[str, str]]] = {}
    for rule, pattern, role in rules:
        by_rule.setdefault(rule, []).append((pattern, role))
    if not all(by_rule.get(needed) for needed in ("heading", "label", "concept")) or not axes:
        return None
    return Vocabulary(
        sn.NoteVocabulary(
            headings=tuple(sn.Heading(p, r) for p, r in by_rule["heading"]),
            labels=tuple(sn.Label(p, r) for p, r in by_rule["label"]),
            members=tuple(sn.Heading(p, r) for p, r in by_rule.get("member", [])),
            concepts=tuple((r, p) for p, r in by_rule["concept"]),
            spaced=True,
            concept_decides=True,
        ),
        dict(axes),
    )


def note_vocabulary(conn: Any) -> Vocabulary | None:
    """The reader's vocabulary, or None while muffin-deployment has seeded none: the lane then reads
    nothing, so the image can roll before the deploy."""
    with conn.cursor() as cur:
        cur.execute(NOTE_RULES, (REGULATOR,))
        rules = [(str(a), str(b), str(c)) for a, b, c in cur.fetchall()]
        cur.execute(AXES, (REGULATOR,))
        axes = [(str(k), str(a)) for k, a in cur.fetchall()]
    return build_vocabulary(rules, axes)
