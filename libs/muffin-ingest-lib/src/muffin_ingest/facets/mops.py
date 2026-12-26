"""Taiwan's segment lane: MOPS's filers, their report lists, and which annual reports are due.

Phase 6c step 8b (umbrella docs/specs/2026-12-13-taiwan-segments.md). The PDF reader is
`facets.mops_note`; the requests are `providers.mops`. Shaped as `facets.cninfo`.

A FILER IS A COMPANY CODE (`2317`), the four-digit stem of a `.TW` or `.TWO` provider symbol: the
code is what MOPS's list is asked with, and TPEx companies are listed the same way as TWSE ones
(measured on 6488, 3105 and 5347).

ONLY THE COMPANY'S OWN ANNUAL REPORT IS READ: the fourth-quarter `AI1` file (consolidated, Chinese
edition), from FY2013, when Taiwan adopted IFRS and the `AI1` files begin (the user's decision of
2026-12-13). A company with no subsidiaries has nothing to consolidate and files the `AI2`
(`個別財報`, individual) instead: 329 reports of 46 companies, the high-speed railway among them,
measured 2026-12-26. The list also names the quarterly reports, the English edition (`AIA`) and the
parent-only reports of companies that do consolidate (`AI3`, `AIC`), which are never fetched.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal

from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets import segments
from muffin_ingest.providers import mops

REGULATOR = "mops"
#: `market.data_source` code of every row this lane writes (filings and segments).
SOURCE = "mops"
#: `filing_form` codes: the annual consolidated report, and the report of a company with nothing to
#: consolidate.
FORM = "AI1"
INDIVIDUAL = "AI2"
FORMS = (FORM, INDIVIDUAL)
#: The first fiscal year read: IFRS adoption, and the first year an `AI1` file exists.
FIRST_YEAR = 2013
#: A calendar-year filer's year end; a filer on another calendar is not read (counted).
CALENDAR_END = "12-31"

#: A list row: `readfile2("A","2317","202504_2317_AI1.pdf")`, its size, and the ROC upload time.
_ROW = re.compile(
    r"""readfile2?\("A","(?P<code>[0-9A-Z]+)","(?P<file>(?P<year>\d{4})(?P<q>\d{2})_[0-9A-Z]+_(?P<ed>[A-Z0-9]+)\.pdf)"\)"""
    r""".*?<td[^>]*>\s*(?P<size>[\d,]*)\s*</td>\s*<td[^>]*>\s*(?P<roc>\d{2,3})/(?P<m>\d{2})/(?P<d>\d{2})""",
    re.DOTALL,
)


#: The company's fiscal calendar, as the list page states it: `會計期間：` then `曆年制` on the next
#: line. Matched as the field's whole value, never as a substring: `非曆年制` (a non-calendar year)
#: contains `曆年制`.
_CALENDAR = re.compile(r"會計期間[:：](?:\s|<[^>]*>|&nbsp;)*曆年制")


@dataclass(frozen=True)
class Report:
    """One file a company's list names."""

    filename: str
    code: str
    year: int
    quarter: int
    edition: str
    size: int | None
    #: The day MOPS says the file was uploaded (Taipei), or None.
    uploaded: date | None

    @property
    def is_annual(self) -> bool:
        """A year's report of the company itself, consolidated or individual (`Listing.annual`)."""
        return self.quarter == 4 and self.edition in FORMS and self.year >= FIRST_YEAR

    @property
    def period_ending(self) -> str:
        return f"{self.year}-{CALENDAR_END}"


@dataclass(frozen=True)
class Listing:
    reports: list[Report]
    #: Whether the company keeps a calendar year (`會計期間：曆年制`).
    calendar: bool

    @property
    def annual(self) -> list[Report]:
        """One report a year, the consolidated one where there is one: some companies list both."""
        years: dict[int, Report] = {}
        for r in self.reports:
            if r.is_annual and (r.year not in years or r.edition == FORM):
                years[r.year] = r
        return [years[y] for y in sorted(years)]


def parse_list(body: bytes) -> Listing:
    """A list page -> its reports, each file once (the newest upload wins)."""
    text = mops.text_of(body)
    found: dict[str, Report] = {}
    for m in _ROW.finditer(text):
        try:
            uploaded: date | None = date(int(m["roc"]) + 1911, int(m["m"]), int(m["d"]))
        except ValueError:
            uploaded = None
        report = Report(
            filename=m["file"],
            code=m["code"],
            year=int(m["year"]),
            quarter=int(m["q"]),
            edition=m["ed"],
            size=int(m["size"].replace(",", "")) if m["size"] else None,
            uploaded=uploaded,
        )
        held = found.get(report.filename)
        if held is None or (report.uploaded or date.min) > (held.uploaded or date.min):
            found[report.filename] = report
    return Listing(sorted(found.values(), key=lambda r: r.filename), bool(_CALENDAR.search(text)))


# ── Queries ────────────────────────────────────────────────────────────────────────────────────

#: Taiwan's equities and their company codes, from the `.TW` / `.TWO` provider symbol, and whether
#: the SEC already gives each a split (TSMC and UMC file 20-Fs): one regulator per company
#: (Phase 6c decision 2), as `esef.SECURITIES` tests it.
SECURITIES = r"""
select s.security_id::text, min(substring(p.symbol from '^([0-9]{4})\.TWO?$')),
       exists (select 1 from market.security_segment g
                where g.security_id = s.security_id and g.source_code like 'sec%'
                  and g.metric_code = 'revenue' and g.partition_id > 0 and g.parent_member is null
                  and g.period_type = 'annual'
                  and g.period_ending >= current_date - interval '30 months')
  from market.security s
  join market.security_provider_symbol p
    on p.security_id = s.security_id and p.symbol ~ '^[0-9]{4}\.TWO?$'
 where s.security_type_code = 'equity'
 group by s.security_id
"""

#: The run's filers: company code -> every security holding it.
FILERS = """
select sf.filer_id, array_agg(distinct sf.security_id::text)
  from market.security_filer sf
 where sf.source_code = 'mops' and sf.filer_id = any(%s)
 group by sf.filer_id
"""

_UNREAD = segments.unread_sql(REGULATOR)

#: Of some reports, those read at the current parser version: the rest are due.
READ_ALREADY = f"""
select distinct f.accession_number
  from market.security_filing f
 where f.source_code = 'mops' and f.accession_number = any(%s) and not {_UNREAD}
"""

#: A filer's annual reports that are due, or named: each with the securities whose row is unread.
FILINGS = f"""
select f.accession_number, min(f.filing_date), min(f.report_date),
       array_agg(f.security_id::text order by f.security_id) filter (where {_UNREAD}),
       array_agg(f.security_id::text order by f.security_id)
  from market.security_filing f
 where f.source_code = 'mops' and f.report_type in {FORMS}
   and f.security_id = any(%s::uuid[])
 group by f.accession_number
having bool_or({_UNREAD}) or f.accession_number = any(%s)
"""

#: Annual reports never read that we have held for N days, and those behind the parser.
UNREAD = f"""
select count(distinct f.accession_number) filter (where {{never}}),
       count(distinct f.security_id) filter (where {{never}}),
       count(distinct f.accession_number) filter (where f.segments_parsed_at is not null)
  from market.security_filing f
 where f.source_code = 'mops' and f.report_type in {FORMS} and {_UNREAD}
""".format(
    never="f.segments_parsed_at is null and f.as_of <= now() - make_interval(days => %(days)s)"
)


@dataclass(frozen=True)
class Filer:
    code: str
    security_ids: tuple[str, ...]


def filers(conn: Any, codes: Sequence[str]) -> dict[str, Filer]:
    if not codes:
        return {}
    with conn.cursor() as cur:
        cur.execute(FILERS, (list(codes),))
        return {
            str(code): Filer(str(code), tuple(sorted(str(s) for s in ids)))
            for code, ids in cur.fetchall()
        }


def read_already(conn: Any, filenames: Sequence[str]) -> set[str]:
    if not filenames:
        return set()
    with conn.cursor() as cur:
        cur.execute(READ_ALREADY, (list(filenames),))
        return {str(r[0]) for r in cur.fetchall()}


@dataclass(frozen=True)
class Filing:
    accession: str
    filing_date: date | None
    period_ending: date | None
    security_ids: tuple[str, ...]
    due: bool


def filings(conn: Any, security_ids: Sequence[str], named: Sequence[str] = ()) -> list[Filing]:
    """A filer's due annual reports and any named ones, OLDEST FIRST: a report restates the year
    before it, and the newer one must be written last."""
    if not security_ids:
        return []
    with conn.cursor() as cur:
        cur.execute(FILINGS, (list(security_ids), list(named)))
        found = [
            Filing(str(acc), filed, period, tuple(unread or holding), bool(unread))
            for acc, filed, period, unread, holding in cur.fetchall()
        ]
    return sorted(found, key=lambda f: (f.period_ending or date.min, f.accession))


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


def filing_rows(security_ids: Sequence[str], listing: Listing) -> list[dict[str, Any]]:
    """`security_filing` rows for a filer's annual reports (`Listing.annual`), for each security.

    Only these columns are written, so `segments_parsed_at` and `segments_parser_version` stand: a
    re-read list must never make a report look unread."""
    return [
        {
            "security_id": sid,
            "accession_number": r.filename,
            "report_type": r.edition,
            "report_date": r.period_ending,
            "filing_date": r.uploaded.isoformat() if r.uploaded else None,
            "report_url": mops.public_report_url(r.code, r.filename),
            "source_code": SOURCE,
            # LOAD-BEARING: the SEC queue selects `is_xbrl` filings to parse.
            "is_xbrl": False,
        }
        for sid in security_ids
        for r in listing.annual
    ]


# ── Raw ────────────────────────────────────────────────────────────────────────────────────────

#: What stage 1 adds to a document's row, and why each may be added (raw-layer rule):
#:   `document`     `list` (the company's report list) or `report`;
#:   `accession`    `list`, or the report's file name: the key to our model;
#:   `code`         the company code the list was asked with, which a report's body does not name;
#:   `http_status`  200 or 404;
#:   `outcome`      how a fetch ENDED (`answered`, `absent`, `too_large`, `not_pdf`, `no_link`).
CONTEXT_COLUMNS = ("document", "accession", "code", "http_status", "outcome")
MERGE_ON = ("document", "accession")

ReportOutcome = Literal["answered", "absent", "too_large", "not_pdf", "no_link"]
REPORT_OUTCOMES: frozenset[str] = frozenset(
    ("answered", "absent", "too_large", "not_pdf", "no_link")
)


def list_row(answer: mops.Answer, *, code: str, run_id: str) -> dict[str, Any]:
    return {
        **answer.document.as_row(run_id),
        "document": "list",
        "accession": "list",
        "code": code,
        "http_status": answer.status,
        "outcome": "answered" if answer.status == 200 else "absent",
    }


def report_outcome(answer: mops.Answer) -> ReportOutcome:
    if answer.too_large:
        return "too_large"
    if answer.status != 200:
        return "absent"
    return "answered" if mops.is_pdf(answer.document.body) else "not_pdf"


def report_row(answer: mops.Answer, *, filename: str, code: str, run_id: str) -> dict[str, Any]:
    return {
        **answer.document.as_row(run_id),
        "document": "report",
        "accession": filename,
        "code": code,
        "http_status": answer.status,
        "outcome": report_outcome(answer),
    }


def no_link_row(answer: mops.Answer, *, code: str, filename: str, run_id: str) -> dict[str, Any]:
    """MOPS answered the link request with a page naming no report: that page, kept whole, so stage
    2 can mark the report rather than ask it for ever."""
    return {
        **answer.document.as_row(run_id),
        "document": "report",
        "accession": filename,
        "code": code,
        "http_status": answer.status,
        "outcome": "no_link",
    }


def newest_list(rows: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    """The newest answered list a filer's file holds."""
    answered = [
        r
        for r in rows
        if r.get("document") == "list" and r.get("http_status") == 200 and r.get("body") is not None
    ]
    return max(answered, key=lambda r: str(r.get("fetched_at"))) if answered else None


@dataclass(frozen=True)
class Held:
    """A report's newest finished fetch."""

    outcome: ReportOutcome
    fetched_at: str
    run_id: str


def held_report(rows: Sequence[Mapping[str, Any]], filename: str) -> Held | None:
    done = [
        r
        for r in rows
        if r.get("document") == "report"
        and r.get("accession") == filename
        and r.get("outcome") in REPORT_OUTCOMES
        and r.get("fetched_at") is not None
    ]
    if not done:
        return None
    newest = max(done, key=lambda r: str(r["fetched_at"]))
    return Held(newest["outcome"], str(newest["fetched_at"]), str(newest.get("run_id") or ""))


def report_body(rows: Sequence[Mapping[str, Any]], held: Held) -> bytes | None:
    """The PDF the given fetch wrote, or None."""
    if held.outcome != "answered":
        return None
    for row in rows:
        if (
            row.get("document") == "report"
            and str(row.get("run_id") or "") == held.run_id
            and row.get("body")
        ):
            return bytes(row["body"])
    return None


def reuploaded(report: Report, held: Held | None) -> bool:
    """Whether MOPS lists an upload of a report no older than the fetch raw holds: a corrected
    report re-filed under the same file name, which must be fetched and read again.

    ON OR AFTER THE FETCH'S DAY: MOPS states the upload to the day (Taipei), so a correction filed
    later on the day of our fetch carries the same date. `>` would never fetch it; `>=` costs one
    extra fetch for a report fetched on its upload day, after which the fetch is newer."""
    if held is None or report.uploaded is None:
        return False
    try:
        fetched = datetime.fromisoformat(held.fetched_at).date()
    except ValueError:
        return False
    return report.uploaded >= fetched


# ── The segment note's vocabulary ──────────────────────────────────────────────────────────────

NOTE_RULES = """
select rule, pattern, role
  from market.segment_note_rule
 where regulator = %s and rule in ('heading', 'label', 'member')
 order by rule, priority desc, pattern
"""


def note_vocabulary(conn: Any) -> sn.NoteVocabulary | None:
    """The reader's vocabulary, or None while muffin-deployment has seeded no heading or label: the
    lane then reads nothing, so the image can roll before the deploy."""
    from muffin_ingest.facets import cninfo

    with conn.cursor() as cur:
        cur.execute(NOTE_RULES, (REGULATOR,))
        rules = [(str(a), str(b), str(c)) for a, b, c in cur.fetchall()]
    return cninfo.build_note_vocabulary(rules)
