"""China's segment lane: CNINFO's filers, its annual-report announcements, and which are due.

PORTED FROM THE EDGE's `cn-filings` and `security-cn-segments` handlers and their queues,
`market.pending_cn_filings` and `pending_cn_segments` (Phase 6, decided 2026-11-09). The PDF parser
is `facets.cn_pdf`; this module is the CNINFO side of it.

WHAT CHANGED FROM THE EDGE, AND WHY:
  * the org id comes from CNINFO's stock lists (two requests a week) instead of one lookup per
    company; all 2,173 agree (measured 2026-11-15);
  * a company is walked on a 30-day hash-spread floor instead of every 180 days;
  * a refusal or a failed fetch never stamps a report read (the edge stamped every non-200);
  * an unreadable report (the parsing child died or raised) is counted on its own and stamped, as
    the edge stamped an oversized one: it is a settled fact about that file until the parser
    changes;
  * `filing_date` is written beside `report_date`. CNINFO's rows carried the announcement date in
    `report_date` and no `filing_date`, which left the newer-filing-owns-the-rows rule
    (`segment_tables.HELD_BY_NEWER`) unable to order an original report and its correction.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any, Literal

from muffin_ingest.facets import cn_pdf, segments
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets.segments import SegmentFact
from muffin_ingest.providers import cninfo
from muffin_ingest.providers.documents import Document

REGULATOR = "cninfo"
#: `market.data_source` code of every row this lane writes (filings and segments); the edge's.
SOURCE = "cninfo"

#: `filing_form` codes. The category files three documents and only the full report carries the
#: mandated table; the summary omits it and the English edition has English headings.
FULL = "年度报告"
SUMMARY = "年度报告摘要"
ENGLISH = "年度报告（英文版）"

Kind = Literal["full", "summary", "english"]
_ANNUAL_REPORT = re.compile(r"annual\s+report", re.IGNORECASE)
FORM_FOR: dict[str, str] = {"full": FULL, "summary": SUMMARY, "english": ENGLISH}


def classify(title: str) -> Kind:
    """Which document an announcement is, from its own title (measured 2026-09-06): `摘要` is the
    summary, `英文` or `annual report` the English edition, anything else the full report (a
    corrected one included). The title often omits the company name, so nothing depends on it."""
    t = title or ""
    if "摘要" in t:
        return "summary"
    if "英文" in t or _ANNUAL_REPORT.search(t):
        return "english"
    return "full"


#: CNINFO dates an announcement at midnight Beijing time. China keeps no daylight saving, so a
#: fixed offset is exact and needs no time-zone database in the image.
BEIJING = timezone(timedelta(hours=8))


def iso_from_epoch_ms(value: Any) -> str | None:
    """CNINFO's dates are epoch milliseconds at Beijing midnight; a non-number is an absence, not a
    zero. Read in UTC, as the edge read them, every date was the day before: 长江电力's FY2025
    report, filed under `finalpage/2026-04-30/`, is stamped 1777478400000, 16:00 UTC on the 29th."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return datetime.fromtimestamp(value / 1000, BEIJING).date().isoformat()


@dataclass(frozen=True)
class Announcement:
    title: str
    #: The PDF's public URL: the document's identity, stored as the filing's accession.
    url: str
    date: str | None
    kind: Kind
    size_kb: float | None

    @property
    def is_report(self) -> bool:
        """A full report the parser can read. The annual category also lists `主要财务指标` (a
        `.js` data file) and `.html` pages under report-like titles: measured 2026-11-15, 6,903 and
        606 of the 32,275 rows the edge typed `年度报告`. They stay in `security_filing` as filed,
        and are never fetched."""
        return self.kind == "full" and self.url.lower().endswith(".pdf")


def parse_announcements(body: bytes) -> list[Announcement]:
    """A search answer -> its announcements. `adjunctUrl` is a PATH on the static host."""
    try:
        data = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return []
    rows = data.get("announcements") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        return []
    out: list[Announcement] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        path = row.get("adjunctUrl")
        if not isinstance(path, str) or not path:
            continue
        title = str(row.get("announcementTitle") or "")[:300]
        size = row.get("adjunctSize")
        out.append(
            Announcement(
                title=title,
                url=f"{cninfo.STATIC_ORIGIN}/{path.lstrip('/')}",
                date=iso_from_epoch_ms(row.get("announcementTime")),
                kind=classify(title),
                size_kb=float(size)
                if isinstance(size, (int, float)) and not isinstance(size, bool)
                else None,
            )
        )
    return out


def org_ids(bodies: Sequence[bytes]) -> dict[str, str]:
    """The stock lists -> six-digit code -> org id. A code listed twice keeps its first org id."""
    out: dict[str, str] = {}
    for body in bodies:
        data = json.loads(body)
        rows = data.get("stockList") if isinstance(data, dict) else data
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            code, org = str(row.get("code") or ""), row.get("orgId")
            if re.fullmatch(r"\d{6}", code) and isinstance(org, str) and org:
                out.setdefault(code, org)
    return out


def hk_org_ids(bodies: Sequence[bytes]) -> dict[int, str]:
    """Hong Kong code (as a number: `00939` -> 939) -> org id, for the H-shares whose org id is an
    A-share's. A Hong Kong line of a company with no A-share has no CNINFO filer to map onto."""
    a_shares = set(org_ids(bodies).values())
    out: dict[int, str] = {}
    for body in bodies:
        data = json.loads(body)
        rows = data.get("stockList") if isinstance(data, dict) else data
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            code, org = str(row.get("code") or ""), row.get("orgId")
            if re.fullmatch(r"\d{4,5}", code) and isinstance(org, str) and org in a_shares:
                out.setdefault(int(code), org)
    return out


# ── Queries ────────────────────────────────────────────────────────────────────────────────────

#: The six-digit codes a security is known by: from a listing on a mainland exchange, or from the
#: symbol it is priced by (`688795.SS`). 52 companies held a listing row with no symbol in it, so
#: they had no filer: 摩尔线程, 华电新能, BOE's B-share (2026-12-27). The exchange decides, not the
#: country: Korean codes have six digits too, and 华润微 is a Cayman company.
_CODES = r"""
        select l.symbol code
          from market.listing l
          join market.exchange e on e.exch_code = l.exch_code and e.country_iso2 = 'CN'
         where l.security_id = holder.security_id and l.symbol ~ '^[0-9]{6}$'
        union all
        select substring(p.symbol from '^([0-9]{6})\.(?:SS|SZ)$')
          from market.security_provider_symbol p
         where p.security_id = holder.security_id
"""

#: The equities listed on the mainland: A-shares, and B-shares, whose org id is their A-share's.
SECURITIES = f"""
select holder.security_id::text, min(c.code)
  from market.security holder
  join lateral ({_CODES}) c on c.code is not null
 where holder.security_type_code = 'equity'
 group by holder.security_id
"""

#: Equities with a Hong Kong line, and its code as a number: from a listing on `HK` or a `.HK`
#: provider symbol. An H-share is often held under an OTC line only, so this reaches some of them.
HK_SECURITIES = r"""
select s.security_id::text, min(c.code::int)
  from market.security s
  join lateral (
        select substring(l.symbol from '^0*([0-9]{1,5})$') code
          from market.listing l where l.security_id = s.security_id and l.exch_code = 'HK'
        union all
        select substring(p.symbol from '^0*([0-9]{1,5})\.HK$')
          from market.security_provider_symbol p where p.security_id = s.security_id
       ) c on c.code is not null
 where s.security_type_code = 'equity'
 group by s.security_id
"""

#: The run's filers: org id -> the code the search is asked with, and EVERY security holding it.
#: The code comes from any holder that has one, so a holder with none (an H-share line, a sibling)
#: still receives the filer's reports: joining each holder to its own six-digit listing dropped it
#: from the security list without a word. The lowest is the A-share's (`600845` before `900926`).
FILERS = f"""
select sf.filer_id,
       (select min(c.code)
          from market.security_filer holder
          join lateral ({_CODES}) c on c.code is not null
         where holder.source_code = 'cninfo' and holder.filer_id = sf.filer_id),
       array_agg(distinct sf.security_id::text)
  from market.security_filer sf
 where sf.source_code = 'cninfo' and sf.filer_id = any(%s)
 group by sf.filer_id
"""

_UNREAD = segments.unread_sql(REGULATOR)

#: Only a PDF link is a report the parser can read (`Announcement.is_report`). Both `%` are
#: escaped: every query this joins takes parameters.
_PDF = "lower(f.accession_number) like '%%.pdf'"

#: Of some reports, those read at the current parser version: the rest are due.
READ_ALREADY = f"""
select distinct f.accession_number
  from market.security_filing f
 where f.source_code = 'cninfo' and f.accession_number = any(%s) and not {_UNREAD}
"""

#: A filer's full reports that are due, or named: each with the securities whose row is unread.
FILINGS = f"""
select f.accession_number, min(coalesce(f.filing_date, f.report_date)),
       array_agg(f.security_id::text order by f.security_id) filter (where {_UNREAD}),
       array_agg(f.security_id::text order by f.security_id)
  from market.security_filing f
 where f.source_code = 'cninfo' and f.report_type = '{FULL}' and {_PDF}
   and f.security_id = any(%s::uuid[])
 group by f.accession_number
having bool_or({_UNREAD}) or f.accession_number = any(%s)
"""

#: Full reports never read that we have held for N days, and those behind the parser.
UNREAD = f"""
select count(distinct f.accession_number) filter (where {{never}}),
       count(distinct f.security_id) filter (where {{never}}),
       count(distinct f.accession_number) filter (where f.segments_parsed_at is not null)
  from market.security_filing f
 where f.source_code = 'cninfo' and f.report_type = '{FULL}' and {_PDF} and {_UNREAD}
""".format(
    never="f.segments_parsed_at is null and f.as_of <= now() - make_interval(days => %(days)s)"
)


@dataclass(frozen=True)
class Filer:
    org_id: str
    code: str
    security_ids: tuple[str, ...]


def filers(conn: Any, org: Sequence[str]) -> dict[str, Filer]:
    if not org:
        return {}
    with conn.cursor() as cur:
        cur.execute(FILERS, (list(org),))
        return {
            str(o): Filer(str(o), str(code), tuple(sorted(str(s) for s in ids)))
            for o, code, ids in cur.fetchall()
        }


def read_already(conn: Any, urls: Sequence[str]) -> set[str]:
    if not urls:
        return set()
    with conn.cursor() as cur:
        cur.execute(READ_ALREADY, (list(urls),))
        return {str(r[0]) for r in cur.fetchall()}


@dataclass(frozen=True)
class Filing:
    accession: str
    filing_date: date | None
    security_ids: tuple[str, ...]
    due: bool


def filings(conn: Any, security_ids: Sequence[str], named: Sequence[str] = ()) -> list[Filing]:
    """A filer's due full reports and any named ones, OLDEST FIRST: a correction restates the
    year its original stated, and the newer one must be written last."""
    if not security_ids:
        return []
    with conn.cursor() as cur:
        cur.execute(FILINGS, (list(security_ids), list(named)))
        found = [
            Filing(str(acc), filed, tuple(unread or holding), bool(unread))
            for acc, filed, unread, holding in cur.fetchall()
        ]
    return sorted(found, key=lambda f: (f.filing_date or date.min, f.accession))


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


def filing_rows(security_ids: Sequence[str], found: Sequence[Announcement]) -> list[dict[str, Any]]:
    """`security_filing` rows for every announcement, for every security of the filer.

    Only these columns are written, so `segments_parsed_at` and `segments_parser_version` stand: a
    re-walk must never make a report look unread.
    """
    return [
        {
            "security_id": sid,
            "accession_number": a.url,
            "report_type": FORM_FOR[a.kind],
            "report_date": a.date,
            "filing_date": a.date,
            "report_url": a.url,
            "source_code": SOURCE,
            # LOAD-BEARING: the SEC queue selects `is_xbrl` filings to parse.
            "is_xbrl": False,
        }
        for sid in security_ids
        for a in found
    ]


# ── Raw ────────────────────────────────────────────────────────────────────────────────────────

#: What stage 1 adds to a document's row, and why each may be added (raw-layer rule):
#:   `document`     `announcements` (the search, page `accession`) or `report`;
#:   `accession`    the page asked (`page-1`) or the report's public URL: the key to our model;
#:   `code`         the stock code the search was asked with, which the body does not echo;
#:   `http_status`  200 or 404, or the 5xx of a `report_error`;
#:   `outcome`      how a report fetch ENDED (`answered`, `absent`, `too_large`, `not_pdf`), or
#:                  `server_error` for a `report_error` row.
#:
#: A `report_error` row is a 5xx answer to a report's URL, kept per DAY: its accession is
#: `<url>@<yyyy-mm-dd>`, so the merge keeps one per day where one row per URL would keep only the
#: newest, and the days a document failed can be counted (`server_error_days`).
CONTEXT_COLUMNS = ("document", "accession", "code", "http_status", "outcome")
MERGE_ON = ("document", "accession")

ReportOutcome = Literal["answered", "absent", "too_large", "not_pdf"]
REPORT_OUTCOMES: frozenset[str] = frozenset(("answered", "absent", "too_large", "not_pdf"))


def list_row(answer: cninfo.Answer, *, code: str, page: int, run_id: str) -> dict[str, Any]:
    return {
        **answer.document.as_row(run_id),
        "document": "announcements",
        "accession": f"page-{page}",
        "code": code,
        "http_status": answer.status,
        "outcome": "answered" if answer.status == 200 else "absent",
    }


def report_outcome(answer: cninfo.Answer) -> ReportOutcome:
    if answer.too_large:
        return "too_large"
    if answer.status != 200:
        return "absent"
    return "answered" if cninfo.is_pdf(answer.document.body) else "not_pdf"


def report_row(answer: cninfo.Answer, *, url: str, code: str, run_id: str) -> dict[str, Any]:
    return {
        **answer.document.as_row(run_id),
        "document": "report",
        "accession": url,
        "code": code,
        "http_status": answer.status,
        "outcome": report_outcome(answer),
    }


#: The document kind of a 5xx answer to a report's URL.
REPORT_ERROR = "report_error"

#: A REPORT IS DEAD AFTER A SERVER ERROR ON THIS MANY SEPARATE DAYS (UTC), and is then stamped read
#: with no rows (decided by the user on 2026-12-04). CNINFO's static host answers two 2002-03 PDFs
#: with its own 504 after ~31 s on every visit, and each visit used to stop the run, leaving 59
#: reports behind them unasked. Separate days, not attempts, so one bad hour cannot mark a document.
DEAD_AFTER_DAYS = 3


def error_row(
    document: Document, status: int, *, url: str, code: str, run_id: str
) -> dict[str, Any]:
    """The 5xx a report's URL answered, whole, filed under that UTC day."""
    day = document.fetched_at.astimezone(UTC).date().isoformat()
    return {
        **document.as_row(run_id),
        "document": REPORT_ERROR,
        "accession": f"{url}@{day}",
        "code": code,
        "http_status": status,
        "outcome": "server_error",
    }


def server_error_days(rows: Sequence[Mapping[str, Any]], url: str) -> list[str]:
    """The UTC days a report's URL answered a server error, oldest first."""
    prefix = f"{url}@"
    return sorted(
        {
            str(r["accession"])[len(prefix) :]
            for r in rows
            if r.get("document") == REPORT_ERROR
            and str(r.get("accession") or "").startswith(prefix)
        }
    )


def last_server_error(rows: Sequence[Mapping[str, Any]], url: str) -> str | None:
    """When the newest server error for a report's URL was fetched."""
    prefix = f"{url}@"
    at = [
        str(r["fetched_at"])
        for r in rows
        if r.get("document") == REPORT_ERROR
        and str(r.get("accession") or "").startswith(prefix)
        and r.get("fetched_at") is not None
    ]
    return max(at) if at else None


def is_dead(rows: Sequence[Mapping[str, Any]], url: str) -> bool:
    """A report CNINFO has answered with a server error on `DEAD_AFTER_DAYS` separate days."""
    return len(server_error_days(rows, url)) >= DEAD_AFTER_DAYS


def has_more(body: bytes) -> bool:
    """Whether a search page says the category holds more announcements than it showed.

    `hasMore` is the field to trust: measured 2026-11-23, `totalpages` reads 1 for 689 of the
    1,418 filers whose `totalAnnouncement` is above one page (38 to 57 against a page of 30)."""
    try:
        data = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return False
    return isinstance(data, dict) and data.get("hasMore") is True


def history_pages(rows: Sequence[Mapping[str, Any]]) -> dict[int, Mapping[str, Any]]:
    """The answered search pages after the first a filer's file holds, by page number.

    History is walked once: a report reaches a later page only by being pushed down by newer ones,
    which page 1 has already listed, so a stored page never needs asking again."""
    out: dict[int, Mapping[str, Any]] = {}
    for r in rows:
        accession = str(r.get("accession") or "")
        if (
            r.get("document") == "announcements"
            and accession.startswith("page-")
            and accession[5:].isdigit()
            and int(accession[5:]) > 1
            and r.get("http_status") == 200
            and r.get("body") is not None
        ):
            out[int(accession[5:])] = r
    return out


def newest_list(rows: Sequence[Mapping[str, Any]]) -> Mapping[str, Any] | None:
    """The newest answered search page 1 a filer's file holds."""
    answered = [
        r
        for r in rows
        if r.get("document") == "announcements"
        and r.get("accession") == "page-1"
        and r.get("http_status") == 200
        and r.get("body") is not None
    ]
    return max(answered, key=lambda r: str(r.get("fetched_at"))) if answered else None


@dataclass(frozen=True)
class Held:
    """A report's newest finished fetch."""

    outcome: ReportOutcome
    fetched_at: str
    run_id: str
    #: True once retention dropped the body: the report is no longer held, only recorded.
    pruned: bool


def held_report(rows: Sequence[Mapping[str, Any]], url: str) -> Held | None:
    done = [
        r
        for r in rows
        if r.get("document") == "report"
        and r.get("accession") == url
        and r.get("outcome") in REPORT_OUTCOMES
        and r.get("fetched_at") is not None
    ]
    if not done:
        return None
    newest = max(done, key=lambda r: str(r["fetched_at"]))
    pruned = newest.get("outcome") == "answered" and newest.get("pruned_at") is not None
    return Held(
        newest["outcome"], str(newest["fetched_at"]), str(newest.get("run_id") or ""), pruned
    )


def report_body(rows: Sequence[Mapping[str, Any]], held: Held) -> bytes | None:
    """The PDF the given fetch wrote, or None."""
    if held.outcome != "answered" or held.pruned:
        return None
    for row in rows:
        if (
            row.get("document") == "report"
            and str(row.get("run_id") or "") == held.run_id
            and row.get("body") is not None
        ):
            return bytes(row["body"])
    return None


def as_document(row: Mapping[str, Any]) -> Document:
    return Document(
        url=str(row["url"]),
        body=bytes(row["body"]),
        content_type=str(row.get("content_type") or ""),
        fetched_at=datetime.fromisoformat(str(row["fetched_at"])),
    )


# ── Retention (Phase 6 decision 4) ─────────────────────────────────────────────────────────────

#: Reports held whole above this are pruned, read ones oldest-read first, down to `TARGET_BYTES`.
CAP_BYTES = 5 * 1024**3
TARGET_BYTES = 4 * 1024**3
#: A read report is pruned this long after it was read, whatever the total.
KEEP_DAYS = 30

#: Of some reports, when each was read at the current parser version (the newest mark of any
#: security holding it). A report not returned is unread and is never pruned.
READ_AT = f"""
select f.accession_number, max(f.segments_parsed_at)
  from market.security_filing f
 where f.source_code = 'cninfo' and f.accession_number = any(%s)
 group by f.accession_number
having not bool_or({_UNREAD})
"""


@dataclass(frozen=True)
class HeldReport:
    key: str
    url: str
    bytes: int
    read_at: datetime | None


def read_at(conn: Any, urls: Sequence[str]) -> dict[str, datetime]:
    if not urls:
        return {}
    with conn.cursor() as cur:
        cur.execute(READ_AT, (list(urls),))
        return {str(url): at for url, at in cur.fetchall() if at is not None}


def choose_prunes(
    held: Sequence[HeldReport],
    *,
    now: datetime,
    cap: int = CAP_BYTES,
    target: int = TARGET_BYTES,
    keep_days: int = KEEP_DAYS,
) -> list[HeldReport]:
    """Which held reports lose their body: every read one older than `keep_days`, then, while the
    total is over `cap`, read ones oldest-read first until it is at or under `target`. An unread
    report is never chosen, so a backlog fetched faster than it is read can exceed the cap; the
    check reports that rather than losing a report nobody has read."""
    read = sorted((h for h in held if h.read_at is not None), key=lambda h: (h.read_at, h.url))
    chosen = [h for h in read if h.read_at is not None and (now - h.read_at).days >= keep_days]
    total = sum(h.bytes for h in held) - sum(h.bytes for h in chosen)
    if total > cap:
        taken = {id(h) for h in chosen}
        for h in read:
            if total <= target:
                break
            if id(h) in taken:
                continue
            chosen.append(h)
            total -= h.bytes
    return chosen


# ── A table whose stated unit is wrong ─────────────────────────────────────────────────────────
#
# 航天长峰 (600855) heads its FY2025 table `单位：元` over `军工电子 54,294.31`, two lines below
# its own text stating `军工电子业务主营业务收入54,294.31万元`. The reader takes the unit a table
# states, as it must, so the split was stored at 1/10,000: 0.12 m yuan for a 1.23 bn line. In the
# table nothing separates that from a small company. The company's own revenue does: it is stated
# apart from the table (the user's decision, 2026-11-23).
#
# Measured on production's 25 such reports: one more is off by exactly 1,000 (千元 figures under a
# 元 line), and the nine whose year has a stated revenue sit at 0.47 to 1.14 of it once corrected.
# A main-business split (主营业务) is not 营业收入, so a band of 1% would have caught two. The band
# is wide because the alternative is four orders of magnitude away: a split that is right sits near
# 1.0 of revenue unscaled, and the two factors' bands cannot overlap.
#
# AND THE OTHER WAY ROUND, which is the commoner: figures in yuan under a line that says ten
# thousands. 山东钢铁's FY2004 split was stored as 191 trillion yuan. Of 428 reports far off their
# company's own norm, most were (measured 2026-12-26, against the revenue each report states).
UNIT_FACTORS = (10_000, 1_000, 0.0001, 0.001)
# A unit further away is believed only where the figures then match closely: a figure that is no
# amount at all (`东北区 839.56`, 杭萧钢构 FY2004) can land anywhere: 中兴通讯's FY2005 is in
# millions with none stated, 国电电力's in yuan under a line that says hundreds of millions.
FAR_UNIT_FACTORS = (1_000_000, 100_000_000, 0.000001, 0.00000001)
FAR_UNIT_REVENUE_BAND = (0.9, 1.05)
UNIT_REVENUE_BAND = (0.3, 1.2)
#: How far a stated revenue's date may sit from the split's period end and still be that year.
UNIT_REVENUE_DAYS = 10

ANNUAL_REVENUE = """
select distinct on (m.as_of) m.as_of, m.value::float8
  from market.security_metric m
 where m.security_id = any(%s::uuid[]) and m.metric_code = 'revenue'
   and m.period_type = 'annual' and m.value > 0
 order by m.as_of, market.source_priority(m.source_code) desc, m.security_id
"""


def annual_revenue(conn: Any, security_ids: Sequence[str]) -> dict[date, float]:
    """The company's stated annual revenue by period end, from the best source per year."""
    if not security_ids:
        return {}
    with conn.cursor() as cur:
        cur.execute(ANNUAL_REVENUE, (list(security_ids),))
        return {as_of: float(value) for as_of, value in cur.fetchall()}


def _revenue_for(revenue: Mapping[date, float], ending: str) -> float | None:
    try:
        end = date.fromisoformat(ending)
    except ValueError:
        return None
    near = [
        (abs((as_of - end).days), value)
        for as_of, value in revenue.items()
        if abs((as_of - end).days) <= UNIT_REVENUE_DAYS
    ]
    return min(near)[1] if near else None


def key_revenue(report: cn_pdf.CnParseResult) -> Mapping[date, float]:
    """The year's revenue by the report's own key figures, the only evidence about a factor of two:
    a sentence may speak of something else (平安银行's revenue, told in 中国平安's report, is an
    eighth of the group's), and a provider's may be another measure, as a bank's often is."""
    if report.revenue_stated is None or report.period_ending is None or not report.revenue_is_key:
        return {}
    return {date.fromisoformat(report.period_ending): report.revenue_stated}


def said_revenue(report: cn_pdf.CnParseResult) -> Mapping[date, float]:
    """The year's revenue where the report states one outside its key figures only."""
    if report.revenue_stated is None or report.period_ending is None or report.revenue_is_key:
        return {}
    return {date.fromisoformat(report.period_ending): report.revenue_stated}


def with_key_revenue(
    revenue: Mapping[date, float], report: cn_pdf.CnParseResult
) -> Mapping[date, float]:
    """The company's stored revenue, and for a year without one its report's own key figure."""
    if report.period_ending is not None and _revenue_for(revenue, report.period_ending) is not None:
        return revenue
    return {**revenue, **key_revenue(report)}


#: What a list no line of the report totals may come to, as a share of its revenue. Less is a line
#: or two the reader took from a table it did not read; a list of what earns over a tenth of the
#: revenue, which many reports print, comes to more. More is one thing listed twice; segments
#: stated before what they sell each other come to less (中煤能源's to 1.09).
SHARE_OF_REVENUE = (0.2, 1.2)


def _placed_revenue(facts: Sequence[SegmentFact]) -> dict[tuple[str, str, int], float]:
    """What each split of the year's revenue comes to, by (axis, period, partition)."""
    totals: dict[tuple[str, str, int], float] = {}
    for f in facts:
        if (
            f.metric_code == "revenue"
            and f.period_type == "annual"
            and f.partition_id > 0
            and f.parent_member is None
        ):
            key = (f.axis, f.period_ending, f.partition_id)
            totals[key] = totals.get(key, 0.0) + f.value
    return totals


_INDUSTRY, _PRODUCT = cn_pdf.CN_TABLES[0][1], "cninfo:分产品"
#: How near the first lines of a list must come to the revenue to be a list of their own.
LIST_ROUNDING = 0.001


def _lines_that_are_the_revenue(lines: Sequence[tuple[str, float]], stated: float) -> int | None:
    """How many of the list's first lines come nearest to the revenue, others standing after."""
    near: list[tuple[float, int]] = []
    run = 0.0
    for n, (_, value) in enumerate(lines[:-1], 1):
        run += value
        near.append((abs(run - stated), n))
    off, n = min(near, default=(math.inf, 0))
    return n if off <= LIST_ROUNDING * stated else None


def without_impossible_splits(
    facts: Sequence[SegmentFact], revenue: Mapping[date, float]
) -> tuple[list[SegmentFact], int]:
    """Facts with no split its year's revenue rules out, and how many such splits there were. With
    no total printed a list is held against its own sum, so it always adds up:
    - 鼎汉技术's of FY2010 gave `海外 5,420,000` alone, 1.8% of its revenue, served as all of it;
    - 江山化工's of FY2008 gave its products and its regions as one list, twice its revenue.
    The figures are kept, outside any split. A total the report does print vouches for the list
    (`reconciled_to` is then not the list's own sum), however small a part of the revenue it is.

    TWO LISTS PRINTED AS ONE ARE TOLD APART WHERE THE FIRST COMES TO THE REVENUE: 伊利股份 FY2005
    lists three industries, 12,175 m, and then five products, 12,175 m again, as many Shanghai
    reports of 2004 to 2006 do. The first is the split; the second is one of its own when it comes
    to the revenue too, by product where the first is by industry, and else lines kept outside any.
    Its regions, held against twice the revenue and so in no split, are one after all."""
    moved: dict[tuple[str, str, int, str], tuple[str, int]] = {}
    wrong: dict[str, set[float]] = {}  # the totals the other lists were held against, by year
    sums: dict[tuple[str, str, int], float] = {}
    ruled_out = 0
    least, most = SHARE_OF_REVENUE
    for (axis, ending, partition), total in _placed_revenue(facts).items():
        stated = _revenue_for(revenue, ending)
        lines = [
            f
            for f in facts
            if (f.axis, f.period_ending, f.partition_id) == (axis, ending, partition)
            and f.metric_code == "revenue"
            and f.parent_member is None
        ]
        own_sum = all(
            f.reconciled_to is not None and abs(f.reconciled_to - total) <= abs(total) * 1e-9
            for f in lines
        )
        if stated is None or not own_sum or least * stated <= total <= most * stated:
            continue
        ruled_out += 1
        wrong.setdefault(ending, set()).add(round(total, 2))
        named = [(f.member_code, f.value) for f in lines]
        first = _lines_that_are_the_revenue(named, stated) or 0
        rest = named[first:]
        to = (axis, 0)
        if len(rest) > 1 and abs(sum(v for _, v in rest) - stated) <= LIST_ROUNDING * stated:
            to = (axis, 1 + max(f.partition_id for f in facts if f.axis == axis))
            if axis == _INDUSTRY and not any(
                f.axis == _PRODUCT and f.period_ending == ending for f in facts
            ):
                to = (_PRODUCT, 1)
        for member, _ in rest:
            moved[(axis, ending, partition, member)] = to
        sums[(axis, ending, partition)] = round(sum(v for _, v in named[:first]), 2)
        if to[1]:
            sums[(to[0], ending, to[1])] = round(sum(v for _, v in rest), 2)

    def placed(f: SegmentFact) -> SegmentFact:
        if f.parent_member is not None or not f.partition_id:
            return f  # what a line is made of is held against that line
        axis, partition = moved.get(
            (f.axis, f.period_ending, f.partition_id, f.member_code), (f.axis, f.partition_id)
        )
        total = sums.get((axis, f.period_ending, partition), f.reconciled_to)
        return replace(f, axis=axis, partition_id=partition, reconciled_to=total)

    out = [placed(f) for f in facts]
    for ending, totals in wrong.items():
        stated = _revenue_for(revenue, ending) or 0.0
        for axis in {f.axis for f in out if f.period_ending == ending}:
            of = [f for f in out if (f.axis, f.period_ending) == (axis, ending)]
            top = [f for f in of if f.metric_code == "revenue" and f.parent_member is None]
            total = round(sum(f.value for f in top), 2)
            held = {round(f.reconciled_to or 0.0, 2) for f in top}
            if (
                not any(f.partition_id for f in of)
                and held <= totals
                and total not in totals
                and abs(total - stated) <= LIST_ROUNDING * stated
            ):
                out = [
                    replace(f, partition_id=1, reconciled_to=total)
                    if (f.axis, f.period_ending) == (axis, ending) and f.parent_member is None
                    else f
                    for f in out
                ]
    return out, ruled_out


def rescale_misstated_units(
    facts: Sequence[SegmentFact],
    revenue: Mapping[date, float],
    said: Mapping[date, float] | None = None,
) -> tuple[list[SegmentFact], dict[tuple[str, str], float]]:
    """Facts with every table read in the wrong unit put right, and which (axis, period) were.

    A table is judged by its placed revenue split: annual, top level, `partition_id > 0`, each
    partition by itself (a line and what it is made of are two, and together twice the revenue:
    新宙邦 FY2010). When its total times a factor lands in `UNIT_REVENUE_BAND` of that year's stated
    revenue, every fact of that axis and period, of every metric, is multiplied by the factor. A
    year with no stated revenue is left as read: no evidence, no change.

    `said` is a sentence's revenue, for a year with no better. It may be a subsidiary's, and a
    figure taken at random falls in the wide band of some factor one time in five, so the split has
    to come close to it, as for a unit far away.
    """
    factor_of: dict[tuple[str, str], float] = {}
    low, high = UNIT_REVENUE_BAND
    for (axis, ending, _), total in _placed_revenue(facts).items():
        known = _revenue_for(revenue, ending)
        stated = known if known is not None else _revenue_for(said or {}, ending)
        if stated is None or total <= 0:
            continue
        near, far = FAR_UNIT_REVENUE_BAND
        for factor in (*UNIT_FACTORS, *FAR_UNIT_FACTORS):
            wide = factor in UNIT_FACTORS and known is not None
            least, most = (low, high) if wide else (near, far)
            if least <= total * factor / stated <= most:
                factor_of[(axis, ending)] = factor
                break
    if not factor_of:
        return list(facts), {}
    out: list[SegmentFact] = []
    for f in facts:
        scale = factor_of.get((f.axis, f.period_ending))
        if scale is None:
            out.append(f)
            continue
        out.append(
            replace(
                f,
                value=round(f.value * scale, 2),
                reconciled_to=None
                if f.reconciled_to is None
                else round(f.reconciled_to * scale, 2),
            )
        )
    return out, factor_of


#: How close a computed revenue split must come to the company's stated revenue to be kept.
COMPUTED_REVENUE_TOLERANCE = 0.005


def keep_computed_revenue(
    facts: Sequence[SegmentFact], revenue: Mapping[date, float]
) -> tuple[list[SegmentFact], int]:
    """Facts with every COMPUTED revenue split kept only where it is the company's revenue, and how
    many computed figures were dropped.

    A bank's note can print its segment revenue as components (net interest, net fees, investment
    income) with no 营业收入 row, and the reader sums them (`cn_note._with_computed_revenue`). The
    sum always reconciles to the table's own summed total, so that proves nothing: the user's rule
    (2026-12-20) is that a computed split stands only where its placed total is within
    `COMPUTED_REVENUE_TOLERANCE` of the year's stated annual revenue. A year with no stated revenue
    keeps nothing computed. The components stay printed in the note table either way."""
    totals: dict[tuple[str, str], float] = {}
    for f in facts:
        if f.computed and f.partition_id > 0 and f.parent_member is None:
            key = (f.axis, f.period_ending)
            totals[key] = totals.get(key, 0.0) + f.value
    kept_keys = set()
    for (axis, ending), total in totals.items():
        stated = _revenue_for(revenue, ending)
        if stated and abs(total - stated) <= COMPUTED_REVENUE_TOLERANCE * stated:
            kept_keys.add((axis, ending))
    out: list[SegmentFact] = []
    dropped = 0
    for f in facts:
        if f.computed and (f.axis, f.period_ending) not in kept_keys:
            dropped += 1
            continue
        out.append(f)
    return out, dropped


# ── The segment note's vocabulary ──────────────────────────────────────────────────────────────

#: `market.segment_note_rule` rows of the note reader (`cn_note`), in the order it tries them.
NOTE_RULES = """
select rule, pattern, role
  from market.segment_note_rule
 where regulator = %s and rule in ('heading', 'label', 'member')
 order by rule, priority desc, pattern
"""


def build_note_vocabulary(rules: Sequence[tuple[str, str, str]]) -> sn.NoteVocabulary | None:
    """The note reader's vocabulary, or None while no heading or label row exists: the stage stays
    off until muffin-deployment seeds the rows, so the image can roll before the deploy."""
    headings = tuple(sn.Heading(p, role) for rule, p, role in rules if rule == "heading")
    labels = tuple(sn.Label(p, role) for rule, p, role in rules if rule == "label")
    members = tuple(sn.Heading(p, role) for rule, p, role in rules if rule == "member")
    if not headings or not labels:
        return None
    return sn.NoteVocabulary(headings=headings, labels=labels, members=members)


def note_vocabulary(conn: Any) -> sn.NoteVocabulary | None:
    with conn.cursor() as cur:
        cur.execute(NOTE_RULES, (REGULATOR,))
        rules = [(str(a), str(b), str(c)) for a, b, c in cur.fetchall()]
    return build_note_vocabulary(rules)
