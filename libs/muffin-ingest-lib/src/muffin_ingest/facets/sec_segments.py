"""SEC's segment lane: which filings are due, and what raw holds for one.

PORTED FROM THE EDGE's `security-segments` handler and its queue, `market.pending_segments`
(Phase 6, decided 2026-11-09). The parser is `facets.segments`; this module is the SEC side of it.

THE QUEUE IS THE FILING TABLE'S OWN MARKERS, read per filer. A filing is due when its form carries
segments (`filing_form.carries_segments`, a control table: 10-K, 10-Q, 20-F, 40-F, and since
2026-11-21 the amended and transition forms measured to carry them, 10-Q/A, 20-F/A, 10-KT, 10-QT),
SEC says it carries XBRL, and it has never been read or was read by an older parser version. An
amendment that carries segments re-files the whole period and, being newer, keeps its rows over
its original's (`segment_tables.file_filing`). The edge's view ranked every filing of
every filer on each call, which is what timed out 17% of its runs (343 of 2,015 in the week to
2026-11-09); asked per filer through the primary key, the same question needs no ranking.

`is_xbrl` IS NEW HERE, AND MEASURED: 77,948 accounts filings carry `is_xbrl = false` (1993 to
2026-08) and not one of them has a segment row, so the two index requests the edge spent on each
bought nothing.

A CIK FANS OUT to every equity holding it, as in the SEC filer lane: GOOG and GOOGL share
Alphabet's filings, the instance is fetched once, and each security's rows are written from it.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date
from typing import Any, get_args

from muffin_ingest.facets import segments
from muffin_ingest.providers.documents import Document
from muffin_ingest.providers.sec_edgar import InstanceFetch, InstanceOutcome

REGULATOR = "sec"
#: `market.data_source` code of every row this lane writes; the edge wrote the same.
SOURCE = "sec-segments"

#: A filing's securities are the HOLDERS of its filer's CIK in `security_filer('sec')`: the CIK
#: holders themselves, and since Phase 6c the listings an issuer link maps onto the same filer (a
#: Petrobras local line), which have no `security.cik` and must still receive the segments.
_HOLDERS = """
  from market.security_filing f
  join market.security_filer holder
    on holder.security_id = f.security_id and holder.source_code = 'sec'
  join market.security s on s.security_id = f.security_id
"""
_CIK = "holder.filer_id::bigint"

_ACCOUNTS_FILING = """
       s.security_type_code = 'equity'
   and f.is_xbrl
   and f.report_type in (select form_code from market.filing_form
                          where source_code = 'sec' and carries_segments)
"""
_UNREAD = segments.unread_sql(REGULATOR)

#: A filing counts as RECENT for this many days after its filing date: what the due sensor still
#: asks for while a history too large for one tick is due (a parser bump, a re-queue), so a new
#: 10-K is read within a wave instead of waiting for the backfill.
RECENT_DAYS = 14

#: Every filer with a filing to read, how many, and how many of them were filed recently: what the
#: due sensor asks.
DUE_BY_FILER = f"""
select {_CIK}, count(distinct f.accession_number),
       count(distinct f.accession_number)
         filter (where f.filing_date >= current_date - {RECENT_DAYS})
{_HOLDERS}
 where {_ACCOUNTS_FILING}
   and {_UNREAD}
 group by {_CIK}
"""

#: The filings of some filers that are due, or that are named: each with the securities whose row
#: is unread, and every security holding it.
FILINGS = f"""
select {_CIK}, f.accession_number, min(f.filing_date),
       array_agg(f.security_id::text order by f.security_id) filter (where {_UNREAD}),
       array_agg(f.security_id::text order by f.security_id)
{_HOLDERS}
 where {_ACCOUNTS_FILING}
   and holder.filer_id = any(%s::bigint[]::text[])
 group by {_CIK}, f.accession_number
having bool_or({_UNREAD}) or f.accession_number = any(%s)
"""

#: What is still unread, in two kinds: filings NEVER read that we have held for at least N days, and
#: filings read by an older parser version (any age). The clock is `as_of`, when the filer lane
#: wrote the row, and never `filing_date`: Friday's filings are written on Monday, already three
#: days old by their own date, and a check on that date would fail every Monday for an hour.
UNREAD = f"""
select count(distinct f.accession_number) filter (where {{never}}),
       count(distinct holder.filer_id) filter (where {{never}}),
       min(f.filing_date) filter (where {{never}}),
       count(distinct f.accession_number) filter (where f.segments_parsed_at is not null)
{_HOLDERS}
 where {_ACCOUNTS_FILING}
   and {_UNREAD}
""".format(
    never="f.segments_parsed_at is null and f.as_of <= now() - make_interval(days => %(days)s)"
)


@dataclass(frozen=True)
class Filing:
    """One accounts filing of a filer, and the securities to write it for."""

    cik: int
    accession: str
    filing_date: date
    #: The securities whose row is unread; for a filing named but not due, every one holding it.
    security_ids: tuple[str, ...]
    due: bool


@dataclass(frozen=True)
class Due:
    """A filer's filings to read, and how many of them were filed in the last `RECENT_DAYS`."""

    filings: int
    recent: int


def due_by_filer(conn: Any) -> dict[int, Due]:
    """CIK -> its filings to read."""
    with conn.cursor() as cur:
        cur.execute(DUE_BY_FILER)
        return {int(cik): Due(int(n), int(r or 0)) for cik, n, r in cur.fetchall()}


#: Each filer's SEC industry, from its securities (one CIK, one SIC). A segment total concept can be
#: scoped to an industry (`segment_total_concept.sic_from`): Santander's segment `GrossProfit` is a
#: bank's total income and any other company's gross profit.
SIC_BY_CIK = """
select cik::bigint, max(sic)
  from market.security
 where cik = any(%s::int[]) and sic ~ '^[0-9]{1,4}$'
 group by cik
"""


def sic_by_cik(conn: Any, ciks: Sequence[int]) -> dict[int, int]:
    """`SIC_BY_CIK`: a filer with no numeric SIC is absent, and reads no industry-scoped concept."""
    if not ciks:
        return {}
    with conn.cursor() as cur:
        cur.execute(SIC_BY_CIK, (list(ciks),))
        return {int(cik): int(sic) for cik, sic in cur.fetchall()}


#: SEC industries that lend and take deposits: commercial banks, savings institutions, credit.
BANK_SIC = range(6000, 6200)
_NET_INTEREST = "InterestIncomeExpenseNet"
_NONINTEREST = "NoninterestIncome"


def with_bank_total_income(
    text: str,
    vocabulary: segments.Vocabulary,
    sic: int | None,
    facts: Sequence[segments.SegmentFact],
) -> tuple[list[segments.SegmentFact], bool]:
    """`facts`, or the filing re-read with each segment's total income added, and whether it was.

    A US BANK'S TOTAL REVENUE IS ITS NET INTEREST INCOME PLUS ITS NONINTEREST INCOME, and its
    segment note tags the two and not their sum. Truist's three segments come to 20,319 m, exactly
    its 14,423 m and 5,896 m. Measured 2026-12-24 over the 127 financials above $2 bn with no split:
    14 banks worth about $180 bn state both halves by segment.

    THE RULES ARE THE KOREAN BANKS' (`dart.with_bank_total_income`, the user's decision of
    2026-12-22): only for a filing that places no split of its own, summed within one context (one
    column of one segment, the company's own total included), marked computed, and kept only where
    the split adds up. First Citizens leaves 568 m of 9,541 m out of its segments and stays without.
    """
    if sic not in BANK_SIC or segments.places_a_split(facts):
        return list(facts), False
    halves: dict[tuple[str, str | None], dict[str, float]] = {}
    for concept, ref, unit, value in segments.numeric_facts(text):
        if concept in (_NET_INTEREST, _NONINTEREST):
            halves.setdefault((ref, unit), {}).setdefault(concept, value)
    built = [
        segments.RawFact(
            segments.REBUILT_CONCEPT,
            segments.TOTAL_INCOME,
            ref,
            unit,
            interest + other,
        )
        for (ref, unit), found in halves.items()
        if (interest := found.get(_NET_INTEREST)) is not None
        and (other := found.get(_NONINTEREST)) is not None
    ]
    if not built:
        return list(facts), False
    widened = segments.rebuilt_that_adds_up(
        segments.segment_facts(text, vocabulary, sic, extra_facts=built)
    )
    if not segments.places_a_split(widened):
        return list(facts), False
    return segments.beside(facts, widened), True


def filings(conn: Any, ciks: Sequence[int], named: Sequence[str] = ()) -> dict[int, list[Filing]]:
    """Per filer, its due filings and any `named` accession, OLDEST FIRST.

    Oldest first because the row's key leaves the accession out: when two filings of one run state
    the same period, the last one written owns it, and that must be the newer filing.
    """
    if not ciks:
        return {}
    with conn.cursor() as cur:
        cur.execute(FILINGS, (list(ciks), list(named)))
        found = [
            Filing(
                cik=int(cik),
                accession=str(accession),
                filing_date=filed,
                security_ids=tuple(unread or holding),
                due=bool(unread),
            )
            for cik, accession, filed, unread, holding in cur.fetchall()
        ]
    out: dict[int, list[Filing]] = {}
    for filing in sorted(found, key=lambda f: (f.filing_date, f.accession)):
        out.setdefault(filing.cik, []).append(filing)
    return out


@dataclass(frozen=True)
class Unread:
    """What `UNREAD` counts."""

    #: Filings never read, held for at least the days asked: a wave that keeps failing on them.
    never_read: int
    filers: int
    oldest_filed: date | None
    #: Filings read by an older parser version: a re-read that has not drained.
    behind_the_parser: int


def unread(conn: Any, days: int) -> Unread:
    with conn.cursor() as cur:
        cur.execute(UNREAD, {"days": days})
        row = cur.fetchone()
    if row is None:
        return Unread(0, 0, None, 0)
    return Unread(int(row[0]), int(row[1]), row[2], int(row[3]))


# ── Raw ────────────────────────────────────────────────────────────────────────────────────────

#: What stage 1 adds to a document's row, and why each may be added (raw-layer rule):
#:   `accession`    the filing the document answers for: the key to our model;
#:   `document`     which of the fetch's requests this is (`index_json`, `index_html`, `instance`,
#:                  or `instance_listed_cik`: the 404 under the CIK we hold, when the instance was
#:                  then found under the filer the HTML index names);
#:   `http_status`  200 or 404, which the body does not say;
#:   `outcome`      how the fetch ENDED (`answered`, `absent`, `too_large`), on every row of it. A
#:                  refusal by size leaves no instance body to tell it from an absence. A server
#:                  error's row is `server_error`, which no finished fetch ever is.
#:
#: A SERVER ERROR IS KEPT PER DAY: its `document` is `server_error@<yyyy-mm-dd>` (UTC), so the merge
#: keeps one row per day and the days a filing failed can be counted (`server_error_days`).
CONTEXT_COLUMNS = ("accession", "document", "http_status", "outcome")

#: The key a filer's file is merged on: a re-fetch replaces the same document of the same filing.
MERGE_ON = ("accession", "document")

#: How a finished fetch can end. A refusal or a transport failure files nothing.
OUTCOMES: frozenset[str] = frozenset(get_args(InstanceOutcome))


def raw_rows(fetch: InstanceFetch, *, accession: str, run_id: str) -> list[dict[str, Any]]:
    """Every document one fetch was answered with, whole, each with the fetch's outcome."""
    return [
        {
            **answer.document.as_row(run_id),
            "accession": accession,
            "document": kind,
            "http_status": answer.status,
            "outcome": fetch.outcome,
        }
        for kind, answer in fetch.answers
    ]


#: The document kind of a 5xx SEC answered for one of a filing's documents, before its day.
SERVER_ERROR = "server_error"

#: A FILING IS UNREACHABLE AFTER A SERVER ERROR ON THIS MANY SEPARATE DAYS (UTC), and is then
#: stamped read with no rows: CNINFO's rule (2026-12-04), taken for SEC by the user on 2026-12-06.
#: Measured that evening, the first three runs after SEC's parser went to 21 each stopped at their
#: first 504; two of the three documents answered when asked again, while Flowserve's `index.json`
#: for 0000030625-20-000100 drew SEC's own 504 every time. Separate days, not attempts, so one bad
#: hour cannot mark a filing.
DEAD_AFTER_DAYS = 3


def error_row(document: Document, status: int, *, accession: str, run_id: str) -> dict[str, Any]:
    """The 5xx one of a filing's documents answered, whole, filed under that UTC day."""
    day = document.fetched_at.astimezone(UTC).date().isoformat()
    return {
        **document.as_row(run_id),
        "accession": accession,
        "document": f"{SERVER_ERROR}@{day}",
        "http_status": status,
        "outcome": SERVER_ERROR,
    }


def _error_rows(rows: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    return [r for r in rows if str(r.get("document") or "").startswith(f"{SERVER_ERROR}@")]


def server_error_days(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    """One filing's stored rows -> the UTC days SEC answered a server error for it, oldest first."""
    return sorted({str(r["document"]).split("@", 1)[1] for r in _error_rows(rows)})


def last_server_error(rows: Sequence[Mapping[str, Any]]) -> str | None:
    """When the newest server error for one filing was fetched."""
    at = [str(r["fetched_at"]) for r in _error_rows(rows) if r.get("fetched_at") is not None]
    return max(at) if at else None


def is_dead(rows: Sequence[Mapping[str, Any]]) -> bool:
    """A filing SEC answered with a server error on `DEAD_AFTER_DAYS` separate days."""
    return len(server_error_days(rows)) >= DEAD_AFTER_DAYS


@dataclass(frozen=True)
class Finished:
    """How the newest finished fetch of one filing ended, and which run made it."""

    outcome: InstanceOutcome
    fetched_at: str
    run_id: str


def finished(rows: Sequence[Mapping[str, Any]]) -> Finished | None:
    """One filing's stored rows -> its newest finished fetch, or None when raw holds none.

    Reads no body, so it can be asked of every filing a filer's file holds.

    THE NEWEST ROW DECIDES. A re-fetch replaces the same document of the same filing and cannot
    remove a row its own path did not produce: a filing first found through the HTML index and
    later through `index.json` keeps the old HTML row, and one that answered once and is absent
    now keeps the old instance.
    """
    done = [r for r in rows if r.get("outcome") in OUTCOMES and r.get("fetched_at") is not None]
    if not done:
        return None
    newest = max(done, key=lambda r: str(r["fetched_at"]))
    outcome: InstanceOutcome = newest["outcome"]
    return Finished(outcome, str(newest["fetched_at"]), str(newest.get("run_id") or ""))


def instance_body(rows: Sequence[Mapping[str, Any]], fetch: Finished) -> bytes | None:
    """The instance the given fetch wrote, or None: never an older fetch's, which the newest one
    may have found gone."""
    if fetch.outcome != "answered":
        return None
    for row in rows:
        if (
            row.get("document") == "instance"
            and str(row.get("run_id") or "") == fetch.run_id
            and row.get("body") is not None
        ):
            return bytes(row["body"])
    return None


def held_accessions(rows: Sequence[Mapping[str, Any]]) -> set[str]:
    """The filings a filer's file holds a finished fetch for. Reads no body, so stage 1 can ask it
    of every filer it visits."""
    return {
        str(r["accession"])
        for r in rows
        if r.get("accession") is not None and r.get("outcome") in OUTCOMES
    }
