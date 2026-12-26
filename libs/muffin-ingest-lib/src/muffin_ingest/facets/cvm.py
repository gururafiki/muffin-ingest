"""Brazil's segment lane: CVM's yearly files, its filers, and which reports are due.

Phase 6c step 11 (umbrella docs/specs/2026-12-25-brazil-segments.md). The reader is
`facets.br_note`; the requests are `providers.cvm`.

A FILER IS A SIX-DIGIT CVM CODE (`005410`). The register names each company's stock tickers, which
is how our `.SA` lines find it. THE INDEX IS THE WHOLE MARKET'S, one file a reference year, so
discovery is partitioned by year and only the reports are fetched per company.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any, Literal

from muffin_ingest.facets import hkex, segments
from muffin_ingest.facets.hkex import Due, Filer, Unread
from muffin_ingest.providers import cvm

REGULATOR = "cvm"
#: `market.data_source` code of every row this lane writes (filings and segments).
SOURCE = "cvm"
#: `filing_form` code of the annual statements (Demonstrações Financeiras Padronizadas).
FORM = "DFP"
#: The first reference year the open data holds.
FIRST_YEAR = 2010
#: How many yearly registers name our filers: a company absent from this year's (it files the form
#: in May) or listed under an old ticker is still in an earlier one.
REGISTERS = 3
MEMBER_PREFIX = "cvm:"

# ── CVM's yearly files ─────────────────────────────────────────────────────────────────────────


def _table(body: bytes, name: str) -> Iterator[dict[str, str]]:
    """A CSV of a yearly ZIP: Latin-1, semicolons."""
    with zipfile.ZipFile(io.BytesIO(body)) as archive:
        text = archive.read(name).decode("latin-1")
    yield from csv.DictReader(io.StringIO(text), delimiter=";")


def _code(text: str) -> str:
    return text.strip().zfill(6)


@dataclass(frozen=True)
class Report:
    """One filed report, one row of the index."""

    document: str
    code: str
    ending: date
    version: int
    filed: date


def parse_index(body: bytes, year: int) -> list[Report]:
    """A DFP index -> the newest version of each company's report for each year end."""
    newest: dict[tuple[str, date], Report] = {}
    for row in _table(body, f"dfp_cia_aberta_{year}.csv"):
        if row["CATEG_DOC"].strip() != FORM:
            continue
        report = Report(
            document=row["ID_DOC"].strip(),
            code=_code(row["CD_CVM"]),
            ending=date.fromisoformat(row["DT_REFER"]),
            version=int(row["VERSAO"]),
            filed=date.fromisoformat(row["DT_RECEB"]),
        )
        held = newest.get((report.code, report.ending))
        if held is None or report.version > held.version:
            newest[(report.code, report.ending)] = report
    return sorted(newest.values(), key=lambda r: (r.code, r.ending))


#: A ticker of the Brazilian exchange: four characters for the company, a number for the class. Some
#: companies type their CVM code, zeros or `ADR` in its place.
_TICKER = re.compile(r"\b[A-Z][A-Z0-9]{3}\d{1,2}\b")


def parse_register(body: bytes, year: int) -> dict[str, str]:
    """A register -> each stock ticker's CVM code."""
    codes = {
        row["CNPJ_Companhia"]: _code(row["Codigo_CVM"])
        for row in _table(body, f"fca_cia_aberta_geral_{year}.csv")
    }
    out: dict[str, str] = {}
    for row in _table(body, f"fca_cia_aberta_valor_mobiliario_{year}.csv"):
        code = codes.get(row["CNPJ_Companhia"])
        for ticker in _TICKER.findall((row["Codigo_Negociacao"] or "").upper()):
            if code is not None:
                out[ticker] = code
    return out


def filer_codes(
    tickers: Iterable[str], registers: Sequence[Mapping[str, str]], named: Mapping[str, str]
) -> dict[str, str]:
    """Each ticker's CVM code: the row naming it (`named`, a company whose register states none),
    the newest register that holds it, or another class of the same company (`AXIA6` beside `AXIA7`)
    where
    every register gives those four characters one code. `registers` is newest first."""
    roots: dict[str, set[str]] = defaultdict(set)
    for register in registers:
        for ticker, code in register.items():
            roots[ticker[:4]].add(code)
    out: dict[str, str] = {}
    for ticker in tickers:
        held = [r[ticker] for r in registers if ticker in r]
        alike = roots.get(ticker[:4], set())
        if ticker in named:
            out[ticker] = named[ticker]
        elif held:
            out[ticker] = held[0]
        elif len(alike) == 1:
            out[ticker] = next(iter(alike))
    return out


# ── Queries ────────────────────────────────────────────────────────────────────────────────────

#: Our Brazilian lines and their tickers, and whether another regulator already gives each a split
#: (the SEC an ADR's 20-F): one regulator per company (Phase 6c decision 2).
SECURITIES = r"""
select s.security_id::text, min(split_part(p.symbol, '.', 1)),
       exists (select 1 from market.security_segment g
                where g.security_id = s.security_id and g.source_code <> 'cvm'
                  and g.metric_code = 'revenue' and g.partition_id > 0 and g.parent_member is null
                  and g.period_type = 'annual'
                  and g.period_ending >= current_date - interval '36 months')
  from market.security s
  join market.security_provider_symbol p
    on p.security_id = s.security_id and p.symbol ~ '^[A-Z][A-Z0-9]{3}[0-9]{1,2}\.SA$'
 where s.security_type_code = 'equity'
 group by s.security_id
"""

#: The tickers whose company the register does not name (`market.filer_ticker`).
NAMED = "select ticker, filer_id from market.filer_ticker where regulator = 'cvm'"

FILERS = """
select sf.filer_id, array_agg(distinct sf.security_id::text)
  from market.security_filer sf
 where sf.source_code = 'cvm' and (%s::text[] is null or sf.filer_id = any(%s))
 group by sf.filer_id
"""

_UNREAD = segments.unread_sql(REGULATOR)

#: A filer's reports that are due, or named: each with the securities whose row is unread.
FILINGS = f"""
select f.accession_number, min(f.report_date), min(f.filing_date),
       array_agg(f.security_id::text order by f.security_id) filter (where {_UNREAD}),
       array_agg(f.security_id::text order by f.security_id)
  from market.security_filing f
 where f.source_code = 'cvm' and f.report_type = '{FORM}'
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
  join market.security_filer sf on sf.security_id = f.security_id and sf.source_code = 'cvm'
 where f.source_code = 'cvm' and f.report_type = '{FORM}' and {_UNREAD}
 group by sf.filer_id
"""

#: Reports never read that we have held for N days, and those behind the parser.
UNREAD = f"""
select count(distinct f.accession_number) filter (where {{never}}),
       count(distinct f.security_id) filter (where {{never}}),
       count(distinct f.accession_number) filter (where f.segments_parsed_at is not null)
  from market.security_filing f
 where f.source_code = 'cvm' and f.report_type = '{FORM}' and {_UNREAD}
""".format(
    never="f.segments_parsed_at is null and f.as_of <= now() - make_interval(days => %(days)s)"
)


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
    ending: date
    filing_date: date | None
    security_ids: tuple[str, ...]


def filings(conn: Any, security_ids: Sequence[str], named: Sequence[str] = ()) -> list[Filing]:
    """A filer's due reports and any named ones, OLDEST YEAR FIRST: a report restates the year
    before
    it, and the newer one must be written last."""
    if not security_ids:
        return []
    with conn.cursor() as cur:
        cur.execute(FILINGS, (list(security_ids), list(named)))
        found = [
            Filing(str(acc), ending, filed, tuple(unread or holding))
            for acc, ending, filed, unread, holding in cur.fetchall()
        ]
    return sorted(found, key=lambda f: (f.ending, f.filing_date or date.min, f.accession))


def due_by_filer(conn: Any) -> dict[str, Due]:
    with conn.cursor() as cur:
        cur.execute(DUE_BY_FILER)
        return {str(c): Due(int(n), bool(r)) for c, n, r in cur.fetchall()}


def unread(conn: Any, days: int) -> Unread:
    with conn.cursor() as cur:
        cur.execute(UNREAD, {"days": days})
        row = cur.fetchone()
    return Unread(0, 0, 0) if row is None else Unread(int(row[0]), int(row[1]), int(row[2]))


def filing_rows(reports: Sequence[Report], found: Mapping[str, Filer]) -> list[dict[str, Any]]:
    """`security_filing` rows for our filers' reports.

    Only these columns are written, so the read marks stand: an index read again must never make a
    report look unread."""
    return [
        {
            "security_id": sid,
            "accession_number": report.document,
            "report_type": FORM,
            "report_date": report.ending.isoformat(),
            "filing_date": report.filed.isoformat(),
            "report_url": cvm.report_url(report.document),
            "source_code": SOURCE,
            # LOAD-BEARING: the SEC queue selects `is_xbrl` filings to parse.
            "is_xbrl": False,
        }
        for report in reports
        if report.code in found
        for sid in found[report.code].security_ids
    ]


# ── Raw ────────────────────────────────────────────────────────────────────────────────────────

#: What stage 1 adds to a document's row, and why each may be added (raw-layer rule):
#:   `accession`    the document's number, or the file's year: the key to our model;
#:   `http_status`  200 or 404;
#:   `outcome`      how a fetch ENDED (`answered`, `absent`, `too_large`).
CONTEXT_COLUMNS = ("accession", "http_status", "outcome")
MERGE_ON = ("accession",)

ReportOutcome = Literal["answered", "absent", "too_large"]


def row_of(answer: cvm.Answer, *, accession: str, run_id: str) -> dict[str, Any]:
    outcome: ReportOutcome = (
        "too_large" if answer.too_large else "absent" if answer.status != 200 else "answered"
    )
    return {
        **answer.document.as_row(run_id),
        "accession": accession,
        "http_status": answer.status,
        "outcome": outcome,
    }


def unavailable_row(answer: cvm.Answer, *, accession: str, run_id: str) -> dict[str, Any]:
    """A report CVM answered only with its error page, asked several times, while it served another
    in
    the same run: an absence, with the page kept as the evidence."""
    return {**row_of(answer, accession=accession, run_id=run_id), "outcome": "absent"}


held_reports = hkex.held_reports
Held = hkex.Held


def note_vocabulary(conn: Any) -> hkex.Vocabulary | None:
    """The reader's vocabulary, or None while muffin-deployment has seeded none: the lane then reads
    nothing, so the image can roll before the deploy."""
    with conn.cursor() as cur:
        cur.execute(hkex.NOTE_RULES, (REGULATOR,))
        rules = [(str(a), str(b), str(c)) for a, b, c in cur.fetchall()]
        cur.execute(hkex.AXES, (REGULATOR,))
        axes = [(str(k), str(a)) for k, a in cur.fetchall()]
    return hkex.build_vocabulary(rules, axes)
