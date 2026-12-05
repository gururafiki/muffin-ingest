"""A successor issuer's earlier CIK: who the predecessor is, and whether its figures say so.

WHY. A company that re-registers files under a new CIK from then on, and its history stays under
the old one. Measured 2026-12-05: 250 of the SEC grid's filers had filed a successor-issuer form
(8-K12B or 8-K12G3), 130 of them with no annual report under their own CIK before it, 90 since XBRL
began. ExxonMobil's new holding company (2115436) had filed one 10-Q, so the lane held no SEC
statement for Exxon at all, while the old CIK (34088) holds 2006 to 2026-Q1.

WHERE THE PREDECESSOR IS NAMED. Not in the 8-K12B's filing index: all 91 measured were filed by the
successor alone. Not by CIK in its text either: 82 of 91 name it by a defined term ("successor
issuer to Old Disney"). THE PREDECESSOR'S OWN DEREGISTRATION NAMES IT BY CIK. A Form 15 or 25 filed
within a month of the 8-K12B, listed by SEC's full-text search by form and date: Google Inc.
(1288776) filed on the day of Alphabet's 8-K12B, Exxon Mobil Corp (34088) the day after. A window
holds 130 to 260 hits, so a hit is a CANDIDATE only when its name, suffixes dropped, appears in the
8-K12B's own text, or one of its tickers is the successor's: 66 of 91 successors had one.

VERIFIED BY FIGURES (the user's decision, 2026-12-05). Of the values both CIKs' company facts state
for periods ending BEFORE the succession, at least 20 shared and at least 30% equal. Counting later
periods too mistook predecessors that kept filing as subsidiaries (APA and Apache 0.60, Dow 0.39;
before the succession 0.99 and 0.88). Wrong candidates measured 0.00 to 0.07 (an acquiree, another
party to a merger, an exchange, a bank); genuine ones 0.32 to 1.00, mostly above 0.81. Where two
verify (Broadcom: Broadcom Ltd and its co-registrant; DigitalBridge: Colony and NorthStar), the one
with more equal values is adopted.

NO NETWORK. Stage 1 fetches the search, the 8-K12B and each candidate's company facts; this module
reads what it stored.
"""

from __future__ import annotations

import html
import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, Literal

from muffin_ingest.providers.documents import Document

#: `market.data_source`: the full-text search is what names a predecessor.
SOURCE = "sec-fts"

#: SEC's successor-issuer forms. Amendments are not a succession of their own.
SUCCESSION_FORMS = ("8-K12B", "8-K12G3")

#: The forms a predecessor deregisters with: a Form 15 ends its reporting, a Form 25 its listing.
DEREGISTRATION_FORMS = ("15-12B", "15-12G", "15-15D", "25-NSE", "25")

#: The search window around the 8-K12B. Measured: Google filed the same day, Exxon the next.
WINDOW_BEFORE = timedelta(days=5)
WINDOW_AFTER = timedelta(days=35)

#: SEC's search answers 100 hits a page; a window held 130 to 260, so this bounds a runaway.
PAGE_SIZE = 100
MAX_HITS = 1000

#: Company facts fetched per successor, in the search's relevance order. The most any of the 91 had
#: was 4.
MAX_CANDIDATES = 6

#: Verified: at least this many shared values ending before the succession...
MIN_SHARED = 20
#: ...and at least this share of them equal (the user's decision, 2026-12-05).
MIN_AGREEING = 0.3

#: A successor with no adopted predecessor is checked again after this long: it states more
#: comparatives with each filing, and a candidate that shared too few values may verify later.
RECHECK_DAYS = 90

Kind = Literal["deregistrations", "filing_index", "filing_document", "companyfacts"]

#: What stage 1 adds to a stored body: which document it is and how SEC answered.
CONTEXT_COLUMNS = frozenset({"document", "http_status"})

#: Every SEC filer that filed a successor-issuer form before any annual report of its own, with
#: the first such filing. An annual report is the filer's own when the filing's link names its CIK:
#: once a predecessor's history is read in, its 10-Ks sit on the same securities.
SUCCESSORS_SQL = r"""
with own as (
  select s.cik::bigint as cik, f.accession_number, f.report_type, f.filing_date
    from market.security s
    join market.security_filing f on f.security_id = s.security_id
   where s.cik is not null
     and s.cik::bigint = any(%(ciks)s::bigint[])
     and f.disclosure_source_code = 'sec'
     and substring(f.report_url from '/edgar/data/0*([0-9]+)/')::bigint = s.cik::bigint
), succession as (
  select distinct on (cik) cik, accession_number, report_type, filing_date
    from own
   where report_type = any(%(forms)s::text[])
   order by cik, filing_date, accession_number
), annual as (
  select own.cik, min(own.filing_date) as filed
    from own
    join market.filing_form ff
      on ff.form_code = own.report_type and ff.source_code = 'sec' and ff.is_annual
   group by own.cik
)
select succession.cik, succession.accession_number, succession.report_type,
       succession.filing_date
  from succession
  left join annual using (cik)
 where annual.filed is null or annual.filed > succession.filing_date
"""

#: Each adopted predecessor reachable from a head (a successor nobody adopted), with the date its
#: history ends: a predecessor's own predecessor stops at the EARLIER succession (Broadcom Inc <-
#: Broadcom Ltd <- Avago).
CHAINS_SQL = """
with recursive chain(head, predecessor, cutoff, depth) as (
  select p.successor_cik, p.predecessor_cik, p.succession_date, 1
    from market.sec_predecessor p
   where p.adopted
     and not exists (select 1 from market.sec_predecessor q
                      where q.adopted and q.predecessor_cik = p.successor_cik)
  union all
  select c.head, p.predecessor_cik, least(c.cutoff, p.succession_date), c.depth + 1
    from chain c
    join market.sec_predecessor p on p.successor_cik = c.predecessor and p.adopted
   where c.depth < 5
)
select head, predecessor, cutoff, depth from chain order by head, depth
"""


@dataclass(frozen=True)
class Succession:
    """A filer's first successor-issuer filing, made before any annual report of its own."""

    cik: int
    accession: str
    form: str
    filed: date

    @property
    def window(self) -> tuple[date, date]:
        return self.filed - WINDOW_BEFORE, self.filed + WINDOW_AFTER


@dataclass(frozen=True)
class Hit:
    """One filer a deregistration in the window names."""

    cik: int
    name: str
    tickers: tuple[str, ...]
    form: str
    filed: str


@dataclass(frozen=True)
class Verdict:
    """One candidate, measured against the successor."""

    predecessor_cik: int
    name: str
    shared: int
    agreeing: int

    @property
    def verified(self) -> bool:
        return self.shared >= MIN_SHARED and self.agreeing >= MIN_AGREEING * self.shared


@dataclass(frozen=True)
class Link:
    """An adopted predecessor of `head`, read for periods ending before `cutoff`."""

    head: int
    predecessor: int
    cutoff: date
    depth: int


class SearchUnreadable(ValueError):
    """A stored search answer that is not SEC's search JSON."""


def successions(conn: Any, ciks: Iterable[int]) -> dict[int, Succession]:
    """The successors among `ciks`, keyed by CIK."""
    with conn.cursor() as cur:
        cur.execute(SUCCESSORS_SQL, {"ciks": sorted(set(ciks)), "forms": list(SUCCESSION_FORMS)})
        return {
            int(cik): Succession(int(cik), str(acc), str(form), filed)
            for cik, acc, form, filed in cur.fetchall()
        }


def chains(conn: Any) -> list[Link]:
    """Every adopted predecessor, with the head whose history it extends."""
    with conn.cursor() as cur:
        cur.execute(CHAINS_SQL)
        return [Link(int(h), int(p), cutoff, int(d)) for h, p, cutoff, d in cur.fetchall()]


def raw_rows(
    document: Document, *, kind: Kind, http_status: int, run_id: str
) -> list[dict[str, Any]]:
    """The stored row: the body whole, which document it is, and how SEC answered."""
    return [{**document.as_row(run_id), "document": kind, "http_status": http_status}]


def _load(body: bytes) -> dict[str, Any]:
    try:
        payload = json.loads(body)
    except ValueError as exc:
        raise SearchUnreadable(f"not JSON: {exc}") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("hits"), dict):
        shape = sorted(payload) if isinstance(payload, dict) else type(payload).__name__
        raise SearchUnreadable(f"no `hits` object; shape is {shape}")
    return payload


def total(body: bytes) -> int:
    """How many hits the search holds in all, across its pages."""
    value = (_load(body)["hits"].get("total") or {}).get("value")
    return int(value) if isinstance(value, int) else 0


_DISPLAY = re.compile(r"^(?P<name>.*?)\s*(?:\((?P<tickers>[^)]*)\)\s*)?\(CIK \d+\)\s*$")


def hits(body: bytes) -> list[Hit]:
    """Each filer a page of the search names, in the search's order.

    A FORM 25 NAMES THE EXCHANGE TOO: its `ciks` are the issuer first and the exchange second
    (`['0000034088', '0000876661']`, Exxon and the NYSE), so only its first filer is the issuer.
    """
    out: list[Hit] = []
    for h in _load(body)["hits"].get("hits") or []:
        src = h.get("_source") or {}
        form = str(src.get("form") or "")
        pairs = list(zip(src.get("ciks") or [], src.get("display_names") or [], strict=False))
        if form.startswith("25"):
            pairs = pairs[:1]
        for cik, display in pairs:
            m = _DISPLAY.match(str(display))
            name = m.group("name") if m else str(display)
            tickers = m.group("tickers") if m and m.group("tickers") else ""
            out.append(
                Hit(
                    cik=int(cik),
                    name=name.strip(),
                    tickers=tuple(t.strip() for t in tickers.split(",") if t.strip()),
                    form=form,
                    filed=str(src.get("file_date") or ""),
                )
            )
    return out


_SUFFIX = re.compile(
    r"\b(inc|incorporated|corp|corporation|co|company|ltd|limited|plc|sa|nv|n v|ag|lp|llc"
    r"|holdings?|group|the|de|md|new)\b"
)


def normalise(text: str) -> str:
    """Lower case, letters and digits only, legal-form words dropped: `EXXON MOBIL CORP` and
    `Exxon Mobil Corporation` both read `exxon mobil`."""
    words = re.sub(r"[^a-z0-9 ]", " ", text.lower())
    return re.sub(r"\s+", " ", _SUFFIX.sub(" ", words)).strip()


def document_text(body: bytes) -> str:
    """An 8-K12B's words, normalised, tags dropped."""
    text = html.unescape(re.sub(r"<[^>]+>", " ", body.decode("utf-8", "replace")))
    return normalise(text)


_DOC_LINK = re.compile(r'href="(/Archives/edgar/data/[^"]+\.(?:htm|html|txt))"', re.I)


def main_document(index_html: bytes) -> str | None:
    """The first document a filing's HTML index links, as a path under www.sec.gov."""
    for path in _DOC_LINK.findall(index_html.decode("utf-8", "replace")):
        if "index" not in path.rsplit("/", 1)[-1].lower():
            return str(path)
    return None


def candidates(
    found: Sequence[Hit], *, successor_cik: int, text: str, tickers: Iterable[str]
) -> dict[int, str]:
    """The hits worth a company facts request: named in the 8-K12B's text, or sharing a ticker.

    In the search's order, at most `MAX_CANDIDATES`. A name of one or two letters after
    normalising is not evidence (`Co.` would match everything).
    """
    held = {t.upper() for t in tickers}
    padded = f" {text} "
    out: dict[int, str] = {}
    for hit in found:
        if hit.cik == successor_cik or hit.cik in out:
            continue
        base = normalise(hit.name)
        named = len(base) > 2 and f" {base} " in padded
        if named or held.intersection(t.upper() for t in hit.tickers):
            out[hit.cik] = hit.name
        if len(out) >= MAX_CANDIDATES:
            break
    return out


FactKey = tuple[str, str, str, str | None, str]


def flat_facts(body: bytes) -> dict[FactKey, Any]:
    """Every fact a company facts document states outside `dei`, keyed (taxonomy, concept, unit,
    start, end). Where one key holds several values (a restatement), the last listed is kept."""
    payload = json.loads(body)
    out: dict[FactKey, Any] = {}
    for taxonomy, concepts in (payload.get("facts") or {}).items():
        if taxonomy == "dei" or not isinstance(concepts, dict):
            continue
        for concept, node in concepts.items():
            for unit, points in ((node or {}).get("units") or {}).items():
                for p in points:
                    if "end" in p and "val" in p:
                        out[(taxonomy, concept, unit, p.get("start"), p["end"])] = p["val"]
    return out


def agreement(
    successor: Mapping[FactKey, Any], candidate: Mapping[FactKey, Any], before: date
) -> tuple[int, int]:
    """(shared, equal) over the keys both state for periods ending before `before`."""
    cutoff = before.isoformat()
    shared = [k for k in successor.keys() & candidate.keys() if k[4] < cutoff]
    return len(shared), sum(1 for k in shared if successor[k] == candidate[k])


def adopt(verdicts: Sequence[Verdict]) -> int | None:
    """The verified candidate with the most equal values; then more shared; then the lower CIK."""
    verified = [v for v in verdicts if v.verified]
    if not verified:
        return None
    return min(verified, key=lambda v: (-v.agreeing, -v.shared, v.predecessor_cik)).predecessor_cik


def facts_cik(url: str) -> int | None:
    """The CIK a stored company facts URL asked about."""
    m = re.search(r"CIK(\d{10})\.json", url)
    return int(m.group(1)) if m else None
