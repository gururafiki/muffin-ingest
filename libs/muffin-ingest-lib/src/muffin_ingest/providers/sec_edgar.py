"""SEC EDGAR through edgartools: its identity, pacing and client, with its own cache switched off.

DECIDED 2026-10-24 (Phase 5 decisions 2 and 9). edgartools is the transport for EVERY SEC request
this library makes, and its parser reads submissions (`extract_company_filings_table`). Since
2026-11-11 that includes the two callers that predate the family and used plain httpx: the CIK map
(`company_tickers`) and N-PORT (`providers/sec_nport`). Before, they ran outside the limiter, and
the CIK map was read from a cache entry up to 30 days old. Company facts
are read by our own reader, because its concept map carries no `ifrs-full` concept and its facts
parser turns every exception into `None`, an empty answer. Form 4 is read by our own reader too
(amended 2026-10-27): `Form4.parse_xml` fetches each reporting owner from SEC while it parses.

THIS IS THE ONLY MODULE THAT IMPORTS `edgar`, AND IT DOES SO LAZILY, for two reasons:

  * IMPORTING IT WRITES AND DECIDES. `edgar.httpclient` builds `HTTP_MGR` at import with a file
    cache that keeps `/Archives/edgar/data` for ever, creates `<EDGAR_LOCAL_DATA_DIR>/_tcache`, and
    computes its cache rules from `EDGAR_BASE_URL` read at that moment. So every variable it reads
    is set first, and the manager is then replaced by an uncached one. A cache here would be a
    second, invisible store beside raw, serving last week's company facts to a refresh a filing
    triggered.
  * The Dagster definitions load without edgartools installed (the CI `definitions` job installs
    neither extra), so nothing reachable from `definitions.py` may import it at module level.

Every request names its provider (`sec` for www.sec.gov, `sec-data` for data.sec.gov, `sec-fts` for
the full-text search on efts.sec.gov) and goes through http-cache's matching location PAST the
cache: `X-Muffin-Cache-Bypass` skips a stored
entry and `X-Muffin-Cache-No-Store` keeps this answer out of it. Raw is the store, and http-cache
keeps a `sec-data` 200 for 7 days, which is exactly the staleness a filing-triggered refresh exists
to avoid.

THREE OUTCOMES, NEVER TWO. A 200 is an answer and a 404 is SEC saying it holds nothing at that URL;
both return, with the status beside the document, and the caller decides what a 404 means. A 403,
429 or 5xx is SEC refusing us, raised as `SecRefused`. A request that never got a status is
`SecTransport`. A refusal and a transport failure are never an absence.
"""

from __future__ import annotations

import os
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from types import ModuleType
from typing import Any, Literal, cast
from urllib.parse import quote

from muffin_ingest import metrics, settings
from muffin_ingest.providers.documents import Document

#: SEC's three hosts, which are http-cache's `sec`, `sec-data` and `sec-fts` locations.
WWW_ORIGIN = "https://www.sec.gov"
DATA_ORIGIN = "https://data.sec.gov"
FTS_ORIGIN = "https://efts.sec.gov"

#: A filer whose company facts and submissions answer every day: Apple. An absence is filed only
#: when this answered in the same run, past the cache, so a run SEC was refusing or a cache serving
#: a stale error cannot record a filer as having nothing.
CONTROL_CIK = 320193

#: Sent on every request (see the module docstring).
PAST_THE_CACHE = {"X-Muffin-Cache-Bypass": "1", "X-Muffin-Cache-No-Store": "1"}

Provider = Literal["sec", "sec-data", "sec-fts"]


class SecRefused(RuntimeError):
    """SEC answered with a status that refuses us (403, 429, 5xx). Never an absence.

    `document` is what SEC sent, whole, so a caller that records a server error keeps the answer as
    raw does any other: a 5xx on one filing's document is kept and the run goes on (the user's rule
    for CNINFO on 2026-12-04, taken for SEC on 2026-12-06).
    """

    def __init__(self, status: int, url: str, document: Document | None = None) -> None:
        super().__init__(f"SEC refused {url}: HTTP {status}")
        self.status = status
        self.document = document

    @property
    def server_error(self) -> bool:
        return 500 <= self.status < 600


class SecTransport(RuntimeError):
    """The request never got a status. Never an absence."""


class SecNotFound(RuntimeError):
    """SEC answered 404 for a document the caller cannot do without (`document`).

    Its own class because it is neither of the others: SEC did answer, and the caller has decided
    that this answer is an error and not an absence to record.
    """

    def __init__(self, url: str) -> None:
        super().__init__(f"SEC holds nothing at {url}: HTTP 404")


@dataclass(frozen=True)
class SecAnswer:
    """What SEC served, unchanged, and the status it served it with: 200 or 404.

    `too_large` is a 200 whose body was NOT read because it is over the `max_bytes` asked for: the
    document's body is then empty. "This filing has no instance" and "we declined to read 128 MB"
    are different facts, so the refusal travels as its own flag rather than as an absence.
    """

    document: Document
    status: int
    too_large: bool = False


_lock = threading.Lock()
_edgar: ModuleType | None = None


def edgar() -> ModuleType:
    """The `edgar` module, configured for this process before its first import.

    Call this instead of `import edgar` anywhere in the codebase.
    """
    global _edgar
    if _edgar is not None:
        return _edgar
    with _lock:
        if _edgar is None:
            _edgar = _configure()
    return _edgar


def _configure() -> ModuleType:
    agent = settings.user_agent()
    rate = settings.sec_requests_per_second()
    os.environ["EDGAR_BASE_URL"] = settings.provider_base("sec", WWW_ORIGIN)
    os.environ["EDGAR_DATA_URL"] = settings.provider_base("sec-data", DATA_ORIGIN)
    os.environ["EDGAR_LOCAL_DATA_DIR"] = settings.edgar_scratch_dir()
    os.environ["EDGAR_RATE_LIMIT_PER_SEC"] = str(rate)
    # THE USER-AGENT. edgartools reads it through `get_identity()` whenever it builds a client, and
    # that prompts on stdin when it is unset, which hangs a run instead of failing it. Set here and
    # never through `set_identity`, which logs the identity at INFO; the agent is never printed.
    os.environ["EDGAR_IDENTITY"] = agent

    import edgar as module
    from edgar import httpclient

    # THE MANAGER BUILT AT IMPORT IS REPLACED, NOT RECONFIGURED: its client is built once, and after
    # that `http_client()` ignores every argument, so a flag passed later would be silently dropped.
    httpclient.HTTP_MGR = httpclient.get_http_mgr(cache_enabled=False, request_per_sec_limit=rate)
    if httpclient.HTTP_MGR.cache_mode != "Disabled":  # pragma: no cover - an edgartools change
        raise RuntimeError(f"edgartools' cache is {httpclient.HTTP_MGR.cache_mode!r}, not Disabled")
    # edgartools ships no type information, so mypy sees the module as `Any`.
    return cast(ModuleType, module)


def fetch(
    url: str, *, provider: Provider, timeout_s: float = 60.0, max_bytes: int | None = None
) -> SecAnswer:
    """One SEC request, past http-cache, paced by edgartools' limiter. 200 and 404 return.

    With `max_bytes`, a 200 over that size is not read (`SecAnswer.too_large`): refused on its
    `Content-Length` before the body, as the edge did, and also while reading, because with gzip
    that header is the COMPRESSED size and the body is what lands in memory.
    """
    import httpx

    httpclient = edgar().httpclient
    refused: SecRefused | None = None
    too_large = False
    with metrics.request(provider) as outcome:
        try:
            with httpclient.http_client() as client:
                if max_bytes is None:
                    response = client.get(url, headers=PAST_THE_CACHE, timeout=timeout_s)
                    body = response.content
                else:
                    with client.stream(
                        "GET", url, headers=PAST_THE_CACHE, timeout=timeout_s
                    ) as response:
                        body, too_large = _read_bounded(response, max_bytes)
        except httpx.HTTPError as exc:
            raise SecTransport(f"{url}: {type(exc).__name__}: {exc}") from exc
        if response.status_code == 404:
            outcome["outcome"] = "absent"
        elif response.status_code != 200:
            outcome["outcome"] = "throttled" if response.status_code == 429 else "refused"
            refused = SecRefused(
                response.status_code,
                url,
                Document(
                    url=url,
                    body=body,
                    content_type=response.headers.get("content-type", "application/octet-stream"),
                    fetched_at=datetime.now(UTC),
                ),
            )
        elif too_large:
            outcome["outcome"] = "too_large"
    # RAISED OUTSIDE THE METRICS BLOCK, which records any exception escaping it as `transport`.
    if refused is not None:
        raise refused
    return SecAnswer(
        document=Document(
            url=url,
            body=body,
            content_type=response.headers.get("content-type", "application/octet-stream"),
            fetched_at=datetime.now(UTC),
        ),
        status=response.status_code,
        too_large=too_large,
    )


def _read_bounded(response: Any, max_bytes: int) -> tuple[bytes, bool]:
    """A streamed body, or (b"", True) once it is known to be over `max_bytes`."""
    if response.status_code != 200:
        return bytes(response.read()), False
    declared = response.headers.get("content-length", "")
    if declared.isdigit() and int(declared) > max_bytes:
        return b"", True
    chunks: list[bytes] = []
    read = 0
    for chunk in response.iter_bytes():
        read += len(chunk)
        if read > max_bytes:
            return b"", True
        chunks.append(chunk)
    return b"".join(chunks), False


def document(url: str, *, provider: Provider, timeout_s: float = 60.0) -> Document:
    """One SEC document that has to exist: `fetch`, with a 404 raised as `SecNotFound`.

    For the registries and N-PORT, where a 404 names no absence worth recording: SEC's own ticker
    files, a search, and a filing the search has just named. The SEC family's lanes call `fetch`
    and decide what a 404 means, with a control filer beside it.
    """
    answer = fetch(url, provider=provider, timeout_s=timeout_s)
    if answer.status != 200:
        raise SecNotFound(url)
    return answer.document


def _www() -> str:
    return settings.provider_base("sec", WWW_ORIGIN)


def _fts() -> str:
    return settings.provider_base("sec-fts", FTS_ORIGIN)


def _data() -> str:
    return settings.provider_base("sec-data", DATA_ORIGIN)


def companyfacts_url(cik: int) -> str:
    return f"{_data()}/api/xbrl/companyfacts/CIK{cik:010d}.json"


def submissions_url(cik: int) -> str:
    return f"{_data()}/submissions/CIK{cik:010d}.json"


def submissions_page_url(name: str) -> str:
    """An older page of a filer's submissions, named by the main document's `filings.files`."""
    return f"{_data()}/submissions/{name}"


def company_tickers_url() -> str:
    """SEC's ticker -> CIK file for operating companies."""
    return f"{_www()}/files/company_tickers.json"


def fund_tickers_url() -> str:
    """SEC's ticker -> (CIK, series) file for fund share classes."""
    return f"{_www()}/files/company_tickers_mf.json"


def nport_search_url(series_id: str, *, start: str, end: str) -> str:
    """EDGAR full-text search for one series' NPORT-P filings between two ISO dates."""
    return (
        f"{_fts()}/LATEST/search-index"
        f"?q=%22{quote(series_id)}%22&forms=NPORT-P&startdt={start}&enddt={end}"
    )


def deregistration_search_url(forms: Sequence[str], start: date, end: date, offset: int = 0) -> str:
    """EDGAR full-text search for every filing of `forms` between two days, one page of 100 from
    `offset`. With no query text, the search lists filings by form and date alone."""
    page = f"&from={offset}" if offset else ""
    return (
        f"{_fts()}/LATEST/search-index?forms={quote(','.join(forms))}"
        f"&dateRange=custom&startdt={start.isoformat()}&enddt={end.isoformat()}{page}"
    )


def archive_url(path: str) -> str:
    """A path under www.sec.gov (`/Archives/edgar/data/...`), as a filing's HTML index links it."""
    return f"{_www()}{path}"


def nport_primary_doc_url(cik: str, accession: str) -> str:
    """One N-PORT filing's `primary_doc.xml`. `accession` is the 18-digit form without dashes,
    which is how `facets.nport.filing_refs` reads it from the search and how the path spells it."""
    return f"{_www()}/Archives/edgar/data/{int(cik)}/{accession}/primary_doc.xml"


def company_tickers(timeout_s: float = 30.0) -> Document:
    """SEC's ticker -> CIK file. ~776 KB, ~10,400 filers, keyless.

    Moved here from `documents` on 2026-11-11. There it was read through http-cache's `sec`
    location, which keeps a 200 for 30 days, so a filer SEC listed in the last month could be
    missing from the map; here it is asked past the cache like every other SEC request.
    """
    return document(company_tickers_url(), provider="sec", timeout_s=timeout_s)


def _quarter(day: date) -> int:
    return (day.month - 1) // 3 + 1


def full_index_url(day: date) -> str:
    """The quarterly full index of `day`'s quarter: every filing of the quarter so far, by form,
    rebuilt nightly. Read since SEC stopped publishing the daily form index on 2026-12-07."""
    return f"{_www()}/Archives/edgar/full-index/{day.year}/QTR{_quarter(day)}/form.idx"


def full_index_year_url(year: int) -> str:
    """The directory listing of a year's full indexes, as JSON: which quarters SEC has begun. A
    quarter not begun answers S3's 403, so this tells it from a refusal."""
    return f"{_www()}/Archives/edgar/full-index/{year}/index.json"


def full_index_quarter_url(year: int, quarter: int) -> str:
    """The directory listing of one quarter's full index, as JSON: which files SEC has put there.
    The folder comes before the file: `QTR1` of 2027 was there on 1 January, empty."""
    return f"{_www()}/Archives/edgar/full-index/{year}/QTR{quarter}/index.json"


def filing_text_url(cik: int, accession: str) -> str:
    """A filing's complete submission text file, which carries a Form 4's XML inline."""
    return f"{_www()}/Archives/edgar/data/{cik}/{accession.replace('-', '')}/{accession}.txt"


def filing_directory_url(cik: int, accession: str) -> str:
    """A filing's archive directory, which spells the accession without its dashes."""
    return f"{_www()}/Archives/edgar/data/{cik}/{accession.replace('-', '')}"


def filing_index_url(cik: int, accession: str) -> str:
    """The directory listing as JSON, with each file's size."""
    return f"{filing_directory_url(cik, accession)}/index.json"


def filing_index_html_url(cik: int, accession: str) -> str:
    """The filing's HTML index, which lists every document and no sizes."""
    return f"{filing_directory_url(cik, accession)}/{accession}-index.htm"


def filing_document_url(cik: int, accession: str, name: str) -> str:
    return f"{filing_directory_url(cik, accession)}/{name}"


InstanceDocument = Literal["index_json", "index_html", "instance", "instance_listed_cik"]
InstanceOutcome = Literal["answered", "absent", "too_large"]


@dataclass(frozen=True)
class InstanceFetch:
    """Every document SEC was asked for to read one filing's XBRL instance, in order, each named
    for what it is: `index_json`, `index_html`, `instance`, or `instance_listed_cik` (the instance
    asked under the CIK we hold, which answered 404 because the filing sits under another filer's;
    `instance` is then the copy found under that filer).

    `outcome` is `answered` (the instance is the last answer), `absent` (no index names one, or the
    document it names is a 404 under every filer) or `too_large` (over
    `segments.MAX_INSTANCE_BYTES`, by the size in `index.json` or the response's; the body is not
    read). A refusal or a transport failure raises, and is never one of these. `filed_under` is the
    CIK the instance answered under when that is not the one asked with.
    """

    answers: tuple[tuple[InstanceDocument, SecAnswer], ...]
    instance_name: str | None
    outcome: InstanceOutcome
    filed_under: int | None = None


def fetch_instance(
    cik: int, accession: str, *, index_timeout_s: float = 15.0, timeout_s: float = 25.0
) -> InstanceFetch:
    """A filing's XBRL instance, found as the edge found it (`segments.ts::findInstanceUrl`).

    `index.json` first, for its sizes: the size gate is applied before the body is fetched, which
    is what kept AEP's 127.72 MB 2015 10-K from killing the edge worker on every run. It is
    INCOMPLETE for some filings (Diageo's and Infosys's FY2025 20-Fs list 4 items, not the
    instance), so when it names no instance the HTML index is asked too; that carries no size, and
    the fetch itself is bounded instead.

    A 404 FOR THE INSTANCE IS NOT YET AN ABSENCE. EDGAR serves a filing's documents only under a
    filer's CIK, while answering both indexes under any CIK the path names, so a filing made before
    its company moved to a new CIK answers 404 at the address we built (2026-11-22: Supernus,
    Navient, Real Brokerage, 42 filings). The HTML index names the filer; the instance is asked
    again under each filer that is not `cik`, and only a 404 under every one of them is `absent`.
    One extra request per 404, and none on the ordinary path.
    """
    from muffin_ingest.facets import segments

    answers: list[tuple[InstanceDocument, SecAnswer]] = []
    listing = fetch(filing_index_url(cik, accession), provider="sec", timeout_s=index_timeout_s)
    answers.append(("index_json", listing))
    picked: tuple[str, float | None] | None = None
    html: SecAnswer | None = None
    if listing.status == 200:
        picked = segments.instance_from_index_json(segments.text_of(listing.document.body))
    if picked is None:
        html = fetch(
            filing_index_html_url(cik, accession), provider="sec", timeout_s=index_timeout_s
        )
        answers.append(("index_html", html))
        name = (
            segments.instance_from_index_html(segments.text_of(html.document.body))
            if html.status == 200
            else None
        )
        if name is None:
            return InstanceFetch(tuple(answers), None, "absent")
        picked = (name, None)
    name, size = picked
    if segments.instance_is_too_large(size):
        return InstanceFetch(tuple(answers), name, "too_large")

    def instance_under(filer: int) -> SecAnswer:
        return fetch(
            filing_document_url(filer, accession, name),
            provider="sec",
            timeout_s=timeout_s,
            max_bytes=segments.MAX_INSTANCE_BYTES,
        )

    document = instance_under(cik)
    if document.too_large:
        return InstanceFetch((*answers, ("instance", document)), name, "too_large")
    if document.status != 404:
        outcome: InstanceOutcome = "answered" if document.status == 200 else "absent"
        return InstanceFetch((*answers, ("instance", document)), name, outcome)
    # The HTML index names the filer. Asked now unless the instance was found through it.
    late_html: list[tuple[InstanceDocument, SecAnswer]] = []
    if html is None:
        html = fetch(
            filing_index_html_url(cik, accession), provider="sec", timeout_s=index_timeout_s
        )
        late_html = [("index_html", html)]
    filers = (
        segments.filers_from_index_html(segments.text_of(html.document.body))
        if html.status == 200
        else []
    )
    elsewhere = next((f for f in filers if f != cik), None)
    if elsewhere is None:
        # Filed under the CIK we asked with, or the page names none: a genuine 404.
        return InstanceFetch((*answers, ("instance", document), *late_html), name, "absent")
    # ONE RETRY, under the first other filer: a co-registrant's documents sit under each of its
    # filers, so a second would ask for the same file. The 404 keeps its own name, so the copy found
    # under the filer is the one `instance`: stage 2 reads that name, and the file merges on
    # (accession, document).
    retry = instance_under(elsewhere)
    asked = (*answers, ("instance_listed_cik", document), *late_html, ("instance", retry))
    if retry.too_large:
        return InstanceFetch(asked, name, "too_large", filed_under=elsewhere)
    found: InstanceOutcome = "answered" if retry.status == 200 else "absent"
    return InstanceFetch(asked, name, found, filed_under=elsewhere)


def insider_dataset_url(year: int, quarter: int) -> str:
    """SEC's quarterly Insider Transactions Data Set (Forms 3, 4 and 5)."""
    return (
        f"{_www()}/files/structureddata/data/insider-transactions-data-sets/"
        f"{year}q{quarter}_form345.zip"
    )


def filings_table(table: Mapping[str, Any]) -> list[dict[str, Any]]:
    """One filer's filings, read by edgartools' `extract_company_filings_table` (decision 9).

    `table` is the parallel arrays SEC publishes: the main submissions document's
    `filings.recent`, or an older page whole. One dict per filing comes back in SEC's order, with
    `filing_date` a `date` and every other field as SEC sent it. It reads 13 of the 16 arrays
    (not `core_type`, `isXBRLNumeric` or `filmNumber`); raw keeps all 16. NO NETWORK: this only
    configures edgar, so stage 2 may call it.
    """
    edgar()
    from edgar.entity.data import extract_company_filings_table

    rows: list[dict[str, Any]] = extract_company_filings_table(dict(table)).to_pylist()
    return rows


def describe() -> dict[str, Any]:
    """What the configured client will do, for a run's metadata and a test's assertions."""
    httpclient = edgar().httpclient
    return {
        "cache_mode": httpclient.HTTP_MGR.cache_mode,
        "rate_per_second": settings.sec_requests_per_second(),
        "base_url": os.environ["EDGAR_BASE_URL"],
        "data_url": os.environ["EDGAR_DATA_URL"],
    }
