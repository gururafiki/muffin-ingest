"""Yahoo's per-ticker earnings history (`v1/finance/visualization`), the endpoint behind
`yfinance.get_earnings_dates`. Loaded ONCE (umbrella
docs/specs/2026-12-22-us-earnings-after-nasdaq.md, decision 4).

MEASURED 2026-12-22 FROM THE NODE:

  * IT STOPS IN MID-2025 FOR EVERY COMPANY. The newest report found was 2025-04..06 for all 30
    checked (AAPL 2025-05-01, ORCL 2025-06-11), and none carries a date to come. It reaches back to
    1993 (AAPL 127 reports, JPM 138), which is why it is loaded once, for its depth.
  * A POST with the session's cookie and crumb, as quoteSummary needs. One request per company;
    `total` says how many rows exist, and no company measured exceeds 250, so a page of 250 is
    almost always the whole answer. Further pages are asked by `offset` until `total` is reached.
  * `FIELDS` are the fields it accepts; an unknown one is a 400 naming it ("include field is not a
    field: fiscalquarter"), so the list is exactly what was measured.
  * `eventtype` `2` is an earnings report and `11` a shareholder meeting. `quarter` reads `1` on
    every earnings row, so it names nothing: the fiscal period is derived in stage 2.
  * A company it does not carry answers 200 with `total` 0 (ETRA).

TWO FUNCTIONS, AS IN `yahoo_summary`. `fetch` is the network call and returns each page's body byte
for byte; `read` is stage-2 code living here so the payload's shape is described once.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx

from muffin_ingest import metrics, settings
from muffin_ingest.providers import yahoo_chart
from muffin_ingest.providers.documents import Document
from muffin_ingest.providers.yahoo_session import Session
from muffin_ingest.providers.yahoo_summary import CrumbRejected

#: The label these requests are counted under (http-cache's `$provider` for the location).
PROVIDER = "yahoo-earnings"

#: Every field the endpoint accepts, measured 2026-12-22. The order is part of the request body.
FIELDS: tuple[str, ...] = (
    "ticker",
    "companyshortname",
    "eventname",
    "eventtype",
    "startdatetime",
    "startdatetimetype",
    "epsestimate",
    "epsactual",
    "epssurprisepct",
    "timeZoneShortName",
    "gmtOffsetMilliSeconds",
    "quarter",
    "fiscalyear",
    "dateisestimate",
    "eventid",
    "isin",
)

#: Rows asked for per request.
PAGE_SIZE = 250

#: More pages than any company could need: a guard against an answer whose `total` never arrives.
MAX_PAGES = 8

#: `eventtype` of an earnings report.
EARNINGS_EVENT = "2"


def query(symbol: str, offset: int) -> dict[str, Any]:
    """The request body: every field, newest first, one ticker."""
    return {
        "sortType": "DESC",
        "entityIdType": "earnings",
        "sortField": "startdatetime",
        "includeFields": list(FIELDS),
        "query": {"operator": "eq", "operands": ["ticker", symbol]},
        "offset": offset,
        "size": PAGE_SIZE,
    }


def _post(symbol: str, session: Session, offset: int, timeout_s: float) -> Document:
    base = settings.provider_base("yahoo", yahoo_chart.REAL_ORIGIN)
    url = f"{base}/v1/finance/visualization"
    params = {"lang": "en-US", "region": "US", "crumb": session.crumb}
    refusal: yahoo_chart.YahooRefused | None = None
    with metrics.request(PROVIDER) as outcome:
        try:
            response = httpx.post(
                url,
                params=params,
                json=query(symbol, offset),
                headers={"User-Agent": yahoo_chart.BROWSER_UA, "Cookie": session.cookie},
                timeout=timeout_s,
            )
        except httpx.HTTPError as exc:
            raise yahoo_chart.YahooRefused(session.scrub(f"{type(exc).__name__}: {exc}")) from exc
        if response.status_code == 401:
            refusal = CrumbRejected("HTTP 401: the session was refused")
        elif response.status_code != 200:
            refusal = yahoo_chart.refusal(response.status_code, "visualization")
        if refusal is not None:
            outcome["outcome"] = "refused"
    # RAISED OUTSIDE THE METRICS BLOCK: an escaping exception is recorded as `transport`.
    if refusal is not None:
        raise refusal
    return Document(
        url=str(httpx.URL(url, params={**params, "crumb": "redacted"})),
        body=response.content,
        content_type=response.headers.get("content-type", "application/json"),
        fetched_at=datetime.now(UTC),
    )


def fetch(symbol: str, session: Session, *, timeout_s: float = 30.0) -> list[Document]:
    """Every page of one company's answer, in order. A refusal on any page raises.

    A page that cannot be read ends the paging: it is returned for stage 2 to classify, and asking
    further pages of an answer we cannot read would only repeat it.
    """
    pages: list[Document] = []
    offset = 0
    for _ in range(MAX_PAGES):
        document = _post(symbol, session, offset, timeout_s)
        pages.append(document)
        answer = read(document.body)
        if answer is None or not answer.rows:
            break
        offset += len(answer.rows)
        if offset >= answer.total:
            break
    return pages


@dataclass(frozen=True)
class Answer:
    """One page: its rows as dicts keyed by field, and how many rows the company has in all."""

    rows: tuple[dict[str, Any], ...]
    total: int


def read(body: bytes) -> Answer | None:
    """A page's rows, or None for a body that is not the endpoint's answer."""
    try:
        parsed = json.loads(body)
    except ValueError:
        return None
    finance = parsed.get("finance") if isinstance(parsed, dict) else None
    if not isinstance(finance, dict) or finance.get("error"):
        return None
    results = finance.get("result")
    if not isinstance(results, list) or not results or not isinstance(results[0], dict):
        return None
    result = results[0]
    total = result.get("total")
    documents = result.get("documents") or []
    if not isinstance(total, int) or not isinstance(documents, list):
        return None
    if not documents:
        return Answer(rows=(), total=total)
    first = documents[0]
    if not isinstance(first, dict):
        return None
    columns = [str(c.get("id")) for c in first.get("columns") or [] if isinstance(c, dict)]
    rows = first.get("rows") or []
    if not isinstance(rows, list):
        return None
    out = tuple(dict(zip(columns, r, strict=False)) for r in rows if isinstance(r, list))
    return Answer(rows=out, total=total)
