"""Alpha Vantage's earnings calendar: upcoming US reports for three months, one CSV a request.

WHY THIS SOURCE (umbrella docs/specs/2026-12-22-us-earnings-after-nasdaq.md). Nasdaq's calendar,
which the earnings lane read daily, has refused non-browser TLS fingerprints since 2026-12-18.
Measured 2026-12-22 from the node: `function=EARNINGS_CALENDAR&horizon=3month` returns one CSV,
101 KB, 1,689 upcoming US reports to 2027-03-22, 1,353 of them with an EPS estimate, every one in
USD. One request a day covers the whole US forward calendar.

THE KEY IS NOT CHECKED FOR THIS FUNCTION. The same request with `apikey=NOT-A-KEY` and with
`apikey=demo` returned a byte-identical body (measured 2026-12-22). Our own key is sent anyway, as
the documentation asks, and it travels in the query string, so every URL this module returns or
raises is redacted.

WHAT AN ANSWER IS (`classify`):
  * the CSV, whose first line is `HEADER`: an answer, possibly with no rows;
  * JSON with `Information` or `Note`: Alpha Vantage's 200 for an exhausted quota or a pacing
    warning, a statement about US, never about the calendar;
  * JSON with `Error Message`: the request was refused;
  * anything else: unreadable.
A request that does not answer 200 raises `DocumentRefused`.
"""

from __future__ import annotations

import json
import os
import re
from datetime import UTC, datetime

import httpx

from muffin_ingest import metrics, settings
from muffin_ingest.providers.documents import Document, DocumentRefused

#: Alpha Vantage's own host. `settings.provider_base` points it at http-cache when one is set.
REAL_ORIGIN = "https://www.alphavantage.co"

#: The cache location and the label requests are counted under.
PROVIDER = "alphavantage"

#: The `source_code` the calendar rows are written under (seeded in the baseline).
SOURCE = "alpha-vantage"

#: The horizon asked for: the longest Alpha Vantage offers.
HORIZON = "3month"

#: The first line of an answer, measured 2026-12-22.
HEADER = "symbol,name,reportDate,fiscalDateEnding,estimate,currency,timeOfTheDay"

#: What one stored answer can be.
OUTCOMES = ("answered", "throttled", "refused", "unreadable")

_KEY = re.compile(r"(apikey=)[^&\s]*")


def redacted(text: str) -> str:
    """`text` with any `apikey=` value replaced: URLs and errors pass through here."""
    return _KEY.sub(r"\1redacted", text)


def _key() -> str:
    key = os.environ.get("ALPHA_VANTAGE_API_KEY", "").strip()
    if not key:
        raise DocumentRefused("ALPHA_VANTAGE_API_KEY is not set")
    return key


def calendar_url() -> str:
    """The request without its key: what a stored document records."""
    base = settings.provider_base(PROVIDER, REAL_ORIGIN)
    return f"{base}/query?function=EARNINGS_CALENDAR&horizon={HORIZON}&apikey=redacted"


def fetch_calendar(*, timeout_s: float = 60.0) -> Document:
    """The calendar's body, exactly as sent. A non-200 or a transport fault raises."""
    base = settings.provider_base(PROVIDER, REAL_ORIGIN)
    params = {"function": "EARNINGS_CALENDAR", "horizon": HORIZON, "apikey": _key()}
    refused: DocumentRefused | None = None
    with metrics.request(PROVIDER) as outcome:
        try:
            response = httpx.get(f"{base}/query", params=params, timeout=timeout_s)
        except httpx.HTTPError as exc:
            raise DocumentRefused(redacted(f"calendar: {type(exc).__name__}: {exc}")) from exc
        if response.status_code != 200:
            outcome["outcome"] = "refused"
            refused = DocumentRefused(f"calendar: HTTP {response.status_code}")
    # RAISED OUTSIDE THE METRICS BLOCK, which records an escaping exception as `transport`.
    if refused is not None:
        raise refused
    return Document(
        url=calendar_url(),
        body=response.content,
        content_type=response.headers.get("content-type", "text/csv"),
        fetched_at=datetime.now(UTC),
    )


def classify(body: bytes) -> str:
    """What a stored answer is: one of `OUTCOMES`."""
    text = body.decode("utf-8", errors="replace").lstrip("﻿")
    if text.splitlines()[:1] == [HEADER]:
        return "answered"
    try:
        parsed = json.loads(text)
    except ValueError:
        return "unreadable"
    if isinstance(parsed, dict):
        if "Error Message" in parsed:
            return "refused"
        if "Information" in parsed or "Note" in parsed:
            return "throttled"
    return "unreadable"
