"""HKEXnews (`www1.hkexnews.hk`): the Hong Kong exchange's disclosure site, for annual reports.

Two requests, measured from the node on 2026-12-23 (Phase 6c step 10):
  * the LIST, `search/titleSearchServlet.do` with `stockId=-1`: every annual report the whole market
    filed in a date window, as one JSON answer (2,762 for 2026 in 2.0 s). It states `recordCnt` and
    `hasNextRow`, so a list cut short by `rowRange` can be told from a whole one;
  * the REPORT, the PDF each row links to: 6 MB on average, 67 MB the largest of ~210 sampled.

No key, and no contact is asked for, so none is sent: the client names itself as httpx does. Its
own headers forbid caching (`no-store`). No refusal was seen over ~40 lists and ~290
reports a couple of seconds apart, so what a refusal looks like is not known: anything that is not
the JSON or the PDF asked for, and is not a 404, is taken for one. It stops the run and marks
nothing.
"""

from __future__ import annotations

import json
import urllib.parse
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from muffin_ingest import metrics, settings
from muffin_ingest.providers.documents import Document

ORIGIN = "https://www1.hkexnews.hk"
SEARCH = "/search/titleSearchServlet.do"
#: `Financial Statements/ESG Information`, and `Annual Report` within it.
CATEGORY, ANNUAL_REPORT = "40000", "40100"
#: More rows than the whole market files in a year (2,762 in 2026).
ROW_RANGE = 6000

Provider = Literal["hkex"]


class HkexRefused(RuntimeError):
    """HKEXnews served something other than what was asked for, and not a 404."""

    def __init__(self, url: str, reason: str) -> None:
        super().__init__(f"HKEXnews refused {url}: {reason}")
        self.reason = reason


class HkexTransport(RuntimeError):
    """The request never got a status. Never an absence."""


@dataclass(frozen=True)
class Answer:
    """What HKEXnews served, unchanged, with its status: 200 or 404.

    `too_large` is a 200 whose body was not read because it is over the `max_bytes` asked for."""

    document: Document
    status: int
    too_large: bool = False


def is_pdf(body: bytes) -> bool:
    # A few reports carry bytes before the header; pdfium reads them.
    return b"%PDF-" in body[:1024]


def public_url(path: str) -> str:
    """A report's link as a reader opens it: what raw records as the document's URL."""
    return f"{ORIGIN}{path}"


def _list_query(year: int) -> str:
    return urllib.parse.urlencode(
        {
            "sortDir": 0,
            "sortByOptions": "DateTime",
            "category": 0,
            "market": "SEHK",
            "stockId": -1,
            "documentType": -1,
            "fromDate": f"{year}0101",
            "toDate": f"{year}1231",
            "title": "",
            "searchType": 1,
            "t1code": CATEGORY,
            "t2Gcode": -2,
            "t2code": ANNUAL_REPORT,
            "rowRange": ROW_RANGE,
            "lang": "EN",
        }
    )


def report_list(year: int, timeout_s: float = 90.0) -> Answer:
    """Every annual report filed in a calendar year, by the whole market, in English."""
    answer = _get(f"{SEARCH}?{_list_query(year)}", timeout_s=timeout_s, max_bytes=None)
    if answer.status == 200 and not _is_list(answer.document.body):
        raise HkexRefused(answer.document.url, "the answer is no list")
    return answer


def _is_list(body: bytes) -> bool:
    try:
        parsed: Any = json.loads(body)
    except ValueError:
        return False
    return isinstance(parsed, dict) and "result" in parsed and "hasNextRow" in parsed


def report(path: str, *, max_bytes: int, timeout_s: float = 180.0) -> Answer:
    """One report's PDF from its link, refused unread above `max_bytes`."""
    answer = _get(path, timeout_s=timeout_s, max_bytes=max_bytes)
    if answer.status == 200 and not answer.too_large and not is_pdf(answer.document.body):
        raise HkexRefused(answer.document.url, "the answer is no PDF")
    return answer


def _get(path: str, *, timeout_s: float, max_bytes: int | None) -> Answer:
    import httpx

    url = f"{settings.provider_base('hkex', ORIGIN)}{path}"
    refusal: HkexRefused | None = None
    too_large = False
    with metrics.request("hkex") as outcome:
        try:
            with (
                httpx.Client(timeout=timeout_s, follow_redirects=True) as client,
                client.stream("GET", url) as response,
            ):
                body, too_large = _read_bounded(response, max_bytes)
        except httpx.HTTPError as exc:
            raise HkexTransport(f"{url}: {type(exc).__name__}: {exc}") from exc
        if response.status_code == 404:
            outcome["outcome"] = "absent"
        elif response.status_code != 200:
            outcome["outcome"] = "throttled" if response.status_code == 429 else "refused"
            refusal = HkexRefused(public_url(path), f"HTTP {response.status_code}")
        elif too_large:
            outcome["outcome"] = "too_large"
    # RAISED OUTSIDE THE METRICS BLOCK, which records any exception escaping it as `transport`.
    if refusal is not None:
        raise refusal
    return Answer(
        document=Document(
            url=public_url(path),
            body=body,
            content_type=response.headers.get("content-type", "application/octet-stream"),
            fetched_at=datetime.now(UTC),
        ),
        status=response.status_code,
        too_large=too_large,
    )


def _read_bounded(response: Any, max_bytes: int | None) -> tuple[bytes, bool]:
    if max_bytes is None or response.status_code != 200:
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
