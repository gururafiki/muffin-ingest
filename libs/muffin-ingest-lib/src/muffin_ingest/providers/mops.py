"""MOPS's document service (`doc.twse.com.tw`): a Taiwanese company's report list, and its reports.

Three requests, measured from the node on 2026-12-13 (Phase 6c step 8b):
  * the LIST, `t57sb01?step=1&co_id=<code>&year=&mtype=A&check2858=Y`: with the year left blank,
    every report the company has filed since FY2013 in one ~100 KB big5 page (Hon Hai: 55
    consolidated reports);
  * the LINK, `t57sb01` posted `step=9&kind=A&co_id=<code>&filename=<file>`: a page holding a
    ONE-TIME link to the report, `/pdf/<file stem>_<yyyymmdd>_<hhmmss>.pdf`;
  * the REPORT, that link: 1.9-4.9 MB at ~1.3 MB/s.

A REFUSAL IS A 200. Above ~15 requests a minute (the 20th request at 3 s pacing, measured) MOPS
answers HTTP 200 with a 469-byte page saying `查詢過量，請稍後再查詢!` ("too many queries, try again
later"). It is recognised by its text and raised as `MopsRefused`, never read as a company with no
reports: a refusal must stop the run and mark nothing. It had cleared within three minutes.
"""

from __future__ import annotations

import re
import urllib.parse
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from muffin_ingest import metrics, settings
from muffin_ingest.providers.documents import Document

ORIGIN = "https://doc.twse.com.tw"
LIST_PATH = "/server-java/t57sb01"

#: The text of the refusal page, in the page's own encoding.
REFUSED_TEXT = "查詢過量"
#: The pages are big5; cp950 is Microsoft's superset, which MOPS's pages decode under cleanly.
ENCODING = "cp950"

Provider = Literal["mops"]


class MopsRefused(RuntimeError):
    """MOPS refused us: its `查詢過量` page, or a status that refuses (403, 429, 5xx)."""

    def __init__(self, url: str, reason: str) -> None:
        super().__init__(f"MOPS refused {url}: {reason}")
        self.reason = reason


class MopsTransport(RuntimeError):
    """The request never got a status. Never an absence."""


@dataclass(frozen=True)
class Answer:
    """What MOPS served, unchanged, with its status: 200 or 404.

    `too_large` is a 200 whose body was not read because it is over the `max_bytes` asked for."""

    document: Document
    status: int
    too_large: bool = False


def text_of(body: bytes) -> str:
    return body.decode(ENCODING, errors="replace")


def refused(body: bytes) -> bool:
    """Whether a page is MOPS's refusal. Only an HTML page can be: a PDF is never decoded."""
    return not body.startswith(b"%PDF-") and REFUSED_TEXT in text_of(body[:4096])


def _base() -> str:
    return settings.provider_base("mops", ORIGIN)


def _request(
    method: str,
    url: str,
    *,
    data: dict[str, Any] | None = None,
    timeout_s: float = 60.0,
    max_bytes: int | None = None,
) -> Answer:
    import httpx

    sent = {"User-Agent": settings.user_agent()}
    content = None
    if data is not None:
        sent["Content-Type"] = "application/x-www-form-urlencoded"
        content = urllib.parse.urlencode(data).encode()
    refusal: MopsRefused | None = None
    too_large = False
    with metrics.request("mops") as outcome:
        try:
            with (
                httpx.Client(timeout=timeout_s, follow_redirects=True) as client,
                client.stream(method, url, headers=sent, content=content) as response,
            ):
                body, too_large = _read_bounded(response, max_bytes)
        except httpx.HTTPError as exc:
            raise MopsTransport(f"{url}: {type(exc).__name__}: {exc}") from exc
        if response.status_code == 404:
            outcome["outcome"] = "absent"
        elif response.status_code != 200:
            outcome["outcome"] = "throttled" if response.status_code == 429 else "refused"
            refusal = MopsRefused(url, f"HTTP {response.status_code}")
        elif not too_large and refused(body):
            outcome["outcome"] = "throttled"
            refusal = MopsRefused(url, REFUSED_TEXT)
        elif too_large:
            outcome["outcome"] = "too_large"
    # RAISED OUTSIDE THE METRICS BLOCK, which records any exception escaping it as `transport`.
    if refusal is not None:
        raise refusal
    return Answer(
        document=Document(
            url=url,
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


def public_list_url(code: str) -> str:
    """The list as a reader opens it: what raw records as the document's URL."""
    return f"{ORIGIN}{_list_path(code)}"


def _list_path(code: str) -> str:
    """The list of ONE company. `check2858=Y` says so: without it a financial holding company's code
    is answered by a menu of its group, 14 of them ($290 bn) with no report named (2026-12-26). The
    menu's own form sends it, and an ordinary company's answer is the same bytes with it."""
    return f"{LIST_PATH}?step=1&colorchg=1&co_id={code}&year=&mtype=A&check2858=Y&"


def public_report_url(code: str, filename: str) -> str:
    """A link a reader can open: MOPS answers the `step=9` form by GET as well."""
    return f"{ORIGIN}{LIST_PATH}?step=9&kind=A&co_id={code}&filename={filename}"


def report_list(code: str, timeout_s: float = 60.0) -> Answer:
    """Every report a company has filed, in one page. The document keeps the public URL."""
    answer = _request(
        "GET",
        f"{_base()}{_list_path(code)}",
        timeout_s=timeout_s,
    )
    return _public(answer, public_list_url(code))


_LINK = re.compile(r"""/pdf/[^'"<>\s]+\.pdf""")


@dataclass(frozen=True)
class Link:
    """The page `step=9` answered, and the one-time path it names, or None."""

    answer: Answer
    path: str | None


def report_link(code: str, filename: str, timeout_s: float = 60.0) -> Link:
    """The one-time path a report can be fetched from. The page is returned too: when it names no
    report, it is what raw keeps of the request."""
    answer = _request(
        "POST",
        f"{_base()}{LIST_PATH}",
        data={"step": 9, "kind": "A", "co_id": code, "filename": filename},
        timeout_s=timeout_s,
    )
    m = _LINK.search(text_of(answer.document.body))
    return Link(_public(answer, public_report_url(code, filename)), m.group(0) if m else None)


def report(
    code: str, filename: str, path: str, *, max_bytes: int, timeout_s: float = 120.0
) -> Answer:
    """One report PDF from its one-time `path`, refused unread above `max_bytes`. The document keeps
    the report's public URL, not the one-time path."""
    answer = _request("GET", f"{_base()}{path}", timeout_s=timeout_s, max_bytes=max_bytes)
    return _public(answer, public_report_url(code, filename))


def _public(answer: Answer, url: str) -> Answer:
    d = answer.document
    return Answer(
        document=Document(
            url=url, body=d.body, content_type=d.content_type, fetched_at=d.fetched_at
        ),
        status=answer.status,
        too_large=answer.too_large,
    )


def is_pdf(body: bytes) -> bool:
    return body.startswith(b"%PDF-")
