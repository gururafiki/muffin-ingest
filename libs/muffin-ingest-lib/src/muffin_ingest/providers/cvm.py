"""CVM, Brazil's securities commission: the open-data files and each company's filed report.

Two hosts, measured on 2026-12-25 (Phase 6c step 11), from a laptop and from the node, no key:
  * `dados.cvm.gov.br` publishes one ZIP a year and form, rewritten weekly: the DFP (annual
  financial
    statements) index with every figure of every company (8 to 13 MB, since 2010), and the FCA
    register with each company's CVM code and stock tickers (0.4 MB). Licence ODbL: attribution, and
    a published database derived from it keeps the licence;
  * `www.rad.cvm.gov.br` serves one filed report by its document number, the link the index gives: a
    ZIP of 7 to 39 MB which the server builds when asked, in 40 to 110 seconds.

THE REPORT HOST ANSWERS 200 WITH A SHORT ERROR PAGE when it could not build the ZIP, for about one
first request in five, and serves the report when asked again. So a 200 that is no ZIP is
`CvmNotReady`: never an absence, and never a refusal of us.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from muffin_ingest import metrics, settings
from muffin_ingest.providers.documents import Document
from muffin_ingest.providers.hkex import _read_bounded

DATA = "https://dados.cvm.gov.br"
REPORTS = "https://www.rad.cvm.gov.br"

#: `cvm` is the open data, `cvm-docs` the report host: two hosts, two cache locations.
Provider = Literal["cvm", "cvm-docs"]
#: The annual statements, and the register.
Form = Literal["DFP", "FCA"]


class CvmRefused(RuntimeError):
    """CVM answered with a status that is neither 200 nor 404."""

    def __init__(self, url: str, reason: str) -> None:
        super().__init__(f"CVM refused {url}: {reason}")
        self.reason = reason


class CvmTransport(RuntimeError):
    """The request never got a status. Never an absence."""


class CvmNotReady(RuntimeError):
    """A 200 holding an error page in place of the report. Asked again, it usually answers."""

    def __init__(self, answer: Answer) -> None:
        super().__init__(f"{answer.document.url}: {len(answer.document.body)} bytes and no ZIP")
        self.answer = answer


@dataclass(frozen=True)
class Answer:
    """What CVM served, unchanged, with its status: 200 or 404. `too_large` is a 200 whose body was
    not read because it is over the `max_bytes` asked for."""

    document: Document
    status: int
    too_large: bool = False


def is_zip(body: bytes) -> bool:
    return body[:4] == b"PK\x03\x04"


def report_url(document_id: str) -> str:
    """A filed report's own address, as the index links it."""
    return (
        f"{REPORTS}/ENETCONSULTA/frmDownloadDocumento.aspx"
        f"?CodigoInstituicao=1&NumeroSequencialDocumento={document_id}"
    )


def yearly(form: Form, year: int, timeout_s: float = 120.0) -> Answer:
    """One form's file for a reference year."""
    path = f"/dados/CIA_ABERTA/DOC/{form}/DADOS/{form.lower()}_cia_aberta_{year}.zip"
    answer = _get("cvm", DATA, path, timeout_s=timeout_s, max_bytes=None)
    if answer.status == 200 and not is_zip(answer.document.body):
        raise CvmRefused(answer.document.url, "the answer is no ZIP")
    return answer


def report(document_id: str, *, max_bytes: int, timeout_s: float = 300.0) -> Answer:
    """One filed report, refused unread above `max_bytes`. The error page raises `CvmNotReady`."""
    path = report_url(document_id).removeprefix(REPORTS)
    answer = _get("cvm-docs", REPORTS, path, timeout_s=timeout_s, max_bytes=max_bytes)
    if answer.status == 200 and not answer.too_large and not is_zip(answer.document.body):
        raise CvmNotReady(answer)
    return answer


def _get(
    provider: Provider, origin: str, path: str, *, timeout_s: float, max_bytes: int | None
) -> Answer:
    import httpx

    url = f"{settings.provider_base(provider, origin)}{path}"
    public = f"{origin}{path}"
    refusal: CvmRefused | None = None
    too_large = False
    with metrics.request(provider) as outcome:
        try:
            with (
                httpx.Client(timeout=timeout_s, follow_redirects=True) as client,
                client.stream("GET", url) as response,
            ):
                body, too_large = _read_bounded(response, max_bytes)
        except httpx.HTTPError as exc:
            raise CvmTransport(f"{public}: {type(exc).__name__}: {exc}") from exc
        if response.status_code == 404:
            outcome["outcome"] = "absent"
        elif response.status_code != 200:
            outcome["outcome"] = "throttled" if response.status_code == 429 else "refused"
            refusal = CvmRefused(public, f"HTTP {response.status_code}")
        elif too_large:
            outcome["outcome"] = "too_large"
        elif not is_zip(body):
            outcome["outcome"] = "not_ready"
    # RAISED OUTSIDE THE METRICS BLOCK, which records any exception escaping it as `transport`.
    if refusal is not None:
        raise refusal
    return Answer(
        document=Document(
            url=public,
            body=body,
            content_type=response.headers.get("content-type", "application/octet-stream"),
            fetched_at=datetime.now(UTC),
        ),
        status=response.status_code,
        too_large=too_large,
    )
