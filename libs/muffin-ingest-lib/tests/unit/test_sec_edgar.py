"""The SEC transport: edgartools configured before its first import, its cache off, three outcomes.

The configuration tests run in a SUBPROCESS, because what is under test is the order of a process's
first import of `edgar`, which no in-process test can undo or repeat.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest

from muffin_ingest.providers import sec_edgar

AGENT = "muffin-test/1.0 (ops@example.com)"


def _run(code: str, env: dict[str, str]) -> str:
    result = subprocess.run(
        [sys.executable, "-c", code],
        env={**os.environ, **env},
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip().splitlines()[-1]


def test_importing_the_provider_does_not_import_edgar() -> None:
    """The Dagster definitions load without edgartools installed, and importing it writes."""
    out = _run(
        "import sys, muffin_ingest.providers.sec_edgar; print('edgar' in sys.modules)",
        {},
    )
    assert out == "False"


def test_edgar_is_configured_before_its_first_import(tmp_path: Path) -> None:
    pytest.importorskip("edgar")
    scratch = tmp_path / "edgar"
    code = (
        "import json, os; from muffin_ingest.providers import sec_edgar as s; "
        "d = s.describe(); from edgar import config, httpclient; "
        "d['sec_base'] = config.SEC_BASE_URL; "
        # A BOOLEAN, never the agent itself: the header the manager will send, as it builds it.
        "d['sends_agent'] = httpclient.get_http_params()['headers']['User-Agent'] "
        "== os.environ['MUFFIN_USER_AGENT']; "
        "print(json.dumps(d))"
    )
    out = json.loads(
        _run(
            code,
            {
                "HTTP_CACHE_URL": "http://http-cache:8080",
                "MUFFIN_USER_AGENT": AGENT,
                "EDGAR_SCRATCH_DIR": str(scratch),
            },
        )
    )
    assert out["cache_mode"] == "Disabled"
    assert out["base_url"] == "http://http-cache:8080/sec"
    assert out["data_url"] == "http://http-cache:8080/sec-data"
    # edgartools read EDGAR_BASE_URL at import, so it was set first.
    assert out["sec_base"] == "http://http-cache:8080/sec"
    assert out["sends_agent"] is True
    assert out["rate_per_second"] == 5
    # Importing writes only an empty `_tcache/` and edgartools' zero-byte locale marker: nothing
    # that could serve a response.
    written = {
        str(p.relative_to(scratch)): p.stat().st_size for p in scratch.rglob("*") if p.is_file()
    }
    assert written == {"_tcache/.locale_fix_457_applied": 0}


@contextmanager
def _sec(answers: dict[str, Any], seen: list[httpx.Request]) -> Iterator[None]:
    """SEC answering each URL path with a status (or raising), recording every request."""
    pytest.importorskip("edgar")
    httpclient = sec_edgar.edgar().httpclient

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        answer = answers[request.url.path]
        if isinstance(answer, Exception):
            raise answer
        return httpx.Response(answer, content=b'{"ok": true}' if answer == 200 else b"<Error/>")

    @contextmanager
    def http_client(**kwargs: Any) -> Iterator[httpx.Client]:
        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            yield client

    saved = httpclient.http_client
    httpclient.http_client = http_client
    try:
        yield
    finally:
        httpclient.http_client = saved


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("MUFFIN_USER_AGENT", AGENT)
    monkeypatch.setenv("EDGAR_SCRATCH_DIR", str(tmp_path / "edgar"))
    monkeypatch.delenv("HTTP_CACHE_URL", raising=False)


def test_an_answer_and_an_absence_both_return_with_their_status() -> None:
    seen: list[httpx.Request] = []
    with _sec({"/a": 200, "/b": 404}, seen):
        answered = sec_edgar.fetch("https://data.sec.gov/a", provider="sec-data")
        absent = sec_edgar.fetch("https://data.sec.gov/b", provider="sec-data")
    assert (answered.status, answered.document.body) == (200, b'{"ok": true}')
    assert absent.status == 404


@pytest.mark.parametrize("status", [403, 429, 500, 503])
def test_a_refusal_raises_and_is_never_an_absence(status: int) -> None:
    with _sec({"/a": status}, []), pytest.raises(sec_edgar.SecRefused) as raised:
        sec_edgar.fetch("https://data.sec.gov/a", provider="sec-data")
    assert raised.value.status == status
    # THE ANSWER TRAVELS WITH THE REFUSAL, so a caller keeping a document's 5xx keeps it whole.
    assert raised.value.document is not None and raised.value.document.body == b"<Error/>"
    assert raised.value.server_error is (status >= 500)
    # Bounded reads keep it too: the segment lane fetches instances with `max_bytes`.
    with _sec({"/a": status}, []), pytest.raises(sec_edgar.SecRefused) as bounded:
        sec_edgar.fetch("https://data.sec.gov/a", provider="sec-data", max_bytes=1_000)
    assert bounded.value.document is not None and bounded.value.document.body == b"<Error/>"


def test_a_request_with_no_status_is_transport() -> None:
    with (
        _sec({"/a": httpx.ConnectError("refused")}, []),
        pytest.raises(sec_edgar.SecTransport),
    ):
        sec_edgar.fetch("https://data.sec.gov/a", provider="sec-data")


def test_every_request_goes_past_the_cache() -> None:
    """A filing-triggered refresh must not read last week's company facts from http-cache."""
    seen: list[httpx.Request] = []
    with _sec({"/a": 200}, seen):
        sec_edgar.fetch("https://data.sec.gov/a", provider="sec-data")
    assert seen[0].headers["X-Muffin-Cache-Bypass"] == "1"
    assert seen[0].headers["X-Muffin-Cache-No-Store"] == "1"


def test_urls_name_each_document_on_its_host() -> None:
    assert (
        sec_edgar.companyfacts_url(320193)
        == "https://data.sec.gov/api/xbrl/companyfacts/CIK0000320193.json"
    )
    assert (
        sec_edgar.submissions_url(1652044) == "https://data.sec.gov/submissions/CIK0001652044.json"
    )
    assert (
        sec_edgar.submissions_page_url("CIK0000043920-submissions-001.json")
        == "https://data.sec.gov/submissions/CIK0000043920-submissions-001.json"
    )
    assert (
        sec_edgar.full_index_url(date(2026, 10, 23))
        == "https://www.sec.gov/Archives/edgar/full-index/2026/QTR4/form.idx"
    )
    assert (
        sec_edgar.full_index_year_url(2027)
        == "https://www.sec.gov/Archives/edgar/full-index/2027/index.json"
    )
    assert (
        sec_edgar.full_index_quarter_url(2027, 1)
        == "https://www.sec.gov/Archives/edgar/full-index/2027/QTR1/index.json"
    )
    assert (
        sec_edgar.filing_text_url(320193, "0001140361-26-038022")
        == "https://www.sec.gov/Archives/edgar/data/320193/000114036126038022/"
        "0001140361-26-038022.txt"
    )
    assert sec_edgar.insider_dataset_url(2026, 1).endswith(
        "/files/structureddata/data/insider-transactions-data-sets/2026q1_form345.zip"
    )


def test_through_the_cache_each_document_uses_its_hosts_location(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`sec-data` proxies to data.sec.gov and `sec` to www.sec.gov; swapping them is a 404."""
    monkeypatch.setenv("HTTP_CACHE_URL", "http://http-cache:8080")
    assert sec_edgar.companyfacts_url(1).startswith("http://http-cache:8080/sec-data/")
    assert sec_edgar.full_index_url(date(2026, 10, 23)).startswith(
        "http://http-cache:8080/sec/Archives/"
    )


def test_a_request_is_counted_under_the_provider_it_names_not_under_the_cache_host(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """In production every base URL is http-cache's, so a label read off the URL's host makes
    every provider one series named after a proxy (measured on `documents._get`, 2026-09-12). The
    fixture routes through the cache so that the two rules disagree. The registries' CIK map and
    N-PORT's search joined this client on 2026-11-11, the search on SEC's third host."""
    from muffin_ingest import metrics
    from muffin_ingest.providers import sec_nport

    monkeypatch.setenv("HTTP_CACHE_URL", "http://http-cache:8080")
    counted: list[str] = []

    @contextmanager
    def recording(provider: str) -> Iterator[dict[str, str]]:
        counted.append(provider)
        yield {"outcome": "answered"}

    monkeypatch.setattr(metrics, "request", recording)
    seen: list[httpx.Request] = []
    routes = {"/sec/files/company_tickers.json": 200, "/sec-fts/LATEST/search-index": 200}
    with _sec(routes, seen):
        sec_edgar.company_tickers()
        sec_nport.search_index("S000004249", start="2026-01-05", end="2026-11-11")
    assert [request.url.host for request in seen] == ["http-cache", "http-cache"]
    assert counted == ["sec", "sec-fts"], f"counted under {counted}"
    assert all(request.headers["X-Muffin-Cache-Bypass"] == "1" for request in seen)
    assert seen[1].url.query == (
        b"q=%22S000004249%22&forms=NPORT-P&startdt=2026-01-05&enddt=2026-11-11"
    )


def test_a_document_that_must_exist_raises_on_a_404_and_passes_a_refusal_through() -> None:
    with _sec({"/a": 404, "/b": 503, "/c": 200}, []):
        with pytest.raises(sec_edgar.SecNotFound):
            sec_edgar.document("https://www.sec.gov/a", provider="sec")
        with pytest.raises(sec_edgar.SecRefused):
            sec_edgar.document("https://www.sec.gov/b", provider="sec")
        assert sec_edgar.document("https://www.sec.gov/c", provider="sec").body == b'{"ok": true}'


# ── A filing's XBRL instance, found and bounded as the edge did ────────────────────────────────

CIK, ACCESSION = 320193, "0000320193-25-000079"
DIRECTORY = "/Archives/edgar/data/320193/000032019325000079"


@contextmanager
def _documents(routes: dict[str, Any], seen: list[str]) -> Iterator[None]:
    """SEC answering each path with (status, body) or a prepared `httpx.Response`."""
    pytest.importorskip("edgar")
    httpclient = sec_edgar.edgar().httpclient

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        answer = routes.get(request.url.path, (404, b"<Error/>"))
        if isinstance(answer, httpx.Response):
            return answer
        status, body = answer
        return httpx.Response(status, content=body)

    @contextmanager
    def http_client(**kwargs: Any) -> Iterator[httpx.Client]:
        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            yield client

    saved = httpclient.http_client
    httpclient.http_client = http_client
    try:
        yield
    finally:
        httpclient.http_client = saved


def _index(*items: tuple[str, str]) -> bytes:
    return json.dumps({"directory": {"item": [{"name": n, "size": s} for n, s in items]}}).encode()


def test_the_instance_is_named_by_index_json_and_fetched() -> None:
    seen: list[str] = []
    routes = {
        f"{DIRECTORY}/index.json": (200, _index(("aapl-20250628_htm.xml", "778000"))),
        f"{DIRECTORY}/aapl-20250628_htm.xml": (200, b"<xbrl/>"),
    }
    with _documents(routes, seen):
        got = sec_edgar.fetch_instance(CIK, ACCESSION)
    assert (got.outcome, got.instance_name) == ("answered", "aapl-20250628_htm.xml")
    assert [(kind, a.status) for kind, a in got.answers] == [("index_json", 200), ("instance", 200)]
    assert got.answers[-1][1].document.body == b"<xbrl/>"
    assert seen == [f"{DIRECTORY}/index.json", f"{DIRECTORY}/aapl-20250628_htm.xml"]


def test_an_instance_index_json_sizes_over_the_gate_is_never_fetched() -> None:
    seen: list[str] = []
    routes = {f"{DIRECTORY}/index.json": (200, _index(("aep-20151231.xml", "133922045")))}
    with _documents(routes, seen):
        got = sec_edgar.fetch_instance(CIK, ACCESSION)
    assert (got.outcome, got.instance_name) == ("too_large", "aep-20151231.xml")
    assert seen == [f"{DIRECTORY}/index.json"]


@pytest.mark.parametrize("listing", [(200, _index(("x-xbrl.zip", "9"))), (404, b"<Error/>")])
def test_an_incomplete_or_missing_index_json_falls_back_to_the_html_index(
    listing: tuple[int, bytes],
) -> None:
    seen: list[str] = []
    href = f'<a href="{DIRECTORY}/deo-20250630_htm.xml">instance</a>'.encode()
    routes = {
        f"{DIRECTORY}/index.json": listing,
        f"{DIRECTORY}/{ACCESSION}-index.htm": (200, href),
        f"{DIRECTORY}/deo-20250630_htm.xml": (200, b"<xbrl/>"),
    }
    with _documents(routes, seen):
        got = sec_edgar.fetch_instance(CIK, ACCESSION)
    assert (got.outcome, got.instance_name) == ("answered", "deo-20250630_htm.xml")
    assert [kind for kind, _ in got.answers] == ["index_json", "index_html", "instance"]


@pytest.mark.parametrize("html", [(404, b"<Error/>"), (200, b"<html>no instance</html>")])
def test_a_filing_with_no_instance_anywhere_is_absent(html: tuple[int, bytes]) -> None:
    routes = {
        f"{DIRECTORY}/index.json": (200, _index(("x-xbrl.zip", "9"))),
        f"{DIRECTORY}/{ACCESSION}-index.htm": html,
    }
    with _documents(routes, []):
        got = sec_edgar.fetch_instance(CIK, ACCESSION)
    assert (got.outcome, got.instance_name) == ("absent", None)


def test_an_instance_that_is_a_404_is_absent() -> None:
    routes = {f"{DIRECTORY}/index.json": (200, _index(("a-20250628_htm.xml", "9")))}
    with _documents(routes, []):
        got = sec_edgar.fetch_instance(CIK, ACCESSION)
    assert got.outcome == "absent" and got.filed_under is None
    assert [(kind, a.status) for kind, a in got.answers] == [
        ("index_json", 200),
        ("instance", 404),
        ("index_html", 404),
    ]


SEC_FIXTURES = Path(__file__).parents[1] / "fixtures" / "sec"

#: Real Brokerage's 2023 40-F as SEC's submissions list it: under Real REMAX Group (2136387), the
#: CIK the security holds since 2026, while the filing sits under Real Brokerage's own 1862461.
#: Captured 2026-11-22: index.json and this page answered 200 at 2136387, the instance 404 there
#: and 200 (1,711,377 bytes) under 1862461.
LISTED_CIK, FILER_CIK, MOVED = 2136387, 1862461, "0001493152-23-007836"
LISTED_DIR = "/Archives/edgar/data/2136387/000149315223007836"
FILER_DIR = "/Archives/edgar/data/1862461/000149315223007836"


def _moved_index() -> bytes:
    return (SEC_FIXTURES / f"index_{MOVED}_at_{LISTED_CIK}.htm").read_bytes()


def test_an_instance_filed_under_another_cik_is_found_under_its_filer() -> None:
    seen: list[str] = []
    routes = {
        f"{LISTED_DIR}/index.json": (200, _index(("form40-f_htm.xml", "1711377"))),
        f"{LISTED_DIR}/{MOVED}-index.htm": (200, _moved_index()),
        f"{FILER_DIR}/form40-f_htm.xml": (200, b"<xbrl/>"),
    }
    with _documents(routes, seen):
        got = sec_edgar.fetch_instance(LISTED_CIK, MOVED)
    assert (got.outcome, got.instance_name, got.filed_under) == (
        "answered",
        "form40-f_htm.xml",
        FILER_CIK,
    )
    assert [(kind, a.status) for kind, a in got.answers] == [
        ("index_json", 200),
        ("instance_listed_cik", 404),
        ("index_html", 200),
        ("instance", 200),
    ]
    # Every document of one fetch has its own name: the raw file merges on (accession, document),
    # and stage 2 reads the one called `instance`.
    assert len({kind for kind, _ in got.answers}) == len(got.answers)
    assert got.answers[-1][1].document.body == b"<xbrl/>"
    assert seen == [
        f"{LISTED_DIR}/index.json",
        f"{LISTED_DIR}/form40-f_htm.xml",
        f"{LISTED_DIR}/{MOVED}-index.htm",
        f"{FILER_DIR}/form40-f_htm.xml",
    ]


def test_an_html_index_that_already_named_the_instance_is_not_asked_again() -> None:
    seen: list[str] = []
    routes = {
        f"{LISTED_DIR}/index.json": (200, _index(("Financial_Report.xlsx", "9"))),
        f"{LISTED_DIR}/{MOVED}-index.htm": (200, _moved_index()),
        f"{FILER_DIR}/form40-f_htm.xml": (200, b"<xbrl/>"),
    }
    with _documents(routes, seen):
        got = sec_edgar.fetch_instance(LISTED_CIK, MOVED)
    assert (got.outcome, got.filed_under) == ("answered", FILER_CIK)
    assert [kind for kind, _ in got.answers] == [
        "index_json",
        "index_html",
        "instance_listed_cik",
        "instance",
    ]
    assert seen.count(f"{LISTED_DIR}/{MOVED}-index.htm") == 1


def test_a_404_under_the_filer_s_own_cik_is_absent_without_a_retry() -> None:
    """The page names the CIK we asked with: the file is genuinely missing, and no other directory
    is asked about."""
    seen: list[str] = []
    routes = {
        f"{FILER_DIR}/index.json": (200, _index(("form40-f_htm.xml", "1711377"))),
        f"{FILER_DIR}/{MOVED}-index.htm": (200, _moved_index()),
    }
    with _documents(routes, seen):
        got = sec_edgar.fetch_instance(FILER_CIK, MOVED)
    assert (got.outcome, got.filed_under) == ("absent", None)
    assert [kind for kind, _ in got.answers] == ["index_json", "instance", "index_html"]
    assert all(path.startswith(FILER_DIR) for path in seen)


def test_a_404_under_the_filer_too_is_absent() -> None:
    routes = {
        f"{LISTED_DIR}/index.json": (200, _index(("form40-f_htm.xml", "1711377"))),
        f"{LISTED_DIR}/{MOVED}-index.htm": (200, _moved_index()),
    }
    with _documents(routes, []):
        got = sec_edgar.fetch_instance(LISTED_CIK, MOVED)
    assert (got.outcome, got.filed_under) == ("absent", FILER_CIK)
    assert [(kind, a.status) for kind, a in got.answers][-1] == ("instance", 404)


def test_a_refused_index_raises_rather_than_reading_as_absent() -> None:
    routes = {f"{DIRECTORY}/index.json": (503, b"")}
    with _documents(routes, []), pytest.raises(sec_edgar.SecRefused):
        sec_edgar.fetch_instance(CIK, ACCESSION)


def test_a_body_over_the_bound_is_not_read_by_its_declared_length_or_while_streaming() -> None:
    def chunked() -> Iterator[bytes]:
        yield b"x" * 8
        yield b"y" * 8

    routes = {
        "/declared": httpx.Response(200, content=b"z" * 20),
        "/chunked": httpx.Response(200, content=chunked()),
        "/small": (200, b"tiny"),
    }
    with _documents(routes, []):
        declared = sec_edgar.fetch("https://www.sec.gov/declared", provider="sec", max_bytes=10)
        streamed = sec_edgar.fetch("https://www.sec.gov/chunked", provider="sec", max_bytes=10)
        small = sec_edgar.fetch("https://www.sec.gov/small", provider="sec", max_bytes=10)
    assert declared.too_large and declared.document.body == b""
    assert streamed.too_large and streamed.document.body == b""
    assert not small.too_large and small.document.body == b"tiny"


def test_filing_documents_are_named_on_the_www_host() -> None:
    assert (
        sec_edgar.filing_index_url(CIK, ACCESSION) == f"https://www.sec.gov{DIRECTORY}/index.json"
    )
    assert (
        sec_edgar.filing_index_html_url(CIK, ACCESSION)
        == f"https://www.sec.gov{DIRECTORY}/{ACCESSION}-index.htm"
    )
    assert sec_edgar.filing_document_url(CIK, ACCESSION, "a.xml").endswith(f"{DIRECTORY}/a.xml")
