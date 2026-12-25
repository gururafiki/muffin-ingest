"""Brazil's CVM: its yearly files, which company is ours, and what its two hosts answer.

The files are CVM's own of 2026-12-25 cut to five companies (tests/fixtures/capture.md, `cvm`).
"""

from __future__ import annotations

import io
import zipfile
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest

from muffin_ingest.facets import cvm as fc
from muffin_ingest.facets.hkex import Filer
from muffin_ingest.providers import cvm

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "cvm"
INDEX = (FIXTURES / "dfp_cia_aberta_2025.zip").read_bytes()
REGISTERS = [
    fc.parse_register((FIXTURES / f"fca_cia_aberta_{year}.zip").read_bytes(), year)
    for year in (2026, 2025)
]
WEG, AXIA, CSN, BTG, BRASILAGRO = "005410", "002437", "004030", "022616", "020036"


# ── The yearly files ───────────────────────────────────────────────────────────────────────────


def test_the_index_gives_the_newest_version_of_each_year_s_report() -> None:
    reports = {r.code: r for r in fc.parse_index(INDEX, 2025)}
    assert set(reports) == {WEG, AXIA, CSN, BTG, BRASILAGRO}
    assert reports[WEG] == fc.Report("154872", WEG, date(2025, 12, 31), 1, date(2026, 2, 25))
    # BTG filed its 2025 statements twice.
    assert (reports[BTG].document, reports[BTG].version) == ("155648", 2)
    # A year ending in June belongs to the year it ends in.
    assert reports[BRASILAGRO].ending == date(2025, 6, 30)


def test_the_register_names_a_company_by_its_tickers() -> None:
    assert REGISTERS[0]["WEGE3"] == WEG
    # Typed in the ticker's place: BTG's zeros and CSN's own CVM code.
    assert not {"000000", "4030"} & set(REGISTERS[0])


def test_each_line_finds_its_company() -> None:
    named = {"CSNA3": CSN}
    found = fc.filer_codes(["WEGE3", "AXIA6", "CSNA3", "HGLG11"], REGISTERS, named)
    # AXIA6 is a class the register no longer lists, beside AXIA3 and AXIA7; HGLG11 is a fund.
    assert found == {"WEGE3": WEG, "AXIA6": AXIA, "CSNA3": CSN}


def test_a_root_two_companies_share_names_neither() -> None:
    registers = [{"ABCB4": "000001"}, {"ABCB3": "000002"}]
    assert fc.filer_codes(["ABCB11"], registers, {}) == {}
    # The newest register decides a ticker that moved.
    assert fc.filer_codes(["ABCB4"], [{"ABCB4": "3"}, {"ABCB4": "4"}], {}) == {"ABCB4": "3"}


def test_a_filing_row_never_carries_what_reading_it_found() -> None:
    reports = fc.parse_index(INDEX, 2025)
    rows = fc.filing_rows(reports, {WEG: Filer(WEG, ("s1", "s2"))})
    assert [r["security_id"] for r in rows] == ["s1", "s2"]
    assert rows[0] == {
        "security_id": "s1",
        "accession_number": "154872",
        "report_type": "DFP",
        "report_date": "2025-12-31",
        "filing_date": "2026-02-25",
        "report_url": "https://www.rad.cvm.gov.br/ENETCONSULTA/frmDownloadDocumento.aspx"
        "?CodigoInstituicao=1&NumeroSequencialDocumento=154872",
        "source_code": "cvm",
        "is_xbrl": False,
    }


# ── The two hosts ──────────────────────────────────────────────────────────────────────────────


def a_zip() -> bytes:
    body = io.BytesIO()
    with zipfile.ZipFile(body, "w") as archive:
        archive.writestr("x", "y")
    return body.getvalue()


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """What the hosts answer, by the end of the address; every request asked is kept."""
    state: dict[str, Any] = {"answers": {}, "asked": []}

    def handle(request: httpx.Request) -> httpx.Response:
        state["asked"].append(str(request.url))
        for end, (status, body) in state["answers"].items():
            if str(request.url).endswith(end):
                return httpx.Response(status, content=body)
        return httpx.Response(404)

    client = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(handle), **kw)
    )
    monkeypatch.delenv("HTTP_CACHE_URL", raising=False)
    return state


def test_a_yearly_file_is_asked_for_by_form_and_year(served: dict[str, Any]) -> None:
    served["answers"]["dfp_cia_aberta_2025.zip"] = (200, a_zip())
    assert cvm.yearly("DFP", 2025).document.body == a_zip()
    assert served["asked"] == [
        "https://dados.cvm.gov.br/dados/CIA_ABERTA/DOC/DFP/DADOS/dfp_cia_aberta_2025.zip"
    ]
    # Next year's file does not exist until a company files for it.
    assert cvm.yearly("DFP", 2027).status == 404


def test_a_page_in_place_of_a_yearly_file_is_a_refusal(served: dict[str, Any]) -> None:
    served["answers"]["fca_cia_aberta_2026.zip"] = (200, b"<html>")
    with pytest.raises(cvm.CvmRefused):
        cvm.yearly("FCA", 2026)


def test_the_error_page_is_neither_a_report_nor_an_absence(served: dict[str, Any]) -> None:
    served["answers"]["=154872"] = (200, b"<html>Erro</html>")
    with pytest.raises(cvm.CvmNotReady) as raised:
        cvm.report("154872", max_bytes=10**6)
    assert raised.value.answer.document.body == b"<html>Erro</html>"


@pytest.mark.parametrize("status", [403, 429, 500, 503])
def test_any_other_status_is_a_refusal(served: dict[str, Any], status: int) -> None:
    served["answers"]["=1"] = (status, b"")
    with pytest.raises(cvm.CvmRefused):
        cvm.report("1", max_bytes=10**6)


def test_a_report_over_the_limit_is_not_read(served: dict[str, Any]) -> None:
    served["answers"]["=1"] = (200, a_zip())
    answer = cvm.report("1", max_bytes=10)
    assert answer.too_large and answer.document.body == b""


def test_the_two_hosts_have_a_place_each_in_the_cache(
    served: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HTTP_CACHE_URL", "http://http-cache:8080")
    served["answers"]["=1"] = (200, a_zip())
    answer = cvm.report("1", max_bytes=10**6)
    cvm.yearly("DFP", 2030)
    assert [u.split("/")[3] for u in served["asked"]] == ["cvm-docs", "cvm"]
    # What raw records is the address a reader opens.
    assert answer.document.url.startswith("https://www.rad.cvm.gov.br/ENETCONSULTA/")
