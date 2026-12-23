"""EDINET: the provider's answers, the code list, a day's list, an archive, and a report read.

The instance fixtures are three real FY2026 annual reports trimmed by `edinet_trim.py` to what
`read_report` reads (the root, units, the contexts kept facts use, the segment-note block, and
the numeric facts of anchorable contexts), and remain valid XBRL:
  - Yellow Hat (S100YC2P, JGAAP): a 報告セグメント group header with its 計, and goodwill tables
    under a heading naming the segments;
  - Makita (S100YH4M, IFRS): regions as its reportable segments, a footnote mentioning 地域, and
    a regional table whose cells carry an inline 「(うち:ドイツ)」;
  - Kanesou (S100YGWS): no subsidiaries, so a non-consolidated note and figures;
  - Resona (S100YDP3, captured 2026-11-29): a bank whose business lines are 業務粗利益, a total
    income, adding up to `GrossOperatingProfit` on `TotalOfReportableSegmentsAndOthersMember`;
  - Musashino Bank (S100YDFO, captured 2026-11-29): segment 経常収益 adding up to the segment
    total it tags (¥105,863 m), apart from its consolidated 経常収益 (¥105,684 m), and a
    151-character list of its other businesses before the FY2026 table.
  - Riken Technos (S100Y9PN, captured 2026-12-06): a business split it also TAGS on
    `OperatingSegmentsAxis`, equal to what the note reader stores;
  - Daiwa House (S100YAZ5, captured 2026-12-06): a tagged FY2026 split the reader places nothing
    for (it places the prior year), the defect the tagged-split check exists to name.
The trimmer keeps the two segment-total contexts since 2026-11-29. The two captured on 2026-12-06
were trimmed on the node to the undimensioned and `OperatingSegmentsAxis`-only contexts, their
numeric facts, the units and the note block; each reads the same as its full instance.
`edinet_day_2026-06-25.json` is that day's list trimmed to one document of each shape.
"""

from __future__ import annotations

import gzip
import html
import io
import json
import zipfile
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
import respx

from muffin_ingest.facets import edinet as fe
from muffin_ingest.facets import segment_note as sn
from muffin_ingest.facets import segments
from muffin_ingest.providers import edinet
from tests.unit import edinet_rules

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "edinet"
NOTE_RULES = edinet_rules.vocabulary().note


def instance(name: str) -> str:
    with gzip.open(FIXTURES / f"edinet_{name}.xbrl.gz", "rt", encoding="utf-8") as fh:
        return fh.read()


def split(r: fe.ReportRead, axis: str, end: str, metric: str = "revenue") -> dict[str, float]:
    return {
        f.member_code.removeprefix("edinet:"): f.value
        for f in r.note.facts
        if f.axis == f"edinet:{axis}"
        and f.metric_code == metric
        and f.period_ending == end
        and sn.role_of(f.member_code.removeprefix("edinet:"), NOTE_RULES) != "adjustment"
    }


# ── The provider ───────────────────────────────────────────────────────────────────────────────

GATEWAY_401 = (
    b'{"StatusCode": 401,"message": "Access denied due to invalid subscription key.Make sure to '
    b'provide a valid key for an active subscription."}'
)
NOT_FOUND = '{\r\n  "metadata": {\r\n    "title": "提出された書類を取得するためのAPI",\r\n    "status": "404",\r\n    "message": "Not Found"\r\n  }\r\n}'.encode()  # noqa: E501
BAD_REQUEST = b'{"metadata": {"status": "400", "message": "Bad Request"}}'


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (b"PK\x03\x04rest", ("zip", 200)),
        (GATEWAY_401, ("refused", 401)),
        (b'{"StatusCode": 429, "message": "Rate limit"}', ("throttled", 429)),
        (NOT_FOUND, ("absent", 404)),
        (BAD_REQUEST, ("refused", 400)),
        ((FIXTURES / "edinet_day_2026-06-25.json").read_bytes(), ("ok", 200)),
        (b"<html>gateway</html>", ("refused", 0)),
    ],
)
def test_every_answer_is_http_200_so_the_body_says_what_it_is(
    body: bytes, expected: tuple[str, int]
) -> None:
    """Measured 2026-11-27: a bad key, a missing document and a malformed date all answer HTTP 200,
    and only the body says which. A refusal is never an absence."""
    assert edinet.classify(body) == expected


def test_the_key_is_redacted_from_every_url_kept() -> None:
    url = "https://api.edinet-fsa.go.jp/api/v2/documents/S100Y9NX?type=1&Subscription-Key=abc123"
    assert edinet.redacted(url).endswith("Subscription-Key=REDACTED")


@respx.mock
def test_a_refusal_in_the_body_is_raised_and_an_absence_returned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("EDINET_API_KEY", "secret-key")
    monkeypatch.setenv("MUFFIN_USER_AGENT", "muffin-test/1.0 (ops@example.com)")
    monkeypatch.delenv("HTTP_CACHE_URL", raising=False)
    monkeypatch.delenv("EDINET_BASE_URL", raising=False)
    respx.get(url__regex=r".*/api/v2/documents/S100ZZZZ.*").mock(
        return_value=httpx.Response(200, content=NOT_FOUND)
    )
    respx.get(url__regex=r".*/api/v2/documents/S100Y9NX.*").mock(
        return_value=httpx.Response(200, content=GATEWAY_401)
    )
    absent = edinet.document("S100ZZZZ")
    assert absent.status == 404
    assert "secret-key" not in absent.document.url
    assert absent.document.url.endswith("Subscription-Key=REDACTED")
    with pytest.raises(edinet.EdinetRefused) as refused:
        edinet.document("S100Y9NX")
    assert refused.value.status == 401
    assert "secret-key" not in str(refused.value)


# ── The code list ──────────────────────────────────────────────────────────────────────────────

CODE_LIST_HEADER = (
    "ＥＤＩＮＥＴコード,提出者種別,上場区分,連結の有無,資本金,決算日,提出者名,提出者名（英字）,"
    "提出者名（ヨミ）,所在地,提出者業種,証券コード,提出者法人番号"
)


def code_list_zip(*rows: str) -> bytes:
    text = "\r\n".join(["ダウンロード実行日,2026年11月27日現在,件数,4件", CODE_LIST_HEADER, *rows])
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("EdinetcodeDlInfo.csv", text.encode("cp932"))
    return buf.getvalue()


def test_the_code_list_maps_a_local_code_to_its_filer() -> None:
    """The securities code is the local code plus a check digit, and the local code can hold a
    letter (`409A0`). A filer with no securities code is unlisted and skipped."""
    archive = code_list_zip(
        "E02144,内国法人・組合,上場,有,635401,3月31日,トヨタ自動車株式会社,TOYOTA,ト,愛知,輸送用機器,72030,1180301018771",
        "E39999,内国法人・組合,上場,有,1,3月31日,新規上場株式会社,NEW,シ,東京,情報・通信業,409A0,1",
        "E00001,内国法人・組合,非上場,無,1,3月31日,非上場株式会社,PRIVATE,ヒ,東京,サービス業,,2",
    )
    found = fe.code_list(archive)
    assert set(found) == {"7203", "409A"}
    assert found["7203"] == fe.Filer("E02144", "7203", "トヨタ自動車株式会社")


def test_a_code_list_with_another_header_is_refused() -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("EdinetcodeDlInfo.csv", "a,b\r\nc,d\r\n1,2".encode("cp932"))
    with pytest.raises(ValueError, match="unknown header"):
        fe.code_list(buf.getvalue())


# ── A day's list ───────────────────────────────────────────────────────────────────────────────


def test_a_day_s_list_names_only_the_annual_report_as_annual() -> None:
    day = fe.parse_day((FIXTURES / "edinet_day_2026-06-25.json").read_bytes())
    assert (day.status, day.count, len(day.listed)) == (200, 8, 8)
    annual = [d for d in day.listed if d.is_annual and not d.withdrawn]
    assert [(d.doc_id, d.edinet_code) for d in annual] == [("S100Y9NX", "E02367")]
    nintendo = annual[0]
    assert (nintendo.period_start, nintendo.period_end, nintendo.xbrl) == (
        "2025-04-01",
        "2026-03-31",
        True,
    )
    assert str(nintendo.filed) == "2026-06-25"
    # An amendment (130), a fund's report (ordinance 030) and a withdrawal are listed, not annual.
    by_id = {d.doc_id: d for d in day.listed}
    assert not by_id["S100YK3Q"].is_annual
    assert not by_id["S100YA3V"].is_annual
    assert by_id["S100YK9S"].withdrawn


def test_a_day_outside_the_window_states_404() -> None:
    old = b'{"metadata": {"title": "x", "status": "404", "message": "Not Found"}}'
    assert fe.parse_day(old) == fe.DayList(404, 0, ())


# ── An archive ─────────────────────────────────────────────────────────────────────────────────


def archive(entries: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        for name, body in entries.items():
            z.writestr(name, body)
    return buf.getvalue()


def test_the_report_s_instance_is_the_jpcrp_one_and_never_the_auditor_s() -> None:
    zipped = archive(
        {
            "XBRL/PublicDoc/jpaud-aar-cn-001_E02367-000_2026-03-31_01.xbrl": b"auditor",
            "XBRL/PublicDoc/jpcrp030000-asr-001_E02367-000_2026-03-31_01.xbrl": b"report",
        }
    )
    assert fe.instance_of(zipped) == b"report"
    assert fe.instance_of(archive({"XBRL/PublicDoc/readme.txt": b"x"})) is None


def test_an_instance_over_the_gate_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("XBRL/PublicDoc/jpcrp030000-asr.xbrl", b"x" * 100)
    monkeypatch.setattr(fe, "MAX_INSTANCE_BYTES", 10)
    with pytest.raises(fe.TooLarge):
        fe.instance_of(buf.getvalue())


# ── A report read ──────────────────────────────────────────────────────────────────────────────


def test_yellow_hat_s_segments_and_none_of_its_goodwill_tables() -> None:
    r = fe.read_report(instance("yellowhat-S100YC2P"), edinet_rules.vocabulary())
    assert r.block == "jpcrp_cor:NotesSegmentInformationEtcConsolidatedFinancialStatementsTextBlock"
    assert not r.nonconsolidated
    assert split(r, "報告セグメント", "2026-03-31") == {
        "カー用品・二輪用品等販売事業": 165_486e6,
        "賃貸不動産事業": 5_793e6,
        "その他": 0.0,
    }
    # Four goodwill and impairment tables under headings naming the segments are skipped.
    assert (r.note.tables, r.note.read, r.note.skipped_kind) == (6, 2, 4)
    assert not [f for f in r.note.facts if "償却" in f.member_code or "残高" in f.member_code]


def test_makita_s_regions_as_segments_beside_its_regional_table() -> None:
    """Makita's reportable segments ARE regions; its regional table states revenue by customer
    location, a different split of the same 777,600 百万円. Both are read, each on its own axis."""
    r = fe.read_report(instance("makita-S100YH4M"), edinet_rules.vocabulary())
    assert split(r, "報告セグメント", "2026-03-31") == {
        "日本": 151_458e6,
        "欧州": 393_338e6,
        "北米": 81_633e6,
        "アジア": 34_333e6,
        "その他": 116_838e6,
    }
    assert split(r, "地域", "2026-03-31") == {
        "日本": 132_136e6,
        "欧州": 390_110e6,
        "北米": 78_662e6,
        "アジア": 47_730e6,
        "その他": 128_963e6,
    }
    assert sum(split(r, "製品及びサービス", "2026-03-31").values()) == 777_600e6
    # Profit does not reconcile (adjustments), so it takes revenue's split unreconciled.
    profit = [
        f
        for f in r.note.facts
        if f.metric_code == "operating_income"
        and sn.role_of(f.member_code.removeprefix("edinet:"), NOTE_RULES) != "adjustment"
    ]
    assert profit and all(f.partition_id == 1 and f.reconciled_to is None for f in profit)


def test_a_company_without_subsidiaries_anchors_on_its_own_figures() -> None:
    r = fe.read_report(instance("kanesou-S100YGWS"), edinet_rules.vocabulary())
    assert r.nonconsolidated
    assert split(r, "製品及びサービス", "2026-03-31") == {
        "鋳鉄器材": 2_323_377e3,
        "スチール機材": 1_173_437e3,
        "製作金物": 4_292_511e3,
        "その他": 583_827e3,
    }


def test_a_consolidated_note_never_anchors_on_a_non_consolidated_figure() -> None:
    """Kanesou's block relabelled consolidated: its figures are all non-consolidated, so nothing
    anchors and nothing is read."""
    x = instance("kanesou-S100YGWS").replace(
        "NotesSegmentInformationEtcFinancialStatementsTextBlock",
        "NotesSegmentInformationEtcConsolidatedFinancialStatementsTextBlock",
    )
    r = fe.read_report(x, edinet_rules.vocabulary())
    assert not r.nonconsolidated and r.note.facts == []


def test_a_bank_s_split_is_its_total_income_anchored_on_the_segment_total_it_tags() -> None:
    """Resona states its business groups as 業務粗利益, and no consolidated figure it tags is
    their sum; it tags their total on the segment-total context, as `GrossOperatingProfit`. The
    split is total income (the user's decision of 2026-11-27), never revenue, and reconciles to
    that tagged total. 市場部門 lost money in both years and stays a member, as filed."""
    r = fe.read_report(instance("resona-S100YDP3"), edinet_rules.vocabulary())
    assert split(r, "報告セグメント", "2026-03-31", "total_income") == {
        "個人部門": 410_576e6,
        "法人部門": 485_453e6,
        "市場部門": -82_804e6,
        "その他": 3_402e6,
    }
    assert sum(split(r, "報告セグメント", "2025-03-31", "total_income").values()) == 692_107e6
    income = [f for f in r.note.facts if f.metric_code == "total_income"]
    assert income and all(f.partition_id == 1 for f in income)
    assert {f.reconciled_to for f in income} == {692_107e6, 816_627e6}
    assert not [f for f in r.note.facts if f.metric_code == "revenue"]


def test_without_the_segment_total_a_bank_s_split_places_nothing() -> None:
    """The same report with its segment-total contexts renamed: nothing consolidated adds up to the
    split, so nothing is placed, which is what the reader did before 2026-11-29."""
    x = instance("resona-S100YDP3").replace(
        "TotalOfReportableSegmentsAndOthersMember", "SomethingElseMember"
    )
    r = fe.read_report(x, edinet_rules.vocabulary())
    assert not [f for f in r.note.facts if f.partition_id]


def test_segment_revenue_anchors_on_its_tagged_total_beside_consolidated_matches() -> None:
    """Musashino's external 経常収益 adds up to the segment total it tags (¥84,288 m, ¥105,863 m),
    which differs from its consolidated 経常収益 by items outside the segments. The table already
    matched its depreciation to a consolidated figure, so the fallback runs WITH the consolidated
    anchors: revenue reconciles to the segment total and depreciation keeps ¥3,980 m."""
    r = fe.read_report(instance("musashino-S100YDFO"), edinet_rules.vocabulary())
    assert split(r, "報告セグメント", "2026-03-31") == {
        "銀行業": 91_255e6,
        "リース業": 11_687e6,
        "信用保証業": 912e6,
        "その他": 2_006e6,
    }
    revenue = [
        f for f in r.note.facts
        if f.metric_code == "revenue" and f.axis == "edinet:報告セグメント"
    ]  # fmt: skip
    assert {f.reconciled_to for f in revenue} == {84_288e6, 105_863e6}
    # Its services add up to the consolidated 経常収益, `OrdinaryIncomeBNK` (2026-12-23).
    assert split(r, "製品及びサービス", "2026-03-31") == {
        "貸出業務": 54_234e6,
        "有価証券投資業務": 25_572e6,
        "リース業務": 11_687e6,
        "その他": 14_189e6,
    }
    depreciation = [
        f for f in r.note.facts
        if f.metric_code == "depreciation" and f.period_ending == "2025-03-31"
    ]  # fmt: skip
    assert depreciation and {f.reconciled_to for f in depreciation} == {3_980e6}


def test_a_line_longer_than_a_heading_is_prose_and_names_no_kind() -> None:
    """Musashino's FY2026 table follows a 151-character list of its businesses ending
    「…地域商社業務、…」. Read as a heading, its 地域 made the business table geography, refused for
    naming no place; bounded at `MAX_HEADING`, the table keeps the business kind before it."""
    r = fe.read_report(instance("musashino-S100YDFO"), edinet_rules.vocabulary())
    assert r.note.no_kind == 0
    assert split(r, "地域", "2026-03-31") == {}
    unbounded = fe.build_vocabulary(
        [(rule, pattern, role) for rule, pattern, role, _ in sorted(
            edinet_rules.RULES, key=lambda r: (r[0], -r[3], r[1]))],
        edinet_rules.AXES,
        1,
    )  # fmt: skip
    note = replace(unbounded.note, max_heading=0)
    r = fe.read_report(instance("musashino-S100YDFO"), replace(unbounded, note=note))
    # Since 2026-12-12 a second rule keeps it business too: its header names 報告セグメント
    # (`segment_note._names_segments`). The bound is proven on a table whose header does not, in
    # `test_segment_note.py`.
    assert split(r, "報告セグメント", "2026-03-31")


def _context(cid: str, *members: tuple[str, str]) -> str:
    dims = "".join(
        f'<xbrldi:explicitMember dimension="{axis}">{member}</xbrldi:explicitMember>'
        for axis, member in members
    )
    period = (
        "<xbrli:startDate>2025-04-01</xbrli:startDate><xbrli:endDate>2026-03-31</xbrli:endDate>"
    )
    scenario = f"<xbrli:scenario>{dims}</xbrli:scenario>" if dims else ""
    return f'<xbrli:context id="{cid}"><xbrli:entity/><xbrli:period>{period}</xbrli:period>{scenario}</xbrli:context>'  # noqa: E501


def test_only_a_one_dimension_segment_total_context_anchors() -> None:
    """A segment total, never a segment, and never a segment total crossed with another axis."""
    segments_axis = "jpcrp_cor:OperatingSegmentsAxis"
    x = "".join([
        '<xbrli:xbrl xmlns:xbrli="x" xmlns:xbrldi="y">',
        _context("T", (segments_axis, "jpcrp_cor:ReportableSegmentsMember")),
        _context("O", (segments_axis, "jpcrp_cor:TotalOfReportableSegmentsAndOthersMember")),
        _context("S", (segments_axis, "x:BankingReportableSegmentMember")),
        _context("E", (segments_axis, "jpcrp_cor:ReportableSegmentsMember"),
                 ("jppfs_cor:ComponentsOfEquityAxis", "jppfs_cor:CapitalStockMember")),
        _context("C"),
        "</xbrli:xbrl>",
    ])  # fmt: skip
    assert set(fe.segment_total_contexts(x, nonconsolidated=False)) == {"T", "O"}
    assert set(fe.anchor_contexts(x, nonconsolidated=False)) == {"C"}


REVENUE = "jpcrp_cor:RevenuesUSGAAPSummaryOfBusinessResults"
NOTES = "jpcrp_cor:NotesToConsolidatedFinancialStatementsUSGAAPTextBlock"
#: A full-width full stop, which コマツ sets after a note's number (`24`, the stop, the title).
STOP = "\uff0e"


def _usgaap_instance(notes: str) -> str:
    """A US GAAP filer's instance as コマツ files one (S100YD25): its revenue tagged only in the
    summary of business results, its notes as ONE block."""
    period = (
        "<xbrli:startDate>2025-04-01</xbrli:startDate><xbrli:endDate>2026-03-31</xbrli:endDate>"
    )
    return "".join([
        '<xbrli:xbrl xmlns:xbrli="x" xmlns:jpcrp_cor="j">',
        f'<xbrli:context id="CurrentYearDuration"><xbrli:entity/><xbrli:period>{period}'
        "</xbrli:period></xbrli:context>",
        '<xbrli:unit id="JPY"><xbrli:measure>iso4217:JPY</xbrli:measure></xbrli:unit>',
        f'<{REVENUE} contextRef="CurrentYearDuration" unitRef="JPY" decimals="-6">',
        f"4132751000000</{REVENUE}>",
        f'<{NOTES} contextRef="CurrentYearDuration">',
        html.escape(notes),
        f"</{NOTES}>",
        "</xbrli:xbrl>",
    ])  # fmt: skip


def _segment_table(heading: str, members: list[str], values: list[str]) -> str:
    cells = "".join(f"<td>{m}</td>" for m in members)
    figures = "".join(f"<td>{v}</td>" for v in values)
    return (
        f"<p>{heading}</p><p>(単位 百万円)</p><table><tr><td></td>{cells}<td>計</td></tr>"
        f"<tr><td>外部顧客に対する売上高</td>{figures}<td>4,132,751</td></tr></table>"
    )


KOMATSU_NOTES = "".join([
    f"<p>23{STOP}リース</p>",
    _segment_table("(2) 事業セグメント別のリース料", ["甲", "乙"], ["4,000,000", "132,751"]),
    f"<p>24{STOP}セグメント情報</p>",
    _segment_table("(1) 事業セグメント", ["建設機械・車両", "リテールファイナンス", "産業機械他"],
                   ["3,796,100", "100,520", "236,131"]),
    _segment_table("当連結会計年度における地域別セグメント情報は以下のとおりであります。",
                   ["日本", "米州", "その他の地域"], ["584,866", "1,892,207", "1,655,678"]),
    f"<p>25{STOP}後発事象</p>",
    _segment_table("製品及びサービス別の売上高", ["丙", "丁"], ["4,000,000", "132,751"]),
])  # fmt: skip


def test_a_us_gaap_filer_s_segment_note_is_a_section_of_its_notes_block() -> None:
    """コマツ, キヤノン and 富士フイルム file under US GAAP: no segment-note block, their notes as
    one block, the segment note a numbered section of it. Read from its heading to the next note's,
    anchored on the revenue the summary of business results tags. The tables before it (a lease
    note) and after it (the next note) are not its, though each adds up to the revenue too."""
    r = fe.read_report(_usgaap_instance(KOMATSU_NOTES), edinet_rules.vocabulary())
    assert r.block == NOTES
    assert split(r, "報告セグメント", "2026-03-31") == {
        "建設機械・車両": 3_796_100_000_000.0,
        "リテールファイナンス": 100_520_000_000.0,
        "産業機械他": 236_131_000_000.0,
    }
    assert split(r, "地域", "2026-03-31") == {
        "日本": 584_866_000_000.0,
        "米州": 1_892_207_000_000.0,
        "その他の地域": 1_655_678_000_000.0,
    }
    members = {f.member_code for f in r.note.facts}
    assert not members & {"edinet:甲", "edinet:乙", "edinet:丙", "edinet:丁"}
    assert split(r, "製品及びサービス", "2026-03-31") == {}
    # キヤノン introduces its segments with a sentence naming no kind but セグメント情報.
    canon = KOMATSU_NOTES.replace(
        "(1) 事業セグメント", "当連結会計年度におけるセグメント情報は以下のとおりであります。"
    )
    r = fe.read_report(_usgaap_instance(canon), edinet_rules.vocabulary())
    assert set(split(r, "報告セグメント", "2026-03-31")) == {
        "建設機械・車両",
        "リテールファイナンス",
        "産業機械他",
    }
    # A notes block with no segment note is no note.
    no_note = KOMATSU_NOTES.replace(f"24{STOP}セグメント情報", f"24{STOP}金融商品")
    assert fe.read_report(_usgaap_instance(no_note), edinet_rules.vocabulary()).block is None


#: オムロン letters its notes with full-width capitals (W, X, Y) and a full-width space.
W, X, Y, SPACE = "\uff37", "\uff38", "\uff39", "\u3000"

OMRON_NOTES = "".join([
    f"<p>{W}{SPACE}構造改革費用</p>",
    _segment_table("報告セグメント別の構造改革費用", ["甲", "乙"], ["4,000,000", "132,751"]),
    f"<p>{X}{SPACE}セグメント情報</p>",
    _segment_table("【オペレーティング・セグメント情報】", ["IAB", "HCB", "SSB"],
                   ["3,796,100", "100,520", "236,131"]),
    f"<p>{Y}{SPACE}非継続事業</p>",
    _segment_table("製品別売上高", ["丙", "丁"], ["4,000,000", "132,751"]),
])  # fmt: skip


def test_a_us_gaap_filer_s_lettered_segment_note_runs_to_the_next_letter() -> None:
    """オムロン (E01755) letters its notes, X セグメント情報 then Y 非継続事業 (full-width), and
    heads its segment table 【オペレーティング・セグメント情報】. The tables of the notes before
    and after it add up to the revenue too, and are not its."""
    r = fe.read_report(_usgaap_instance(OMRON_NOTES), edinet_rules.vocabulary())
    assert r.block == NOTES
    assert split(r, "報告セグメント", "2026-03-31") == {
        "IAB": 3_796_100_000_000.0,
        "HCB": 100_520_000_000.0,
        "SSB": 236_131_000_000.0,
    }
    members = {f.member_code for f in r.note.facts}
    assert not members & {"edinet:甲", "edinet:乙", "edinet:丙", "edinet:丁"}
    assert split(r, "製品及びサービス", "2026-03-31") == {}


def test_a_report_with_no_note_reads_nothing() -> None:
    r = fe.read_report('<xbrli:xbrl xmlns:xbrli="x"></xbrli:xbrl>', edinet_rules.vocabulary())
    assert (r.block, r.note.facts) == (None, [])


# ── The vocabulary ─────────────────────────────────────────────────────────────────────────────


def test_an_empty_vocabulary_is_refused() -> None:
    with pytest.raises(segments.VocabularyEmpty):
        fe.build_vocabulary([("heading", "x", "business")], edinet_rules.AXES, 1)


def test_two_axes_for_one_kind_are_refused() -> None:
    rules = [(r, p, role) for r, p, role, _ in edinet_rules.RULES]
    with pytest.raises(ValueError, match="two edinet axes"):
        fe.build_vocabulary(rules, [*edinet_rules.AXES, ("business", "edinet:other")], 1)


def test_the_vocabulary_reads_its_rules_in_priority_order() -> None:
    """`RULES` orders a rule's rows by priority, highest first, and a label takes the first pattern
    it matches: capital expenditure must be tried before the bare 有形固定資産."""
    labels = [label.role for label in edinet_rules.vocabulary().note.labels]
    assert labels.index("capital_expenditure") < labels.index("long_lived_assets")
    assert json.dumps(fe.RULES).count("priority desc") == 1


# ── The tagged split, against what the note reader serves ─────────────────────────────────────


def served(r: fe.ReportRead, end: str) -> list[float]:
    return [
        f.value
        for f in r.note.facts
        if f.axis == "edinet:報告セグメント"
        and f.metric_code == "revenue"
        and f.period_ending == end
        and f.partition_id > 0
        and not f.parent_member
    ]


def test_the_tagged_split_is_the_one_the_note_reader_serves() -> None:
    """Riken Technos tags its four segments and its other segments in yen; the totals it tags beside
    them are not segments. The note states the same five in 百万円 (35, 25,693, 26,333, 36,474 and
    42,842), each within a rounding of the tag."""
    x = instance("riken-S100Y9PN")
    end, tagged = fe.tagged_business_split(x)
    assert end == "2026-03-31"
    assert sorted(tagged.values()) == [
        34_682_000,
        25_692_831_000,
        26_333_209_000,
        36_474_347_000,
        42_842_310_000,
    ]
    assert not set(tagged) & fe.TAGGED_NOT_A_SEGMENT
    r = fe.read_report(x, edinet_rules.vocabulary())
    assert fe.compare_business_split(tagged, served(r, end)) == fe.SplitAgreement("agree", 5, 5, 0)


def test_daiwa_house_s_current_year_is_read_past_a_piece_of_its_footnote() -> None:
    """Daiwa House tags its FY2026 split. The reader placed FY2025 and not FY2026: a piece of the
    footnote under FY2025's table (「、のれんの償却額等」) read as a goodwill heading and skipped
    FY2026's table, and the check called the year `missing`. Both years are placed now, and the
    tagged split agrees with the one served."""
    x = instance("daiwahouse-S100YAZ5")
    end, tagged = fe.tagged_business_split(x)
    assert end == "2026-03-31" and len(tagged) == 7
    r = fe.read_report(x, edinet_rules.vocabulary())
    assert served(r, "2025-03-31") and served(r, end)
    assert fe.compare_business_split(tagged, served(r, end)).verdict == "agree"


def tagged_instance(*facts: tuple[str, str, str, float]) -> str:
    """A minimal instance: (member, start, end, yen) per `RevenuesFromExternalCustomers` fact on
    `OperatingSegmentsAxis`, a standard member in `jpcrp_cor`, a filer's in its own namespace."""
    contexts, values = [], []
    for i, (member, start, end, value) in enumerate(facts):
        ns = "jpcrp_cor" if member in fe.TAGGED_NOT_A_SEGMENT else "jpcrp030000-asr_E99999-000"
        contexts.append(
            f'<xbrli:context id="c{i}"><xbrli:entity><xbrli:identifier scheme="x">E99999-000'
            f"</xbrli:identifier></xbrli:entity><xbrli:period><xbrli:startDate>{start}"
            f"</xbrli:startDate><xbrli:endDate>{end}</xbrli:endDate></xbrli:period>"
            f'<xbrli:scenario><xbrldi:explicitMember dimension="jpcrp_cor:OperatingSegmentsAxis">'
            f"{ns}:{member}</xbrldi:explicitMember></xbrli:scenario></xbrli:context>"
        )
        values.append(
            f'<jpcrp_cor:RevenuesFromExternalCustomers contextRef="c{i}" unitRef="JPY" '
            f'decimals="-6">{value:.0f}</jpcrp_cor:RevenuesFromExternalCustomers>'
        )
    unit = '<xbrli:unit id="JPY"><xbrli:measure>iso4217:JPY</xbrli:measure></xbrli:unit>'
    return "<xbrli:xbrl>" + "".join(contexts) + unit + "".join(values) + "</xbrli:xbrl>"


YEAR = ("2025-04-01", "2026-03-31")


def test_a_segment_and_the_totals_beside_it_is_one_segment_and_nothing_to_compare() -> None:
    """A single-segment company tags its segment beside the two totals. Counted as three segments
    it would be compared, and reported missing every day, since one segment is no split."""
    x = tagged_instance(
        ("ChemicalsMember", *YEAR, 5e9),
        ("ReportableSegmentsMember", *YEAR, 5e9),
        ("TotalOfReportableSegmentsAndOthersMember", *YEAR, 5e9),
        ("ReconcilingItemsMember", *YEAR, -1e8),
    )
    assert fe.tagged_business_split(x) == (None, {})


def test_the_split_is_the_newest_annual_one_and_never_a_quarter() -> None:
    x = tagged_instance(
        ("ChemicalsMember", "2024-04-01", "2025-03-31", 4e9),
        ("MetalsMember", "2024-04-01", "2025-03-31", 3e9),
        ("ChemicalsMember", *YEAR, 5e9),
        ("MetalsMember", *YEAR, 2e9),
        ("ChemicalsMember", "2026-04-01", "2026-06-30", 1e9),
        ("MetalsMember", "2026-04-01", "2026-06-30", 1e9),
    )
    end, tagged = fe.tagged_business_split(x)
    assert (end, tagged) == ("2026-03-31", {"ChemicalsMember": 5e9, "MetalsMember": 2e9})


@pytest.mark.parametrize(
    ("stored", "verdict", "unmatched"),
    [
        ([10e9, 5e9], "agree", 0),
        ([10e9 + 0.6e6, 5e9 - 0.4e6], "agree", 0),  # a 百万円 table rounds each cell
        ([10e9 + 2e6, 5e9], "disagree", 1),
        ([10e9, 5e9, 15e9], "disagree", 1),  # the table's 合計 stored as a segment
        ([10e9, 5e9, 0.0], "agree", 0),  # a zero line, as Yellow Hat's その他
        ([10e9, 10e9], "disagree", 1),  # one tagged line cannot stand for two stored ones
        ([], "missing", 0),
    ],
)
def test_a_stored_split_agrees_only_line_for_line(
    stored: list[float], verdict: str, unmatched: int
) -> None:
    agreement = fe.compare_business_split({"A": 10e9, "B": 5e9}, stored)
    assert (agreement.verdict, agreement.unmatched) == (verdict, unmatched)


def test_a_tagged_parent_beside_its_children_is_left_over_and_still_agrees() -> None:
    """Kyushu FG tags "Total Bank" beside the banks it totals; the served split is the children."""
    tagged = {"BankA": 6e9, "BankB": 4e9, "TotalBank": 10e9, "Other": 1e9}
    assert fe.compare_business_split(tagged, [6e9, 4e9, 1e9]).verdict == "agree"


def test_the_served_split_is_partition_one_the_only_one_a_page_shows() -> None:
    """`security_segment_current` serves partition 1; a 連結財務諸表計上額 column placed alone in
    partition 2 is no served line, and comparing it named 14 reports wrongly on 2026-12-06."""
    assert "g.partition_id = 1" in fe.SERVED_BUSINESS_SPLIT
    assert "partition_id > 0" not in fe.SERVED_BUSINESS_SPLIT


def test_the_other_column_beside_the_reportable_segments_is_no_disagreement() -> None:
    """E03176 tags its two reportable segments; we serve them, to the yen, beside the その他 column
    the tags do not state. Any other unmatched line still disagrees."""
    tagged = {"Domestic": 61_126e6, "Global": 9_101e6}
    stored = [61_126e6, 9_101e6, 3_482e6]
    assert fe.compare_business_split(tagged, stored).verdict == "disagree"
    assert fe.compare_business_split(tagged, stored, residual=[3_482e6]).verdict == "agree"
    wrong = [61_126e6, 9_000e6, 3_482e6]
    assert fe.compare_business_split(tagged, wrong, residual=[3_482e6]).verdict == "disagree"
    assert fe.RESIDUAL.match("edinet:その他") and fe.RESIDUAL.match("edinet:その他(注)")
    assert not fe.RESIDUAL.match("edinet:国内事業")
    assert "g.member_code" in fe.SERVED_BUSINESS_SPLIT


def test_a_bank_served_as_total_income_is_another_measure_not_missing() -> None:
    tagged = {"Retail": 6e9, "Corporate": 4e9}
    assert fe.compare_business_split(tagged, [], total_income=True).verdict == "other"
    assert fe.compare_business_split({"Only": 6e9}, [6e9]).verdict == "untagged"


# ── The catalogue, the queries and raw ─────────────────────────────────────────────────────────


def _answer(body: bytes, status: int = 200, too_large: bool = False) -> edinet.Answer:
    from datetime import UTC, datetime

    from muffin_ingest.providers.documents import Document

    return edinet.Answer(
        Document("http://http-cache:8080/edinet/x?Subscription-Key=REDACTED", body, "x",
                 datetime(2026, 11, 27, tzinfo=UTC)),
        status,
        too_large,
    )  # fmt: skip


def _listed(**given: object) -> fe.Listed:
    base: dict[str, object] = {
        "doc_id": "S1", "edinet_code": "E1", "doc_type": "120", "ordinance": "010",
        "form": "030000", "period_start": "2025-04-01", "period_end": "2026-03-31",
        "submitted": "2026-06-25 15:00", "withdrawn": False, "xbrl": True,
    }  # fmt: skip
    return fe.Listed(**{**base, **given})  # type: ignore[arg-type]


def test_a_day_s_catalogue_keeps_reports_and_amendments_and_names_withdrawals() -> None:
    """Annual reports of every ordinance and their amendments are kept, as EDINET lists them (the
    filing function picks the companies' reports); a withdrawal names its document by id alone."""
    day = fe.parse_day((FIXTURES / "edinet_day_2026-06-25.json").read_bytes())
    found = fe.document_rows(day.listed, listed_on="2026-06-25")
    kinds = sorted((r["doc_type_code"], r["ordinance_code"], r["form_code"]) for r in found.rows)
    assert kinds == [
        ("120", "010", "030000"), ("120", "030", "07A000"), ("120", "030", "07C000"),
        ("130", "010", "030001"),
    ]  # fmt: skip
    assert (found.withdrawn, found.incomplete) == (["S100YK9S"], 0)
    amendment = next(r for r in found.rows if r["doc_type_code"] == "130")
    assert (amendment["doc_id"], amendment["parent_doc_id"], amendment["sec_code"]) == (
        "S100YK3Q", "S100YGKQ", "21140",
    )  # fmt: skip
    assert amendment["filed_on"] == "2026-06-25"
    assert all(r["listed_on"] == "2026-06-25" and r["source_code"] == "edinet" for r in found.rows)


def test_an_entry_without_a_filer_or_a_day_is_counted_and_not_kept() -> None:
    found = fe.document_rows(
        [_listed(edinet_code=""), _listed(doc_id="S2", submitted=None), _listed(doc_type="350")],
        listed_on="2026-06-25",
    )
    assert (found.rows, found.withdrawn, found.incomplete) == ([], [], 2)


def test_a_withdrawn_entry_that_keeps_its_filer_is_a_row_marked_withdrawn() -> None:
    found = fe.document_rows([_listed(withdrawn=True)], listed_on="2026-06-25")
    assert [r["withdrawn"] for r in found.rows] == [True] and found.withdrawn == []


def test_an_archive_s_outcome_is_read_from_its_body() -> None:
    """EDINET answers HTTP 200 for everything, so the outcome is the body's: a ZIP, its 404, or
    something else, which is asked again rather than taken for an absence."""
    assert fe.archive_outcome(_answer(b"PK\x03\x04")) == "answered"
    assert fe.archive_outcome(_answer(b'{"metadata": {"status": "404"}}', 404)) == "absent"
    assert fe.archive_outcome(_answer(b"", too_large=True)) == "too_large"
    assert fe.archive_outcome(_answer(b'{"metadata": {"status": "200"}}')) == "not_zip"
    assert fe.day_outcome(_answer(b"{}", 404)) == "absent"
    assert fe.day_outcome(_answer(b"{}")) == "answered"


def test_the_newest_finished_fetch_is_held_and_only_an_answered_one_has_a_body() -> None:
    rows = [
        {"document": "archive", "accession": "S1", "outcome": "not_zip",
         "fetched_at": "2026-11-27T02:00", "run_id": "r2", "body": b"junk"},
        {"document": "archive", "accession": "S1", "outcome": "answered",
         "fetched_at": "2026-11-27T01:00", "run_id": "r1", "body": b"PK1"},
        {"document": "archive", "accession": "S2", "outcome": "absent",
         "fetched_at": "2026-11-27T03:00", "run_id": "r3", "body": b"{}"},
    ]  # fmt: skip
    held = fe.held_archive(rows, "S1")
    assert held == fe.Held("not_zip", "2026-11-27T02:00", "r2")
    assert fe.archive_body(rows, held) is None
    first = fe.Held("answered", "2026-11-27T01:00", "r1")
    assert fe.archive_body(rows, first) == b"PK1"
    assert fe.held_archive(rows, "S3") is None


def test_a_held_day_is_its_newest_answered_list_and_never_an_absence() -> None:
    rows = [
        {"document": "day", "outcome": "answered", "fetched_at": "2026-11-20", "body": b"old"},
        {"document": "day", "outcome": "answered", "fetched_at": "2026-11-21", "body": b"new"},
        {"document": "day", "outcome": "absent", "fetched_at": "2026-11-22", "body": b"{}"},
    ]
    held = fe.held_day(rows)
    assert held is not None and held["body"] == b"new"
    assert fe.held_day(rows[2:]) is None


class _Cursor:
    def __init__(self, sent: list[tuple[str, tuple[object, ...]]]) -> None:
        self.sent = sent

    def __enter__(self) -> _Cursor:
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, sql: str, params: tuple[object, ...] = ()) -> None:
        self.sent.append((sql, params))

    def fetchone(self) -> tuple[int, int, int]:
        return (3, 1, 2)


class _Conn:
    def __init__(self) -> None:
        self.sent: list[tuple[str, tuple[object, ...]]] = []

    def cursor(self) -> _Cursor:
        return _Cursor(self.sent)


def test_filing_none_asks_for_every_filer_and_an_empty_list_asks_nothing() -> None:
    """NULL files every mapped filer's reports; an empty list must not become NULL, which would
    turn "nothing changed today" into a pass over the whole catalogue."""
    conn = _Conn()
    assert fe.file_filings(conn, []) == fe.Filed(0, 0, 0) and conn.sent == []
    assert fe.file_filings(conn, None) == fe.Filed(3, 1, 2)
    assert fe.file_filings(conn, ["E1"]) == fe.Filed(3, 1, 2)
    assert [p for _, p in conn.sent] == [(None,), (["E1"],)]


def test_the_queries_read_the_regulator_s_own_parser_version_and_form() -> None:
    for sql in (fe.FILINGS, fe.DUE_BY_FILER, fe.UNREAD):
        assert "p.regulator = 'edinet'" in sql and "'有価証券報告書'" in sql
    assert "source_code = 'edinet'" in fe.FILERS
