"""CNINFO's side of the China segment lane: the search answer, the stock lists, which report is
which, what raw holds, and what retention may drop. Over a captured answer where one exists."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from muffin_ingest.facets import cn_pdf
from muffin_ingest.facets import cninfo as cn
from muffin_ingest.facets.segments import SegmentFact
from muffin_ingest.providers import cninfo

FIXTURES = Path(__file__).parent.parent / "fixtures"


def test_a_captured_search_answer_names_each_report_by_its_public_link() -> None:
    """China Yangtze Power's first page, captured 2026-11-15: 30 announcements of 61, so the page is
    the newest 30 (the rest is the deferred widening). Every link is on the STATIC host: a stored
    bare path would render as a dead link and nothing downstream could tell."""
    body = (FIXTURES / "cninfo_announcements_600900.json").read_bytes()
    found = cn.parse_announcements(body)
    assert len(found) == 30
    assert all(a.url.startswith("https://static.cninfo.com.cn/finalpage/") for a in found)
    # The category also lists six `主要财务指标` data files (`.js`), under a title `classify`
    # reads as a full report: they are filed, and never fetched.
    data_files = [a for a in found if not a.url.endswith(".PDF")]
    assert len(data_files) == 6 and all(a.url.endswith(".js") for a in data_files)
    assert all(a.kind == "full" and not a.is_report for a in data_files)
    assert sum(a.is_report for a in found) == sum(a.kind == "full" for a in found) - 6
    newest = next(a for a in found if a.title == "长江电力2025年年度报告")
    assert newest.kind == "full"
    # CNINFO STAMPS BEIJING MIDNIGHT, so 30 April arrives as 16:00 UTC on the 29th; the edge
    # stored the UTC date, the day before the one the report's own link is filed under.
    assert newest.date == "2026-04-30"
    assert f"/{newest.date}/" in newest.url
    assert newest.url == "https://static.cninfo.com.cn/finalpage/2026-04-30/1225262036.PDF"
    assert newest.size_kb == 1499
    kinds = {a.kind for a in found}
    assert kinds == {"full", "summary"}


@pytest.mark.parametrize(
    ("title", "kind"),
    [
        ("中国长江电力股份有限公司2025年年度报告", "full"),
        ("长江电力2025年年度报告摘要", "summary"),
        ("2024年年度报告（更正后）", "full"),
        ("2024年年度报告摘要（更正版）", "summary"),
        ("振华重工2025年年度报告（英文版）", "english"),
        ("2025 Annual Report", "english"),
    ],
)
def test_the_title_says_which_of_the_three_documents_it_is(title: str, kind: str) -> None:
    """A corrected SUMMARY stays a summary: `更正` is no branch, so it cannot displace `摘要`."""
    assert cn.classify(title) == kind


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1777478400000, "2026-04-30"),
        (1777478399999, "2026-04-29"),
        (0, None),
        (-5, None),
        ("1777478400000", None),
        (None, None),
        (True, None),
        (float("nan"), None),
        (float("inf"), None),
    ],
)
def test_a_date_is_epoch_milliseconds_and_anything_else_is_an_absence(
    value: Any, expected: str | None
) -> None:
    assert cn.iso_from_epoch_ms(value) == expected


def test_an_answer_that_is_not_a_search_yields_nothing_rather_than_raising() -> None:
    assert cn.parse_announcements(b"<html>error</html>") == []
    assert cn.parse_announcements(b'{"announcements": null}') == []
    assert cn.parse_announcements(b'{"announcements": [{"announcementTitle": "x"}]}') == []


def test_the_stock_lists_map_six_digit_codes_to_org_ids() -> None:
    """The shape measured 2026-11-15 (`category`, `code`, `orgId`, `pinyin`, `zwjc`). A Beijing
    org id need not carry its code (`9900037542`), so nothing may derive one from the other."""
    sz = json.dumps(
        {
            "stockList": [
                {"category": "A股", "code": "000001", "orgId": "gssz0000001", "zwjc": "平安银行"},
                {"category": "A股", "code": "600900", "orgId": "gssh0600900", "zwjc": "长江电力"},
                {"category": "A股", "code": "BAD", "orgId": "x"},
            ]
        }
    ).encode()
    bj = json.dumps(
        {"stockList": [{"category": "A股", "code": "920001", "orgId": "9900037542"}]}
    ).encode()
    assert cn.org_ids([sz, bj]) == {
        "000001": "gssz0000001",
        "600900": "gssh0600900",
        "920001": "9900037542",
    }


def test_a_filing_row_never_carries_the_read_marks() -> None:
    """A re-walk writes these columns only, so it can never make a report look unread; `filing_date`
    is the announcement date, which the ownership rule orders filings by."""
    found = cn.parse_announcements((FIXTURES / "cninfo_announcements_600900.json").read_bytes())
    rows = cn.filing_rows(["s1", "s2"], found[:2])
    assert len(rows) == 4
    for row in rows:
        assert "segments_parsed_at" not in row and "segments_parser_version" not in row
        assert row["filing_date"] == row["report_date"]
        assert row["is_xbrl"] is False
        assert row["source_code"] == "cninfo"
    assert {r["report_type"] for r in rows} <= {cn.FULL, cn.SUMMARY, cn.ENGLISH}


def _report(url: str, outcome: str, fetched: str, run: str, **extra: Any) -> dict[str, Any]:
    return {
        "document": "report",
        "accession": url,
        "outcome": outcome,
        "fetched_at": fetched,
        "run_id": run,
        "body": b"%PDF-1.7 ..." if outcome == "answered" else b"",
        **extra,
    }


def test_the_newest_fetch_decides_what_raw_holds_for_a_report() -> None:
    rows = [
        _report("u", "answered", "2026-11-01T00:00:00+00:00", "r1"),
        _report("u", "absent", "2026-11-10T00:00:00+00:00", "r2"),
    ]
    held = cn.held_report(rows, "u")
    assert held is not None and held.outcome == "absent"
    assert cn.report_body(rows, held) is None, "an older fetch's body is not this fetch's"
    assert cn.held_report(rows, "other") is None


def test_a_pruned_report_is_recorded_but_not_held() -> None:
    """Retention drops the body and stamps `pruned_at`; stage 1 must fetch it again when it is due,
    and stage 2 must not read a body that is gone."""
    rows = [_report("u", "answered", "2026-11-01T00:00:00+00:00", "r1", pruned_at="2026-12-01")]
    rows[0]["body"] = None
    held = cn.held_report(rows, "u")
    assert held is not None and held.pruned
    assert cn.report_body(rows, held) is None


def test_the_newest_answered_search_is_the_one_stage_2_reads() -> None:
    rows = [
        {
            "document": "announcements",
            "accession": "page-1",
            "http_status": 200,
            "body": b"old",
            "fetched_at": "2026-10-01",
        },
        {
            "document": "announcements",
            "accession": "page-1",
            "http_status": 200,
            "body": b"new",
            "fetched_at": "2026-11-01",
        },
        {
            "document": "announcements",
            "accession": "page-1",
            "http_status": 404,
            "body": b"",
            "fetched_at": "2026-12-01",
        },
    ]
    newest = cn.newest_list(rows)
    assert newest is not None and newest["body"] == b"new"


@pytest.mark.parametrize(
    ("status", "body", "too_large", "outcome"),
    [
        (200, b"%PDF-1.7", False, "answered"),
        (200, b"<html>", False, "not_pdf"),
        (404, b"", False, "absent"),
        (200, b"", True, "too_large"),
    ],
)
def test_a_report_fetch_ends_in_one_of_four_ways(
    status: int, body: bytes, too_large: bool, outcome: str
) -> None:
    from muffin_ingest.providers.documents import Document

    answer = cninfo.Answer(
        Document("u", body, "application/pdf", datetime.now(UTC)), status, too_large
    )
    assert cn.report_outcome(answer) == outcome


NOW = datetime(2026, 12, 1, tzinfo=UTC)
GB = 1024**3


def _held(url: str, size: int, read_days_ago: int | None) -> cn.HeldReport:
    read = None if read_days_ago is None else NOW - timedelta(days=read_days_ago)
    return cn.HeldReport("k", url, size, read)


def test_retention_drops_read_reports_past_thirty_days_and_never_an_unread_one() -> None:
    held = [_held("old", 1, 31), _held("recent", 1, 2), _held("unread", 1, None)]
    assert [h.url for h in cn.choose_prunes(held, now=NOW)] == ["old"]


def test_over_the_cap_retention_drops_read_reports_oldest_read_first_down_to_the_target() -> None:
    held = [
        _held("a", 2 * GB, 5),
        _held("b", 2 * GB, 3),
        _held("c", 2 * GB, 1),
        _held("unread", 1 * GB, None),
    ]
    # 7 GB held, cap 5, target 4: dropping `a` leaves 5 (still over the target), `b` leaves 3.
    assert [h.url for h in cn.choose_prunes(held, now=NOW)] == ["a", "b"]


def test_an_unread_backlog_over_the_cap_loses_nothing() -> None:
    held = [_held(f"u{n}", 2 * GB, None) for n in range(4)]
    assert cn.choose_prunes(held, now=NOW) == []


def test_a_report_link_is_fetched_through_the_cache_and_stored_as_the_public_link(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for var in ("CNINFO_STATIC_BASE_URL", "CNINFO_BASE_URL"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("HTTP_CACHE_URL", "http://http-cache:8080")
    public = "https://static.cninfo.com.cn/finalpage/2026-04-30/1225262036.PDF"
    assert (
        cninfo.report_fetch_url(public)
        == "http://http-cache:8080/cninfo-static/finalpage/2026-04-30/1225262036.PDF"
    )
    assert cninfo.announcements_url() == "http://http-cache:8080/cninfo/new/hisAnnouncement/query"
    with pytest.raises(ValueError):
        cninfo.report_fetch_url("https://example.com/x.PDF")


def test_the_search_form_is_the_one_the_edge_sent() -> None:
    """`stock=<code>,<orgId>`: a bare code answers a 200 with no announcements."""
    assert cninfo.announcements_form("600900", "gssh0600900") == {
        "stock": "600900,gssh0600900",
        "tabName": "fulltext",
        "pageSize": 30,
        "pageNum": 1,
        "category": "category_ndbg_szsh",
    }


# --- a table whose stated unit is wrong -----------------------------------------------------------


def _fact(
    axis: str,
    member: str,
    value: float,
    *,
    metric: str = "revenue",
    partition: int = 1,
    ending: str = "2025-12-31",
) -> SegmentFact:
    return SegmentFact(
        axis=axis, member_code=member, metric_code=metric, period_type="annual",
        period_start=ending[:4] + "-01-01", period_ending=ending, value=value, currency="CNY",
        parent_axis=None, parent_member=None, reconciled_to=None if metric != "revenue" else 1.0,
        partition_id=partition,
    )  # fmt: skip


def test_a_split_ten_thousand_times_too_small_is_put_right_by_the_company_s_revenue() -> None:
    # 航天长峰 FY2025: `单位：元` over figures its own text states in 万元.
    facts = [
        _fact("cninfo:分行业", "cninfo:军工电子", 54_294.31),
        _fact("cninfo:分行业", "cninfo:其他", 68_000.00),
        _fact("cninfo:分行业", "cninfo:军工电子", 40_000.00, metric="cost_of_revenue"),
        # Another table of the same report, stated in the right unit: left alone.
        _fact("cninfo:分地区", "cninfo:境内", 1_222_943_100.00),
    ]
    revenue = {date(2025, 12, 31): 1_249_406_904.66}
    out, rescaled = cn.rescale_misstated_units(facts, revenue)
    assert rescaled == {("cninfo:分行业", "2025-12-31"): 10_000}
    assert [f.value for f in out] == [542_943_100.0, 680_000_000.0, 400_000_000.0, 1_222_943_100.0]
    assert out[0].reconciled_to == 10_000.0 and out[3].reconciled_to == 1.0


def test_a_split_a_thousand_times_too_small_is_put_right_too() -> None:
    facts = [_fact("cninfo:分行业", "cninfo:医药", 4_829_871.79)]
    out, rescaled = cn.rescale_misstated_units(facts, {date(2022, 12, 31): 4_829_871_790.0})
    assert rescaled == {} and out == facts  # wrong year: nothing to compare with
    facts = [_fact("cninfo:分行业", "cninfo:医药", 4_829_871.79, ending="2022-12-31")]
    out, rescaled = cn.rescale_misstated_units(facts, {date(2022, 12, 31): 4_829_871_790.0})
    assert rescaled == {("cninfo:分行业", "2022-12-31"): 1_000}
    assert out[0].value == 4_829_871_790.0


@pytest.mark.parametrize(
    ("revenue", "why"),
    [
        ({}, "no stated revenue: no evidence, no change"),
        ({date(2025, 12, 31): 122_294.31 * 1.01}, "a split that is right"),
        ({date(2025, 12, 31): 122_294.31 * 10_000 * 5}, "a fifth of revenue is not this table"),
        ({date(2026, 1, 31): 122_294.31 * 10_000}, "a revenue a month away is another year"),
    ],
)
def test_a_split_is_left_as_read_without_evidence_that_its_unit_is_wrong(
    revenue: dict[date, float], why: str
) -> None:
    facts = [
        _fact("cninfo:分行业", "cninfo:军工电子", 54_294.31),
        _fact("cninfo:分行业", "cninfo:其他", 68_000.00),
    ]
    out, rescaled = cn.rescale_misstated_units(facts, revenue)
    assert rescaled == {} and out == facts, why


def test_a_revenue_dated_within_ten_days_of_the_period_end_is_that_year() -> None:
    facts = [_fact("cninfo:分行业", "cninfo:军工电子", 122_294.31)]
    _, rescaled = cn.rescale_misstated_units(facts, {date(2025, 12, 28): 1_222_943_100.0})
    assert rescaled == {("cninfo:分行业", "2025-12-31"): 10_000}


@pytest.mark.parametrize(("stored", "scale"), [(1e4, 0.0001), (1e3, 0.001)])
def test_a_split_stored_too_large_is_divided(stored: float, scale: float) -> None:
    """山东钢铁 FY2004: figures in yuan under `单位：万元`, stored as 191 trillion."""
    revenue = {date(2004, 12, 31): 19_146_889_036.73}
    facts = [_fact("cninfo:分行业", "cninfo:电力", 19_100_000_000.0 * stored, ending="2004-12-31")]
    out, rescaled = cn.rescale_misstated_units(facts, revenue)
    assert rescaled == {("cninfo:分行业", "2004-12-31"): scale}
    assert out[0].value == 19_100_000_000.0


def test_a_line_and_its_parts_are_not_added_up_to_judge_the_unit() -> None:
    """新宙邦 FY2010, in 万元 with no unit read: one industry, and the two it is made of."""
    facts = [
        _fact("cninfo:分行业", "cninfo:化工行业", 47_735.14, partition=2),
        _fact("cninfo:分行业", "cninfo:电容器化学品", 33_340.30),
        _fact("cninfo:分行业", "cninfo:锂离子电池化学品", 14_394.84),
    ]
    out, rescaled = cn.rescale_misstated_units(facts, {date(2025, 12, 31): 477_351_403.46})
    assert rescaled == {("cninfo:分行业", "2025-12-31"): 10_000}
    assert [f.value for f in out] == [477_351_400.0, 333_403_000.0, 143_948_400.0]


def test_a_split_its_year_s_revenue_rules_out_is_kept_and_is_no_split() -> None:
    """鼎汉技术 FY2010: `海外 5,420,000` alone was served as all of its revenue by region. 江山化工
    FY2008: its products and its regions read as one list, twice its revenue."""
    revenue = {date(2025, 12, 31): 295_361_905.58}

    def held(value: float, total: float | None = None, axis: str = "cninfo:分地区") -> SegmentFact:
        return replace(_fact(axis, "cninfo:海外", value), reconciled_to=total or value)

    stray, whole = held(5_420_000.0), held(295_000_000.0, axis="cninfo:分产品")
    out, count = cn.without_impossible_splits([stray, whole], revenue)
    assert count == 1
    assert [(f.value, f.partition_id) for f in out] == [(5_420_000.0, 0), (295_000_000.0, 1)]
    twice = [replace(whole, member_code=m) for m in ("cninfo:甲胺", "cninfo:国内销售")]
    twice = [replace(f, reconciled_to=590_000_000.0) for f in twice]
    out, count = cn.without_impossible_splits(twice, revenue)
    assert count == 1 and {f.partition_id for f in out} == {0}

    def ruled_out(fact: SegmentFact, known: dict[date, float] = revenue) -> int:
        return cn.without_impossible_splits([fact], known)[1]

    # A fifth of the revenue may be all that the report breaks down, and segments stated before
    # what they sell each other come to a little more than it (中煤能源: 1.09).
    assert ruled_out(held(60_000_000.0)) == 0 and ruled_out(held(322_000_000.0)) == 0
    # A total the report prints vouches for the list, and no revenue is no evidence.
    assert ruled_out(held(5_420_000.0, 295_361_905.58)) == 0 and ruled_out(stray, {}) == 0
    # A sound split keeps its place beside a stray one on the same axis.
    other = replace(stray, partition_id=2)
    kept, count = cn.without_impossible_splits([held(295_000_000.0), other], revenue)
    assert count == 1 and [f.partition_id for f in kept] == [1, 0]


YILI = {date(2025, 12, 31): 12_175_264_123.61}  # 伊利股份 FY2005, in millions below
YILI_INDUSTRIES = [("液体乳及乳制品制造业", 11_765.117), ("方便食品制造业", 73.880),
                   ("混合饲料制造业产品", 336.267)]  # fmt: skip
YILI_PRODUCTS = [("液体乳", 8_949.724), ("冷饮产品系列", 1_478.293), ("奶粉及奶制品", 1_337.100),
                 ("方便食品", 73.880), ("混合饲料", 336.267)]  # fmt: skip


def _one_list(
    lines: list[tuple[str, float]], axis: str = "cninfo:分行业", **kw: Any
) -> list[SegmentFact]:
    """The lines as the reader gives them: one split, held against its own sum, with their costs."""
    total = round(sum(v for _, v in lines) * 1e6, 2)
    return [
        replace(_fact(axis, f"cninfo:{name}", v * 1e6 * share, metric=metric, **kw),
                reconciled_to=kw.get("total", total))
        for name, v in lines
        for metric, share in (("revenue", 1.0), ("cost_of_revenue", 0.5))
    ]  # fmt: skip


def _splits(facts: list[SegmentFact]) -> dict[tuple[str, int], list[str]]:
    out: dict[tuple[str, int], list[str]] = {}
    for f in facts:
        if f.metric_code == "revenue":
            out.setdefault((f.axis[7:], f.partition_id), []).append(f.member_code[7:])
    return out


def test_two_lists_printed_as_one_are_two_splits() -> None:
    """伊利股份 FY2005: three industries, then five products, stored as a list of twice its revenue.
    Its regions, held against that, were in no split."""
    industries = _one_list([*YILI_INDUSTRIES, *YILI_PRODUCTS])
    regions = [
        replace(f, partition_id=0, reconciled_to=industries[0].reconciled_to)
        for f in _one_list([("华北区", 3_223.9), ("华南区", 8_951.364)], "cninfo:分地区")
    ]
    out, count = cn.without_impossible_splits([*industries, *regions], YILI)
    assert count == 1
    names = [n for n, _ in YILI_INDUSTRIES], [n for n, _ in YILI_PRODUCTS]
    assert _splits(out) == {
        ("分行业", 1): names[0], ("分产品", 1): names[1], ("分地区", 1): ["华北区", "华南区"],
    }  # fmt: skip
    # Each is held against its own sum, its costs with it, and no figure has changed.
    assert {f.reconciled_to for f in out} == {12_175_264_000.0}
    assert [f.value for f in out] == [f.value for f in (*industries, *regions)]
    # Beside products the report lists apart, the second stays a second split of the first's axis.
    apart = [
        replace(f, partition_id=0, reconciled_to=9e9)
        for f in _one_list([("奶", 5.0)], "cninfo:分产品")
    ]
    out, _ = cn.without_impossible_splits([*industries, *apart], YILI)
    assert _splits(out) == {
        ("分行业", 1): names[0], ("分行业", 2): names[1], ("分产品", 0): ["奶"],
    }  # fmt: skip


def test_the_lines_after_the_first_list_are_kept_outside_any_split() -> None:
    """利尔化学 FY2008: one industry, which is the revenue, and three products that are not."""
    facts = _one_list([("化学农药", 12_175.264), ("毕克草", 3_831.0), ("毒莠定", 5_440.0)])
    out, _ = cn.without_impossible_splits(facts, YILI)
    assert _splits(out) == {("分行业", 1): ["化学农药"], ("分行业", 0): ["毕克草", "毒莠定"]}
    # A last line that is the others' total is no part of them, and the nearest sum is believed:
    # without its smallest line this list comes within a thousandth of the revenue too.
    facts = _one_list([("房地产销售", 10_840.0), ("物业出租", 1_325.264), ("代理服务", 10.0),
                       ("合计（3）公司", 12_175.264)])  # fmt: skip
    out, _ = cn.without_impossible_splits(facts, YILI)
    assert _splits(out) == {
        ("分行业", 1): ["房地产销售", "物业出租", "代理服务"], ("分行业", 0): ["合计（3）公司"],
    }  # fmt: skip


def test_what_a_line_is_made_of_stays_with_it_and_an_unrelated_list_is_left() -> None:
    parts = [
        replace(
            f, parent_member="cninfo:液体乳", parent_axis="cninfo:分行业", reconciled_to=8_949.724e6
        )
        for f in _one_list([("常温", 8_000.0), ("低温", 949.724)])
    ]
    lines = _one_list([*YILI_INDUSTRIES, ("液体乳", 8_949.724)])
    # Held against another total than the one ruled out: nothing here says it is a split.
    other = [replace(f, partition_id=0, reconciled_to=9e9)
             for f in _one_list([("上海", 12_175.264)], "cninfo:分地区")]  # fmt: skip
    # And one that does not come to the revenue is none.
    short = [replace(f, partition_id=0, reconciled_to=lines[0].reconciled_to)
             for f in _one_list([("甲", 12_100.0)], "cninfo:分产品")]  # fmt: skip
    out, _ = cn.without_impossible_splits([*lines, *parts, *other, *short], YILI)
    assert [f for f in out if f.parent_member] == parts
    assert [f for f in out if f.axis != "cninfo:分行业"] == [*other, *short]


@pytest.mark.parametrize(
    ("figure", "stated", "factor"),
    [
        (21_575.9, 21_575_900_000.0, 1_000_000),  # 中兴通讯 FY2005, in millions, no unit stated
        (1.104519111641e18, 11_045_191_116.41, 0.00000001),  # 国电电力 FY2005
        (839.56, 1_573_291_634.28, None),  # 杭萧钢构 FY2004: half its revenue, were it millions
        (2.0 * 21_575.9, 21_575_900_000.0, None),
    ],
)
def test_a_unit_far_away_is_believed_only_on_a_close_match(
    figure: float, stated: float, factor: float | None
) -> None:
    facts = [_fact("cninfo:分行业", "cninfo:甲", figure)]
    out, rescaled = cn.rescale_misstated_units(facts, {date(2025, 12, 31): stated})
    assert rescaled == ({("cninfo:分行业", "2025-12-31"): factor} if factor else {})
    assert out[0].value == pytest.approx(stated if factor else figure)


def test_the_report_s_own_revenue_is_used_only_where_none_is_stored() -> None:
    """No provider states a Chinese company's revenue before 2019; each report does."""
    report = cn_pdf.CnParseResult([], 9, "2009-12-31", revenue_stated=776_010_120.65)
    figures = replace(report, revenue_is_key=True)
    assert cn.with_key_revenue({}, figures) == {date(2009, 12, 31): 776_010_120.65}
    near = {date(2009, 12, 28): 5.0}  # the same year, a few days off
    assert cn.with_key_revenue(near, figures) == near
    other = {date(2008, 12, 31): 5.0}
    assert cn.with_key_revenue(other, figures) == {
        date(2008, 12, 31): 5.0, date(2009, 12, 31): 776_010_120.65,
    }  # fmt: skip
    # A sentence may speak of something else (平安银行 in 中国平安's report): evidence about a
    # factor of a thousand, and none about a factor of two.
    said = {date(2009, 12, 31): 776_010_120.65}
    assert (cn.key_revenue(report), cn.said_revenue(report)) == ({}, said)
    assert (cn.key_revenue(figures), cn.said_revenue(figures)) == (said, {})
    assert cn.with_key_revenue(other, report) == other
    silent = cn_pdf.CnParseResult([], 9, "2009-12-31")
    assert cn.with_key_revenue(other, silent) == other
    assert (cn.key_revenue(silent), cn.said_revenue(silent)) == ({}, {})


def test_a_sentence_is_evidence_of_a_unit_only_where_the_split_comes_close_to_it() -> None:
    """It may be a subsidiary's. Any figure falls near some factor of any other by chance, and in
    the band a key figure is given one in five does."""
    facts = [_fact("cninfo:分行业", "cninfo:甲", 12_021_195.0)]
    year = date(2025, 12, 31)
    for stated, by_key, by_word in (
        (12_021_195_000.0, 1_000, 1_000),  # 重庆钢铁 FY2007, in thousands
        (24_332_801_000.0, 1_000, None),  # half of it
    ):
        for given, factor in (({year: stated}, by_key), ({}, by_word)):
            _, rescaled = cn.rescale_misstated_units(facts, given, {year: stated})
            assert rescaled == ({("cninfo:分行业", "2025-12-31"): factor} if factor else {})
    # What a key figure or a provider states is believed before it.
    _, rescaled = cn.rescale_misstated_units(facts, {year: 12_021_195.0}, {year: 12_021_195_000.0})
    assert rescaled == {}


def test_the_hong_kong_list_maps_an_h_share_onto_its_a_share_s_org_id() -> None:
    """Measured 2026-11-26: 215 of `hke_stock.json`'s 2,798 rows carry an A-share's org id. Only
    those map, keyed by the code as a number (`00939` -> 939, the form a listing symbol takes once
    its zeros are stripped). A Hong Kong company with no A-share has no CNINFO filer, and an A-share
    code never reaches this map."""
    a = json.dumps(
        {"stockList": [{"code": "601939", "orgId": "9900000062"},
                       {"code": "600900", "orgId": "gssh0600900"}]}
    ).encode()  # fmt: skip
    hk = json.dumps(
        {"stockList": [{"code": "00939", "orgId": "9900000062"},
                       {"code": "00001", "orgId": "gshk0000001"},
                       {"code": "BAD", "orgId": "9900000062"}]}
    ).encode()  # fmt: skip
    assert cn.hk_org_ids([a, hk]) == {939: "9900000062"}
    assert cn.org_ids([a, hk]) == {"601939": "9900000062", "600900": "gssh0600900"}


def test_a_filer_s_reports_reach_every_holder_even_one_with_no_six_digit_listing() -> None:
    """Joining each holder to its OWN six-digit listing dropped an H-share line or an issuer sibling
    from the filer's security list without a word, so a mapped holder never received a report. The
    code the search is asked with comes from ANY holder's listing; the holders come from
    `security_filer` alone."""
    text = " ".join(cn.FILERS.split())
    assert "join market.listing l on l.security_id = sf.security_id" not in text
    assert "array_agg(distinct sf.security_id::text) from market.security_filer sf where" in text
    assert "where holder.source_code = 'cninfo' and holder.filer_id = sf.filer_id" in text


def test_a_mainland_code_is_read_from_the_listing_or_from_the_symbol_it_is_priced_by() -> None:
    """A listing row may hold no symbol, and the company be a Cayman one: the exchange decides."""
    for query in (cn.SECURITIES, cn.FILERS):
        text = " ".join(query.split())
        assert "e.country_iso2 = 'CN' where l.security_id = holder.security_id" in text
        assert r"substring(p.symbol from '^([0-9]{6})\.(?:SS|SZ)$')" in text
        assert "s.country_iso2" not in text and "holder.country_iso2" not in text


# --- a document CNINFO no longer serves (decided by the user 2026-12-04) --------------------------

PDF_URL = "https://static.cninfo.com.cn/finalpage/2003-08-29/12389161.PDF"


def test_a_server_error_keeps_what_the_server_sent_under_the_public_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Measured 2026-12-04 from the node: the static host answers this PDF with its own 504 and a
    164-byte HTML page after ~31 s, on every visit."""
    import httpx

    monkeypatch.setenv("MUFFIN_USER_AGENT", "muffin-test/1.0 (test@example.com)")
    page = b"<html>\r\n<head><title>504 Gateway Time-out</title></head></html>"
    transport = httpx.MockTransport(
        lambda request: httpx.Response(504, content=page, headers={"content-type": "text/html"})
    )
    real = httpx.Client
    monkeypatch.setattr(httpx, "Client", lambda **kw: real(transport=transport, **kw))

    with pytest.raises(cninfo.CninfoRefused) as raised:
        cninfo.report(PDF_URL, max_bytes=1_000_000)
    exc = raised.value
    assert exc.status == 504 and exc.server_error
    assert exc.document is not None
    assert exc.document.url == PDF_URL, "the public URL, never the cache's"
    assert exc.document.body == page and exc.document.content_type == "text/html"

    assert not cninfo.CninfoRefused(403, PDF_URL).server_error
    assert not cninfo.CninfoRefused(429, PDF_URL).server_error


def _error(day: str, url: str = PDF_URL) -> dict[str, Any]:
    from muffin_ingest.providers.documents import Document

    at = datetime.fromisoformat(f"{day}T08:00:00+00:00")
    document = Document(url=url, body=b"<html>504</html>", content_type="text/html", fetched_at=at)
    return cn.error_row(document, 504, url=url, code="600633", run_id="r")


def test_an_error_is_filed_per_day_and_a_report_dies_on_its_third_day() -> None:
    row = _error("2026-12-01")
    assert (row["document"], row["accession"]) == ("report_error", f"{PDF_URL}@2026-12-01")
    assert (row["http_status"], row["outcome"], row["body"]) == (
        504,
        "server_error",
        b"<html>504</html>",
    )

    rows = [_error("2026-12-01"), _error("2026-12-01"), _error("2026-12-02")]
    assert cn.server_error_days(rows, PDF_URL) == ["2026-12-01", "2026-12-02"]
    assert not cn.is_dead(rows, PDF_URL), "two failures on one day are one day"

    rows.append(_error("2026-12-04"))
    assert cn.is_dead(rows, PDF_URL)
    assert cn.last_server_error(rows, PDF_URL) == "2026-12-04T08:00:00+00:00"

    other = f"{PDF_URL}X"
    assert cn.server_error_days([_error("2026-12-01", other)], PDF_URL) == []
    assert cn.held_report(rows, PDF_URL) is None, "an error is not a report held"


def test_a_computed_revenue_split_stands_only_where_it_is_the_company_s_revenue() -> None:
    """A bank's segment revenue summed from the components its note prints (Agricultural Bank
    FY2025: 725,306 m) is kept where it is the year's stated revenue, and dropped otherwise, with a
    stated figure of another metric beside it untouched (the user's rule, 2026-12-20)."""
    from dataclasses import replace

    axis = "cninfo:经营分部"
    computed = [
        replace(_fact(axis, "cninfo:公司银行业务", 263_574e6), computed=True),
        replace(_fact(axis, "cninfo:个人银行业务", 383_297e6), computed=True),
        replace(_fact(axis, "cninfo:资金运营业务", 52_055e6), computed=True),
        replace(_fact(axis, "cninfo:其他业务", 26_380e6), computed=True),
    ]
    profit = _fact(axis, "cninfo:公司银行业务", 90_000e6, metric="operating_income")
    facts = [*computed, profit]
    out, dropped = cn.keep_computed_revenue(facts, {date(2025, 12, 31): 725_306e6})
    assert (out, dropped) == (facts, 0)
    # 1% off the stated revenue: not the company's revenue, so nothing computed stands.
    out, dropped = cn.keep_computed_revenue(facts, {date(2025, 12, 31): 732_600e6})
    assert (out, dropped) == ([profit], 4)
    # No stated revenue for the year: no evidence, nothing computed stands.
    out, dropped = cn.keep_computed_revenue(facts, {date(2024, 12, 31): 725_306e6})
    assert (out, dropped) == ([profit], 4)
    # A split read as printed is never judged by this rule.
    printed = [_fact(axis, "cninfo:公司银行业务", 1.0)]
    assert cn.keep_computed_revenue(printed, {}) == (printed, 0)
