"""The US earnings sources that replaced nasdaq (umbrella
docs/specs/2026-12-22-us-earnings-after-nasdaq.md): Alpha Vantage's calendar, Yahoo's per-ticker
history and the report dates of Yahoo's quarters. Fixtures captured 2026-12-22 (capture.md)."""

from __future__ import annotations

import gzip
import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from muffin_ingest import settings
from muffin_ingest.facets import earnings
from muffin_ingest.providers import alpha_vantage, yahoo_earnings, yahoo_summary

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "earnings"


def av_answer(
    body: bytes | None = None,
    *,
    day: str = "2026-12-22",
    fetched_at: str = "2026-12-22T07:10:00+00:00",
) -> dict[str, Any]:
    raw = body or gzip.decompress(
        (FIXTURES / "alpha_vantage_calendar_2026-12-22.csv.gz").read_bytes()
    )
    return {"day": day, "body": raw, "fetched_at": fetched_at, "url": "av"}


def history_pages(symbol: str, sid: str, *, run_id: str = "r1") -> list[dict[str, Any]]:
    body = gzip.decompress((FIXTURES / f"yahoo_earnings_history_{symbol}.json.gz").read_bytes())
    return [
        {
            "security_id": sid,
            "body": body,
            "fetched_at": "2026-12-22T19:00:00+00:00",
            "run_id": run_id,
            "offset": 0,
        }
    ]


# --- Alpha Vantage --------------------------------------------------------------------------------


def test_the_cache_location_serves_alpha_vantage_s_host_and_the_stored_url_has_no_key() -> None:
    assert settings.CACHE_LOCATIONS[alpha_vantage.PROVIDER] == "www.alphavantage.co"
    assert "nasdaq" not in settings.CACHE_LOCATIONS
    assert alpha_vantage.calendar_url().endswith("apikey=redacted")
    assert (
        alpha_vantage.redacted("x?function=F&apikey=SECRET&y=1")
        == "x?function=F&apikey=redacted&y=1"
    )


@pytest.mark.parametrize(
    ("body", "outcome"),
    [
        (
            gzip.decompress((FIXTURES / "alpha_vantage_calendar_2026-12-22.csv.gz").read_bytes()),
            "answered",
        ),
        ((alpha_vantage.HEADER + "\r\n").encode(), "answered"),
        # SYNTHETIC, in the shapes Alpha Vantage documents (capture.md): a spent quota is a 200.
        (
            json.dumps(
                {"Information": "Our standard API rate limit is 25 requests per day."}
            ).encode(),
            "throttled",
        ),
        (json.dumps({"Note": "Thank you for using Alpha Vantage!"}).encode(), "throttled"),
        (json.dumps({"Error Message": "Invalid API call."}).encode(), "refused"),
        (b"<html>gateway</html>", "unreadable"),
        (b"[]", "unreadable"),
    ],
)
def test_an_answer_is_classified_by_its_body_not_its_status(body: bytes, outcome: str) -> None:
    assert alpha_vantage.classify(body) == outcome


def test_the_captured_calendar_reads_into_calendar_rows_in_the_calendar_s_own_vocabulary() -> None:
    ids = {"KBH": "kb-home", "MOG-A": "moog-a"}
    out, window = earnings.normalise_alpha_vantage([av_answer()], ids=ids)
    assert len(out.calendar) == 1689 and out.stats["listed"] == 1689
    assert window == (date(2026, 12, 22), date(2027, 3, 22)) and out.answered == ["2026-12-22"]
    kbh = next(r for r in out.calendar if r["symbol"] == "KBH")
    assert kbh == {
        "source_code": "alpha-vantage",
        "symbol": "KBH",
        "report_date": date(2026, 12, 22),
        "security_id": "kb-home",
        "name": "KB HOME",
        "eps_consensus": 1.19,
        "period_ending": "2026-11",
        "reporting_time": "after-hours",
        "as_of": "2026-12-22T07:10:00+00:00",
    }
    # A SHARE CLASS IS WRITTEN WITH A DOT BY ALPHA VANTAGE AND A HYPHEN BY US: it still matches, and
    # the row keeps Alpha Vantage's spelling (the calendar's key is the provider's symbol).
    mog = next(r for r in out.calendar if r["symbol"] == "MOG.A")
    assert mog["security_id"] == "moog-a"
    ctor = next(r for r in out.calendar if r["symbol"] == "CTOR")
    assert ctor["eps_consensus"] is None and ctor["reporting_time"] == "not-supplied"
    assert ctor["security_id"] is None
    assert out.stats["with_estimate"] == 1353
    times = {r["reporting_time"] for r in out.calendar}
    assert times == {"pre-market", "after-hours", "not-supplied"}


def test_the_newest_answer_decides_and_a_throttled_one_never_does() -> None:
    old = av_answer(
        (alpha_vantage.HEADER + "\r\nOLD,Old Co,2026-12-30,2026-09-30,1.0,USD,\r\n").encode(),
        day="2026-12-21",
        fetched_at="2026-12-21T07:10:00+00:00",
    )
    throttled = av_answer(
        json.dumps({"Information": "limit"}).encode(),
        day="2026-12-23",
        fetched_at="2026-12-23T07:10:00+00:00",
    )
    out, window = earnings.normalise_alpha_vantage([old, av_answer(), throttled], ids={})
    assert "OLD" not in {r["symbol"] for r in out.calendar} and len(out.calendar) == 1689
    assert window is not None and window[0] == date(2026, 12, 22)
    assert out.stats["documents_throttled"] == 1 and out.stats["documents_answered"] == 2


def test_an_answer_with_no_rows_still_covers_its_day() -> None:
    out, window = earnings.normalise_alpha_vantage(
        [av_answer((alpha_vantage.HEADER + "\r\n").encode())], ids={}
    )
    assert out.calendar == [] and window == (date(2026, 12, 22), date(2026, 12, 22))


def test_nothing_readable_covers_nothing() -> None:
    out, window = earnings.normalise_alpha_vantage(
        [av_answer(json.dumps({"Information": "limit"}).encode())], ids={}
    )
    assert out.calendar == [] and window is None and out.answered == []


# --- Yahoo's earnings-only summary ----------------------------------------------------------------


def test_the_earnings_modules_are_read_by_the_same_yahoo_reader() -> None:
    body = gzip.decompress((FIXTURES / "yahoo_summary_earnings_AAPL.json.gz").read_bytes())
    out = earnings.normalise_yahoo(
        [
            {
                "security_id": "aapl",
                "asked_symbol": "AAPL",
                "body": body,
                "fetched_at": "2026-12-22T19:00:00+00:00",
            }
        ],
        today=date(2026, 12, 22),
    )
    assert [r["period_ending"] for r in out.history] == [
        date(2025, 12, 31),
        date(2026, 3, 31),
        date(2026, 6, 30),
        date(2026, 9, 30),
    ]
    assert out.history[-1]["eps_actual"] == 2.1 and out.history[-1]["surprise_pct"] == 5.8
    assert set(yahoo_summary.EARNINGS_MODULES) < set(yahoo_summary.MODULES)


# --- Yahoo's per-ticker history -------------------------------------------------------------------


def test_the_endpoint_s_rows_are_read_by_field_and_its_total_is_kept() -> None:
    body = gzip.decompress((FIXTURES / "yahoo_earnings_history_AAPL.json.gz").read_bytes())
    answer = yahoo_earnings.read(body)
    assert answer is not None and answer.total == 127 and len(answer.rows) == 127
    assert answer.rows[0]["startdatetime"] == "2025-05-01T20:30:00.000Z"
    empty = yahoo_earnings.read(
        gzip.decompress((FIXTURES / "yahoo_earnings_history_ETRA.json.gz").read_bytes())
    )
    assert empty is not None and empty.total == 0 and empty.rows == ()
    assert yahoo_earnings.read(b"not json") is None
    refused = json.dumps({"finance": {"result": None, "error": {"code": "Bad Request"}}}).encode()
    assert yahoo_earnings.read(refused) is None


def test_a_report_takes_nasdaq_s_quarter_where_nasdaq_dates_it_and_its_own_figures() -> None:
    anchors = {
        "aapl": earnings.Anchors(
            reports=((date(2025, 5, 1), date(2025, 3, 31)),), residues=frozenset({0})
        )
    }
    out = earnings.normalise_yahoo_history(history_pages("AAPL", "aapl"), anchors=anchors)
    newest = out.history[-1]
    assert newest == {
        "security_id": "aapl",
        "period_ending": date(2025, 3, 31),
        "source_code": "yfinance-history",
        "eps_actual": 1.65,
        "eps_estimated": 1.63,
        "surprise": 0.02,
        # Already a percent, unlike earningsHistory's fraction.
        "surprise_pct": 1.41,
        # 20:30 UTC with a -4 h offset: the same day in New York.
        "reported_date": date(2025, 5, 1),
        "as_of": "2026-12-22T19:00:00+00:00",
    }
    assert out.stats["matched_to_nasdaq"] == 1 and out.stats["other_events"] >= 1
    # The 2025-01-30 report, which nasdaq does not date here, is derived: Apple's quarters end in
    # the months divisible by 3, and 7+ days before 30 Jan is 31 Dec.
    jan = next(r for r in out.history if r["reported_date"] == date(2025, 1, 30))
    assert jan["period_ending"] == date(2024, 12, 31)
    assert out.answered == ["aapl"]


def test_a_52_53_week_reporter_is_dated_by_the_lag_its_matched_reports_show() -> None:
    """COST reports BEFORE the month end nasdaq labels its quarter with (2025-05-29 for May). A
    fixed 7-day lag gives February for it; the lag learned from one matched report gives May for
    the reports nasdaq does not date."""
    sid = "cost"
    pages = history_pages("COST", sid)
    learned = earnings.normalise_yahoo_history(
        pages,
        anchors={
            sid: earnings.Anchors(
                reports=((date(2025, 5, 29), date(2025, 5, 31)),), residues=frozenset({2})
            )
        },
    )
    by_report = {r["reported_date"]: r["period_ending"] for r in learned.history}
    assert by_report[date(2025, 3, 6)] == date(2025, 2, 28)
    assert by_report[date(2024, 12, 12)] == date(2024, 11, 30)
    fixed = earnings.normalise_yahoo_history(
        pages, anchors={sid: earnings.Anchors(residues=frozenset({2}))}
    )
    assert {r["reported_date"]: r["period_ending"] for r in fixed.history}[
        date(2025, 5, 29)
    ] == date(2025, 2, 28)


def test_a_learned_lag_never_exceeds_seven_days() -> None:
    """A company whose matched reports were all late (a 10-K 60 days after the year end) would learn
    a lag of 57 days, and a quarterly report 20 days after its quarter would then be placed in the
    quarter before. Capped at 7, it is placed in its own."""
    page = {
        "finance": {
            "result": [
                {
                    "total": 2,
                    "documents": [
                        {
                            "columns": [
                                {"id": f}
                                for f in (
                                    "ticker",
                                    "startdatetime",
                                    "eventtype",
                                    "epsestimate",
                                    "epsactual",
                                    "epssurprisepct",
                                    "gmtOffsetMilliSeconds",
                                )
                            ],
                            "rows": [
                                ["X", "2025-04-20T21:00:00.000Z", "2", 1.0, 1.1, 10.0, 0],
                                ["X", "2025-03-01T21:00:00.000Z", "2", 1.0, 0.9, -10.0, 0],
                            ],
                        }
                    ],
                }
            ],
            "error": None,
        }
    }
    anchors = {
        "x": earnings.Anchors(
            reports=((date(2025, 3, 1), date(2024, 12, 31)),), residues=frozenset({0})
        )
    }
    out = earnings.normalise_yahoo_history(
        [{"security_id": "x", "body": json.dumps(page).encode(), "fetched_at": "t", "run_id": "r"}],
        anchors=anchors,
    )
    by_report = {r["reported_date"]: r["period_ending"] for r in out.history}
    assert by_report == {date(2025, 3, 1): date(2024, 12, 31), date(2025, 4, 20): date(2025, 3, 31)}


def test_a_quarter_reached_twice_keeps_the_newer_report_and_counts_the_collapse() -> None:
    page = {
        "finance": {
            "result": [
                {
                    "total": 2,
                    "documents": [
                        {
                            "columns": [
                                {"id": f}
                                for f in (
                                    "ticker",
                                    "startdatetime",
                                    "eventtype",
                                    "epsestimate",
                                    "epsactual",
                                    "epssurprisepct",
                                    "gmtOffsetMilliSeconds",
                                )
                            ],
                            "rows": [
                                ["X", "2025-02-20T21:00:00.000Z", "2", 1.0, 1.1, 10.0, 0],
                                ["X", "2025-02-10T21:00:00.000Z", "2", 1.0, 0.9, -10.0, 0],
                            ],
                        }
                    ],
                }
            ],
            "error": None,
        }
    }
    out = earnings.normalise_yahoo_history(
        [{"security_id": "x", "body": json.dumps(page).encode(), "fetched_at": "t", "run_id": "r"}],
        anchors={},
    )
    (row,) = out.history
    assert row["reported_date"] == date(2025, 2, 20) and row["eps_actual"] == 1.1
    assert out.stats["collapsed"] == 1


def test_only_the_newest_run_s_pages_are_read() -> None:
    old = history_pages("DPZ", "x", run_id="old")
    old[0]["fetched_at"] = "2026-01-01T00:00:00+00:00"
    new = history_pages("ETRA", "x", run_id="new")
    out = earnings.normalise_yahoo_history([*old, *new], anchors={})
    assert out.history == [] and out.answered == ["x"]


# --- report dates ---------------------------------------------------------------------------------


def _quarter(sid: str, period: date, reported: date | None = None) -> dict[str, Any]:
    return {
        "security_id": sid,
        "period_ending": period,
        "source_code": "yfinance",
        "eps_actual": 1.0,
        "reported_date": reported,
    }


def test_a_quarter_is_dated_by_the_calendar_row_naming_its_month_before_any_nearby_date() -> None:
    calendar = [
        # Alpha Vantage names the quarter: 2026-11 is reported 12-22.
        {
            "security_id": "kbh",
            "report_date": date(2026, 12, 22),
            "period_ending": "2026-11",
            "source_code": "alpha-vantage",
            "is_date_estimate": None,
        },
        # A confirmed Yahoo date nearer the quarter end loses to the row that names the quarter.
        {
            "security_id": "kbh",
            "report_date": date(2026, 12, 10),
            "period_ending": None,
            "source_code": "yfinance",
            "is_date_estimate": False,
        },
    ]
    out, dated = earnings.report_dates(
        [_quarter("kbh", date(2026, 11, 30))], calendar, today=date(2026, 12, 23)
    )
    assert out[0]["reported_date"] == date(2026, 12, 22) and dated == 1


def test_a_yahoo_estimate_a_future_date_and_a_date_too_far_never_date_a_quarter() -> None:
    calendar = [
        {
            "security_id": "a",
            "report_date": date(2026, 10, 20),
            "period_ending": None,
            "source_code": "yfinance",
            "is_date_estimate": True,
        },
        {
            "security_id": "b",
            "report_date": date(2027, 1, 20),
            "period_ending": "2026-12",
            "source_code": "alpha-vantage",
            "is_date_estimate": None,
        },
        {
            "security_id": "c",
            "report_date": date(2027, 1, 20),
            "period_ending": None,
            "source_code": "yfinance",
            "is_date_estimate": False,
        },
    ]
    rows = [
        _quarter("a", date(2026, 9, 30)),
        _quarter("b", date(2026, 12, 31)),
        _quarter("c", date(2026, 9, 30)),
    ]
    # An estimate never dates a quarter, nor does a date still to come.
    out, dated = earnings.report_dates(rows[:2], calendar, today=date(2027, 1, 15))
    assert [r["reported_date"] for r in out] == [None, None] and dated == 0
    # 112 days after the quarter end is past the window: another quarter's report.
    out, dated = earnings.report_dates(rows[2:], calendar, today=date(2027, 2, 1))
    assert out[0]["reported_date"] is None and dated == 0
    # Asked on the report day's morning-after, the run's own day dates a quarter that has no row.
    out, dated = earnings.report_dates(
        rows[:1], [], today=date(2026, 10, 21), extra={"a": date(2026, 10, 20)}
    )
    assert out[0]["reported_date"] == date(2026, 10, 20) and dated == 1


def test_a_quarter_already_dated_is_left_as_it_is() -> None:
    calendar = [
        {
            "security_id": "a",
            "report_date": date(2026, 10, 25),
            "period_ending": "2026-09",
            "source_code": "alpha-vantage",
            "is_date_estimate": None,
        }
    ]
    out, dated = earnings.report_dates(
        [_quarter("a", date(2026, 9, 30), date(2026, 10, 24))], calendar, today=date(2026, 11, 1)
    )
    assert out[0]["reported_date"] == date(2026, 10, 24) and dated == 0
