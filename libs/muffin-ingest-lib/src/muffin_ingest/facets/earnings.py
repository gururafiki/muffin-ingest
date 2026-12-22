"""Earnings dates and surprises: Alpha Vantage's calendar, Yahoo's summaries and Yahoo's frozen
per-ticker history; nasdaq's stored calendar is still read here for a replay.

SINCE 2026-12-22 (umbrella docs/specs/2026-12-22-us-earnings-after-nasdaq.md) nasdaq no longer
answers us, and its lane is retired. Upcoming US dates and consensus come from Alpha Vantage
(`normalise_alpha_vantage`); actuals and surprises from Yahoo's `earningsHistory`, read at the
weekly company visit and the morning after each report (`normalise_yahoo`), dated by the stored
calendar (`report_dates`); and the older quarters from Yahoo's per-ticker history, loaded once
(`normalise_yahoo_history`).

Stage 2 of Phase 6b's earnings lanes (umbrella docs/specs/2026-11-21-macro-and-events.md, decision
3: both sources, every row naming its provider, the serving views choosing per company). Rows go to
`market.earnings_calendar` and `market.security_eps_history`, keyed with the provider since the
cutover migration, so the two sources' rows for one company sit side by side.

NASDAQ, measured on the captures of 2026-11-21 (`tests/fixtures/nasdaq`):

  * money is a string: `"$4.23"`, `"$648,310,820,000"`, and a loss in parentheses;
  * `"N/A"` and `""` mean missing, for money, counts and the surprise alike;
  * `surprise` is ALREADY A PERCENT (`"8.46"`), unlike openbb's copy of it, which is a fraction;
  * `fiscalQuarterEnding` reads `"Sep/2026"`, stored as `"2026-09"`, the edge's form, and as the
    month's last day for the history (52/53-week quarters close a few days off it);
  * `time` reads `"time-after-hours"`, stored without its prefix, as the edge stored it;
  * a day with no reports is `data: null` with code 1002, which is an answer, not a failure;
  * a past day carries `eps` and `surprise`, a day to come `lastYearEPS` and `lastYearRptDt`.

YAHOO, from the `raw_yahoo_summary` documents the company lane already stores (no request):

  * `calendarEvents.earnings.earningsDate` is one or two MOMENTS (a range), dated here in the
    exchange's own zone (`quoteType.timeZoneFullName`): an Australian 08:00 report is the previous
    day in UTC;
  * `earningsHistory.history` is the last four quarters, `quarter` a month end at midnight UTC and
    `surprisePercent` a FRACTION (Toyota 0.303), stored as a percent.
"""

from __future__ import annotations

import csv
import io
import json
import re
from calendar import monthrange
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from muffin_ingest.providers import alpha_vantage, yahoo_chart, yahoo_earnings, yahoo_summary

#: The source each provider's rows are written under.
NASDAQ = "nasdaq"
YAHOO = "yfinance"
ALPHA_VANTAGE = alpha_vantage.SOURCE
YAHOO_HISTORY = "yfinance-history"

#: How long a calendar row is kept, the edge's prune: a date older than this serves no page.
CALENDAR_DAYS = 90

#: What one stored nasdaq day can be.
DAY_OUTCOMES = ("answered", "empty", "unreadable")

_MONTHS = {
    m: i
    for i, m in enumerate(
        ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"),
        start=1,
    )
}
_QUARTER = re.compile(r"^([A-Z][a-z]{2})/(\d{4})$")


def money(text: Any) -> float | None:
    """`"$4.23"` → 4.23, `"($0.12)"` and `"-$0.12"` → -0.12, `"N/A"` and `""` → None."""
    if not isinstance(text, str):
        return None
    s = text.strip()
    negative = (s.startswith("(") and s.endswith(")")) or s.startswith("-")
    s = s.strip("()").lstrip("-").replace("$", "").replace(",", "").strip()
    try:
        number = float(s)
    except ValueError:
        return None
    if number != number or number in (float("inf"), float("-inf")):
        return None
    return -number if negative else number


def count(text: Any) -> int | None:
    number = money(text)
    return round(number) if number is not None and number >= 0 else None


def quarter(text: Any) -> tuple[str, date] | None:
    """`"Sep/2026"` → (`"2026-09"`, 2026-09-30); anything else → None."""
    if not isinstance(text, str):
        return None
    found = _QUARTER.match(text.strip())
    if not found or found.group(1) not in _MONTHS:
        return None
    year, month = int(found.group(2)), _MONTHS[found.group(1)]
    return f"{year:04d}-{month:02d}", date(year, month, monthrange(year, month)[1])


@dataclass(frozen=True)
class NasdaqDay:
    outcome: str
    rows: tuple[dict[str, Any], ...] = ()


def read_nasdaq(body: bytes) -> NasdaqDay:
    """One stored day, classified. `data: null` and empty `rows` both mean a day with no reports."""
    try:
        parsed = json.loads(body)
    except ValueError:
        return NasdaqDay("unreadable")
    if not isinstance(parsed, dict) or not isinstance(parsed.get("status"), dict):
        return NasdaqDay("unreadable")
    if parsed["status"].get("rCode") != 200:
        return NasdaqDay("unreadable")
    data = parsed.get("data")
    if data is None:
        return NasdaqDay("empty")
    if not isinstance(data, dict) or not isinstance(data.get("rows") or [], list):
        return NasdaqDay("unreadable")
    rows = tuple(r for r in (data.get("rows") or []) if isinstance(r, dict))
    return NasdaqDay("answered" if rows else "empty", rows)


@dataclass
class Normalised:
    #: Rows for `market.earnings_calendar`.
    calendar: list[dict[str, Any]] = field(default_factory=list)
    #: Rows for `market.security_eps_history`.
    history: list[dict[str, Any]] = field(default_factory=list)
    #: Scopes whose stored calendar rows this answer replaces: days (nasdaq) or companies (Yahoo).
    answered: list[str] = field(default_factory=list)
    stats: dict[str, int] = field(default_factory=dict)


def _fetch_order(row: Mapping[str, Any]) -> tuple[str, str]:
    return (str(row.get("fetched_at") or ""), str(row.get("url") or ""))


#: How each field is read from one nasdaq row, and when its value counts as stated.
_FIELDS: dict[str, Any] = {
    "name": lambda item: str(item.get("name") or "").strip() or None,
    "eps_consensus": lambda item: money(item.get("epsForecast")),
    "eps_previous": lambda item: money(item.get("lastYearEPS")),
    "num_estimates": lambda item: count(item.get("noOfEsts")),
    "fiscal_quarter": lambda item: quarter(item.get("fiscalQuarterEnding")),
    # "time-not-supplied" IS AN ABSENCE WEARING A VALUE (umbrella CLAUDE.md), so it never replaces a
    # time an earlier answer stated.
    "reporting_time": lambda item: (
        str(item.get("time") or "").strip().removeprefix("time-").replace("not-supplied", "")
        or None
    ),
    "eps_actual": lambda item: money(item.get("eps")),
    "surprise_pct": lambda item: money(item.get("surprise")),
}


def _merged(items: Sequence[Mapping[str, Any]]) -> tuple[dict[str, Any], int]:
    """One symbol's fields on one day, each from the newest answer that states it.

    `items` are that symbol's rows, newest answer first. A DAY'S LATER ANSWER IS NARROWER, NOT A
    CORRECTION: once the day has passed nasdaq drops `lastYearEPS` and says "time-not-supplied" for
    a report its forward answer timed (measured 2026-11-21: 130 and 78 of the edge's rows in one
    week). Returns the fields and how many came from an older answer than the newest.
    """
    merged: dict[str, Any] = {}
    older = 0
    for name, read in _FIELDS.items():
        for depth, item in enumerate(items):
            value = read(item)
            if value is not None:
                merged[name] = value
                older += depth > 0
                break
        else:
            merged[name] = None
    return merged, older


def normalise_nasdaq(
    rows: Sequence[Mapping[str, Any]], *, ids: Mapping[str, str], today: date
) -> Normalised:
    """Stored days to calendar and history rows.

    THE NEWEST READABLE ANSWER FOR A DAY SAYS WHO REPORTS THAT DAY, and each of those companies'
    fields comes from the newest answer that states it (`_merged`). A company the newest answer no
    longer lists has moved its report away from the day, and gets no row.

    `ids` maps an upper-case symbol to its security. An unmatched symbol keeps a calendar row with
    no security, as the edge kept it, and gets no history row: the history is per security.
    """
    stats = {f"days_{o}": 0 for o in DAY_OUTCOMES}
    stats.update(
        {
            "days": 0,
            "documents": 0,
            "legacy_rows": 0,
            "listed": 0,
            "matched": 0,
            "fields_from_older_answers": 0,
            "calendar_too_old": 0,
            "reported": 0,
            "no_quarter": 0,
        }
    )
    by_day: dict[str, list[Mapping[str, Any]]] = {}
    for row in sorted(rows, key=_fetch_order, reverse=True):
        day = row.get("day")
        if day is None:
            continue
        if row.get("body") is None:
            stats["legacy_rows"] += 1
            continue
        stats["documents"] += 1
        by_day.setdefault(str(day), []).append(row)

    out = Normalised(stats=stats)
    keep_from = today - timedelta(days=CALENDAR_DAYS)
    for key, documents in sorted(by_day.items()):
        day = date.fromisoformat(key)
        stats["days"] += 1
        answers = [(d, read_nasdaq(bytes(d["body"]))) for d in documents]
        readable = [(d, a) for d, a in answers if a.outcome != "unreadable"]
        if not readable:
            stats["days_unreadable"] += 1
            continue
        newest_doc, newest = readable[0]
        stats[f"days_{newest.outcome}"] += 1
        out.answered.append(key)
        fetched = str(newest_doc.get("fetched_at") or "") or None
        rows_by_symbol: dict[str, list[Mapping[str, Any]]] = {}
        for _, answer in readable:
            for item in answer.rows:
                symbol = str(item.get("symbol") or "").strip().upper()
                if symbol:
                    rows_by_symbol.setdefault(symbol, []).append(item)
        listed = []
        for item in newest.rows:
            symbol = str(item.get("symbol") or "").strip().upper()
            if symbol and symbol not in listed:
                listed.append(symbol)
        for symbol in listed:
            stats["listed"] += 1
            sid = ids.get(symbol)
            if sid:
                stats["matched"] += 1
            fields, older = _merged(rows_by_symbol[symbol])
            stats["fields_from_older_answers"] += older
            q = fields["fiscal_quarter"]
            if day >= keep_from:
                out.calendar.append(
                    {
                        "source_code": NASDAQ,
                        "symbol": symbol,
                        "report_date": day,
                        "security_id": sid,
                        "name": fields["name"],
                        "eps_consensus": fields["eps_consensus"],
                        "eps_previous": fields["eps_previous"],
                        "num_estimates": fields["num_estimates"],
                        "period_ending": q[0] if q else None,
                        "reporting_time": fields["reporting_time"] or "not-supplied",
                        "as_of": fetched,
                    }
                )
            else:
                stats["calendar_too_old"] += 1
            actual = fields["eps_actual"]
            if actual is None or not sid:
                continue
            if q is None:
                stats["no_quarter"] += 1
                continue
            stats["reported"] += 1
            consensus = fields["eps_consensus"]
            out.history.append(
                {
                    "security_id": sid,
                    "period_ending": q[1],
                    "source_code": NASDAQ,
                    "eps_actual": actual,
                    "eps_estimated": consensus,
                    "surprise": None if consensus is None else round(actual - consensus, 6),
                    # NASDAQ'S `surprise` IS A PERCENT ALREADY: 8.46 is 8.46%.
                    "surprise_pct": fields["surprise_pct"],
                    "reported_date": day,
                    "as_of": fetched,
                }
            )
    return out


def _zone(summary: yahoo_summary.Summary) -> ZoneInfo:
    name = summary.module("quoteType").get("timeZoneFullName")
    if isinstance(name, str) and name:
        try:
            return ZoneInfo(name)
        except (ZoneInfoNotFoundError, ValueError):
            pass
    return ZoneInfo("UTC")


def _answered_on(fetched: str | None, zone: ZoneInfo) -> date | None:
    """The day Yahoo answered, in the exchange's zone, or None when the stamp cannot be read."""
    if not fetched:
        return None
    try:
        moment = datetime.fromisoformat(fetched)
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(zone).date()


def _stamp(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int | float) or value <= 0:
        return None
    return int(value)


def _number(module: Mapping[str, Any], key: str) -> float | None:
    found = yahoo_summary.value(dict(module), key)
    if isinstance(found, bool) or not isinstance(found, int | float):
        return None
    number = float(found)
    return number if number == number and abs(number) != float("inf") else None


def normalise_yahoo(rows: Sequence[Mapping[str, Any]], *, today: date) -> Normalised:
    """Stored summaries to calendar and history rows, from each company's newest document.

    `answered` lists the companies whose newest document is a summary: their Yahoo calendar rows are
    replaced by what it states, which may be nothing.

    A DATE ALREADY PAST WHEN YAHOO ANSWERED CARRIES NO ESTIMATE. `calendarEvents` keeps the date
    of the report a company last made until it sets the next one, while `earningsAverage`, `Low`,
    `High` and `revenueAverage` are always the CURRENT quarter's, the one not yet reported.
    Measured on SAP's answer of 2026-11-19: the date was 2026-10-21, its average 1.98 matched
    `earningsTrend`'s `0q` (the quarter ending 2026-12-31), and the October report's own estimate
    was 1.83 (`earningsHistory`). Pairing them put "was expected 1.98" beside the wrong report.
    Judged by the day Yahoo answered, never the day of the parse, so a replay keeps an estimate that
    was right when it was fetched.
    """
    stats = {
        "documents": 0,
        "legacy_rows": 0,
        "unreadable": 0,
        "absent": 0,
        "dated": 0,
        "undated": 0,
        "calendar_too_old": 0,
        "past_without_estimate": 0,
        "quarters": 0,
        "quarters_without_actual": 0,
    }
    newest: dict[str, Mapping[str, Any]] = {}
    for row in sorted(rows, key=_fetch_order):
        sid = row.get("security_id")
        if sid is None:
            continue
        if row.get("body") is None:
            stats["legacy_rows"] += 1
            continue
        newest[str(sid)] = row

    out = Normalised(stats=stats)
    keep_from = today - timedelta(days=CALENDAR_DAYS)
    for sid, row in sorted(newest.items()):
        stats["documents"] += 1
        try:
            summary = yahoo_summary.parse(bytes(row["body"]))
        except yahoo_chart.YahooRefused:
            stats["unreadable"] += 1
            continue
        if summary.error is not None or not summary.modules:
            stats["absent"] += 1
            continue
        out.answered.append(sid)
        fetched = str(row.get("fetched_at") or "") or None
        symbol = str(row.get("asked_symbol") or "").strip()
        zone = _zone(summary)

        events = summary.module("calendarEvents").get("earnings")
        events = events if isinstance(events, dict) else {}
        moments = [s for s in (_stamp(v) for v in events.get("earningsDate") or []) if s]
        if moments and symbol:
            days = sorted({datetime.fromtimestamp(s, zone).date() for s in moments})
            if days[0] >= keep_from:
                stats["dated"] += 1
                price = summary.module("price")
                name = price.get("longName") or price.get("shortName")
                estimate = events.get("isEarningsDateEstimate")
                answered_on = _answered_on(fetched, zone)
                past = answered_on is not None and days[-1] < answered_on
                if past:
                    stats["past_without_estimate"] += 1
                out.calendar.append(
                    {
                        "source_code": YAHOO,
                        "symbol": symbol,
                        "report_date": days[0],
                        "report_date_end": days[-1] if len(days) > 1 else None,
                        "security_id": sid,
                        "name": name.strip() if isinstance(name, str) and name.strip() else None,
                        "eps_consensus": None if past else _number(events, "earningsAverage"),
                        "eps_low": None if past else _number(events, "earningsLow"),
                        "eps_high": None if past else _number(events, "earningsHigh"),
                        "revenue_consensus": None if past else _number(events, "revenueAverage"),
                        "is_date_estimate": estimate if isinstance(estimate, bool) else None,
                        "as_of": fetched,
                    }
                )
            else:
                stats["calendar_too_old"] += 1
        else:
            stats["undated"] += 1

        history = summary.module("earningsHistory").get("history")
        for entry in history if isinstance(history, list) else []:
            if not isinstance(entry, dict):
                continue
            stamp = _stamp(yahoo_summary.value(entry, "quarter"))
            actual = _number(entry, "epsActual")
            if stamp is None or actual is None:
                stats["quarters_without_actual"] += 1
                continue
            stats["quarters"] += 1
            estimate_eps = _number(entry, "epsEstimate")
            surprise_pct = _number(entry, "surprisePercent")
            out.history.append(
                {
                    "security_id": sid,
                    # A MONTH END AT MIDNIGHT UTC, so UTC is the right reading.
                    "period_ending": datetime.fromtimestamp(stamp, UTC).date(),
                    "source_code": YAHOO,
                    "eps_actual": actual,
                    "eps_estimated": estimate_eps,
                    "surprise": None if estimate_eps is None else round(actual - estimate_eps, 6),
                    # YAHOO'S `surprisePercent` IS A FRACTION: 0.303 is 30.3%.
                    "surprise_pct": None if surprise_pct is None else round(surprise_pct * 100, 4),
                    "reported_date": None,
                    "as_of": fetched,
                }
            )
    return out


# --- Alpha Vantage's calendar --------------------------------------------------------------------

#: Alpha Vantage's `timeOfTheDay`, in the vocabulary the calendar already holds (nasdaq's, which the
#: stock page renders). Blank is the commonest value (1,641 of 1,689 on 2026-12-22): not supplied.
_AV_TIMES = {"pre-market": "pre-market", "post-market": "after-hours", "": "not-supplied"}


def av_security_symbol(symbol: str) -> str:
    """Alpha Vantage's spelling of a share class (`MOG.A`) in ours (`MOG-A`)."""
    return symbol.strip().upper().replace(".", "-")


@dataclass(frozen=True)
class AlphaVantageAnswer:
    outcome: str
    rows: tuple[dict[str, str], ...] = ()


def read_alpha_vantage(body: bytes) -> AlphaVantageAnswer:
    """One stored answer, classified, with its CSV rows when it is the calendar."""
    outcome = alpha_vantage.classify(body)
    if outcome != "answered":
        return AlphaVantageAnswer(outcome)
    text = body.decode("utf-8", errors="replace").lstrip("﻿")
    rows = tuple(dict(r) for r in csv.DictReader(io.StringIO(text)))
    return AlphaVantageAnswer("answered", rows)


def _iso_date(text: Any) -> date | None:
    try:
        return date.fromisoformat(str(text).strip())
    except ValueError:
        return None


def normalise_alpha_vantage(
    rows: Sequence[Mapping[str, Any]], *, ids: Mapping[str, str]
) -> tuple[Normalised, tuple[date, date] | None]:
    """The newest readable answer to calendar rows, and the window of dates it covers.

    ONE ANSWER IS THE WHOLE FORWARD CALENDAR, so the newest one decides: a company it no longer
    lists has moved its report or reported. The window runs from the day the answer was asked for
    (`day`) to its last date; only rows inside it may be retracted, because the rows dated before it
    are the report dates the history is dated by.

    `ids` maps an upper-case symbol to its security; a symbol is looked up in our spelling first.
    """
    stats = {f"documents_{o}": 0 for o in alpha_vantage.OUTCOMES}
    stats.update({"legacy_rows": 0, "listed": 0, "matched": 0, "with_estimate": 0, "undated": 0})
    newest: tuple[Mapping[str, Any], AlphaVantageAnswer] | None = None
    for row in sorted(rows, key=_fetch_order, reverse=True):
        if row.get("body") is None:
            stats["legacy_rows"] += 1
            continue
        answer = read_alpha_vantage(bytes(row["body"]))
        stats[f"documents_{answer.outcome}"] += 1
        if newest is None and answer.outcome == "answered":
            newest = (row, answer)
    out = Normalised(stats=stats)
    if newest is None:
        return out, None
    document, answer = newest
    day = _iso_date(document.get("day"))
    fetched = str(document.get("fetched_at") or "") or None
    for item in answer.rows:
        symbol = str(item.get("symbol") or "").strip().upper()
        report = _iso_date(item.get("reportDate"))
        if not symbol or report is None:
            stats["undated"] += 1
            continue
        stats["listed"] += 1
        sid = ids.get(av_security_symbol(symbol)) or ids.get(symbol)
        stats["matched"] += sid is not None
        estimate = money(item.get("estimate"))
        stats["with_estimate"] += estimate is not None
        fiscal = _iso_date(item.get("fiscalDateEnding"))
        name = str(item.get("name") or "").strip()
        out.calendar.append(
            {
                "source_code": ALPHA_VANTAGE,
                "symbol": symbol,
                "report_date": report,
                "security_id": sid,
                "name": name or None,
                "eps_consensus": estimate,
                # THE FORM THE CALENDAR ALREADY HOLDS: the quarter's month, `2026-09`.
                "period_ending": fiscal.isoformat()[:7] if fiscal else None,
                "reporting_time": _AV_TIMES.get(
                    str(item.get("timeOfTheDay") or "").strip().lower(), "not-supplied"
                ),
                "as_of": fetched,
            }
        )
    dates = [r["report_date"] for r in out.calendar]
    if day is None:
        return out, None
    out.answered.append(day.isoformat())
    return out, (day, max([day, *dates]))


# --- Yahoo's per-ticker history, loaded once -----------------------------------------------------


@dataclass(frozen=True)
class Anchors:
    """What the stored history already says about one company's quarters.

    `reports` are nasdaq's (report date, quarter end) pairs, which date the overlap exactly.
    `residues` are the quarter-end months of the company's cycle, as `month % 3`.
    """

    reports: tuple[tuple[date, date], ...] = ()
    residues: frozenset[int] = frozenset()


def _month_end(year: int, month: int) -> date:
    return date(year, month, monthrange(year, month)[1])


def _quarter_before(report: date, residues: frozenset[int], lag_days: int) -> date | None:
    """The latest month end in the cycle that falls at least `lag_days` before the report."""
    limit = report - timedelta(days=lag_days)
    year, month = limit.year, limit.month
    for _ in range(14):
        end = _month_end(year, month)
        if month % 3 in residues and end <= limit:
            return end
        month -= 1
        if month == 0:
            year, month = year - 1, 12
    return None


def _report_day(row: Mapping[str, Any]) -> date | None:
    """The report's day in the exchange's zone: Yahoo's UTC moment plus its stated offset."""
    text = row.get("startdatetime")
    if not isinstance(text, str) or not text:
        return None
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    offset = row.get("gmtOffsetMilliSeconds")
    if isinstance(offset, int | float) and not isinstance(offset, bool):
        moment = moment + timedelta(milliseconds=offset)
    return moment.date()


def _finite(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    number = float(value)
    return number if number == number and abs(number) != float("inf") else None


#: THE LAG between a quarter's end and its report: the default, and the most a learned lag may be.
#: Measured 2026-12-22 on 2,230 reports nasdaq dates: requiring 7 days placed 2,206 correctly.
DEFAULT_LAG_DAYS = 7

#: A matched report within this many days of nasdaq's date is the same report.
SAME_REPORT_DAYS = 3


def normalise_yahoo_history(
    rows: Sequence[Mapping[str, Any]], *, anchors: Mapping[str, Anchors]
) -> Normalised:
    """Stored pages to history rows under `yfinance-history`, each dated to its fiscal quarter.

    THE ENDPOINT NAMES NO PERIOD (`quarter` reads `1` on every row), so it is derived:
      * a report nasdaq dates within 3 days gives nasdaq's quarter end;
      * otherwise the latest month end in the company's quarter cycle at least L days before the
        report. L is 7, or less where the company's matched reports show it reports sooner: its
        smallest lag less 3 days. A 52/53-week reporter such as COST reports BEFORE the month end
        its quarter is labelled with, so a fixed 7 misses it. NEVER MORE THAN 7: a lag learned
        upwards (a company whose matched reports were all annual, 60 days late) would push a quick
        quarterly report into the quarter before.
    Measured 2026-12-22 by leave-one-out over 1,282 nasdaq-dated reports of 30 US companies: this
    rule placed 1,282; the learned lag alone 1,280; a fixed 7 days 1,259 (every miss COST's).
    A quarter reached twice keeps the newer report. Each company's pages come from its newest fetch.
    """
    stats = {
        "pages": 0,
        "unreadable": 0,
        "companies": 0,
        "earnings_rows": 0,
        "other_events": 0,
        "without_figures": 0,
        "undated": 0,
        "matched_to_nasdaq": 0,
        "derived": 0,
        "no_quarter": 0,
        "quarters": 0,
        "collapsed": 0,
    }
    # EACH COMPANY'S PAGES COME FROM ONE RUN, THE NEWEST: a page of an older run must not be
    # read beside the newer answer's pages as if they were one answer.
    runs: dict[str, dict[str, list[Mapping[str, Any]]]] = {}
    for row in rows:
        sid = row.get("security_id")
        if sid is None or row.get("body") is None:
            continue
        runs.setdefault(str(sid), {}).setdefault(str(row.get("run_id") or ""), []).append(row)
    pages = {
        sid: max(
            by_run.values(), key=lambda docs: max(str(d.get("fetched_at") or "") for d in docs)
        )
        for sid, by_run in runs.items()
    }

    out = Normalised(stats=stats)
    for sid, documents in sorted(pages.items()):
        stats["companies"] += 1
        anchor = anchors.get(sid, Anchors())
        events: list[tuple[date, dict[str, Any], str | None]] = []
        for document in documents:
            stats["pages"] += 1
            answer = yahoo_earnings.read(bytes(document["body"]))
            if answer is None:
                stats["unreadable"] += 1
                continue
            fetched = str(document.get("fetched_at") or "") or None
            for item in answer.rows:
                if str(item.get("eventtype")) != yahoo_earnings.EARNINGS_EVENT:
                    stats["other_events"] += 1
                    continue
                stats["earnings_rows"] += 1
                actual = _finite(item.get("epsactual"))
                estimate = _finite(item.get("epsestimate"))
                if actual is None and estimate is None:
                    stats["without_figures"] += 1
                    continue
                day = _report_day(item)
                if day is None:
                    stats["undated"] += 1
                    continue
                events.append((day, item, fetched))
        matched: dict[date, date] = {}
        lags: list[int] = []
        for day, _, _ in events:
            near = [
                (abs((d - day).days), p)
                for d, p in anchor.reports
                if abs((d - day).days) <= SAME_REPORT_DAYS
            ]
            if near:
                period = min(near)[1]
                matched[day] = period
                lags.append((day - period).days)
        lag = min(DEFAULT_LAG_DAYS, min(lags) - SAME_REPORT_DAYS) if lags else DEFAULT_LAG_DAYS
        residues = anchor.residues or frozenset({0})
        by_quarter: dict[date, dict[str, Any]] = {}
        for day, item, fetched in events:
            found = matched.get(day)
            if found is not None:
                stats["matched_to_nasdaq"] += 1
            else:
                found = _quarter_before(day, residues, lag)
                if found is None:
                    stats["no_quarter"] += 1
                    continue
                stats["derived"] += 1
            period = found
            actual = _finite(item.get("epsactual"))
            estimate = _finite(item.get("epsestimate"))
            pct = _finite(item.get("epssurprisepct"))
            row = {
                "security_id": sid,
                "period_ending": period,
                "source_code": YAHOO_HISTORY,
                "eps_actual": actual,
                "eps_estimated": estimate,
                "surprise": None
                if actual is None or estimate is None
                else round(actual - estimate, 6),
                # ALREADY A PERCENT (AAPL 2025-05-01: 1.41), unlike `earningsHistory`'s fraction.
                "surprise_pct": pct,
                "reported_date": day,
                "as_of": fetched,
            }
            held = by_quarter.get(period)
            if held is not None:
                stats["collapsed"] += 1
                if held["reported_date"] >= day:
                    continue
            by_quarter[period] = row
        stats["quarters"] += len(by_quarter)
        out.history.extend(by_quarter[p] for p in sorted(by_quarter))
        out.answered.append(sid)
    return out


# --- Report dates for Yahoo's quarters -----------------------------------------------------------

#: A report falls this many days after its quarter's end at most, for the fallback match: 10-K
#: deadlines run to 90 days, and a foreign filer's a little more.
REPORT_WITHIN_DAYS = 100


def report_dates(
    history: Sequence[Mapping[str, Any]],
    calendar: Sequence[Mapping[str, Any]],
    *,
    today: date,
    extra: Mapping[str, date] | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """History rows with `reported_date` filled from the stored calendar, and how many were dated.

    Yahoo's `earningsHistory` carries no report date; the calendar does. In order:
      1. an Alpha Vantage or nasdaq row of the same security whose quarter month equals the
         quarter's (`2026-09`), the source's own statement of which quarter it reports;
      2. otherwise the earliest Yahoo date that is not an estimate, or a date the run supplies
         (`extra`: the day the after-report visit was asked for), 1 to 100 days after the quarter
         end.
    Only dates on or before `today` count. A row already dated is left as it is.
    """
    by_period: dict[tuple[str, str], list[date]] = {}
    loose: dict[str, list[date]] = {}
    for row in calendar:
        sid = row.get("security_id")
        day = row.get("report_date")
        if sid is None or not isinstance(day, date) or day > today:
            continue
        source = row.get("source_code")
        period = row.get("period_ending")
        if source in (ALPHA_VANTAGE, NASDAQ) and isinstance(period, str) and period:
            by_period.setdefault((str(sid), period[:7]), []).append(day)
        elif source == YAHOO and row.get("is_date_estimate") is False:
            loose.setdefault(str(sid), []).append(day)
    for sid, day in (extra or {}).items():
        if day <= today:
            loose.setdefault(str(sid), []).append(day)

    out: list[dict[str, Any]] = []
    dated = 0
    for row in history:
        new = dict(row)
        period = row.get("period_ending")
        if new.get("reported_date") is None and isinstance(period, date):
            sid = str(row.get("security_id"))
            exact = [d for d in by_period.get((sid, period.isoformat()[:7]), []) if d > period]
            near = [d for d in loose.get(sid, []) if 1 <= (d - period).days <= REPORT_WITHIN_DAYS]
            found = min(exact) if exact else (min(near) if near else None)
            if found is not None:
                new["reported_date"] = found
                dated += 1
        out.append(new)
    return out, dated
