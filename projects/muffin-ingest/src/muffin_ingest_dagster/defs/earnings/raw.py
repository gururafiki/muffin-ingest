"""Stage 1 of the earnings family: what each provider said, kept whole (umbrella
docs/specs/2026-12-22-us-earnings-after-nasdaq.md).

  * `raw_alpha_vantage_calendar`  Alpha Vantage's three-month US calendar, one request a day.
  * `raw_yahoo_after_report`      Yahoo's earnings modules for each company that reported on a day,
                                  asked the next morning.
  * `raw_yahoo_earnings_history`  Yahoo's per-ticker history (1993 to mid-2025), loaded once.
"""

import json
import time
from collections.abc import Mapping
from datetime import UTC, date, datetime
from functools import partial
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import company, prices
from muffin_ingest.providers import alpha_vantage, yahoo_chart, yahoo_earnings, yahoo_summary
from muffin_ingest.providers.documents import Document, DocumentRefused
from muffin_ingest.providers.yahoo_session import Session

from muffin_ingest_dagster.defs.companies.raw import _Asker, _Stop, _Visit, read_summary
from muffin_ingest_dagster.defs.earnings import partitions as earnings_partitions
from muffin_ingest_dagster.defs.earnings.partitions import (
    FRESH,
    HISTORY_COMPANIES_PER_RUN,
    REPORT_DAYS_PER_RUN,
    alpha_vantage_days,
    report_days,
    us_earnings_history,
)
from muffin_ingest_dagster.defs.prices.partitions import PROVIDER
from muffin_ingest_dagster.lib import partitioned
from muffin_ingest_dagster.lib.resources import Postgres

# --- Alpha Vantage -------------------------------------------------------------------------------


@dg.asset(
    io_manager_key="parquet_io",
    group_name="earnings",
    kinds={"alphavantage", "parquet"},
    # EVERY ANSWER IS KEPT: a day asked twice holds both, and stage 2 reads the newest.
    metadata={"merge_on": ["day", "fetched_at"]},
    partitions_def=alpha_vantage_days,
    pool="alphavantage",
    freshness_policy=FRESH,
    description="Alpha Vantage's earnings calendar as asked each day: three months of US reports.",
)
def raw_alpha_vantage_calendar(context: AssetExecutionContext) -> Any:
    """One request: the whole US forward calendar as Alpha Vantage states it today.

    ONLY TODAY CAN BE ASKED. Alpha Vantage serves no past snapshot, so a partition other than
    today's fails rather than filing today's answer under another day.

    A DAY MATERIALISES ONLY IF ALPHA VANTAGE ANSWERED. A spent quota is a 200 with an `Information`
    field, and filing it would claim we hold the day's calendar.
    """
    today = datetime.now(UTC).date().isoformat()
    keys = list(context.partition_keys)
    if keys != [today]:
        raise dg.Failure(
            description=f"Alpha Vantage answers only today's calendar ({today}); asked for {keys}"
        )
    try:
        document = alpha_vantage.fetch_calendar()
    except DocumentRefused as exc:
        raise dg.Failure(description=f"calendar not answered: {exc}") from exc
    outcome = alpha_vantage.classify(document.body)
    lines = max(0, len(document.body.splitlines()) - 1)
    metadata: dict[str, Any] = {
        "requested": 1,
        "outcome": outcome,
        "bytes": len(document.body),
        "rows": lines,
    }
    if outcome != "answered":
        raise dg.Failure(
            description=f"Alpha Vantage did not answer with the calendar: {outcome}",
            metadata=metadata,
        )
    context.add_output_metadata(metadata)
    row = document.as_row(context.run.run_id)
    row.update({"day": today, "provider": alpha_vantage.PROVIDER})
    return [row]


# --- The visit after a report --------------------------------------------------------------------

#: THE COMPANIES THAT REPORTED ON A DAY, as the stored calendar states it: Alpha Vantage's dates and
#: Yahoo's dates that are not estimates. A Yahoo estimate is a guess, and asking on a guess costs a
#: request that usually finds nothing new; the weekly visit still reaches the company.
REPORTERS = """
select distinct security_id::text
  from market.earnings_calendar
 where report_date = %s
   and security_id is not null
   and (source_code = 'alpha-vantage' or (source_code = 'yfinance' and is_date_estimate is false))
"""

#: Every outcome a company can have in an after-report run. They partition the companies asked.
AFTER_REPORT_OUTCOMES = ("answered", "empty", "absent", "unreadable", "transport", "unasked")


class AfterReportRun(dg.Config):
    """What bounds a run, rather than what it fetches."""

    #: Cap the companies asked about, heaviest first. For a first look, never for steady state.
    limit: int | None = None
    budget_seconds: int = earnings_partitions.REPORT_BUDGET_SECONDS


@dg.asset(
    io_manager_key="parquet_io",
    group_name="earnings",
    kinds={"yahoo", "parquet"},
    metadata={"merge_on": ["security_id", "fetched_at"]},
    partitions_def=report_days,
    backfill_policy=dg.BackfillPolicy.multi_run(REPORT_DAYS_PER_RUN),
    pool="yfinance",
    freshness_policy=FRESH,
    description="Yahoo's earnings modules for each company that reported on a day, asked the "
    "next morning.",
)
def raw_yahoo_after_report(
    context: AssetExecutionContext, config: AfterReportRun, postgres: Postgres
) -> Any:
    """One request per company, for `yahoo_summary.EARNINGS_MODULES` only (3.9 KB for AAPL).

    A STOP IS NEVER AN ABSENCE, AND A STOPPED DAY DOES NOT MATERIALISE. A throttle or a refused
    session leaves the rest `unasked`, and the run fails, so the schedule asks the day again. A
    company whose single request did not answer is counted `transport` and left to its weekly visit.
    """
    (day,) = context.partition_keys
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(REPORTERS, (date.fromisoformat(day),))
            reporters = {str(r[0]) for r in cur.fetchall()}
        subjects = [
            s
            for s in prices.askable_subjects(conn, provider=PROVIDER.code)
            if s.security_id in reporters
        ]
    askable = len(subjects)
    if config.limit is not None:
        subjects = subjects[: config.limit]

    visit = _Visit(stats={f"summary_{o}": 0 for o in AFTER_REPORT_OUTCOMES})
    asker = _Asker(visit, modules=yahoo_summary.EARNINGS_MODULES)
    deadline = time.monotonic() + config.budget_seconds
    for index, subject in enumerate(subjects):
        remaining = len(subjects) - index
        if time.monotonic() >= deadline:
            visit.count("summary_unasked", remaining)
            break
        try:
            document = asker.summary(subject.symbol)
        except _Stop as stop:
            visit.count("summary_unasked", remaining)
            context.log.warning("%s; stopping with %s companies unasked", stop, remaining)
            break
        except yahoo_chart.YahooRefused as exc:
            try:
                asker.refused(exc)
            except _Stop as stop:
                visit.count("summary_unasked", remaining)
                context.log.warning("%s; stopping with %s companies unasked", stop, remaining)
                break
            visit.count("summary_transport")
            continue
        asker.answered()
        _, outcome = read_summary(document.body)
        visit.count(f"summary_{outcome}")
        visit.count("bytes", len(document.body))
        for row in company.raw_rows(subject, document, run_id=context.run.run_id):
            visit.summaries.append({**row, "day": day})

    stats = {o: visit.stats.get(f"summary_{o}", 0) for o in AFTER_REPORT_OUTCOMES}
    metadata: dict[str, Any] = {
        "requested": len(reporters),
        # Reporters the price lane cannot ask: no symbol, not an equity, or a symbol Yahoo rejected
        # alone within 30 days. Counted so the outcomes plus these sum to `requested`.
        "not_askable": len(reporters) - askable,
        "limited_out": askable - len(subjects),
        **stats,
        "documents": len(visit.summaries),
        "sessions": visit.stats.get("sessions", 0),
        "crumb_rejected": visit.stats.get("crumb_rejected", 0),
        "calls": visit.stats.get("calls", 0),
        "bytes": visit.stats.get("bytes", 0),
        "throttled": visit.stats.get("throttled", 0),
    }
    if stats["unasked"]:
        raise dg.Failure(
            description=f"{stats['unasked']} of {len(subjects)} companies unasked on {day}; "
            f"last error: {visit.last_error}",
            metadata=metadata,
        )
    context.add_output_metadata(metadata)
    return visit.summaries


# --- Yahoo's per-ticker history, loaded once -----------------------------------------------------

#: Every outcome a company can have in a history run. They partition the companies asked.
HISTORY_OUTCOMES = ("answered", "empty", "unreadable", "transport", "unasked")


class HistoryRun(dg.Config):
    limit: int | None = None
    budget_seconds: int = 1500


@dg.asset(
    io_manager_key="parquet_io",
    group_name="earnings",
    kinds={"yahoo", "parquet"},
    metadata={"merge_on": ["security_id", "run_id", "page"]},
    partitions_def=us_earnings_history,
    backfill_policy=dg.BackfillPolicy.multi_run(HISTORY_COMPANIES_PER_RUN),
    pool="yfinance",
    description="Yahoo's per-ticker earnings history for each US company, 1993 to mid-2025, "
    "loaded once.",
)
def raw_yahoo_earnings_history(
    context: AssetExecutionContext, config: HistoryRun, postgres: Postgres
) -> Any:
    """One request per company (another page only past 250 rows, which no company measured has).

    A RUN THAT STOPS FAILS, because every partition of a range run is materialised together and an
    unasked company would read as loaded. A company whose request did not answer is counted
    `transport`, named in the metadata, and left to a re-run of its partition.
    """
    wanted = set(context.partition_keys)
    with postgres.connect() as conn:
        subjects = [
            s
            for s in prices.askable_subjects(conn, provider=PROVIDER.code)
            if s.security_id in wanted
        ]
    askable = len(subjects)
    if config.limit is not None:
        subjects = subjects[: config.limit]

    visit = _Visit(stats={o: 0 for o in HISTORY_OUTCOMES})
    asker = _Asker(visit)
    deadline = time.monotonic() + config.budget_seconds
    rows: list[dict[str, Any]] = []
    transport: list[str] = []
    for index, subject in enumerate(subjects):
        remaining = len(subjects) - index
        if time.monotonic() >= deadline:
            visit.count("unasked", remaining)
            break
        symbol = subject.symbol
        try:
            pages = asker.with_session(partial(_history_of, symbol))
        except _Stop as stop:
            visit.count("unasked", remaining)
            context.log.warning("%s; stopping with %s companies unasked", stop, remaining)
            break
        except yahoo_chart.YahooRefused as exc:
            try:
                asker.refused(exc)
            except _Stop as stop:
                visit.count("unasked", remaining)
                context.log.warning("%s; stopping with %s companies unasked", stop, remaining)
                break
            visit.count("transport")
            transport.append(symbol)
            continue
        asker.answered()
        answers = [yahoo_earnings.read(p.body) for p in pages]
        if any(a is None for a in answers):
            visit.count("unreadable")
        elif any(a.rows for a in answers if a is not None):
            visit.count("answered")
        else:
            visit.count("empty")
        offset = 0
        for page, (document, answer) in enumerate(zip(pages, answers, strict=True)):
            visit.count("bytes", len(document.body))
            rows.append(
                {
                    **document.as_row(context.run.run_id),
                    "security_id": subject.security_id,
                    "asked_symbol": symbol,
                    "page": page,
                    # THE QUESTION BESIDE THE ANSWER: the body is a POST and the URL cannot say it.
                    "query": json.dumps(yahoo_earnings.query(symbol, offset)),
                }
            )
            offset += len(answer.rows) if answer else 0

    stats = {o: visit.stats.get(o, 0) for o in HISTORY_OUTCOMES}
    metadata: dict[str, Any] = {
        "requested": len(wanted),
        "not_askable": len(wanted) - askable,
        "limited_out": askable - len(subjects),
        **stats,
        "pages": len(rows),
        "transport_symbols": ", ".join(transport[:50]),
        "sessions": visit.stats.get("sessions", 0),
        "calls": visit.stats.get("calls", 0),
        "bytes": visit.stats.get("bytes", 0),
        "throttled": visit.stats.get("throttled", 0),
    }
    if stats["unasked"]:
        raise dg.Failure(
            description=f"{stats['unasked']} of {len(subjects)} companies unasked; "
            f"last error: {visit.last_error}",
            metadata=metadata,
        )
    context.add_output_metadata(metadata)
    return partitioned.by_partition(context, rows, key=_security_of)


def _security_of(row: Mapping[str, Any]) -> str:
    return str(row["security_id"])


def _history_of(symbol: str, session: Session) -> list[Document]:
    return yahoo_earnings.fetch(symbol, session)
