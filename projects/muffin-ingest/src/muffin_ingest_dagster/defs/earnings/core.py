"""Stage 2 of the earnings family: each source's stored answers read into the earnings tables
(umbrella docs/specs/2026-12-22-us-earnings-after-nasdaq.md).

  * `alpha_vantage_earnings`       the US forward calendar, under `alpha-vantage`.
  * `yahoo_earnings`               the company lane's summaries: Yahoo's next date and last four
                                   quarters, under `yfinance` (no request: the lane stores them).
  * `yahoo_earnings_after_report`  the quarters of the companies that reported on a day.
  * `yahoo_earnings_history`       Yahoo's frozen per-ticker history, under `yfinance-history`.

No asset here makes a provider request.
"""

from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, date, datetime
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import earnings
from muffin_ingest.writers import WriteResult, retract_unproduced, upsert

from muffin_ingest_dagster.defs.companies.partitions import COMPANY_PARTITIONS_PER_RUN
from muffin_ingest_dagster.defs.companies.raw import SUMMARY
from muffin_ingest_dagster.defs.earnings.partitions import (
    FRESH,
    HISTORY_COMPANIES_PER_RUN,
    REPORT_DAYS_PER_RUN,
    alpha_vantage_days,
    report_days,
    us_earnings_history,
)
from muffin_ingest_dagster.defs.prices.partitions import security_partitions
from muffin_ingest_dagster.lib import partitioned
from muffin_ingest_dagster.lib.resources import Postgres

RAW_ALPHA_VANTAGE = dg.AssetKey("raw_alpha_vantage_calendar")
RAW_AFTER_REPORT = dg.AssetKey("raw_yahoo_after_report")
RAW_HISTORY = dg.AssetKey("raw_yahoo_earnings_history")

#: THE KEYS CARRY THE PROVIDER (the 2026-11-22 cutover migration), so each source's rows for one
#: company sit side by side and the serving views choose.
CALENDAR_KEY = ["source_code", "symbol", "report_date"]
HISTORY_KEY = ["security_id", "period_ending", "source_code"]

HISTORY_VALUES = ["eps_actual", "eps_estimated", "surprise", "surprise_pct", "reported_date"]

#: The symbols every security answers to, so a provider's symbol finds its security.
SYMBOLS = "select upper(symbol), security_id::text from market.symbol_security"

#: The calendar rows that can date a quarter of these securities: only past dates.
CALENDAR_OF = """
select security_id::text, report_date, period_ending, source_code, is_date_estimate
  from market.earnings_calendar
 where security_id = any(%s::uuid[])
   and report_date <= current_date
"""

#: What the stored history says about these companies' quarters, for dating Yahoo's frozen rows.
ANCHORS_OF = """
select security_id::text, source_code, reported_date, period_ending
  from market.security_eps_history
 where security_id = any(%s::uuid[])
   and source_code in ('nasdaq', 'yfinance')
"""

#: The edge's prune: a date more than 90 days gone serves no page.
PRUNE = "delete from market.earnings_calendar where report_date < current_date - %s"

#: A RE-PARSE MAY NAME A PARTITION STAGE 1 NEVER REACHED, whose file does not exist yet.
_TOLERATE_MISSING = {"allow_missing_partitions": True}


def _written(prefix: str, result: WriteResult) -> dict[str, Any]:
    changed = -1 if result.changed is None else result.changed
    return {
        f"{prefix}_rows": result.written,
        f"{prefix}_changed": changed,
        f"{prefix}_collapsed": result.collapsed,
    }


def _securities(rows: Iterable[dict[str, Any]]) -> list[str]:
    return sorted({str(r["security_id"]) for r in rows if r.get("security_id")})


def _dated(
    cur: Any, history: list[dict[str, Any]], *, extra: dict[str, date] | None = None
) -> tuple[list[dict[str, Any]], int]:
    """`history` with each quarter's report date from the stored calendar
    (`earnings.report_dates`)."""
    if not history:
        return [], 0
    cur.execute(CALENDAR_OF, (_securities(history),))
    calendar = [
        {
            "security_id": r[0],
            "report_date": r[1],
            "period_ending": r[2],
            "source_code": r[3],
            "is_date_estimate": r[4],
        }
        for r in cur.fetchall()
    ]
    return earnings.report_dates(history, calendar, today=datetime.now(UTC).date(), extra=extra)


def _write_history(cur: Any, history: list[dict[str, Any]]) -> WriteResult:
    """A REPORT DATE ONCE STORED IS NEVER ERASED: a later read of the same quarter with no date
    (Yahoo's weekly visit, after the calendar row was pruned) keeps it."""
    return upsert(
        cur,
        "market.security_eps_history",
        history,
        conflict=HISTORY_KEY,
        update=[*HISTORY_VALUES, "as_of"],
        compare=HISTORY_VALUES,
        keep_when_null=["reported_date"],
    )


# --- Alpha Vantage -------------------------------------------------------------------------------


@dg.asset(
    ins={
        "raw_alpha_vantage_calendar": dg.AssetIn(key=RAW_ALPHA_VANTAGE, metadata=_TOLERATE_MISSING)
    },
    group_name="earnings",
    kinds={"postgres"},
    partitions_def=alpha_vantage_days,
    pool="sql",
    freshness_policy=FRESH,
    metadata={"table": "market.earnings_calendar"},
    description="Alpha Vantage's US forward calendar, under `alpha-vantage`.",
)
def alpha_vantage_earnings(
    context: AssetExecutionContext, postgres: Postgres, raw_alpha_vantage_calendar: Any
) -> dg.MaterializeResult[None]:
    """No provider call. One transaction.

    THE NEWEST ANSWER IS THE WHOLE FORWARD CALENDAR, so within its window (the day it was asked to
    its last date) the rows it no longer lists are retracted: a company that moved its report. The
    rows dated before the window stay: they are the report dates Yahoo's quarters are dated by,
    until the 90-day prune.
    """
    documents = partitioned.loaded_rows(raw_alpha_vantage_calendar)
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(SYMBOLS)
            ids = {str(symbol): str(sid) for symbol, sid in cur.fetchall()}
        parsed, window = earnings.normalise_alpha_vantage(documents, ids=ids)
        retracted = 0
        with conn.cursor() as cur:
            values = ["security_id", "name", "eps_consensus", "period_ending", "reporting_time"]
            calendar = upsert(
                cur,
                "market.earnings_calendar",
                parsed.calendar,
                conflict=CALENDAR_KEY,
                update=[*values, "as_of"],
                compare=values,
            )
            if window is not None:
                retracted = retract_unproduced(
                    cur,
                    "market.earnings_calendar",
                    parsed.calendar,
                    scope={"source_code": earnings.ALPHA_VANTAGE},
                    key=["symbol", "report_date"],
                    types={"symbol": "text", "report_date": "date"},
                    within={"report_date": window},
                ).retracted
            cur.execute(PRUNE, (earnings.CALENDAR_DAYS,))
            pruned = cur.rowcount if isinstance(cur.rowcount, int) else -1
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            **parsed.stats,
            **_written("calendar", calendar),
            "calendar_retracted": retracted,
            "calendar_pruned": pruned,
            "window": "" if window is None else f"{window[0]}..{window[1]}",
        }
    )


# --- Yahoo's summaries, from the company lane ----------------------------------------------------


@dg.asset(
    ins={"raw_yahoo_summary": dg.AssetIn(key=SUMMARY, metadata=_TOLERATE_MISSING)},
    group_name="earnings",
    kinds={"postgres"},
    partitions_def=security_partitions,
    backfill_policy=dg.BackfillPolicy.multi_run(COMPANY_PARTITIONS_PER_RUN),
    pool="sql",
    freshness_policy=FRESH,
    metadata={"table": "market.earnings_calendar, market.security_eps_history"},
    description="Yahoo's next date and last four quarters from the stored summaries, under "
    "`yfinance`.",
)
def yahoo_earnings(
    context: AssetExecutionContext, postgres: Postgres, raw_yahoo_summary: Any
) -> dg.MaterializeResult[None]:
    """No provider call: the company lane already stores these documents. One transaction.

    A COMPANY'S NEWEST SUMMARY STATES ITS ONE NEXT DATE, so Yahoo's other calendar rows for that
    company are retracted. Without that, a date Yahoo moved earlier would leave the old, later one
    standing as an upcoming report. The history accumulates: each document carries only four
    quarters, and an older one is still that quarter's figure. Each quarter is dated from the stored
    calendar (`earnings.report_dates`), since Yahoo's history carries no date.
    """
    documents = partitioned.loaded_rows(raw_yahoo_summary)
    parsed = earnings.normalise_yahoo(documents, today=datetime.now(UTC).date())
    by_company: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in parsed.calendar:
        by_company[row["security_id"]].append(row)
    retracted = 0
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            values = [
                "security_id",
                "name",
                "eps_consensus",
                "eps_low",
                "eps_high",
                "revenue_consensus",
                "is_date_estimate",
                "report_date_end",
            ]
            calendar = upsert(
                cur,
                "market.earnings_calendar",
                parsed.calendar,
                conflict=CALENDAR_KEY,
                update=[*values, "as_of"],
                compare=values,
            )
            for sid in parsed.answered:
                retracted += retract_unproduced(
                    cur,
                    "market.earnings_calendar",
                    by_company.get(sid, []),
                    scope={"security_id": sid, "source_code": earnings.YAHOO},
                    key=["symbol", "report_date"],
                    types={"symbol": "text", "report_date": "date"},
                ).retracted
            history, dated = _dated(cur, parsed.history)
            written = _write_history(cur, history)
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            **parsed.stats,
            **_written("calendar", calendar),
            "calendar_retracted": retracted,
            **_written("history", written),
            "history_dated": dated,
        }
    )


# --- The visit after a report --------------------------------------------------------------------


@dg.asset(
    ins={"raw_yahoo_after_report": dg.AssetIn(key=RAW_AFTER_REPORT, metadata=_TOLERATE_MISSING)},
    group_name="earnings",
    kinds={"postgres"},
    partitions_def=report_days,
    backfill_policy=dg.BackfillPolicy.multi_run(REPORT_DAYS_PER_RUN),
    pool="sql",
    freshness_policy=FRESH,
    metadata={"table": "market.security_eps_history"},
    description="The quarters of the companies that reported on a day, under `yfinance`, dated.",
)
def yahoo_earnings_after_report(
    context: AssetExecutionContext, postgres: Postgres, raw_yahoo_after_report: Any
) -> dg.MaterializeResult[None]:
    """No provider call. One transaction. THE HISTORY ONLY: the calendar stays the company lane's,
    whose whole summary states the next date.

    THE DAY THE COMPANIES WERE ASKED FOR DATES THEIR NEWEST QUARTER when no calendar row names it
    (`extra`): that is the day the calendar said they reported.
    """
    documents = partitioned.loaded_rows(raw_yahoo_after_report)
    parsed = earnings.normalise_yahoo(documents, today=datetime.now(UTC).date())
    extra = {
        str(d["security_id"]): date.fromisoformat(str(d["day"]))
        for d in documents
        if d.get("security_id") and d.get("day")
    }
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            history, dated = _dated(cur, parsed.history, extra=extra)
            written = _write_history(cur, history)
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            "documents": parsed.stats["documents"],
            "absent": parsed.stats["absent"],
            "unreadable": parsed.stats["unreadable"],
            "quarters": parsed.stats["quarters"],
            "quarters_without_actual": parsed.stats["quarters_without_actual"],
            **_written("history", written),
            "history_dated": dated,
        }
    )


# --- Yahoo's per-ticker history, loaded once -----------------------------------------------------


@dg.asset(
    ins={"raw_yahoo_earnings_history": dg.AssetIn(key=RAW_HISTORY, metadata=_TOLERATE_MISSING)},
    group_name="earnings",
    kinds={"postgres"},
    partitions_def=us_earnings_history,
    backfill_policy=dg.BackfillPolicy.multi_run(HISTORY_COMPANIES_PER_RUN),
    pool="sql",
    metadata={"table": "market.security_eps_history"},
    description="Yahoo's per-ticker history, each report dated to its fiscal quarter, under "
    "`yfinance-history`.",
)
def yahoo_earnings_history(
    context: AssetExecutionContext, postgres: Postgres, raw_yahoo_earnings_history: Any
) -> dg.MaterializeResult[None]:
    """No provider call. One transaction. Nothing is retracted: the source is frozen.

    Each report's quarter comes from nasdaq's report of the same company within 3 days, or is
    derived from the company's quarter cycle and report lag (`earnings.normalise_yahoo_history`).
    """
    documents = partitioned.loaded_rows(raw_yahoo_earnings_history)
    securities = _securities(documents)
    reports: dict[str, list[tuple[date, date]]] = defaultdict(list)
    residues: dict[str, set[int]] = defaultdict(set)
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            if securities:
                cur.execute(ANCHORS_OF, (securities,))
                for sid, source, reported, period in cur.fetchall():
                    residues[str(sid)].add(period.month % 3)
                    if source == earnings.NASDAQ and reported is not None:
                        reports[str(sid)].append((reported, period))
        anchors = {
            sid: earnings.Anchors(
                reports=tuple(sorted(reports.get(sid, []))),
                residues=frozenset(residues.get(sid, set())),
            )
            for sid in securities
        }
        parsed = earnings.normalise_yahoo_history(documents, anchors=anchors)
        with conn.cursor() as cur:
            written = upsert(
                cur,
                "market.security_eps_history",
                parsed.history,
                conflict=HISTORY_KEY,
                update=[*HISTORY_VALUES, "as_of"],
                compare=HISTORY_VALUES,
            )
        conn.commit()
    return dg.MaterializeResult(metadata={**parsed.stats, **_written("history", written)})
