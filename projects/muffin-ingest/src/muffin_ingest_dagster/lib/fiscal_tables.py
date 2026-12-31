"""Writing a security's fiscal calendar: replaced whole, and only when it changed.

THREE LANES WRITE CALENDARS (the SEC filer lane; and for companies SEC has none for, the Yahoo lane
and the lane that reads their accounts from their own reports), so the rule lives here once.

REPLACED WHOLE, NOT UPSERTED. A calendar is one answer about a company: a regime can disappear (a
transition re-read as an ordinary year) and a period can change which regime is canonical. An upsert
cannot retract, and flipping `is_canonical` row by row can collide with the partial unique index on
canonical labels part-way through. Deleting the security's calendar cascades to its periods.

ONLY WHEN IT CHANGED. The Yahoo lane re-derives every visited company's calendar, ~1,800 a day, and
nearly all are the same as yesterday's. Rewriting them would cost the dead tuples and WAL of
~100,000 rows a day to say nothing new, which is the upsert rule (rule 5) at the scale of a table.
"""

from calendar import monthrange
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any

from muffin_ingest.facets import fiscal
from muffin_ingest.writers import WriteResult, replace_scope, upsert

#: The columns that make a calendar what it is. `as_of` is when it was written, not what it says.
CALENDAR_COLUMNS = (
    "regime",
    "source_code",
    "year_end_month",
    "year_end_day",
    "is_52_53_week",
    "week_end_isodow",
    "first_year_end",
    "last_year_end",
    "change_kind",
)
PERIOD_COLUMNS = (
    "regime",
    "fiscal_year",
    "fiscal_period",
    "period_start",
    "period_end",
    "is_canonical",
    "is_observed",
    "is_recast",
    "source_code",
)

STORED_CALENDARS = (
    f"select security_id::text, {', '.join(CALENDAR_COLUMNS)} from market.fiscal_calendar "
    "where security_id = any(%s::uuid[])"
)
STORED_PERIODS = (
    f"select security_id::text, {', '.join(PERIOD_COLUMNS)} from market.fiscal_period "
    "where security_id = any(%s::uuid[])"
)

Rows = Sequence[Mapping[str, Any]]


def _shape(values: Sequence[Any]) -> tuple[str | None, ...]:
    """A row as text, so a stored `date` and an offered ISO string compare equal."""
    return tuple(None if v is None else str(v) for v in values)


def _stored(cur: Any, sql: str, sids: Sequence[str]) -> dict[str, set[tuple[str | None, ...]]]:
    cur.execute(sql, (list(sids),))
    out: dict[str, set[tuple[str | None, ...]]] = {sid: set() for sid in sids}
    for row in cur.fetchall():
        out.setdefault(str(row[0]), set()).add(_shape(row[1:]))
    return out


def replace_calendars(cur: Any, wanted: Mapping[str, tuple[Rows, Rows]]) -> Counter[str]:
    """Write each security's calendar and periods (`fiscal.rows`), unless the stored one is equal.

    `wanted` maps a security to its calendar rows and period rows. Returns `calendar_replaced`,
    `calendar_unchanged` and the period rows written.
    """
    stats: Counter[str] = Counter()
    if not wanted:
        return stats
    sids = sorted(wanted)
    calendars_held = _stored(cur, STORED_CALENDARS, sids)
    periods_held = _stored(cur, STORED_PERIODS, sids)
    for sid in sids:
        calendars, periods = wanted[sid]
        same = calendars_held[sid] == {
            _shape([c[k] for k in CALENDAR_COLUMNS]) for c in calendars
        } and periods_held[sid] == {_shape([p[k] for k in PERIOD_COLUMNS]) for p in periods}
        if same:
            stats["calendar_unchanged"] += 1
            continue
        replace_scope(
            cur,
            "market.fiscal_calendar",
            calendars,
            scope={"security_id": sid},
            conflict=["security_id", "regime"],
        )
        written: WriteResult = upsert(
            cur,
            "market.fiscal_period",
            periods,
            conflict=["security_id", "regime", "fiscal_year", "fiscal_period"],
            update=[
                c for c in PERIOD_COLUMNS if c not in ("regime", "fiscal_year", "fiscal_period")
            ]
            + ["as_of"],
        )
        stats["calendar_replaced"] += 1
        stats["calendar_period_rows"] += written.written
    return stats


#: Whose yearly rows date an observed calendar: a company's own reports, and Yahoo.
REPORTS = ("edinet", "dart", "nse")
PERIOD_ENDS = """
select security_id::text, source_code, period_type,
       array_agg(distinct period_ending order by period_ending)
  from market.security_statement
 where security_id = any(%s::uuid[]) and source_code = any(%s)
 group by 1, 2, 3
"""

#: The securities a SEC calendar already covers. SEC states a filer's years in its own reports, so
#: its calendar replaces an observed one and never the other way round.
SEC_CALENDARS = """
select distinct security_id::text from market.fiscal_calendar
 where security_id = any(%s::uuid[]) and source_code <> 'yfinance'
"""


def _year_ends(stated: Mapping[str, Sequence[date]]) -> list[date]:
    """Every year's end once, from the reports and Yahoo.

    YAHOO DATES A YEAR BY ITS MONTH'S LAST DAY, and its quarters too: 45 Japanese companies close on
    the 20th or the 15th (2026-12-31). Where it does, every year is dated so. The report's own day
    would put Yahoo's fourth quarter, eleven days later, in the year after. The filed statements
    keep their day, and `label_fiscal_periods` finds their year within twenty.
    """
    yahoo = stated.get("yfinance", ())
    filed = {day for source in REPORTS for day in stated.get(source, ())}
    if any(0 < abs((day - end).days) <= fiscal.SAME_END.days for day in filed for end in yahoo):
        filed = {day.replace(day=monthrange(day.year, day.month)[1]) for day in filed}
    older = {day for day in filed if all(abs(day - end) > fiscal.SAME_END for end in yahoo)}
    return sorted({*yahoo, *older})


def observe_calendars(cur: Any, sids: Sequence[str], *, as_of: str) -> Counter[str]:
    """Each company's calendar from the periods its reports and Yahoo state, then its labels.

    OBSERVED, NOT STATED: no filing names a year here, so each is labelled by the calendar year of
    its end. That is why SEC's calendar wins wherever it exists, and this never touches one. The
    rows keep Yahoo's source code, which is what tells an observed calendar from SEC's.

    EVERY COMPANY GIVEN IS LABELLED, SEC's included: a Yahoo row for a period SEC also reports takes
    its label from SEC's calendar, which is what lets the serving view show the period once.
    """
    stats: Counter[str] = Counter()
    cur.execute(SEC_CALENDARS, (list(sids),))
    by_sec = {str(r[0]) for r in cur.fetchall()}
    cur.execute(PERIOD_ENDS, (list(sids), [*REPORTS, "yfinance"]))
    ends: dict[str, dict[str, dict[str, list[date]]]] = {}
    for sid, source, period_type, days in cur.fetchall():
        ends.setdefault(str(sid), {}).setdefault(str(period_type), {})[str(source)] = list(days)
    wanted: dict[str, tuple[Rows, Rows]] = {}
    for sid in sids:
        if sid in by_sec:
            stats["calendar_from_sec"] += 1
            continue
        held = ends.get(sid, {})
        years = _year_ends(held.get("annual", {}))
        if not years:
            stats["no_annual_periods"] += 1
            continue
        calendar = fiscal.calendar_from_periods(
            years,
            held.get("quarter", {}).get("yfinance", ()),
            held.get("half", {}).get("yfinance", ()),
        )
        stats.update({f"fiscal_{k}": v for k, v in calendar.stats.items()})
        if not calendar.regimes:
            stats["no_calendar"] += 1
            continue
        wanted[sid] = fiscal.rows(calendar, security_ids=[sid], source="yfinance", as_of=as_of)
    stats.update(replace_calendars(cur, wanted))
    cur.execute("select market.label_fiscal_periods(%s::uuid[])", (list(sids),))
    labelled = cur.fetchone()
    stats["labelled"] = int(labelled[0]) if labelled and labelled[0] is not None else 0
    return stats
