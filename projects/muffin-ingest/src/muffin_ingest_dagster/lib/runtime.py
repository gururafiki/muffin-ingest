"""How long a scheduled run may take before Dagster ends it.

`run_monitoring` in muffin-deployment's `stack/dagster/dagster.yaml` ends any run that outlives
`max_runtime_seconds` (six hours), unless the run carries `dagster/max_runtime`, which is read per
run (`check_run_timeout`, in `_daemon/monitoring/run_monitoring.py` of dagster 1.13.22). The clock
starts when the run STARTS, not when it is queued, so a run waiting on a pool is never ended for
waiting.

WHY A LIMIT AT ALL. Pools run at `granularity: run`, so a run holds its provider's slot until it
ends: venue walk `d89bb306` hung for 26.8 hours on 2026-09-21 holding the OpenFIGI pool. Each value
below comes from that job's measured run times, 2026-09-20..10-04.
"""

import math
import time

import dagster as dg

# PRIVATE MODULE, IMPORTED ON PURPOSE, as `priority.py` does: a literal would keep working if
# Dagster renamed the tag, and would then limit nothing, silently.
from dagster._core.storage.tags import MAX_RUNTIME_SECONDS_TAG

#: A SHORT JOB: the FX and index lanes, the heartbeat, the weekly registries, the fund directory.
#: Their p99 was 41 s at most. Five minutes is a floor rather than three times that, because the
#: monitor polls every 120 s: a tighter limit buys nothing but a run ended on a slow minute.
SHORT_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "300"}

#: ONE NIGHTLY PRICE RUN, at most 25 securities. Its p99 was 79 s, but the slowest real run took
#: 579 s, because a security with nothing stored is fetched for its whole history. Three times the
#: p99 (237 s) would end those runs every night, and a new security would never get its history: a
#: hang turned into a policy. Thirty minutes is three times the slowest run.
PRICE_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE COMPANY RUN, at most 100 companies. Each costs at most three requests at 1.4 s, so a full
#: run is ~7 minutes and its own budget stops asking at 15. Thirty minutes is twice that budget,
#: for stage 2 and a slow provider, and well short of the six-hour default that would let a hung
#: run hold the `yfinance` pool through the price night.
COMPANY_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE PROMOTION PROBE: ~1,000 chart requests at 1.4 s is ~24 minutes, and its own budget stops
#: asking at 45. An hour is that budget and a slow provider, and short of the six-hour default that
#: would let a hung probe hold the `yfinance` pool into the price night.
PROMOTION_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "3600"}

#: ONE SEC RUN: a day of the index and its Form 4s (~160-370 a day for tracked issuers, measured
#: 2026-10-19..23, at 5 requests a second: about a minute), or a chunk of 50 filers (company facts,
#: submissions and any older page not held, bounded by its own 15-minute budget). Thirty minutes is
#: twice that budget, for stage 2 and a slow SEC, and short of the six-hour default that would let a
#: hung run hold the `sec` pool into the next day's index.
SEC_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE CNINFO RUN: 25 searches and the reports due, bounded by its own 15-minute and 300 MB budget,
#: then each report read in a child of its own. Thirty minutes is twice that budget.
CNINFO_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE PASS OVER DAGSTER'S EVENT LOG: it stops deleting at 15 minutes and then vacuums two tables.
#: Thirty minutes is twice that budget. The first passes use all of it; a daily one takes a minute.
EVENT_LOG_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE DART RUN: ten filers' lists and the archives due, bounded by its own 15-minute budget (a cold
#: archive takes 70-100 s from the node), or the registry, one 3.6 MB ZIP in ~6 minutes (346 s,
#: 2026-11-16). Thirty minutes is twice the budget.
DART_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE NSE RUN: 25 filers' results lists (each behind a cookie handshake) and the instances due,
#: bounded by its own 15-minute budget. Thirty minutes is twice that budget.
NSE_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE INSIDER DATA SET: one 8-14 MB zip (measured 2006q1-2026q1), read in 1.1-1.5 s, then a
#: quarter's ~80-125 thousand rows written. Fifteen minutes.
SEC_DATASET_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "900"}

#: ONE EDINET RUN: thirty days' lists (~1-2.5 s each, paced a second apart), or ten filers'
#: archives due, bounded by their own 15-minute budget (an archive is 0.6-2.6 MB in 3.6-8 s from
#: the node, measured 2026-11-27). Thirty minutes is twice that budget.
EDINET_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE MOPS RUN: ten filers' lists and the annual reports due, one request every seven seconds
#: (MOPS refuses above ~15 a minute), bounded by its own 15-minute budget. Thirty minutes is twice
#: that budget.
MOPS_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE HKEX RUN: ten filers' annual reports due, ~6 MB each three seconds apart, bounded by its own
#: 15-minute and 300 MB budgets, then read at ~2 s each. Thirty minutes is twice that budget.
HKEX_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}

#: ONE ESEF RUN: five filers' lists and the annual reports due, one request every eight seconds,
#: bounded by its own 15-minute budget. Thirty minutes is twice that budget.
XBRL_ORG_RUN: dict[str, str] = {MAX_RUNTIME_SECONDS_TAG: "1800"}


#: How long before its run's limit a step starts no more work: one report's read (`cn_child` allows
#: a document 120 s) and its write fit in it.
STOP_MARGIN_SECONDS = 180.0


def stop_at(context: dg.AssetExecutionContext, margin: float = STOP_MARGIN_SECONDS) -> float:
    """The time (`time.time()`) past which a step starts no more work, so that its run ends by
    itself rather than being ended: the run's own `dagster/max_runtime`, counted from when the run
    started, less `margin`. Infinity for a run with no limit.

    WHY. A segment lane's stage 2 reads every due report its raw holds, with no budget of its own.
    After a parser bump that is every report of every filer in the run: CNINFO's floor runs after
    version 25 named ~500 reports each, stage 2 ran past 30 minutes, and Dagster ended six of them
    on 2026-12-15/16. The work done was kept (each report is marked as it is written), but every
    such run read as a failure and fired the failed-run alert. Stopping at this time leaves the rest
    due and counted (`unreached`), as stage 1's budget does for the requests it does not make."""
    limit = context.run.tags.get(MAX_RUNTIME_SECONDS_TAG)
    if limit is None:
        return math.inf
    record = context.instance.get_run_record_by_id(context.run.run_id)
    started = record.start_time if record is not None and record.start_time else time.time()
    return started + float(limit) - margin
