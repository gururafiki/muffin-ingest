"""Stage 1 of Brazil's segment lane: the register, the yearly indexes and our filers' reports,
whole."""

import time
from collections import Counter
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import cvm as fc
from muffin_ingest.providers import cvm

from muffin_ingest_dagster.defs.cvm.partitions import (
    CVM_FILERS_PER_RUN,
    cvm_filers,
    cvm_years,
)
from muffin_ingest_dagster.defs.segments.raw import FRESH_FLOOR, _round_robin
from muffin_ingest_dagster.lib import partitioned
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.resources import Postgres

#: The raw assets, spelled once: stage 2 reads what they hold.
CVM_FILINGS = dg.AssetKey("raw_cvm_filings")
CVM_FILING = dg.AssetKey("cvm_filing")

#: The largest report fetched. The largest of ~100 sampled is 40 MB (2026-12-25).
MAX_REPORT_BYTES = 120 * 1024 * 1024

#: The register and the indexes are asked weekly; a fortnight with neither is a stopped schedule.
FRESH_TWO_WEEKS = dg.FreshnessPolicy.time_window(fail_window=timedelta(days=14))


class CvmListRun(dg.Config):
    #: Seconds between two yearly files.
    pace_seconds: float = 3.0


@dg.asset(
    pool="cvm",
    io_manager_key="parquet_io",
    group_name="segments",
    kinds={"cvm", "parquet"},
    freshness_policy=FRESH_TWO_WEEKS,
    metadata={"compression": "zstd", "row_group_rows": 1},
    description="CVM's register of companies, the last three years' files as published.",
)
def raw_cvm_register(context: AssetExecutionContext, config: CvmListRun) -> Any:
    """Three requests. THE NEWEST FILE ALONE MISSES COMPANIES: each files the form once a year, in
    May,
    so in January this year's holds only the few that re-filed."""
    this_year = time.gmtime().tm_year
    rows = []
    for n, year in enumerate(range(this_year, this_year - fc.REGISTERS, -1)):
        if n:
            time.sleep(config.pace_seconds)
        answer = cvm.yearly("FCA", year)
        rows.append(fc.row_of(answer, accession=str(year), run_id=context.run.run_id))
    if not any(r["outcome"] == "answered" for r in rows):
        raise dg.Failure(f"CVM has no register for any of {[r['accession'] for r in rows]}")
    context.add_output_metadata(
        {
            "requested": len(rows),
            "answered": sum(r["outcome"] == "answered" for r in rows),
            "absent": sum(r["outcome"] == "absent" for r in rows),
        }
    )
    return rows


@dg.asset(
    partitions_def=cvm_years,
    backfill_policy=dg.BackfillPolicy.single_run(),
    pool="cvm",
    io_manager_key="parquet_io",
    group_name="segments",
    kinds={"cvm", "parquet"},
    freshness_policy=FRESH_TWO_WEEKS,
    metadata={"compression": "zstd", "row_group_rows": 1},
    description="Every annual report the Brazilian market filed for a year, and its figures.",
)
def raw_cvm_report_index(context: AssetExecutionContext, config: CvmListRun) -> Any:
    """One request a year, ~10 MB, kept as sent: the index of the reports, and beside it every
    company's balance sheet, income statement and cash flow as tables. THE FILE IS REPLACED by a
    later one of the same year, which CVM rewrites whole every week.

    THE YEAR IN PROGRESS HAS NO FILE until a company whose year ended early files: a 404 there is
    kept
    as the absence it is."""
    rows: list[dict[str, Any]] = []
    placed: dict[int, str] = {}
    stats: Counter[str] = Counter()
    for n, key in enumerate(context.partition_keys):
        if n:
            time.sleep(config.pace_seconds)
        answer = cvm.yearly("DFP", int(key))
        row = fc.row_of(answer, accession=key, run_id=context.run.run_id)
        rows.append(row)
        placed[id(row)] = key
        stats[str(row["outcome"])] += 1
        if row["outcome"] == "answered":
            stats["reports"] += len(fc.parse_index(answer.document.body, int(key)))
            stats["bytes"] += len(answer.document.body)
    context.add_output_metadata(
        {
            "requested": len(context.partition_keys),
            **{k: stats[k] for k in ("answered", "absent", "reports", "bytes")},
        }
    )
    return partitioned.by_partition(context, rows, key=lambda row: placed[id(row)])


class CvmRun(dg.Config):
    """What bounds a run, and what an operator may ask beyond the queue."""

    #: Reports to fetch again whatever their marks and raw say, by filer (`{"005410": ["154872"]}`).
    reread: dict[str, list[str]] | None = None
    #: Wall-clock budget. The last report asked for may take five minutes more.
    budget_seconds: int = 900
    #: Stop asking for reports once the run holds this many bytes: a run keeps what it fetched in
    #: memory until it is filed.
    budget_bytes: int = 300_000_000
    #: Seconds between requests. CVM's host spends most of a minute on each.
    pace_seconds: float = 3.0
    #: How often one report is asked for while CVM answers its error page.
    attempts: int = 4
    #: Stop once this many reports in a row could not be had: the host, not the reports.
    give_up_after: int = 3


#: How a report's fetch can end. They sum to `reports_named`.
REPORT_OUTCOMES = (
    "answered",
    "absent",
    "too_large",
    "not_ready",
    "refused",
    "transport",
    "held_already",
    "unasked",
)


@dg.asset(
    partitions_def=cvm_filers,
    # EVERY YEAR'S INDEX FEEDS EVERY FILER, so the dependency is on them all.
    deps=[dg.AssetDep(CVM_FILING, partition_mapping=dg.AllPartitionMapping())],
    backfill_policy=dg.BackfillPolicy.multi_run(CVM_FILERS_PER_RUN),
    pool="cvm",
    io_manager_key="parquet_io",
    group_name="segments",
    kinds={"cvm", "parquet"},
    freshness_policy=FRESH_FLOOR,
    # ONE DOCUMENT PER ROW GROUP (muffin-ingest#177): a filer's file holds every report fetched for
    # it, tens of megabytes each, and a row group is the unit Parquet decodes.
    metadata={"merge_on": list(fc.MERGE_ON), "compression": "zstd", "row_group_rows": 1},
    description="Each Brazilian filer's annual reports not yet read, the filing kept whole.",
)
def raw_cvm_filings(
    context: AssetExecutionContext, config: CvmRun, postgres: Postgres, raw_store: RawStore
) -> Any:
    """Every report of the run's filers that `security_filing` lists, that is not read at the
    current parser version and that raw does not hold, in rounds across the filers, newest first.

    CVM'S ERROR PAGE IS NOT AN ABSENCE. A report is asked for again (`attempts`); one that never
    came is recorded absent only where the same run was then served another report, so the host was
    well and
    the report is what is missing. Otherwise it stays due."""
    keys = list(context.partition_keys)
    run_id = context.run.run_id
    reread = {k: set(v) for k, v in (config.reread or {}).items()}
    stats: Counter[str] = Counter({f"report_{o}": 0 for o in REPORT_OUTCOMES})
    queues: dict[str, list[str]] = {}
    with postgres.connect() as conn:
        found = fc.filers(conn, keys)
        for key in keys:
            if key not in found:
                stats["not_askable"] += 1
                continue
            asked = reread.get(key, set())
            due = fc.filings(conn, found[key].security_ids, sorted(asked))
            held = fc.held_reports(
                raw_store.stored_rows_for(
                    CVM_FILINGS, key, ("accession", "outcome", "fetched_at", "run_id")
                )
            )
            queue = []
            for filing in reversed(due):
                if filing.accession in held and filing.accession not in asked:
                    stats["report_held_already"] += 1
                else:
                    queue.append(filing.accession)
            queues[key] = queue

    rows: list[dict[str, Any]] = []
    placed: dict[int, str] = {}
    waiting: list[tuple[str, str, cvm.Answer]] = []
    deadline = time.monotonic() + config.budget_seconds
    stopped: str | None = None
    missed = 0
    plan = _round_robin(queues)

    def keep(key: str, row: dict[str, Any]) -> None:
        rows.append(row)
        placed[id(row)] = key
        stats[f"report_{row['outcome']}"] += 1

    for n, (key, accession) in enumerate(plan):
        if stopped is None and time.monotonic() >= deadline:
            stopped = "the time budget is spent"
        if stopped is None and stats["bytes"] >= config.budget_bytes:
            stopped = "the byte budget is spent"
        if stopped is None and missed >= config.give_up_after:
            stopped = f"CVM served none of the last {missed} reports asked for"
        if stopped is not None:
            stats["report_unasked"] += 1
            continue
        if n:
            time.sleep(config.pace_seconds)
        try:
            answer = _asked(accession, config, deadline, lambda: stats.update(["error_pages"]))
        except cvm.CvmRefused as exc:
            stats["report_refused"] += 1
            stopped = str(exc)
            continue
        except cvm.CvmTransport as exc:
            context.log.warning("%s", exc)
            stats["report_transport"] += 1
            missed += 1
            continue
        except cvm.CvmNotReady as exc:
            context.log.warning("%s", exc)
            waiting.append((key, accession, exc.answer))
            missed += 1
            continue
        missed = 0
        stats["bytes"] += len(answer.document.body)
        keep(key, fc.row_of(answer, accession=accession, run_id=run_id))
        # SERVED ANOTHER SINCE: the ones that never came are what CVM does not have.
        for gone_key, gone, page in waiting:
            keep(gone_key, fc.unavailable_row(page, accession=gone, run_id=run_id))
        waiting.clear()
    stats["report_not_ready"] += len(waiting)
    if stopped is not None:
        context.log.warning("%s; %s reports unasked", stopped, stats["report_unasked"])

    context.add_output_metadata(
        {
            "requested": len(keys),
            "not_askable": stats["not_askable"],
            "reports_named": stats["report_held_already"] + len(plan),
            "report_outcomes": sum(stats[f"report_{o}"] for o in REPORT_OUTCOMES),
            "bytes": stats["bytes"],
            "error_pages": stats["error_pages"],
            **{f"report_{o}": stats[f"report_{o}"] for o in REPORT_OUTCOMES},
        }
    )
    stored = context.instance.get_materialized_partitions(CVM_FILINGS)
    return partitioned.by_partition(
        context,
        rows,
        key=lambda row: placed[id(row)],
        unchanged=[k for k in keys if k in stored],
    )


def _asked(accession: str, config: CvmRun, deadline: float, page: Callable[[], None]) -> cvm.Answer:
    """One report, asked for again while CVM answers its error page and time is left."""
    for attempt in range(1, config.attempts + 1):
        try:
            return cvm.report(accession, max_bytes=MAX_REPORT_BYTES)
        except cvm.CvmNotReady:
            page()
            if attempt == config.attempts or time.monotonic() >= deadline:
                raise
            time.sleep(config.pace_seconds)
    raise AssertionError("unreachable: every attempt returns or raises")
