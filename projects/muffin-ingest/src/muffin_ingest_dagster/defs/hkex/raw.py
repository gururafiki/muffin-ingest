"""Stage 1 of Hong Kong's segment lane: the market's report lists and our filers' reports, whole."""

import time
from collections import Counter
from datetime import timedelta
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import hkex as fh
from muffin_ingest.providers import hkex

from muffin_ingest_dagster.defs.hkex.partitions import (
    HKEX_FILERS_PER_RUN,
    hkex_filers,
    hkex_years,
)
from muffin_ingest_dagster.defs.segments.raw import FRESH_FLOOR, _round_robin
from muffin_ingest_dagster.lib import partitioned
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.resources import Postgres

#: The raw asset, spelled once: stage 2 reads what it holds.
HKEX_FILINGS = dg.AssetKey("raw_hkex_filings")
HKEX_FILING = dg.AssetKey("hkex_filing")

#: The largest report fetched. The largest of 208 sampled is NagaCorp's FY2025, 67 MB, whose segment
#: note reads (2026-12-24).
MAX_REPORT_BYTES = 100 * 1024 * 1024

#: The current year's list is asked every weekday; three days without it is a stopped schedule.
FRESH_LIST = dg.FreshnessPolicy.time_window(fail_window=timedelta(days=4))


class HkexListRun(dg.Config):
    #: Seconds between the years of a backfill's lists.
    pace_seconds: float = 3.0


@dg.asset(
    partitions_def=hkex_years,
    backfill_policy=dg.BackfillPolicy.single_run(),
    pool="hkex",
    io_manager_key="parquet_io",
    group_name="segments",
    kinds={"hkex", "parquet"},
    freshness_policy=FRESH_LIST,
    metadata={"compression": "zstd"},
    description="Every annual report the Hong Kong market filed in a year, as HKEXnews lists it.",
)
def raw_hkex_report_list(context: AssetExecutionContext, config: HkexListRun) -> Any:
    """One request a year, kept as sent. THE FILE IS REPLACED by a later list of the same year,
    which holds every row of the earlier one.

    A LIST CUT SHORT FAILS THE RUN (`ListCutShort`): filed, it would read as companies that filed
    nothing, and nothing would ask again."""
    rows: list[dict[str, Any]] = []
    placed: dict[int, str] = {}
    stats: Counter[str] = Counter()
    for n, key in enumerate(context.partition_keys):
        if n:
            time.sleep(config.pace_seconds)
        answer = hkex.report_list(int(key))
        if answer.status != 200:
            raise dg.Failure(f"HKEXnews has no list for {key} (HTTP {answer.status})")
        reports = fh.parse_list(answer.document.body)
        row = fh.list_row(answer, year=int(key), run_id=context.run.run_id)
        rows.append(row)
        placed[id(row)] = key
        stats["reports"] += len(reports)
        stats["multi_file"] += sum(r.multi_file for r in reports)
        stats["bytes"] += len(answer.document.body)
    context.add_output_metadata(
        {"requested": len(context.partition_keys), "answered": len(rows), **stats}
    )
    return partitioned.by_partition(context, rows, key=lambda row: placed[id(row)])


class HkexRun(dg.Config):
    """What bounds a run, and what an operator may ask beyond the queue."""

    #: Reports to fetch again whatever their marks and raw say, by filer
    #: (`{"00700": ["2026040901231"]}`).
    reread: dict[str, list[str]] | None = None
    #: Wall-clock budget.
    budget_seconds: int = 900
    #: Stop asking for reports once the run holds this many bytes: a run keeps what it fetched in
    #: memory until it is filed (six runs were OOM-killed on 2026-12-14).
    budget_bytes: int = 300_000_000
    #: Seconds between requests. No limit was met at 1.5 s over ~200 reports (2026-12-23).
    pace_seconds: float = 3.0


#: How a report's fetch can end. They sum to `reports_named`.
REPORT_OUTCOMES = (
    "answered",
    "absent",
    "too_large",
    "refused",
    "transport",
    "held_already",
    "unasked",
)


@dg.asset(
    partitions_def=hkex_filers,
    # EVERY YEAR'S LIST FEEDS EVERY FILER (as EDINET's days do), so the dependency is on them all.
    deps=[dg.AssetDep(HKEX_FILING, partition_mapping=dg.AllPartitionMapping())],
    backfill_policy=dg.BackfillPolicy.multi_run(HKEX_FILERS_PER_RUN),
    pool="hkex",
    io_manager_key="parquet_io",
    group_name="segments",
    kinds={"hkex", "parquet"},
    freshness_policy=FRESH_FLOOR,
    # ONE DOCUMENT PER ROW GROUP (muffin-ingest#177): a filer's file holds every report fetched for
    # it, megabytes each, and a row group is the unit Parquet decodes.
    metadata={"merge_on": list(fh.MERGE_ON), "compression": "zstd", "row_group_rows": 1},
    description="Each Hong Kong filer's annual reports not yet read, the PDF kept whole.",
)
def raw_hkex_filings(
    context: AssetExecutionContext, config: HkexRun, postgres: Postgres, raw_store: RawStore
) -> Any:
    """Every report of the run's filers that `security_filing` lists, that is not read at the
    current parser version and that raw does not hold, in rounds across the filers, newest first.

    A REFUSAL STOPS THE RUN and marks nothing: a report not fetched is still due."""
    keys = list(context.partition_keys)
    run_id = context.run.run_id
    reread = {k: set(v) for k, v in (config.reread or {}).items()}
    stats: Counter[str] = Counter({f"report_{o}": 0 for o in REPORT_OUTCOMES})
    queues: dict[str, list[str]] = {}
    paths: dict[str, str] = {}
    with postgres.connect() as conn:
        found = fh.filers(conn, keys)
        for key in keys:
            if key not in found:
                stats["not_askable"] += 1
                continue
            asked = reread.get(key, set())
            due = fh.filings(conn, found[key].security_ids, sorted(asked))
            held = fh.held_reports(
                raw_store.stored_rows_for(
                    HKEX_FILINGS, key, ("accession", "outcome", "fetched_at", "run_id")
                )
            )
            queue = []
            for filing in reversed(due):
                if filing.accession in held and filing.accession not in asked:
                    stats["report_held_already"] += 1
                else:
                    queue.append(filing.accession)
                    paths[filing.accession] = filing.path
            queues[key] = queue

    rows: list[dict[str, Any]] = []
    placed: dict[int, str] = {}
    deadline = time.monotonic() + config.budget_seconds
    stopped: str | None = None
    plan = _round_robin(queues)
    for n, (key, accession) in enumerate(plan):
        if stopped is None and time.monotonic() >= deadline:
            stopped = "the time budget is spent"
        if stopped is None and stats["bytes"] >= config.budget_bytes:
            stopped = "the byte budget is spent"
        if stopped is not None:
            stats["report_unasked"] += 1
            continue
        if n:
            time.sleep(config.pace_seconds)
        try:
            answer = hkex.report(paths[accession], max_bytes=MAX_REPORT_BYTES)
        except hkex.HkexRefused as exc:
            stats["report_refused"] += 1
            stopped = str(exc)
            continue
        except hkex.HkexTransport as exc:
            context.log.warning("%s", exc)
            stats["report_transport"] += 1
            continue
        row = fh.report_row(answer, accession=accession, run_id=run_id)
        rows.append(row)
        placed[id(row)] = key
        stats["bytes"] += len(answer.document.body)
        stats[f"report_{row['outcome']}"] += 1
    if stopped is not None:
        context.log.warning("%s; %s reports unasked", stopped, stats["report_unasked"])

    context.add_output_metadata(
        {
            "requested": len(keys),
            "not_askable": stats["not_askable"],
            "reports_named": stats["report_held_already"] + len(plan),
            "report_outcomes": sum(stats[f"report_{o}"] for o in REPORT_OUTCOMES),
            "bytes": stats["bytes"],
            **{f"report_{o}": stats[f"report_{o}"] for o in REPORT_OUTCOMES},
        }
    )
    stored = context.instance.get_materialized_partitions(HKEX_FILINGS)
    return partitioned.by_partition(
        context,
        rows,
        key=lambda row: placed[id(row)],
        unchanged=[k for k in keys if k in stored],
    )
