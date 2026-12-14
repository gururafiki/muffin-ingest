"""Stage 1 of Taiwan's segment lane: each filer's report list and its annual reports, kept whole."""

import time
from collections import Counter
from datetime import UTC, datetime
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import mops as fm
from muffin_ingest.providers import mops

from muffin_ingest_dagster.defs.mops.partitions import MOPS_FILERS_PER_RUN, mops_filers
from muffin_ingest_dagster.defs.segments.raw import (
    FRESH_FLOOR,
    LIST_MAX_AGE_DAYS,
    _round_robin,
    _younger_than,
)
from muffin_ingest_dagster.lib import partitioned
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.resources import Postgres

#: The raw asset, spelled once: stage 2 reads what it holds.
MOPS_FILINGS = dg.AssetKey("raw_mops_filings")
#: The registry asset that maps Taiwanese equities to company codes.
MOPS_FILER = dg.AssetKey("security_mops_filer")

#: The largest report fetched, measured 2026-12-13: 10.2 MB (Hon Hai FY2013). The child that reads
#: one is limited to 768 MB, which ~48 MB reports have needed at most (China, 2026-11-27).
MAX_REPORT_BYTES = 48 * 1024 * 1024


class MopsRun(dg.Config):
    """What bounds a MOPS run, and what an operator may ask beyond the queue."""

    #: Reports to fetch again whatever their marks and raw say, by company code
    #: (`{"2317": ["202504_2317_AI1.pdf"]}`).
    reread: dict[str, list[str]] | None = None
    #: Wall-clock budget.
    budget_seconds: int = 900
    #: Stop asking for reports once the run holds this many bytes (a report is ~2-10 MB).
    budget_bytes: int = 300_000_000
    #: Seconds between requests: the 20th request at 3 s was refused, and 30 at ~7 s were not
    #: (2026-12-13).
    pace_seconds: float = 7.0
    #: A filer whose stored list is younger than this is not listed; its reports are planned from
    #: the stored list. 0 lists every filer.
    list_max_age_days: float = LIST_MAX_AGE_DAYS


#: How a list and a report fetch can end. Each set partitions what it counts. `fresh` is a filer
#: whose stored list is young enough not to ask again: it costs no request.
LIST_OUTCOMES = ("answered", "absent", "fresh", "refused", "transport", "unasked", "not_askable")
REPORT_OUTCOMES = (
    "answered",
    "absent",
    "too_large",
    "not_pdf",
    "no_link",
    "refused",
    "transport",
    "held_already",
    "unasked",
)


@dg.asset(
    partitions_def=mops_filers,
    deps=[MOPS_FILER],
    backfill_policy=dg.BackfillPolicy.multi_run(MOPS_FILERS_PER_RUN),
    pool="mops",
    io_manager_key="parquet_io",
    group_name="segments",
    kinds={"mops", "parquet"},
    freshness_policy=FRESH_FLOOR,
    # ONE DOCUMENT PER ROW GROUP (muffin-ingest#177): a filer's file holds every report fetched for
    # it, megabytes each, and a row group is the unit Parquet decodes.
    metadata={"merge_on": list(fm.MERGE_ON), "compression": "zstd", "row_group_rows": 1},
    description="Each MOPS filer's report list and the annual reports not yet read, whole.",
)
def raw_mops_filings(
    context: AssetExecutionContext, config: MopsRun, postgres: Postgres, raw_store: RawStore
) -> Any:
    """A list per filer, then the annual reports due, in rounds across the run's filers.

    DUE: every annual consolidated report (`AI1`, Q4, FY2013 on) the list names that is not read at
    the current parser version and that raw does not hold, and one the list dates after raw's fetch
    (a corrected report re-filed under the same name). A filer on a non-calendar year is listed and
    its reports are not fetched (counted, `non_calendar`).

    A REFUSAL STOPS THE RUN: MOPS's `查詢過量` page is HTTP 200, so it is recognised by its text
    (`providers.mops`) and never read as a company with no reports. Nothing is filed for a fetch
    that did not finish. THE OUTCOMES PARTITION WHAT THEY COUNT (`LIST_OUTCOMES` sums to
    `requested`, `REPORT_OUTCOMES` to `reports_named`).
    """
    keys = list(context.partition_keys)
    run_id = context.run.run_id
    now = datetime.now(UTC)
    reread = {k: set(v) for k, v in (config.reread or {}).items()}
    with postgres.connect() as conn:
        found = fm.filers(conn, keys)
    stats: Counter[str] = Counter(
        {**{f"list_{o}": 0 for o in LIST_OUTCOMES}, **{f"report_{o}": 0 for o in REPORT_OUTCOMES}}
    )
    rows: list[dict[str, Any]] = []
    placed: dict[int, str] = {}
    deadline = time.monotonic() + config.budget_seconds
    stopped: str | None = None

    listings: dict[str, fm.Listing] = {}
    for key in keys:
        if key not in found:
            stats["list_not_askable"] += 1
            continue
        held = fm.newest_list(raw_store.stored_rows_where(MOPS_FILINGS, key, {"document": "list"}))
        if held is not None and _younger_than(held, now, config.list_max_age_days):
            stats["list_fresh"] += 1
            listings[key] = fm.parse_list(bytes(held["body"]))
            continue
        if stopped is None and time.monotonic() >= deadline:
            stopped = "the time budget is spent"
        if stopped is not None:
            stats["list_unasked"] += 1
            continue
        try:
            answer = mops.report_list(key)
        except mops.MopsRefused as exc:
            stats["list_refused"] += 1
            stopped = str(exc)
            continue
        except mops.MopsTransport:
            stats["list_transport"] += 1
            continue
        finally:
            time.sleep(config.pace_seconds)
        row = fm.list_row(answer, code=key, run_id=run_id)
        rows.append(row)
        placed[id(row)] = key
        stats["list_answered" if answer.status == 200 else "list_absent"] += 1
        if answer.status == 200:
            listings[key] = fm.parse_list(answer.document.body)

    annual: dict[str, list[fm.Report]] = {}
    for key, listing in listings.items():
        if not listing.calendar:
            stats["non_calendar"] += 1
            continue
        annual[key] = [r for r in listing.reports if r.is_annual]
    with postgres.connect() as conn:
        read = fm.read_already(conn, [r.filename for rs in annual.values() for r in rs])
    queues: dict[str, list[str]] = {}
    for key, reports in annual.items():
        light = raw_store.stored_rows_for(
            MOPS_FILINGS, key, ("document", "accession", "outcome", "fetched_at", "run_id")
        )
        queue: list[str] = []
        # Newest first: a byte budget that runs out leaves each filer its recent years.
        for r in sorted(reports, key=lambda r: r.year, reverse=True):
            held_report = fm.held_report(light, r.filename)
            asked = r.filename in reread.get(key, ())
            if asked or fm.reuploaded(r, held_report):
                queue.append(r.filename)
            elif r.filename in read:
                continue
            elif held_report is not None and held_report.outcome != "too_large":
                stats["report_held_already"] += 1
            else:
                queue.append(r.filename)
        queues[key] = queue

    plan = _round_robin(queues)
    stats["reports_named"] = stats["report_held_already"] + len(plan)
    for key, filename in plan:
        if stopped is None and time.monotonic() >= deadline:
            stopped = "the time budget is spent"
        if stopped is None and stats["bytes"] >= config.budget_bytes:
            stopped = "the byte budget is spent"
        if stopped is not None:
            stats["report_unasked"] += 1
            continue
        try:
            link = mops.report_link(key, filename)
            time.sleep(config.pace_seconds)
            if link.path is None:
                row = fm.no_link_row(link.answer, code=key, filename=filename, run_id=run_id)
            else:
                answer = mops.report(key, filename, link.path, max_bytes=MAX_REPORT_BYTES)
                row = fm.report_row(answer, filename=filename, code=key, run_id=run_id)
                stats["bytes"] += len(answer.document.body)
                time.sleep(config.pace_seconds)
        except mops.MopsRefused as exc:
            stats["report_refused"] += 1
            stopped = str(exc)
            continue
        except mops.MopsTransport:
            stats["report_transport"] += 1
            continue
        rows.append(row)
        placed[id(row)] = key
        stats[f"report_{row['outcome']}"] += 1
    if stopped is not None:
        context.log.warning(
            "%s; %s lists and %s reports unasked",
            stopped,
            stats["list_unasked"],
            stats["report_unasked"],
        )

    context.add_output_metadata(
        {
            "requested": len(keys),
            "list_outcomes": sum(stats[f"list_{o}"] for o in LIST_OUTCOMES),
            "reports_named": stats["reports_named"],
            "report_outcomes": sum(stats[f"report_{o}"] for o in REPORT_OUTCOMES),
            "bytes": stats["bytes"],
            "non_calendar": stats["non_calendar"],
            **{f"list_{o}": stats[f"list_{o}"] for o in LIST_OUTCOMES},
            **{f"report_{o}": stats[f"report_{o}"] for o in REPORT_OUTCOMES},
        }
    )
    stored = context.instance.get_materialized_partitions(MOPS_FILINGS)
    return partitioned.by_partition(
        context,
        rows,
        key=lambda row: placed[id(row)],
        unchanged=[k for k in keys if k in stored],
    )
