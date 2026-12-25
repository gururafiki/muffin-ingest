"""Stage 2 of Taiwan's segment lane: the stored lists and reports into the database.

No provider call: a reader change re-reads files already on disk.
"""

import time
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from functools import partial
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import cn_child, fx, segments
from muffin_ingest.facets import cninfo as cn
from muffin_ingest.facets import mops as fm
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.writers import upsert

from muffin_ingest_dagster.defs.mops.partitions import MOPS_FILERS_PER_RUN, mops_filers
from muffin_ingest_dagster.defs.mops.raw import MOPS_FILINGS
from muffin_ingest_dagster.defs.segments.raw import FRESH_FLOOR
from muffin_ingest_dagster.lib import segment_tables
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.readers import READERS_POOL, in_order
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import stop_at

#: The registry runs weekly; a fortnight with no run is a stopped schedule.
FRESH_TWO_WEEKS = dg.FreshnessPolicy.time_window(fail_window=timedelta(days=14))

#: What the registry releases when a company becomes the SEC's (Phase 6c decision 2): its filer row
#: and what was written under it, so one regulator speaks for it.
RELEASE = f"""
with released as (
  delete from market.security_filer
   where source_code = '{fm.REGULATOR}' and security_id = any(%s::uuid[])
  returning security_id
),
segments as (
  delete from market.security_segment g using released r
   where g.security_id = r.security_id and g.source_code = '{fm.SOURCE}'
  returning 1
),
filings as (
  delete from market.security_filing f using released r
   where f.security_id = r.security_id and f.source_code = '{fm.SOURCE}'
  returning 1
)
select (select count(*) from released), (select count(*) from segments),
       (select count(*) from filings)
"""


@dg.asset(
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_TWO_WEEKS,
    metadata={"table": "market.security_filer"},
    description="Each Taiwanese equity's MOPS company code, from its .TW or .TWO symbol.",
)
def security_mops_filer(postgres: Postgres) -> dg.MaterializeResult[None]:
    """Every equity with a `.TW` / `.TWO` provider symbol gets a filer row keyed by its four-digit
    code, unless the SEC already gives it a split.

    NO PROVIDER CALL: the code is the symbol's stem, and MOPS is asked about a filer only in stage
    1. A row is never deleted for a company whose symbol changed: it keeps its history. One that
    became the SEC's is released with what was written under it."""
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(fm.SECURITIES)
            securities = [(str(sid), str(code), bool(sec)) for sid, code, sec in cur.fetchall()]
        rows = [
            {"security_id": sid, "source_code": fm.REGULATOR, "filer_id": code, "via": "registry"}
            for sid, code, sec in securities
            if not sec
        ]
        the_sec_s = [sid for sid, _, sec in securities if sec]
        with conn.cursor() as cur:
            # CLAIMED AS THE REGISTRY'S: an issuer-sibling row for the same security becomes ours.
            written = upsert(
                cur,
                "market.security_filer",
                rows,
                conflict=["security_id", "source_code"],
                update=["filer_id", "via"],
            )
            cur.execute(RELEASE, (the_sec_s,))
            released = cur.fetchone() or (0, 0, 0)
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            "securities": len(securities),
            "mapped": len(rows),
            "filers": len({r["filer_id"] for r in rows}),
            "the_sec_s": len(the_sec_s),
            "changed": -1 if written.changed is None else written.changed,
            "released": int(released[0]),
            "released_segments": int(released[1]),
            "released_filings": int(released[2]),
        }
    )


#: What an annual report considered in a run came to. They sum to `filings`.
#:   `read`        parsed; its rows written (or none, a report with no table) and marked;
#:   `no_report`   MOPS holds no PDF there (404, no link, or a page that is not a PDF): marked;
#:   `too_large`   over the size gate: marked, unread;
#:   `unreadable`  the parsing child raised, died or ran out of memory or time: marked;
#:   `not_held`    stage 1 has not fetched it (refused or not asked yet): left due;
#:   `unreached`   the run's time ran out first (`runtime.stop_at`): left due;
#:   `failed`      the write raised: rolled back and left due.
MOPS_OUTCOMES = (
    "read", "no_report", "too_large", "unreadable", "not_held", "unreached", "failed",
)  # fmt: skip

_LIGHT = ("document", "accession", "outcome", "fetched_at", "run_id")


@dg.asset(
    partitions_def=mops_filers,
    deps=[MOPS_FILINGS],
    backfill_policy=dg.BackfillPolicy.multi_run(MOPS_FILERS_PER_RUN),
    pool=READERS_POOL,
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_FLOOR,
    metadata={"table": "market.security_segment"},
    description=(
        "Each MOPS filer's annual reports in `security_filing`, and the segments each report's "
        "segment note states (`mops`)."
    ),
)
def mops_segment(
    context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.MaterializeResult[None]:
    """Per filer: the newest list's annual reports into `security_filing`, then every due report raw
    holds, read in its own child process (`cn_child`, the MOPS reader), two at a time (`in_order`),
    and written one transaction per report.

    A REPORT IS MARKED READ ONLY WHEN SOMETHING SETTLED HAPPENED TO IT: parsed, absent, too large or
    unreadable. A report stage 1 did not fetch is left due, and a refusal never reaches here.
    A split whose table states a unit wrong by a factor is put right against the company's stored
    revenue (`cninfo.rescale_misstated_units`), as China's are."""
    keys = list(context.partition_keys)
    stop = stop_at(context)
    run_id = context.run.run_id
    stats: Counter[str] = Counter({o: 0 for o in MOPS_OUTCOMES})
    errors: list[str] = []
    with postgres.connect() as conn:
        found = fm.filers(conn, keys)
        known = fx.known_currencies(conn)
        vocabulary = segments.vocabulary(conn, fm.REGULATOR)
        note = fm.note_vocabulary(conn)

    def reading(
        key: str, light: Sequence[Mapping[str, Any]], filing: fm.Filing
    ) -> CnParseResult | cn_child.Unreadable | None:
        """What a report's document says; None where raw holds no document to read, or no time is
        left to read it."""
        held = fm.held_report(light, filing.accession)
        if time.time() >= stop or held is None or held.outcome != "answered":
            return None
        if note is None or filing.period_ending is None:
            return None
        documents = raw_store.stored_rows_where(MOPS_FILINGS, key, {"accession": filing.accession})
        body = fm.report_body(documents, held)
        if body is None:
            return None
        return cn_child.read(body, note=note, mops_period=filing.period_ending.isoformat())

    for key in keys:
        filer = found.get(key)
        if filer is None:
            stats["not_askable"] += 1
            continue
        light = raw_store.stored_rows_for(MOPS_FILINGS, key, _LIGHT)
        if not light:
            continue
        stats["filers_held"] += 1
        fetched_now = sorted(
            {
                str(r["accession"])
                for r in light
                if r.get("document") == "report" and r.get("run_id") == run_id
            }
        )
        with postgres.connect() as conn:
            held_list = fm.newest_list(
                raw_store.stored_rows_where(MOPS_FILINGS, key, {"document": "list"})
            )
            if held_list is not None:
                listing = fm.parse_list(bytes(held_list["body"]))
                if not listing.calendar:
                    stats["non_calendar"] += 1
                    continue
                with conn.cursor() as cur:
                    written_list = upsert(
                        cur,
                        "market.security_filing",
                        fm.filing_rows(filer.security_ids, listing.reports),
                        conflict=["security_id", "accession_number"],
                        update=[
                            "report_type",
                            "report_date",
                            "filing_date",
                            "report_url",
                            "source_code",
                            "is_xbrl",
                        ],
                    )
                conn.commit()
                stats["annual_reports_listed"] += sum(r.is_annual for r in listing.reports)
                stats["filing_rows_changed"] += written_list.changed or 0
            due = fm.filings(conn, filer.security_ids, fetched_now)

        with postgres.connect() as conn:
            revenue = cn.annual_revenue(conn, filer.security_ids) if due else {}
            for filing, result in in_order(partial(reading, key, light), due):
                stats["filings"] += 1
                if time.time() >= stop:
                    stats["unreached"] += 1
                    continue
                held = fm.held_report(light, filing.accession)
                if held is None:
                    stats["not_held"] += 1
                    continue
                facts: list[segments.SegmentFact] | None = None
                outcome = {
                    "absent": "no_report",
                    "not_pdf": "no_report",
                    "no_link": "no_report",
                }.get(held.outcome, held.outcome)
                if held.outcome == "answered":
                    if result is None:
                        stats["not_held"] += 1
                        continue
                    if isinstance(result, cn_child.Unreadable):
                        outcome = "unreadable"
                        context.log.warning(
                            "report %s of %s unreadable: %s", filing.accession, key, result.reason
                        )
                    else:
                        facts, rescaled = cn.rescale_misstated_units(result.facts, revenue)
                        outcome = "read"
                        stats["no_table"] += not facts
                        stats["units_rescaled"] += len(rescaled)
                        for (axis, ending), factor in sorted(rescaled.items()):
                            context.log.info(
                                "report %s of %s: %s %s read as x%s, the table's unit disagreeing "
                                "with the company's revenue",
                                filing.accession,
                                key,
                                axis,
                                ending,
                                factor,
                            )
                try:
                    with conn.cursor() as cur:
                        written = segment_tables.file_filing(
                            cur,
                            security_ids=filing.security_ids,
                            accession=filing.accession,
                            filed=filing.filing_date or date.min,
                            facts=facts,
                            source=fm.SOURCE,
                            as_of=held.fetched_at,
                            known_currencies=known,
                            parser_version=vocabulary.parser_version,
                        )
                    conn.commit()
                except Exception as exc:  # one report must not take the run's others with it
                    conn.rollback()
                    stats["failed"] += 1
                    errors.append(f"{key} {filing.accession}: {type(exc).__name__}: {exc}"[:300])
                    continue
                stats.update(written)
                stats[outcome] += 1

    metadata: dict[str, Any] = {
        "filers_requested": len(keys),
        "parser_version": vocabulary.parser_version,
        "outcomes": sum(stats[o] for o in MOPS_OUTCOMES),
        **{
            name: stats[name]
            for name in (
                "filers_held",
                "not_askable",
                "non_calendar",
                "annual_reports_listed",
                "filing_rows_changed",
                "filings",
                *MOPS_OUTCOMES,
                "no_table",
                "units_rescaled",
                "rows",
                "changed",
                "kept_by_newer",
                "retracted",
                "placed",
                "unplaced",
                "currency_unknown",
                "stamped",
            )
        },
    }
    if errors:
        raise dg.Failure(
            description=f"{len(errors)} report(s) could not be written; first: {errors[0]}",
            metadata={**metadata, "first_error": errors[0], "last_error": errors[-1]},
        )
    return dg.MaterializeResult(metadata=metadata)
