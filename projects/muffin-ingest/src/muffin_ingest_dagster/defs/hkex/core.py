"""Stage 2 of Hong Kong's segment lane: the stored lists and reports into the database.

No provider call: a reader change re-reads files already on disk.
"""

import time
from collections import Counter
from collections.abc import Mapping
from datetime import date, timedelta
from functools import partial
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import cn_child, fx, segments
from muffin_ingest.facets import hkex as fh
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.writers import upsert

from muffin_ingest_dagster.defs.hkex.partitions import (
    HKEX_FILERS_PER_RUN,
    hkex_filers,
    hkex_years,
)
from muffin_ingest_dagster.defs.hkex.raw import FRESH_LIST, HKEX_FILINGS
from muffin_ingest_dagster.defs.segments.raw import FRESH_FLOOR
from muffin_ingest_dagster.lib import partitioned, segment_tables
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.readers import READERS_POOL, in_order
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import stop_at

#: The registry runs weekly; a fortnight with no run is a stopped schedule.
FRESH_TWO_WEEKS = dg.FreshnessPolicy.time_window(fail_window=timedelta(days=14))

#: The child's memory. Over 208 reports the process peaked at 69 MB (the median), 110 MB (the 90th
#: percentile) and 200 MB at most, a 67 MB PDF, and took 3.2 s at most (2026-12-24). The limit is on
#: address space, which is larger than what is resident.
CHILD_MB = 1024

#: What the registry releases when another regulator starts giving a company its split (Phase 6c
#: decision 2): its filer row and what was written under it, so one regulator speaks for it.
RELEASE = f"""
with released as (
  delete from market.security_filer
   where source_code = '{fh.REGULATOR}' and security_id = any(%s::uuid[])
  returning security_id
),
segments as (
  delete from market.security_segment g using released r
   where g.security_id = r.security_id and g.source_code = '{fh.SOURCE}'
  returning 1
),
filings as (
  delete from market.security_filing f using released r
   where f.security_id = r.security_id and f.source_code = '{fh.SOURCE}'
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
    description="Each Hong Kong equity's five-digit stock code, from its .HK symbol.",
)
def security_hkex_filer(postgres: Postgres) -> dg.MaterializeResult[None]:
    """Every equity with a `.HK` provider symbol gets a filer row keyed by its padded code, unless
    another regulator already gives it a split. NO PROVIDER CALL: the code is the symbol's stem.

    A row is never deleted for a company whose symbol changed: it keeps its history. One that
    became another regulator's is released with what was written under it."""
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(fh.SECURITIES)
            securities = [(str(sid), str(code), bool(other)) for sid, code, other in cur.fetchall()]
        rows = [
            {"security_id": sid, "source_code": fh.REGULATOR, "filer_id": code, "via": "registry"}
            for sid, code, other in securities
            if not other
        ]
        others = [sid for sid, _, other in securities if other]
        with conn.cursor() as cur:
            # CLAIMED AS THE REGISTRY'S: an issuer-sibling row for the same security becomes ours.
            written = upsert(
                cur,
                "market.security_filer",
                rows,
                conflict=["security_id", "source_code"],
                update=["filer_id", "via"],
            )
            cur.execute(RELEASE, (others,))
            released = cur.fetchone() or (0, 0, 0)
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            "securities": len(securities),
            "mapped": len(rows),
            "filers": len({r["filer_id"] for r in rows}),
            "another_regulator_s": len(others),
            "changed": -1 if written.changed is None else written.changed,
            "released": int(released[0]),
            "released_segments": int(released[1]),
            "released_filings": int(released[2]),
        }
    )


@dg.asset(
    partitions_def=hkex_years,
    ins={"raw_hkex_report_list": dg.AssetIn(metadata={"allow_missing_partitions": True})},
    backfill_policy=dg.BackfillPolicy.single_run(),
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_LIST,
    metadata={"table": "market.security_filing"},
    description="Our Hong Kong filers' annual reports, from the market's lists.",
)
def hkex_filing(
    context: AssetExecutionContext, raw_hkex_report_list: Any, postgres: Postgres
) -> dg.MaterializeResult[None]:
    """Each year's list, filtered to our filers' codes, into `security_filing`. A company promoted
    later gets its history when the years are run again (`new_hkex_filers`), at no request."""
    by_key = partitioned.rows_per_partition(context, raw_hkex_report_list)
    stats: Counter[str] = Counter()
    rows: list[dict[str, Any]] = []
    with postgres.connect() as conn:
        found = fh.filers(conn)
        for stored in by_key.values():
            answered = [r for r in stored if r.get("http_status") == 200 and r.get("body")]
            if not answered:
                stats["years_not_held"] += 1
                continue
            newest = max(answered, key=lambda r: str(r["fetched_at"]))
            reports = fh.parse_list(bytes(newest["body"]))
            ours = fh.of_our_filers(reports, found)
            stats["reports_listed"] += len(reports)
            stats["ours"] += len(ours)
            stats["multi_file"] += sum(r.multi_file for r, _ in ours)
            stats["not_an_annual_report"] += sum(
                not r.is_annual and not r.multi_file for r, _ in ours
            )
            rows.extend(fh.filing_rows(ours))
        with conn.cursor() as cur:
            written = upsert(
                cur,
                "market.security_filing",
                rows,
                conflict=["security_id", "accession_number"],
                update=["report_type", "filing_date", "report_url", "source_code", "is_xbrl"],
            )
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            "years": len(by_key),
            "filers": len(found),
            **{
                k: stats[k]
                for k in (
                    "years_not_held",
                    "reports_listed",
                    "ours",
                    "multi_file",
                    "not_an_annual_report",
                )
            },
            "rows": len(rows),
            "changed": -1 if written.changed is None else written.changed,
        }
    )


#: What an annual report considered in a run came to. They sum to `filings`.
#:   `read`        parsed; its rows written (or none, a report with no split) and marked;
#:   `no_report`   HKEXnews holds no PDF there (404): marked;
#:   `too_large`   over the size gate: marked, unread;
#:   `unreadable`  the parsing child raised, died or ran out of memory or time: marked;
#:   `not_held`    stage 1 has not fetched it (refused or not asked yet): left due;
#:   `unreached`   the run's time ran out first (`runtime.stop_at`): left due;
#:   `failed`      the write raised: rolled back and left due.
HKEX_OUTCOMES = (
    "read", "no_report", "too_large", "unreadable", "not_held", "unreached", "failed",
)  # fmt: skip


@dg.asset(
    partitions_def=hkex_filers,
    deps=[HKEX_FILINGS],
    backfill_policy=dg.BackfillPolicy.multi_run(HKEX_FILERS_PER_RUN),
    pool=READERS_POOL,
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_FLOOR,
    metadata={"table": "market.security_segment"},
    description="The segments each Hong Kong annual report's note states, and its year end.",
)
def hkex_segment(
    context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.MaterializeResult[None]:
    """Per filer: every due report raw holds, read in its own child process (`cn_child`, the English
    reader), two at a time (`in_order`), and written one transaction per report.

    A REPORT IS MARKED READ ONLY WHEN SOMETHING SETTLED HAPPENED TO IT: parsed, absent, too large or
    unreadable. A report stage 1 did not fetch is left due, and a refusal never reaches here."""
    keys = list(context.partition_keys)
    stop = stop_at(context)
    run_id = context.run.run_id
    stats: Counter[str] = Counter({o: 0 for o in HKEX_OUTCOMES})
    errors: list[str] = []
    with postgres.connect() as conn:
        found = fh.filers(conn, keys)
        known = fx.known_currencies(conn)
        parser_version = segments.vocabulary(conn, fh.REGULATOR).parser_version
        vocabulary = fh.note_vocabulary(conn)

    def reading(
        key: str, held_by: Mapping[str, fh.Held], filing: fh.Filing
    ) -> CnParseResult | cn_child.Unreadable | None:
        """What a report's document says; None where raw holds no document to read, or no time is
        left to read it."""
        held = held_by.get(filing.accession)
        if time.time() >= stop or held is None or held.outcome != "answered":
            return None
        if vocabulary is None:
            return None
        stored = raw_store.stored_rows_where(HKEX_FILINGS, key, {"accession": filing.accession})
        published = filing.filing_date.isoformat() if filing.filing_date else None
        return cn_child.read(
            bytes(stored[0]["body"]),
            limit_mb=CHILD_MB,
            note=vocabulary.note,
            english=cn_child.English(fh.MEMBER_PREFIX, vocabulary.axes, published),
        )

    for key in keys:
        filer = found.get(key)
        if filer is None:
            stats["not_askable"] += 1
            continue
        light = raw_store.stored_rows_for(
            HKEX_FILINGS, key, ("accession", "outcome", "fetched_at", "run_id")
        )
        held_by = fh.held_reports(light)
        fetched_now = sorted(a for a, h in held_by.items() if h.run_id == run_id)
        with postgres.connect() as conn:
            due = fh.filings(conn, filer.security_ids, fetched_now)
            for filing, answer in in_order(partial(reading, key, held_by), due):
                stats["filings"] += 1
                if time.time() >= stop:
                    stats["unreached"] += 1
                    continue
                held = held_by.get(filing.accession)
                if held is None or vocabulary is None:
                    stats["not_held"] += 1
                    continue
                outcome = {"absent": "no_report"}.get(held.outcome, held.outcome)
                result: CnParseResult | None = None
                if held.outcome == "answered":
                    if answer is None:
                        stats["not_held"] += 1
                        continue
                    if isinstance(answer, cn_child.Unreadable):
                        outcome = "unreadable"
                        context.log.warning(
                            "report %s of %s unreadable: %s", filing.accession, key, answer.reason
                        )
                    else:
                        outcome, result = "read", answer
                        stats["no_split"] += not any(f.partition_id for f in answer.facts)
                        stats["no_year_end"] += answer.period_ending is None
                try:
                    with conn.cursor() as cur:
                        written = segment_tables.file_filing(
                            cur,
                            security_ids=filing.security_ids,
                            accession=filing.accession,
                            filed=filing.filing_date or date.min,
                            facts=result.facts if result is not None else None,
                            source=fh.SOURCE,
                            as_of=held.fetched_at,
                            known_currencies=known,
                            parser_version=parser_version,
                        )
                        if result is not None:
                            # EVERY TABLE OF THE NOTE, AS PRINTED (the user, 2026-12-07).
                            written.update(
                                segment_tables.file_note_tables(
                                    cur,
                                    accession=filing.accession,
                                    source=fh.SOURCE,
                                    block=None,
                                    tables=result.tables,
                                    as_of=held.fetched_at,
                                    parser_version=parser_version,
                                )
                            )
                            if result.period_ending is not None:
                                ending = result.period_ending
                                cur.execute(
                                    fh.REPORT_DATE,
                                    (ending, filing.accession, list(filing.security_ids), ending),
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
        "parser_version": parser_version,
        "outcomes": sum(stats[o] for o in HKEX_OUTCOMES),
        **{
            name: stats[name]
            for name in (
                "not_askable",
                "filings",
                *HKEX_OUTCOMES,
                "no_split",
                "no_year_end",
                "rows",
                "changed",
                "kept_by_newer",
                "retracted",
                "note_tables",
                "note_tables_changed",
                "note_tables_retracted",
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
