"""Stage 2 of Brazil's segment lane: the stored lists and reports into the database.

No provider call: a reader change re-reads files already on disk.
"""

import time
from collections import Counter
from collections.abc import Mapping
from datetime import date
from functools import partial
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import cn_child, fx, segments
from muffin_ingest.facets import cvm as fc
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.writers import upsert

from muffin_ingest_dagster.defs.cvm.partitions import (
    CVM_FILERS_PER_RUN,
    cvm_filers,
    cvm_years,
)
from muffin_ingest_dagster.defs.cvm.raw import CVM_FILINGS, FRESH_TWO_WEEKS
from muffin_ingest_dagster.defs.segments.raw import FRESH_FLOOR
from muffin_ingest_dagster.lib import partitioned, segment_tables
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.readers import READERS_POOL, in_order
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import stop_at

#: The child's memory. The filing is one XML with its PDFs inside, held whole while it is parsed.
CHILD_MB = 1536

#: What the registry releases when another regulator starts giving a company its split (Phase 6c
#: decision 2): its filer row and what was written under it, so one regulator speaks for it.
RELEASE = f"""
with released as (
  delete from market.security_filer
   where source_code = '{fc.REGULATOR}' and security_id = any(%s::uuid[])
  returning security_id
),
segments as (
  delete from market.security_segment g using released r
   where g.security_id = r.security_id and g.source_code = '{fc.SOURCE}'
  returning 1
),
filings as (
  delete from market.security_filing f using released r
   where f.security_id = r.security_id and f.source_code = '{fc.SOURCE}'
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
    description="Each Brazilian equity's six-digit CVM code, by its ticker.",
)
def security_cvm_filer(raw_cvm_register: Any, postgres: Postgres) -> dg.MaterializeResult[None]:
    """Every equity with a `.SA` symbol gets the CVM code the register gives its ticker, unless
    another regulator already gives it a split (Petrobras and Vale file with the SEC).

    A row is never deleted for a company the register dropped: it keeps its history. One that became
    another regulator's is released with what was written under it."""
    answered = [r for r in raw_cvm_register if r["outcome"] == "answered"]
    newest = sorted(answered, key=lambda r: str(r["accession"]), reverse=True)
    registers = [fc.parse_register(bytes(r["body"]), int(r["accession"])) for r in newest]
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(fc.SECURITIES)
            securities = [(str(sid), str(t), bool(other)) for sid, t, other in cur.fetchall()]
            cur.execute(fc.NAMED)
            named = {str(ticker): str(code) for ticker, code in cur.fetchall()}
        codes = fc.filer_codes([t for _, t, _ in securities], registers, named)
        rows = [
            {
                "security_id": sid,
                "source_code": fc.REGULATOR,
                "filer_id": codes[ticker],
                "via": "registry",
            }
            for sid, ticker, other in securities
            if not other and ticker in codes
        ]
        others = [sid for sid, _, other in securities if other]
        unnamed = sorted(t for _, t, other in securities if not other and t not in codes)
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
            "registers": len(registers),
            "securities": len(securities),
            "mapped": len(rows),
            "filers": len({r["filer_id"] for r in rows}),
            "another_regulator_s": len(others),
            # Property funds, which file another form, and a company whose ticker nobody typed
            # right.
            "not_in_the_register": len(unnamed),
            "unnamed": ", ".join(unnamed)[:1000],
            "changed": -1 if written.changed is None else written.changed,
            "released": int(released[0]),
            "released_segments": int(released[1]),
            "released_filings": int(released[2]),
        }
    )


@dg.asset(
    partitions_def=cvm_years,
    ins={"raw_cvm_report_index": dg.AssetIn(metadata={"allow_missing_partitions": True})},
    backfill_policy=dg.BackfillPolicy.single_run(),
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_TWO_WEEKS,
    metadata={"table": "market.security_filing"},
    description="Our Brazilian filers' annual reports, from CVM's yearly indexes.",
)
def cvm_filing(
    context: AssetExecutionContext, raw_cvm_report_index: Any, postgres: Postgres
) -> dg.MaterializeResult[None]:
    """Each year's index, filtered to our filers' codes, into `security_filing`: the newest version
    of each company's report. A company promoted later gets its history when the years are run again
    (`new_cvm_filers`), at no request."""
    by_key = partitioned.rows_per_partition(context, raw_cvm_report_index)
    stats: Counter[str] = Counter()
    rows: list[dict[str, Any]] = []
    with postgres.connect() as conn:
        found = fc.filers(conn)
        for key, stored in by_key.items():
            answered = [r for r in stored if r["outcome"] == "answered"]
            if not answered:
                stats["years_not_held"] += 1
                continue
            newest = max(answered, key=lambda r: str(r["fetched_at"]))
            reports = fc.parse_index(bytes(newest["body"]), int(key))
            ours = [r for r in reports if r.code in found]
            stats["reports_listed"] += len(reports)
            stats["ours"] += len(ours)
            rows.extend(fc.filing_rows(ours, found))
        with conn.cursor() as cur:
            written = upsert(
                cur,
                "market.security_filing",
                rows,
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
    return dg.MaterializeResult(
        metadata={
            "years": len(by_key),
            "filers": len(found),
            **{k: stats[k] for k in ("years_not_held", "reports_listed", "ours")},
            "rows": len(rows),
            "changed": -1 if written.changed is None else written.changed,
        }
    )


#: What an annual report considered in a run came to. They sum to `filings`.
#:   `read`        parsed; its rows written (or none, a report with no split) and marked;
#:   `no_report`   CVM serves no filing there: marked;
#:   `too_large`   over the size gate: marked, unread;
#:   `unreadable`  the parsing child raised, died or ran out of memory or time: marked;
#:   `not_held`    stage 1 has not fetched it (refused or not asked yet): left due;
#:   `unreached`   the run's time ran out first (`runtime.stop_at`): left due;
#:   `failed`      the write raised: rolled back and left due.
CVM_OUTCOMES = (
    "read", "no_report", "too_large", "unreadable", "not_held", "unreached", "failed",
)  # fmt: skip


@dg.asset(
    partitions_def=cvm_filers,
    deps=[CVM_FILINGS],
    backfill_policy=dg.BackfillPolicy.multi_run(CVM_FILERS_PER_RUN),
    pool=READERS_POOL,
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_FLOOR,
    metadata={"table": "market.security_segment"},
    description="The segments each Brazilian annual report's note states.",
)
def cvm_segment(
    context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.MaterializeResult[None]:
    """Per filer: every due report raw holds, read in its own child process (`cn_child`, the
    Brazilian reader), two at a time (`in_order`), and written one transaction per report.

    A REPORT IS MARKED READ ONLY WHEN SOMETHING SETTLED HAPPENED TO IT: parsed, absent, too large or
    unreadable. A report stage 1 did not fetch is left due, and a refusal never reaches here."""
    keys = list(context.partition_keys)
    stop = stop_at(context)
    run_id = context.run.run_id
    stats: Counter[str] = Counter({o: 0 for o in CVM_OUTCOMES})
    errors: list[str] = []
    with postgres.connect() as conn:
        found = fc.filers(conn, keys)
        known = fx.known_currencies(conn)
        parser_version = segments.vocabulary(conn, fc.REGULATOR).parser_version
        vocabulary = fc.note_vocabulary(conn)

    def reading(
        key: str, held_by: Mapping[str, fc.Held], filing: fc.Filing
    ) -> CnParseResult | cn_child.Unreadable | None:
        """What a report's document says; None where raw holds no document to read, or no time is
        left to read it."""
        held = held_by.get(filing.accession)
        if time.time() >= stop or held is None or held.outcome != "answered":
            return None
        if vocabulary is None:
            return None
        stored = raw_store.stored_rows_where(CVM_FILINGS, key, {"accession": filing.accession})
        return cn_child.read(
            bytes(stored[0]["body"]),
            limit_mb=CHILD_MB,
            note=vocabulary.note,
            english=cn_child.English(fc.MEMBER_PREFIX, vocabulary.axes, dfp=True),
        )

    for key in keys:
        filer = found.get(key)
        if filer is None:
            stats["not_askable"] += 1
            continue
        light = raw_store.stored_rows_for(
            CVM_FILINGS, key, ("accession", "outcome", "fetched_at", "run_id")
        )
        held_by = fc.held_reports(light)
        fetched_now = sorted(a for a, h in held_by.items() if h.run_id == run_id)
        with postgres.connect() as conn:
            due = fc.filings(conn, filer.security_ids, fetched_now)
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
                        stats["no_notes"] += not answer.tables and answer.page is None
                try:
                    with conn.cursor() as cur:
                        written = segment_tables.file_filing(
                            cur,
                            security_ids=filing.security_ids,
                            accession=filing.accession,
                            filed=filing.filing_date or date.min,
                            facts=result.facts if result is not None else None,
                            source=fc.SOURCE,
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
                                    source=fc.SOURCE,
                                    block=None,
                                    tables=result.tables,
                                    as_of=held.fetched_at,
                                    parser_version=parser_version,
                                )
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
        "outcomes": sum(stats[o] for o in CVM_OUTCOMES),
        **{
            name: stats[name]
            for name in (
                "not_askable",
                "filings",
                *CVM_OUTCOMES,
                "no_split",
                "no_notes",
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
