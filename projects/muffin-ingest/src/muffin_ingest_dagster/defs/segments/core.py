"""Stage 2 of the segments family: stored documents read into `security_segment`.

No provider call: a parser change re-reads files already on disk.
"""

import time
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from functools import partial
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import cn_child, fx, sec_segments, segments
from muffin_ingest.facets import cninfo as cn
from muffin_ingest.facets import dart as fd
from muffin_ingest.facets import nse as fn
from muffin_ingest.facets.cn_pdf import CnParseResult
from muffin_ingest.writers import dedupe_by, upsert

from muffin_ingest_dagster.defs.sec.partitions import FILERS_PER_RUN, sec_filers
from muffin_ingest_dagster.defs.segments.partitions import (
    CNINFO_FILERS_PER_RUN,
    DART_FILERS_PER_RUN,
    NSE_FILERS_PER_RUN,
    cninfo_filers,
    dart_filers,
    nse_filers,
)
from muffin_ingest_dagster.defs.segments.raw import (
    CNINFO_FILINGS,
    CNINFO_STOCK_LIST,
    DART_CORP_CODES,
    DART_FILINGS,
    FRESH_FLOOR,
    FRESH_TWO_WEEKS,
    FRESH_WEEK,
    NSE_FILINGS,
    SEC_INSTANCE,
)
from muffin_ingest_dagster.lib import segment_tables
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.readers import READERS_POOL, in_order
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import stop_at

#: What a filing considered in a run came to. They sum to `filings`.
#:   `read`         its instance was parsed, its rows written, and it was marked;
#:   `no_instance`  SEC holds no instance for it: marked, nothing written or retracted;
#:   `too_large`    its instance is over the size gate: marked, nothing written or retracted;
#:   `unreachable`  SEC answered a server error for it on `sec_segments.DEAD_AFTER_DAYS` separate
#:                  days: marked, nothing written or retracted;
#:   `not_held`     stage 1 has not fetched it (refused, or not asked yet): left due;
#:   `unreached`    the run's time ran out first (`runtime.stop_at`): left due;
#:   `failed`       the parse or the write raised: rolled back and left due.
SEGMENT_OUTCOMES = (
    "read", "no_instance", "too_large", "unreachable", "not_held", "unreached", "failed",
)  # fmt: skip

#: The columns that say what a filer's file holds, without a document's body.
_LIGHT = ("accession", "document", "outcome", "fetched_at", "run_id")


def _by_accession(rows: Sequence[Mapping[str, Any]]) -> dict[str, list[Mapping[str, Any]]]:
    out: dict[str, list[Mapping[str, Any]]] = {}
    for row in rows:
        if row.get("accession") is not None:
            out.setdefault(str(row["accession"]), []).append(row)
    return out


@dg.asset(
    partitions_def=sec_filers,
    deps=[SEC_INSTANCE],
    backfill_policy=dg.BackfillPolicy.multi_run(FILERS_PER_RUN),
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_WEEK,
    metadata={"table": "market.security_segment"},
    description=(
        "Each SEC accounts filing's segments (`sec-segments`), and the mark that it was read."
    ),
)
def sec_segment(
    context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.MaterializeResult[None]:
    """Every filing of the run's filers that is due, or that this run fetched, read from raw.

    A FILING IS READ FROM WHAT RAW HOLDS, whichever run fetched it: after a parser version is
    raised, every filing is due again and this costs no request for the ones held. A filing this
    run fetched is read even when it is not due, which is how one filing is read again by hand.

    ONE TRANSACTION PER FILING: its rows, its retraction and its mark land together. A filing
    whose parse or write raises is rolled back, counted and left due, the rest of the run is
    written, and the run then fails naming it.

    `changed` COUNTS A MOVE OF OWNER AS A CHANGE. The row's key leaves the accession out, so when a
    newer filing restates a period an older one stated, writing it moves the row to the newer
    accession even with every value equal. Measured 2026-11-14 on five filers read again against
    production (rolled back): 270 rows identical and 68 changed, all of them Equinor's 2024
    comparatives, equal in value, moving from its FY2024 20-F to its FY2025 one. The edge had read
    those two filings in the other order.
    """
    keys = list(context.partition_keys)
    stop = stop_at(context)
    run_id = context.run.run_id
    light = {
        key: _by_accession(raw_store.stored_rows_for(SEC_INSTANCE, key, _LIGHT)) for key in keys
    }
    fetched_now = sorted(
        accession
        for stored in light.values()
        for accession, rows in stored.items()
        if any(r.get("run_id") == run_id for r in rows)
    )
    with postgres.connect() as conn:
        vocabulary = segments.vocabulary(conn, sec_segments.REGULATOR)
        known = fx.known_currencies(conn)
        wanted = sec_segments.filings(conn, [int(k) for k in keys], fetched_now)
        sic = sec_segments.sic_by_cik(conn, [int(k) for k in keys])

    stats: Counter[str] = Counter({o: 0 for o in SEGMENT_OUTCOMES})
    errors: list[str] = []
    for key in keys:
        filings = wanted.get(int(key), [])
        if not filings:
            continue
        stats["filers_with_filings"] += 1
        with postgres.connect() as conn:
            for filing in filings:
                stats["filings"] += 1
                if time.time() >= stop:
                    stats["unreached"] += 1
                    continue
                stored = light[key].get(filing.accession, [])
                held = sec_segments.finished(stored)
                unreachable = held is None and sec_segments.is_dead(stored)
                if held is None and not unreachable:
                    stats["not_held"] += 1
                    continue
                if unreachable:
                    context.log.warning(
                        "filing %s of %s unreachable: server errors on %s",
                        filing.accession,
                        key,
                        ", ".join(sec_segments.server_error_days(stored)),
                    )
                as_of = (
                    held.fetched_at
                    if held is not None
                    else sec_segments.last_server_error(stored) or ""
                )
                facts: list[segments.SegmentFact] | None = None
                try:
                    if held is not None and held.outcome == "answered":
                        # ONE FILING'S DOCUMENTS AT A TIME: a filer's file holds every instance
                        # fetched for it, and Principal Financial's 21 hold 413 MB, which read at
                        # once OOM-killed this step on 2026-11-14 (`row_group_rows` on stage 1).
                        documents = raw_store.stored_rows_where(
                            SEC_INSTANCE, key, {"accession": filing.accession}
                        )
                        body = sec_segments.instance_body(documents, held)
                        if body is None:
                            stats["not_held"] += 1
                            continue
                        text = segments.text_of(body)
                        industry = sic.get(int(key))
                        facts, built = sec_segments.with_bank_total_income(
                            text,
                            vocabulary,
                            industry,
                            segments.segment_facts(text, vocabulary, industry),
                        )
                        stats["bank_total_income"] += built
                    with conn.cursor() as cur:
                        written = segment_tables.file_filing(
                            cur,
                            security_ids=filing.security_ids,
                            accession=filing.accession,
                            filed=filing.filing_date,
                            facts=facts,
                            source=sec_segments.SOURCE,
                            as_of=as_of,
                            known_currencies=known,
                            parser_version=vocabulary.parser_version,
                        )
                    conn.commit()
                except Exception as exc:  # one filing must not take the run's others with it
                    conn.rollback()
                    stats["failed"] += 1
                    errors.append(f"{key} {filing.accession}: {type(exc).__name__}: {exc}"[:300])
                    context.log.error("filing %s of %s failed: %s", filing.accession, key, exc)
                    continue
                stats.update(written)
                if held is None:
                    stats["unreachable"] += 1
                elif facts is None:
                    stats["no_instance" if held.outcome == "absent" else "too_large"] += 1
                else:
                    stats["read"] += 1
                    stats["no_segments"] += not facts

    metadata = {
        "filers_requested": len(keys),
        "parser_version": vocabulary.parser_version,
        "outcomes": sum(stats[o] for o in SEGMENT_OUTCOMES),
        **{
            name: stats[name]
            for name in (
                "filers_with_filings",
                "filings",
                *SEGMENT_OUTCOMES,
                "no_segments",
                "bank_total_income",
                "rows",
                "changed",
                "kept_by_newer",
                "collapsed",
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
            description=f"{len(errors)} filing(s) could not be read; first: {errors[0]}",
            metadata={**metadata, "first_error": errors[0], "last_error": errors[-1]},
        )
    return dg.MaterializeResult(metadata=metadata)


# ── One company, every listing ────────────────────────────────────────────────────────────────

#: What a sibling pass came to. `refused` counts issuers holding two registry filers: a question for
#: a person, never a choice made here.
SIBLINGS = "select inserted, retracted, refused from market.extend_filers_to_issuer_siblings()"
TO_COPY = "select security_id::text, source_code from market.filer_holders_to_copy()"
COPY = "select filings, segments from market.copy_filer_history(%s::uuid, %s)"


@dg.asset(
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(days=3)),
    metadata={"table": "market.security_filer"},
    description=(
        "Each company's regulator filer, mapped onto every equity listing of that company, and the "
        "filer's history copied to each holder that has none (decision 1 of Phase 6c)."
    ),
)
def security_filer_siblings(
    context: AssetExecutionContext, postgres: Postgres
) -> dg.MaterializeResult[None]:
    """`extend_filers_to_issuer_siblings`, then `copy_filer_history` for each holder with none of
    its filer's history.

    THE RULE LIVES IN THE DATABASE (`issuer_sibling_links`): this asset only runs it, so the guard
    test proves the rule itself. Each copy commits on its own, so one holder's failure cannot undo
    another's, and the run's statement stays far inside `ingest_rw`'s 120 s timeout (Petrobras, the
    largest measured, 4,496 filings and 379 segment rows, copied in under a second).

    A COPY NEEDS NO PROVIDER REQUEST: the rows come from a listing of the same company that read
    them. Filings behind the parser are copied unread, so the lane reads them for both listings.
    """
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(SIBLINGS)
            inserted, retracted, refused = cur.fetchone() or (0, 0, 0)
        conn.commit()
        with conn.cursor() as cur:
            cur.execute(TO_COPY)
            todo = [(str(sid), str(source)) for sid, source in cur.fetchall()]
        filings = segments = 0
        by_source: dict[str, int] = {}
        for sid, source in todo:
            with conn.cursor() as cur:
                cur.execute(COPY, (sid, source))
                f, g = cur.fetchone() or (0, 0)
            conn.commit()
            filings += int(f)
            segments += int(g)
            by_source[source] = by_source.get(source, 0) + 1
    if refused:
        context.log.warning(
            "%d issuer(s) hold two registry filers and were not extended", int(refused)
        )
    return dg.MaterializeResult(
        metadata={
            "linked": int(inserted),
            "retracted": int(retracted),
            "refused": int(refused),
            "copied_holders": len(todo),
            **{f"copied_{k}": v for k, v in sorted(by_source.items())},
            "copied_filings": filings,
            "copied_segments": segments,
        }
    )


# ── CNINFO (China) ─────────────────────────────────────────────────────────────────────────────


@dg.asset(
    ins={"raw_cninfo_stock_list": dg.AssetIn(key=CNINFO_STOCK_LIST)},
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_TWO_WEEKS,
    metadata={"table": "market.security_filer"},
    description="Each A-share's CNINFO org id, from CNINFO's own stock lists.",
)
def security_cninfo_filer(
    context: AssetExecutionContext, postgres: Postgres, raw_cninfo_stock_list: list[dict[str, Any]]
) -> dg.MaterializeResult[None]:
    """Every Chinese equity with a six-digit listing whose code the lists name gets a filer row, and
    so does every Hong Kong line whose code the HK list gives an A-share's org id (an H-share).

    A row is never deleted here: a company missing from this week's list (a delisting, a list CNINFO
    served short) keeps its history, and the lane simply finds nothing new for it.

    EVERY ROW IS CLAIMED AS THE REGISTRY'S (`via`), so a row the issuer-sibling extension wrote for
    the same security becomes this registry's when the list names it.
    """
    bodies = [bytes(r["body"]) for r in raw_cninfo_stock_list if r.get("body") is not None]
    org = cn.org_ids(bodies)
    hk_org = cn.hk_org_ids(bodies)
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(cn.SECURITIES)
            securities = [(str(sid), str(code)) for sid, code in cur.fetchall()]
            cur.execute(cn.HK_SECURITIES)
            hk_securities = [(str(sid), int(code)) for sid, code in cur.fetchall()]
        rows = [
            {"security_id": sid, "source_code": cn.SOURCE, "filer_id": org[code], "via": "registry"}
            for sid, code in securities
            if code in org
        ]
        hk_rows = [
            {
                "security_id": sid,
                "source_code": cn.SOURCE,
                "filer_id": hk_org[code],
                "via": "registry",
            }
            for sid, code in hk_securities
            if code in hk_org
        ]
        with conn.cursor() as cur:
            written = upsert(
                cur,
                "market.security_filer",
                # An A-share line wins over a Hong Kong one for the same security (kept last).
                dedupe_by(hk_rows + rows, lambda r: r["security_id"])[0],
                conflict=["security_id", "source_code"],
                update=["filer_id", "via"],
            )
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            "listed": len(org),
            "securities": len(securities),
            "mapped": len(rows),
            "unmapped": len(securities) - len(rows),
            "hk_listed": len(hk_org),
            "hk_securities": len(hk_securities),
            "hk_mapped": len(hk_rows),
            "changed": -1 if written.changed is None else written.changed,
        }
    )


#: What a full report considered in a run came to. They sum to `filings`.
#:   `read`        parsed; its rows written (or none, a report with no table) and marked;
#:   `no_report`   CNINFO holds no PDF there (404, or a page that is not a PDF): marked;
#:   `too_large`   over the size gate: marked, unread;
#:   `unreadable`  the parsing child raised, died or ran out of memory or time: marked;
#:   `unreachable` CNINFO answered a server error for it on `cn.DEAD_AFTER_DAYS` separate days
#:                 and never the PDF: marked with no rows, its earlier rows kept (2026-12-04);
#:   `not_held`    stage 1 has not fetched it (refused, unasked, or pruned): left due;
#:   `unreached`   the run's time ran out first (`runtime.stop_at`): left due;
#:   `failed`      the write raised: rolled back and left due.
CNINFO_OUTCOMES = (
    "read",
    "no_report",
    "too_large",
    "unreadable",
    "unreachable",
    "not_held",
    "unreached",
    "failed",
)

#: The columns that say what a filer's file holds, without a report's body.
_CN_LIGHT = ("document", "accession", "outcome", "fetched_at", "run_id", "pruned_at")


@dg.asset(
    partitions_def=cninfo_filers,
    deps=[CNINFO_FILINGS],
    backfill_policy=dg.BackfillPolicy.multi_run(CNINFO_FILERS_PER_RUN),
    pool=READERS_POOL,
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_FLOOR,
    metadata={"table": "market.security_segment"},
    description=(
        "Each CNINFO filer's annual reports in `security_filing`, and the segments each full "
        "report's mandated tables state (`cninfo`)."
    ),
)
def cninfo_segment(
    context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.MaterializeResult[None]:
    """Per filer: the newest search's announcements, and those of every later page the history walk
    stored, into `security_filing`, then every due full report raw holds, each read in its own
    child process (`cn_child`), two at a time (`in_order`), and written one transaction per report.

    A REPORT IS MARKED READ ONLY WHEN SOMETHING SETTLED HAPPENED TO IT: parsed, absent, too large or
    unreadable. A report stage 1 did not fetch is left due, and a refusal never reaches here.
    """
    keys = list(context.partition_keys)
    stop = stop_at(context)
    run_id = context.run.run_id
    stats: Counter[str] = Counter({o: 0 for o in CNINFO_OUTCOMES})
    errors: list[str] = []
    with postgres.connect() as conn:
        found = cn.filers(conn, keys)
        known = fx.known_currencies(conn)
        vocabulary = segments.vocabulary(conn, cn.REGULATOR)
        note = cn.note_vocabulary(conn)

    def reading(
        key: str, light: Sequence[Mapping[str, Any]], filing: cn.Filing
    ) -> CnParseResult | cn_child.Unreadable | None:
        """What a report's document says; None where raw holds no document to read, or no time is
        left to read it."""
        held = cn.held_report(light, filing.accession)
        if time.time() >= stop or held is None or held.pruned or held.outcome != "answered":
            return None
        documents = raw_store.stored_rows_where(
            CNINFO_FILINGS, key, {"accession": filing.accession}
        )
        body = cn.report_body(documents, held)
        published = filing.filing_date.isoformat() if filing.filing_date else None
        return None if body is None else cn_child.read(body, note=note, published=published)

    for key in keys:
        filer = found.get(key)
        if filer is None:
            stats["not_askable"] += 1
            continue
        light = raw_store.stored_rows_for(CNINFO_FILINGS, key, _CN_LIGHT)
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
            searches = raw_store.stored_rows_where(
                CNINFO_FILINGS, key, {"document": "announcements"}
            )
            newest = cn.newest_list(searches)
            if newest is not None:
                # Page 1 as last asked, and every later page the history walk stored, each report
                # once: pages shift as reports are added, and one key twice in an upsert fails it.
                once: dict[str, cn.Announcement] = {}
                for page in [newest, *dict(sorted(cn.history_pages(searches).items())).values()]:
                    for a in cn.parse_announcements(bytes(page["body"])):
                        once.setdefault(a.url, a)
                announced = list(once.values())
                with conn.cursor() as cur:
                    listed = upsert(
                        cur,
                        "market.security_filing",
                        cn.filing_rows(filer.security_ids, announced),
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
                stats["announcements"] += len(announced)
                stats["filing_rows_changed"] += listed.changed or 0
            due = cn.filings(conn, filer.security_ids, fetched_now)

        with postgres.connect() as conn:
            revenue = cn.annual_revenue(conn, filer.security_ids) if due else {}
            for filing, result in in_order(partial(reading, key, light), due):
                stats["filings"] += 1
                if time.time() >= stop:
                    stats["unreached"] += 1
                    continue
                held = cn.held_report(light, filing.accession)
                facts: list[segments.SegmentFact] | None = None
                if held is None and cn.is_dead(light, filing.accession):
                    # Stamped with no facts, so nothing the report wrote before is retracted.
                    outcome = "unreachable"
                    as_of = cn.last_server_error(light, filing.accession) or ""
                    context.log.warning(
                        "report %s of %s unreachable: server errors on %s",
                        filing.accession,
                        key,
                        ", ".join(cn.server_error_days(light, filing.accession)),
                    )
                elif held is None or held.pruned:
                    stats["not_held"] += 1
                    continue
                else:
                    outcome = {"absent": "no_report", "not_pdf": "no_report"}.get(
                        held.outcome, held.outcome
                    )
                    as_of = held.fetched_at
                if held is not None and held.outcome == "answered":
                    if result is None:
                        stats["not_held"] += 1
                        continue
                    if isinstance(result, cn_child.Unreadable):
                        outcome = "unreadable"
                        context.log.warning(
                            "report %s of %s unreadable: %s", filing.accession, key, result.reason
                        )
                    else:
                        facts, rescaled = cn.rescale_misstated_units(
                            result.facts,
                            cn.with_key_revenue(revenue, result),
                            cn.said_revenue(result),
                        )
                        facts, impossible = cn.without_impossible_splits(
                            facts, cn.key_revenue(result)
                        )
                        stats["splits_impossible"] += impossible
                        facts, computed_dropped = cn.keep_computed_revenue(facts, revenue)
                        stats["computed_dropped"] += computed_dropped
                        stats["computed_kept"] += sum(f.computed for f in facts)
                        outcome = "read"
                        stats["no_table"] += not facts
                        stats["read_note"] += bool(facts) and result.form == "note"
                        stats["units_rescaled"] += len(rescaled)
                        for (axis, ending), factor in sorted(rescaled.items()):
                            context.log.info(
                                "report %s of %s: %s %s read as x%s, the table's unit line "
                                "disagreeing with the company's revenue",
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
                            source=cn.SOURCE,
                            as_of=as_of,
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

    metadata = {
        "filers_requested": len(keys),
        "parser_version": vocabulary.parser_version,
        "outcomes": sum(stats[o] for o in CNINFO_OUTCOMES),
        **{
            name: stats[name]
            for name in (
                "filers_held",
                "not_askable",
                "announcements",
                "filing_rows_changed",
                "filings",
                *CNINFO_OUTCOMES,
                "no_table",
                "read_note",
                "units_rescaled",
                "splits_impossible",
                "computed_kept",
                "computed_dropped",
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


# ── DART (Korea) ───────────────────────────────────────────────────────────────────────────────


@dg.asset(
    ins={"raw_dart_corp_codes": dg.AssetIn(key=DART_CORP_CODES)},
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_TWO_WEEKS,
    metadata={"table": "market.security_filer"},
    description="Each Korean equity's DART corp code, from DART's own registry.",
)
def security_dart_filer(
    context: AssetExecutionContext, postgres: Postgres, raw_dart_corp_codes: list[dict[str, Any]]
) -> dg.MaterializeResult[None]:
    """Every Korean equity whose six-digit code the registry lists gets a filer row. A row is never
    deleted here: a company missing from this week's registry keeps its history."""
    archive = next(bytes(r["body"]) for r in raw_dart_corp_codes if r.get("body") is not None)
    corp = fd.corp_codes(archive)
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(fd.SECURITIES)
            securities = [(str(sid), str(code)) for sid, code in cur.fetchall()]
        rows = [
            {
                "security_id": sid,
                "source_code": fd.SOURCE,
                "filer_id": corp[code],
                "via": "registry",
            }
            for sid, code in securities
            if code in corp
        ]
        with conn.cursor() as cur:
            # CLAIMED AS THE REGISTRY'S: an issuer-sibling row for the same security becomes ours.
            written = upsert(
                cur,
                "market.security_filer",
                rows,
                conflict=["security_id", "source_code"],
                update=["filer_id", "via"],
            )
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            "listed": len(corp),
            "securities": len(securities),
            "mapped": len(rows),
            "unmapped": len(securities) - len(rows),
            "changed": -1 if written.changed is None else written.changed,
        }
    )


#: What an annual report considered in a run came to. They sum to `filings`.
#:   `read`         its instance was parsed, its rows written (or none) and marked;
#:   `no_instance`  DART holds no archive (014) or the archive holds no instance: marked;
#:   `too_large`    over the size gate: marked, unread;
#:   `not_zip`      DART answered something else: left due, asked again;
#:   `not_held`     stage 1 has not fetched it (refused or not asked yet): left due;
#:   `unreached`    the run's time ran out first (`runtime.stop_at`): left due;
#:   `failed`       the parse or the write raised: rolled back and left due.
DART_OUTCOMES = ("read", "no_instance", "too_large", "not_zip", "not_held", "unreached", "failed")

#: The columns that say what a filer's file holds, without a document's body.
_DART_LIGHT = ("document", "accession", "outcome", "fetched_at", "run_id")


def _separate_is_the_statement(
    raw_store: RawStore,
    key: str,
    light: Sequence[Mapping[str, Any]],
    periods: Mapping[str, str | None],
    accession: str,
) -> bool:
    """Whether a separate-only report is its year's statement: every OTHER held report of the
    filer for the same year is separate-only too. A sibling that consolidates, states no
    statements axis, or cannot be read means the separate figures are the parent's alone, and so
    does a report whose year its name does not state."""
    period = periods.get(accession)
    if period is None:
        return False
    for other, other_period in periods.items():
        if other == accession or other_period != period:
            continue
        held = fd.held_archive(light, other)
        if held is None or held.outcome != "answered":
            continue
        documents = raw_store.stored_rows_where(DART_FILINGS, key, {"accession": other})
        archive = fd.archive_body(documents, held)
        try:
            instance = fd.instance_of(archive) if archive is not None else None
        except fd.TooLarge:
            return False
        if instance is None or not fd.statement_text(instance)[1]:
            return False
    return True


@dg.asset(
    partitions_def=dart_filers,
    deps=[DART_FILINGS],
    backfill_policy=dg.BackfillPolicy.multi_run(DART_FILERS_PER_RUN),
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_FLOOR,
    metadata={"table": "market.security_segment"},
    description=(
        "Each DART filer's annual reports in `security_filing`, and the segments each report's "
        "XBRL instance states (`dart`)."
    ),
)
def dart_segment(
    context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.MaterializeResult[None]:
    """Per filer: the newest list's annual reports into `security_filing`, then every due report
    raw holds, read through the same parser as SEC's, one transaction per report.

    A REPORT IS MARKED READ ONLY WHEN SOMETHING SETTLED HAPPENED TO IT: parsed, absent or too
    large. A report stage 1 did not fetch, or fetched as something unrecognisable, is left due.
    """
    keys = list(context.partition_keys)
    stop = stop_at(context)
    run_id = context.run.run_id
    stats: Counter[str] = Counter({o: 0 for o in DART_OUTCOMES})
    errors: list[str] = []
    with postgres.connect() as conn:
        found = fd.filers(conn, keys)
        known = fx.known_currencies(conn)
        vocabulary = segments.vocabulary(conn, fd.REGULATOR)

    for key in keys:
        security_ids = found.get(key)
        if security_ids is None:
            stats["not_askable"] += 1
            continue
        light = raw_store.stored_rows_for(DART_FILINGS, key, _DART_LIGHT)
        if not light:
            continue
        stats["filers_held"] += 1
        fetched_now = sorted(
            {
                str(r["accession"])
                for r in light
                if r.get("document") == "instance" and r.get("run_id") == run_id
            }
        )
        with postgres.connect() as conn:
            pages = fd.newest_lists(
                raw_store.stored_rows_where(DART_FILINGS, key, {"document": "filings"})
            )
            filed = [f for page in pages for f in fd.parse_filings(bytes(page["body"])).filed]
            if pages:
                with conn.cursor() as cur:
                    listed = upsert(
                        cur,
                        "market.security_filing",
                        fd.filing_rows(security_ids, filed),
                        conflict=["security_id", "accession_number"],
                        update=["report_type", "filing_date", "source_code", "is_xbrl"],
                    )
                conn.commit()
                stats["annual_reports_listed"] += sum(f.is_annual for f in filed)
                stats["filing_rows_changed"] += listed.changed or 0
            due = fd.filings(conn, security_ids, fetched_now)
        # The year each report covers, for the separate-statement check below.
        periods = {f.rcept_no: fd.report_period(f.report_name) for f in filed}

        with postgres.connect() as conn:
            for filing in due:
                stats["filings"] += 1
                if time.time() >= stop:
                    stats["unreached"] += 1
                    continue
                held = fd.held_archive(light, filing.accession)
                if held is None:
                    stats["not_held"] += 1
                    continue
                if held.outcome == "not_zip":
                    stats["not_zip"] += 1
                    continue
                facts: list[segments.SegmentFact] | None = None
                outcome = {"absent": "no_instance"}.get(held.outcome, held.outcome)
                try:
                    if held.outcome == "answered":
                        documents = raw_store.stored_rows_where(
                            DART_FILINGS, key, {"accession": filing.accession}
                        )
                        archive = fd.archive_body(documents, held)
                        if archive is None:
                            stats["not_held"] += 1
                            continue
                        try:
                            instance = fd.instance_of(archive)
                        except fd.TooLarge:
                            instance, outcome = None, "too_large"
                        else:
                            outcome = "read" if instance is not None else "no_instance"
                        if instance is not None:
                            # A company filing separate statements only is read from them,
                            # unless another report of the same year consolidates.
                            text, separate_only = fd.statement_text(instance)
                            if separate_only and not _separate_is_the_statement(
                                raw_store, key, light, periods, filing.accession
                            ):
                                text, separate_only = segments.text_of(instance), False
                                stats["separate_beside_consolidated"] += 1
                            stats["separate_only"] += separate_only
                            facts = segments.segment_facts(text, vocabulary)
                            # A bank's total income: its own line, else rebuilt (2026-12-22).
                            facts, bank = fd.with_bank_total_income(
                                text, archive, vocabulary, facts
                            )
                            if bank is not None:
                                stats[f"total_income_{bank}"] += 1
                            stats["no_segments"] += not facts
                    with conn.cursor() as cur:
                        written = segment_tables.file_filing(
                            cur,
                            security_ids=filing.security_ids,
                            accession=filing.accession,
                            filed=filing.filing_date or date.min,
                            facts=facts,
                            source=fd.SOURCE,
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

    metadata = {
        "filers_requested": len(keys),
        "parser_version": vocabulary.parser_version,
        "outcomes": sum(stats[o] for o in DART_OUTCOMES),
        **{
            name: stats[name]
            for name in (
                "filers_held",
                "not_askable",
                "annual_reports_listed",
                "filing_rows_changed",
                "filings",
                *DART_OUTCOMES,
                "separate_only",
                "separate_beside_consolidated",
                "total_income_own",
                "total_income_rebuilt",
                "no_segments",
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
            description=f"{len(errors)} report(s) could not be read; first: {errors[0]}",
            metadata={**metadata, "first_error": errors[0], "last_error": errors[-1]},
        )
    return dg.MaterializeResult(metadata=metadata)


# ── NSE (India) ────────────────────────────────────────────────────────────────────────────────

#: How a due result can end in stage 2. They partition `filings`, so they sum to it. `standalone`
#: is read and wanted nothing: the company also files a consolidated result for that year, which
#: is its statement. A standalone filing that IS its year's statement (no consolidated filing
#: listed: a company without subsidiaries) is `read`, and counted again as `standalone_read`.
#: `unreached` is a result the run's time ran out before (`runtime.stop_at`), left due.
NSE_OUTCOMES = (
    "read", "standalone", "no_instance", "not_answer", "not_held", "unreached", "failed",
)  # fmt: skip

_NSE_LIGHT = ("document", "accession", "outcome", "fetched_at", "run_id")


@dg.asset(
    partitions_def=nse_filers,
    deps=[NSE_FILINGS],
    backfill_policy=dg.BackfillPolicy.multi_run(NSE_FILERS_PER_RUN),
    pool="sql",
    group_name="segments",
    kinds={"postgres"},
    freshness_policy=FRESH_FLOOR,
    metadata={"table": "market.security_segment"},
    description=(
        "Each NSE filer's annual results in `security_filing`, and the segments each year's "
        "statement states (`nse`): the consolidated result's XBRL instance, or the standalone one "
        "for a year with no consolidated result, normalised first."
    ),
)
def nse_segment(
    context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.MaterializeResult[None]:
    """Per filer: the newest lists' `.xml` results into `security_filing` (the results list and the
    integrated filings), then every due result raw holds, normalised (`nse.normalise`) and read
    through the same parser as SEC's, one transaction per result.

    A RESULT IS MARKED READ ONLY WHEN SOMETHING SETTLED HAPPENED TO IT: parsed, standalone, or
    absent (404). A result stage 1 did not fetch, or fetched as something that is not an instance,
    is left due.
    """
    keys = list(context.partition_keys)
    stop = stop_at(context)
    run_id = context.run.run_id
    stats: Counter[str] = Counter({o: 0 for o in NSE_OUTCOMES})
    errors: list[str] = []
    with postgres.connect() as conn:
        found = fn.filers(conn, keys)
        known = fx.known_currencies(conn)
        vocabulary = segments.vocabulary(conn, fn.REGULATOR)

    for key in keys:
        security_ids = found.get(key)
        if security_ids is None:
            stats["not_askable"] += 1
            continue
        light = raw_store.stored_rows_for(NSE_FILINGS, key, _NSE_LIGHT)
        if not light:
            continue
        stats["filers_held"] += 1
        fetched_now = sorted(
            {
                str(r["accession"])
                for r in light
                if r.get("document") == "instance" and r.get("run_id") == run_id
            }
        )
        with postgres.connect() as conn:
            # BOTH LISTS: the results list to FY2024, the integrated filings from FY2025.
            lists = {
                document: fn.newest_list(
                    raw_store.stored_rows_where(NSE_FILINGS, key, {"document": document}),
                    document,
                )
                for document in ("filings", fn.INTEGRATED)
            }
            listed_body, integrated_body = (
                bytes(held["body"]) if held is not None else None
                for held in (lists["filings"], lists[fn.INTEGRATED])
            )
            filed = fn.results(listed_body, integrated_body)
            # THE YEAR'S STATEMENT: a standalone filing is read when no consolidated result is
            # listed for its year and the year is outside the consolidated span
            # (`fn.standalone_statements`).
            alone = fn.standalone_statements(
                filed, fn.consolidated_years(listed_body, integrated_body)
            )
            if filed:
                with conn.cursor() as cur:
                    listed = upsert(
                        cur,
                        "market.security_filing",
                        fn.filing_rows(security_ids, filed),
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
                stats["results_listed"] += len(filed)
                stats["filing_rows_changed"] += listed.changed or 0
            due = fn.filings(conn, security_ids, fetched_now)

        with postgres.connect() as conn:
            for filing in due:
                stats["filings"] += 1
                if time.time() >= stop:
                    stats["unreached"] += 1
                    continue
                held = fn.held_instance(light, filing.accession)
                if held is None:
                    stats["not_held"] += 1
                    continue
                if held.outcome == "not_answer":
                    stats["not_answer"] += 1
                    continue
                facts: list[segments.SegmentFact] | None = None
                outcome = "no_instance"
                try:
                    if held.outcome == "answered":
                        documents = raw_store.stored_rows_where(
                            NSE_FILINGS, key, {"accession": filing.accession}
                        )
                        body = fn.instance_body(documents, filing.accession, held)
                        if body is None:
                            stats["not_held"] += 1
                            continue
                        standalone_ok = filing.accession in alone
                        try:
                            normalised = fn.normalise(
                                segments.text_of(body), standalone_ok=standalone_ok
                            )
                        except fn.NotConsolidated:
                            outcome = "standalone"
                        else:
                            outcome = "read"
                            stats["standalone_read"] += standalone_ok
                            stats["members_named"] += normalised.named
                            stats["contexts_annualised"] += normalised.annualised
                            facts = segments.segment_facts(normalised.xml, vocabulary)
                            stats["no_segments"] += not facts
                    with conn.cursor() as cur:
                        written = segment_tables.file_filing(
                            cur,
                            security_ids=filing.security_ids,
                            accession=filing.accession,
                            filed=filing.filing_date or date.min,
                            facts=facts,
                            source=fn.SOURCE,
                            as_of=held.fetched_at,
                            known_currencies=known,
                            parser_version=vocabulary.parser_version,
                        )
                    conn.commit()
                except Exception as exc:  # one result must not take the run's others with it
                    conn.rollback()
                    stats["failed"] += 1
                    errors.append(f"{key} {filing.accession}: {type(exc).__name__}: {exc}"[:300])
                    continue
                stats.update(written)
                stats[outcome] += 1

    metadata = {
        "filers_requested": len(keys),
        "parser_version": vocabulary.parser_version,
        "outcomes": sum(stats[o] for o in NSE_OUTCOMES),
        **{
            name: stats[name]
            for name in (
                "filers_held",
                "not_askable",
                "results_listed",
                "filing_rows_changed",
                "filings",
                *NSE_OUTCOMES,
                "standalone_read",
                "no_segments",
                "members_named",
                "contexts_annualised",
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
            description=f"{len(errors)} result(s) could not be read; first: {errors[0]}",
            metadata={**metadata, "first_error": errors[0], "last_error": errors[-1]},
        )
    return dg.MaterializeResult(metadata=metadata)
