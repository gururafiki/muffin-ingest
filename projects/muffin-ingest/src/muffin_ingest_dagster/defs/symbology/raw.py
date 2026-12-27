"""Stage 1 of the symbology family: what the provider sent, kept whole."""

from datetime import timedelta
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import symbology as sym
from muffin_ingest.providers import openfigi as figi
from muffin_ingest.providers import yahoo_search

from muffin_ingest_dagster.defs.symbology.conditions import SYMBOLOGY_AUTOMATION
from muffin_ingest_dagster.defs.symbology.partitions import (
    SYMBOLOGY_PER_RUN,
    symbology_subjects,
)
from muffin_ingest_dagster.lib import partitioned
from muffin_ingest_dagster.lib.resources import Postgres


#: OpenFIGI's batch, READ PER RUN because a key changes it tenfold. The provider states both
#: ceilings in its own 413 (10 unkeyed, 100 keyed), and this repo had been sending no key while
#: holding one — so 200 partitions cost 20 requests where they now cost 2. The rungs stay
#: partitioned per SECURITY rather than per batch precisely so this number can change without
#: re-keying the grid.
def mapping_jobs_per_request() -> int:
    return figi.mapping_jobs_per_request()


def _subjects(
    context: AssetExecutionContext, postgres: Postgres, *evidence: str
) -> tuple[list[str], dict[str, Any], dict[str, str]]:
    """The keys this rung has something to ask about, what to ask with, and what it is asking.

    A RUN COVERS THE FAMILY'S GRID; A RUNG COVERS THE SUBSET IT CAN HELP. The three rungs share one
    partitions definition because `security_symbology` consumes all three, so the grid holds every
    security missing ANY of their evidence — and a rung asked about a subject whose evidence we
    already hold would spend a provider request to be told what is already written down. Yahoo's
    search is one request per subject, so that is not a rounding error: measured 2026-09-20, the
    ladder's population is 5,697 securities missing a ticker against 1,618 missing a provider
    symbol.

    A SKIPPED SUBJECT STILL GETS A FILE, because `by_partition` writes one for every key in the
    run. The partition's claim stays true — this rung was asked about this subject and had nothing
    to ask — and the counters say which happened.

    ONE REQUEST CAN ANSWER TWO QUESTIONS, AND THEN THE ROW MUST SAY WHICH WAS ASKED. The local
    rung's ISIN lookup returns every line of the class, naming the local line AND the share class,
    so it asks about a subject missing either. The third value maps each asked subject to what it
    was asked for (`share_class_figi,symbol`), because a question nobody asked must never be
    observed as answered with nothing — that defect wrote three false `miss` rows on this lane's
    first live run (2026-09-22).
    """
    keys = list(context.partition_keys)
    with postgres.connect() as conn:
        needs = {e: sym.subjects_needing(conn, e) for e in evidence}
        asking = {k: ",".join(sorted(e for e in evidence if k in needs[e])) for k in keys}
        attributes = sym.attributes_for(conn, [k for k, v in asking.items() if v])
    return keys, attributes, {k: asking[k] for k in attributes}


def _rung_metadata(
    context: AssetExecutionContext,
    keys: list[str],
    attributes: dict[str, Any],
    rows: int,
    asked_for: dict[str, str],
) -> None:
    asked = len(attributes)
    per_evidence: dict[str, int] = {}
    for question in asked_for.values():
        for evidence in question.split(","):
            per_evidence[evidence] = per_evidence.get(evidence, 0) + 1
    context.add_output_metadata(
        {
            "subjects": len(keys),
            "asked": asked,
            # SUMS TO `subjects`, WHICH IS THE POINT. A gap between these and the partition count
            # is a branch that forgot to count, and this pipeline has paid for exactly that: a
            # throttled price partition once reported `unasked=0` while 5,437 securities had never
            # been asked at all.
            "skipped_have_evidence": len(keys) - asked,
            "rows": rows,
            # PER QUESTION, AND THESE OVERLAP: one subject asked for its symbol and its share class
            # is counted under both. They say what the requests were FOR, not how many there were.
            **{f"asked_for_{e}": n for e, n in sorted(per_evidence.items())},
        }
    )


@dg.asset(
    partitions_def=symbology_subjects,
    backfill_policy=dg.BackfillPolicy.multi_run(SYMBOLOGY_PER_RUN),
    pool="openfigi_mapping",
    io_manager_key="parquet_io",
    group_name="symbology",
    kinds={"openfigi", "parquet"},
    automation_condition=SYMBOLOGY_AUTOMATION,
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(days=7)),
    description="OpenFIGI's US lookup for each security, response whole.",
)
def raw_figi_ticker(context: AssetExecutionContext, postgres: Postgres) -> Any:
    """Per security, the `/v3/mapping` body restricted to `exchCode: US`.

    The US ticker is the identifier SEC and every non-provider consumer join on; OpenFIGI spells
    it `BRK/B` where SEC and the market spell `BRK-B`. The response body is stored WHOLE for the
    batch that covered the security, with `position` saying which entry answers it — the mapping
    response is positional and a reorder would attach one company's listing to another's.
    """
    keys, attributes, asked_for = _subjects(context, postgres, sym.NEEDS_TICKER)
    rows = _map_in_batches(
        context,
        attributes,
        asked_for,
        scheme="ticker",
        jobs=lambda isin: {"idType": "ID_ISIN", "idValue": isin, "exchCode": "US"},
    )
    _rung_metadata(context, keys, attributes, len(rows), asked_for)
    return partitioned.by_partition(context, rows, key=lambda r: str(r["security_id"]))


@dg.asset(
    partitions_def=symbology_subjects,
    backfill_policy=dg.BackfillPolicy.multi_run(SYMBOLOGY_PER_RUN),
    pool="openfigi_mapping",
    io_manager_key="parquet_io",
    group_name="symbology",
    kinds={"openfigi", "parquet"},
    automation_condition=SYMBOLOGY_AUTOMATION,
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(days=7)),
    description="OpenFIGI's every-venue lookup for each security, response whole.",
)
def raw_figi_local_symbol(context: AssetExecutionContext, postgres: Postgres) -> Any:
    """The same mapping UNFILTERED, so every venue's match is on record for the local line.

    IT ALSO ANSWERS THE SHARE CLASS, so it asks about a subject missing either. An ISIN lookup
    returns every line of the class, each carrying `shareClassFIGI` — the identity a security is
    keyed on since 2026-09-26. Measured that day: 1,393 of the 1,518 answers this rung had stored
    already named exactly one class, and none named two.
    """
    keys, attributes, asked_for = _subjects(
        context, postgres, sym.NEEDS_SYMBOL, sym.NEEDS_SHARE_CLASS
    )
    rows = _map_in_batches(
        context,
        attributes,
        asked_for,
        scheme="symbol",
        jobs=lambda isin: {"idType": "ID_ISIN", "idValue": isin},
    )
    _rung_metadata(context, keys, attributes, len(rows), asked_for)
    return partitioned.by_partition(context, rows, key=lambda r: str(r["security_id"]))


@dg.asset(
    partitions_def=symbology_subjects,
    backfill_policy=dg.BackfillPolicy.multi_run(SYMBOLOGY_PER_RUN),
    pool="yfinance",
    io_manager_key="parquet_io",
    group_name="symbology",
    kinds={"yahoo", "parquet"},
    description="Yahoo's ISIN search answer for each security, response whole.",
)
def raw_yahoo_symbol(context: AssetExecutionContext, postgres: Postgres) -> Any:
    """Per security, Yahoo's `/v1/finance/search?q=<ISIN>` body, response whole.

    THE EXPENSIVE RUNG: one request per subject, where the mapping rungs get a hundred. It is also
    the FALLBACK — it exists for the securities OpenFIGI cannot name a local line for — so asking
    it about a security whose symbol we already hold is a whole request spent on a known answer.

    AND IT IS THE ONE RUNG WITH NO AUTOMATION CONDITION, ON PURPOSE. The other two spend OpenFIGI's
    budget, which nothing else in this deployment competes for. This one spends YAHOO's, and that
    is the budget the nightly price sweep lives on — measured 2026-09-19, the provider refused it
    at call 138 of ~601, and a night that asks 46% of the universe is a night of missing bars. 1,618
    subjects here is more than a whole night's price allowance.

    So it stays an OPERATOR'S BACKFILL until that trade has been measured rather than assumed,
    which is the same shape as `new_exchange_sweeps`: the work is VISIBLE as unmaterialised
    partitions and costs nothing until someone asks for it. Giving it a condition is a one-line
    change on the day the measurement says it is affordable.
    """
    keys, attributes, asked_for = _subjects(context, postgres, sym.NEEDS_SYMBOL)
    rows: list[dict[str, Any]] = []
    for sid, attr in attributes.items():
        doc = yahoo_search.search(attr["isin"])
        row = doc.as_row(context.run.run_id)
        row["security_id"] = sid
        row["position"] = 0
        row["asked_with"] = attr["isin"]
        row["asked_for"] = asked_for[sid]
        row["scheme"] = "symbol"
        rows.append(row)
    _rung_metadata(context, keys, attributes, len(rows), asked_for)
    return partitioned.by_partition(context, rows, key=lambda r: str(r["security_id"]))


def _map_in_batches(
    context: AssetExecutionContext,
    attributes: dict[str, Any],
    asked_for: dict[str, str],
    *,
    scheme: str,
    jobs: Any,
) -> list[dict[str, Any]]:
    """One `/v3/mapping` request per ten subjects, each subject keeping its own position.

    `security_id` IS ADDED TO THE ROW, and it is the one addition rule 3 allows without argument:
    the body is a positional array of ten answers and carries nothing that says which of our
    securities job j was asked for. Without it the partition's own file could not be read back on
    its own — which is the whole reason raw is partitioned.

    `asked_for` IS THE SAME KIND OF ADDITION: what the question WAS cannot be derived later, because
    the evidence it depended on changes the moment stage 2 adopts an answer. Files written before
    it existed lack the column and were asked only for the rung's own scheme.
    """
    subjects = list(attributes)
    rows: list[dict[str, Any]] = []
    per_request = mapping_jobs_per_request()
    for i in range(0, len(subjects), per_request):
        chunk = subjects[i : i + per_request]
        doc = figi.mapping([jobs(attributes[s]["isin"]) for s in chunk])
        for position, sid in enumerate(chunk):
            row = doc.as_row(context.run.run_id)
            row["security_id"] = sid
            row["position"] = position
            row["asked_with"] = attributes[sid]["isin"]
            row["asked_for"] = asked_for[sid]
            row["scheme"] = scheme
            rows.append(row)
    return rows
