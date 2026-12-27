"""Stage 1 of the industries family: Wikidata's answers, kept whole."""

import json
import time
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import industries
from muffin_ingest.providers import wikidata

from muffin_ingest_dagster.defs.industries.partitions import FRESH, industry_buckets
from muffin_ingest_dagster.lib.resources import Postgres

#: Between two questions. The service states no rate; a bucket is about a dozen questions.
PACE_S = 2.0


@dg.asset(
    partitions_def=industry_buckets,
    backfill_policy=dg.BackfillPolicy.multi_run(1),
    pool="wikidata",
    io_manager_key="parquet_io",
    group_name="industries",
    kinds={"wikidata", "parquet"},
    freshness_policy=FRESH,
    # A SHARED, FREE SERVICE THAT TIMES OUT NOW AND THEN, and a bucket's turn comes once a quarter.
    # Any question refused fails the whole step, so a bucket is stored complete or not at all.
    retry_policy=dg.RetryPolicy(max_retries=2, delay=300),
    description="Which industries Wikidata lists a thirteenth of our companies under, as answered.",
)
def raw_wikidata_industry(context: AssetExecutionContext, postgres: Postgres) -> Any:
    """One question per 250 ISINs, LEIs or SEC numbers of the bucket's companies.

    THE IDENTIFIERS ASKED ABOUT ARE STORED BESIDE EACH ANSWER: one Wikidata does not know is absent
    from the answer, so nothing else would say it was asked.
    """
    with postgres.connect() as conn, conn.cursor() as cur:
        cur.execute(industries.IDENTIFIERS)
        wanted = industries.to_ask(cur.fetchall(), context.partition_key)

    rows: list[dict[str, Any]] = []
    for kind, values in wanted.items():
        for start in range(0, len(values), industries.PER_QUESTION):
            asked = values[start : start + industries.PER_QUESTION]
            if rows:
                time.sleep(PACE_S)
            document = wikidata.ask(industries.PROPERTIES[kind], asked)
            rows.append(
                {
                    **document.as_row(context.run.run_id),
                    "bucket": context.partition_key,
                    "identifier": kind,
                    "asked": json.dumps(asked),
                }
            )
    context.add_output_metadata(
        {
            "questions": len(rows),
            **{f"asked_{kind}": len(values) for kind, values in wanted.items()},
            "bytes": sum(len(r["body"]) for r in rows),
        }
    )
    if not rows:
        raise dg.Failure("the bucket holds no company with an identifier to ask by")
    return rows
