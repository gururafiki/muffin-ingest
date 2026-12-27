"""Stage 2 of the industries family: Wikidata's labels as taxonomy nodes, and who carries them."""

from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import industries
from muffin_ingest.writers import retract_unproduced, upsert

from muffin_ingest_dagster.defs.industries.partitions import FRESH, industry_buckets
from muffin_ingest_dagster.lib.resources import Postgres


@dg.asset(
    partitions_def=industry_buckets,
    backfill_policy=dg.BackfillPolicy.multi_run(1),
    pool="sql",
    group_name="industries",
    kinds={"postgres"},
    freshness_policy=FRESH,
    metadata={"table": "market.security_taxonomy"},
    description="Each company's Wikidata industries, replacing those its newest answer dropped.",
)
def security_wikidata_industry(
    context: AssetExecutionContext, postgres: Postgres, raw_wikidata_industry: Any
) -> dg.MaterializeResult[None]:
    """No provider call. One transaction.

    A COMPANY'S LABELS ARE REPLACED ONLY BY OTHER LABELS. Where its newest answer states industries,
    the ones it no longer states go. Where it states none, what we hold stays and is counted
    (`kept_unanswered`): an editor who removed a company's ISIN has not changed its business.
    """
    bucket = context.partition_key
    answers = industries.read(raw_wikidata_industry)
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(industries.IDENTIFIERS)
            held = [r for r in cur.fetchall() if industries.bucket_of(str(r[0])) == bucket]
            labelled = industries.by_security(held, answers)
            names = {code: name for found in labelled.values() for code, name in found.items()}
            nodes = upsert(
                cur,
                "market.taxonomy_node",
                [
                    {"taxonomy_id": industries.TAXONOMY, "code": code, "name": name, "level": 1}
                    for code, name in sorted(names.items())
                ],
                conflict=["taxonomy_id", "code"],
            )
            # READ BACK: an insert that does nothing for a node already there returns no id.
            cur.execute(
                "select code, node_id::text from market.taxonomy_node "
                "where taxonomy_id = %s and code = any(%s)",
                (industries.TAXONOMY, sorted(names)),
            )
            node_of = {str(code): str(node) for code, node in cur.fetchall()}
            rows = [
                {
                    "security_id": security,
                    "node_id": node_of[code],
                    "source_code": industries.SOURCE,
                }
                for security, found in sorted(labelled.items())
                for code in sorted(found)
            ]
            result = upsert(
                cur,
                "market.security_taxonomy",
                rows,
                conflict=["security_id", "node_id", "source_code"],
            )
            retracted = 0
            for security in sorted(labelled):
                retracted += retract_unproduced(
                    cur,
                    "market.security_taxonomy",
                    [r for r in rows if r["security_id"] == security],
                    scope={"security_id": security, "source_code": industries.SOURCE},
                    key=["node_id"],
                    types={"node_id": "uuid"},
                ).retracted
            cur.execute(
                "select count(distinct security_id) from market.security_taxonomy "
                "where source_code = %s and security_id = any(%s::uuid[])",
                (
                    industries.SOURCE,
                    sorted({str(r[0]) for r in held} - set(labelled)),
                ),
            )
            counted = cur.fetchone()
        conn.commit()
    return dg.MaterializeResult(
        metadata={
            "companies": len({str(r[0]) for r in held}),
            "asked": answers.asked,
            "known_to_wikidata": len(answers.known),
            "labelled": len(labelled),
            "labels": result.written,
            "changed": result.changed or 0,
            "new_industries": nodes.changed or 0,
            "retracted": retracted,
            "kept_unanswered": int(counted[0]) if counted else 0,
        }
    )
