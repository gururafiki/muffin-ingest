"""Derived from the ladder's evidence: a company held twice becomes one record. No provider call."""

from datetime import timedelta
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext

from muffin_ingest_dagster.defs.prices.partitions import SECURITY_PARTITION
from muffin_ingest_dagster.defs.symbology.partitions import SYMBOLOGY_PARTITIONS
from muffin_ingest_dagster.lib.resources import Postgres

#: HOW MANY PAIRS ONE RUN MERGES. A merge took 0.05 s on average and 0.2 s at most (31 of them,
#: rolled back on production, 2026-12-25), so this is not about time: it bounds what one wrong
#: evidence row could cost before someone reads the run. What is left waits a day.
MERGE_LIMIT = 25

#: HOW MANY KEYS ONE RUN MAY REMOVE FROM A GRID. A key goes when its record is gone from
#: `market.security`; a read that came back short would name thousands, and removing those would
#: throw away the record that their histories were collected.
MAX_RETIRED_KEYS = 100

MERGE = "select market.merge_duplicate_securities(%s)"
HELD = "select security_id::text from market.security"

#: Two companies answering to one price symbol, whatever their share classes say.
SHARED_SYMBOL = """
select m.symbol, string_agg(s.name, ' / ' order by s.name)
  from market.symbol_security m
  join market.security s on s.security_id = m.security_id
 group by m.symbol
having count(*) > 1
 order by m.symbol
"""


@dg.asset(
    pool="sql",
    group_name="universe",
    kinds={"postgres"},
    # A daily schedule: two missed days are a schedule that stopped.
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(days=3)),
    description=(
        "Companies held twice under one share class, merged into the record whose price line is "
        "the company's. No provider call."
    ),
)
def merged_security(
    context: AssetExecutionContext, postgres: Postgres
) -> "dg.MaterializeResult[None]":
    """`market.merge_duplicate_securities`, then the merged ids leave the partition grids.

    ONE COMPANY BECOMES TWO RECORDS WHEN ITS ISIN CHANGES, or when a fund buys a company that was
    added from an exchange directory: neither names an identifier the first record holds. The
    ladder then learns that both are one share class. 31 were held so on 2026-12-25, and the user
    decided that a new pair merges by itself.

    THE DATABASE CHOOSES THE PAIRS AND THE SURVIVOR (`market.duplicate_security`), so this asset
    cannot name a pair, and what moved is on record in `market.security_merge`.

    THE GRIDS FOLLOW THE UNIVERSE. `security` and `symbology_subject` list ids, and a merged or
    deleted record's key would be asked about, and answered with nothing, on every rotation.
    """
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(MERGE, (MERGE_LIMIT,))
            row = cur.fetchone()
        conn.commit()
        with conn.cursor() as cur:
            cur.execute(HELD)
            held = {str(r[0]) for r in cur.fetchall()}
    report: dict[str, Any] = row[0] if row else {}
    merged: list[dict[str, Any]] = report.get("merged") or []
    for m in merged:
        context.log.info(
            "merged %s (%s) into %s, chosen by %s: moved %s; already held %s; another line's %s",
            m.get("name"),
            m.get("dropped_symbol") or "no symbol",
            m.get("kept_symbol"),
            m.get("chosen_by"),
            m.get("moved"),
            m.get("already_held"),
            m.get("other_line"),
        )

    retired: dict[str, int] = {}
    for grid in (SECURITY_PARTITION, SYMBOLOGY_PARTITIONS):
        gone = [k for k in context.instance.get_dynamic_partitions(grid) if k not in held]
        if len(gone) > MAX_RETIRED_KEYS:
            raise dg.Failure(
                description=(
                    f"{len(gone)} keys of `{grid}` name no company we hold, more than "
                    f"{MAX_RETIRED_KEYS}: the read of market.security is short, or many records "
                    "were deleted. None was removed."
                )
            )
        for key in gone:
            context.instance.delete_dynamic_partition(grid, key)
        retired[grid] = len(gone)

    return dg.MaterializeResult(
        metadata={
            "found": report.get("found"),
            "merged": len(merged),
            "left_for_the_next_run": int(report.get("found") or 0) - len(merged),
            "pairs": "; ".join(
                f"{m.get('dropped_symbol') or m.get('name')} into {m.get('kept_symbol')}"
                for m in merged
            )
            or "none",
            "price_keys_retired": retired[SECURITY_PARTITION],
            "symbology_keys_retired": retired[SYMBOLOGY_PARTITIONS],
        }
    )
