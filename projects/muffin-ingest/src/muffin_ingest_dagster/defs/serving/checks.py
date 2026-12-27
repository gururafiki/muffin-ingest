"""Once a day, the business-lines table is computed whole and compared with the updated one."""

import dagster as dg

from muffin_ingest_dagster.defs.serving.core import (
    SERVING_POOL,
    security_segment_spine,
    update_segment_spine,
)
from muffin_ingest_dagster.lib.resources import Postgres

#: MORE THAN A FEW MEANS THE UPDATES STOPPED SEEING CHANGES. Some changes name nobody on purpose: a
#: regulator's rank, an axis's kind, or the date of a filing already read. They are rare, small, and
#: put right here, so a handful is a warning and a hundred an error.
MANY = 100

#: The whole table took 118 s on average and 458 s at worst (2026-12-20..27), and the worker's own
#: limit is 120 s a statement.
REBUILD_TIMEOUT = "900s"


@dg.asset_check(
    asset=security_segment_spine,
    pool=SERVING_POOL,
    description="No company's business lines had changed without being updated.",
)
def the_business_lines_match_a_rebuild(postgres: Postgres) -> dg.AssetCheckResult:
    """The rebuild writes what differed as well, so a miss lasts a day at most."""
    waiting = update_segment_spine(postgres)
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute("select set_config('statement_timeout', %s, false)", (REBUILD_TIMEOUT,))
            cur.execute("select rows_changed, missed from market.rebuild_segment_spine()")
            row = cur.fetchone()
        conn.commit()
    if row is None:
        raise dg.Failure("market.rebuild_segment_spine answered nothing")
    changed, missed = int(row[0]), [str(company) for company in row[1]]
    return dg.AssetCheckResult(
        passed=not missed,
        severity=(
            dg.AssetCheckSeverity.ERROR if len(missed) >= MANY else dg.AssetCheckSeverity.WARN
        ),
        metadata={
            "companies_missed": len(missed),
            "rows_changed": changed,
            "updated_first": waiting["companies"],
            "still_waiting": waiting["waiting"],
            "missed": ", ".join(missed[:20]) or "none",
        },
    )
