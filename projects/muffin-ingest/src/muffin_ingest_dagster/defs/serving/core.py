"""The served tables, refreshed after the lanes that write what they are made of. No provider call.

BOTH ARE FUNCTIONS IN THE DATABASE (muffin-deployment, `market.update_segment_spine` and
`market.refresh_facets`), tested there. They ran from pg_cron until 2026-12-27, where nothing here
could see one fail.
"""

import time
from datetime import timedelta

import dagster as dg
from dagster import AssetExecutionContext

from muffin_ingest_dagster.lib.resources import Postgres

#: A SLOT OF THEIR OWN. Refreshing reads the lanes' tables and writes only these two, so it waits
#: for no lane, and no lane waits for it.
SERVING_POOL = "serving"

#: Companies in one update, 14 ms each (measured 2026-12-27: 50 in 0.7 s, 500 in 6.6 s). Each
#: update commits, so a lane writing one of its companies waits seconds at most.
COMPANIES_PER_UPDATE = 200

#: When a run stops asking. An hour names ~120 companies on a day of re-reads, and one regulator
#: read again whole names thousands: what is left waits for the next hour.
UPDATE_SECONDS = 600.0

#: The refreshes are hourly.
FRESH = dg.FreshnessPolicy.time_window(fail_window=timedelta(hours=3))

#: Every lane that writes `market.security_segment`, for the lineage.
SEGMENT_LANES = (
    "sec_segment",
    "cninfo_segment",
    "dart_segment",
    "nse_segment",
    "edinet_segment",
    "esef_segment",
    "hkex_segment",
    "mops_segment",
    "cvm_segment",
)


def update_segment_spine(postgres: Postgres, *, seconds: float = UPDATE_SECONDS) -> dict[str, int]:
    """Updates companies until none is waiting, one transaction a page."""
    started = time.monotonic()
    done = {"companies": 0, "rows_changed": 0, "waiting": 0, "updates": 0}
    with postgres.connect() as conn:
        while True:
            with conn.cursor() as cur:
                cur.execute(
                    "select companies, rows_changed, remaining "
                    "from market.update_segment_spine(%s)",
                    (COMPANIES_PER_UPDATE,),
                )
                row = cur.fetchone()
            conn.commit()
            if row is None:
                raise dg.Failure("market.update_segment_spine answered nothing")
            companies, changed, waiting = (int(v) for v in row)
            done["companies"] += companies
            done["rows_changed"] += changed
            done["updates"] += 1
            done["waiting"] = waiting
            # NONE TAKEN WHILE SOME WAIT: a lane is writing those, and they are the next hour's.
            if companies == 0 or waiting == 0 or time.monotonic() - started > seconds:
                return done


@dg.asset(
    deps=[dg.AssetKey(lane) for lane in SEGMENT_LANES],
    pool=SERVING_POOL,
    group_name="serving",
    kinds={"postgres"},
    freshness_policy=FRESH,
    metadata={"table": "market.security_segment_spine"},
    description="Every company's newest business lines, updated for the companies that changed.",
)
def security_segment_spine(
    context: AssetExecutionContext, postgres: Postgres
) -> dg.MaterializeResult[None]:
    """`market.segment_spine_due` names the companies: triggers fill it from every statement that
    changes a figure, a member's mapping or its label."""
    done = update_segment_spine(postgres)
    context.log.info("%(companies)s companies updated, %(waiting)s waiting", done)
    return dg.MaterializeResult(metadata=done)


@dg.asset(
    deps=[dg.AssetKey("security_classification"), dg.AssetKey("security_listing")],
    pool=SERVING_POOL,
    group_name="serving",
    kinds={"postgres"},
    freshness_policy=FRESH,
    metadata={"table": "market.security_facets"},
    description="The screener's table: one row a security, with everything it filters on.",
)
def security_facets(
    context: AssetExecutionContext, postgres: Postgres
) -> dg.MaterializeResult[None]:
    """A refresh with no rows raises in the database, so the previous table keeps serving."""
    started = time.monotonic()
    with postgres.connect() as conn:
        with conn.cursor() as cur:
            cur.execute("select rows_refreshed from market.refresh_facets()")
            row = cur.fetchone()
        conn.commit()
    took = round((time.monotonic() - started) * 1000)
    rows = int(row[0]) if row else 0
    context.log.info("%s securities in %s ms", rows, took)
    return dg.MaterializeResult(metadata={"rows": rows, "duration_ms": took})
