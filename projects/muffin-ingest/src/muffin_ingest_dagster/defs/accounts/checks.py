"""The accounts family's checks, evaluated daily by `segment_read_checks`: a check on an asset is
otherwise evaluated only when the asset materialises, so a lane that stopped would stop it too."""

import dagster as dg
from muffin_ingest.facets import filed_accounts

from muffin_ingest_dagster.lib.resources import Postgres

DERIVED = dg.AssetKey("derived_security_metrics")

#: How long after a report was filed its accounts may be unread. The lanes fetch a report within a
#: few days of its filing, and India's and Korea's filers are visited at least every 30 days.
UNREAD_AFTER_DAYS = 37
#: How few of the core figures of the last week's readings may equal Yahoo's for the same year. The
#: three hold for 95 to 99% (2026-12-31, over every report held), and a wrong name for a whole
#: country would take one of them under this at once.
LEAST_AGREEMENT = 0.85
#: Fewer comparisons than this say nothing: a quiet week reads a handful of companies.
FEWEST = 30


@dg.asset_check(asset=DERIVED, blocking=False, additional_deps=[dg.AssetKey("edinet_statement")])
def every_filer_s_accounts_were_read(postgres: Postgres) -> dg.AssetCheckResult:
    """No company with a report filed over `UNREAD_AFTER_DAYS` ago, and read for its business lines,
    has had no reading of its accounts since."""
    with postgres.connect() as conn:
        unread = filed_accounts.unread(conn, UNREAD_AFTER_DAYS)
    return dg.AssetCheckResult(
        passed=not any(unread.values()),
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={source: n for source, n in sorted(unread.items())} or {"unread": 0},
    )


@dg.asset_check(asset=DERIVED, blocking=False, additional_deps=[dg.AssetKey("dart_statement")])
def filed_accounts_agree_with_yahoo(postgres: Postgres) -> dg.AssetCheckResult:
    """Total assets, net income and operating cash of the accounts read in the last week equal
    Yahoo's, where it states the same year, for most companies of each country."""
    with postgres.connect() as conn:
        found = filed_accounts.agreement(conn)
    judged = {k: (same, of) for k, (same, of) in found.items() if of >= FEWEST}
    return dg.AssetCheckResult(
        passed=all(same >= LEAST_AGREEMENT * of for same, of in judged.values()),
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            f"{source} {line}": f"{same} of {of}" for (source, line), (same, of) in found.items()
        }
        or {"compared": 0},
    )
