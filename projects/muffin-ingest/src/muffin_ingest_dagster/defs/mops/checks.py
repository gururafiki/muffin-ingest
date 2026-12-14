"""Asset checks of Taiwan's segment lane."""

import dagster as dg
from muffin_ingest.facets import mops as fm

from muffin_ingest_dagster.lib.resources import Postgres

MOPS_SEGMENT = dg.AssetKey("mops_segment")

#: How long an annual report may sit in `security_filing` never read before the check counts it: a
#: filer is visited on its 30-day floor, so a month and a week is a stopped lane.
UNREAD_AFTER_DAYS = 37


@dg.asset_check(asset=MOPS_SEGMENT, blocking=False)
def every_mops_report_was_read(postgres: Postgres) -> dg.AssetCheckResult:
    """No annual report has been held past a floor cycle and never read, and none is behind the
    parser. A WARN while the first pass over the grid drains; an ERROR for never-read once it has,
    as EDINET's (2026-12-04)."""
    with postgres.connect() as conn:
        found = fm.unread(conn, UNREAD_AFTER_DAYS)
    return dg.AssetCheckResult(
        passed=found.never_read == 0 and found.behind_the_parser == 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={
            "never_read": found.never_read,
            "securities": found.securities,
            "behind_the_parser": found.behind_the_parser,
        },
    )
