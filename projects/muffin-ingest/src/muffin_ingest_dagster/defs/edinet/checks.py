"""Asset checks of Japan's segment lane."""

import dagster as dg
from muffin_ingest.facets import edinet as fe

from muffin_ingest_dagster.lib.resources import Postgres

EDINET_SEGMENT = dg.AssetKey("edinet_segment")

#: How long an annual report may sit in `security_filing` never read before the check counts it.
#: The due sensor asks every half hour and drains a history within a day, so a week is a sensor
#: stopped or a report that fails every read.
UNREAD_AFTER_DAYS = 7


@dg.asset_check(asset=EDINET_SEGMENT, blocking=False)
def every_edinet_report_was_read(postgres: Postgres) -> dg.AssetCheckResult:
    """No annual report has been held a week and never read, and none is behind the parser.

    A REPORT NEVER READ IS AN ERROR, which the Grafana check alert sees. It was a WARN while the
    first ten-year history drained, read by 2026-11-29. The due sensor now drains a history in
    bounded waves (`automation.plan_wave`), a Monday's within a day, so a week means a stopped
    sensor or a report that fails every read.

    BEHIND THE PARSER IS A WARN, as SEC's is: a version bump re-queues every held report, and the
    re-read drains in about two days.

    RUN DAILY BY ITS OWN JOB (`edinet_read_check`), because as a check on `edinet_segment` it
    otherwise evaluates only when the sensor's runs materialise that asset.
    """
    with postgres.connect() as conn:
        found = fe.unread(conn, UNREAD_AFTER_DAYS)
    return dg.AssetCheckResult(
        passed=found.never_read == 0 and found.behind_the_parser == 0,
        severity=(dg.AssetCheckSeverity.ERROR if found.never_read else dg.AssetCheckSeverity.WARN),
        metadata={
            "never_read": found.never_read,
            "securities": found.securities,
            "behind_the_parser": found.behind_the_parser,
        },
    )
