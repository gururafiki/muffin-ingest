"""The regulator lanes' read checks, evaluated daily whatever the lanes ran.

A CHECK ON AN ASSET IS EVALUATED ONLY WHEN THE ASSET MATERIALISES, so a floor that stopped would
also stop the check that should report it. EDINET learned this first (`edinet_read_check`,
2026-12-04): its check last evaluated four days before anyone noticed its queue had stopped. These
seven lanes are checked the same way, in one daily job, with the accounts read from three of them.
"""

import dagster as dg

from muffin_ingest_dagster.defs.accounts.checks import (
    every_filer_s_accounts_were_read,
    filed_accounts_agree_with_yahoo,
)
from muffin_ingest_dagster.defs.cvm.checks import every_cvm_report_was_read
from muffin_ingest_dagster.defs.esef.checks import every_esef_filing_was_read
from muffin_ingest_dagster.defs.hkex.checks import every_hkex_report_was_read
from muffin_ingest_dagster.defs.mops.checks import every_mops_report_was_read
from muffin_ingest_dagster.defs.segments.checks import (
    every_cninfo_report_was_read,
    every_dart_filing_was_read,
    every_nse_filing_was_read,
)
from muffin_ingest_dagster.lib.runtime import SHORT_RUN

#: THE NAME IS STATE (`tests/test_definitions_snapshot.py`).
SEGMENT_READ_CHECKS_JOB = "segment_read_checks"

#: Nine queries, each a few seconds.
segment_read_checks_job = dg.define_asset_job(
    SEGMENT_READ_CHECKS_JOB,
    selection=dg.AssetSelection.checks(
        every_cninfo_report_was_read,
        every_dart_filing_was_read,
        every_nse_filing_was_read,
        every_esef_filing_was_read,
        every_hkex_report_was_read,
        every_mops_report_was_read,
        every_cvm_report_was_read,
        every_filer_s_accounts_were_read,
        filed_accounts_agree_with_yahoo,
    ),
    run_tags=SHORT_RUN,
)


@dg.schedule(
    job=segment_read_checks_job,
    cron_schedule="20 16 * * *",
    execution_timezone="UTC",
    default_status=dg.DefaultScheduleStatus.RUNNING,
    description="The regulator lanes' and the accounts' read checks, daily 16:20 UTC.",
)
def segment_read_checks_daily(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
    return dg.RunRequest(run_key=context.scheduled_execution_time.date().isoformat())
