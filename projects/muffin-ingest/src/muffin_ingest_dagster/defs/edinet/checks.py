"""Asset checks of Japan's segment lane."""

import zlib
from collections import Counter
from datetime import UTC, datetime

import dagster as dg
from dagster._core.storage.asset_check_execution_record import AssetCheckExecutionRecordStatus
from dagster._core.storage.tags import ASSET_PARTITION_RANGE_START_TAG, PARTITION_NAME_TAG
from muffin_ingest.facets import edinet as fe
from muffin_ingest.facets import segments

from muffin_ingest_dagster.defs.edinet.raw import FILINGS
from muffin_ingest_dagster.lib.io_managers import RawStore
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


#: A seventh of Japan's filers a day, so each filer's newest report is checked every week. A seventh
#: (364 filers) took 32 s read-only against production on 2026-12-06.
ROTATION_DAYS = 7

#: The share of compared reports the tags may dispute before the check fails. Measured 2026-12-06
#: over all 2,633 filers' newest reports: 1,660 tag a business split; we serve it for 1,578, serve
#: none for 70 (26 of them only the prior years: Daiwa House FY2026) and serve another for 12.
#: That is 4.9% disputed. A seventh compares about 240 reports, whose rate moves by about 1.5
#: points day to day, so 10% is a regression.
DISPUTED_TRIPWIRE = 0.10

#: How many disputed reports the metadata names.
NAMED = 25


def in_rotation(code: str, day: int) -> bool:
    """Whether a filer's newest report is checked on `day` (a proleptic ordinal)."""
    return zlib.crc32(code.encode()) % ROTATION_DAYS == day % ROTATION_DAYS


def todays_verdict(context: dg.AssetCheckExecutionContext, day: int) -> dg.AssetCheckResult | None:
    """The tagged-split check's verdict of `day`, for a run of filers; None for the daily job, and
    on a day nothing has judged yet. Its metadata names the run that judged (`judged_in`)."""
    if not {ASSET_PARTITION_RANGE_START_TAG, PARTITION_NAME_TAG} & set(context.run.tags):
        return None
    key = dg.AssetCheckKey(EDINET_SEGMENT, "tagged_business_splits_agree")
    # A run's own checks are recorded as planned before they start, so only finished ones are asked.
    done = context.instance.event_log_storage.get_asset_check_execution_history(
        key,
        limit=1,
        status={AssetCheckExecutionRecordStatus.SUCCEEDED, AssetCheckExecutionRecordStatus.FAILED},
    )
    event = done[0].event.dagster_event if done and done[0].event else None
    if event is None:
        return None
    verdict = event.asset_check_evaluation_data
    judged = verdict.metadata.get("day")
    if judged is None or judged.value != day:
        return None
    return dg.AssetCheckResult(
        passed=verdict.passed,
        severity=verdict.severity,
        metadata={"judged_in": done[0].run_id, **verdict.metadata},
    )


@dg.asset_check(asset=EDINET_SEGMENT, blocking=False)
def tagged_business_splits_agree(
    context: dg.AssetCheckExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.AssetCheckResult:
    """The business split we serve from a filer's newest report is the one the report TAGS.

    MOST FILERS TAG THEIR BUSINESS SPLIT on `OperatingSegmentsAxis`, while the reader reads the
    note's HTML table (the tags carry no products or regions). The two agree to the million yen
    where both are right, so a report whose tags the served split does not match is a reader
    defect: Nissan's business lines read as regions (2026-12-04), Daiwa House's FY2026 table
    placing nothing. It reads raw only and asks no provider.

    A KNOWN BACKLOG GETS A TRIPWIRE, NOT ZERO TOLERANCE: 4.9% of reports are disputed today, so
    the check fails above `DISPUTED_TRIPWIRE` and names the disputed reports either way. A check
    that compared nothing fails too: it verified nothing, and must never read as passing.

    JUDGED ONCE A DAY, by the read check's own job (`edinet_read_check`) or by the day's first run
    of filers. Dagster adds an asset's checks to every run that materialises it, so a backfill of
    400 runs read the same seventh of the grid's archives 400 times: 47 s each beside 11 s of
    reading reports (2026-12-25), all on the one `sql` slot. A run of filers takes the day's verdict
    where there is one (`todays_verdict`); the daily job always judges.
    """
    day = datetime.now(UTC).date().toordinal()
    if (verdict := todays_verdict(context, day)) is not None:
        return verdict
    with postgres.connect() as conn:
        codes = [c for c in fe.all_filers(conn) if in_rotation(c, day)]
        newest = fe.newest_reports(conn, codes)
        axis = fe.vocabulary(conn).axes["business"]
    verdicts: Counter[str] = Counter()
    disputed: list[str] = []
    for code, accession in sorted(newest.items()):
        documents = raw_store.stored_rows_where(FILINGS, code, {"accession": accession})
        held = fe.held_archive(documents, accession)
        archive = None if held is None else fe.archive_body(documents, held)
        if archive is None:
            verdicts["not_held"] += 1
            continue
        try:
            instance = fe.instance_of(archive)
        except fe.TooLarge:
            verdicts["too_large"] += 1
            continue
        if instance is None:
            verdicts["no_instance"] += 1
            continue
        end, tagged = fe.tagged_business_split(segments.text_of(instance))
        if end is None:
            verdicts["untagged"] += 1
            continue
        with postgres.connect() as conn:
            served = fe.served_business_split(conn, accession, axis, end)
        agreement = fe.compare_business_split(
            tagged, served.revenue, total_income=served.total_income, residual=served.residual
        )
        verdicts[agreement.verdict] += 1
        if agreement.verdict in ("missing", "disagree"):
            disputed.append(f"{code} {accession} {end}: {agreement.verdict}")
    compared = verdicts["agree"] + verdicts["missing"] + verdicts["disagree"]
    rate = len(disputed) / compared if compared else None
    context.log.info("tagged splits: %s; disputed %s", dict(verdicts), disputed[:NAMED])
    return dg.AssetCheckResult(
        passed=rate is not None and rate <= DISPUTED_TRIPWIRE,
        severity=dg.AssetCheckSeverity.ERROR if compared else dg.AssetCheckSeverity.WARN,
        metadata={
            "day": day,
            "filers": len(codes),
            "reports": len(newest),
            "compared": compared,
            "disputed": len(disputed),
            "disputed_rate": round(rate, 4) if rate is not None else -1.0,
            "tripwire": DISPUTED_TRIPWIRE,
            **{v: verdicts[v] for v in ("agree", "missing", "disagree", "other", "untagged")},
            **{v: verdicts[v] for v in ("not_held", "too_large", "no_instance")},
            "named": dg.MetadataValue.text("\n".join(disputed[:NAMED]) or "(none)"),
        },
    )
