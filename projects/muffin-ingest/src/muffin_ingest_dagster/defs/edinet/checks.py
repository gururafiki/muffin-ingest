"""Asset checks of Japan's segment lane."""

import zlib
from collections import Counter
from datetime import UTC, datetime

import dagster as dg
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
#: over all 2,633 filers' newest reports: 1,660 tag a business split; we serve it for 1,564, serve
#: none for 70 (26 of them only the prior years: Daiwa House FY2026) and serve another for 26
#: (several counting their table's 合計 as a segment). That is 5.8% disputed. A seventh compares
#: about 240 reports, whose rate moves by about 1.5 points day to day, so 10% is a regression.
DISPUTED_TRIPWIRE = 0.10

#: How many disputed reports the metadata names.
NAMED = 25


def in_rotation(code: str, day: int) -> bool:
    """Whether a filer's newest report is checked on `day` (a proleptic ordinal)."""
    return zlib.crc32(code.encode()) % ROTATION_DAYS == day % ROTATION_DAYS


@dg.asset_check(asset=EDINET_SEGMENT, blocking=False)
def tagged_business_splits_agree(
    context: dg.AssetCheckExecutionContext, postgres: Postgres, raw_store: RawStore
) -> dg.AssetCheckResult:
    """The business split we serve from a filer's newest report is the one the report TAGS.

    MOST FILERS TAG THEIR BUSINESS SPLIT on `OperatingSegmentsAxis`, while the reader reads the
    note's HTML table (the tags carry no products or regions). The two agree to the million yen
    where both are right, so a report whose tags the served split does not match is a reader
    defect: Nissan's business lines read as regions (2026-12-04), Daiwa House's FY2026 table
    placing nothing, a table's 合計 stored as a segment. It reads raw only and asks no provider.

    A KNOWN BACKLOG GETS A TRIPWIRE, NOT ZERO TOLERANCE: 5.8% of reports are disputed today, so
    the check fails above `DISPUTED_TRIPWIRE` and names the disputed reports either way. A check
    that compared nothing fails too: it verified nothing, and must never read as passing.

    RUN DAILY WITH THE READ CHECK (`edinet_read_check`), not on the sensor's runs: a seventh of the
    grid's newest archives took 32 s against production (2026-12-06), well inside that job's bound.
    """
    day = datetime.now(UTC).date().toordinal()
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
            tagged, served.revenue, total_income=served.total_income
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
