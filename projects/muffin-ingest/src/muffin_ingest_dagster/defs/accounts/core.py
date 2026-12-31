"""Stage 2 of the accounts family: the stored yearly reports read into `security_statement`.

No provider call: a new name or a reader change re-reads files already on disk.
"""

import time
import zipfile
from collections import Counter
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import dart, edinet, filed_accounts, fx, nse, segments
from muffin_ingest.facets.filed_accounts import Figure, Report
from muffin_ingest.writers import retract_unproduced, upsert

from muffin_ingest_dagster.defs.edinet.partitions import EDINET_FILERS_PER_RUN, edinet_filers
from muffin_ingest_dagster.defs.edinet.raw import FILINGS as EDINET_FILINGS
from muffin_ingest_dagster.defs.segments.partitions import (
    DART_FILERS_PER_RUN,
    NSE_FILERS_PER_RUN,
    dart_filers,
    nse_filers,
)
from muffin_ingest_dagster.defs.segments.raw import DART_FILINGS, FRESH_FLOOR, NSE_FILINGS
from muffin_ingest_dagster.lib.fiscal_tables import observe_calendars
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.resources import Postgres
from muffin_ingest_dagster.lib.runtime import stop_at

TABLE = "market.security_statement"
STATEMENT_KEY = ["security_id", "source_code", "statement", "period_ending", "period_type"]

#: What a filer of a run came to. They sum to `requested`.
#:   `read`         its reports were read and its statements written;
#:   `not_due`      nothing came since the last reading, by this version of the reader;
#:   `no_report`    no yearly report of it is held, or none states a year;
#:   `not_a_filer`  no security carries the key any more;
#:   `unreached`    the run's time ran out first (`runtime.stop_at`): left due;
#:   `failed`       the read or the write raised: rolled back and left due.
OUTCOMES = ("read", "not_due", "no_report", "not_a_filer", "unreached", "failed")

_LIGHT = ("document", "accession", "outcome", "fetched_at")


@dataclass(frozen=True)
class Regulator:
    """How one regulator's stored reports are opened. The rules are the same for all three."""

    source: str
    country: str
    raw: dg.AssetKey
    #: The kind of stored document a report is.
    document: str
    #: The report's instance in the stored body, or None where it holds none that can be read.
    instance: Callable[[bytes], bytes | None]
    figures: Callable[[str, Collection[str]], list[Figure]]
    group_years: Callable[[RawStore, str], Collection[int]] = lambda raw_store, key: ()


def _edinet_instance(body: bytes) -> bytes | None:
    try:
        return edinet.instance_of(body)
    except (edinet.TooLarge, zipfile.BadZipFile):
        return None


def _dart_instance(body: bytes) -> bytes | None:
    try:
        return dart.instance_of(body)
    except (dart.TooLarge, zipfile.BadZipFile):
        return None


def _nse_group_years(raw_store: RawStore, key: str) -> Collection[int]:
    """The years India's lists name a group result for, with or without a file."""
    listed, integrated = (
        nse.newest_list(raw_store.stored_rows_where(NSE_FILINGS, key, {"document": d}), d)
        for d in ("filings", nse.INTEGRATED)
    )
    bodies = [bytes(held["body"]) if held is not None else None for held in (listed, integrated)]
    return {int(end[:4]) for end in nse.consolidated_years(*bodies)}


EDINET = Regulator(
    "edinet", "Japan", EDINET_FILINGS, "archive", _edinet_instance, filed_accounts.figures_of_edinet
)
DART = Regulator(
    "dart", "Korea", DART_FILINGS, "instance", _dart_instance, filed_accounts.figures_of_dart
)
NSE = Regulator(
    "nse",
    "India",
    NSE_FILINGS,
    "instance",
    lambda body: body,
    filed_accounts.figures_of_nse,
    _nse_group_years,
)


def _reports(
    regulator: Regulator,
    raw_store: RawStore,
    key: str,
    filed: Mapping[str, date],
    names: Collection[str],
    stats: Counter[str],
) -> list[Report]:
    """The figures of every report of `filed`, one document in memory at a time."""
    out: list[Report] = []
    for accession, day in sorted(filed.items()):
        held = raw_store.stored_rows_where(
            regulator.raw, key, {"accession": accession, "document": regulator.document}
        )
        answered = [r for r in held if r.get("outcome") == "answered" and r.get("body")]
        if not answered:
            continue
        body = bytes(max(answered, key=lambda r: str(r["fetched_at"]))["body"])
        instance = regulator.instance(body)
        if instance is None:
            stats["reports_without_figures"] += 1
            continue
        out.append(Report(accession, day, regulator.figures(segments.text_of(instance), names)))
    return out


def read_accounts(
    context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore, regulator: Regulator
) -> dg.MaterializeResult[None]:
    """Per filer, every report it has, in one transaction.

    THE WHOLE FILER IS READ AGAIN, since a new report restates old years. A year its reports no
    longer give is retracted. A filer none of whose reports is held, listed or readable says nothing
    about the statements written before.
    """
    keys = list(context.partition_keys)
    stop = stop_at(context)
    source = regulator.source
    stats: Counter[str] = Counter({o: 0 for o in OUTCOMES})
    lines: Counter[str] = Counter()
    errors: list[str] = []
    with postgres.connect() as conn:
        filers = filed_accounts.filers(conn, source, keys)
        ways = filed_accounts.ways(conn, source)
        statements = filed_accounts.statements(conn, source)
        version = filed_accounts.version(conn, source)
        known = fx.known_currencies(conn)
    names = {name for way in ways for name in way.names}

    for key in keys:
        filer = filers.get(key)
        if filer is None:
            stats["not_a_filer"] += 1
            continue
        light = [
            r
            for r in raw_store.stored_rows_for(regulator.raw, key, _LIGHT)
            if r.get("document") == regulator.document and r.get("outcome") == "answered"
        ]
        if not light:
            stats["no_report"] += 1
            continue
        newest = max(datetime.fromisoformat(str(r["fetched_at"])) for r in light)
        if not filer.is_due(version, newest):
            stats["not_due"] += 1
            continue
        if time.time() >= stop:
            stats["unreached"] += 1
            continue
        read_at = datetime.now(UTC)
        sids = list(filer.security_ids)
        with postgres.connect() as conn:
            try:
                catalogued = filed_accounts.filed_on(conn, source, sids)
                held = {str(r["accession"]) for r in light}
                listed = {a: day for a, day in catalogued.items() if a in held}
                stats["reports_not_listed"] += len(held) - len(listed)
                if not listed:
                    # Not marked: the catalogue names a report after it is fetched.
                    stats["no_report"] += 1
                    continue
                reports = _reports(regulator, raw_store, key, listed, names, stats)
                read = filed_accounts.accounts(
                    reports,
                    ways,
                    statements,
                    source=source,
                    security_ids=sids,
                    known_currencies=known,
                    as_of=read_at.isoformat(),
                    yahoo=filed_accounts.yahoo_stated(conn, source, sids),
                    splits=filed_accounts.split_days(conn, sids),
                    group_years=regulator.group_years(raw_store, key),
                )
                with conn.cursor() as cur:
                    if reports:
                        written = upsert(
                            cur,
                            TABLE,
                            read.rows,
                            conflict=STATEMENT_KEY,
                            update=["currency", "data", "as_of", "share_basis"],
                            compare=["currency", "data", "share_basis"],
                        )
                        stats["rows"] += len(read.rows)
                        stats["changed"] += written.changed or 0
                        for sid in sids:
                            stats["retracted"] += retract_unproduced(
                                cur,
                                TABLE,
                                [r for r in read.rows if r["security_id"] == sid],
                                scope={"security_id": sid, "source_code": source},
                                key=["statement", "period_ending", "period_type"],
                                types={
                                    "statement": "text",
                                    "period_ending": "date",
                                    "period_type": "text",
                                },
                            ).retracted
                        calendars = observe_calendars(cur, sids, as_of=read_at.isoformat())
                        stats["calendars_replaced"] += calendars["calendar_replaced"]
                        stats["labelled"] += calendars["labelled"]
                    cur.execute(filed_accounts.MARK_READ, (version, read_at, source, key))
                conn.commit()
            except Exception as exc:  # one filer's report must not stop the others
                conn.rollback()
                stats["failed"] += 1
                errors.append(f"{key}: {type(exc).__name__}: {str(exc)[:200]}")
                continue
        stats["read" if read.rows else "no_report"] += 1
        for name, n in read.stats.items():
            (lines if ":" in name else stats)[name] += n

    for error in errors:
        context.log.error(error)
    if errors and not stats["read"]:
        raise dg.Failure(f"every filer read failed, the first: {errors[0]}")
    same = {n.split(":")[1]: v for n, v in lines.items() if n.startswith("yahoo_same:")}
    other = {n.split(":")[1]: v for n, v in lines.items() if n.startswith("yahoo_other:")}
    return dg.MaterializeResult(
        metadata={
            "requested": len(keys),
            **dict(sorted(stats.items())),
            "errors": "; ".join(errors[:5]) or "none",
            "agrees_with_yahoo": {
                line: f"{same.get(line, 0)} of {same.get(line, 0) + other.get(line, 0)}"
                for line in sorted({*same, *other})
            },
        }
    )


def _asset(
    regulator: Regulator, segments_read: str, grid: dg.PartitionsDefinition[str], per_run: int
) -> dg.AssetsDefinition:
    """One country's asset. It follows the segments', which files the reports in the catalogue."""

    @dg.asset(
        name=f"{regulator.source}_statement",
        partitions_def=grid,
        deps=[regulator.raw, dg.AssetKey(segments_read)],
        backfill_policy=dg.BackfillPolicy.multi_run(per_run),
        pool="sql",
        group_name="accounts",
        kinds={"postgres"},
        freshness_policy=FRESH_FLOOR,
        metadata={"table": TABLE},
        description=(
            f"Each company's yearly accounts from its own reports in {regulator.country} "
            f"(`{regulator.source}`), as far back as they reach, and its fiscal calendar."
        ),
    )
    def _statement(
        context: AssetExecutionContext, postgres: Postgres, raw_store: RawStore
    ) -> dg.MaterializeResult[None]:
        return read_accounts(context, postgres, raw_store, regulator)

    return _statement


edinet_statement = _asset(EDINET, "edinet_segment", edinet_filers, EDINET_FILERS_PER_RUN)
dart_statement = _asset(DART, "dart_segment", dart_filers, DART_FILERS_PER_RUN)
nse_statement = _asset(NSE, "nse_segment", nse_filers, NSE_FILERS_PER_RUN)
