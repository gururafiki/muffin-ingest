"""Stage 2 of the discovery family: raw parsed and normalised into core rows."""

from datetime import datetime, timedelta
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import nport, openfigi
from muffin_ingest.writers import upsert

from muffin_ingest_dagster.defs.discovery.partitions import (
    NPORT_PER_RUN,
    VENUE_STALE_AFTER,
    exchange_sweeps,
    nport_filings,
)
from muffin_ingest_dagster.defs.discovery.queries import directory_queries, query_for
from muffin_ingest_dagster.lib import partitioned
from muffin_ingest_dagster.lib.resources import Postgres

SOURCE = "sec-nport"


# --- database reads (the facet's answers, the asset's queries) ----------------------------------


def _known_identifiers(conn: Any) -> dict[str, str]:
    """`kind:value` → security_id, AS TEXT.

    PSYCOPG RETURNS A `uuid` COLUMN AS `uuid.UUID`, and every id this lane mints is a `str`, so an
    uncast read mixes the two types in one mapping. The mix only surfaces where an id is SERIALISED:
    the lane's third production run (2026-09-26) died in `set_debt_terms` with `Object of type UUID
    is not JSON serializable` — AGG's bonds were all known, so every debt-term row carried a read
    id, while every test fed strings. Cast at the read, so one type flows through the lane.

    A FORMER IDENTIFIER STILL NAMES THE COMPANY. A fund's quarter-old filing carries the ISIN the
    company had then; `market.merge_security` keeps it as `former_isin`, and it is read here as the
    kind it was, or that filing would make a second record of the company again.
    """
    with conn.cursor() as cur:
        cur.execute(
            "select kind_code, value, security_id::text from market.security_identifier "
            "where kind_code in ('isin', 'cusip', 'figi', 'other', "
            "'former_isin', 'former_cusip', 'former_figi')"
        )
        return {
            f"{kind.removeprefix('former_')}:{value}": security_id
            for kind, value, security_id in cur.fetchall()
        }


def _known_issuers(conn: Any) -> dict[str, str]:
    """lei → issuer_id for every issuer already held — most minted by the edge with random ids."""
    with conn.cursor() as cur:
        cur.execute("select lei, issuer_id::text from market.issuer where lei is not null")
        return {lei: issuer_id for lei, issuer_id in cur.fetchall()}


def _known_countries(conn: Any) -> set[str]:
    with conn.cursor() as cur:
        cur.execute("select iso2 from market.countries")
        return {row[0] for row in cur.fetchall()}


def _tracked_funds(conn: Any) -> list[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            "select symbol, name, cik, series_id from market.tracked_fund "
            "where enabled and retired_at is null order by symbol"
        )
        return [
            {"symbol": r[0], "name": r[1], "cik": r[2], "series_id": r[3]} for r in cur.fetchall()
        ]


def _fund_securities(conn: Any) -> dict[str, str]:
    """tracked_fund.symbol → the fund's security_id, via its ticker identifier."""
    with conn.cursor() as cur:
        cur.execute(
            "select i.value, i.security_id::text from market.security_identifier i "
            "join market.tracked_fund t on t.symbol = i.value "
            "where i.kind_code = 'ticker'"
        )
        return dict(cur.fetchall())


def _fund_security_by_series(conn: Any) -> dict[str, str]:
    """series_id → the fund's security_id, so a filing's own `<seriesId>` picks its fund."""
    with conn.cursor() as cur:
        cur.execute(
            "select t.series_id, i.security_id::text from market.tracked_fund t "
            "join market.security_identifier i on i.value = t.symbol "
            "where i.kind_code = 'ticker' and t.series_id is not null"
        )
        return {row[0]: row[1] for row in cur.fetchall()}


def _exchanges(conn: Any) -> dict[str, tuple[str | None, str | None]]:
    """exch_code → (suffix, country_iso2). The suffix names the price provider's address; the bare
    case (US) is `''`."""
    with conn.cursor() as cur:
        cur.execute("select exch_code, suffix, country_iso2 from market.exchange where enabled")
        return {row[0]: (row[1], row[2]) for row in cur.fetchall()}


def _labelled_suffixes(conn: Any) -> dict[tuple[str, str], str]:
    """(exch_code, LABEL) → the suffix a line carrying that OpenFIGI label takes
    (`market.exchange_label`): `('TT', 'TAIPEI STOCK EXCHANGE')` → `.TWO`."""
    with conn.cursor() as cur:
        cur.execute("select exch_code, label, suffix from market.exchange_label")
        return {(row[0], str(row[1]).upper()): row[2] for row in cur.fetchall()}


@dg.asset(
    partitions_def=nport_filings,
    backfill_policy=dg.BackfillPolicy.multi_run(NPORT_PER_RUN),
    pool="sql",
    group_name="universe",
    kinds={"postgres"},
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(days=45)),
    # EAGER, ON THE SAME SENSOR AS THE FILING AND THE HOLDINGS, so a new filing's three steps are
    # requested in one tick (`will_be_requested()` sees only its own sensor's requests) and run
    # together, rather than trailing the fetch one landed partition at a time.
    automation_condition=dg.AutomationCondition.eager(),
    description="The securities a filing names, resolved onto the identity tables.",
)
def discovered_security(
    context: AssetExecutionContext, postgres: Postgres, raw_nport_filing: Any
) -> "dg.MaterializeResult[None]":
    """Every holding's ISIN/CUSIP → security, identifier, issuer — THE PLACEHOLDER GUARD APPLIED.

    Reads what `market.security_identifier` already knows so a re-run of a filing is a no-op, and
    writes the NEW securities, identifiers and issuers in one transaction (the registries exception:
    three tables that must land together). A holding whose only identifier is `000000000` is
    SKIPPED by `facets/nport.is_usable_identifier` rather than invented — accepting it is how four
    companies collapse into one.
    """
    raw = partitioned.loaded_rows(raw_nport_filing)
    with postgres.connect() as conn:
        known = _known_identifiers(conn)
        known_issuers = _known_issuers(conn)
        countries = _known_countries(conn)
        fund_sids = _fund_securities(conn)
        tracked = _tracked_funds(conn)

        security_rows: list[dict[str, Any]] = []
        identifier_rows: list[dict[str, Any]] = []
        issuer_rows: list[dict[str, Any]] = []
        fills: dict[str, str] = {}
        fills_conflicting = 0
        debt_rows: dict[str, dict[str, Any]] = {}
        lookups: dict[str, dict[str, dict[str, Any]]] = {}
        for row in raw:
            body = bytes(row["body"])
            holdings = nport.parse_holdings(body)
            secs, idents, issus, ids = nport.plan_holdings(
                holdings,
                known_identifiers=known,
                known_issuers=known_issuers,
                countries=countries,
                source=SOURCE,
            )
            # ONE RUN COVERS SEVERAL FILINGS, AND WHAT ONE MINTS THE NEXT MUST KNOW. `plan_holdings`
            # resolves against `known` and keeps its own copy, so without this a new bond held by
            # two funds in one run became two securities — and the second lost its identifiers to
            # the DO NOTHING below, leaving a security nothing could ever resolve to.
            known.update({f"{i['kind_code']}:{i['value']}": i["security_id"] for i in idents})
            security_rows += secs
            identifier_rows += idents
            issuer_rows += issus
            filled = nport.issuer_fills(holdings, ids, issus)
            fills_conflicting += filled.conflicting
            for f in filled.rows:
                # Two filings of one run naming two issuers for one security: neither is taken.
                if fills.setdefault(f["security_id"], f["issuer_id"]) != f["issuer_id"]:
                    fills[f["security_id"]] = ""
                    fills_conflicting += 1
            # THE NEWEST FILING'S TERMS PER SECURITY, so one call never carries a security twice:
            # the RPC's UPDATE … FROM would pick between two rows arbitrarily.
            for d in nport.debt_term_rows(
                holdings, ids, report_date=nport.filing_date_of(body).isoformat()
            ):
                prev = debt_rows.get(d["security_id"])
                if prev is None or d["as_of"] > prev["as_of"]:
                    debt_rows[d["security_id"]] = d
            for table, rows in nport.lookup_rows(holdings).items():
                for r in rows:
                    lookups.setdefault(table, {})[r["code"]] = r

        # THE FUNDS THEMSELVES ARE SECURITIES TOO, and a filing's `fund_id` is the fund's
        # security_id: resolve each tracked fund to its ticker-identified security, creating it when
        # this is the first filing ever ingested. `is_tradeable=True` because an ETF really is.
        fund_secs, fund_idents = _ensure_fund_securities(tracked, fund_sids)

        with conn.cursor() as cur:
            # THE LOOKUP CODES FIRST: the rows below reference them, and one unseen code would fail
            # the whole statement. DO NOTHING, so a name corrected by hand survives.
            for table, by_code in lookups.items():
                upsert(cur, f"market.{table}", list(by_code.values()), conflict=["code"])
            upsert(
                cur,
                "market.issuer",
                issuer_rows,
                conflict=["issuer_id"],
                update=["name", "lei", "country_iso2"],
            )
            upsert(cur, "market.security", security_rows + fund_secs, conflict=["security_id"])
            if identifier_rows + fund_idents:
                upsert(
                    cur,
                    "market.security_identifier",
                    identifier_rows + fund_idents,
                    conflict=["kind_code", "value"],
                    update=None,  # DO NOTHING: the first source of an identifier owns it
                )
            debt_terms_updated = _set_debt_terms(cur, list(debt_rows.values()))
            issuer_filled, issuer_disagrees = _fill_issuers(
                cur, {sid: iid for sid, iid in fills.items() if iid}
            )
        conn.commit()

    return dg.MaterializeResult(
        metadata={
            "filings": len(raw),
            "securities": len(security_rows),
            "funds": len(fund_secs),
            "identifiers": len(identifier_rows),
            "issuers": len(issuer_rows),
            "lookup_codes": sum(len(v) for v in lookups.values()),
            # OFFERED AND UPDATED ARE DIFFERENT FACTS, and both are reported: the RPC refuses a
            # filing older than the terms already held, so `updated < offered` is ordinary when
            # funds arrive out of order, while `offered = 0` on a bond fund is a parse failure.
            "debt_terms_offered": len(debt_rows),
            "debt_terms_updated": debt_terms_updated,
            # A SECURITY ALREADY HELD gains the issuer its holding names, where it had none. One
            # whose stored issuer differs is counted and left: the first answer stands.
            "issuer_filled": issuer_filled,
            "issuer_disagrees": issuer_disagrees,
            "issuer_conflicting": fills_conflicting,
        }
    )


#: Sets `issuer_id` where it is empty, and counts the securities whose stored issuer differs.
FILL_ISSUERS = """
with offered as materialized (
  select * from unnest(%s::uuid[], %s::uuid[]) as v (security_id, issuer_id)
), filled as (
  update market.security s
     set issuer_id = o.issuer_id
    from offered o
   where s.security_id = o.security_id and s.issuer_id is null
  returning 1
)
select (select count(*) from filled),
       (select count(*) from offered o join market.security s on s.security_id = o.security_id
         where s.issuer_id is not null and s.issuer_id <> o.issuer_id)
"""


def _fill_issuers(cur: Any, fills: dict[str, str]) -> tuple[int, int]:
    """Give each held security without an issuer the one its holdings name (`nport.issuer_fills`).

    THE ISSUERS ARE UPSERTED FIRST, in the same transaction, so every `issuer_id` offered exists. A
    security whose `issuer_id` is already set keeps it, even where a holding names another.
    """
    if not fills:
        return 0, 0
    ids = sorted(fills)
    cur.execute(FILL_ISSUERS, (ids, [fills[i] for i in ids]))
    row = cur.fetchone()
    return (int(row[0]), int(row[1])) if row else (0, 0)


#: Rows per `set_debt_terms` call. AGG alone holds ~13,000 bonds, and one jsonb argument per call
#: keeps each statement small enough to stay far inside `ingest_rw`'s 120 s timeout.
DEBT_TERMS_PER_CALL = 1000


def _set_debt_terms(cur: Any, rows: list[dict[str, Any]]) -> int:
    """Maturity, coupon and default status for the bonds a filing reports — through
    `market.set_debt_terms`, the RPC the edge function called for every filing it ingested.

    DAGSTER NEVER WROTE THESE. `nport.parse_holdings` has always parsed them, and the rows were
    thrown away, so retiring the edge's `fund-holdings` would have stopped bond terms silently. The
    RPC stays the one writer, so its rule — an older filing never overwrites a newer one — is
    enforced in one place for both.
    """
    import json

    updated = 0
    for i in range(0, len(rows), DEBT_TERMS_PER_CALL):
        cur.execute(
            "select market.set_debt_terms(%s::jsonb)",
            (json.dumps(rows[i : i + DEBT_TERMS_PER_CALL]),),
        )
        answer = cur.fetchone()
        updated += int(answer[0]) if answer and answer[0] is not None else 0
    return updated


def _ensure_fund_securities(
    tracked: list[dict[str, Any]], existing: dict[str, str]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    securities: list[dict[str, Any]] = []
    identifiers: list[dict[str, Any]] = []
    for fund in tracked:
        symbol = fund["symbol"]
        if symbol in existing:
            continue
        security_id = nport.new_security_id()
        securities.append(
            {
                "security_id": security_id,
                "name": fund.get("name") or symbol,
                "security_type_code": "etf",
                "is_tradeable": True,
            }
        )
        identifiers.append(
            {
                "kind_code": "ticker",
                "value": symbol,
                "security_id": security_id,
                "source_code": SOURCE,
            }
        )
    return securities, identifiers


@dg.asset(
    partitions_def=nport_filings,
    backfill_policy=dg.BackfillPolicy.multi_run(NPORT_PER_RUN),
    pool="sql",
    io_manager_key="postgres_io",
    group_name="universe",
    kinds={"postgres"},
    metadata={"table": "market.fund_holding", "conflict": ["fund_id", "security_id", "as_of"]},
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=timedelta(days=45)),
    automation_condition=dg.AutomationCondition.eager(),
    deps=[discovered_security],
    description="The holdings snapshot of each filing, keyed (fund, security, as_of).",
)
def fund_holding(
    context: AssetExecutionContext,
    postgres: Postgres,
    raw_nport_filing: Any,
) -> list[dict[str, Any]]:
    """Each file's holdings as `market.fund_holding` rows.

    RESOLVED AFTER `discovered_security` (a declared DEP, not a loaded input — that asset writes
    through the connection, so there is no stored artifact to read): the security_ids a filing
    maps to are the database's saying after resolution, not this asset's. Combining two lots into
    one row (the fund-holding PK cannot store the same position twice) happens in the facet.
    """
    parts = partitioned.rows_per_partition(context, raw_nport_filing)
    with postgres.connect() as conn:
        known = _known_identifiers(conn)
        known_issuers = _known_issuers(conn)
        countries = _known_countries(conn)
        fund_by_series = _fund_security_by_series(conn)

    rows: list[dict[str, Any]] = []
    for key, doc_rows in parts.items():
        body = bytes(doc_rows[0]["body"])
        holdings = nport.parse_holdings(body)
        series = nport.series_id(body)
        fund_id = fund_by_series.get(series) if series else None
        if fund_id is None:
            context.log.warning(
                "no tracked fund for series %s (%s) — holdings skipped", series, key
            )
            continue
        _, _, _, ids = nport.plan_holdings(
            holdings,
            known_identifiers=known,
            known_issuers=known_issuers,
            countries=countries,
            source=SOURCE,
        )
        rows += nport.fund_holding_rows(
            holdings,
            ids,
            fund_id=fund_id,
            report_date=nport.filing_date_of(body).isoformat(),
            source=SOURCE,
        )
    context.add_output_metadata({"filings": len(parts), "rows": len(rows)})
    return rows


@dg.asset(
    partitions_def=exchange_sweeps,
    backfill_policy=dg.BackfillPolicy.multi_run(4),
    pool="sql",
    io_manager_key="postgres_io",
    group_name="universe",
    kinds={"postgres"},
    metadata={"table": "market.venue_listing", "conflict": ["figi"]},
    freshness_policy=dg.FreshnessPolicy.time_window(fail_window=VENUE_STALE_AFTER),
    # The raw walk is automated (monthly, on a new query, on a resume), so its rows must follow it
    # here without an operator naming both assets in one backfill, as they once had to be.
    automation_condition=dg.AutomationCondition.eager(),
    description="The OpenFIGI directory, one row per line, filed under the venue it belongs to.",
)
def venue_listing(
    context: AssetExecutionContext,
    postgres: Postgres,
    raw_exchange_sweep: Any,
) -> list[dict[str, Any]]:
    """Each query's pages as directory rows, filed under the venue `market.directory_query` names.

    A line keeps the venue its query is filed under, not the code it was asked of: `US.arca` asks
    NYSE Arca (`UP`) and its lines become the `US` lines they name (`openfigi.as_composite`), since
    the model has one US venue and every rule picking "the" US line reads it. A line that names no
    composite is counted, never filed under its own FIGI. Where the capped `US.common` walk and
    `US.arca` both hold a line, both write the same composite FIGI with the same facts, so the
    upsert lands one row. `provider_symbol` joins the venue's suffix so the directory is
    price-addressable (US has no suffix → the bare ticker).

    EACH LINE CARRIES THE FETCH TIME OF THE PAGE THAT RETURNED IT, as `last_seen_at`: the evidence
    the absence mark judges (`venue_listing_absence`). The database keeps the newest sighting and
    lets only a newer one clear a mark, so re-filing an older walk can neither move a sighting back
    nor un-mark a line a newer walk did not return (muffin-deployment migration 20261004120000).

    AND A LINE TWO PAGES RETURN KEEPS THE NEWER SIGHTING. `US.common` and `US.arca` both name a US
    line, and a run filing both would otherwise hand the writer two rows for one FIGI, of which it
    keeps the last — the OLDER sighting whenever the alias was walked first. The capped walk would
    then appear not to have seen a line it returned, and the mark would mark it.

    ONLY THE LINE'S OWN VENUE PAGE STAMPS `venue_seen_at`; an alias page stamps `last_seen_at`
    alone. Inside a capped window the mark judges the venue's sighting, so NYSE Arca, which keeps
    lines for US companies that are gone, cannot vouch for one the US walk stopped returning, in
    whichever order the two were walked (muffin-deployment migration 20261025130000). A line both
    return carries the newer sighting overall and the venue's own: the two can come from different
    pages.
    """
    with postgres.connect() as conn:
        exchanges = _exchanges(conn)
        labelled = _labelled_suffixes(conn)
        queries = directory_queries(conn)
    parts = partitioned.rows_per_partition(context, raw_exchange_sweep)
    newest: dict[str, dict[str, Any]] = {}
    mapped = unplaced = returned_twice = by_label = 0
    for key, doc_rows in parts.items():
        query = query_for(queries, key)
        suffix, _ = exchanges.get(query.files_under, ("", None))
        for r in doc_rows:
            seen = datetime.fromisoformat(str(r["fetched_at"]))
            body = bytes(r["body"])
            listings, _, _ = openfigi.parse_filter(body, exch_code=query.files_under)
            # A SHARED CODE'S LINES ARE TOLD APART BY THEIR LABEL: TPEx files under `TT` with the
            # Taiwan Stock Exchange, and only `TT (Taipei Stock Exchange)` says which is `.TWO`. An
            # alias's lines become composite lines of another venue, so its labels do not apply.
            labels = {} if query.maps_to_composite else openfigi.line_labels(body)
            if query.maps_to_composite:
                listings, lost = openfigi.as_composite(listings)
                mapped += len(listings)
                unplaced += lost
            for listing in listings:
                label = labels.get(listing["figi"])
                line_suffix = suffix
                if label and (query.files_under, label.upper()) in labelled:
                    line_suffix = labelled[(query.files_under, label.upper())]
                    by_label += 1
                listing["provider_symbol"] = (
                    f"{listing['ticker']}{line_suffix}" if line_suffix else listing["ticker"]
                )
                listing["last_seen_at"] = seen
                listing["venue_seen_at"] = None if query.maps_to_composite else seen
                kept = newest.get(listing["figi"])
                if kept is not None:
                    returned_twice += 1
                    venue = max(
                        (t for t in (kept["venue_seen_at"], listing["venue_seen_at"]) if t),
                        default=None,
                    )
                    if kept["last_seen_at"] > seen:
                        listing = kept
                    listing["venue_seen_at"] = venue
                newest[listing["figi"]] = listing
    rows = list(newest.values())
    by_type: dict[str, int] = {}
    for listing in rows:
        kind = listing.get("security_type") or "unknown"
        by_type[kind] = by_type.get(kind, 0) + 1
    context.add_output_metadata(
        {
            "queries": len(parts),
            "rows": len(rows),
            "rows_by_type": ", ".join(f"{k} {v}" for k, v in sorted(by_type.items())) or "none",
            "mapped_to_composite": mapped,
            "unplaced_without_composite": unplaced,
            # A US line both `US.common` and `US.arca` return is the expected case, not a defect.
            "returned_by_two_pages": returned_twice,
            # Lines whose suffix came from their OpenFIGI label (`market.exchange_label`): TPEx.
            "suffix_by_label": by_label,
            # Lines only an alias page returned in this run; their venue sighting is left as it was.
            "seen_by_alias_only": sum(1 for r in rows if r["venue_seen_at"] is None),
        }
    )
    return rows
