"""A successor issuer's earlier CIK: found by the predecessor's deregistration, verified by figures.

  `raw_sec_succession`  for a successor issuer, SEC's search for deregistrations around its 8-K12B,
                        the 8-K12B, and each candidate's company facts, kept whole.
  `sec_predecessor`     each candidate measured against the successor (`market.sec_predecessor`).

Both run in the filer lane's job, after `sec_filing`, over the same CIK grid: a chunk's successors
are read from the filing rows that run just wrote. A filer that is not a successor costs one query.
An adopted predecessor then joins the grid (`new_sec_filers`), the filer lane fetches its documents,
and the successor's statements are read from both (`core._parse_filer`).

Decided by the user on 2026-12-05 (umbrella `docs/deferred/2026-12-05-what-the-edge-held-that-the-
dagster-lanes-do-not.md`, *Earlier CIKs*): verified means at least 20 shared values before the
succession and at least 30% equal, and the most agreeing candidate is adopted.
"""

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import dagster as dg
from dagster import AssetExecutionContext
from muffin_ingest.facets import sec_succession
from muffin_ingest.providers import sec_edgar

from muffin_ingest_dagster.defs.sec.partitions import FILERS_PER_RUN, cik_key, sec_filers
from muffin_ingest_dagster.defs.sec.raw import COMPANYFACTS, FRESH_FILER, TRANSPORT_STOP
from muffin_ingest_dagster.lib import partitioned
from muffin_ingest_dagster.lib.io_managers import RawStore
from muffin_ingest_dagster.lib.resources import Postgres

SUCCESSION = dg.AssetKey("raw_sec_succession")
FILING = dg.AssetKey("sec_filing")

#: The SEC filer lane writes the successor's filings, from which its succession is read.
ADOPTED_ELSEWHERE = """
select predecessor_cik, successor_cik from market.sec_predecessor where adopted
"""


class SuccessionRun(dg.Config):
    """What a succession check may do."""

    #: Check again whatever raw holds and whatever is adopted.
    force: bool = False


class SuccessionFacts(dg.Config):
    """What a stage-2 re-read may do."""

    #: Measure every successor the run covers from raw already held. No provider call.
    reparse: bool = False


def check_due(
    stored: Sequence[Mapping[str, Any]], *, adopted: bool, now: datetime, force: bool
) -> str | None:
    """Why a successor's check is due, or None. Once a predecessor is adopted it is not asked
    again: a succession is a past event. Otherwise every `RECHECK_DAYS`, because the successor
    states more comparatives with each filing."""
    if force:
        return "forced"
    if adopted:
        return None
    fetched = [datetime.fromisoformat(str(r["fetched_at"])) for r in stored if r.get("fetched_at")]
    if not fetched:
        return "never"
    if now - max(fetched) >= timedelta(days=sec_succession.RECHECK_DAYS):
        return "recheck"
    return None


class _Stop(Exception):
    """SEC refused us, or transport failed before anything answered."""


class _Asker:
    def __init__(self, stats: Counter[str]) -> None:
        self.stats = stats
        self.transport_in_a_row = 0
        self.answered = False

    def get(self, url: str, provider: sec_edgar.Provider) -> sec_edgar.SecAnswer | None:
        self.stats["calls"] += 1
        try:
            answer = sec_edgar.fetch(url, provider=provider)
        except sec_edgar.SecRefused as exc:
            self.stats["throttled"] += 1
            raise _Stop(f"SEC refused us: {exc}") from exc
        except sec_edgar.SecTransport as exc:
            self.transport_in_a_row += 1
            if self.transport_in_a_row >= TRANSPORT_STOP and not self.answered:
                raise _Stop(f"{TRANSPORT_STOP} transport failures and nothing answered") from exc
            return None
        self.transport_in_a_row = 0
        self.answered = self.answered or answer.status == 200
        self.stats["bytes"] += len(answer.document.body)
        return answer


def _check(
    asker: _Asker, succession: sec_succession.Succession, *, tickers: Sequence[str], run_id: str
) -> list[dict[str, Any]] | None:
    """One successor's documents, or None when a request failed in transport (nothing is filed:
    a half-answered check must not stand for a whole one)."""
    rows: list[dict[str, Any]] = []
    start, end = succession.window
    found: list[sec_succession.Hit] = []
    offset = 0
    while offset < sec_succession.MAX_HITS:
        url = sec_edgar.deregistration_search_url(
            sec_succession.DEREGISTRATION_FORMS, start, end, offset
        )
        page = asker.get(url, "sec-fts")
        if page is None:
            return None
        rows += sec_succession.raw_rows(
            page.document, kind="deregistrations", http_status=page.status, run_id=run_id
        )
        if page.status != 200:
            break
        hits = sec_succession.hits(page.document.body)
        found += hits
        offset += sec_succession.PAGE_SIZE
        if not hits or offset >= sec_succession.total(page.document.body):
            break

    index = asker.get(sec_edgar.filing_index_html_url(succession.cik, succession.accession), "sec")
    if index is None:
        return None
    rows += sec_succession.raw_rows(
        index.document, kind="filing_index", http_status=index.status, run_id=run_id
    )
    text = ""
    path = sec_succession.main_document(index.document.body) if index.status == 200 else None
    if path is not None:
        doc = asker.get(sec_edgar.archive_url(path), "sec")
        if doc is None:
            return None
        rows += sec_succession.raw_rows(
            doc.document, kind="filing_document", http_status=doc.status, run_id=run_id
        )
        if doc.status == 200:
            text = sec_succession.document_text(doc.document.body)

    for cik in sec_succession.candidates(
        found, successor_cik=succession.cik, text=text, tickers=tickers
    ):
        facts = asker.get(sec_edgar.companyfacts_url(cik), "sec-data")
        if facts is None:
            return None
        rows += sec_succession.raw_rows(
            facts.document, kind="companyfacts", http_status=facts.status, run_id=run_id
        )
        asker.stats["candidates_fetched"] += 1
    return rows


#: The US tickers a filer's company trades under: the ones it holds, and its US lines'.
TICKERS = """
select s.cik::bigint, array_agg(distinct t.symbol)
  from market.security s
  join lateral (
        select i.value as symbol
          from market.security_identifier i
         where i.security_id = s.security_id and i.kind_code = 'ticker'
        union
        select l.symbol
          from market.listing l
          join market.exchange e on e.exch_code = l.exch_code and e.country_iso2 = 'US'
         where l.security_id = s.security_id
       ) t on true
 where s.cik is not null and s.cik::bigint = any(%s::bigint[])
 group by 1
"""


@dg.asset(
    partitions_def=sec_filers,
    io_manager_key="parquet_io",
    group_name="sec",
    kinds={"sec", "parquet"},
    deps=[FILING],
    freshness_policy=FRESH_FILER,
    # EACH ANSWER ONCE, the newest kept: a re-check asks the same URLs, and a 404 cannot erase a
    # 200 stored for the same URL.
    metadata={"merge_on": ["url", "http_status"], "compression": "zstd"},
    backfill_policy=dg.BackfillPolicy.multi_run(FILERS_PER_RUN),
    pool="sec",
    description=(
        "For a successor issuer: SEC's search for deregistrations around its 8-K12B, the 8-K12B, "
        "and each candidate predecessor's company facts, kept whole."
    ),
)
def raw_sec_succession(
    context: AssetExecutionContext,
    config: SuccessionRun,
    postgres: Postgres,
    raw_store: RawStore,
) -> Any:
    """A chunk's successors, checked when due. A filer that is not a successor asks nothing.

    THE OUTCOMES PARTITION THE SUCCESSORS: each is `checked`, `not_due`, `transport` (a request
    failed, nothing filed) or `unasked` (a refusal stopped the run).
    """
    keys = list(context.partition_keys)
    stats: Counter[str] = Counter()
    with postgres.connect() as conn:
        due_successions = sec_succession.successions(conn, [int(k) for k in keys])
        with conn.cursor() as cur:
            cur.execute(ADOPTED_ELSEWHERE)
            adopted_successors = {int(s) for _, s in cur.fetchall()}
            cur.execute(TICKERS, (sorted(due_successions),))
            tickers = {int(c): [str(t) for t in ts if t] for c, ts in cur.fetchall()}
    stats["successors"] = len(due_successions)
    asker = _Asker(stats)
    now = datetime.now(UTC)
    rows: list[dict[str, Any]] = []
    placed: dict[int, str] = {}
    ordered = [due_successions[c] for c in sorted(due_successions)]
    for n, succession in enumerate(ordered):
        key = cik_key(succession.cik)
        stored = raw_store.stored_rows_for(SUCCESSION, key, ("fetched_at",))
        reason = check_due(
            stored, adopted=succession.cik in adopted_successors, now=now, force=config.force
        )
        if reason is None:
            stats["not_due"] += 1
            continue
        stats[f"due_{reason}"] += 1
        try:
            got = _check(
                asker,
                succession,
                tickers=tickers.get(succession.cik, []),
                run_id=context.run.run_id,
            )
        except _Stop as stop:
            stats["unasked"] += len(ordered) - n
            context.log.warning("%s; %s successors unasked", stop, len(ordered) - n)
            break
        if got is None:
            stats["transport"] += 1
            continue
        stats["checked"] += 1
        for row in got:
            rows.append(row)
            placed[id(row)] = key

    context.add_output_metadata({"requested": len(keys), **dict(sorted(stats.items()))})
    held = context.instance.get_materialized_partitions(SUCCESSION)
    return partitioned.by_partition(
        context,
        rows,
        key=lambda row: placed[id(row)],
        unchanged=[k for k in keys if k in held],
    )


def _newest(rows: Sequence[Mapping[str, Any]], **match: Any) -> Mapping[str, Any] | None:
    found = [r for r in rows if all(r.get(k) == v for k, v in match.items())]
    return max(found, key=lambda r: str(r["fetched_at"])) if found else None


def measure(
    succession: sec_succession.Succession,
    stored: Sequence[Mapping[str, Any]],
    successor_facts: bytes | None,
    *,
    tickers: Sequence[str],
) -> list[sec_succession.Verdict]:
    """Every candidate the stored check names, measured against the successor's company facts.

    The candidates are derived again from the stored search and document, exactly as stage 1 chose
    them, so a re-read over raw reaches the same set. A candidate whose company facts are not held
    (a 404, or a check cut short) is measured as sharing nothing."""
    pages = sorted(
        (
            r
            for r in stored
            if r.get("document") == "deregistrations" and r.get("http_status") == 200
        ),
        key=lambda r: str(r.get("url")),
    )
    found: list[sec_succession.Hit] = []
    for page in pages:
        found += sec_succession.hits(bytes(page["body"]))
    doc = _newest(stored, document="filing_document", http_status=200)
    text = sec_succession.document_text(bytes(doc["body"])) if doc is not None else ""
    named = sec_succession.candidates(
        found, successor_cik=succession.cik, text=text, tickers=tickers
    )
    facts_by_cik: dict[int, Mapping[str, Any]] = {}
    for row in stored:
        if row.get("document") != "companyfacts" or row.get("http_status") != 200:
            continue
        cik = sec_succession.facts_cik(str(row.get("url")))
        if cik is not None:
            held = facts_by_cik.get(cik)
            if held is None or str(row["fetched_at"]) > str(held["fetched_at"]):
                facts_by_cik[cik] = row
    mine = sec_succession.flat_facts(successor_facts) if successor_facts else {}
    verdicts: list[sec_succession.Verdict] = []
    for cik, name in named.items():
        held_row = facts_by_cik.get(cik)
        theirs = sec_succession.flat_facts(bytes(held_row["body"])) if held_row is not None else {}
        shared, agreeing = sec_succession.agreement(mine, theirs, succession.filed)
        verdicts.append(sec_succession.Verdict(cik, name, shared, agreeing))
    return verdicts


DELETE_CHECKED = "delete from market.sec_predecessor where successor_cik = %s"
INSERT_VERDICT = """
insert into market.sec_predecessor
  (successor_cik, predecessor_cik, succession_date, succession_form, succession_accession,
   predecessor_name, shared, agreeing, verified, adopted, source_code)
values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


@dg.asset(
    partitions_def=sec_filers,
    group_name="sec",
    kinds={"postgres"},
    deps=[SUCCESSION, COMPANYFACTS],
    freshness_policy=FRESH_FILER,
    metadata={"table": "market.sec_predecessor"},
    backfill_policy=dg.BackfillPolicy.multi_run(FILERS_PER_RUN),
    pool="sql",
    description="Each candidate earlier CIK of a successor issuer, measured by figures.",
)
def sec_predecessor(
    context: AssetExecutionContext,
    config: SuccessionFacts,
    postgres: Postgres,
    raw_store: RawStore,
) -> dg.MaterializeResult[None]:
    """A successor's candidates, measured and written, the most agreeing verified one adopted.

    A SUCCESSOR'S ROWS ARE REPLACED WHOLE, in one transaction: the adoption may move from one
    candidate to another, and the unique index on an adopted successor would refuse the new row
    before the old one was cleared. A predecessor another successor has adopted is not adopted
    again (`adopted_elsewhere`).
    """
    keys = list(context.partition_keys)
    run_id = context.run.run_id
    stats: Counter[str] = Counter()
    with postgres.connect() as conn:
        successions = sec_succession.successions(conn, [int(k) for k in keys])
        with conn.cursor() as cur:
            cur.execute(ADOPTED_ELSEWHERE)
            adopted_by = {int(p): int(s) for p, s in cur.fetchall()}
            cur.execute(TICKERS, (sorted(successions),))
            tickers = {int(c): [str(t) for t in ts if t] for c, ts in cur.fetchall()}
        for cik in sorted(successions):
            succession = successions[cik]
            key = cik_key(cik)
            stored = raw_store.stored_rows_for(
                SUCCESSION, key, ("document", "url", "http_status", "fetched_at", "body", "run_id")
            )
            if not stored:
                continue
            if not (config.reparse or any(r.get("run_id") == run_id for r in stored)):
                stats["successors_unchanged"] += 1
                continue
            facts = _newest(
                raw_store.stored_rows_for(COMPANYFACTS, key, ("http_status", "fetched_at", "body")),
                http_status=200,
            )
            try:
                verdicts = measure(
                    succession,
                    stored,
                    bytes(facts["body"]) if facts is not None else None,
                    tickers=tickers.get(cik, []),
                )
            except (sec_succession.SearchUnreadable, ValueError) as exc:
                stats["successors_unreadable"] += 1
                context.log.warning("successor %s: stored check unreadable: %s", key, exc)
                continue
            # A PREDECESSOR ANOTHER SUCCESSOR ADOPTED is not adopted again: the unique index would
            # refuse it, and one history read into two companies states its periods twice.
            elsewhere = {
                v.predecessor_cik for v in verdicts if adopted_by.get(v.predecessor_cik, cik) != cik
            }
            chosen = sec_succession.adopt(
                [v for v in verdicts if v.predecessor_cik not in elsewhere]
            )
            stats["adopted_elsewhere"] += sum(
                v.verified and v.predecessor_cik in elsewhere for v in verdicts
            )
            with conn.cursor() as cur:
                cur.execute(DELETE_CHECKED, (cik,))
                for v in verdicts:
                    cur.execute(
                        INSERT_VERDICT,
                        (
                            cik, v.predecessor_cik, succession.filed, succession.form,
                            succession.accession, v.name, v.shared, v.agreeing, v.verified,
                            v.predecessor_cik == chosen, sec_succession.SOURCE,
                        ),
                    )  # fmt: skip
            conn.commit()
            stats["successors_measured"] += 1
            stats["candidates"] += len(verdicts)
            stats["verified"] += sum(v.verified for v in verdicts)
            stats["adopted"] += chosen is not None
            stats["no_candidate"] += not verdicts
    return dg.MaterializeResult(
        metadata={
            "requested": len(keys),
            "successors": len(successions),
            **dict(sorted(stats.items())),
        }
    )
