# muffin-ingest

Market-data ingestion for [Muffin](https://github.com/gururafiki/muffin): a provider library and
the Dagster code location that runs it.

It replaces the 7,891-line Deno edge function that ingests `market.*` today. The design, with the
measurements behind every decision, is
[`docs/superpowers/specs/2026-09-09-ingestion-rework-design.md`](https://github.com/gururafiki/muffin/blob/main/docs/superpowers/specs/2026-09-09-ingestion-rework-design.md)
in the umbrella repo.

## Layout

A **`dg` workspace**, so a dependency that cannot share an environment becomes a new project rather
than a repo-wide move. Each package locks its own environment with `uv`.

```
dg.toml                       the workspace
deployments/local/            the environment `dg` runs in, and DAGSTER_HOME for local runs
libs/muffin-ingest-lib/       muffin_ingest — the library, with NO Dagster dependency
projects/muffin-ingest/       the code location + Dockerfile; src/muffin_ingest_dagster/defs/<family>/
```

```bash
# The library: unit tests, no orchestrator installed
cd libs/muffin-ingest-lib && uv sync && uv run pytest

# The code location: loads, checks and asset tests
cd projects/muffin-ingest && uv sync
export DAGSTER_HOME=$PWD/../../deployments/local/dagster_home
uv run dagster definitions validate -m muffin_ingest_dagster.definitions
uv run dg check defs && uv run pytest

# The image (built from the workspace root, as CI does)
docker build -f projects/muffin-ingest/Dockerfile -t muffin-ingest:local .
```

Conventions — what belongs in which stage, and why a rename is a migration — are in
`.agents/skills/dagster-ingestion-best-practices`.

## The two parts, and why they are separate

- **`muffin_ingest`** is a plain Python library with no Dagster import anywhere in it. Providers
  know how to ask and how to classify an answer; facets turn an answer into rows; parsers turn a
  document into rows. It is testable without an orchestrator, and it outlives any choice of one.
- **`muffin_ingest_dagster`** is the thin layer that makes each table an asset, each provider a
  concurrency pool, and each production invariant an asset check.

## Where per-item state lives

Dagster's per-item primitive is partitions, documented at 100,000 per asset. Where a provider is
asked about one subject at a time, the asset is partitioned by that subject, so a partition is
exactly what one ask claims: the price history lane has one partition per security (~12,350),
and the company lane (`defs/companies/`, Yahoo's quoteSummary and statements) uses the same grid,
visiting a seventh of it a day.

The segment lanes read each regulator's filings into `market.security_segment`, one grid per
regulator keyed by the id it files under (sizes as of 2026-12-13):

| Regulator | Defs | Grid | Document | Reader |
|---|---|---|---|---|
| SEC | `defs/segments/` | `sec_filer` (CIK, shared with the SEC filer lane) | XBRL instance | dimensions (`facets/segments`) |
| DART (Korea) | `defs/segments/` | `dart_filer` (corp code, ~1,086) | XBRL archive | dimensions |
| NSE (India) | `defs/segments/` | `nse_filer` (symbol, 642) | XBRL instance | dimensions |
| CNINFO (China) | `defs/segments/` | `cninfo_filer` (org id, ~2,173) | annual-report PDF | the mandated table, then the IFRS 8 note (`facets/cn_pdf`) |
| EDINET (Japan) | `defs/edinet/` | `edinet_filer` (EDINET code, 2,898) | archive with the iXBRL instance | the note's text block, matched to the filing's tags (`facets/segment_note`) |
| ESEF (Europe) | `defs/esef/` | `esef_filer` (LEI, 864) | xBRL-JSON from filings.xbrl.org | the same note reader, with Europe's vocabulary |

- **Stage 1** asks a filer for its filing list and fetches each segment-bearing document not yet
  read at its regulator's `market.segment_parser.version`. It merges them into the filer's raw
  file one row group per document, so reading one filing never decodes the rest.
- **Stage 2** parses each held document, retracts that filing's rows by accession only when the
  document was read, and stamps the filing. A filing's rows are its own statement of itself.
- **Every figure is kept** (since 2026-12-06): a split's members are placed in a partition when they
  reconcile, and every other figure of a segment metric, every adjustment column and every note
  table (as printed, in `market.segment_note_table`) is stored beside it, unplaced.
- **Refresh.** SEC is a sensor over its daily index. EDINET discovers filings per day (its daily
  list, `edinet_daily` at 15:40 UTC, ten days back), and its due sensor drains a history in
  bounded waves. CNINFO, DART, NSE and ESEF walk a filer on a 30-day hash floor, and stage 1 skips
  a filing list younger than 29 days while still fetching the documents behind the parser.
- **A re-read** after a reader fix is a parser-version bump in muffin-deployment, applied after the
  roll, and sized from a gate over the documents raw already holds
  (`.agents/skills/dagster-pipeline-local-test`). CNINFO's older search pages (reports back to
  2003) are walked only when a backfill asks with `raw_cninfo_filings.history_pages`. Raw keeps
  every document whole, China's PDFs included, since 2026-11-26.
- **Each lane's queue is an asset check** (`every_<regulator>_…_was_read`). For SEC and EDINET a
  report never read is an ERROR, which Grafana alerts on, and one behind the parser a WARN while a
  bump drains. CNINFO's, DART's, NSE's and ESEF's checks are WARN throughout, so nothing alerts on
  their queues yet.

The macro and events lanes (since 2026-11-21) follow the same rule, and their grids show it:

- **US earnings dates** come from Alpha Vantage's calendar, which returns the whole three-month US
  forward calendar in one request, so `defs/earnings/` partitions it by the day it was asked
  (`alpha_vantage_days`, `alpha_vantage_calendar` at 07:10 UTC). It replaced nasdaq's calendar on
  2026-12-22, when nasdaq's front began refusing non-browser TLS fingerprints; nasdaq's stored rows
  stay. Spec: umbrella `docs/specs/2026-12-22-us-earnings-after-nasdaq.md`.
- **Yahoo's earnings** are already in the company lane's stored quoteSummary answers, so
  `yahoo_earnings` is a stage-2 asset on the company grid that asks nothing. The morning after a
  company reports, `yahoo_after_report` (03:20 UTC) asks Yahoo's earnings modules for that day's
  reporters, so a surprise lands next day rather than at the weekly visit. It is partitioned by the
  report DAY because Dagster runs only contiguous partition ranges, and a day's reporters are
  scattered through the company grid. Each quarter is dated from the stored calendar.
- **Yahoo's per-ticker history** (1993 to mid-2025, frozen) is loaded once over the US equities, on
  a grid of its own (`us_earnings_history`), so the load is contiguous.
- **Company news** is Yahoo's RSS feed, one request per company, so `defs/news/` rides the company
  grid and job: each company's news is re-read on its weekly visit.
- **Macro** asks one catalogued series per request, so `defs/macro/` has one partition per enabled
  `market.macro_indicator` row, added by a sensor. openbb is called in-process through a typed
  dispatch (`MACRO_ROUTES`) that refuses an unknown route or parameter.

Each source's rows name their provider. The serving views pick one calendar row per company, and
one earnings-history row per quarter (`market.eps_history_precedence`).

What a provider said about a subject's IDENTIFIER is a different fact. A symbol the provider
rejected when asked alone, with a control symbol answering in the same run, is an observation in
`market.identifier_probe`, keyed by the symbol it was asked with. The askable population skips a
miss younger than 30 days only while the security still carries that symbol, so a corrected symbol
is asked again with no step to remember.

Until 2026-10-04 a task ledger in the database (`ingest.task`, `ingest.attempt`, `ingest.facet`)
held that state. It served only the day-partitioned price lane and left with it; dropping the
schema is a deferred step in `muffin-deployment`.

## Licence

**AGPL-3.0-or-later**, not GPLv3 like the rest of Muffin, because `openbb-core` is AGPL-3.0 and is
imported in-process rather than called over HTTP. That hop is where a throttled provider's answer
becomes an empty `204` indistinguishable from "this symbol has no data" — the confusion that has
repeatedly recorded a rate limit as thousands of permanently unanswerable securities.
