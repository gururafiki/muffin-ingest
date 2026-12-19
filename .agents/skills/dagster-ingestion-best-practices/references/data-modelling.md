# Data model

Choose the model that will still be right in a year over the smallest change. A migration is paid
once; a bad model is paid on every query, every guard and every UI section that reads it.

## Layers

| Layer | Where | Shape |
|---|---|---|
| raw | Parquet on `/mnt/data/ingest/raw` | the provider's answer ([raw-layer.md](raw-layer.md)) |
| core | `market.*` tables | normalised (3NF): one fact in one place, grain declared |
| serving | `market.*` views and matviews the app reads | shaped for the reader; denormalised is fine |

## Core

- **Declare the grain** in one sentence per table — "one row per security per trade date" — in the
  spec and as a table comment. A column that does not depend on the whole key belongs elsewhere.
- **Identity:** surrogate `security_id`; identifiers in their own table by kind and value. Never key a
  security on a placeholder (`<cusip>000000000</cusip>` collapsed four companies into one) or on an
  issuer-level id (an LEI is shared by share classes).
- **No polymorphic keys** (a `scope_id` that is sometimes a symbol and sometimes a sector), no
  sampling concept in a primary key, no pipeline state on a fact table — per-subject ingestion state
  belongs to Dagster.
- **Every ingested row names its provider** (the user's rule, 2026-10-24): a `source_code`
  referencing `data_source`, on every row a provider produced. Where two providers can state the
  same fact, **the provider is part of the key** and serving views pick by
  `market.source_priority`; a writer-side "never replace the other provider" guard loses the lower
  provider's row and is the wrong shape (Phase 5 moved `security_statement` to
  `(security_id, source_code, statement, period_ending, period_type)`). A derived table may keep one
  winner per key, but it carries the winner's `source_code`, and its inputs keep every provider. A
  value copied onto another table (`security.sic`) needs a provenance-bearing home beside it.
  Distinguish the provider (`sec`) from the writer that fetched it (`sec-submissions`): if a table
  needs both, they are two columns.
- **Lookups are control tables with foreign keys** (`data_source`, `return_period`, `currency`), never
  CHECK lists or code constants. Editorial choices are rows, so they change without a deploy.
- **Units are schema:** money carries `currency_code`; a `_pct` column holds a percent, never a
  fraction (convert at the boundary); `period_type` is part of the key wherever an annual period and
  a Q4 share an end date.
- **Time:** valid time (`trade_date`, `period_ending`, `as_of`) is data. Where restatements matter —
  statements, metrics, segments, fundamentals — observed time (`observed_at`, `superseded_at`) is
  appended, never overwritten, and serving views pick the latest.
- **Constraints in the database:** primary keys, foreign keys, CHECKs. `NOT NULL` only after measuring
  the population it would refuse; otherwise nullable plus an asset check counting the nulls.
- **Indexes:** the primary key only, until a query plan asks for another.
- **Large time series** are range-partitioned by year.

## Serving

- The app reads views, so views are the compatibility boundary: tables underneath can change without
  a UI release.
- One definer per view; `create or replace view` can only append columns.
- Time every view **as `anon`** (3 s statement timeout) with the filter conjunctions the app actually
  sends — one filter at a time proves nothing. Whole-table readers get a matview whose refresh is an
  asset.
- Recreating a matview needs its unique index (for `refresh … concurrently`) and its grants re-issued.

## Changing a model — expand and contract

1. **Expand:** a migration creates the new tables beside the old; nothing reads them.
2. **Fill:** backfill from raw, or write both through Dagster.
3. **Verify:** parity, with every difference explained.
4. **Switch:** redefine the serving views on the new tables with the same names and columns, or ship
   the muffin-ui PR that adopts a new surface. **Never before a RUNNING lane fills the new base.**
   `market.untracked_listing` was re-pointed onto `venue_listing` on 2026-09-13 and deployed on
   09-17 while the OpenFIGI sweep that fills it had never run — its sensor ships STOPPED — so the
   view returned **0 rows against the old table's 148,782** and the Markets search was dead for
   three days with nothing reporting it. A migration can only see that the table exists. Before
   switching, check the lane's materializations, not its code.
5. **Keep the old tables** as a backup; stop writing them.
6. **Contract later:** a deferred note carrying the drop date and the query that proves nothing reads
   them.

## Migrations

- Declarative: edit `stack/supabase/schemas/`, generate with `supabase db diff -f <name>`. A data
  repair goes through `market.one_shot`, not a statement that re-runs.
- `ingest_rw` writes only the tables `market.worker_writes()` names (deny by default since
  2026-12-19). A new table a lane writes needs its row there, the grant, **and** an RLS policy
  permitting the write: independent gates, and a correct grant can hide a missing policy. A control
  table the lane only reads gets no row, so the worker can never rewrite its own instructions.
- Seed every control row a writer depends on (a new `source_code`) in the same migration.
- A new table or view is invisible over PostgREST until its schema cache reloads — the deploy signals
  it.
