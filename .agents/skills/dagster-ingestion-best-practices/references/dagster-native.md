# Dagster-native features, and muffin's rules for them

How an API works is `dagster-expert`'s job ([index](../../dagster-expert/SKILL.md)). This file says
which feature to reach for, and what muffin learned using it. Before relying on an API, check it
exists in the locked version: `python -c "import dagster; print(dagster.__version__)"` inside the
project environment.

## Need → feature

| Need | Use | Not |
|---|---|---|
| A table or raw dataset | `@dg.asset`, one per table; `@dg.multi_asset` only when one computation writes tables together | ops and jobs as the unit |
| Run on a clock | `ScheduleDefinition`, `build_schedule_from_partitioned_job` | pg_cron, cron offsets |
| Run after upstream changes | `AutomationCondition.eager()` **and** the automation sensor declared RUNNING in code — Dagster ships it stopped. Eager also needs **no upstream partition missing**, so it never fires for an unpartitioned asset over a partition set that is never complete (`security_return`, closed 2026-09-19 by `.without(~any_deps_missing())`; and an upstream left unautomated on purpose needs `.replace("any_deps_missing", ….ignore(…))` — below). Why it did not fire: `dagster.asset_daemon_asset_evaluations` | chained schedules |
| New subjects appear | a sensor issuing `AddDynamicPartitionsRequest` | backlog views |
| What was asked / what is missing | partition status; backfill over missing partitions | `pending_*` views, `%_missing_at` columns |
| One caller per provider | `pool="<provider>"` at limit 1 | mutex tables |
| Rate and daily quota | pacing inside the run; schedule × page size; a cooldown after a throttle | a distributed rate limiter |
| Data quality | `@dg.asset_check`, blocking where bad data must not propagate; partitioned checks for partitioned assets | separate verify scripts |
| Staleness | `FreshnessPolicy.time_window` or `.cron` on **scheduled** assets, not on backfill-only lanes | custom staleness queries |
| Re-run after a logic change | bump `code_version` → assets show Unsynced → backfill | parser-version columns |
| Transient transport failure | `RetryPolicy(max_retries, delay, backoff, jitter)` on the asset | retry loops in asset bodies |
| A provider throttling | stop asking, record `throttled`, cool down; `RetryRequested(seconds_to_wait=…)` only for a short stated wait | retrying into the limit |
| Runs that die | `run_monitoring` and `run_retries` in `dagster.yaml` — **not enabled yet**; evaluate before relying on either | assuming a killed run is visible |
| Per-run knobs (subset, limit) | `dg.Config` | environment-variable switches |
| Secrets | `dg.EnvVar` in resource config | `os.environ` in asset bodies |
| Run evidence | `MaterializeResult` metadata, plus `dagster/row_count`, `dagster/table_name`, `dagster/uri`, `dagster/column_schema` | log lines only |
| Lineage to what the app reads | `AssetSpec` for serving views, with `deps` on core assets (`is_virtual` once out of preview) | nothing |

## I/O managers or resources

Dagster's guidance: an I/O manager suits *load into memory → transform → write*. For SQL-managed
tables or data bigger than memory, use a resource and `deps`.

- **Raw:** `ParquetIOManager` — stage 1 returns rows or documents, stage 2 loads them.
- **Core rows:** `postgres_io` when one run's rows fit in memory; it applies dedupe, chunking under
  the 65,535-parameter limit, and `replace_scope` for every writer.
- **SQL derivations, matview refreshes, anything larger than a run's memory:** `deps=[…]` plus the
  `Postgres` resource.
- A backfill policy that gives a run several partitions changes the data shape at **both** seams:
  return `{partition_key: rows}` on write and accept a mapping on load
  (`partitioned.by_partition`, `partitioned.rows_per_partition`).

## Partitions follow the provider's request grain

**A partition is the unit the PROVIDER is asked about. The backfill policy is what re-batches
partitions into one run.** Measure the grain before choosing; do not infer it from the shape of our
own call.

| Request grain | The question the data cannot answer itself | Partition by |
|---|---|---|
| a period of a cross-section **served in ONE request** | did we collect period P? | time |
| a period of a cross-section the provider serves **per subject** | is subject S current? | dynamic, subject id |
| a document | did we read document D? | dynamic, document id |
| a collection sweep | how far did we get through venue V? | venue, plus a cursor |
| one whole file | none — the file is the answer | nothing; schedule + freshness |
| a batch of subjects we choose | have we asked about S? | dynamic, subject id |
| one subject's whole history | the same | dynamic, subject id |

- **Never finer than the provider's grain.** finviz returns every sector group in ONE request, so
  partitioning by group would multiply provider calls by 77 for the same data.
- **Never coarser than it either.** A day partition over a per-subject provider stands for ~12,000
  independent requests, so it is all-or-nothing and a refusal mid-way materializes a completeness
  claim that is false. That mistake cost three deferred notes before it was named.
- **A bulk API keeps per-subject partitions and batches INSIDE the run.** `raw_figi_ticker` is the
  model: per-security partitions, `multi_run(200)`, 10 jobs per OpenFIGI request — 200 partitions
  for 20 requests. Coarsening it would buy nothing.
- Never date × subject; Dagster documents at most 100,000 partitions per asset, and this project
  already runs 12,016 in one grid.
- A source that cannot be asked about a past day stays unpartitioned; its consumers may still be.
- **Backfill policy:** time partitions → `BackfillPolicy.single_run()` (one batched sweep); subject
  partitions → `BackfillPolicy.multi_run(N)`, with N set by measured memory. N trades run overhead
  against per-run memory and **never** changes provider spend.
- **A BACKFILL POLICY DOES NOT APPLY TO A SCHEDULE'S `RunRequest`.** It governs how a *backfill* is
  split, so a schedule naming a wide partition range in `dagster/asset_partition_range_{start,end}`
  gets ONE run over every key in it — walking straight past the number measured to bound the
  memory, with no warning anywhere. Measured 2026-09-21: the nightly price sweep asked for its
  whole 2,500-key slice in one `RunRequest` and the first scheduled night was OOM-killed
  (`anon-rss 2,199,804 kB` against a 2.5 GiB container, `ChildProcessCrashException`), publishing
  nothing for three days. **A schedule that covers a slice emits one `RunRequest` per run width**,
  reading that width from the module that defines it so the policy and the schedule cannot
  disagree, with a `run_key` carrying the tick so a re-tick is idempotent and two ticks cannot
  collide. Assert the width in a test: the fixture needs a grid exactly one slice wide, so the
  slice is the whole grid whatever the night and nothing but the width can vary.
- **A schedule has no cursor, but the runs it launched are durable state it can read back.** A
  rotation that must survive the grid growing resumes after the last key the previous tick asked
  for, stamped as a tag on every run (`context.instance.get_runs` filtered by
  `dagster/schedule_name`), never from a formula over the grid's size. See pitfalls.md.

**Measure the grain on the wire, because a wrapper hides it.** openbb's yfinance adapter calls
`yf.download(..., threads=False)`, which loops per ticker and issues `/v8/finance/chart/{ticker}`
each time — counted 2026-09-19 by hooking `YfData`: **4 symbols asked, 6 chart requests**, a
suffixed foreign symbol costing three. So a "batch of 20" is ≥20 upstream requests, a night reported
as 602 calls really asked ~12,021, and every budget sized on our call count was sized on a fiction.
Count URLs, not calls.

## Extend, don't re-fetch

Re-asking for a whole history to gain a day is the most expensive mistake available, and Dagster has
**no merge primitive** — checked, not assumed: self-dependency via
`TimeWindowPartitionMapping(start_offset=-1)` is real but **time-window only**, so it cannot express
"this same subject partition, as it was before".

- The merge belongs in the **I/O manager**, not in each asset — one place, and every lane inherits
  it. A partition file is then "every answer we hold for this subject, newest winning per row key",
  not "the latest answer, replacing the last". Say so where the manager is defined, or the next
  reader sees a double count.
- The watermark comes from **what raw already holds**, read back through the same manager, so raw is
  self-describing and does not depend on stage 2 having succeeded.
- A resumed run must not overwrite what an earlier one stored. If the manager replaces, "resume"
  and "lose the first half" are the same operation.
- **A merge cannot converge on rows it cannot key, so say per partition which kind of answer this
  is.** Keeping an unkeyable stored row is right when the run fetched an EXTENSION — "I cannot tell
  whether this was superseded" must resolve to keeping it — and wrong when the run fetched the
  subject's WHOLE history, where the stored rows are the same facts from an older run. Keeping them
  then grows the file without ever superseding anything.
  Measured 2026-09-20 on the first live run of the price sweep: every one of 12,016 partitions had
  been written before raw stopped adding `trade_date`, so none carried the `date` the key names.
  The watermark read nothing, every subject took the full-history path, and one partition went
  4,496 → **8,998 rows** — the same history twice. Published data was correct throughout (stage 2
  drops a row with no usable date), so nothing but the raw file could show it.
  The asset marks the partitions it asked for in full (`partitioned.Complete`); the manager
  replaces those and merges the rest. **An EMPTY complete answer replaces nothing** — a dead
  symbol, a refusal and a market holiday all return no rows, and writing that over a stored history
  would delete it to record a quiet day. Enforce that in the manager, not in each caller.
- **A counter that can never return to zero is not a signal.** `rows_unkeyable` was going to be
  permanently non-zero across the whole lane, which is how a real shape mismatch would have become
  invisible. If a "something is wrong here" count has a standing population, fix the population.

## Choosing a refresh trigger

Per lane, from what the provider makes observable — not one mechanism everywhere.

| Situation | Native answer |
|---|---|
| genuinely periodic, no event exists | `AutomationCondition.on_cron(...)` |
| the provider publishes an event | `@observable_source_asset` emitting a `DataVersion`, consumer on `data_version_changed()` |
| a subject has never been collected | `AutomationCondition.on_missing()` |
| a completeness check failed | `any_checks_match(check_failed())`, bounded by `~in_progress()` and `in_latest_time_window(...)` |
| a lane that idles at zero by design | `on_missing()` only — a staleness window would go red forever |

**Observe at the grain the provider PUBLISHES, not per subject.** SEC's daily index is one request
listing every filing that day — measured 780 KB in 0.35 s, 172 accounts forms — so one observable
covers ~3,516 issuers, and only the CIKs appearing that day are re-fetched. A per-issuer observable
would cost more than the fetch it saves.

Freshness policies stay descriptive: Dagster OSS does not alert on them, and alerting here is
Grafana's.

**`on_missing()` is "newly missing", and that is the wrong rule for a lane being switched on.**
Measured on 1.13.22: it requested **0 of 2** partitions that were already in the grid when the first
tick ran, and 2 of 2 added between ticks. A lane whose sensor seeds the grid before the condition is
live therefore does nothing at all, silently. `missing()` requests both. Use `on_missing()` only
where the grid is known to predate nothing.

**A custom `AutomationCondition` is viable ONLY with a sensor evaluated in the code location — and
"driven before being relied on" in-process proved nothing.** Dagster ships a condition to the
AssetDaemon only if EVERY node is whitelisted for serialisation (`is_serializable` is
`all(children)`); otherwise the location sends a display snapshot with `automation_condition = None`
(`external_data.resolve_automation_condition_args`), and a daemon-evaluated sensor — the default
one — silently leaves the asset out, built-in branches included. Measured 2026-09-24: the symbology
rungs' `missing() | (cron & ReAskAfter())` requested nothing for 6,984 seeded partitions over 1,807
ticks, while the UI displayed the condition and every test passed, because
`evaluate_automation_conditions` evaluates in-process where the Python object exists. They had been
unable to fire since they shipped. So:

- target such assets with `AutomationConditionSensorDefinition(..., use_user_code_server=True,
  default_status=RUNNING)` — Beta, ≤500 targets, and it DEFAULTS TO STOPPED;
- two automation sensors may not target one asset (Dagster refuses the definitions), so the general
  sensor becomes `AssetSelection.all() - <those assets>`;
- guard it with Dagster's own predicate: every asset whose condition is not `is_serializable` is
  targeted by a running `SensorType.AUTOMATION` sensor (`tests/test_automation_is_evaluable.py`).

The class itself: subclass, implement `evaluate`, return `AutomationResult(context, true_subset=…)`;
`context.candidate_subset` is an `EntitySubset` with `compute_intersection_with_partition_keys`. Its
identity is its CLASS NAME (`get_node_unique_id` hashes `self.name`), so renaming it is a state
change. It gets no resources, so it opens its own connection — gate it behind
`cron_tick_passed(...) &` and return early on an empty candidate subset, or it queries every tick.
Reach for it only when a sensor cannot express the same thing: a sensor can request a partition or a
contiguous RANGE, so a scattered subject set becomes one run per subject.

**`eager()` waits for EVERY upstream partition, so an upstream deliberately left unautomated means
the downstream never fires.** `security_symbology` depended on three rungs and one of them —
`raw_yahoo_symbol`, which spends the price sweep's budget — carries no condition on purpose. Driven
on 1.13.22 with the other two landed: requested for 0 of 1. Keep the gate for the rungs that DO land
and drop it only for the one that may never:
`eager().replace("any_deps_missing", AutomationCondition.any_deps_missing().ignore(AssetSelection.assets(x)))`
— and give that input `AssetIn(metadata={"allow_missing_partitions": True})`, `UPathIOManager`'s
built-in, or the run the condition now permits dies loading a file that was never written. The
condition permitting a run is not the run surviving it; test both.

**A first evaluation counts as "handled".** `eager()` triggers on
`(newly_missing | any_deps_updated).since_last_handled()`, so evaluating once against a fresh cursor
reports zero whatever the rule says. A test of a trigger needs a prior tick, then the event, then
the evaluation with the first tick's cursor.

## Pools and rates

- One pool per provider, named after it. `dagster.yaml` has no per-pool map, so every pool is created
  on first use at `default_limit: 1` — a misspelled pool bounds nothing. Keep the pool names in a test.
- State budgets in the unit the **vendor** sees: openbb's yfinance adapter asks once per symbol, so
  batching lowers our call count, not theirs.
- Raising a pool above 1 makes in-run pacing N× looser — note it beside the pool.
- **A pool is held by the STEP that names it (`granularity: op`, since 2026-12-25), not by its run.**
  Held per run, `sql` was taken 21.4 of 24 hours on 2026-12-24, over half of it while the run
  downloaded or read PDFs (`docs/deferred/2026-09-16-sql-pool-run-granularity-blocks-every-lane.md`).
  Four things follow:
  - **Two pools for one provider now really run together.** While every run also waited for `sql`,
    FX's own `yahoo` pool never overlapped `yfinance`. One provider, one pool (`tests/test_pools.py`).
  - **A step that computes for minutes and writes for moments gets a pool of its own**, not `sql`:
    the PDF readers' is `READERS_POOL`.
  - **A started run also waits, between its steps.** `dagster/max_runtime` counts that time, so a
    limit is the work plus `SLOT_WAIT_SECONDS` (`lib/runtime.py`).
  - **A killed run keeps its slot for ever unless `run_monitoring.free_slots_after_run_end_seconds`
    is set.** Driven both ways in 1.13.22: freed 25 s after the run was reported failed with it, and
    never without it.
- Two steps on different pools may write at once. Two assets that write the same rows share a pool,
  or they can wait on each other (`sec_segment` and `sec_filer_facts` both write a filing's row).
- Pace to what the vendor tolerates **per minute**, not per run. One observation each: a nightly run
  at ~42 calls/min was refused at call 329, and a backfill at ~14/min finished 601 calls. That is a
  starting point, not a known limit.

## Dependency isolation

A project is one process and one venv: everything under `defs/` is imported together, so two
conflicting dependencies cannot live in one project. Climb only as far as needed.

1. **One environment** — the default. Try pins or library extras first.
2. **Pipes, per asset.** The asset calls `PipesSubprocessClient` with the interpreter of a locked venv
   under `projects/<project>/envs/<name>/` (pyproject plus `uv.lock`, synced at image build, no
   network at run time). The script uses the library, writes raw to the path the I/O manager would use
   (or core rows through the library's writers), and reports metadata through Pipes. It gets no
   Dagster resources. Use `UvRunComponent` only after proving it runs offline against its lock.
3. **A new project in the workspace, per group of assets** — when the isolated code needs its own
   resources, sensors or schedules, the conflict is broad, or an image or licence boundary is wanted.
   Scaffold it with a pinned `create-dagster project projects/<name>`; it gets its own `uv.lock`,
   image, Swarm service and `workspace.yaml` entry. Assets keep their materialization history when
   moved (keyed by asset key); schedule and sensor state is keyed by code location, so re-check cursors
   after a move.

## Partition status is durable, and that was a decision

`get_materialized_partitions` runs `select partition, max(id) … group by partition` against the
event log, so **deleting events deletes partition status**. `prune_dagster_storage` used to delete
runs older than 90 days with their events, which made a partition materialized once look
never-materialized — while reclaiming, measured, about **365 MB a year**: steady state is ~1 MB/day
(231–1,036 rows/day), and the 69 MB days in the record were a one-off backfill. Pruning was retired
2026-09-19 rather than made cleverer, because the grid is now load-bearing state.

- Dagster OSS prunes nothing by itself — `retention:` in `dagster.yaml` covers schedule, sensor and
  auto-materialize **ticks** only. So this is a deliberate unbounded table, not an oversight.
- Size is a **disk** question, not a latency one: Dagster ships a partial index
  `(asset_key, dagster_event_type, partition, id)` that serves the grid query whatever the row count.
- Per-subject partitioning multiplies the growth by the universe — ~11 GB/year at 12,016 securities
  swept nightly, against 51 GB free. Revisit past ~20 GB, and prefer **keep the newest
  materialization per (asset, partition), prune the rest by age** over a flat age cut: status needs
  exactly one row per partition, so that rule is flat forever where an age cut is not.

## Upgrading Dagster

1. Bump the pins in the project's `pyproject.toml`; `uv lock`.
2. Re-vendor the official skill at the matching tag, then mirror it to the umbrella:
   `DO_NOT_TRACK=1 npx -p node@22.20.0 -p skills@<version> -- skills add "dagster-io/skills#v<dagster-version>" --skill dagster-expert -a universal -a claude-code -y`
   (the CLI needs Node ≥ 22.20; `-a universal` keeps the content in `.agents/skills` with a Claude
   symlink).
3. Read `MIGRATION.md` and `CHANGES.md` for removed APIs, and grep for them.
4. Compare `dagster/_core/storage/alembic/versions` between the two versions. New revisions mean
   `dagster instance migrate` must run before the roll.
5. The definitions snapshot test is unchanged; tiny subset locally; roll; live checks.
