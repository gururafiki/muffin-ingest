# Pitfalls this pipeline already paid for

The price family (Phase 2) cost **eleven defects**, and not one was found by review, a type checker
or CI — each was found by driving the thing and reading a number. The rule behind all of them: *a
gauge that cannot fail certifies everything.*

## Lanes and partition sizing

| Lane | Partition | Claim | Idles at |
|---|---|---|---|
| **A — cross-section** | daily, `single_run` backfill | "the whole universe for this window was collected" | never |
| **B — history and repair** | one per subject, dynamic | "this subject is loaded" | **zero** |

Both write the same table on the same key, which is what makes the overlap harmless. Lane B cannot be
date-partitioned (a new subject would cost a re-fetch of the universe); Lane A cannot be
subject-partitioned (the one question the data cannot answer would be lost).

| | |
|---|---|
| Dagster's documented ceiling | ≤ 100,000 partitions per asset |
| date × subject | 10,894 × 7,300 = **80 M** — impossible |
| year × subject | 29 × 10,894 = **316 k** — also over |
| subject only (dynamic) | 10,894 — fits; ~10,894 event-log rows per pass |

`get_partition_keys_in_range` works by index for static and dynamic partitions too, so batching
survives subject partitioning. A scattered selection fragments into one run per contiguous key block
— fine for a lane that idles at zero, wrong for a daily one.

## Do not trust a counter you have not tried to make lie

A run reported `SUCCESS`, wrote a 176-byte file and zero rows, with `empty: 50` — fifty securities
recorded as having answered nothing when not one had been asked, because openbb could not import in
the image. **`transport` and `empty` are different outcomes.** Folding "no answer" into "answered
with nothing" is the most expensive confusion this codebase has.

**Sum the outcome counters against `subjects`; a gap is a branch that forgot to count.** The 09-16
price partition reported `answered=5974 empty=586 throttled=1 unasked=0` of 12,017. The throttle
branch broke out of the loop without counting the rest, so 5,437 securities were never asked and the
"every subject was asked" check passed (fixed in #40). Assert the sum in a test that stops mid-run.

## Do not let a guard check the wrong gate

`every-table-is-reachable` asked `has_table_privilege` — a question about grants — and passed while
RLS blocked every write: 83 tables, none with an INSERT policy, because the writer being replaced held
`BYPASSRLS`. **Grants and RLS are independent gates.**

## Do not write a control table that encodes nothing

`ROUTES` had 26 entries and all 26 mapped a string to itself. Before adding a lookup, check that it
maps something to something else.

## Do not claim a rule is structural when it is a helper

The writers' docstring said its rules applied "without any caller remembering" while
`require_currency` was never called by `upsert` — and wiring it in would have refused bars for 425
securities with no known currency. The rule was real; the enforcement point was wrong. A `not null`
on the column is what cannot be forgotten.

## Do not assume a provider honours the range you asked for

```
start=2026-09-01 end=2026-09-01  ->  7 rows, 2026-09-01..2026-09-10   (degenerate range IGNORED)
start=2026-09-01 end=2026-09-02  ->  2 rows, exactly those two
```

Window the answer in stage 2 and **count what you dropped**: a non-zero `outside_window` is a
statement about the provider, and is how the degenerate range was found.

## Do not store a bar from a session that is still open

A "close" that is not a close looks exactly like one; the old pipeline's disagreements were
overwhelmingly this (the stored value sits *inside* that session's own high and low). History must end
before today for the same reason.

**A session that has ended can still have no close.** At 00:00:34 UTC, four hours after the US close,
yfinance returned 09-16 for 60 of 61 proxies with open/high/low/volume and **`close: NaN`**. NaN is a
`float`, so a type check admits it. Postgres cannot backstop it: `numeric` stores `'NaN'` and sorts
it above every number, so `CHECK (close > 0)` passes. Read every close through the one
finite-and-positive rule, `prices.close_of`, and count the refusals (`null_closes`).

## Do not window the flattened run — publish each partition from its own file

Keeping the provider's whole answer means one partition's file can hold a row belonging to another.
Windowing the run's flattened input is wrong three ways:

- **prices:** the stray bar and the real one sit in different files and the writer dedupes last-wins,
  so file order picks the winner — right only by accident of sorting;
- **fx:** one chart body covers a range and is filed under every day it covers, so a flattened window
  publishes each rate once per copy;
- **indices:** every daily run stores its 1,900-day lookback, so a range re-parse fed each bar in once
  per file — a day beside its own duplicate, in a series read positionally.

Keep input per partition (`partitioned.rows_per_partition`), window each file to its own day, and
where files legitimately overlap keep the newest file's row.

## Do not probe with the display symbol

`ALMARAI.SR` is what the app shows; yfinance wants `2280.SR`. A sample asked with display symbols read
**48% "unanswered"** — a fact about the probe. A wrong name is not a missing security.

## Do not infer a pattern from one instance

One security held the next day's close and a "systematic date shift" was inferred; across ~180
sampled pairs there were **zero** shifts. Sample the population where the defect appeared — a
weight-ordered sample is mostly large US and European names and cannot see Chile or Qatar.

## Do not assume `single_run` works — the write fails, then the load does

`BackfillPolicy.single_run()` hands the asset every partition at once and **`UPathIOManager` refuses a
multi-partition output**. The asset ran, paid the provider for 96 securities' history, and died at the
write. The fix for the write is half the fix: `load_input` hands a downstream step covering several
partitions a `{partition_key: obj}` mapping, and the next backfill died at the input type check —
with the provider paid a second time. Fix **both seams** together (`by_partition` out,
`loaded_rows` / `rows_per_partition` in, the input annotated `Any`). It survived the first fix because
no test had ever materialized stage 2.

Three adjacent traps, each naming neither cause nor fix:

- `has_asset_partitions` is an **OutputContext** attribute; an asset context has `has_partition_key`
  and `has_partition_key_range`.
- Dagster derives a type from the return annotation and refuses a union — a shape that depends on the
  run is annotated `Any`.
- `dg.materialize` has no `asset_selection`; a partition range goes through the
  `dagster/asset_partition_range_{start,end}` tags.

## `single_run` is right for a date partition and wrong for a subject partition

The question is whether anything batches *across* the partitions in a run. A date partition holds many
subjects — one run is one batched sweep. A subject partition holds one, and openbb's yfinance adapter
asks the vendor once per symbol regardless, so `single_run` saves nothing and costs unbounded memory:
`load_input` is **eager**, holding every partition's raw rows and their normalised copies at once.
Measured: 96 securities = **683,391 bars**, OOM-killed at **2.4 GB** in a 2.5 GB container; 25 ≈ 178k
rows ≈ 600 MB. Run width is the memory budget — `multi_run(N)`, N by measurement. Pin the asymmetry in
a test, because tidying the four near-identical assets reintroduces the OOM.

## Do not build one statement per write — 65,535 bind parameters is a protocol ceiling

A multi-VALUES insert spends one parameter per column per row, so the ceiling is a row count that
moves with table width; psycopg refuses with `number of parameters must be between 0 and 65535`, after
everything upstream was paid for. Chunk inside the shared writer, never at a call site. **Dedupe the
whole set first, then chunk** — the other order stores the same final value, so assert
`rows sent == rows written`, with a fixture that puts the repeat past a chunk boundary.

## Do not let a derived asset read the wall clock except for staleness

- **Window anchor:** a return windowed from `date.today()` but valued at the last bar gives different
  numbers on different days. Anchor on the last bar.
- **`as_of`:** stamping the run's date claims currency the inputs may not have. Stamp the last input
  used.

The clock has one job — asking whether a series is still updating. Both defects were invisible to
fixtures whose series ended today; make the series end well before `now`.

## Do not read a provider's timestamp in UTC, or assume the last point is a bar

- **A bar is dated in its exchange's timezone.** FX daily bars are stamped at the session *open* in
  `Europe/London`, so 2026-09-10 arrives as `2026-09-09T23:00Z`; a UTC `.date()` dated every bar a day
  early and the window discarded all of them (`outside_window=190`) while reporting success. Read
  `gmtoffset` from the response.
- **The last point is often a live quote**, identifiable exactly: its timestamp equals
  `regularMarketTime`. Key the rule on the stamp, never the date — a captured EURUSD body holds
  Friday's last tick (1.16009) beside that day's completed bar (1.16099), both dated 2026-09-11.

Observe both at parse, refuse in stage 2, count them (`live_points`, `null_closes`), and capture the
whole body — including `meta` — as the fixture.

## A date must come from the data — four disguises

1. The clock (`as_of = date.today()`).
2. The window's anchor (window from `now`, value from the last bar).
3. A partition key for a source with no dates (a snapshot stamped with the partition being run).
4. The **top** of a lookback series (asking up to the partition's end returns today's in-progress bar).

Stamp from the last input used, anchor windows on the data, cut a series at both ends of the window,
and where a source has no date, record when it was **read** in the raw artifact.

Disguise 1 is still live: the finviz sector snapshot stores `taken = date.today()` as `as_of`, so the
00:00 UTC run files the US session under the next day (open:
`docs/deferred/2026-09-17-sector-snapshot-dated-by-the-clock.md`).

## A source that cannot be asked about a past day must not be date-partitioned

finviz answers "as of now" with no date. The obvious guard — refuse a partition whose window has
closed — can never collect anything: with `end_offset` 0 the newest materializable partition is always
yesterday. Leave the snapshot unpartitioned; the materialization event records when it was taken.

## "Is this done?" is a question for Dagster, not for the data it produced

A resumable loader asking "does the output reach back far enough" stalls on every subject the provider
has nothing for: two rounds rewrote the same 139,7xx rows while progress sat still. Materialized means
"we asked and stored whatever came back, including nothing" —
`instance.get_materialized_partitions(asset_key)`. Count partitions materialized, not rows that look
right. **Caveat:** runs older than 90 days are pruned with their events — see
[dagster-native.md](dagster-native.md#dagster-state-has-a-retention-period).

**Partition metadata from a `single_run` range is the run's, not the partition's.** Every partition of
a four-day FX retry read `rows=82`, including a Sunday with no rates. Find empty days by counting the
table per date.

## Do not map a many-to-one relation with a dict comprehension

`{symbol: code for code, symbol in scopes}` keeps the last code per symbol: 62 scopes over 53 symbols
(`EEM` and `IVV` back three each), nine scopes silently got nothing, and the only trace was
`answered=52` beside `empty=0`. Make counters count the thing you care about (scopes, not symbols).

## Do not write an artifact only your own loader can read

An empty partition written as `pa.table({})` has zero columns; DuckDB refuses it
(`Need at least one non-root column in the file`).

## Do not believe a fixture that cannot fail

Tests passed for the wrong reason: too short to reach the window they asserted, no zero close while
testing the zero-close branch, "the previous bar" indistinguishable from "a one-day lookback". When a
guard distinguishes candidate rules, the fixture must make them disagree — and a mutation harness must
report a no-op as loudly as a miss.

## Do not build a schedule or sensor context without `with` in a test

`dg.build_schedule_context(instance=…)` and `dg.build_sensor_context(instance=…)` bind a global
definitions state to the test instance. Called without `with`, it outlives the instance, and a
LATER test file fails loading definitions with "Attempted to resolve undefined DagsterInstance
weakref". The failing test has nothing wrong with it. Met twice: 2026-10-04 (the ledger's removal)
and 2026-11-21 (the macro lane, 58 failures in other files, every file passing alone). Write
`with dg.build_schedule_context(...) as context:`.

## Do not look for a log line in a run result

`ExecuteInProcessResult.all_events` holds Dagster events, not log messages, so a test asserting
that a secret never reaches the logs passes whatever the code logs. Read
`instance.all_logs(result.run_id)` and its `user_message`s, inside the instance's `with`. Found by
mutation on the macro lane's redaction (2026-11-21).

## Do not assume static typing will save you

openbb routes are `(symbol, start_date, end_date, provider, **kwargs)`: a misspelled keyword binds and
silently uses the default. mypy cannot see it (and crashes on openbb's generated package); what catches
it is behavioural — the window filter's count moves.

## Do not enumerate a growing table with an aggregate

`security_return` listed "securities with bars" as a `group by` over `market.price_bar` — O(rows), and
the per-security history lane adds rows every night. It answered inside `ingest_rw`'s 120 s
`statement_timeout` through 2026-09-20 and was cancelled at 126 s two nights running before a single
return was computed. **The semi-join is not the fix**: `where exists (...)` is flattened by the
planner into a Parallel Hash Semi Join over every partition, measured at a 110 s bound. A
`LATERAL (... LIMIT 1)` cannot be flattened, so it stays one index probe per entity — and bounding it
by the window the caller READS prunes the partitions it never reads: 11,760 securities in 26 s, flat
in history depth. The window must be the read's own value, passed once to both queries, because then
leaving out an entity with no bar in it changes the pages and nothing else — proven on production
over a sixteenth of the universe, 733 securities in the same positions, 0 differing.

## Do not call `add_output_metadata` from code that runs once per partition

It may be called ONCE per output. An I/O manager's per-partition writer that calls it works for a
single partition and raises `DagsterInvalidMetadata: Tried to add metadata for key(s) that already
have metadata` on the SECOND partition of a range — which is how all 66 bounded runs of
`nightly_prices` failed from 2026-09-19 to 09-22 while every single-partition test passed. Tally
per partition and emit once at the end; Dagster replicates the one dict onto every partition's
materialization, so per-partition metadata is not expressible this way at all. Verified live: 67 of
67 runs failed on 09-22, 100 of 100 succeeded on 09-23.

## Do not let two code paths write rows for one key

`dedupe_by` keeps the LAST row per conflict key, so when two writers emit a row for the same key,
the ORDER of the appends decides which one lands — and nothing reports that a decision was made.
`security_symbology` appended the local rung's `symbol/hit` and then `plan_symbols`' own
`symbol/miss` for the same `(security_id, scheme, provider)`; `plan_symbols` could not see the local
rung, so the miss came last and won. After the first full drain: 0 symbol hits, 759 misses on
securities that had just been given a symbol. Put the decision in ONE function that sees every
source, and test it with a fixture where the sources DISAGREE — while they agree, both orders pass.

## Do not derive a rotation's position from the size of what it rotates over

`start = (day * SWEEP_SLICE) % len(keys)` is stateless and advances one slice a night — while the
grid never changes size. Adding ONE key re-maps every future slice, because `day * 2500 mod N` and
`day * 2500 mod (N+1)` are unrelated. Measured 2026-09-25: the grid went from 12,267 to 12,268 keys
and that night swept [2300, 4800), all of it swept on the two nights before, while 6,056 securities
sat 8-14 days stale. Anchor on a KEY instead: dynamic partitions are listed in insertion order, so
growth appends and never moves one. `nightly_prices` stamps the night's last key on every run it
launches and the next tick resumes after it, excluding its own night so a retried tick is
idempotent. **Its tests needed a growing grid to mean anything**: over a constant grid the date rule
lands on exactly the same keys, and two guards passed with their rule deleted until the fixtures
grew between nights.

## Do not leave queue order to whichever schedule ticked first

At a shared tick every queued run waits in creation order, so a 20-second lane can sit behind a
hundred runs of a long one that happened to be created a moment earlier: `daily_indices` waited
6,185 s on 2026-09-23 and `daily_fx` 6,069 s on 09-24, and on 09-25 neither waited. Give short lanes
`dagster/priority` through the job's `run_tags`; `QueuedRunCoordinator` sorts by it before checking
pools, so the short lane is first in line when the pool frees and waits at most one long run.

## Do not scope a check on a partitioned asset to the run's partition

In Dagster 1.13 a check on a partitioned asset records ONE result for the whole asset. It is
unpartitioned unless declared with a preview `partitions_def`, and even then it records a partition
only for a single-partition step. So a check that answered for `context.partition_key` reported
whichever partition ran last: the directory's "did the walk finish" check passed the moment any
other query finished, hiding a stalled one. Answer for the whole grid on every evaluation, and test
it by running the check inside a real partitioned `dg.materialize` — `build_asset_check_context`
takes no partition key, so a unit-level call cannot show the defect. The same fact rules out
`any_checks_match(check_failed())` as a per-partition retry trigger: its status is the grid's, so one
failure matches every partition.

## Do not let a whole-grid check run with every run of its asset

Dagster adds an asset's checks to every run that materialises it. A check that reads a seventh of a
grid's archives is meant for once a day, and a backfill of 400 runs evaluated it 400 times: 47 s each
beside 11 s of the asset's own work, all on the one `sql` slot (EDINET, 2026-12-25). A run with a
partition tag takes the day's verdict where there is one (`edinet/checks.py`, `todays_verdict`), and
the check's own daily job always judges. **Rank steps by total hours held, checks included**, before
blaming the pool.

## Do not read documents one at a time while holding the `sql` slot

A PDF lane's stage 2 is one core reading documents, with a write between them. `lib/readers.in_order`
reads two at a time and hands them back in order, so what is written does not change. Measured on 24
CNINFO reports on a busy node: 75 s one at a time, 52 s two at a time. **And profile the reader first:**
the CNINFO one placed every character of the same ninety pages twice, once per table form, for the
reports that needed the second. **And measure a saving on a random draw:** 16 reports taken from one
end of the grid said 43%, 300 drawn at random said 16%.

## Do not put several provider questions in one run that can partly fail

A run that succeeds marks EVERY partition it covers as materialized, whatever it did for each. With
four directory queries a run, a refusal in the second left the third and fourth unasked and claimed:
a new query read as walked with nothing stored, and a monthly refresh read as done while the file
still held last month's walk. Run one question per run (`multi_run(1)`), and FAIL a run that fetched
nothing — failing loses nothing when there is nothing to file, and it leaves the partition's last
materialization where it was, so freshness reports the age of the data rather than of the attempt.
Wait out a refusal before giving up (the same page, after a cool-down): the provider's minute is
ordinary, not a fault.

## Do not refresh through a cache that is keyed on the request

http-cache keeps an OpenFIGI 200 for 90 days keyed on the request body, and a monthly re-walk of a
directory sends exactly last month's bodies: page one has no cursor and every later cursor follows
from it. So the "refresh" would have been served the previous walk, page for page, for three
months, with every run reporting a fresh one. A question whose answer changes over time and is
asked again on purpose must bypass the cache (`X-Muffin-Cache-Bypass`, which also stores the fresh
answer over the old). A bypassed request is never handed a stale entry either: nginx serves stale
only for an expired lookup, and a bypass makes none.

## Do not judge what stage 1 fetched before stage 2 has filed it

`venue_listing_absence` marks a directory line when the latest finished walk able to see it did not
return it, judged by the `last_seen_at` that stage 2 stamps from each page. For the hour after a
monthly refresh, every walk is finished in raw and not yet filed: its lines still carry last
month's sighting, so judging it marks every line it returned. A stage-3 asset that reads stage-1
facts must ask whether stage 2 has applied them, per partition. The event log answers without a
clock: `instance.fetch_materializations(AssetRecordsFilter(asset_key, asset_partitions=[key]),
limit=1)` for both assets, and the walk is filed when the stage-2 storage id is the larger. A
re-walk moves the raw id past the filing again until stage 2 runs. Pass a walk that is not filed as
unfinished, and name it.

## Do not let the writer's last-wins dedupe choose between two sightings

`US.common` and `US.arca` both return a US line, and a run filing both hands `postgres_io` two rows
for one FIGI, of which `dedupe_by` keeps the LAST. `rows_per_partition` sorts by key, so which copy
is last is an accident of naming; when it is the older one, the newer sighting is lost and the
capped walk looks as if it had not returned a line it did. Keep the newer copy explicitly before
returning, count the duplicates, and test both fetch orders: one of the two always puts the older
copy last, so a single order can pass a rule that keeps the last row.

## Do not extend a history from its newest date alone

A watermark says how far one question got, and it means nothing for a different question.
`raw_price_history` asks with `coalesce(provider symbol, ticker)`, so a security moves from its OTC
ticker line to its home line when symbology adopts one. The extension read the newest stored date,
asked the new symbol from there, and merged. On 2026-10-04, 69 partitions held years of `GELYF` in
dollars followed by days of `0175.HK`, and every return across the switch was wrong. Store the
question beside the answer (`asked_symbol` is a context column for exactly this). Give no watermark
to a partition holding a row asked differently: that makes it a full load, which replaces the file.

## Do not let an upsert-only stage 2 keep what a replaced raw file dropped

Stage 1 replaced the file, but stage 2 only ever upserted. So the old listing's bars on days the new
one did not trade survived in `price_bar`: 5,097 bars across 95 securities, Hong Kong lines carrying
OTC dollar bars on HK holidays. Within the range a raw file covers, the table must mirror it:
retract what raw lacks. Count every raw row, because a refused NaN close still says the day exists,
and never retract for a subject with no raw rows. Outside the range raw says nothing. A provider that
stopped returning old years (AREN's continue straight into its raw history) is no reason to delete
them.

## Do not re-ask a scattered set in one tick

Dagster batches only CONTIGUOUS partition keys. Both backfill policies split a requested set into key
ranges and give each range at least one run (`_build_run_requests_with_backfill_policy`, via
`get_partition_key_ranges`), and dynamic keys sit in insertion order. So a batch size says nothing
about a scattered set. The first 03:00 re-ask of 255 dead symbols (2026-10-06) went out as 254 runs
under `multi_run(200)`, each holding the `sql` pool ~23 s, from 03:02 to 05:14.

A TTL makes it worse: a bulk event becomes a synchronised wave one TTL later. The first symbology
drain recorded 5,332 misses on one day, and a 30-day re-ask would have asked all of them at one
tick, about 46 hours of runs. Spread a periodic re-ask by subject: due when a stable hash of the id
(SHA-256, never Python's salted `hash()`) mod the cycle equals the day (`date.toordinal() % cycle`,
from the tick's evaluation time in UTC, not the day of the month). Measured on production's 6,104
open misses, that is at most 224 a day. Leave a small, urgent arm unspread: a dead symbol is
re-asked on the next tick.

## Do not let an upsert rewrite a row that did not change

`on conflict … do update set c = excluded.c` writes a new row version for every conflicting row,
changed or not. Stage 2 publishes each partition from its whole raw file, which is right, and the two
together rewrote ~11.6 M price bars a night for ~170 k changes. `price_bar` took 202.6 M updates
against 59.5 M inserts in 26 days, autovacuum swept every partition every night, and `written` (rows
sent) could not show it. `writers.upsert` now adds `where (stored_row.…) is distinct from
(excluded.…)` and reports `changed`, the statement's rowcount. The first night, 2026-10-07: `changed`
98,226 of 11.1 M rows sent, exactly the night's `n_tup_ins` plus `n_tup_upd`, and no autovacuum on
`price_bar` since.

- **It removes the write, not the read.** The step time fell only 13% (1,558 to 1,352 s), because
  stage 2 still reads, normalises and sends every row, and Postgres still probes the key for each.
- `is distinct from` counts null to value as a change, and needs every compared column to support
  equality: no `json`, `xml` or geometric column.
- Prove it with an identical second write that changes 0 row versions, and a mutation that drops the
  `where`.

## Do not ask a provider's preset range for a whole history

Yahoo's chart answers `range=max&interval=1d` at a coarser granularity than it was asked for, and
says so only in `meta.dataGranularity`. Measured from the node on 2026-10-10: AAPL `3mo` (169 points
since 1984), VOD.L `3mo`, NPN.JO `1mo`, AMRM.TA `1wk`. `period1=0` returned AAPL's 11,549 daily bars.
A quarterly close stored as a daily bar is wrong on every day but one, and it looks like a sparse
history. Ask a history by dates. Make stage 2 refuse a body whose stated granularity is not the one
asked for, and pin it with a captured `range=max` body (`yahoo_chart_aapl_max.body`).

## Do not replace a mechanism before asking what else it was doing

The openbb price lane's stored histories were split-adjusted, although an extension re-reads only a
week and Yahoo restates every earlier close after a split. Nothing did it on purpose. Each batch
shared one window, and one security with an old watermark dragged the whole batch's re-read back
months. The chart lane asks per security, which ended the accident, so the rule had to be written
down: a split dated on or after the stored full load reloads the history in the same run, and a
load 90 days old reloads at the next visit. Check the old behaviour against the provider on the
cases that exercise it, here five 2026 splits, before deciding a rule is unnecessary.

## Do not judge a change of unit by one step

A series quoted in a subunit can change unit for good (Tel Aviv from shekels to agorot on
2026-05-18, a 96.6x step) or for one session (six Johannesburg lines quoted in rand on 2025-01-10,
undone the next day). For one bar the two are identical. Over two years of `price_bar`, 35 of 96
steps above 5x were subunit-sized, and most were bounces. Look for the opposite step within a
horizon (`BOUNCE_HORIZON`, 10 bars): a bounce's bars are the odd ones out, and a change makes
everything before it the odd one out. Capture one of each as a fixture, so the two rules disagree.

## Do not give an input metadata on a multi-asset built from specs

`@dg.multi_asset(specs=…, ins=…)` requires each input to be one of the specs' deps, and then refuses
an `AssetIn` carrying anything but its key (`validate_can_coexist`, Dagster 1.13). So
`allow_missing_partitions` cannot be set there. The companies family's `company_facts` lives with
that: in its job, stage 1 writes a file for every partition of the run, so only a hand-launched
re-parse can meet a missing one. A single `@dg.asset` with `ins=` can still carry it.

## Do not keep a module-level list of specs in a defs module

`load_from_defs_folder` collects every module-level LIST whose members are all definitions
(`find_objects_in_module_of_types`), whatever its name. The list of `AssetSpec`s a multi-asset was
built from therefore defined each asset a second time: "Asset key security_profile is defined
multiple times". Keep such a sequence a tuple.

## Do not postpone annotations in a defs module

`from __future__ import annotations` turns `config: CompanyRun` into the string `'CompanyRun'`, and
Dagster cannot resolve it: "Error defining config. Original value passed: 'CompanyRun'". The same
applies to resource parameters. No family module uses it; library modules may.

## Do not call a library's parser in stage 2 before checking it is only a parser

edgartools' `Form4.parse_xml` was decision 9's Form 4 parser. Measured 2026-10-27 with every
connection refused, it fetches `data.sec.gov/submissions/CIK<owner>.json` for each reporting owner
(to decide whether to reverse the name), retries five times and raises. In stage 2 that is a provider
request per owner, outside the pool's pacing and the request counters, and a parse that fails when
SEC is slow. It also rewrote the values: "Ternus John" became "John Ternus", an empty date became the
footnote marker "[F2]". Run a third-party parser once with `socket.socket.connect` and
`socket.getaddrinfo` refusing, and compare its output with the provider's own fields, before it goes
in stage 2. Keep that refusal as a test of the parser you ship.

## Do not read a document order from a bulk file's row order

SEC's insider data sets list a filing's lines in no particular order (about half of 2026q1's out of
order) and its owners in no stable one. Each line carries a surrogate key (`NONDERIV_TRANS_SK`),
and sorted by it the lines matched the filing's XML in ten tables of ten. Owners carry none, so no
rule can recover "the first owner" from the file; both lanes take the lowest CIK. Check order
against the source document for a few filings, and pick the columns that carry it, before a key or a
"first" depends on it.

## Do not key a re-asking schedule's runs on the partition alone

Dagster launches a run key once per schedule. `sec_daily_index` keyed its runs `<schedule>:<day>`
and `sec_insider_datasets` `<schedule>:<quarter>`, so neither could ever ask a partition a second
time, whatever the first run left. A quarter SEC had not yet published would have been asked once;
a day a 503 stopped, never again. A schedule that re-asks puts the tick's date in the key
(`<schedule>:<tick day>:<partition>`), so a retried tick stays idempotent and the next tick can ask
again. A sensor advances its key with its cursor and does not have this problem.

## Do not let a materialised partition stand for a complete one

A run that stops on a refusal still materialises the partitions it covers, and a schedule that asks
only for a missing partition never returns to it. The Form 4 backfill of 2026-10-30 succeeded on all
89 runs and left seven days short, 1,443 filings unasked behind SEC 503s, which answered 200 when
asked again. Read the partition's own counters (`fetch_materializations` with
`asset_partitions=[key], limit=1`) and re-ask when they do not account for everything named. A check
that reads only the newest days sees such a gap for a week and then loses it.

## Do not let a floor visit be a fetch

A floor that requests width-aligned chunks of a grid requests a chunk whenever ANY filer in it is on
its floor day, which for a chunk of ~45 filers is about three days in four. If stage 1 then asks
the provider about every filer in the range, a 30-day floor costs the whole grid daily: measured
2026-11-22, `nse_filers_floor` ran 16-19 runs a day and `dart_filers_floor` would have spent an hour
of DART calls each morning. Stage 1 decides by the stored answer's age (`list_max_age_days`, one day
under the floor), as the SEC filer lane does, and plans a skipped filer's work from the stored
answer so nothing due is left unasked (muffin-ingest#197). Age only an answer: an absence, a gateway
page or a walk cut short is asked again at any age. And a grid a drain filled all at once comes due
all at once a floor later: read the stored ages before predicting the daily cost.

## Reading a table of figures

- **The first figure filed for a line is a column, not the line's value.** The SEC reader took the
  first in document order for years, and Aon, Abbott and 3M file their eliminations first: 3M's US
  sales were stored as 47 m of 3,404 m. Choose the column whose lines add up to its own total.
- **"Adds up" is weak evidence among many lines.** With fourteen figures, some part of them comes
  within half a percent of almost any total, and within a hundredth of a percent of many. An exact
  statement comes before a near one, then the split that accounts for more lines, and a near one
  never replaces a split that is already there (Intel lost its foundry to one).
- **A new answer for one metric must not move the others.** Splits are shared across an axis, so a
  revenue split newly found pulled assets, goodwill and capital expenditure off the complete ones
  they had. Let the others keep theirs and follow the new one only where they have none.
- **A split can add up and name every part wrongly.** Epiroc prints each region's sum on the line that
  names the next region. Reconciling cannot see it: read the printed page of a sample of what a change
  GAINS, and give each wrong shape you find a check over all of them.
- **Two concepts for one line are two figures.** Revenue from contracts beside total revenue shares
  one key, and the second was dropped. Keep it under its concept.

## Dependencies

- **Two kinds of openbb extension:** a *provider* supplies data (`openbb-yfinance`), a *router* supplies
  the namespace (`openbb-equity`). With providers alone the hub imports and every call dies on
  `'App' object has no attribute 'equity'`.
- **No dependency before a caller:** `pyrate-limiter` was declared and imported nowhere; a 136-line HTTP
  client had zero callers. Both were deleted.

## Shipping

- A roll restarts the code location and **kills in-flight runs**: `DefaultRunLauncher` starts each
  run as a `multiprocessing` child of the code server (`dagster/_grpc/server.py`, `StartRun`).
  `run_monitoring` (on since 2026-10-04) enforces `dagster/max_runtime` but cannot see a dead worker,
  because this launcher has no health check; the roll fails what it killed (muffin-deployment#387).
  Wait for long runs anyway: a killed run's work is lost.
- **Verify the first scheduled night, not only the backfill.** The 09-16 recovery backfills ran at
  noon over settled sessions at ~14 calls/min, and all passed. The first night at 00:00 UTC succeeded
  on every run and published half a price day (throttled at ~42 calls/min), 1 of 61 index scopes
  (NaN closes) and no FX (a stale cache body). Read the counters of the first scheduled run.
- **A backfill range must cover every missing partition.** One day left outside it (09-11) kept
  `security_return`'s `eager()` blocked; list missing partitions from Dagster before choosing the
  range.
- The roll is safe because `image_ingest` is the moving `:latest` tag everywhere it is set; pin it to a
  sha and the next deploy silently undoes a roll.
