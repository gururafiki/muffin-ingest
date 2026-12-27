---
name: dagster-pipeline-local-test
description:
  Use when running a muffin-ingest lane locally before shipping it — standing up Postgres for the
  pipeline, applying the committed migrations, materialising one partition of a tiny subset, and
  reading what it wrote. Also the way to find out what a database rebuilt from what is committed
  actually does, to prove one SQL change on the node when Docker here is wedged, to drive a
  branch's assets read-only against production before shipping them, and to gate a parser or
  reader change by diffing its output over the documents production already holds.
license: AGPL-3.0-or-later
metadata:
  author: muffin
  version: '1.0.0'
---

# Run a lane locally, on a tiny subset

Implementation stage 3: **a local run on a tiny subset, before the PR.** It is not a substitute for
the live run (stage 5) — it is what stops the live run being the first time real data moves through
the code.

**Postgres runs in DOCKER, never installed on the host.** `scripts/local_stack.sh` beside this file
does the whole database half; it takes `up`, `roles`, `fix`, `apply`, `down`.

## 1. A database, built the way a rebuild builds one

```bash
scripts/local_stack.sh up      # container + WAIT ON A REAL QUERY
scripts/local_stack.sh roles   # ONLY the roles the Supabase image itself creates
scripts/local_stack.sh apply   # muffin-deployment/stack/supabase/migrations/*.sql, in order
```

- **`pg_isready` and `psql -c 'select 1'` both lie during init** — postgres runs a TEMPORARY server
  on the same socket, so both succeed before the real one is up. Wait on a query against the real
  database; the script does.
- **`docker exec` needs `-i` when the SQL arrives on stdin and `< /dev/null` when it is in `-c`.**
  Both directions fail silently: without `-i` a heredoc runs nothing, and with `-i` inside a script
  that is itself on stdin, psql eats the rest of the script.
- **Never pass `--platform`** unless you mean it. Forcing `linux/amd64` on an arm64 daemon makes
  docker fetch an image it cannot run, and it looks like a hang, not an error.

`apply` stopping is a RESULT, not a broken harness. Measured 2026-09-19: without `ingest_rw` and
`metrics_ro` the **baseline itself** refuses (`role "metrics_ro" does not exist`), which is the
whole content of `docs/deferred/2026-09-19-a-rebuilt-database-has-no-ingest-or-metrics-role.md`.
`scripts/local_stack.sh fix` creates them.

## 2. Seed only what the ingest learns at runtime

Some control tables are populated by the pipeline, not by a migration — `market.currency` is the
documented one — so a fresh database has none and a lane asks about nothing **while reporting
success**. Seed a handful by hand:

```sql
insert into market.currency (code, name) values ('USD','US Dollar'),('EUR','Euro'),('GBP','Pound')
on conflict (code) do nothing;
```

**And some are authored reference data the baseline dropped, which is a defect rather than a
fixture.** Four found so far, all 0 locally: `data_source` (24 in production), `index_scope` (73),
`identifier_kind` (7) and `exchange` (59) — see
`docs/deferred/2026-09-19-a-rebuilt-database-has-no-reference-data.md`. Until that closes, seed the
rows the lane needs, and note **they carry NOT NULL `name` columns**, so a bare list of codes is
refused. Hitting the foreign key is the harness working:

```
ForeignKeyViolation: insert or update on table "fx_rate" violates "fx_rate_source_code_fkey"
DETAIL:  Key (source_code)=(yfinance) is not present in table "data_source".
```

## 3. Materialise one partition

```bash
cd projects/muffin-ingest
export DAGSTER_HOME=$PWD/../../deployments/local/dagster_home
export INGEST_DATABASE_URL="postgresql://postgres:muffin-local@localhost:55432/muffin"
export MUFFIN_RAW_ROOT=/tmp/muffin-raw            # default is /var/lib/muffin-ingest/raw

uv run dagster asset materialize --select heartbeat -m muffin_ingest_dagster.definitions
uv run dagster asset materialize --select raw_fx_spot --partition 2026-09-18 \
  --config-json '{"ops": {"raw_fx_spot": {"config": {"limit": 3}}}}' \
  -m muffin_ingest_dagster.definitions
uv run dagster asset materialize --select fx_rate --partition 2026-09-18 \
  -m muffin_ingest_dagster.definitions
```

- **`dagster asset materialize`, not `dg launch`** — in 1.13.22 `dg launch --help` prints six lines
  and does not take a config.
- **AND IT CANNOT RANGE A `multi_run` ASSET, which is most of them.** `--partition-range a...b`
  refuses outright:

  > Partition ranges with the CLI require all selected assets to have a `BackfillPolicy.single_run()`
  > policy. […] Assets without this policy would require creating a backfill with separate runs per
  > partition, which needs a running daemon process.

  One partition at a time works and is usually enough — but it exercises the SINGLE-PARTITION path,
  and the seam that breaks is the MAPPING one a range takes. Drive that from a short script with
  `dg.materialize(..., tags={"dagster/asset_partition_range_start": …, "…_end": …})`, the same way
  the tests do. **A stage-2 asset also needs its upstreams IN THE GRAPH as sources** — passing it
  alone fails with `Input asset "raw_figi_local_symbol" is not produced by any of the provided
  asset ops` — so pass every asset and narrow with `selection=`. Their raw files are already on
  disk, so this costs no provider request, which is the two-stage split being real.
- **The config key is the OP name**, which equals the asset name: `{"ops": {"<asset>": {"config":
  {...}}}}`. Every lane's `Config` carries a `limit` precisely so a local run is three subjects
  rather than twelve thousand.
- Run stage 1 and stage 2 as SEPARATE commands. That is the two-stage split being real: re-running
  stage 2 costs no provider request, and if it needs one, something has leaked upstream.
- It runs the asset in a subprocess exactly as production does, which is how the
  `PROMETHEUS_MULTIPROC_DIR` exporter defect was reproduced locally.

## 4. Read what it wrote — three places, not one

```bash
find "$MUFFIN_RAW_ROOT" -name '*.parquet'        # stage 1: one file per partition
docker exec -i -e PGPASSWORD=muffin-local muffin-local-pg psql -U postgres -d muffin -tAF'|' <<'SQL'
select as_of, count(*), string_agg(currency_code || '=' || round(usd_per_unit::numeric,4), ' ') 
  from market.fx_rate group by 1 order by 1;
SQL
```

1. **The counters in the run's metadata** — sum the outcome counters against `subjects`. A gap is a
   branch that forgot to count, not a quiet day.
2. **The Parquet file exists and is the right size.** A run that materialised a partition while
   writing nothing is the failure this whole design is about.
3. **The rows in Postgres, counted per date.** A `single_run` range attaches the RUN's metadata to
   every partition in it, so metadata cannot tell you which day is empty.

A successful run is not a correct one: the 2026-09-18 FX run above published EUR 1.1476, GBP 1.3358,
JPY 0.0064 USD per unit — plausible is the point, and a JPY near 1.0 would have been a units defect
the exit code could never show.

**And a counter is not a row count until you have compared them.** The first run of
`security_symbology` reported `symbols: 4, probes: 6` against 2 and 4 rows in the database: it was
counting what it ASSEMBLED, and the upsert collapsed the duplicates. Query the table.

**4. What the run did NOT reach.** A local run is a superuser against a database no resource has
ever written, so two live gates go unexercised: the `ingest_rw` grant and the RLS policy beside it
(independent gates — a correct grant hides a missing policy), and the provider's real rate limit
under production's other callers. Check the first with `has_table_privilege` and `rolbypassrls` on
the node; the second only the live run answers.

## 5. Tear it down

`scripts/local_stack.sh down`. Leave nothing running on the host.

## When Docker on this machine is wedged: prove the SQL on the node

Docker Desktop can hang with its backend running while its API answers nothing (`docker version`
times out). Read docker's own exit status, never `cmd | head`'s. Restarting it is the user's call.
The node can stand in for one SQL change. Run a throwaway Postgres, with the **production image** as
the client, sharing its network namespace:

```bash
docker run -d --name t-pg -e POSTGRES_PASSWORD=x postgres:17-alpine
until docker logs t-pg 2>&1 | grep -q "PostgreSQL init process complete"; do sleep 1; done
docker exec -i t-pg psql -U postgres -v ON_ERROR_STOP=1 --single-transaction < ddl.sql
docker run --rm -i --network container:t-pg --entrypoint python \
  ghcr.io/gururafiki/muffin-ingest:latest - < test.py
docker rm -fv t-pg; docker image rm postgres:17-alpine
```

- **`ddl.sql`** holds the table's own `create table` and partition block, cut from its migration by
  line range. Stub only the tables its foreign keys reference.
- **`test.py` embeds the branch's module source** and execs it into a registered module
  (`types.ModuleType` plus `sys.modules`; `@dataclass` under postponed annotations looks the module
  up). The code under test is the branch's, and psycopg is production's. That is what exercises the
  real binding, such as `%s::uuid[]` from a Python list, which no fake reaches.
- **Remove the container with `-v`.** `postgres:17-alpine` declares `VOLUME`, so `docker rm -f` alone
  leaves its data directory behind as an anonymous volume. 84 of them (6 GB) had piled up on the
  node's `/mnt/data` by 2026-11-01; `maintenance.yml prune-volumes` reclaims any that remain.
- **Mutate by rebinding the SQL constant** (`mod.SQL = mutated`), since the function reads it from its
  module globals. Assert that each mutation changed the string, and run each variant in a transaction
  you roll back.
- **Measure cost separately, on production, as the lane's role.** Run from the code-location container
  (`INGEST_DATABASE_URL`). Use `explain (analyze)` of the real statement, with inputs chosen so it
  changes nothing, inside a transaction you roll back. **Bound what you load into that container:**
  its memory limit is shared with the gRPC server and every run. A probe that loaded ~50M dates there
  was OOM-killed on 2026-10-04; the kernel picked the probe, and could as well have picked a run.
  Batch, and watch the RSS.

## Run a lane end to end on the node, writing, as the worker

When local Docker is wedged and the question is "does this branch's lane run, and what does it
write?", build the database the way CI does and run the lane against it, writing. Done 2026-10-13
for the companies family (muffin-ingest#110): five companies, three jobs, sixteen Yahoo requests.

1. **Sync** muffin-deployment's `stack/supabase/migrations-legacy/` and `migrations/`, and this
   checkout's `libs/muffin-ingest-lib/src/` and `projects/muffin-ingest/src/`, to a directory on the
   node with `rsync`.
2. **Build the database as CI's `migrations` job does:** `postgres:17-alpine`, the roles `anon`,
   `authenticated` and `service_role`, every legacy migration, then every migration after the
   baseline (`grep -v _baseline`), each `--single-transaction -v ON_ERROR_STOP=1`. Wait on a real
   query first, not `pg_isready`.
3. **Seed what the ingest learns at runtime.** `market.currency` holds only what a migration seeds
   (`GBX`), so add the codes the lane will meet. Add the subjects: `market.security` rows (`name`,
   `security_type_code` are required) and their `market.security_provider_symbol` rows.
4. **Connect as the worker.** `ingest_rw` exists with its 120 s timeout and no login; give it one
   (`alter role ingest_rw login password …`). The run then needs every grant production needs, so a
   missing one fails here instead of passing under a superuser.
5. **Run the production image** with `--network container:<pg>`, `PYTHONPATH` set to the synced
   sources, `INGEST_DATABASE_URL` the worker, `MUFFIN_RAW_ROOT` a writable directory and a memory
   limit. Without `HTTP_CACHE_URL` the providers are asked directly; set it only where the cache
   already has the location the lane needs.
6. **Drive the assets with `dg.materialize`**, explicit resources (`Postgres()`, `ParquetIOManager`,
   `RawStore`, `PostgresIOManager`) and the two range tags, so the multi-partition seam is the one
   exercised. Print each asset's metadata and each check, then read the rows with `psql`. Run it a
   second time: a lane that extends or rotates should ask nothing and change nothing.
7. **Tear down** the container and the directory. Raw files the image wrote are not yours to delete
   without `sudo`.

## Drive a branch read-only against production

The question a fixture cannot answer is "what would this branch do to the REAL data?". Measured
2026-10-10, before muffin-ingest#104 shipped, this found the first night's retractions (6 ALG.KW and
9 AMRM.TA holiday-filler bars, checked against the table and kept) and London bars losing their
wrong `EUR` until `GBX` existed.

```bash
cp scripts/example_price_harness.py /tmp/my_harness.py   # change the symbols and the assets
scripts/branch_on_node.sh /tmp/my_harness.py
```

- **What it is.** The harness runs in a throwaway container from the image the code location runs,
  in its network namespace, with this checkout's `muffin_ingest` and `muffin_ingest_dagster` first on
  `PYTHONPATH`. It reaches the real provider through http-cache, production's subjects and control
  tables, and production's psycopg against real tables.
- **What it writes: nothing.** `readonly.SafePostgres` intercepts every insert, update and delete,
  and its connection is read-only besides. `readonly.Capture` takes stage 2's rows, so compare them
  with the table yourself. An intercepted retraction counts 0, so count what it would have removed
  from that comparison.
- **What it cannot reach:** write grants and RLS (it never writes), the daemon and the scheduler,
  and the memory of a full night's run width (the container gets 1 GB).
- **It does ask the provider**, once per subject. Keep it to a handful, and never run it inside the
  00:00 UTC lanes.
- **Never inside the code-location container**: its memory limit is shared with the gRPC server
  and every run. The secrets pass through the docker CLI's environment, never its arguments, and
  are never printed: the database and cache URLs, plus the provider keys and User-Agent the code
  location holds (`FRED_API_KEY`, `OPENFIGI_API_KEY`, `DART_API_KEY`, `MUFFIN_USER_AGENT`).
- **To check the SQL itself, `EXPLAIN` it.** A read-only transaction plans a DML statement without
  running it, so recording what the writers build (a cursor whose `execute` appends) and running
  `explain <sql>` with the same parameters checks syntax, types and column names against the real
  table. Used for the macro lane's upsert and windowed retraction on 2026-11-21.
- **A parity that counts what stage 2 WOULD write** is the comparison worth having: stage 1 for
  real into a temporary directory, then the library's own parse over those files against the
  table, reporting insert, change, unchanged and would-retract per subject. That is how the macro
  lane was shown to match the edge on 2,146 of 2,147 points before it shipped.

## Gate a reader change over the documents production holds

A parser fix is written from the documents it fails on, and a rule written that way is too broad
until the documents it already reads have been read again. Every CNINFO reader change was gated
this way (muffin-ingest#183, #196, #199, and the older forms of 2026-11-26). #196's gate found two
golden reports a new prose rule cut short, which no fixture could have shown.

```bash
cp scripts/example_cninfo_gate.py /tmp/my_gate.py      # change the glob and the reader call
scripts/gate_reader.sh /tmp/my_gate.py /tmp/claude-cngate/pdf /tmp/claude-oldcn/pdf
ssh muffin 'cat /tmp/claude-gate/DONE; wc -l /tmp/claude-gate/out/*.jsonl'
ssh muffin 'python3 /tmp/claude-gate/gate_compare.py /tmp/claude-gate/out --quiet pdf'
```

- **The set is three groups, each its own directory on the node:** the golden set (a few hundred
  documents the current reader reads, which must come out identical), the cases the change is for
  (which must change, and each change must be read), and the documents it was written against.
  Fetch a missing one through http-cache from the node, not from here.
- **The base is the RUNNING image's library**, so roll anything merged first or the gate reports it
  as yours. The two runs are parallel throwaway containers with no network, detached on the node.
- **Read every LOST and every CHANGED line**, not the count: a changed value with unchanged facts
  counts is a column read differently. **Read the GAINED member names by eye too**: a gain can be a
  business line filed as a region, or two label columns joined into one name (E38477's
  `デジタルコンサルティング事業APAC`, 2026-12-13). And check any company a comment or note names
  against the filer's name in `market.security`: three CNINFO comments once named the wrong
  company, and on 2026-12-13 E02978 was about to be called by its new name, which the database
  does not hold. Then gate once more after each rule you add for what the
  gate found, because a fix for one loss can cost another.
- **Leave the set on the node** until the change has rolled. Deleting it means fetching it again,
  and most of a CNINFO set misses the cache and goes to the provider.


### The note readers (EDINET, ESEF): every held report, both sides at once

The note readers read every report from raw, which already holds all of them (29,688 on
2026-12-12), so the gate needs no document set: `scripts/note_gate.sh` runs the whole archive.

```bash
scripts/note_gate.sh nordic /tmp/patch.py esef      # name, optional rule patch, optional lanes
ssh muffin 'cat /tmp/claude-gate/nordic/DONE'
ssh muffin 'python3 /tmp/claude-gate/nordic/note_gate_classify.py /tmp/claude-gate/nordic esef'
```

- **The vocabulary is part of the change.** Rules live in `market.segment_note_rule`, so the
  runner snapshots production's (`note_snapshot.py`, read-only, in the code location's network) for
  the base. A branch that changes rows passes a patch script that writes the new side's vocabulary
  from that snapshot, applying exactly the migration's change.
- **Shards and time:** three containers a side, `n % 3` over the files, both sides at once, about
  50 minutes for the whole archive and 10 for ESEF alone. Six containers fill the node's four
  cores, so run nothing else heavy beside them. **Nine (2026-12-13) were too many:** the hourly
  `muffin-universe` sample hit its 300 s bound and the segment spine took 482 s against ~130 s, and
  `muffin-cron-headroom` then fired for the next 24 hours, while anon reads in market-verify timed
  out. Run a CNINFO gate after a note gate, not beside it.
- **A base from an earlier gate is reusable only once it is proven equal to the running reader.**
  On 2026-12-13 `gsr2`'s EDINET output stood in for the base after 2,235 reports compared
  identical, which halved the containers. Check a sample first; a reader rolled since that gate
  makes the base wrong.
- **Read the classifier's LOST list and every example**, then `note_gate_diff.py` on each report it
  names. Symlink `base.jsonl` and `new.jsonl` to `gate_base.jsonl` and `gate_new.jsonl` first. On
  2026-12-12 the first Nordic gate lost Heineken's, Bilia's and NCC's splits and misdated AFRY's
  EBIT, every unit test green. Each had its own cause, and each became a rule with a test.
- **Count keys holding two values in one report, on both sides.** `note_gate_classify.py` prints
  them; a reader that is not built on `segment_note` needs its own count (Taiwan's `mops_note`
  gate). Two values under one key is always a misread, and the writer keeps the last: Taiwan's
  first gate found 21 of 171 reports filing segment profit under the revenue key (2026-12-19), with
  every split present and wrong.
- **`renamed` is not lost, `gone` may be.** A fact whose key left while the report still reads its
  metric and value is counted `renamed`: a region repeated under two groups becomes
  `<group><region>` once a split table's halves are joined, and a flow once dated at an instant
  moves to its year. On 2026-12-19, 849 facts left one gate and 832 were renamed; the 17 `gone`
  were a total (「セグメント計」) no longer stored as a member. Read every `gone` example.
- **A gate per rule, each against the one before**, when one branch carries several: the base of
  the next gate is the previous gate's `new.jsonl`, so each rule's own changes are counted apart
  and only the new side runs (six shards, ~25 minutes for 28,712 EDINET reports).
- **Read what left, by value, while the gate still runs**: `note_gate_early.py <gate dir> [base]`
  takes a second and works on a half-written new side. On 2026-12-23 the headline read "gained 173,
  lost 0" for four versions of one change, and three of them dropped or unplaced figures. A targeted
  re-read of the ~30 reports it names takes seconds against the gate's 20-40 minutes, but must write
  the gate's own row format (values as rounded floats), or nothing compares equal.
- **READ THE GAINS, NOT ONLY THE LOSSES.** A gained split that adds up can still name every part wrongly:
  Epiroc prints each region's sum on the line that names the next region, and it sat among the gains of
  eight comparisons (2026-12-25). `note_gate_shifted.py <base> <new> <raw_esef_filings dir>` finds that
  shape. Prove it fires on a reading known to be wrong before believing an empty list, and read new
  splits with ONE member: that is how Hikma's `Core results`, 100% of its revenue, was found.
- **Run mutations only over a clean run that passes**, or one broken test "catches" every mutant.
- **A year move is judged by the filer's other reports**: `note_gate_classify.py` counts the new
  dates another report states with the same member, metric and value, against the old ones.
- **Counts of splits gained and lost are not the verdict; the dating is.** A change of period type
  (a flow once stored at an instant) reads as a fact gone and another added, so run
  `note_gate_dating.py` too. It pairs them and judges each date the same way. On 2026-12-12 a gate
  reading 1 gained and 1 lost hid 5,317 re-dated facts, 52 of them dated by a coincidence of value.
- **One report through both sides:** run `note_gate.py`'s reader on a single file in the same kind
  of container, or wrap a reader function to print a line's members, adjustments and hits. That
  is how AFRY's tie between its EBIT and an unrelated contract-asset figure was seen.
- **Which line won, and why:** subclass `segment_note._Match` so its `__init__` prints the line's
  label, its anchor's concept and value, and `reconciles`, `labelled` and `derived`, then assign the
  subclass to `sn._Match` before reading. On 2026-12-13 this showed every competing line in
  minutes and corrected a ranking rule three times: label first undid the Mondi rule (45 ESEF
  reports); label before tag served E02643's trading volume over `RevenueIFRS`; and Europe's label
  rule also reads totals, so the label could not decide there at all. **A rule right for one
  regulator's vocabulary is gated per lane, because the vocabularies differ.**

### China's reader, on this machine

`cninfo_gate_here.py` reads stored reports with the branch's library and production's, side by side:

```bash
# The reader is several files, so take production's whole library.
git worktree add /tmp/prod origin/main
python scripts/cninfo_gate_here.py list.csv /tmp/gate <branch>/libs/muffin-ingest-lib/src \
  /tmp/prod/libs/muffin-ingest-lib/src 4
```

160 reports take about a minute, so 4,000 take half an hour. **Do not run readers on the node between
00:00 and 03:00 UTC:** six containers there took the price night's runs from ~90 to 167-192 seconds.

- **Compare each split with the revenue the report states** (`revenue`, believed where `is_key`), not only
  with the other version. The share of splits at 0.6 to 1.02 of it is the number to watch.
- **Read every split that is lost, and where its yardstick came from.** Two companies were ruled out by a
  chart and a unit read wrongly; the other 47 lost splits were wrong ones.
- `raw` holds the figures before the last rules, so a change to those needs no second read.

### The XBRL segment parser

`facets/segments.py` reads SEC, Korean and Indian instances. Raw holds SEC's whole history since
December 2026, so a change is gated over all of it, on this machine:

```bash
cd .agents/skills/dagster-pipeline-local-test/scripts
ssh muffin 'docker exec -i $(docker ps -qf name=muffin_muffin-ingest) python - sec' \
  < xbrl_vocabulary.py > /tmp/vocabulary.json            # add proposed fallback concepts to "proposed"
git show origin/main:libs/muffin-ingest-lib/src/muffin_ingest/facets/segments.py > /tmp/old.py
nohup ./xbrl_gate.sh ../../../../libs/muffin-ingest-lib /tmp/old.py /tmp/vocabulary.json /tmp/gate1 &
python3 xbrl_gate_read.py /tmp/gate1                      # while it runs, and after
```

It takes about 45 minutes, against more than three hours beside production's runs on the node. With
other work on this machine, `SHARDS=3`. `xbrl_gate_splits.py <out dir>` then counts what happened to
the splits a reader is shown (`revenue over -> adds up`), and with a kind it prints examples.
`xbrl_gate_dart.sh` does the same for Korea (4.5 GB, one process, resumes), with `xbrl_vocabulary.py
dart`. `nse` holds 7,812 documents: gate it on the node in a container with the branch's library on
`PYTHONPATH`. The vocabularies differ, so gate each regulator a change can touch.

- **Read the list of splits that lost a line, not the counts.** On 2026-12-24 the first gate said
  "gained 394, lost 1", and its list held four defects: GE's products as a chance mix of lines and
  a subtotal, IBM's and PepsiCo's the same, Intel without its foundry, and Churchill Downs' capital
  expenditure cut by a revenue split it had begun to follow. Five rounds emptied the list.
- **Try each round on the companies the last one changed** (a few hundred files, five minutes)
  before the whole archive again.
- **"Value lost" can be our own sum.** A cross-tab is summed both ways, and a sum that no longer
  places is dropped. Ask the filing whether it states the figure flat before calling it a loss.
- **Re-queue exactly the documents the gate lists**, plus every one read since the gate began, by
  accession in a one-shot. SEC's parser version stays: a bump makes 150,000 filings due.

### The SEC company-facts reader

`facets/sec_facts.py` turns SEC's company facts into statements. `facts_gate.sh` reads a sample of
filers with the running image's library and with this checkout's, over production's stored answers and
calendars, and `facts_gate_compare.py` holds every changed figure against Yahoo's for the year:

```bash
mkdir /tmp/facts && cp my_ciks.txt /tmp/facts/sample.txt       # every filer a rule touches, plus ~250 others
.agents/skills/dagster-pipeline-local-test/scripts/facts_gate.sh /tmp/facts   # 611 filers: two minutes
python3 .agents/skills/dagster-pipeline-local-test/scripts/facts_gate_compare.py /tmp/facts
```

- **Open the `worse` examples before counting the `better` ones.** On 2026-12-27 a depreciation rule was 95
  better and 47 worse, and one of the 47 was 700 times too large. It was dropped; the two rules beside it
  were 133 to 1 and 44 to 0.
- **After a re-read, list what moved AWAY from Yahoo's figures.** That list found both of those rules, and
  each was caused by a change that had put many more figures right.

### A reader of PDFs, and two checks from outside the report

- **`scripts/pdf_gate_both.py`** reads every stored Hong Kong report with two copies of the library, a
  company at a time, so it needs little disk and resumes (4,300 reports, about 70 minutes with two
  workers a side). `lost <out dir>` lists the reports where a value left, while it runs; `show <out dir>
  <accession>` prints every figure that differs.
- **`scripts/pdf_look.py`** shows one report from inside the reader: its splits by year, and for a label
  the tables holding it and what each reading of them gave.
- **`scripts/faults.py`** breaks one rule at a time in a copy of the library; every fault must be caught.
- **One comparison can judge two changes.** Compare production with both together, then read the
  reports that differ with each alone.
- **Keep harnesses here, not in a temporary folder.** A restart on 2026-12-26 emptied it, and the
  comparisons had to be written again.

`scripts/pdf_gate.py` reads every stored Hong Kong report with one copy of the library, and
`scripts/pdf_gate_checks.py` compares two such readings, then each report's year end with the day it
was published, and its revenue with Yahoo's and with the prior-year figure of the NEXT report. On this machine, 4,300 reports take about an hour with
six processes; pull the files eight companies at a time.

- **A split that adds up says nothing about the statement it is held to.** Dah Sing Financial,
  Guangzhou R&F and Huabao were read 1,000 times too small and Far East Horizon against one of its
  three revenue lines, and every split added up. The two outside checks found about 25 such companies
  in two minutes (2026-12-24).
- **A reference set chosen for the reader's misses holds few companies it reads well.** 452 reports
  passed a change that broke CK Hutchison and Bank of East Asia. Read everything held with both
  versions before shipping, and read each LOST and GONE line: most are corrections, and three rounds
  of it found eight companies that two reference sets had passed (2026-12-24).
- **A year end is checked against the publication date.** The shipped reader took the day a statement
  was signed, or a later contract's, in 51 of 4,323 reports, and every figure in them was right.
- **Run the checks while the reading goes on.** The first 200 reports had already shown all three
  defects of that change.
