# Developer notes

Explanations of non-obvious behaviour, past defects and the reasoning behind fixes, for developers working on this
project. Add a section when a fix needs more context than its commit message can carry. Deferred work belongs in
`pending-work/deferred-fixes-plan.md`, not here.

**Commit references.** The `offred-performance-optimisations` work was squashed by subsystem before merging; the
hashes below name those squashed commits. The unsquashed history, with each fix as its own commit, is on the
`offred-performance-optimisations` branch. Map:

| Squashed commit | Subject | Unsquashed commits |
| --- | --- | --- |
| `2ca82d2` | OFFRED columnstore compression and table configuration hooks | `c119790`, `f0e9d51`, `2b01ddb`, `d311e5f` (part) |
| `183f48c` | Cagg refresher service, with its pre-merge fixes and tests | `0e5cf97`, `aad11e5`, `b2d5a4c`, `5ad04d9`, `d311e5f` (part), `21fc85f`, `5bd9368`, `fe94f8e`, `6b1f5cc` (part), `72a0625`, `a125409`, `bc06475`, `51808a7`, `26a6a63`, `6665a34`, `8382d7f`, `357b9b0` |
| `bd50099` | Load-scoped decompression limit; OFFRED timestamp rejection (since reverted) | `02a9637`, `f923466`, `802b9a0`, `6b1f5cc` (part) |
| `a0d6e91` | Recompression of reloaded chunks, in the refresher | `24dab09`, `77207cb`, `0f7b0aa`, `6201942`, `2d629c0`, `01c75fe` |
| `1f594dd` | OFFRED source file id; no truncated columns (also merged to `develop` as `842e48b`, PR #365) | `6995464` |
| `42543d8` | Missing `@classmethod`s (merged to `develop` via PR #366; not a commit of this branch) | `57456cf` |
| `009d9c6` | Per-dataset chunk budget for the recompression sweep | `e45a637` |
| `0d07add` | AC11A dataset test; dataset test coverage check | `16cd8e5`, `d8e839f` |
| `372fa2e` | Server-side keepalives; log before the source-file lock | none (made on the squashed branch) |
| `21574b3` | Revert of the OFFRED timestamp rejection and `Mission.launch_date` | none (made on the squashed branch) |

Contents:
1. [Cagg refresh windows split at non-bucket edges](#1-cagg-refresh-windows-split-at-non-bucket-edges)
2. [Bugs fixed outside the original scope of the `offred-performance-optimisations` overhaul](#2-bugs-fixed-outside-the-original-scope-of-the-offred-performance-optimisations-overhaul)

---

## 1. Cagg refresh windows split at non-bucket edges

**Status:** found in pre-merge review of the refresher, and fixed before merging, with tests (all in `183f48c`).
**Code:** `src/masschange/db/data/caggs.py`, `get_level_refresh_spans()` and `_floor_to_bucket()`.

### Background: what a refresh materialises

`CALL refresh_continuous_aggregate(cagg, start, end)` only materialises buckets that lie **entirely** inside
`[start, end)`. A bucket that straddles either edge of the window is left alone, and its invalidation stays in the cagg's
invalidation log until some later refresh covers the whole bucket.

The cagg refresher (`src/masschange/caggrefresher/main.py`) refreshes every aggregation level of a dataset over the
windows that ingest changed (from `_cagg_refresh_requests`). For each level, `get_level_refresh_spans()`:
1. pads each changed window by one bucket of that level at each end, so the buckets touching the change lie wholly
   inside the window;
2. merges overlapping windows;
3. splits any window that is too large into several pieces, one `refresh_continuous_aggregate()` call each. "Too large"
   means an estimated input row count above `_REFRESH_CHUNK_MAX_ROW_COUNT` (10M), or a duration above
   `max(_REFRESH_CHUNK_MIN_MAX_DURATION, _REFRESH_CHUNK_MAX_BUCKETS × bucket)`, i.e. `max(1 day, 2000 buckets)`.

The edges of the padded window don't need to be aligned: padding guarantees that every bucket that matters is inside.
The **internal** boundaries created by step 3 do need to be aligned. Each internal boundary is the end of one piece and
the start of the next, so any bucket straddling it lies wholly inside neither piece.

### The bug

Splitting was introduced with the refresher service, during development (15 Dec 2026). Pieces were equal fractions of the
window: piece *i* started at `span.begin + chunk_duration × i`. `span.begin` is a request bound minus one bucket, which
is arbitrary, so internal boundaries were almost never bucket edges.

Effect: every bucket straddling an internal boundary was silently never materialised. All caggs are
`materialized_only`, so the bucket was simply missing from query results. The caggs are hierarchical (each level reads
the one below), so every higher-level bucket computed from it was wrong too. No error was raised, and the invalidation
remained pending until a later refresh happened to cover the whole bucket.

Severity grew when a duration cap was added (16 Dec; `max(1 day, 2000 buckets)`). Until then splitting
was driven by the row estimate alone, which badly underestimates multi-series products: OFFRED holds ~10,000 series,
while the estimate assumes one row per `time_series_interval`. With the cap, any large request was split routinely,
including the full-span request made by `mango-ensure` after (re)creating caggs, and a merged backlog after the
refresher was down or a product was excluded during catch-up. Measured on a full-span OFFRED request (2018-05-22 →
2026-12-01): 3114 misaligned boundaries at level 1, 2690 at L2, 538 at L3, 107 at L4, 21 at L5 and 4 at L6. Per-file
windows (~4 h) are below the threshold and were never split, so ordinary ingest was unaffected.

Reproduction (TimescaleDB 2.31.2):

```sql
create table t_split(ts timestamptz not null, v float);
select create_hypertable('t_split','ts', chunk_time_interval=>interval '3 hours');
insert into t_split select g, 1 from generate_series('2026-01-01 00:00Z'::timestamptz,'2026-01-01 09:59Z','1 minute') g;
create materialized view t_split_c with (timescaledb.continuous) as
  select time_bucket('1 hour', ts) b, count(*) n from t_split group by 1 with no data;
call refresh_continuous_aggregate('t_split_c','2026-01-01 00:00Z','2026-01-01 04:30Z');
call refresh_continuous_aggregate('t_split_c','2026-01-01 04:30Z','2026-01-01 10:00Z');
select count(*) from t_split_c;  -- 9, not 10: the 04:00 bucket is missing
```

### The fix

Both parts are in `183f48c`.

**Snap internal boundaries to bucket edges.** Each internal boundary is now floored to a bucket edge with
`_floor_to_bucket()`, and each piece starts exactly where the previous one ended, so pieces stay contiguous. The first
piece still starts at the padded window's start and the last still ends at its end.

The alignment must use the same origin as the caggs' `time_bucket()`. Our caggs are created with
`time_bucket(INTERVAL '<n> SECOND', ts)` and no origin (see `get_continuous_aggregate_create_statements()`). For
intervals without a month component, TimescaleDB's default origin is **2000-01-03 00:00 UTC** (a Monday), not the Unix
epoch. This is `_TIMESCALEDB_BUCKET_ORIGIN`. The two origins are a whole number of days apart (10,959), so the
difference only matters for buckets that don't divide a day evenly. In our hierarchy that is every bucket from 4 m 10 s
up (250 s, 1250 s, 6250 s, ...), so with the Unix epoch they would all be misaligned.

**Cap the piece count at the bucket count.** This fixed a follow-on bug in the first part. Once boundaries are snapped, a piece can be no shorter than one
bucket. When the row estimate asked for more pieces than the window has buckets (possible for tiny buckets), the
zero-width guard pushed a boundary past the window's end and produced a span with `end < begin`. The piece count is now
capped at `floor(duration / bucket)`. As a result the guard (`chunk_end <= chunk_begin`) can no longer trigger. It is
kept as a safety net.

**Considered and not taken:** dropping the Python splitting and relying on TimescaleDB 2.31's own batching of large
manual refreshes, which is bucket-aligned. That would remove this class of bug, but it was not evaluated, and the
Python splitting also bounds how long each call runs and gives progress logs. Revisit if the splitting logic causes
trouble again.

### Interaction with per-pass limits

The refresher limits each dataset to `CAGG_REFRESH_MAX_SPAN_HOURS_PER_PASS` (default 6 h) of requested windows per pass.
`claim()` splits an oversized request at `begin + max_span`, which is not bucket-aligned either. This is safe, but only
eventually:
- Each pass pads its windows by one bucket per level, so at level 1 the bucket straddling the cut is wholly inside the
  first pass's window and is materialised from complete base data.
- At higher levels, the straddling bucket is computed in the first pass from a lower level not yet refreshed beyond the
  cut, so it is temporarily incomplete. The next pass refreshes the lower level across the cut. That logs an
  invalidation for the level above, and the next pass's padded window covers the bucket, so it is recomputed correctly.

Between passes, such buckets can be briefly stale. The across-passes test below verifies that the end state is
complete.

### Tests

- `BucketAlignmentTestCase` (pure logic): every internal boundary is aligned, for every level of ACC1A and
  OFFRED. **Limitation:** it checks alignment with `_floor_to_bucket()`, the same function and origin the implementation
  uses, so it cannot detect a wrong origin or a bucket definition that differs from the caggs'. It catches unsnapped
  boundaries only.
- `BucketAlignmentAgainstDatabaseTestCase`: checks split points against TimescaleDB itself.
  - ACC1A: reads each cagg's bucket definition from `_timescaledb_catalog.continuous_aggs_bucket_function`. It asserts
    the default origin and no offset or timezone, and that the width equals `get_cagg_bucket_interval()`. It then asserts
    `time_bucket(<stored width>, b) = b` for every split point.
  - OFFRED: the same `time_bucket()` check, using the width its caggs are created with.
  - If cagg creation ever gains an `origin`, offset, timezone or a month-based interval, this test fails, and
    `_floor_to_bucket()` must be changed to match.
- `LargeRefreshTestCase`: end-to-end through `CaggRefresher` on ACC1A, in two variants:
  - one pass, with the request split into many refresh calls at six of the nine levels;
  - several passes (five), with an unaligned per-pass span so that `claim()` cuts at non-edges too.

  Synthetic rows are inserted exactly at the points where an *unaligned* split would cut a bucket (found by spying on
  `_floor_to_bucket()`'s inputs). The test then asserts that every such bucket is materialised, the queue is drained, and
  a refresh over the whole data extent changes no cagg contents (an md5 digest of each level, not just row counts).
- Verified to be effective: with snapping removed, all six alignment-related tests fail. With a wrong origin (the Unix
  epoch), the four new tests fail while the two `BucketAlignmentTestCase` tests still pass.

The large-refresh tests lower the split thresholds (to 10 buckets / 10 minutes per call) by patching
`caggs._REFRESH_CHUNK_MAX_BUCKETS` and `_REFRESH_CHUNK_MIN_MAX_DURATION`. At the production thresholds, splitting most
levels needs months of data, and the tests would take hours (see the next point).

### Things to know when working near refreshes

- **Refresh cost grows with the window's bucket count, however sparse the data.** At ACC1A level 1 (0.5 s buckets),
  refreshing ~1 day of almost empty data took ~10 s. Keep this in mind for full-history refreshes after cagg
  regeneration, and when draining large invalidation backlogs.
- **Never use a NULL-bounded refresh to "check everything".** `refresh_continuous_aggregate(cagg, NULL, NULL)` runs up
  to now, and pays for every bucket between the data and now: ~45 s per test for sub-second buckets, far more in
  production. Bound the window to the data's extent, padded by one bucket per level (see `_refresh_whole_data_extent()`
  in `tests/caggrefresh/test_refresher.py`). The code itself never refreshes with NULL bounds
  (`_refresh_continuous_aggregate()`).
- **Session timezone must be UTC.** Refresh windows and DELETE bounds are computed from naive UTC timestamps in Python,
  and naive timestamps are COPYed into `timestamptz` columns. Pooled connections force `timezone=UTC` (`183f48c`). Keep
  that option if you change `db/conn.py`.

---

## 2. Bugs fixed outside the original scope of the `offred-performance-optimisations` overhaul

The pre-deployment fixes were scoped by `pending-work/offred-predeploy-punchlist.md` (items 1–14). The fixes below were found and
made along the way. They are listed here because they change behaviour that the punchlist does not mention. Most fix code
that was itself new in the overhaul, so in the squashed history each is part of the commit that introduced that code;
the Commit column names that commit.

### Cagg refresher

| Commit | Defect | Fix |
| --- | --- | --- |
| `183f48c` | psycopg2 raises `OperationalError` for resource limits (`temp_file_limit`, out of memory, disk full) and statement cancellation as well as for lost connections. All were treated as "database unavailable", which skipped `record_failure`, so a dataset failing that way was retried every pass, forever, and starved the datasets behind it. | Only connection loss (SQLSTATE class 08, no SQLSTATE, closed connection) and server shutdown (57P01-3) are re-raised; anything else records a failure and backs off (`_is_database_unavailable()`). |
| `183f48c` | `claim()` took every pending request of a dataset, and the refresher refreshed all levels over the whole merged backlog before moving on. A large backlog (OFFRED catch-up, or the full-span request after cagg regeneration) held back every other product's caggs for hours, and a crash mid-cascade discarded the whole claim. | Each pass claims the oldest requests within a span budget (`CAGG_REFRESH_MAX_SPAN_HOURS_PER_PASS`, default 6 h) and a count (1000), splitting an oversized request and leaving the remainder pending with its backoff state. Datasets take turns. See section 1 for the interaction with window splitting. |
| `183f48c` | `run(loop_forever=False)` slept and retried on any error, and only checked `loop_forever` after a successful pass, so a persistent error made the one-shot refresher (the CLI default, and the tests) loop forever. | One-shot runs re-raise; only the `--loop` service retries. |
| `183f48c` | The first version of the punchlist's LIKE-escaping fix (item 9) left the `_` separator between table name and cagg suffix unescaped in `get_extant_continuous_aggregates`. The pattern then also matched the caggs of a dataset whose table name extends this one by a character, which could trigger needless cagg regeneration that drops that dataset's caggs. | One shared, fully escaped pattern: `caggs.cagg_name_like_pattern()`. |

### Ingest

| Commit | Defect | Fix |
| --- | --- | --- |
| `183f48c` | Every ingest transaction enqueues a cagg refresh request, but only `mango-ensure` created `_cagg_refresh_requests`. The standalone ingest CLI and executor workers therefore failed every file against a database not yet ensured by the new code. | Ingest entry points (CLI, `IngestManager`) ensure the table. |
| `a0d6e91` | `_timescaledb_catalog.chunk` has no `schema_name`/`table_name` in TimescaleDB 2.31 (production's version), so post-reload chunk selection failed with `UndefinedColumn`. | Join the catalog on `relid` (`format('%I.%I', schema, name)::regclass`). |
| `a0d6e91` | The post-reload chunk-selection query ran outside its try/except, after the ingest transaction had committed. A failure there reported a successfully loaded file as failed and skipped `update_metadata`. | Selection made best-effort. Recompression has since moved out of ingest into the refresher (same commit), keeping the best-effort behaviour (`compression.recompress_reloaded_chunks()`). |
| `a0d6e91` | The 30 s `lock_timeout` was `SET LOCAL` in the `compress_chunk` transaction only. The `REINDEX` on its own autocommit connection could therefore wait indefinitely behind another worker's reload of the same chunk, blocking every later writer and index reader of that chunk. | Session-level `lock_timeout` for VACUUM/REINDEX, reset before the connection returns to the pool. Kept in `compression.recompress_chunk()`. |

### Recompression design changes (performance, beyond punchlist item 5)

- **`a0d6e91`: recompress once per chunk, in the refresher.** Ingest used to recompress, VACUUM and REINDEX every
  partially-compressed chunk it touched after **each file**. OFFRED files overlap in time and its chunks are 3 h, so one
  chunk was rebuilt once per file, on the ingest path. Recompression now lives in `db/data/compression.py`. The cagg
  refresher runs it after each successful refresh of a `RECOMPRESS_AFTER_RELOAD` product, once per partially-compressed
  chunk overlapping the claimed windows, under the per-dataset lock. It is still best-effort, with 30 s lock timeouts.
- **`a0d6e91`: periodic sweep for partially-compressed chunks.** That path can miss chunks: one skipped on a lock
  timeout, a refresher crash after `complete()`, or a reload while the product was excluded from refresh. When idle, at
  most every `CAGG_REFRESH_RECOMPRESS_SWEEP_MINUTES` (default 15; 0 disables), the refresher finds such chunks in the
  catalog and recompresses up to `CAGG_REFRESH_RECOMPRESS_SWEEP_MAX_CHUNKS` (default 20) of them per dataset. Chunks
  overlapping a pending refresh request are left to the refresh path.

### OFFRED source file identity (`1f594dd`)

Tracked in `pending-work/offred-source-file-id-bug.md` rather than in the punchlist.

- **Distinct files shared an id.** The OFFRED reader stored, as `source_file_name`, an abbreviation cut from fixed
  positions of the file name (`basename[7:29]` without underscores). It dropped the 4-digit field and the start and end
  times, so distinct files shared an id. A reload deletes rows by that id within the file's time window, so concurrent
  loads of same-id files duplicated rows, and a later load deleted an earlier file's rows. The positional cut also
  misbehaved when the variable-width first field was not 5 characters (the test fixtures have 6).
  - **Fix:** the id is the basename without its extension.
- **The reader truncated values.** Its derived string columns had fixed numpy widths: `source_file_name` 19,
  `pcf_name` 11, `unit` 4. Longer values were truncated silently, which merged distinct fields that agree in their first
  11 characters into one `pcf_name` series. This was the likely cause of the ~10× duplicates per key seen on dev.
  - **Fix:** those columns are sized to each file's values, so a value too long for its table column fails the COPY
    instead of being truncated.
  - **Still truncated:** `value_str` (23 characters). See the deferred plan.
- **The reload DELETE** now passes the id as a query parameter, and takes a transaction-scoped advisory lock per
  `(table, file id)`. Two loads of the same file can no longer interleave.
- **Historical rows keep the old ids** until the migration in `pending-work/deferred-fixes-plan.md` (item 1). Until
  then, reloading a historically-ingested OFFRED file duplicates its rows.

### Sessions of vanished clients (`372fa2e`)

- **Restarted OFFRED workers hung for 10+ minutes**, apparently in the cagg check (seen on the test database,
  2026-12-22). They were in fact waiting for the per-source-file reload lock, held by the previous workers' sessions.
  Those were still waiting (`ClientRead`) for `COPY` data from clients which had been stopped mid-load. The likely
  reason is that the containers' network went away before the server was told that the connections had closed.
  - **Fix:** `db/conn.py` sets server-side TCP keepalives (60s idle, then 6 probes 10s apart) on every connection, so
    the server should end such a session after ~2min, rolling back its load. The usual Linux default is over 2h.
    `client_connection_check_interval` does not help here: it only applies while a query is executing, not while the
    server waits for client data, and it cannot detect a client which vanished without closing its connection.
  - **Fix:** workers log `Replacing any existing data from ...` before waiting for the lock.
  - **Not tested:** the tests check that the settings take effect, but do not simulate a vanished client.
- **To diagnose a hang like this**, look for sessions with a non-empty `pg_blocking_pids(pid)` in `pg_stat_activity`. A
  blocker whose `backend_start` predates the restart, and whose client is gone, can be ended with
  `pg_terminate_backend(pid)`: the load is a single transaction, so it rolls back cleanly.

### Product definitions (`42543d8`)

- `TimeSeriesDataProduct.get_cagg_bucket_interval()` and the OFFRED override of `get_chunk_time_interval()` took `cls`
  but lacked `@classmethod`. They worked only when called on a product instance (as all current callers do) and raised
  `TypeError` when called on the class. The OFFRED override also replaced a classmethod in the base class with a plain
  method. Both are now classmethods, and `test_class_level_methods_are_callable_on_the_class` calls both on every
  time-series product class.

### Test suite

- **`183f48c`:** the end-to-end refresher test verified completeness with NULL-bounded refreshes, which took ~45 s of
  the suite's ~70 s (see section 1). It now refreshes over the data's extent instead. The full suite runs in ~35 s.
