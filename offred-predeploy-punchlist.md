# Punchlist: `offred-performance-optimisations` pre-deployment fixes

Self-contained handoff for planning and executing fixes in a Claude Code devcontainer. Everything needed is here; no
prior conversation is assumed.

## Context

- Repo: `https://github.com/nasa-jpl/mango-ingest`, branch `offred-performance-optimisations`, head `d311e5f`
  ("bugfixes" = the previously-applied `offred-predeploy-fixes.patch`, on top of `b4aac28`).
- Production (as of 2026-12-16): PostgreSQL 16.16 + TimescaleDB 2.31.2 (`timescale/timescaledb-ha:pg16.16-ts2.31.2`).
  OFFRED hypertables `public.gracefo_offred_00_gf1` / `_gf2`: 3-hour chunks, ~10,600 chunks each, compressed by hand
  (`segmentby = 'pcf_name, source_file_name'`, `orderby = '"timestamp" DESC'`), no columnstore policy. Each has 7 single
  (not int/float split) caggs `_f5l01`…`_f5l07`, `materialized_only`, hierarchical above f5l01, no refresh policies.
  ~1M pending hypertable invalidations per hypertable. Many non-OFFRED products share the database and code paths and
  must not be affected. Loader is currently disabled; this branch deploys next.
- Architecture introduced by the branch: ingest workers do DELETE + COPY + `enqueue_refresh()` (insert into
  `_cagg_refresh_requests`) in one transaction; a new `mango-cagg-refresher` service (`src/masschange/caggrefresher/main.py`)
  claims a dataset's requests under a per-dataset advisory lock, refreshes every cagg level in ascending order over the
  merged windows (`db/data/caggs.py: get_level_refresh_spans / refresh_dataset_windows`), then deletes the requests
  (`db/data/caggrefreshqueue.py: claim / complete / record_failure`).
- Review status: tests at the pre-branch baseline (`c119790^`) give 601 passed / 0 failed. Branch head: 12 failed.

### Verified facts (no need to re-check)

- In 2.31.2, `add_columnstore_policy` and `refresh_continuous_aggregate` are procedures (`CALL`); `compress_chunk` is a
  function. `refresh_continuous_aggregate(regclass, start, end, force bool, options jsonb)`.
- `_timescaledb_catalog.continuous_aggs_jobs_refresh_ranges` exists since 2.26.3 (`sql/updates/2.26.2--2.26.3.sql`) with
  columns `materialization_id, start_range, end_range, pid, job_id, created_at`. TimescaleDB registers each refresh
  window under `ShareUpdateExclusiveLock` and raises `55P03` (LockNotAvailable) on overlap
  (`tsl/src/continuous_aggs/refresh.c`). On registration it already deletes rows whose PID is dead or equals its own PID
  (`src/ts_catalog/continuous_aggs_jobs_refresh_ranges.c`). The refresher's manual cleanup only adds the
  "PID reused by another live backend" case.
- `refresh_continuous_aggregate` only materialises buckets lying entirely inside the window, and in 2.31 batches large
  manual refreshes internally on bucket-aligned boundaries.
- The patch (`d311e5f`) works on a fresh DB: 3h chunks from creation, columnstore settings applied, `CALL` +
  `alter_job` lookup works in one transaction and leaves the policy paused, single caggs created.
- `get_index_sql()` default is byte-equivalent (modulo whitespace) to the old hardcoded index SQL for every product
  except OFFRED. `2e28564` exactly reverts `f000535`. No `get_extant_continuous_aggregates` LIKE collisions among the
  current 279 datasets; production cagg names match expected, so `mango-ensure` will not regenerate them.

## Local test environment

Tests need a TimescaleDB 2.31.2 server **with `timezone = 'UTC'`** (see item 6; the cagg-refresh tests fail otherwise).

```bash
docker run -d --name tsdb -p 5433:5432 -e POSTGRES_PASSWORD=password \
  -e TZ=UTC timescale/timescaledb-ha:pg16.16-ts2.31.2 \
  -c timezone=UTC
export TSDB_HOST=localhost TSDB_PORT=5433 TSDB_USER=postgres TSDB_PASSWORD=password TSDB_DATABASE=masschange
export OFFRED_METADATA_FILEPATH=$PWD/tests/input_data/offred_fields_metadata.json
PYTHONPATH=src:. python -m pytest -q tests -p no:cacheprovider
```

If Docker is unavailable: build TimescaleDB from tag `2.31.2` (`./bootstrap -DREGRESS_CHECKS=OFF -DTAP_CHECKS=OFF &&
cd build && make -j && make install`) against a local PG16 with `postgresql-16-postgis-3`, and set
`shared_preload_libraries='timescaledb'`, `timezone='UTC'`. Tests create/destroy their own DB
`masschange_functional_tests`.

Definition of done for the whole list: full suite green (≥ 601 baseline tests + `tests/caggrefresh`), plus new tests
named below.

---

## Blocking

### 1. Refresh windows are split at points that aren't bucket edges, so buckets are silently never materialised

- Commits: `0e5cf97` (splitting), made much more frequent by `d311e5f` (duration cap).
- Where: `src/masschange/db/data/caggs.py`, `get_level_refresh_spans`, lines ~169-179:
  `chunk_duration = span.duration / chunk_count` and pieces start at `span.begin + chunk_duration * i`. `span.begin` is
  a request bound minus one bucket (arbitrary), so internal boundaries are almost never bucket-aligned.
- Failure: a bucket straddling an internal boundary is fully inside neither piece, so neither refresh materialises it.
  Its invalidation stays in the cagg log until some later refresh covers the whole bucket. With `materialized_only` the
  bucket is simply missing from query results, and every higher level computed from it is wrong. Splits happen whenever
  a merged window exceeds max(1 day, 2000 buckets): `mango-ensure` full-span refresh after cagg (re)creation, or merged
  backlog after the refresher was down or OFFRED was in `CAGG_REFRESH_EXCLUDE_PRODUCTS` during catch-up. Measured on a
  full-span (2018-05-22 → 2026-12-01) OFFRED request: 3114 misaligned boundaries at L1, 2690 at L2, 538 at L3, 107 at
  L4, 21 at L5, 4 at L6. Per-file windows (~4h) are not split and are unaffected.
- Reproduction (SQL, TS 2.31.2):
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
- Fix options:
  - (a) Align piece boundaries to bucket edges: make `chunk_duration` a whole multiple of `bucket_interval`, and snap
    internal boundaries to `time_bucket` edges (TimescaleDB's default origin for sub-month intervals is
    2000-01-03 00:00 UTC, not the Unix epoch, so compute alignment relative to that origin, or have SQL do it with
    `time_bucket(bucket, ts)`).
  - (b) Stop splitting in Python and rely on 2.31's internal batching (passed through `options`, e.g.
    `buckets_per_batch`). Confirm the option names from the 2.31 docs/source before using them.
- Tests: add a pure-logic test that every internal boundary from `get_level_refresh_spans` is bucket-aligned for every
  level of ACC1A and OFFRED. Add a DB test that ingests data spanning more than the split threshold, refreshes through
  the refresher, then asserts an unbounded `CALL refresh_continuous_aggregate(..., NULL, NULL)` changes no row counts.
  The existing test only spans 2 seconds.

### 2. Backoff arithmetic overflows after 38 failures and crash-loops the refresher for all products

- Commit `0e5cf97`. Where: `src/masschange/db/data/caggrefreshqueue.py`, `list_pending_datasets`, lines ~86-92:
  `power(2, attempts) * %(backoff_base)s::interval`.
- Failure: once any request has `attempts >= 38`, `power(2,38) * '1 minute'` raises `interval out of range`
  (verified). The error (a `DataError`, not `OperationalError`) propagates out of `CaggRefresher.run()`, so the process
  exits, restarts (`unless-stopped`), and fails again on its first pass. No dataset gets refreshed. Reached after ~35 h of
  any single dataset failing persistently: unresolvable product (`record_failure` on resolution errors), a refresh that
  hits `temp_file_limit` (50GB, set by `020_masschange_settings.sh`), etc.
- Repro: `select now() + least(power(2,38) * '1 minute'::interval, '1 hour'::interval);` → `ERROR: interval out of range`.
- Fix: cap the exponent in SQL (`power(2, LEAST(attempts, 10))`) or compute the delay in Python. Also consider making
  `run()` log and continue on any non-operational exception from `process_pending()` rather than exiting.
- Test: set `attempts = 1000` on a request and assert `list_pending_datasets()` doesn't raise and respects
  `BACKOFF_MAX`.

### 3. `_reject_out_of_range_timestamps` changes behaviour for every non-OFFRED product; 12 tests fail

- Commit `02a9637`. Where: `src/masschange/ingest/executor/ingest.py` `_reject_out_of_range_timestamps` (~184-210),
  called unconditionally at ~298. Uses `product.mission.launch_date` (GRACE-FO, 2018-05-22 UTC, added in
  `src/masschange/missions/__init__.py`) and `datetime.utcnow() + 1 day`.
- Failures at branch head (all pass at baseline):
  - `tests/ingest/datasets/gracefo/events/test_soe_evnt.py`: 2 tests. 23 rows per file with `gps_time: 0.0` (2000-01-01)
    dropped.
  - `tests/ingest/datasets/gracefo/passreports/test_mag1a_pass.py`: 2 tests. 5-6 rows per file at 2000-01-01 dropped
    (100 != 94).
  - `tests/ingest/datasets/gracefo/primary/test_tim1a.py`: 4 tests. Fixtures dated 2010-12-23, every row rejected,
    file skipped, so the table is never created.
  - `tests/ingest/datasets/gracefo/rpt/test_tim1a_rpt.py`: 4 tests. Same.
- Other issues: when all rows are rejected it raises `EmptyProductException` *before* the delete, so rows from a
  previous load of that file stay in the DB. Non-OFFRED readers already have their own per-file check
  (`DataFileReader.validate_timestamp` in `datafilereaders/base.py`, from human commit `3583a66`), which rejects the
  whole file; the new check silently drops rows instead. The OFFRED reader (`base_offred.py`) has no such check, which
  was the commit's actual target (GPS-epoch 1980-01-06 decode errors poisoning invalidation ranges).
- Fix: scope it to OFFRED (e.g. a `DataProduct` class attribute or hook such as `reject_out_of_range_timestamps = False`,
  overridden on `GraceFOOffredDataProduct`), or put it in the OFFRED reader. Decide explicitly whether zero-epoch rows in
  events/pass reports are real data (ask the science team; see "Open questions"). Keep the all-rejected behaviour
  documented.
- Optional: `datetime.utcnow()` is deprecated in 3.12. Use `datetime.now(timezone.utc).replace(tzinfo=None)`.
- Test: the 12 tests above go green. Add an OFFRED test with a row at 1980-01-06 that is rejected.

## Should-fix

### 4. Refresh requests can be lost: `complete()` deletes ids that `claim()` never saw

- Commit `0e5cf97`. Where: `src/masschange/db/data/caggrefreshqueue.py` `complete()` (~127-138):
  `DELETE ... WHERE <dataset> AND id <= max_id`.
- Failure (reproduced): BIGSERIAL ids are assigned at INSERT, not at commit. Worker A inserts request id N (not yet
  committed), worker B inserts N+1 and commits, the refresher `claim()`s (sees only N+1, max_id = N+1), A commits, then
  `complete(max_id=N+1)` deletes N. A's window is never refreshed and its caggs stay stale until an overlapping request
  arrives. The window is narrow (enqueue is the last statement before commit in `ingest_file_to_db` and in cagg
  creation), but it is silent.
- Fix: have `claim()` return the exact id list and make `complete()` / `record_failure()` use `id = ANY(%(ids)s)`.
  `max_id` can stay for logging.
- Test: two connections reproducing the interleaving above. Assert A's request survives `complete()`.

### 5. Post-reload recompression targets the wrong chunks and runs heavy maintenance unnecessarily

- Commit `c119790`. Where: `src/masschange/ingest/executor/ingest.py` `_recompress_offred_chunks` (~213-241), called at
  ~324-325 with `data_temporal_span`.
- Problems:
  - It is called with the data span, but the DELETE used the padded `deletion_span` (≥ 4h, 3h chunks). Chunks touched
    only by the delete stay partly compressed, and with no columnstore policy on production nothing ever recompresses them.
  - The overlap predicate is `range_end >= from`. Chunk ranges are half-open, so it should be `range_end > from`;
    otherwise an untouched adjacent chunk is included.
  - `timescaledb_information.chunks.is_compressed` is true for fully *and* partially compressed chunks.
    `compress_chunk(if_not_compressed => true)` is a no-op on fully compressed chunks (verified: NOTICE "already
    converted"), but `VACUUM` + `REINDEX TABLE` still run on them. REINDEX blocks writes to the chunk and reads that use
    its indexes.
  - No `lock_timeout`, so it can wait indefinitely behind another worker's ingest transaction on the same chunk (OFFRED
    files overlap in time). Errors are only logged as warnings.
- Fix: pass `changed_span` (data ∪ deletion). Use `range_end > from AND range_start < to`. Select only partial chunks
  (`_timescaledb_catalog.chunk.status & 8 != 0`, the partial flag; verify the bit in 2.31 source
  `src/ts_catalog/chunk.h` / `CHUNK_STATUS_COMPRESSED_PARTIAL`). Add `SET LOCAL lock_timeout`. Consider whether
  VACUUM/REINDEX is needed at all after segment-wise recompression (`timescaledb.enable_segmentwise_recompression`).
  Replace the `"OFFRED" in product.get_full_id()` check with a product hook.
- Test: compressed hypertable; reload a file whose deletion span reaches an adjacent chunk; assert every chunk ends fully
  compressed and untouched chunks aren't selected.

### 6. Refresh windows assume the DB session timezone is UTC

- Pre-existing assumption, now load-bearing because refresh windows come only from request spans. Where:
  `ingest.py:300-301` labels naive DataFrame min/max as UTC, while `ingest_df` COPYs naive timestamp text into a
  `timestamptz` column, which the server interprets in the *session* TimeZone.
- Failure (observed): with server timezone America/Los_Angeles, data landed 7 h later than the enqueued window, every
  cagg stayed empty, and `test_refresher_populates_every_level_completely_and_drains_queue` failed. It passed after
  `ALTER SYSTEM SET timezone='UTC'`. The same offset would mis-target the temporal-bounds DELETE.
- Fix: add `-c timezone=UTC` to the pool `options` in `src/masschange/db/conn.py` (and to the `without_db` connection).
- Verify on production: `SHOW timezone;` (expected UTC).

### 7. Decompression limit disabled on every pooled connection (including API)

- Commit `c119790`. Where: `src/masschange/db/conn.py:31`
  `options="-c timescaledb.max_tuples_decompressed_per_dml_transaction=0"`.
- Risk: any accidental broad DELETE/UPDATE from any service decompresses without bound. Redundant: ingest already does
  `SET LOCAL ... = 0` (`ingest.py:317`), and TimescaleDB lifts the limit during cagg refresh itself (2.31 CHANGELOG #8171).
- Fix: remove it from the pool options (keep the `SET LOCAL`). If item 6 adds `timezone`, keep that.

## Minor

8. **API contract change.** `Mission.asdict()` now includes `launch_date`, which appears in `/missions` and in
   product `describe()` output (`dataproducts/dataproduct.py:66`). Either accept it deliberately or exclude it.
9. **Unescaped LIKE.** `db/data/caggs.py:25` `get_extant_continuous_aggregates` uses `'<table>_%'`, and
   `caggrefresher/main.py:96` escapes only the separator. No current collisions; escape `_` (or compare names exactly).
10. **Dead code.** `get_offred_continuous_aggregate_create_statements` (`caggs.py:83-137`) and the
    `getattr(product, 'get_cagg_create_statements', None)` dispatch in `db/data/ensure.py` are dead since the patch.
    Remove them, or leave a comment that the March prototype must not be re-wired.
11. **Advisory lock leak edge case.** `ensure_dataset_caggs_exist` (`db/data/ensure.py` ~50-61): if
    `pg_advisory_unlock` itself raises while the connection stays open, the pooled connection keeps the session lock,
    and every later `pg_advisory_lock` (no timeout) on that dataset blocks forever. Discard the connection on unlock
    failure (`putconn(close=True)`).
12. **Diagnostics.** `describe_refresh_registrations` reports "pid is gone" whenever `backend_start` is NULL. That
    happens under insufficient `pg_stat_activity` privileges, not only for dead PIDs. Harmless while
    `TSDB_USER=postgres`.
13. **Clock edge case.** The staleness test `backend_start > created_at` could misclassify a live registration only if
    the server clock stepped backwards between a backend starting and registering. Document the assumption. Re-verify the
    catalog table and its semantics on every TimescaleDB upgrade, since the refresher writes to internal catalog rows.
14. **Test gaps.** Covered by the tests listed in items 1, 2, 4, 5. Also: `test_autocommit_is_reset_when_connection_returns_to_pool`
    asserts conditionally (`if reused is conn`); make it unconditional.

## Open questions (resolve before or while fixing)

- Are pre-launch / zero-epoch rows (2000-01-01 `gps_time 0`) in SOE events and pass reports real data that must be kept?
  On production, count per table:
  `select count(*) from <table> where "timestamp" < '2018-05-22' or "timestamp" > now() + interval '1 day';`
- Production `SHOW timezone;`, and confirm the production `.env` does not override `TSDB_USER=postgres` (deleting
  catalog rows and the `LOCK TABLE` need superuser or owner).
- How will the ~1M pending invalidations be drained on deploy (refresh requests spanning years)? That path exercises
  item 1 directly, so fix item 1 before any large refresh request is enqueued.

## Not yet verified (worth a test in the devcontainer)

- `_recompress_offred_chunks` running concurrently with another worker's ingest into the same chunk (lock waits or
  deadlocks): two workers loading overlapping OFFRED files into compressed chunks.
- Behaviour at production scale (≈1M invalidations, ≈10,600 compressed chunks): refresh durations and temp-file use
  against `temp_file_limit = 50GB`.

## Suggested order

1 → 2 → 4 (refresher correctness), 3 (unblocks the test suite), 6 → 7 (connection options together), 5, then the minor
items. Run the full suite after each.
