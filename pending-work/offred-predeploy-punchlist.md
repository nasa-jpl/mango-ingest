# Punchlist: `offred-performance-optimisations` pre-deployment fixes — status

Pre-deployment review of the `offred-performance-optimisations` branch (first written 16 Dec 2026 at `d311e5f` on the unsquashed branch; status
updated 19 Dec 2026). Commit hashes below name the squashed commits; see the commit map at the top of
`docs/developer-notes.md` for the unsquashed history. All 14 review items are resolved. What remains before
deploying is in **Open before deployment** below.

Related documents:
- `docs/developer-notes.md`: explanations of the refresh split bug (item 1), and fixes made outside this list.
- `pending-work/deferred-fixes-plan.md`: work deliberately postponed until after deployment (OFFRED historical data
  migration, `value_str` truncation, compression measurement).
- `pending-work/offred-source-file-id-bug.md`: the OFFRED source file id bug (fixed in code by `59582f8`; historical
  data deferred).

## Context

- Production (as of 16 Dec 2026): PostgreSQL 16.16 + TimescaleDB 2.31.2. OFFRED hypertables `gracefo_offred_00_gf1` /
  `_gf2`: 3-hour chunks, ~10,600 compressed chunks each, 7 hierarchical `materialized_only` caggs each, ~1M pending
  hypertable invalidations each. Many non-OFFRED products share the database and code paths. The loader is disabled
  until this branch deploys.
- Architecture introduced by the branch: ingest workers DELETE + COPY + enqueue a refresh request
  (`_cagg_refresh_requests`) in one transaction; the `mango-cagg-refresher` service refreshes each dataset's caggs over
  the requested windows, lowest level first, under a per-dataset advisory lock, and recompresses reloaded chunks.
- Tests: 601 passed at the pre-branch baseline; 12 failed at `d311e5f` (unsquashed branch). Now **653 passed, 0 failed**.

## Resolved

| # | Item | Fix | Tests |
| --- | --- | --- | --- |
| 1 | Refresh windows split at non-bucket edges, so straddling buckets were never materialised (blocking) | `0aad949` (internal boundaries snapped to bucket edges, TimescaleDB origin 2000-01-03; piece count capped at bucket count) | `BucketAlignmentTestCase`, `BucketAlignmentAgainstDatabaseTestCase`, `LargeRefreshTestCase` |
| 2 | Backoff `power(2, attempts)` overflowed after 38 failures, crash-looping the refresher (blocking) | `0aad949` (exponent capped at 10); loop mode also logs and continues on unexpected errors | `test_list_pending_datasets_with_extreme_attempts` |
| 3 | Out-of-range timestamp rejection applied to every product; 12 tests failed (blocking) | `0310824` made it opt-in (OFFRED only); later removed altogether as unreachable, because the reader's per-file range check (filename span ±20%) already fails any file holding such rows | the 12 tests |
| 4 | `complete()` deleted request ids that `claim()` never saw | `0aad949` (exact id lists) | `test_complete_does_not_delete_concurrently_inserted_request`, `test_record_failure_only_marks_claimed_requests` |
| 5 | Post-reload recompression targeted the wrong chunks, without lock timeouts | `33f5ce5` (changed span, half-open overlap, partial chunks only, lock timeouts, `RECOMPRESS_AFTER_RELOAD` flag; recompressed once per chunk by the refresher rather than per file by ingest; periodic sweep) | `tests/caggrefresh/test_recompression.py` |
| 6 | Refresh windows assumed the session timezone was UTC | `0aad949` (`timezone=UTC` on all connections) | `test_refresher_populates_every_level_completely_and_drains_queue` (failed on a non-UTC server before the fix) |
| 7 | Decompression limit disabled on every pooled connection | `0310824` (removed from pool options; ingest uses `SET LOCAL`) | — |
| 8 | API contract change: `Mission.asdict()` exposed the new `launch_date` in `/missions` and product `describe()` output | `launch_date` removed with the timestamp filter (item 3); `Mission.asdict()` is unchanged from before the branch | — |
| 9 | Unescaped LIKE patterns for cagg names | `0aad949` (escaped, separator included; one shared pattern) | `test_cagg_name_like_pattern_escapes_wildcards_and_separator` |
| 10 | Dead OFFRED cagg prototype and its dispatch | `0aad949` (removed) | — |
| 11 | Advisory lock leak if unlock fails | `0aad949` (connection discarded) | — |
| 12 | Misleading "pid is gone" diagnostic | `0aad949` ("status unknown") | — |
| 13 | Clock assumption of the stale-registration check undocumented | `0aad949` (documented in `caggrefresher/main.py`) | — |
| 14 | Test gaps | the tests listed above; autocommit-reset test made unconditional (`0aad949`) | — |

Fixes beyond these items (refresher backoff on resource errors, per-pass work limits, one-shot error handling, refresh
request table creation, TimescaleDB 2.31 catalog join, OFFRED source file id, missing `@classmethod`s) are summarised in
`docs/developer-notes.md` section 2.

## Open before deployment

### Questions for production

- **Zero-epoch rows.** Are the pre-launch rows (2000-01-01, `gps_time 0`) in SOE events and pass reports real data?
  No product drops rows by timestamp, so they are kept unless the reader's per-file range check fails the file; this
  only decides whether that is right. Count per table:
  `select count(*) from <table> where "timestamp" < '2018-05-22' or "timestamp" > now() + interval '1 day';`
- **Timezone and role.** Run `SHOW timezone;` (connections now force UTC anyway), and confirm that the production `.env`
  keeps `TSDB_USER=postgres`. The refresher deletes TimescaleDB catalog rows and takes `LOCK TABLE` on them, which needs
  superuser or owner.
- **Draining the ~1M pending invalidations.** Decide how and when, e.g. refresh requests over the full span, which the
  refresher processes in 6-hour slices per pass (about 12,400 passes for 2018–2026). Refresh cost grows with a window's
  bucket count even over sparse data, and each pass re-covers the top level's padding, so time a sample first (see
  below). Never use a NULL-bounded refresh for this (see `docs/developer-notes.md`, section 1).
- **OFFRED reloads until the historical id migration.** Reloading a historically-ingested OFFRED file duplicates its
  rows until `deferred-fixes-plan.md` item 1 has run. Confirm whether re-crawls of historical OFFRED files can happen
  after deploy; if so, pause them.

### Not yet verified (worth a test before or soon after deploy)

- **Recompression concurrent with ingest into the same chunk.** Two workers loading overlapping OFFRED files into
  compressed chunks while the refresher recompresses them: lock waits (bounded at 30s, then skipped) and deadlocks.
- **Production scale.** With ~1M invalidations and ~10,600 compressed chunks per hypertable, measure refresh durations
  and temp-file use against `temp_file_limit = 50GB` on a sample of the drain.
- **Whether VACUUM + REINDEX after recompression is needed at all** (item 5 suggested checking this against
  segment-wise recompression). It is kept, bounded by lock timeouts, and runs once per chunk in the refresher, not per
  file.

## Local test environment

Use the devcontainer (`.devcontainer/`): it provides TimescaleDB 2.31.2 with `timezone = 'UTC'` and the `TSDB_*` /
`OFFRED_METADATA_FILEPATH` environment. Then:

```bash
PYTHONPATH=src:. python -m pytest -q tests -p no:cacheprovider
```

The tests create and destroy their own database, `masschange_functional_tests`. Without the devcontainer: run
`timescale/timescaledb-ha:pg16.16-ts2.31.2` with `-c timezone=UTC`, and set the `TSDB_*` variables and
`OFFRED_METADATA_FILEPATH=$PWD/tests/input_data/offred/fake_fields_metadata.json`.
