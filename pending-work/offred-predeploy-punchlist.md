# Punchlist: `offred-performance-optimisations` pre-deployment fixes — status

Pre-deployment review of the `offred-performance-optimisations` branch (first written 16 Dec 2026 at `d311e5f`; status
updated 19 Dec 2026). The 14 review items are all resolved in code except item 8, a decision. What remains before
deploying is in **Open before deployment** below.

Related documents:
- `docs/developer-notes.md`: explanations of the refresh split bug (item 1), and fixes made outside this list.
- `pending-work/deferred-fixes-plan.md`: work deliberately postponed until after deployment (OFFRED historical data
  migration, `value_str` truncation, compression measurement).
- `pending-work/offred-source-file-id-bug.md`: the OFFRED source file id bug (fixed in code by `6995464`; historical
  data deferred).

## Context

- Production (as of 16 Dec 2026): PostgreSQL 16.16 + TimescaleDB 2.31.2. OFFRED hypertables `gracefo_offred_00_gf1` /
  `_gf2`: 3-hour chunks, ~10,600 compressed chunks each, 7 hierarchical `materialized_only` caggs each, ~1M pending
  hypertable invalidations each. Many non-OFFRED products share the database and code paths. The loader is disabled
  until this branch deploys.
- Architecture introduced by the branch: ingest workers DELETE + COPY + enqueue a refresh request
  (`_cagg_refresh_requests`) in one transaction; the `mango-cagg-refresher` service refreshes each dataset's caggs over
  the requested windows, lowest level first, under a per-dataset advisory lock, and recompresses reloaded chunks.
- Tests: 601 passed at the pre-branch baseline; 12 failed at `d311e5f`. Now **651 passed, 0 failed**.

## Resolved

| # | Item | Fix | Tests |
| --- | --- | --- | --- |
| 1 | Refresh windows split at non-bucket edges, so straddling buckets were never materialised (blocking) | `21fc85f` (snap internal boundaries to bucket edges, TimescaleDB origin 2000-01-03), `a125409` (cap piece count at bucket count) | `BucketAlignmentTestCase`, `BucketAlignmentAgainstDatabaseTestCase`, `LargeRefreshTestCase` (`357b9b0`) |
| 2 | Backoff `power(2, attempts)` overflowed after 38 failures, crash-looping the refresher (blocking) | `5bd9368` (exponent capped at 10); loop mode also logs and continues on unexpected errors | `test_list_pending_datasets_with_extreme_attempts` |
| 3 | Out-of-range timestamp rejection applied to every product; 12 tests failed (blocking) | `f923466` (opt-in `REJECT_OUT_OF_RANGE_TIMESTAMPS`, OFFRED only; `datetime.utcnow()` replaced) | the 12 tests; `OffredTimestampRejectionTestCase` |
| 4 | `complete()` deleted request ids that `claim()` never saw | `fe94f8e` (exact id lists) | `test_complete_does_not_delete_concurrently_inserted_request`, `test_record_failure_only_marks_claimed_requests` |
| 5 | Post-reload recompression targeted the wrong chunks, without lock timeouts | `24dab09` (changed span, half-open overlap, partial chunks only, lock timeout, `RECOMPRESS_AFTER_RELOAD` flag), `77207cb`, `0f7b0aa`, `6201942`; redesigned by `2d629c0` (once per chunk, in the refresher) and `01c75fe` (periodic sweep) | `tests/caggrefresh/test_recompression.py` |
| 6 | Refresh windows assumed the session timezone was UTC | `6b1f5cc` (`timezone=UTC` on all connections) | `test_refresher_populates_every_level_completely_and_drains_queue` (failed on a non-UTC server before the fix) |
| 7 | Decompression limit disabled on every pooled connection | `6b1f5cc` (removed from pool options; ingest keeps `SET LOCAL`) | — |
| 9 | Unescaped LIKE patterns for cagg names | `72a0625`, completed by `8382d7f` (separator escaped; one shared pattern) | `test_cagg_name_like_pattern_escapes_wildcards_and_separator` |
| 10 | Dead OFFRED cagg prototype and its dispatch | `72a0625` (removed) | — |
| 11 | Advisory lock leak if unlock fails | `72a0625` (connection discarded) | — |
| 12 | Misleading "pid is gone" diagnostic | `72a0625` ("status unknown") | — |
| 13 | Clock assumption of the stale-registration check undocumented | `72a0625` (documented in `caggrefresher/main.py`) | — |
| 14 | Test gaps | the tests listed above; autocommit-reset test made unconditional (`72a0625`) | — |

Fixes beyond these items (refresher backoff on resource errors, per-pass work limits, one-shot error handling, refresh
request table creation, TimescaleDB 2.31 catalog join, OFFRED source file id, missing `@classmethod`s) are summarised in
`docs/developer-notes.md` section 2.

## Open before deployment

### Decision needed

- **Item 8, API contract change (unresolved).** `Mission.asdict()` now includes `launch_date`, which appears in the
  `/missions` response (`api/routers/missions.py`) and in every product's `describe()` output
  (`dataproducts/dataproduct.py`). Either accept it deliberately (and tell API consumers), or exclude it from `asdict()`.

### Questions for production

- **Zero-epoch rows.** Are the pre-launch rows (2000-01-01, `gps_time 0`) in SOE events and pass reports real data?
  Since `f923466` they are kept (rejection is OFFRED-only), so this only decides whether that is right. Count per table:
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
