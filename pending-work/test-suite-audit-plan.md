# Test suite audit: findings and fix plan

Audit of 21 Dec 2026 at `91c414e` (unsquashed branch), looking for tests which are tautological, mock the behaviour under test, or sidestep
it. Baseline: 653 passed, 580 skipped, 0 failed. Ticked boxes have since been fixed.

**Status (21 Dec 2026): remaining work deferred.** The unticked items will be done on a separate branch at a later time,
not on `offred-performance-optimisations`.

**Method.** The hand-written tests were read; the 145 per-dataset test modules were checked by script, and a sample read.
Suspicions were then tested by mutation: break the code in a throwaway copy, run the suite, see whether anything fails.
Evidence is labelled:
- **mutation**: the code was broken as described, with the stated result;
- **checked**: confirmed by another direct check (e.g. resolving a route);
- **read**: from reading the code only. This covers all the API tests (`src/masschange/api/tests/test_api_ops.py`) apart
  from item 3's route check, as they need a populated database and were not run.

**Working rule.** For each new or repaired test, repeat the mutation given and check that the test now fails.

## Decisions needed

1. **Does `orbit_direction = 'A'` mean northbound?** Blocks item 2. The docstring says so; code and stored data disagree.
2. ~~**OFFRED out-of-range rows: drop the rows or fail the file?**~~ Settled: fail the file. The row filter was
   unreachable (the per-file range check runs first and fails the whole file) and has been removed. See item 5.

## Priority 1: wrong target, or a probable bug locked in

### 1. AC11A was never tested

Issue: [#368](https://github.com/nasa-jpl/mango-ingest/issues/368)

`tests/ingest/datasets/gracefo/primary/test_ac11a.py` was a copy of the AC01A test: product, class name and table names.
**Mutation:** AC11A timestamps shifted by 999 days; full suite passed. With the test fixed, that shift and a 1-second
shift both fail it.

- [x] Point it at `GraceFOAc11ADataProduct` and `gracefo_ac11a_04_{c,d}`, and rename the class.
- [x] Check the expected rows against the fixture files (`tests/input_data/test_unzipped/AC11A_2023-07-01_{C,D}_04.txt`).
      They needed no change, as the AC11A and AC01A fixtures hold identical data rows.
- [ ] Use fixtures with distinct, non-zero accelerations for AC11A and AC01A. All six are zero in every row, so mixed-up
      columns go unnoticed (**mutation:** AC11A `lin_accl_x` and `lin_accl_y` swapped; the fixed test still passed).
      Needs a short extract of real data, or a hand-edited fixture.
- [x] Add a test that every product has a dataset test, and that no two test cases cover the same product:
      `tests/ingest/datasets/test_coverage.py`. It fails if the original AC11A mistake is put back.

### 2. `orbit_direction` appears inverted, and the tests expect the inverted value

Issue: [#369](https://github.com/nasa-jpl/mango-ingest/issues/369)

`get_orbit_direction()` (`src/masschange/db/data/geolocation.py:48`) returns `'A'` where z is *decreasing*, contradicting
its docstring. `test_gnv1a`, `test_gnv1b` and `test_glv1b` expect that output: the first GNV1A row has z velocity
-2348 m/s (southbound) but expects `'A'`. **Mutation:** code changed to follow the docstring; exactly these three tests
fail.

- [ ] Settle decision 1.
- [ ] Add a unit test of `get_orbit_direction()` with hand-written input: increasing, decreasing, turning point, equal
      values, and the repeated last element.
- [ ] If inverted: fix the comparison and the three expected values, and plan the correction of stored GNV1A, GNV1B and
      GLV1B rows. Check for consumers which already compensate for the inversion.
- [ ] If intended: correct the docstring.

### 3. `test_statistics_basic` never calls the statistics endpoint

It appends `/{statistic}` after the query string, so every request goes to `/missions/GRACEFO/products`. **Checked:**
route resolution.

- [ ] Request `.../versions/04/instruments/C/fields/lin_accl_x/statistics/{statistic}` with `from_isotimestamp` and
      `to_isotimestamp`, and compare each result with a value computed from known rows.

### 4. API location tests ignore the time span they compute

`test_location_lookup` and `test_downsampled_location_lookup` send `fromisotimestamp`/`toisotimestamp`; the API expects
`from_isotimestamp`/`to_isotimestamp`, so it uses its default minute (2022-01-01 12:00-12:01). **Read.** The location join
itself (`dataset.py`) carries a warning that it has no unit tests.

- [ ] Correct the parameter names, and assert that the response echoes the requested span.
- [ ] Add unit tests for the location join: data before, within and after the GNV1A coverage.

## Priority 2: behaviour which can be removed unnoticed

**Mutation** for every item here: the behaviour was disabled and the full suite passed.

### 5. OFFRED out-of-range timestamps

The OFFRED row filter (`_reject_out_of_range_timestamps()`, with its `OffredTimestampRejectionTestCase`) has been removed
as unreachable; out-of-range OFFRED timestamps are now handled only by the reader's per-file range check. OFFRED ingest
tests stub `validate_timestamp()` to return `True`, so that check goes untested for OFFRED.

- [x] Settle decision 2 (fail the file).
- [ ] Ingest an OFFRED file holding one 1980 row through `ingest_file_to_db()` with the real `validate_timestamp()`, and
      assert `TimestampOutliersException`.
- [ ] Give the OFFRED fixtures parseable times in their names (currently `77777777777`), so the stubs can be removed.

### 6. OFFRED header check

Every OFFRED test which loads data passes `check_time_col_names=False`.

- [ ] Test `_get_current_input_file_column_def()` with the real header (`UTC`, `OBT_Integer`, `OBT_Fraction`, `OBT_Type`)
      and with a wrong one (expects `RuntimeError`).
- [ ] Use the real header names in the fixtures and drop the stubs.

### 7. Constant-column check

`test_check_const_fields` tests the helper only, so skipping the check in both `load_data_from_file()` implementations
went unnoticed. It also accepts any `ValueError`: looking up a nonexistent column raises one, and the test still passed.

- [ ] Assert on the error message, and add a case with valid constants.
- [ ] Test through `load_data_from_file()` for both `AsciiDataFileReader` and `DataFileWithProdFlagReader`.

### 8. Recompression sweep budget

`test_sweep_respects_chunk_budget_and_exclusions` only used a budget of 0, which stops the sweep before it reaches the
per-table limit (`chunks[:budget]`). Ignoring a partial budget went unnoticed. Raising the budget to 1 would not have been
enough: all rows of both OFFRED fixture files fall in one 3-hour chunk, so there was only one chunk to recompress.

- [x] Split into `test_sweep_respects_chunk_budget` and `test_sweep_respects_exclusions`. The budget test shifts one
      fixture by 6 hours to get two chunks, then sweeps with budgets of 0, 1 and 1 again.
- [x] Budget made per dataset. It was shared by all datasets, so a GF1 backlog could keep GF2 from ever being swept.
      `test_sweep_chunk_budget_is_per_dataset` covers it, with two partially compressed chunks in each of the two tables.

### 9. Dataset tests only check the first row

`DatasetReaderTestCaseBase` checks row counts and the first row. Zeroing every float after row one went unnoticed. Many
nullable columns are also null in every expected row (23 of 43 for AHK1A), so their values are never checked.

- [ ] Also check the last row, ordering explicitly (`fetchone()` currently has no `ORDER BY`).
- [ ] For variable-schema products (AHK1A/B, KBR1A, GPS1A/B, MAS1A/B, TNK1A/B), add rows which populate the null columns.
- [ ] Take new expected values from the input files, not from the output (see item 2).

## Priority 3: weak assertions

- [ ] `test_recompression_failure_does_not_fail_the_refresh`: passes if recompression is never attempted (mutation; a
      neighbouring test does catch that). Assert that the mock was called.
- [ ] `BucketAlignmentTestCase` (both tests): checks `_floor_to_bucket()` against itself; passes with a wrong bucket origin
      (mutation). `BucketAlignmentAgainstDatabaseTestCase` catches it, so delete these or keep only the contiguity check.
- [ ] `test_level_spans_are_padded_by_level_bucket`: the expected value comes from the same bucket function as the code.
      Use literal intervals for at least one level.
- [ ] `test_repeated_ingestion_does_not_accumulate_data` (ACC1A and OFFRED): compares only with its own first count.
      Assert the expected count. With nothing loaded it fails only because `select()` happens to raise an
      `AttributeError`, which is worth investigating separately.
- [ ] `test_ingest_enqueues_one_request_per_file`: assert the actual span, not just begin <= end.
- [ ] `test_ingest_empty_product`: `table_exists()` and `table_names` are unused. Establish the intended assertion
      (presumably that no table is created) and add it, or remove them. Note the ACT1B file is for D, but its listed
      table is `_c`.
- [ ] `test_dataset_metadata` (API): a 404 counts as a pass. Skip explicitly, or fail.
- [ ] `test_gracefo_data_stats` (API): only checks that keys exist. Check at least one value.
- [ ] `tests/test_metadataupdates.py:24`: calls `super().__init__()` instead of `super().setUp()`, so tables are not
      truncated first.

## Priority 4: housekeeping

- [ ] `test_llt1a`, `test_plt1a`, `test_llt1a_rpt`, `test_plt1a_rpt`: two row counts for one table; the second is ignored.
      Remove it, and assert equal lengths in `DatasetReaderTestCaseBase`.
- [ ] The 580 skips come from each of the 145 dataset modules importing the abstract base class (4 tests each). Import the
      module rather than the class, or set `__test__ = False` on the base and `True` on subclasses.
- [ ] Provide a seeded database for the API tests, so that they can be run routinely.

## Reviewed, no change needed

- The other refresher mocks: they inject failures or count calls without replacing what is under test.
- Large-refresh, load rollback, advisory lock, `TimeSpan` and aggregation tests.

## Suggested order

1. Item 1, and settle both decisions.
2. Item 2, since it may affect stored data.
3. Items 5-8, then item 9.
4. Items 3-4, with the seeded API database.
5. Priorities 3 and 4 as convenient.

**Done when.** Every box is ticked or explicitly declined, each priority 2 mutation makes at least one test fail, and no
product lacks a dataset test.
