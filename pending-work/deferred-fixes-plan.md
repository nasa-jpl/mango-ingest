# Deferred bugfix / improvement plan

Work deliberately postponed until after the `offred-performance-optimisations` deployment is live. Each item says why it
was deferred, what to do, and how to know it is done. Add new deferred items here, rather than as scattered notes.

Background for the OFFRED items: `pending-work/offred-source-file-id-bug.md`.

---

## 1. OFFRED historical data: rewrite legacy source file ids, and reload colliding files

**Context.** The OFFRED reader now stores the full source-file basename without extension (e.g.
`GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221`) as `source_file_name`. Rows ingested before that change
hold an 18-19 character abbreviation (e.g. `40300NYA4220010052`), cut from fixed positions of the basename. It omitted the
4-digit field and the start/end times, so distinct files could share one id.

**Hazard until this is done.** A reload of a historically-ingested file deletes rows with its *new* id only, so its
legacy-id rows survive and the file's data is duplicated. Pause OFFRED reloads (e.g. re-crawls of historical files) until
this item is done, or accept duplicates that this item then cleans up.

**Approach: a one-off migration script, not a compatibility fallback in the reload DELETE.** Also deleting a file's
legacy id on reload was considered and rejected:
- where several files share a legacy id, it deletes the other files' rows in the reload window (the same silent loss the
  new id fixes), until each of those files is reloaded;
- it only repairs files that happen to be reloaded, so the legacy format, and the code deriving it, would stay forever;
- it leaves existing duplicates in place;
- making it safe (only for legacy ids produced by exactly one file) needs the same ingest-history mapping the script
  builds, at which point doing the work up front costs no more.
A guarded fallback (legacy id deleted only if the ingest history shows exactly one file produced it) remains an option as a
stopgap, only if OFFRED reloads cannot be paused until the script has run.

**Plan.**
1. **Survey production first** (decides how much is renamed versus reingested):
   - collisions: the per-legacy-id query in `offred-source-file-id-bug.md` ("Is it happening?");
   - coverage: compare `SELECT DISTINCT source_file_name` of each OFFRED hypertable with the legacy ids derivable from
     `_ingestmgr_crawled_files`. The ingest table only knows files that went through the crawler: data loaded before the
     ingest manager existed, or by the `ingest.py run` CLI, is absent, and if production files arrived as zips the table
     may hold the zip names (`GF1_CX_XXX_4_221520919_0001.zip`) rather than the `.out` names inside. Check which.
2. **Build the mapping**: from `_ingestmgr_crawled_files` (`status = 'INGEST_SUCCESS'`, OFFRED product ids), map each
   legacy id (Python: `basename[7:29].replace('_', '')`; SQL: `replace(substr(<basename>, 8, 22), '_', '')`) to the set of
   `.out` basenames that produced it, per instrument (GF1/GF2 hypertable). Classify each stored legacy id as:
   - **unique**: produced by exactly one file: rename;
   - **shared**: produced by several files: cannot be attributed, so delete and reingest (step 4);
   - **unaccounted**: stored but absent from the mapping: report only; resolve by hand (e.g. from the file archive).
   Persist the mapping and classification to a work table (e.g. `_offred_source_id_migration`), so runs can resume and be
   audited.
3. **Rename unique ids, chunk by chunk.** `source_file_name` is a `segmentby` column, so updating it rewrites the
   compressed data: in effect a reload of the whole history, minus re-reading files. Per chunk, in its own transaction:
   decompress the chunk (or rely on DML decompression with `SET LOCAL
   timescaledb.max_tuples_decompressed_per_dml_transaction = 0`), run one
   `UPDATE <chunk> SET source_file_name = CASE source_file_name WHEN '<legacy>' THEN '<full>' ... END
   WHERE source_file_name IN (<that chunk's unique legacy ids>)`, recompress, commit, and record the chunk as done in the
   work table. One statement per chunk, not per id: per-id updates would decompress each chunk repeatedly.
   Requirements: resumable (skip done chunks), throttled (configurable pause between chunks), `SET LOCAL lock_timeout`,
   dry-run mode reporting row counts per chunk, and run with OFFRED loading paused.
4. **Shared ids**: delete their rows over the union of the sharing files' time windows, then reingest each of those files
   once (under its new id). Do this in the same reload pass as item 2, since the affected data overlaps.
5. **Caggs**: the UPDATEs log cagg invalidations over the whole history although aggregate values do not change (caggs do
   not group by `source_file_name`). Drain them together with the pre-existing ~1M invalidations, after the script, by
   enqueueing refresh requests over the migrated span for the cagg refresher; check refresh durations and temp-file use
   against `temp_file_limit` on a sample first.
6. **Script tests** (on a test DB): unique ids renamed; shared and unaccounted ids untouched and reported; resume after
   interruption skips done chunks; chunks end fully compressed; row counts per chunk unchanged.

**Done when.** No `source_file_name` in either OFFRED hypertable lacks the `GF[12]_CX_` prefix, the work table lists no
pending chunk or unresolved id, and the duplicate-key check of item 2 finds none.

## 2. OFFRED historical data: rows with truncated `pcf_name` / `unit`

**Context.** The reader once truncated `pcf_name` to 11 characters and `unit` to 4, so distinct fields whose names agree
in their first 11 characters were merged into one series (the likely cause of ~10x duplicates per key seen on dev). The
reader now sizes these columns to the data, and a value too long for its table column (`VARCHAR(15)`) fails the load.

**Plan.**
1. Find affected tables/periods: `SELECT length(pcf_name), count(DISTINCT pcf_name) FROM <table> GROUP BY 1` (names of
   exactly 11 characters suggest truncation), and the per-key duplicate query from the bug note on sample windows.
2. Reingest the affected files. This combines naturally with item 1 step 3: do both in one reload pass.
3. Check that no field name in the OFFRED metadata or input headers exceeds 15 characters (`pcf_name VARCHAR(15)`), and
   no unit exceeds `unit VARCHAR(15)`; widen the columns first if any do, since such files now fail to load.

**Done when.** No duplicate `(pcf_name, source_file_name, timestamp)` keys in sampled windows across the mission.

## 3. OFFRED `value_str` truncated to 23 characters

**Context.** String values are read with `str_dtype = 'U23'` (`base_offred.py`), while the table column is
`value_str VARCHAR(100)`; longer values are silently truncated at read time (`np.loadtxt` into a fixed-width dtype).
Widening to `U100` would add ~300 bytes to every output row (numpy unicode is 4 bytes/char, and each file row expands to
one output row per data column).

**Plan.**
1. Measure each file's longest string value before the full read (e.g. read string columns as `object`, or one pass over
   the string columns), and size both the input dtype and the output `value_str` column to it, as is now done for
   `source_file_name`, `pcf_name` and `unit`. Keep `_get_data_column_types` comparing against the type marker, not width.
2. Test: a file with a string value longer than 23 characters round-trips in full; one longer than 100 fails the load.
3. Find already-stored values of exactly 23 characters (`WHERE length(value_str) = 23`) and reingest those files.

## 4. Measure compression after the per-file source id

**Context.** `source_file_name` is a `segmentby` column (with `pcf_name`) of both OFFRED hypertables. Per-file ids
multiply the segments per chunk and lower rows per batch (gf1 measured 834, gf2 693 with legacy ids, against a 500
minimum), and so the compression ratio. Affects only data loaded since the change, until items 1-2 rewrite history.

**Plan.** On a few chunks loaded with per-file ids, compare rows per batch and compressed size against chunks with
legacy ids (`chunk_columnstore_stats()`, and `count(*) / count(DISTINCT (pcf_name, source_file_name))` per chunk). If
batches fall well below ~500 rows, consider `segmentby = 'pcf_name'` only (with `source_file_name` in `orderby`), which
needs a decompress/recompress of each chunk, and recheck reload DELETE performance, which relies on the segmentby filter.

**Done when.** Measured, and the segmentby either confirmed or changed.
