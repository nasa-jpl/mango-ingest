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
legacy-id rows survive and the file's data is duplicated. No fallback deletes legacy ids: that would also delete the rows
of every other file sharing the legacy id. Avoid reloading historical OFFRED files (e.g. by re-crawl) until this item is
done, or accept duplicates that this item then cleans up.

**Plan.**
1. From the ingest manager history (`_ingestmgr_crawled_files`, `status = 'INGEST_SUCCESS'`), map each legacy id to the
   basenames that produced it (legacy id = `replace(substr(<basename>, 8, 22), '_', '')`; see the query in the bug note).
2. Legacy ids produced by exactly one file: rewrite in place,
   `UPDATE <table> SET source_file_name = '<basename without .out>' WHERE source_file_name = '<legacy id>'`, one id at a time
   and time-bounded by the file's span, to limit decompression of compressed chunks (lift
   `timescaledb.max_tuples_decompressed_per_dml_transaction` with `SET LOCAL`, as ingest does).
3. Legacy ids produced by several files: these rows may be duplicated or partly deleted, and cannot be attributed to a
   file. Delete them over the union of those files' time windows, then reingest each of those files once (under its new id).
4. Recompress the affected chunks (the cagg refresher's recompression sweep picks up partially-compressed chunks) and
   let the reingests' refresh requests update the caggs.

**Done when.** No `source_file_name` in either OFFRED hypertable lacks the `GF[12]_CX_` prefix, and the duplicate-key
check of item 2 finds none.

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
