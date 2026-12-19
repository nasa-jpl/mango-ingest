# Bug: OFFRED `source_file_name` is truncated, so distinct files share one id

**Status (19 December 2026):** fixed in code by `59582f8` (id = full basename without extension; `pcf_name`/`unit`/`source_file_name` no longer truncated; reload DELETE parameterised and serialised per file). Historical data keeps the old ids until the migration in `pending-work/deferred-fixes-plan.md` (items 1-2); `value_str` truncation is item 3 there. The rest of this note is the original report, kept for context.

**Original status:** open. The truncation is certain (it follows from the code); whether it has caused collisions in practice is
**not yet shown**. Found 16 December 2026 on the dev database while verifying the `offred-performance-optimisations`
branch (commit `b4aac28` on the unsquashed branch, plus `offred-predeploy-fixes.patch`).
**Severity:** high if collisions occur: rows can be duplicated or silently deleted. The code predates the branch, so
production would be affected too.
**Blocks:** loader go-live, until checked against production's ingest history (query under "Is it happening?").

**Correction (16 December, 17:57):** the dev duplicates that prompted this report are **not** explained by it. The id
`40300NYA4220010052` belongs to a single file, ingested once, yet holds ~10 rows per (pcf_name, timestamp). See
"Related defect: `pcf_name` truncated to 11 characters", which is the likelier cause of those duplicates.

---

## Summary

The OFFRED reader stores, in every row's `source_file_name`, a shortened id cut from fixed character positions of the
input file name. The cut drops several fields of the name, including the file's own start and end times, so different
input files map to the same id. The loader treats that id as "this file" when replacing data on (re)ingest:

- files with the same id ingested **concurrently** both insert, giving **duplicate rows**;
- files with the same id ingested **one after another**: the later file's `DELETE` removes the earlier file's rows in its
  time window, so where the files only partly overlap, **rows are silently lost**.

## Where

| What | Location (branch `offred-performance-optimisations`) |
| --- | --- |
| Id derivation | `src/masschange/ingest/executor/datafilereaders/base_offred.py:406–411`, `get_source_file_id()`: `return os.path.basename(source_file_name)[7:29].replace('_','')` |
| Id written into every row | `base_offred.py:238–239` (`fname_id = cls.get_source_file_id(filename)`) |
| In-memory column width | `base_offred.py:130`: `DerivedAsciiDataFileReaderColumn(name=SOURCE_FILE_COLUMN_NAME, np_type='U19', ...)` (19 characters) |
| Table column | `src/masschange/dataproducts/implementations/gracefo/offred/offred.py:32`: `source_file_name VARCHAR(100)` |
| Replacement on ingest | `src/masschange/ingest/executor/ingest.py:111–176`: `delete_overlapping_data()` → `delete_overlapping_data_by_source_fname()`, which deletes `WHERE source_file_name = '<id>' AND timestamp BETWEEN <window>` (window = the file's data span, padded to at least 4 hours), then the new rows are COPYed in the same transaction (`ingest_file_to_db`, `ingest.py:~313`) |
| Input file name pattern | `.../datafilereaders/gracefo/offred/offred.py:9–11`: `^(?P<instrument_id>GF[12])_CX_[A-Z0-9]+_[A-Z]{3}_[4D]_\d+_\d{4}_(?P<start_time>\d{11})_(?P<end_time>\d{11})\.out` |
| Compression layout | `source_file_name` is a `segmentby` column (with `pcf_name`) on both OFFRED hypertables |

## How the id is built

```
GF1_CX_40300_NYA_4_220010052_<4 digits>_<start 11 digits>_<end 11 digits>.out
       |<------ chars 7..29 ------>|
       40300_NYA_4_220010052_   -> remove '_' ->  40300NYA4220010052   (stored id)
```

Kept: the `[A-Z0-9]+` field, the 3-letter field, the `[4D]` field and the `\d+` field.
Dropped: the 4-digit field, the start time and the end time.

The slice is positional, but the first field is variable-width (`[A-Z0-9]+`) and so is the `\d+` field. With other
widths the slice would cut through a field or take part of the next one. On the dev data all ids seen are 18
characters (5 + 3 + 1 + 9), so this has not happened there, but nothing guarantees it.

## Mechanism

The replace-on-ingest transaction is: `DELETE` rows with this id in the padded window, `COPY` the new rows, enqueue a cagg
refresh, commit. Nothing serialises ingests that share an id (the ingest manager claims files individually; 4 OFFRED
workers run in parallel).

1. **Concurrent, same id → duplicates.** Worker 1 deletes (nothing yet), worker 2 deletes (cannot see worker 1's
   uncommitted rows), both insert, both commit. Every record present in both files is now stored twice under one id.
2. **Sequential, same id → loss.** File A is loaded. File B (same id, overlapping window) is loaded later: its `DELETE`
   removes all of A's rows inside B's window, including rows that are only in A. Those rows are gone, with no error.
3. **Reloading a file** deletes, in its window, the rows of every other file with the same id.

## Is it happening?

Collisions need two or more input files with the same stored id. The ingest manager keeps every full path, so this can
be counted directly (chars 8–29 in SQL = `[7:29]` in Python):

```sql
SELECT replace(substr(regexp_replace(src_filepath, '^.*/', ''), 8, 22), '_', '') AS stored_id,
       count(*) AS files, min(ingest_started_at) AS first_ingest, max(ingest_started_at) AS last_ingest,
       string_agg(regexp_replace(src_filepath, '^.*/', ''), E'\n' ORDER BY ingest_started_at) AS file_names
FROM _ingestmgr_crawled_files
WHERE src_filepath ~ 'GF[12]_CX_' AND status = 'INGEST_SUCCESS'
GROUP BY 1 HAVING count(*) > 1
ORDER BY files DESC
LIMIT 20;
```

- **No rows** (on production, over the whole history): no collisions so far; the fix is preventive.
- **Rows:** compare each group's file names (4-digit field, start/end times) and ingest times. Overlapping ingest times
  mean duplicates (case 1); later files overlapping earlier ones in time mean deleted rows (case 2).

Dev result for the id first suspected: one file, `GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221.out`,
ingested once (01:17:20–01:19:00 UTC, 17 December). So that id has no collision.

## Related defect: `pcf_name` truncated to 11 characters (likelier cause of the dev duplicates)

Same class of bug, in the same reader: fixed-width numpy string columns narrower than the table columns.

| Column | Reader (`base_offred.py`) | Table (`offred.py`) |
| --- | --- | --- |
| `source_file_name` | `np_type='U19'` (line 130), filled with an 18-char positional slice | `VARCHAR(100)` |
| `pcf_name` | `np_type='U11'` (line 131) | `VARCHAR(15)` |
| `unit` | `np_type='U4'` (line 133) | `VARCHAR(15)` |
| `obt_type` | `np_type='U4'` (line 129) | `VARCHAR(4)` |

`pcf_name` is built at `base_offred.py:232` as `PREFIX.ext` from each data column's header. numpy silently truncates any
name longer than 11 characters, so distinct fields whose names agree in their first 11 characters become one series.
Each file row is expanded into one output row per data column (`np.tile` over the timestamps), so N colliding columns
give N rows per (pcf_name, timestamp): identical rows where the colliding fields happen to have equal values, differing
rows otherwise. That matches the dev numbers below (one file, ~10 rows per key, about 2/3 identical). `unit` is
truncated the same way at 4 characters.

Checks:

```sql
-- Stored names at exactly the 11-char limit suggest truncation
SELECT length(pcf_name) AS len, count(DISTINCT pcf_name) AS names
FROM public.gracefo_offred_00_gf1 GROUP BY 1 ORDER BY 1;
```

```bash
# In the input file: data-column names that collide once truncated to 11 characters
# (header is line 1; the first 4 columns are UTC, OBT_Integer, OBT_Fraction, OBT_Type)
head -1 GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221.out | tr '\t' '\n' | tail -n +5 \
  | awk '{ n = $0; split(n, p, "."); full = toupper(p[1]) "." p[2]; print substr(full, 1, 11) "\t" full }' \
  | sort | awk -F'\t' '{ c[$1]++; f[$1] = f[$1] " " $2 } END { for (k in c) if (c[k] > 1) print c[k], k, f[k] }' \
  | sort -rn | head
# And whether the file itself repeats timestamps (expect 0 if every OBT is unique)
tail -n +3 GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221.out | cut -f2,3 | sort | uniq -d | wc -l
```

Fix: size every derived string column to the table column (or derive the numpy width from the data), and fail loudly
if a value would not fit, rather than truncating. Existing data with truncated `pcf_name` can only be corrected by
re-ingesting the affected files.

## Evidence that prompted the investigation (dev database, small ingest of ~1 day, 16 December)

Duplicate keys `(pcf_name, source_file_name, timestamp)`:

| Hypertable | Rows | Duplicated keys |
| --- | --- | --- |
| gracefo_offred_00_gf1 | 57,271,376 (77 ids) | 5,588,860 |
| gracefo_offred_00_gf2 | 22,986,052 (54 ids) | 1,350,247 |

Rows per duplicated key (gf1). "identical" = every row of the key has the same `obt_type, unit, value_*`:

| rows per key | keys | identical | rows differ |
| --- | --- | --- | --- |
| 2 | 3,233,298 | 2,133,666 | 1,099,632 |
| 3–9 | 74,657 | 41,612 | 33,045 |
| 10 | 2,269,784 | 1,480,314 | 789,470 |
| 11–12 | 11,121 | 6,787 | 4,334 |

Ids with the most excess rows (gf1): `40300NYA4220010052` 7,603,860 rows over 760,320 distinct (pcf_name, timestamp)
(10.0009×, one file); `40300NYA4220010403`, `40300NYA4220011022` similar; `6107[345]NYA4220010052` and siblings exactly
2× (806,400 over 403,200). Whether these are single files too is answered by the query under "Is it happening?".

## Scope

- **Production:** the code path predates the branch. Whether any collisions occurred is answered by the ingest-manager
  query above, run on production. The gf1 chunk starting 2020-02-06 09:00 (95.5M rows, ~2x normal) may be a collision,
  `pcf_name` truncation, or simply dense data.
- **Caggs:** min/max aggregates are unaffected by exact duplicates, but rows lost in case 2 are missing from them too.
  Any count-based aggregate or API row count is inflated by duplicates.
- **Compression:** `source_file_name` is a `segmentby` column. Today ~10 files share a segment. A per-file id multiplies
  the number of segments per chunk and lowers rows per batch (gf1 measured 834, gf2 693, against a 500 minimum), and
  with it the compression ratio. This must be measured before choosing the fix.

## Open question (decides the fix)

What do the dropped fields mean: the 4-digit field, and the start/end times?

- **(a) Versions / re-deliveries of the same dump**, where a later file is meant to replace an earlier one. Then the
  short id is deliberate and correct as a "dump id", and the bugs are the race and the partial-overlap deletion.
- **(b) Distinct files that overlap in time** (e.g. separate downlinks of overlapping data). Then the id is wrong and must
  identify the individual file.

## Fix options

### If (a): keep the id, make replacement safe

1. Serialise ingests per id: take `pg_advisory_xact_lock(hashtext('offred:' || <table> || ':' || <id>))` at the start
   of the delete + COPY transaction, so two files with one id can never interleave.
2. Make "latest wins" explicit, since load order is not guaranteed to be delivery order: compare the dropped fields
   (version / end time) and skip a file older than the one already stored, or delete the id's rows over the union of
   both files' windows rather than only the new file's window.
3. Clean up existing duplicates (below).

### If (b): store a per-file id

1. Derive the id from the regex groups instead of a positional slice: either the whole basename without the extension
   (up to ~60 characters; fits `VARCHAR(100)`) or a compact form that keeps all fields.
2. Widen the in-memory column (`np_type='U19'` at `base_offred.py:130`) to match.
3. Transition: rows already stored under the short id will not be matched by a reload under the new id. Either
   re-ingest affected periods (delete by short id and window, then load each file once under its new id), or keep a
   fallback in `delete_overlapping_data_by_source_fname` that also deletes the legacy short id in the window, and
   accept that it removes the siblings' rows until those are reloaded.
4. Measure batch fill and compression ratio on a few chunks with per-file ids before rolling out (segmentby change).
5. Still serialise ingests per file id (two crawls of one file could race the same way).

### Either way

- Escape the id in the `DELETE` (it is interpolated into the SQL string at `ingest.py:~170`); pass it as a parameter.
- Add a dev check that fails on duplicates of the real key (`verify_offred_init.sql` B7), once the real key is defined
  (it may need `obt_type` and/or `unit` if one file legitimately holds several rows per series and time).

## Cleaning existing data

Exact duplicates (all columns equal) can be removed per chunk without reloading, but on compressed chunks this
decompresses the affected batches; doing it as a re-ingest of the affected files is usually simpler. Rows that differ
between overlapping files need a rule (which file wins) before they can be resolved. Rows lost under case 2 can only be
recovered by re-ingesting the files concerned. To size the problem on production, run the per-key duplicate query on a
few sample chunks (by time window, using the hypertable) rather than across the whole table.

```sql
-- Duplicate keys in one 3-hour window (run on a few windows across the mission)
SELECT count(*) AS rows, count(DISTINCT (pcf_name, source_file_name, "timestamp")) AS distinct_keys,
       count(DISTINCT source_file_name) AS ids
FROM public.gracefo_offred_00_gf1
WHERE "timestamp" >= '<window start>' AND "timestamp" < '<window start>'::timestamptz + interval '3 hours';
```
