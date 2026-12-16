# Pre-deployment operational steps

Steps required on the production database before the updated loader can go live.
All loader code changes are on branch `offred-performance-optimisations` (pushed).
The loader stays disabled throughout until step 10.

---

## 1. Resume gf2 compression

The run was interrupted by the 9 December reboot at 1,426 of ~10,615 chunks (~59 chunks/h, 4 sessions).
The four 2037 chunks are excluded via `p_to = '2030-01-01'`.

```bash
for k in 0 1 2 3; do
  docker compose exec -d mango-db sh -c "PGOPTIONS='-c statement_timeout=0 -c lock_timeout=30s' psql -X -U postgres -d masschange -c \"CALL compression_trial.compress_range_ht('gracefo_offred_00_gf2', '-infinity', '2030-01-01', $k, 4, NULL);\" > /tmp/compress_gf2_w$k.log 2>&1"
done
```

Check progress with the runbook's monitoring queries (add `WHERE hypertable = 'gracefo_offred_00_gf2'`).
Run F1–F4 final checks once complete.

---

## 2. Index swap on both hypertables

Loader must be stopped. Repeat for gf2.

```sql
-- gf1
CREATE INDEX gracefo_offred_00_gf1_pcf_name_timestamp_idx
    ON public.gracefo_offred_00_gf1 (pcf_name, "timestamp" DESC)
    WITH (timescaledb.transaction_per_chunk);
DROP INDEX public.gracefo_offred_00_gf1_pcf_name_idx;

-- gf2
CREATE INDEX gracefo_offred_00_gf2_pcf_name_timestamp_idx
    ON public.gracefo_offred_00_gf2 (pcf_name, "timestamp" DESC)
    WITH (timescaledb.transaction_per_chunk);
DROP INDEX public.gracefo_offred_00_gf2_pcf_name_idx;
```

Keep `source_file_name_idx` and `timestamp_idx` until the loader is confirmed in production.

---

## 3. Set temp_file_limit

```sql
ALTER SYSTEM SET temp_file_limit = '50GB';
SELECT pg_reload_conf();
```

Size to available free space. One cagg refresh wrote ~6 GB of temporary files on a single chunk.

---

## 4. Drop 1980 chunks (time-zero rows)

First, confirm nothing legitimate predates 2018:

```sql
SELECT hypertable_name, min(range_start), count(*)
FROM timescaledb_information.chunks
WHERE hypertable_name IN ('gracefo_offred_00_gf1', 'gracefo_offred_00_gf2')
  AND range_end <= '2018-01-01'
GROUP BY 1;
```

Then drop:

```sql
SELECT drop_chunks('public.gracefo_offred_00_gf1', older_than => '2018-01-01'::timestamptz);
SELECT drop_chunks('public.gracefo_offred_00_gf2', older_than => '2018-01-01'::timestamptz);
```

Expected: ~2.27M rows removed from gf1, ~1.97M from gf2 (all in the single 1980-01-06 chunk of each).
This collapses the ~1M pending cagg invalidations into the real ~29,000–31,000 hours of mission data,
making the full cagg refresh in step 6 feasible.

---

## 5. Investigate 2037 GF2 block

264,556,623 rows from 259 files, 4 chunks (2037-01-21 21:00 to 2037-01-22 09:00), timestamps 23:53:38–08:22:51.
gf1 has no equivalent.

Determine whether this is real data with a constant time offset (and if so, what offset and where it belongs),
or garbage. No long queries across gf2 while a compression run is still going.

The updated loader now rejects rows more than 1 day in the future, so no new 2037 rows will be ingested.
The existing block must be moved to its correct times or deleted before the full cagg refresh (step 6),
to avoid a spurious 2037 spike in the materialized views.

---

## 6. Duplicate check on gf1 chunk `_hyper_1979_96412_chunk`

Chunk starting 2020-02-06 09:00, 95.5M rows — roughly twice the normal count.
Check whether it was loaded twice before the full cagg refresh.

```sql
SELECT pcf_name, source_file_name, count(*) AS n
FROM _timescaledb_internal._hyper_1979_96412_chunk
GROUP BY 1, 2
HAVING count(*) > 1
LIMIT 20;
```

---

## 7. Full cagg refresh of both hypertables

Must follow steps 4 and 5. Refresh f5l01 first, then each level in order (f5l02 reads f5l01, etc.).
Do not use `force => true` or NULL bounds: without the 1980 rows the real invalidation range is
~29,000 hours for gf1 and ~31,000 hours for gf2 — `refresh_continuous_aggregate(cagg, NULL, NULL)`
only recomputes invalidated regions.

The cagg refresher service handles this automatically once the ingest queue is populated; for the
initial full refresh over the existing data, trigger it by enqueuing a refresh spanning the full
data range, or run it directly in time-window batches to stay within the OOM limit.

Before starting: check the pending invalidation count is in the expected range (not millions):

```sql
SELECT h.table_name, count(*) AS pending
FROM _timescaledb_catalog.continuous_aggs_hypertable_invalidation_log l
JOIN _timescaledb_catalog.hypertable h ON h.id = l.hypertable_id
GROUP BY 1;
```

---

## 8. Verify DELETE behaviour on compressed data

Run the loader's exact DELETE (padded 4-hour window + source_file_name) inside a transaction on a
real compressed file, confirm no rows are decompressed and the plan shows `Batches deleted`:

```sql
BEGIN;
SET timescaledb.max_tuples_decompressed_per_dml_transaction = 0;
EXPLAIN (ANALYZE, BUFFERS)
DELETE FROM public.gracefo_offred_00_gf1
WHERE source_file_name = '<a compressed file name>'
  AND "timestamp" >= '<file_start - 2h>'::timestamptz
  AND "timestamp" <= '<file_end   + 2h>'::timestamptz;
ROLLBACK;
```

Expected: `Batches deleted: N`, `Tuples decompressed: 0`.

---

## 9. Loader go-live

1. Deploy the updated image (branch `offred-performance-optimisations`).
2. Enable ingest workers and restart policy.
3. Monitor the catch-up from 2026-05-13 to current.
4. Once caught up, enable the columnstore policy on both hypertables:

```sql
-- find the job ids
SELECT job_id, hypertable_name FROM timescaledb_information.jobs
WHERE proc_name = 'policy_compression'
  AND hypertable_name IN ('gracefo_offred_00_gf1', 'gracefo_offred_00_gf2');

-- enable each
SELECT alter_job(<job_id_gf1>, scheduled => true);
SELECT alter_job(<job_id_gf2>, scheduled => true);
```

5. Re-enable the ensure script's worker restart policy.

---

## 10. Post go-live (non-blocking)

- Measure the caggs (Appendix B of the original plan), then consider compressing their materialization hypertables.
- Review `source_file_name_idx` and `timestamp_idx` usage in `pg_stat_all_indexes` after a representative period; drop if unused.
- Archive `compression_trial` schema: `DROP SCHEMA compression_trial CASCADE` (back up results tables first).
- Handle optional cleanup: orphaned files from the 9 December crash, `stop_grace_period` already applied.
