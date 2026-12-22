#!/bin/bash
# 020_masschange_settings.sh
# Runs once, on first initialisation of an empty data directory, after the image's
# 001_timescaledb_tune.sh. ALTER SYSTEM writes postgresql.auto.conf, which overrides the
# postgresql.conf written by timescaledb-tune. The entrypoint restarts PostgreSQL after the
# init scripts, so settings that need a restart take effect on that start.
#
# Two kinds of setting:
#   1. Policy settings: the same on every host. Always applied.
#   2. Host-sized settings: depend on the machine's memory and CPUs. timescaledb-tune sizes
#      them for the host it runs on; set the MASSCHANGE_PG_* variables to override, e.g. on
#      production to reproduce its current values exactly. Unset = keep timescaledb-tune's value.
#
# Existing databases are NOT affected: init scripts only run on an empty data directory.
# On production, the only setting below that is not yet applied is temp_file_limit.

set -euo pipefail

psql_sys() {
  psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER:-postgres}" --dbname postgres -qc "$1"
}

set_if() {  # set_if <name> <value-or-empty>
  if [ -n "$2" ]; then
    psql_sys "ALTER SYSTEM SET $1 = '$2';"
    echo "masschange settings: $1 = $2"
  fi
}

# --- 1. Policy settings (production values) -------------------------------------------
psql_sys "ALTER SYSTEM SET max_connections = 400;"
psql_sys "ALTER SYSTEM SET max_locks_per_transaction = 1024;"
psql_sys "ALTER SYSTEM SET max_wal_size = '8GB';"
psql_sys "ALTER SYSTEM SET min_wal_size = '512MB';"
psql_sys "ALTER SYSTEM SET checkpoint_timeout = '15min';"
psql_sys "ALTER SYSTEM SET checkpoint_completion_target = 0.9;"
psql_sys "ALTER SYSTEM SET bgwriter_delay = '50ms';"
psql_sys "ALTER SYSTEM SET bgwriter_lru_maxpages = 400;"
psql_sys "ALTER SYSTEM SET bgwriter_lru_multiplier = 4;"
psql_sys "ALTER SYSTEM SET \"timescaledb.max_background_workers\" = 16;"
# Caps temporary files per session, so a large cagg refresh cannot fill the data volume.
# Size it to free space; dev machines may want less.
psql_sys "ALTER SYSTEM SET temp_file_limit = '${MASSCHANGE_PG_TEMP_FILE_LIMIT:-50GB}';"

# --- 2. Host-sized settings (optional overrides) ---------------------------------------
# Production values, for reference:
#   shared_buffers 8221568 x 8kB (~62.7 GB)    effective_cache_size 24664704 x 8kB (~188 GB)
#   maintenance_work_mem 2047MB                work_mem 10276kB
#   max_worker_processes 83                    max_parallel_workers 64
#   max_parallel_workers_per_gather 32         wal_buffers 16MB
#   autovacuum_max_workers 10                  autovacuum_naptime 10s
set_if shared_buffers                  "${MASSCHANGE_PG_SHARED_BUFFERS:-}"
set_if effective_cache_size            "${MASSCHANGE_PG_EFFECTIVE_CACHE_SIZE:-}"
set_if maintenance_work_mem            "${MASSCHANGE_PG_MAINTENANCE_WORK_MEM:-}"
set_if work_mem                        "${MASSCHANGE_PG_WORK_MEM:-}"
set_if max_worker_processes            "${MASSCHANGE_PG_MAX_WORKER_PROCESSES:-}"
set_if max_parallel_workers            "${MASSCHANGE_PG_MAX_PARALLEL_WORKERS:-}"
set_if max_parallel_workers_per_gather "${MASSCHANGE_PG_MAX_PARALLEL_WORKERS_PER_GATHER:-}"
set_if wal_buffers                     "${MASSCHANGE_PG_WAL_BUFFERS:-}"

echo "masschange settings: applied; they take effect when the entrypoint restarts PostgreSQL"
