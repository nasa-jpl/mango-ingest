"""
Continuous-aggregate refresher service.

Consumes the cagg refresh request queue written by the ingest workers (see db/data/caggrefreshqueue.py), refreshing every
aggregation level of each dataset over its requested windows, lowest level first, then deleting the requests.  For
products with RECOMPRESS_AFTER_RELOAD, it then recompresses the chunks those windows left partially compressed, once per
chunk (see db/data/compression.py), and, when idle, periodically sweeps for any such chunk left partially compressed.

The unit of work is a dataset, guarded by a per-dataset session-level advisory try-lock, so any number of replicas may
run safely: concurrent refreshes within one cagg hierarchy are impossible, while distinct datasets refresh in parallel.
The refreshes run on the connection holding the lock, so the lock outlives any refresh still running server-side.

TimescaleDB (2.26.3+) also registers each refresh batch's window in _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges
and refuses an overlapping refresh (LockNotAvailable).  That happens despite the advisory lock if another client
refreshes the same caggs, or if a stale registration survives a database restart and its PID is reused by an unrelated
live backend.  On such a conflict the registrations involved are logged and any stale ones deleted; the dataset is then
retried at once if any were deleted, otherwise after a short pause.
"""
import argparse
import logging
import os
import time
from contextlib import contextmanager
from datetime import timedelta
from typing import Collection, Dict, Iterator, List, Optional, Tuple

import psycopg2
import psycopg2.errors

from masschange.db.conn import get_db_cursor
from masschange.dataproducts.utils import get_time_series_dataproducts
from masschange.db.data.caggrefreshqueue import DatasetKey, list_pending_datasets, claim, complete, record_failure, \
    list_pending_spans
from masschange.db.data.caggs import cagg_name_like_pattern, refresh_dataset_windows, merge_spans
from masschange.db.data.compression import recompress_reloaded_chunks, list_partially_compressed_chunks, \
    recompress_chunk, PartiallyCompressedChunk
from masschange.utils.logging import configure_root_logger

log = logging.getLogger()

# Arbitrary fixed int4 key identifying cagg-refresh advisory locks, to avoid collision with any other advisory lock use.
# The second key is hashtext(<dataset base table name>). A hash collision between two datasets would only serialise
# their refreshes.
CAGG_REFRESH_ADVISORY_LOCK_NAMESPACE = 0x6D636167  # 'mcag'

# How often the server checks, during a long-running refresh, that this client is still connected.  Without it, a
# refresh whose client died keeps running to completion, holding its TimescaleDB refresh-window registrations.
CLIENT_CONNECTION_CHECK_INTERVAL = '10s'

# Pause before retrying a dataset whose refresh conflicted with another refresh
CONFLICT_RETRY_DELAY = timedelta(seconds=30)

# Most work one dataset is given per pass, as a total span of requested base-table windows and a request count.  Each
# pass visits every pending dataset, so this bounds how long one dataset's backlog (e.g. OFFRED catch-up, or the
# full-span request made when caggs are regenerated) can hold back the others, and how much work a crash or restart
# mid-cascade throws away.
DEFAULT_MAX_SPAN_PER_PASS = timedelta(hours=6)
DEFAULT_MAX_REQUESTS_PER_PASS = 1000

# Recompression sweep: when idle, at most this often, the refresher recompresses chunks of RECOMPRESS_AFTER_RELOAD
# products left partially compressed (e.g. skipped on a lock timeout, or reloaded while the product was excluded), at
# most this many chunks per sweep.  Chunks overlapping a pending refresh request are left to the refresh path.
DEFAULT_RECOMPRESS_SWEEP_INTERVAL = timedelta(minutes=15)
DEFAULT_RECOMPRESS_SWEEP_MAX_CHUNKS = 20


@contextmanager
def dataset_refresh_lock(table_name: str) -> Iterator[Tuple[bool, object]]:
    """
    Try to take the per-dataset refresh lock, yielding (acquired, cur).  cur is an autocommit cursor on the connection
    holding the lock: run the refreshes on it, so that the lock is only released once no refresh of this dataset can
    still be running for this client (if the client dies, the server ends the refresh and the session together).
    The lock is released explicitly at the end of the context, since pooled connections outlive it.
    """
    lock_params = {'namespace': CAGG_REFRESH_ADVISORY_LOCK_NAMESPACE, 'lock_name': table_name}
    with get_db_cursor(autocommit=True) as cur:
        cur.execute(f"SET client_connection_check_interval = '{CLIENT_CONNECTION_CHECK_INTERVAL}';")
        cur.execute("SELECT pg_try_advisory_lock(%(namespace)s, hashtext(%(lock_name)s));", lock_params)
        acquired = cur.fetchone()[0]
        try:
            yield acquired, cur
        finally:
            try:
                if acquired:
                    cur.execute("SELECT pg_advisory_unlock(%(namespace)s, hashtext(%(lock_name)s));", lock_params)
                cur.execute("RESET client_connection_check_interval;")
            except psycopg2.Error as e:
                # e.g. the connection was lost, which releases the session's lock anyway
                log.warning(f'Failed to release cagg refresh lock for {table_name}: {e}')


# Registered refresh windows of one dataset's caggs, with the backend now holding each registration's PID.
# A registration is stale if its backend is gone, or if its PID now belongs to a backend started after the registration
# was made, which therefore cannot have made it (the PID was reused, e.g. after a database restart killed the
# registering refresh).  Relies on TimescaleDB catalog internals (2.26.3+).
#
# Note: no filter on pg_backend_pid().  These functions are always called on pool connections that never make refresh
# registrations themselves.  Filtering out the pool connection's own PID would miss stale registrations whose original
# PID was reused by that pool connection; the is_stale check below handles all cases safely (a pool connection always
# starts after any pre-existing registration with its PID, so is_stale is correctly True for such rows).
_REFRESH_REGISTRATIONS_CTE = """
    WITH registrations AS (
        SELECT r.ctid AS registration_ctid, c.user_view_name, r.start_range, r.end_range, r.pid, r.created_at,
               a.client_addr, a.backend_start,
               a.pid IS NULL OR a.backend_start > r.created_at AS is_stale
        FROM _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges r
        JOIN _timescaledb_catalog.continuous_agg c ON c.mat_hypertable_id = r.materialization_id
        LEFT JOIN pg_stat_activity a ON a.pid = r.pid
        -- is_stale assumes a monotonic server clock; re-verify catalog semantics on each TimescaleDB upgrade.
        WHERE c.user_view_name LIKE %(prefix)s ESCAPE '\\'
    )
"""


# SQLSTATEs (beyond class 08, connection exception) meaning the server went away rather than the refresh failing
_SERVER_UNAVAILABLE_SQLSTATES = {'57P01', '57P02', '57P03'}  # admin_shutdown, crash_shutdown, cannot_connect_now


def _is_database_unavailable(e: psycopg2.Error, conn) -> bool:
    """
    Whether e means the database (or the connection to it) is unavailable, rather than that the refresh itself failed.
    psycopg2 also raises OperationalError for resource limits (e.g. temp_file_limit, out of memory, disk full) and
    statement cancellation, which are failures of the refresh and must back off like any other.
    """
    if isinstance(e, psycopg2.InterfaceError) or conn.closed:
        return True
    if not isinstance(e, psycopg2.OperationalError):
        return False
    if e.pgcode is None:
        return True  # raised client-side, e.g. the server closed the connection unexpectedly
    return e.pgcode.startswith('08') or e.pgcode in _SERVER_UNAVAILABLE_SQLSTATES


def describe_refresh_registrations(table_name: str) -> str:
    """
    Describe TimescaleDB's registered refresh windows for the caggs of the dataset with base table table_name, with the
    backend holding each, for diagnosing a refresh conflict.  Never raises.
    """
    sql = _REFRESH_REGISTRATIONS_CTE + """
        SELECT user_view_name,
               _timescaledb_functions.to_timestamp(start_range), _timescaledb_functions.to_timestamp(end_range),
               pid, created_at, client_addr, backend_start, is_stale
        FROM registrations
        ORDER BY user_view_name, start_range
    """
    try:
        with get_db_cursor() as cur:
            cur.execute(sql, {'prefix': cagg_name_like_pattern(table_name)})
            rows = cur.fetchall()
    except Exception as e:
        return f'(could not read refresh registrations: {e})'

    if len(rows) == 0:
        return '(no other refresh registrations found)'
    lines = []
    for view, start, end, pid, created_at, client_addr, backend_start, is_stale in rows:
        if backend_start is None:
            holder = f'pid {pid}: status unknown (pg_stat_activity access unavailable or backend gone)'
        elif is_stale:
            holder = f'STALE: pid {pid} was reused by a backend started later ({backend_start})'
        else:
            holder = f'held by pid {pid} from {client_addr} (backend started {backend_start})'
        lines.append(f'{view} [{start}, {end}) registered {created_at}: {holder}')
    return '\n  '.join(lines)


def clear_stale_refresh_registrations(table_name: str) -> int:
    """
    Delete stale refresh-window registrations (see _REFRESH_REGISTRATIONS_CTE) of the caggs of the dataset with base
    table table_name, which would otherwise block overlapping refreshes until the backend reusing their PID exits.
    Takes the lock TimescaleDB takes to register a window, so that this cannot interleave with a registration.
    Returns the number of registrations deleted, or 0 if they could not be deleted.  Never raises.
    """
    sql = _REFRESH_REGISTRATIONS_CTE + """
        DELETE FROM _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges r
        USING registrations s
        WHERE r.ctid = s.registration_ctid AND s.is_stale
        RETURNING s.user_view_name, s.pid, s.created_at
    """
    try:
        with get_db_cursor() as cur:
            cur.execute("SET LOCAL lock_timeout = '10s';")
            cur.execute("LOCK TABLE _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges "
                        "IN SHARE UPDATE EXCLUSIVE MODE;")
            cur.execute(sql, {'prefix': cagg_name_like_pattern(table_name)})
            deleted = cur.fetchall()
    except Exception as e:
        log.error(f'Failed to clear stale cagg refresh registrations for {table_name}: {e}')
        return 0

    for view, pid, created_at in deleted:
        log.warning(f'Cleared stale refresh registration of {view} by pid {pid}, registered {created_at}')
    return len(deleted)


class CaggRefresher:
    def __init__(self, poll_sleep_delay: timedelta, excluded_product_ids: Collection[str] = (),
                 max_span_per_pass: timedelta = DEFAULT_MAX_SPAN_PER_PASS,
                 max_requests_per_pass: int = DEFAULT_MAX_REQUESTS_PER_PASS,
                 recompress_sweep_interval: Optional[timedelta] = DEFAULT_RECOMPRESS_SWEEP_INTERVAL,
                 recompress_sweep_max_chunks: int = DEFAULT_RECOMPRESS_SWEEP_MAX_CHUNKS):
        self.poll_sleep_delay = poll_sleep_delay
        self.recompress_sweep_interval = recompress_sweep_interval  # None disables the sweep
        self.recompress_sweep_max_chunks = recompress_sweep_max_chunks
        self.next_recompress_sweep_at = 0.0  # monotonic time; sweep on the first idle pass
        self.max_span_per_pass = max_span_per_pass
        self.max_requests_per_pass = max_requests_per_pass
        self.db_error_sleep_delay = timedelta(seconds=60)
        self.excluded_product_ids = set(excluded_product_ids)
        # monotonic time before which a dataset whose refresh conflicted is not retried
        self.conflict_retry_after: Dict[DatasetKey, float] = {}

    def run(self, loop_forever: bool = False):
        while True:
            try:
                processed_count = self.process_pending()
            except Exception as e:
                if not loop_forever:
                    raise  # a one-shot run must end, so it fails rather than retrying
                if isinstance(e, psycopg2.OperationalError):
                    log.warning(f'Database unavailable, retrying in {self.db_error_sleep_delay.total_seconds():.0f}s: {e}')
                else:
                    log.error(f'Unexpected error in process_pending(), retrying in {self.db_error_sleep_delay.total_seconds():.0f}s: {e}')
                time.sleep(self.db_error_sleep_delay.total_seconds())
                continue

            if processed_count == 0:
                if not loop_forever:
                    log.debug('No refresh requests pending - terminating cagg refresher')
                    return
                self.sweep_if_due()
                time.sleep(self.poll_sleep_delay.total_seconds())

    def sweep_if_due(self) -> None:
        """Run the recompression sweep if enabled and due.  Never raises."""
        if self.recompress_sweep_interval is None or time.monotonic() < self.next_recompress_sweep_at:
            return
        self.next_recompress_sweep_at = time.monotonic() + self.recompress_sweep_interval.total_seconds()
        try:
            self.sweep_partially_compressed_chunks()
        except Exception as e:
            log.warning(f'Recompression sweep failed: {e}')

    def sweep_partially_compressed_chunks(self) -> int:
        """
        Recompress up to recompress_sweep_max_chunks partially-compressed chunks of the datasets of non-excluded
        RECOMPRESS_AFTER_RELOAD products, skipping chunks overlapping a pending refresh request (the refresh path will
        recompress them, and their reload may still be in progress) and datasets held by another refresher.
        Returns the number of chunks recompressed.
        """
        products_by_id = {}  # one product per id (a subclass, e.g. a test stub, may share its parent's id)
        for product in get_time_series_dataproducts():
            if product.RECOMPRESS_AFTER_RELOAD and product.get_full_id() not in self.excluded_product_ids:
                products_by_id.setdefault(product.get_full_id(), product)
        products = list(products_by_id.values())
        if len(products) == 0:
            return 0

        pending_spans_by_table: Dict[str, List] = {}
        for key, spans in list_pending_spans([product.get_full_id() for product in products]).items():
            try:
                pending_spans_by_table.setdefault(key.to_dataset().get_table_name(), []).extend(spans)
            except Exception as e:
                log.warning(f'Recompression sweep: could not resolve dataset {key}: {e}')

        candidates_by_table: Dict[str, List[PartiallyCompressedChunk]] = {}
        for product in products:
            for chunk in list_partially_compressed_chunks(product.get_table_name_prefix()):
                if not _is_dataset_table_of(product, chunk.hypertable_name):
                    continue
                pending_spans = pending_spans_by_table.get(chunk.hypertable_name, [])
                if any(chunk.range_start < span.end and chunk.range_end > span.begin for span in pending_spans):
                    continue
                candidates_by_table.setdefault(chunk.hypertable_name, []).append(chunk)

        recompressed_count = 0
        for table_name, chunks in candidates_by_table.items():
            budget = self.recompress_sweep_max_chunks - recompressed_count
            if budget <= 0:
                break
            with dataset_refresh_lock(table_name) as (acquired, _):
                if not acquired:
                    log.debug(f'Recompression sweep: {table_name} is held by another refresher - skipping')
                    continue
                for chunk in chunks[:budget]:
                    log.info(f'Recompression sweep: recompressing {chunk.schema}.{chunk.name} of {table_name}')
                    try:
                        recompress_chunk(chunk.schema, chunk.name)
                        recompressed_count += 1
                    except Exception as e:
                        log.warning(f'Recompression sweep: recompressing {chunk.schema}.{chunk.name} failed: {e}')

        remaining_count = sum(len(chunks) for chunks in candidates_by_table.values()) - recompressed_count
        if recompressed_count > 0 or remaining_count > 0:
            log.info(f'Recompression sweep recompressed {recompressed_count} chunk(s); '
                     f'{remaining_count} left for later sweeps')
        return recompressed_count

    def process_pending(self) -> int:
        """Make one pass over all datasets with pending requests. Returns the number of datasets processed."""
        processed_count = 0
        for key in list_pending_datasets():
            if key.product_id_str in self.excluded_product_ids:
                continue
            if time.monotonic() < self.conflict_retry_after.get(key, 0):
                continue
            if self.process_dataset(key):
                processed_count += 1
        return processed_count

    def process_dataset(self, key: DatasetKey) -> bool:
        """
        Refresh all caggs of one dataset over its oldest pending windows, up to the per-pass limits, then delete those
        requests.
        Returns False if the dataset was skipped because another refresher holds it, or its refresh conflicted with
        another refresh (it is then retried after CONFLICT_RETRY_DELAY).
        """
        try:
            dataset = key.to_dataset()
            table_name = dataset.get_table_name()
        except Exception as e:
            # e.g. a product which no longer exists - leave the requests for an operator, but back off
            log.error(f'Failed to resolve dataset {key} for cagg refresh: {e}')
            ids, _ = claim(key)
            if ids:
                record_failure(key, ids, f'dataset resolution failed: {e}')
            return True

        with dataset_refresh_lock(table_name) as (acquired, lock_cur):
            if not acquired:
                log.debug(f'cagg refresh of {table_name} is held by another refresher - skipping')
                return False

            ids, spans = claim(key, max_span=self.max_span_per_pass, max_count=self.max_requests_per_pass)
            if not ids:
                return True

            start = time.perf_counter()
            try:
                refresh_dataset_windows(dataset, spans, cur=lock_cur)
            except psycopg2.errors.LockNotAvailable as e:
                # Another refresh holds an overlapping window.  Batches refreshed so far are committed, and the requests
                # are kept, so retry shortly; not a failure of the dataset, so no backoff.
                log.warning(f'Cagg refresh of {table_name} conflicted with another refresh: {str(e).strip()}\n'
                            f'  {describe_refresh_registrations(table_name)}')
                if clear_stale_refresh_registrations(table_name) > 0:
                    log.info(f'Retrying cagg refresh of {table_name} now that stale registrations are cleared')
                else:
                    self.conflict_retry_after[key] = time.monotonic() + CONFLICT_RETRY_DELAY.total_seconds()
                    log.info(f'Retrying cagg refresh of {table_name} in {CONFLICT_RETRY_DELAY.total_seconds():.0f}s')
                return False
            except Exception as e:
                if isinstance(e, psycopg2.Error) and _is_database_unavailable(e, lock_cur.connection):
                    raise  # not the dataset's fault, so retry without backoff
                log.error(f'Cagg refresh of {table_name} failed (requests up to id {max(ids)} kept for retry): {e}')
                record_failure(key, ids, f'{e.__class__.__name__}: {e}')
                return True

            self.conflict_retry_after.pop(key, None)
            deleted_count = complete(key, ids)
            log.info(f'refreshed caggs of {table_name} for {deleted_count} request(s) '
                     f'in {time.perf_counter() - start:.1f}s')

            if dataset.product.RECOMPRESS_AFTER_RELOAD:
                # Once per chunk over all the claimed windows, rather than once per reloaded file.  Still under the
                # dataset lock, so no other refresher recompresses the same chunks meanwhile.  Best-effort.
                recompress_reloaded_chunks(table_name, merge_spans(spans))
            return True


def _is_dataset_table_of(product, table_name: str) -> bool:
    """
    Whether table_name is the base table of a dataset of product: its table-name prefix, optionally a version, then an
    instrument id (see Dataset.get_table_name).  Excludes the tables of another product whose prefix extends this one.
    """
    prefix = product.get_table_name_prefix() + '_'
    if not table_name.startswith(prefix):
        return False
    parts = table_name[len(prefix):].split('_')
    instrument_ids = {instrument_id.lower() for instrument_id in product.instrument_ids}
    return len(parts) <= 2 and parts[-1] in instrument_ids


def _parse_excluded_product_ids(value: str) -> Collection[str]:
    return [product_id.strip() for product_id in value.split(',') if product_id.strip()]


if __name__ == '__main__':
    ap = argparse.ArgumentParser(
        prog='MassChange Cagg Refresher',
        description='Process pending continuous-aggregate refresh requests',
    )
    ap.add_argument('--loop', action='store_true', default=False, dest='loop_forever',
                    help='Keep polling forever, rather than terminating when no requests are pending')

    configure_root_logger(log_filepath=None)
    args = ap.parse_args()

    refresher = CaggRefresher(
        poll_sleep_delay=timedelta(seconds=float(os.environ.get('CAGG_REFRESH_POLL_SECONDS', '5'))),
        excluded_product_ids=_parse_excluded_product_ids(os.environ.get('CAGG_REFRESH_EXCLUDE_PRODUCTS', '')),
        max_span_per_pass=timedelta(hours=float(os.environ.get('CAGG_REFRESH_MAX_SPAN_HOURS_PER_PASS')
                                                or DEFAULT_MAX_SPAN_PER_PASS.total_seconds() / 3600)),
        # 0 disables the recompression sweep
        recompress_sweep_interval=timedelta(minutes=float(
            os.environ.get('CAGG_REFRESH_RECOMPRESS_SWEEP_MINUTES')
            or DEFAULT_RECOMPRESS_SWEEP_INTERVAL.total_seconds() / 60)) or None,
        recompress_sweep_max_chunks=int(os.environ.get('CAGG_REFRESH_RECOMPRESS_SWEEP_MAX_CHUNKS')
                                        or DEFAULT_RECOMPRESS_SWEEP_MAX_CHUNKS),
    )
    refresher.run(loop_forever=args.loop_forever)
