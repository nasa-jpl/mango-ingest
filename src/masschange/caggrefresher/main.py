"""
Continuous-aggregate refresher service.

Consumes the cagg refresh request queue written by the ingest workers (see db/data/caggrefreshqueue.py), refreshing every
aggregation level of each dataset over its requested windows, lowest level first, then deleting the requests.

The unit of work is a dataset, guarded by a per-dataset session-level advisory try-lock, so any number of replicas may
run safely: concurrent refreshes within one cagg hierarchy are impossible, while distinct datasets refresh in parallel.
The refreshes run on the connection holding the lock, so the lock outlives any refresh still running server-side.

TimescaleDB (2.26.3+) also registers each refresh batch's window in _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges
and refuses an overlapping refresh (LockNotAvailable).  That happens despite the advisory lock if another client
refreshes the same caggs, or if a stale registration survives a database restart and its PID is reused by an unrelated
live backend.  Such a conflict is logged with the registrations involved, and the dataset is retried after a short pause.
"""
import argparse
import logging
import os
import time
from contextlib import contextmanager
from datetime import timedelta
from typing import Collection, Dict, Iterator, Tuple

import psycopg2
import psycopg2.errors

from masschange.db.conn import get_db_cursor
from masschange.db.data.caggrefreshqueue import DatasetKey, list_pending_datasets, claim, complete, record_failure
from masschange.db.data.caggs import refresh_dataset_windows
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


def describe_refresh_registrations(table_name: str) -> str:
    """
    Describe TimescaleDB's registered refresh windows for the caggs of the dataset with base table table_name, with the
    backend holding each, for diagnosing a refresh conflict.  A registration whose PID belongs to a backend not running a
    refresh is stale: it survived its own backend (e.g. across a database restart) and its PID was reused.
    Relies on TimescaleDB catalog internals, so never raises.
    """
    sql = """
        SELECT c.user_view_name,
               _timescaledb_functions.to_timestamp(r.start_range),
               _timescaledb_functions.to_timestamp(r.end_range),
               r.pid, r.created_at, a.client_addr, a.backend_start,
               a.pid IS NOT NULL AND a.query ILIKE '%%refresh_continuous_aggregate%%' AS is_refreshing
        FROM _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges r
        JOIN _timescaledb_catalog.continuous_agg c ON c.mat_hypertable_id = r.materialization_id
        LEFT JOIN pg_stat_activity a ON a.pid = r.pid
        WHERE c.user_view_name LIKE %(prefix)s
          AND r.pid <> pg_backend_pid()
        ORDER BY c.user_view_name, r.start_range
    """
    try:
        with get_db_cursor() as cur:
            cur.execute(sql, {'prefix': f'{table_name}\\_%'})
            rows = cur.fetchall()
    except Exception as e:
        return f'(could not read refresh registrations: {e})'

    if len(rows) == 0:
        return '(no other refresh registrations found)'
    lines = []
    for view, start, end, pid, created_at, client_addr, backend_start, is_refreshing in rows:
        if is_refreshing:
            holder = f'live refresh by pid {pid} from {client_addr} (backend started {backend_start})'
        elif backend_start is not None:
            holder = f'STALE: pid {pid} was reused by a backend not running a refresh (started {backend_start})'
        else:
            holder = f'pid {pid} is gone (cleared at the next registration)'
        lines.append(f'{view} [{start}, {end}) registered {created_at}: {holder}')
    return '\n  '.join(lines)


class CaggRefresher:
    def __init__(self, poll_sleep_delay: timedelta, excluded_product_ids: Collection[str] = ()):
        self.poll_sleep_delay = poll_sleep_delay
        self.db_error_sleep_delay = timedelta(seconds=60)
        self.excluded_product_ids = set(excluded_product_ids)
        # monotonic time before which a dataset whose refresh conflicted is not retried
        self.conflict_retry_after: Dict[DatasetKey, float] = {}

    def run(self, loop_forever: bool = False):
        while True:
            try:
                processed_count = self.process_pending()
            except psycopg2.OperationalError as e:
                log.warning(f'Database unavailable, retrying in {self.db_error_sleep_delay.total_seconds():.0f}s: {e}')
                time.sleep(self.db_error_sleep_delay.total_seconds())
                continue

            if processed_count == 0:
                if not loop_forever:
                    log.debug('No refresh requests pending - terminating cagg refresher')
                    return
                time.sleep(self.poll_sleep_delay.total_seconds())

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
        Refresh all caggs of one dataset over its pending windows, then delete the requests.
        Returns False if the dataset was skipped because another refresher holds it, or its refresh conflicted with
        another refresh (it is then retried after CONFLICT_RETRY_DELAY).
        """
        try:
            dataset = key.to_dataset()
            table_name = dataset.get_table_name()
        except Exception as e:
            # e.g. a product which no longer exists - leave the requests for an operator, but back off
            log.error(f'Failed to resolve dataset {key} for cagg refresh: {e}')
            max_id, _ = claim(key)
            if max_id is not None:
                record_failure(key, max_id, f'dataset resolution failed: {e}')
            return True

        with dataset_refresh_lock(table_name) as (acquired, lock_cur):
            if not acquired:
                log.debug(f'cagg refresh of {table_name} is held by another refresher - skipping')
                return False

            max_id, spans = claim(key)
            if max_id is None:
                return True

            start = time.perf_counter()
            try:
                refresh_dataset_windows(dataset, spans, cur=lock_cur)
            except psycopg2.errors.LockNotAvailable as e:
                # Another refresh holds an overlapping window.  Batches refreshed so far are committed, and the requests
                # are kept, so retry shortly; not a failure of the dataset, so no backoff.
                self.conflict_retry_after[key] = time.monotonic() + CONFLICT_RETRY_DELAY.total_seconds()
                log.warning(f'Cagg refresh of {table_name} conflicted with another refresh, retrying in '
                            f'{CONFLICT_RETRY_DELAY.total_seconds():.0f}s: {str(e).strip()}\n'
                            f'  {describe_refresh_registrations(table_name)}')
                return False
            except psycopg2.OperationalError:
                raise  # database unavailable: not the dataset's fault, so retry without backoff
            except Exception as e:
                log.error(f'Cagg refresh of {table_name} failed (requests up to id {max_id} kept for retry): {e}')
                record_failure(key, max_id, f'{e.__class__.__name__}: {e}')
                return True

            self.conflict_retry_after.pop(key, None)
            deleted_count = complete(key, max_id)
            log.info(f'refreshed caggs of {table_name} for {deleted_count} request(s) '
                     f'in {time.perf_counter() - start:.1f}s')
            return True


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
    )
    refresher.run(loop_forever=args.loop_forever)
