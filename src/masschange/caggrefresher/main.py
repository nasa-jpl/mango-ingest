"""
Continuous-aggregate refresher service.

Consumes the cagg refresh request queue written by the ingest workers (see db/data/caggrefreshqueue.py), refreshing every
aggregation level of each dataset over its requested windows, lowest level first, then deleting the requests.

The unit of work is a dataset, guarded by a per-dataset session-level advisory try-lock, so any number of replicas may
run safely: concurrent refreshes within one cagg hierarchy are impossible, while distinct datasets refresh in parallel.
"""
import argparse
import logging
import os
import time
from contextlib import contextmanager
from datetime import timedelta
from typing import Collection, Iterator

import psycopg2

from masschange.db.conn import get_db_cursor
from masschange.db.data.caggrefreshqueue import DatasetKey, list_pending_datasets, claim, complete, record_failure
from masschange.db.data.caggs import refresh_dataset_windows
from masschange.utils.logging import configure_root_logger

log = logging.getLogger()

# Arbitrary fixed int4 key identifying cagg-refresh advisory locks, to avoid collision with any other advisory lock use.
# The second key is hashtext(<dataset base table name>). A hash collision between two datasets would only serialise
# their refreshes.
CAGG_REFRESH_ADVISORY_LOCK_NAMESPACE = 0x6D636167  # 'mcag'


@contextmanager
def dataset_refresh_lock(table_name: str) -> Iterator[bool]:
    """
    Try to take the per-dataset refresh lock, yielding whether it was acquired. The lock is held on a dedicated
    connection for the duration of the context and released explicitly, since pooled connections outlive the context.
    """
    lock_params = {'namespace': CAGG_REFRESH_ADVISORY_LOCK_NAMESPACE, 'lock_name': table_name}
    with get_db_cursor(autocommit=True) as cur:
        cur.execute("SELECT pg_try_advisory_lock(%(namespace)s, hashtext(%(lock_name)s));", lock_params)
        acquired = cur.fetchone()[0]
        try:
            yield acquired
        finally:
            if acquired:
                cur.execute("SELECT pg_advisory_unlock(%(namespace)s, hashtext(%(lock_name)s));", lock_params)


class CaggRefresher:
    def __init__(self, poll_sleep_delay: timedelta, excluded_product_ids: Collection[str] = ()):
        self.poll_sleep_delay = poll_sleep_delay
        self.db_error_sleep_delay = timedelta(seconds=60)
        self.excluded_product_ids = set(excluded_product_ids)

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
            if self.process_dataset(key):
                processed_count += 1
        return processed_count

    def process_dataset(self, key: DatasetKey) -> bool:
        """
        Refresh all caggs of one dataset over its pending windows, then delete the requests.
        Returns False if the dataset was skipped because another refresher holds it.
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

        with dataset_refresh_lock(table_name) as acquired:
            if not acquired:
                log.debug(f'cagg refresh of {table_name} is held by another refresher - skipping')
                return False

            max_id, spans = claim(key)
            if max_id is None:
                return True

            start = time.perf_counter()
            try:
                refresh_dataset_windows(dataset, spans)
            except psycopg2.OperationalError:
                raise  # database unavailable: not the dataset's fault, so retry without backoff
            except Exception as e:
                log.error(f'Cagg refresh of {table_name} failed (requests up to id {max_id} kept for retry): {e}')
                record_failure(key, max_id, f'{e.__class__.__name__}: {e}')
                return True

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
