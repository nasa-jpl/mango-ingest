import logging
import math

import psycopg2

from masschange.db.conn import get_db_cursor
from masschange.dataproducts.timeseriesdataset import TimeSeriesDataset
from masschange.dataproducts.dataset import Dataset
from masschange.db.data.caggrefreshqueue import enqueue_refresh
from masschange.db.data.caggs import get_extant_continuous_aggregates, delete_caggs, \
    get_continuous_aggregate_create_statements

log = logging.getLogger()


def ensure_dataset_table_exists(dataset: Dataset) -> None:
    """
    Ensure that the table for this dataset exists, creating and configuring the table if it does not.

    Creation, hypertable conversion (with its chunk interval) and any post-hypertable configuration run in one
    transaction, under a per-table advisory lock, so that concurrent workers can neither see a half-configured table
    (e.g. one still on the default 7-day chunk interval) nor leave one behind: if configuration fails, the whole
    creation rolls back and is retried by the next caller.
    """
    table_name = dataset.get_table_name()
    log.debug(f'Ensuring table_name exists: "{table_name}"')

    timestamp_column_name = dataset.product.TIMESTAMP_COLUMN_NAME
    with get_db_cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s));", (f'ensure-table:{table_name}',))
        cur.execute("SELECT to_regclass(%s) IS NOT NULL;", (f'public.{table_name}',))
        if cur.fetchone()[0]:
            return

        cur.execute(dataset.get_sql_table_create_statement())

        if dataset.is_time_series_dataset():
            chunk_time_interval_hours = math.ceil(dataset.product.get_chunk_time_interval().total_seconds() / 3600)
            cur.execute(f"""select create_hypertable('{table_name}', '{timestamp_column_name}',
                                                     chunk_time_interval => interval '{chunk_time_interval_hours} hours');""")
            post_sql = dataset.product.get_post_hypertable_sql(table_name)
            if post_sql:
                cur.execute(post_sql)
            log.info(f'Created new hypertable "{table_name}" with chunk_time_interval {chunk_time_interval_hours}hrs'
                     f'{" and post-hypertable configuration" if post_sql else ""}')
        else:
            cur.execute(f"""select create_hypertable('{table_name}','{timestamp_column_name}');""")
            log.info(f'Created new table: "{table_name}"')


def ensure_dataset_caggs_exist(dataset: TimeSeriesDataset) -> None:
    """
    Serialised across workers by a per-dataset advisory lock, so that two workers cannot both regenerate the caggs.
    """
    lock_key = f'ensure-caggs:{dataset.get_table_name()}'
    with get_db_cursor(autocommit=True) as lock_cur:
        lock_cur.execute("SELECT pg_advisory_lock(hashtext(%s));", (lock_key,))
        try:
            _ensure_dataset_caggs_exist(dataset)
        finally:
            try:
                lock_cur.execute("SELECT pg_advisory_unlock(hashtext(%s));", (lock_key,))
            except Exception as e:
                log.error(f'pg_advisory_unlock failed for {lock_key}, discarding connection: {e}')
                lock_cur.connection.close()  # mark closed so _return_conn_to_pool discards it
                raise


def _ensure_dataset_caggs_exist(dataset: TimeSeriesDataset) -> None:
    """
    Ensure that the table for this dataset and instrument_id's data exists, creating the table and all necessary views if
    the table doesn't exist.  Does not check for or fix partial existence (i.e. table exists but views do not).
    """
    log.info(f'Ensuring expected continuous aggregates exist for dataset "{dataset.product.get_full_id()}"')

    expected_dataset_caggs = {dataset.get_table_or_view_name(level) for level in
                              dataset.product.get_available_aggregation_levels()}

    extant_dataset_caggs = get_extant_continuous_aggregates(dataset)

    if expected_dataset_caggs != extant_dataset_caggs:
        if expected_dataset_caggs.issubset(extant_dataset_caggs):
            extraneous_caggs = extant_dataset_caggs.difference(expected_dataset_caggs)
            log.info(f'Extraneous caggs found - deleting {sorted(extraneous_caggs)}')
            delete_caggs(extraneous_caggs)
        else:
            log.info(
                f'Regenerating all dataset caggs due to mismatch between expected/extant caggs (expected {sorted(expected_dataset_caggs)}, '
                f'got {sorted(extant_dataset_caggs)})')

            delete_caggs(extant_dataset_caggs)

            cagg_create_statements = [
                get_continuous_aggregate_create_statements(dataset, agg_level)
                for agg_level in dataset.product.get_available_aggregation_levels()]
            # Population of the new caggs is requested in the same transaction as their creation, and performed by the
            # cagg refresher service
            data_span = dataset.get_data_span()
            with get_db_cursor() as cur:
                sql = '\n'.join(cagg_create_statements)
                cur.execute(sql)
                if data_span is not None:
                    enqueue_refresh(cur, dataset, data_span)
            log.info(
                f'Created continous aggregates for dataset "{dataset.product.get_full_id()}", version "{str(dataset.version)}", instruments "{dataset.instrument_id}"'
                f'{"" if data_span is None else f", and requested their refresh over {data_span}"}')
