import argparse
import logging
import os
import shutil
import tarfile
import zipfile
import tempfile
from contextlib import nullcontext
from datetime import datetime, timezone, timedelta
from io import StringIO
from pathlib import Path
from typing import Iterable, Union, List

import pandas as pd
import psycopg2

import time

from masschange.dataproducts.dataproduct import DataProduct
from masschange.dataproducts.dataset import Dataset
from masschange.dataproducts.timeseriesdataproduct import TimeSeriesDataProduct
from masschange.dataproducts.datasetfactory import DatasetFactory
from masschange.dataproducts.utils import resolve_dataset
from masschange.db.conn import get_db_cursor
from masschange.ingest.executor.datafilereaders.filter import EqualsFilter, DataFilter
from masschange.ingest.overwritebehaviours import ReaderOverwriteBehavior
from masschange.utils.misc import get_human_readable_elapsed_since
from masschange.db.data.caggrefreshqueue import enqueue_refresh
from masschange.db.ensure import ensure_database_exists
from masschange.db.ingestmanagement.ensure import ensure_cagg_refresh_request_table_exists
from masschange.db.data.ensure import ensure_dataset_table_exists, ensure_dataset_caggs_exist
from masschange.db.metadata.ensure import ensure_metadata_tables_exist
from masschange.ingest.utils.enumeration import enumerate_files_in_dir_tree, order_filepaths_by_filename
from masschange.db.metadata.update import update_metadata
from masschange.utils.logging import configure_root_logger
from masschange.utils.timespan import TimeSpan
from masschange.ingest.executor.errors import EmptyProductException


log = logging.getLogger()


def run(product: TimeSeriesDataProduct, src: str, data_is_zipped: bool = True):
    """

    Parameters
    ----------
    src - the directory containing input files, identified by ACC1A_{YYYY-MM-DD}_{satellite_id}_04.txt
    dest - the destination parquet root directory

    Returns
    -------

    """

    log.info(f'ingesting {product.get_full_id()} data from {src}')
    log.info(f'targeting {"zipped" if data_is_zipped else "non-zipped"} data')
    reader = product.get_reader()
    zipped_regex = reader.get_zipped_input_file_default_regex()
    unzipped_regex = reader.get_input_file_default_regex()
    target_filepaths = get_zipped_input_iterable(src, zipped_regex, unzipped_regex) if data_is_zipped \
        else order_filepaths_by_filename(enumerate_files_in_dir_tree(src, unzipped_regex, match_filename_only=True))
    for fp in target_filepaths:
        try:
            ingest_file_to_db(product, fp)
        except EmptyProductException as e:
            log.warning(f'{e} Skipping ingestion of the file...')

def get_zipped_input_iterable(root_dir: str,
                              enclosing_filename_match_regex: str,
                              filename_match_regex: str) -> Iterable[str]:
    """
    Given a root_dir containing data tarballs, provide a transparently-iterable collection of data files matching
    filename_match_regex

    N.B. THIS APPROACH MINIMIZES ADDITIONAL DISK USE BUT CANNOT BE USED WITH CONCURRENCY

    Parameters
    ----------
    root_dir
    enclosing_filename_match_regex
    filename_match_regex

    Returns
    -------

    """

    for tar_fp in order_filepaths_by_filename(
            enumerate_files_in_dir_tree(root_dir, enclosing_filename_match_regex, match_filename_only=True)):
        temp_dir = tempfile.mkdtemp(prefix='masschange-gracefo-ingest-')
        log.debug(f'extracting contents of {tar_fp} to {temp_dir}')
        if tar_fp.endswith('.zip'):
            with zipfile.ZipFile(tar_fp, 'r') as zf:
                zf.extractall(temp_dir)
        else:
            with tarfile.open(tar_fp) as tf:
                tf.extractall(temp_dir)

        for fp in order_filepaths_by_filename(
                enumerate_files_in_dir_tree(temp_dir, filename_match_regex, match_filename_only=True)):
            yield fp

        log.debug(f'cleaning up {temp_dir}')
        shutil.rmtree(temp_dir)

def _cursor_or_new(cur=None):
    """Use the caller's cursor (joining its transaction) if provided, else a new self-committing cursor"""
    return nullcontext(cur) if cur is not None else get_db_cursor()


def delete_overlapping_data(dataset: Dataset, data_temporal_span: TimeSpan, src_filepath: str = None,
                            cur=None) -> TimeSpan:
    """
    Delete existing data which the data being ingested replaces.
    :return: the span within which rows may have been deleted
    """

    if dataset.product.get_reader().OVERWRITE_BEHAVIOR ==  ReaderOverwriteBehavior.OVERWRITE_ROWS_WITH_MATCHING_SRC_FNAME:
        # TODO: generalise this, instead of hardcoding for OFFRED
        maximum_expected_file_temporal_duration = timedelta(hours=4)
        # the beginning and end of the data span should be padded equally to produce a deletion span of at least
        # maximum_expected_file_temporal_duration
        end_padding = max(maximum_expected_file_temporal_duration - data_temporal_span.duration, timedelta(0)) / 2
        deletion_constraint_span = TimeSpan(begin=data_temporal_span.begin - end_padding, end=data_temporal_span.end + end_padding)
        delete_overlapping_data_by_source_fname(dataset, os.path.basename(src_filepath),
                                                limit_to_temporal_span=deletion_constraint_span, cur=cur)
        return deletion_constraint_span
    else:
        delete_overlapping_data_by_temporal_bounds(dataset, data_temporal_span, cur=cur)
        return data_temporal_span

def delete_overlapping_data_by_temporal_bounds(dataset: Dataset, data_temporal_span: TimeSpan, cur=None):
    table_name = dataset.get_table_name()
    with _cursor_or_new(cur) as cur:
        sql = f"""
            DELETE 
            FROM {table_name}
                WHERE   {dataset.product.TIMESTAMP_COLUMN_NAME} >= %(from_dt)s
                    AND {dataset.product.TIMESTAMP_COLUMN_NAME} <= %(to_dt)s
                """
        cur.execute(sql, {'from_dt': data_temporal_span.begin, 'to_dt': data_temporal_span.end})
        log.debug(f'purged data from {table_name} for span {data_temporal_span}')


def delete_overlapping_data_by_source_fname(dataset: Dataset, source_file_name: str, limit_to_temporal_span: TimeSpan,
                                            cur=None):
    '''
    This function is designed for inputs where data of the same product type are distributed across multiple files,
    all covering approximately the same time range. In such scenarios, it is not possible to rely on data span
    for removing duplicated entries, so the name of the source file is used instead to prevent ingesting
    the same file multiple times.

    limit_to_temporal_span is necessary to avoid scanning irrelevant chunks, which causes linear-time blowout

    This method is particularly useful for sources like OFFRED data, which includes entries of the same product type
    across overlapping files.
    '''

    # sanity check: make sure that a valid source file column name is defined in the reader
    source_file_column_name = dataset.product.get_reader().SOURCE_FILE_COLUMN_NAME
    if ((source_file_column_name is None) or
            (not source_file_column_name in [f.name for f in dataset.product.get_available_fields()])):
        raise RuntimeError(f" {dataset.product.get_reader().__class__.__name__} "
                           f" should set SOURCE_FILE_COLUMN_NAME to a valid column name for the source files...")

    table_name = dataset.get_table_name()

    source_file_name_id = dataset.product.get_reader().get_source_file_id(source_file_name)

    with _cursor_or_new(cur) as cur:
        sql = f"""
            DELETE 
            FROM {table_name}
                WHERE   {source_file_column_name} = '{source_file_name_id}'
                    AND {dataset.product.TIMESTAMP_COLUMN_NAME} >= %(from_dt)s
                    AND {dataset.product.TIMESTAMP_COLUMN_NAME} <= %(to_dt)s
                """
        cur.execute(sql, {'from_dt': limit_to_temporal_span.begin, 'to_dt': limit_to_temporal_span.end})
        log.debug(f'purged data from {table_name} for source file name {source_file_name}')

_MAX_FUTURE_DELTA = timedelta(days=1)


def _reject_out_of_range_timestamps(df: pd.DataFrame, product: DataProduct, src_filepath: str) -> pd.DataFrame:
    """
    Drop rows whose timestamp predates the mission launch or is more than one day in the future.
    GPS-epoch decoding errors (1980-01-06) produce timestamps that corrupt cagg invalidation ranges:
    a single such row forces the next f5l01 refresh to recompute everything from 1980 to the file's
    real time, and the padded DELETE window never reaches those rows, so each reload duplicates them.
    """
    ts_col = product.TIMESTAMP_COLUMN_NAME
    launch_date = getattr(getattr(product, 'mission', None), 'launch_date', None)
    # DataFrame timestamps are tz-naive (UTC); compare with tz-naive bounds.
    upper_bound = datetime.now(timezone.utc).replace(tzinfo=None) + _MAX_FUTURE_DELTA
    launch_naive = launch_date.replace(tzinfo=None) if launch_date is not None else None

    mask = df[ts_col] <= upper_bound
    if launch_naive is not None:
        mask &= df[ts_col] >= launch_naive

    rejected = int((~mask).sum())
    if rejected > 0:
        log.warning(f'Rejected {rejected} row(s) with out-of-range timestamps from {os.path.basename(src_filepath)}')
        df = df[mask]

    if len(df) == 0:
        raise EmptyProductException(
            f'All {rejected} rows in {os.path.basename(src_filepath)} had out-of-range timestamps.')

    return df


# Longest wait for a lock by each post-reload maintenance step, after which the step is skipped with a warning
_RECOMPRESS_LOCK_TIMEOUT = '30s'


def _select_partially_compressed_chunks(table_name: str, span: TimeSpan) -> List[tuple]:
    """Return (schema, name) of table_name's partially-compressed chunks (status & 8) overlapping span."""
    with get_db_cursor() as cur:
        cur.execute("""
            SELECT i.chunk_schema, i.chunk_name
            FROM timescaledb_information.chunks i
            JOIN _timescaledb_catalog.chunk c
              ON c.relid = format('%%I.%%I', i.chunk_schema, i.chunk_name)::regclass
            WHERE i.hypertable_schema = 'public'
              AND i.hypertable_name   = %(table_name)s
              AND i.range_start       <  %(to_dt)s
              AND i.range_end         >  %(from_dt)s
              AND c.status & 8 != 0
        """, {'table_name': table_name, 'from_dt': span.begin, 'to_dt': span.end})
        chunks = cur.fetchall()
    return chunks


def _recompress_chunks_after_reload(table_name: str, span: TimeSpan) -> None:
    """
    After a reload into compressed chunks, recompress partially-compressed chunks and reclaim row-store space.
    Only partially-compressed chunks (status & 8) need work; fully-compressed ones are untouched.
    compress_chunk moves reinserted rows back into the columnstore; VACUUM + REINDEX then reclaim
    the heap and index bloat left behind by the reload.
    Best-effort: runs after the reload has committed, so never raises.
    """
    try:
        chunks = _select_partially_compressed_chunks(table_name, span)
    except Exception as e:
        # The reload has already committed: failing here would report a successful ingest as failed
        log.warning(f'Post-reload recompression of {table_name} skipped: could not select chunks: {e}')
        return

    for schema, name in chunks:
        ch = f'{schema}.{name}'
        log.info(f'Recompressing {ch} after reload into compressed chunk')
        try:
            with get_db_cursor() as cur:
                cur.execute(f"SET LOCAL lock_timeout = '{_RECOMPRESS_LOCK_TIMEOUT}'")
                cur.execute('SELECT compress_chunk(%s, if_not_compressed => true)', (ch,))
            # VACUUM and REINDEX cannot run in a transaction block, so SET LOCAL is unavailable: set lock_timeout for
            # the session and reset it before the connection returns to the pool.  Without it, a REINDEX queued behind
            # another worker's reload of this chunk would block every later writer and index reader of it.
            with get_db_cursor(autocommit=True) as cur:
                cur.execute(f"SET lock_timeout = '{_RECOMPRESS_LOCK_TIMEOUT}'")
                try:
                    cur.execute(f'VACUUM {schema}.{name}')
                    cur.execute(f'REINDEX TABLE {schema}.{name}')
                finally:
                    cur.execute('RESET lock_timeout')
        except Exception as e:
            log.warning(f'Post-reload recompression of {ch} failed: {e}')


def ingest_df(df: pd.DataFrame, table_name: str, cur=None) -> None:
    """
    Bulk-load df into table_name via COPY. If cur is provided, the load joins (and is committed by) the caller's
    transaction.
    see: https://naysan.ca/2020/05/09/pandas-to-postgresql-using-psycopg2-bulk-insert-performance-benchmark/
    """
    log.info(f'writing data to table {table_name}')
    start_time = time.perf_counter()
    buffer = StringIO()
    df.to_csv(buffer, header=False, index=False)
    buffer.seek(0)
    with _cursor_or_new(cur) as cur:
        try:
            cur.copy_from(file=buffer, table=table_name, sep=",", null="")
        except (Exception, psycopg2.DatabaseError) as error:
            log.error(f"Error copying to {table_name}: {error}")
            raise
    end_time = time.perf_counter()
    log.debug(f"Execution time 'ingest_df()': {end_time - start_time:.4f} seconds")

def get_data_filters(dataset: Dataset ) -> Union[List[DataFilter], None]:
    """
    Create a list of data filters that the reader will apply to the raw data.
    Filters are different for different datasets

    Parameters
    ----------
    dataset : Dataset.

    Returns
    -------
    List of data filters that implements DataFilter interface, or None
    """
    filters = None

    # So far, no filters were requested by sci team
    return filters

def ingest_file_to_db(product: DataProduct, src_filepath: Union[str, Path]):
    ingest_start_time = time.time()
    if log.isEnabledFor(logging.DEBUG):
        log.debug(f'ingesting file: {src_filepath}')
    else:
        log.info(f'ingesting file: {os.path.split(src_filepath)[-1]}')

    src_filepath = str(src_filepath)

    reader = product.get_reader()

    dataset = DatasetFactory.create(product, reader.extract_dataset_version(src_filepath),
                                    reader.extract_instrument_id(src_filepath))

    filters = get_data_filters(dataset)
    pd_df: pd.DataFrame = reader.load_data_from_file(src_filepath, filters=filters)
    if product.REJECT_OUT_OF_RANGE_TIMESTAMPS:
        pd_df = _reject_out_of_range_timestamps(pd_df, product, src_filepath)

    data_temporal_span = TimeSpan(begin=min(pd_df[product.TIMESTAMP_COLUMN_NAME]).replace(tzinfo=timezone.utc),
                                  end=max(pd_df[product.TIMESTAMP_COLUMN_NAME]).replace(tzinfo=timezone.utc))
    channel_ids = {f: set(pd_df[f.name]) for f in dataset.product.get_available_fields() if f.is_channel_id_column}

    ensure_dataset_table_exists(dataset)
    if dataset.is_time_series_dataset():
        ensure_dataset_caggs_exist(dataset)

    table_name = dataset.get_table_name()

    # Delete the data being replaced, load the new data and request a cagg refresh in a single transaction, so that a
    # failed load neither loses the old data nor leaves the caggs unaware of a change.  The caggs themselves are
    # refreshed asynchronously by the cagg refresher service.
    with get_db_cursor() as cur:
        # Lift the per-transaction decompression limit so that a reload into a compressed chunk does not
        # fail mid-delete.  SET LOCAL ensures the setting is scoped to this transaction and does not leak
        # back into the connection pool.
        cur.execute("SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0")
        deletion_span = delete_overlapping_data(dataset, data_temporal_span, src_filepath, cur=cur)
        ingest_df(pd_df, table_name, cur=cur)
        changed_span = data_temporal_span.union(deletion_span, allow_disconnected_spans=True)
        if dataset.is_time_series_dataset():
            enqueue_refresh(cur, dataset, changed_span)

    if product.RECOMPRESS_AFTER_RELOAD:
        _recompress_chunks_after_reload(table_name, changed_span)

    update_metadata(dataset, data_span=data_temporal_span, channel_ids=channel_ids)

    if log.isEnabledFor(logging.DEBUG):
        log.debug(f'ingested file: {src_filepath}')
    else:
        log.info(f'ingested file: {os.path.split(src_filepath)[-1]}')
    ingest_end_time = time.time()
    ingest_elapsed_time = ingest_end_time - ingest_start_time
    log.info(f"Ingest time: {ingest_elapsed_time} seconds")

def get_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(
        prog='MassChange Data Ingester',
        description='Given product data in a local directory, process that data and store it in database'
    )
    ap.add_argument('--dataset', required=True, dest='dataset', type=resolve_dataset,
                    help='the id of the dataset to ingest <TO-DO: print out enumerated list of available ids>')

    ap.add_argument('--src', required=True, dest='src', help='the root directory containing input data files')

    ap.add_argument('--zipped', '-z', dest='target_zipped_data', action='store_true',
                    help='look in tarballs for source data')

    return ap.parse_args()

if __name__ == '__main__':
    args = get_args()

    configure_root_logger(log_filepath=None)

    database_name = os.environ['TSDB_DATABASE']
    ensure_database_exists(database_name)
    ensure_metadata_tables_exist()
    ensure_cagg_refresh_request_table_exists()  # every ingest enqueues cagg refresh requests

    start = datetime.now()
    log.info(f'starting ingest of {args.dataset.get_full_id()} from {args.src} begin')
    run(args.dataset, args.src, data_is_zipped=args.target_zipped_data)
    log.info(
        f'ingest of {args.dataset.get_full_id()} from {args.src} completed in {get_human_readable_elapsed_since(start)}')

    exit(0)
