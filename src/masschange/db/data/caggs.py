import logging
import math
from datetime import datetime, timedelta, timezone
from typing import Collection, Iterable, List, Set

from masschange.dataproducts.timeseriesdataset import TimeSeriesDataset
from masschange.db.conn import get_db_cursor
from masschange.utils.timespan import TimeSpan

log = logging.getLogger()

# TimescaleDB default origin for time_bucket() with sub-month intervals (from the source).
_TIMESCALEDB_BUCKET_ORIGIN = datetime(2000, 1, 3, tzinfo=timezone.utc)

# Maximum estimated input rows per refresh_continuous_aggregate() call. Larger windows are split into equal pieces.
_REFRESH_CHUNK_MAX_ROW_COUNT = 10e6

# Maximum duration of a single refresh_continuous_aggregate() call, in buckets of the level being refreshed (with a floor
# of one day).  The row-count estimate above assumes one row per time_series_interval, which badly underestimates
# multi-series products (OFFRED holds ~10,000 series, so ~4,000 rows/s against an estimated 0.1 rows/s); this cap keeps a
# large request (e.g. after cagg regeneration) from becoming a single multi-day refresh call.
_REFRESH_CHUNK_MAX_BUCKETS = 2000
_REFRESH_CHUNK_MIN_MAX_DURATION = timedelta(days=1)


def get_extant_continuous_aggregates(dataset: TimeSeriesDataset) -> Set[str]:
    with get_db_cursor() as cur:
        sql = f"""select table_name from information_schema.views where table_name like '{dataset.get_table_name()}_%';"""
        cur.execute(sql)
        results = cur.fetchall()
        return {result[0] for result in results}


def delete_caggs(table_names: Collection[str]):
    if len(table_names) == 0:
        log.debug('Nothing to delete')

    ordered_table_names = sorted(table_names, reverse=True)  # must be in reverse order due to dependencies
    for table_name in ordered_table_names:
        sql = f"drop materialized view {table_name};"
        with get_db_cursor() as cur:
            cur.execute(sql)
            log.debug(f'Deleted continous aggregate "{table_name}"')


def get_continuous_aggregate_create_statements(dataset: TimeSeriesDataset, aggregation_level: int) -> str:
    aggregation_interval_seconds = dataset.product.get_nominal_data_interval(aggregation_level).total_seconds()
    source_name = dataset.get_table_or_view_name(aggregation_level - 1)
    new_view_name = dataset.get_table_or_view_name(aggregation_level)

    agg_column_exprs = []
    aggregable_fields = [field for field in dataset.product.get_available_fields() if field.has_aggregations]
    for field in aggregable_fields:
        for agg in field.aggregations:
            dest_column = agg.get_aggregated_name(field.name)
            src_column = dest_column if aggregation_level > 1 else field.name
            column_expr = f'{agg.get_sql_expression(src_column)} as {dest_column}'
            agg_column_exprs.append(column_expr)

    bucket_expr = f"time_bucket(INTERVAL '{aggregation_interval_seconds} SECOND', src.{dataset.product.TIMESTAMP_COLUMN_NAME})"
    channel_id_columns = sorted(field.name for field in dataset.product.get_available_fields() if field.is_channel_id_column)
    channel_id_select_block = ''.join(f'{column}, ' for column in channel_id_columns)
    group_by_expr =', '.join([bucket_expr] + channel_id_columns)
    agg_columns_block = ',\n'.join(agg_column_exprs)

    create_statement_block = f"""
         -- create materialized view without data
        CREATE MATERIALIZED VIEW {new_view_name}
        WITH (timescaledb.continuous) AS
        SELECT {bucket_expr} AS {dataset.product.TIMESTAMP_COLUMN_NAME}, {channel_id_select_block}
        {agg_columns_block}
        FROM {source_name} as src
        GROUP BY {group_by_expr}
        WITH NO DATA;
        
         ---- disable realtime aggregation
         -- RTA is prohibitively expensive, so data availability will be determined by the values used in the continuous
         -- aggregation refresh policy
        ALTER MATERIALIZED VIEW {new_view_name} set (timescaledb.materialized_only = true);
    """

    return create_statement_block



def _floor_to_bucket(ts: datetime, bucket_interval: timedelta) -> datetime:
    """Floor ts down to the nearest bucket-aligned boundary using TimescaleDB's default origin."""
    offset = (ts - _TIMESCALEDB_BUCKET_ORIGIN) // bucket_interval
    return _TIMESCALEDB_BUCKET_ORIGIN + offset * bucket_interval


def get_offred_continuous_aggregate_create_statements(dataset: TimeSeriesDataset, aggregation_level: int) -> str:
    # Development prototype of special case behaviour to test performance impact - edunn 20260318
    aggregation_interval_seconds = dataset.product.get_nominal_data_interval(aggregation_level).total_seconds()
    source_base_name = dataset.get_table_or_view_name(aggregation_level - 1)
    new_view_base_name = dataset.get_table_or_view_name(aggregation_level)
    new_int_view_name = f'{new_view_base_name}int'
    new_float_view_name = f'{new_view_base_name}float'

    bucket_expr = f"time_bucket(INTERVAL '{aggregation_interval_seconds} SECOND', src.{dataset.product.TIMESTAMP_COLUMN_NAME})"
    channel_id_columns = sorted(
        field.name for field in dataset.product.get_available_fields() if field.is_channel_id_column)
    channel_id_select_block = ''.join(f'{column}, ' for column in channel_id_columns)
    group_by_expr = ', '.join([bucket_expr] + channel_id_columns)
    int_source_name = f'{source_base_name}int' if aggregation_level > 1 else source_base_name
    value_int_min_src = 'value_int_min' if aggregation_level > 1 else 'value_int'
    value_int_max_src = 'value_int_max' if aggregation_level > 1 else 'value_int'
    float_source_name = f'{source_base_name}float' if aggregation_level > 1 else source_base_name
    value_float_min_src = 'value_float_min' if aggregation_level > 1 else 'value_float'
    value_float_max_src = 'value_float_max' if aggregation_level > 1 else 'value_float'

    return f"""
             ---- create int matviews
            CREATE MATERIALIZED VIEW {new_int_view_name}
            WITH (timescaledb.continuous) AS
            SELECT {bucket_expr} AS {dataset.product.TIMESTAMP_COLUMN_NAME}, {channel_id_select_block}
            MIN({value_int_min_src}) FILTER (WHERE {value_int_min_src} IS NOT NULL) as value_int_min ,
            MAX({value_int_max_src}) FILTER (WHERE {value_int_max_src} IS NOT NULL) as value_int_max
            FROM {int_source_name} as src
            GROUP BY {group_by_expr}
            WITH NO DATA;

             ---- create float matviews
            CREATE MATERIALIZED VIEW {new_float_view_name}
            WITH (timescaledb.continuous) AS
            SELECT {bucket_expr} AS {dataset.product.TIMESTAMP_COLUMN_NAME}, {channel_id_select_block}
            MIN({value_float_min_src}) FILTER (WHERE {value_float_min_src} IS NOT NULL) as value_float_min,
            MAX({value_float_max_src}) FILTER (WHERE {value_float_max_src} IS NOT NULL) as value_float_max
            FROM {float_source_name} as src
            GROUP BY {group_by_expr}
            WITH NO DATA;

             ---- disable realtime aggregation
             -- RTA is prohibitively expensive, so data availability will be determined by the values used in the continuous
             -- aggregation refresh policy
            ALTER MATERIALIZED VIEW {new_int_view_name} set (timescaledb.materialized_only = true);
            ALTER MATERIALIZED VIEW {new_float_view_name} set (timescaledb.materialized_only = true);
            
             ---- create union view as base name
            CREATE VIEW {new_view_base_name} AS
              SELECT {dataset.product.TIMESTAMP_COLUMN_NAME}, {channel_id_select_block} value_int_min, value_int_max, NULL as value_float_min, NULL as value_float_max from {new_int_view_name}
              UNION ALL
              SELECT {dataset.product.TIMESTAMP_COLUMN_NAME}, {channel_id_select_block} NULL as value_int_min, NULL as value_int_max, value_float_min, value_float_max from {new_float_view_name}
              ;
              
        """


def merge_spans(spans: Iterable[TimeSpan]) -> List[TimeSpan]:
    """Merge overlapping or adjacent spans, returning the result sorted by begin"""
    merged: List[TimeSpan] = []
    for span in sorted(spans, key=lambda s: s.begin):
        if merged and span.begin <= merged[-1].end:
            merged[-1] = TimeSpan(begin=merged[-1].begin, end=max(merged[-1].end, span.end))
        else:
            merged.append(span)
    return merged


def get_level_refresh_spans(dataset: TimeSeriesDataset, aggregation_level: int, base_spans: Iterable[TimeSpan],
                            chunk_max_row_count: float = _REFRESH_CHUNK_MAX_ROW_COUNT) -> List[TimeSpan]:
    """
    Given changed windows of the dataset's base table, return the windows over which to refresh the cagg at
    aggregation_level.
    Each window is padded by one bucket of that level at either end, because refresh_continuous_aggregate() only
    refreshes buckets falling entirely within the window. The padded windows are merged, then any window whose estimated
    input row count exceeds chunk_max_row_count is split into equal pieces, since refresh runtime grows superlinearly
    with span, and smaller pieces give more responsive logs.
    """
    bucket_interval = dataset.product.get_cagg_bucket_interval(aggregation_level)
    padded = [TimeSpan(begin=span.begin - bucket_interval, end=span.end + bucket_interval) for span in base_spans]

    input_downsampling_ratio = dataset.product.get_available_downsampling_factors()[aggregation_level - 1]
    input_interval = dataset.product.time_series_interval * input_downsampling_ratio

    max_chunk_duration = max(_REFRESH_CHUNK_MIN_MAX_DURATION, bucket_interval * _REFRESH_CHUNK_MAX_BUCKETS)

    refresh_spans = []
    for span in merge_spans(padded):
        estimated_row_count = span.duration / input_interval
        chunk_count = max(1, math.ceil(estimated_row_count / chunk_max_row_count),
                          math.ceil(span.duration / max_chunk_duration))
        chunk_duration = span.duration / chunk_count
        chunk_begin = span.begin
        for i in range(chunk_count):
            if i == chunk_count - 1:
                chunk_end = span.end
            else:
                raw_end = span.begin + chunk_duration * (i + 1)
                chunk_end = _floor_to_bucket(raw_end, bucket_interval)
                if chunk_end <= chunk_begin:  # guard against zero-width piece from rounding
                    chunk_end = chunk_begin + bucket_interval
            refresh_spans.append(TimeSpan(begin=chunk_begin, end=chunk_end))
            chunk_begin = chunk_end
    return refresh_spans


def refresh_dataset_windows(dataset: TimeSeriesDataset, base_spans: Collection[TimeSpan], cur=None) -> None:
    """
    Refresh every continuous aggregate of a dataset over the given (changed) windows of its base table.

    Levels are refreshed in ascending order, completing each level over all windows before starting the next. Each
    level's cagg reads the level below, so this computes every level from fully up-to-date input, once.

    Callers must ensure that no other refresh of this dataset's caggs runs concurrently (the cagg refresher holds a
    per-dataset advisory lock), as concurrent refreshes within one cagg hierarchy fail in TimescaleDB.

    :param cur: an autocommit cursor to run the refreshes on.  The cagg refresher passes the cursor holding its advisory
     lock, so that the lock cannot be released (by its connection closing) while a refresh is still running server-side.
     If None, each refresh runs on its own pooled connection.
    """
    if len(base_spans) == 0:
        return

    log.info(f'refreshing caggs for {dataset.get_table_name()} over {len(base_spans)} requested window(s)')
    for aggregation_level in dataset.product.get_available_aggregation_levels():
        for span in get_level_refresh_spans(dataset, aggregation_level, base_spans):
            _refresh_continuous_aggregate(dataset, aggregation_level, span, cur=cur)


def _refresh_continuous_aggregate(dataset: TimeSeriesDataset, aggregation_level: int, refresh_span: TimeSpan,
                                  cur=None):
    """Refresh a single cagg over a given span. Never call refresh_continuous_aggregate() with NULL bounds."""
    if cur is None:
        # refresh_continuous_aggregate() cannot run inside a transaction block, hence autocommit.
        with get_db_cursor(autocommit=True) as own_cur:
            _refresh_continuous_aggregate(dataset, aggregation_level, refresh_span, cur=own_cur)
        return

    materialized_view_name = dataset.get_table_or_view_name(aggregation_level)
    log.debug(f'refreshing cagg {materialized_view_name} over {refresh_span}')
    sql = f"CALL refresh_continuous_aggregate('{materialized_view_name}', %(from_dt)s, %(to_dt)s);"
    cur.execute(sql, {'from_dt': refresh_span.begin, 'to_dt': refresh_span.end})
    log.debug(f'refreshed cont. agg. {materialized_view_name} for buckets spanning {refresh_span}')
