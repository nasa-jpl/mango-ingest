"""
Recompression of hypertable chunks after reloads.

A reload (DELETE + COPY) into a compressed chunk leaves it partially compressed: the reinserted rows sit in its row
store, which degrades reads until the chunk is recompressed.  Recompression is not done by the ingest workers, since
several files commonly reload the same chunk (OFFRED files overlap in time, and its chunks are 3h), which would
recompress, VACUUM and REINDEX the chunk once per file.  The cagg refresher instead recompresses each partially-
compressed chunk once, over the merged windows of all the refresh requests it claims for a dataset (see
caggrefresher/main.py), for products with RECOMPRESS_AFTER_RELOAD.  Chunks that this misses (e.g. skipped on a lock
timeout, or reloaded while the product was excluded from refresh) are found by the refresher's periodic sweep, using
list_partially_compressed_chunks().
"""
import logging
from datetime import datetime
from typing import Collection, List, NamedTuple, Tuple

from masschange.db.conn import get_db_cursor
from masschange.db.data.caggs import cagg_name_like_pattern
from masschange.utils.timespan import TimeSpan

log = logging.getLogger()

# Longest wait for a lock by each recompression step, after which the chunk is skipped with a warning (it stays
# partially compressed until a later reload of it is recompressed)
RECOMPRESS_LOCK_TIMEOUT = '30s'

# _timescaledb_catalog.chunk.status flag of a partially-compressed chunk (CHUNK_STATUS_COMPRESSED_PARTIAL)
_CHUNK_STATUS_COMPRESSED_PARTIAL = 8


class PartiallyCompressedChunk(NamedTuple):
    hypertable_name: str
    schema: str
    name: str
    range_start: datetime
    range_end: datetime


def list_partially_compressed_chunks(table_name_prefix: str) -> List[PartiallyCompressedChunk]:
    """
    Return every partially-compressed chunk of the public hypertables whose names are table_name_prefix followed by '_'
    (i.e. the tables of a product's datasets: see Dataset.get_table_name), ordered by hypertable then range.
    Callers must check that each hypertable_name is really one of their datasets' tables.
    """
    with get_db_cursor() as cur:
        cur.execute("""
            SELECT i.hypertable_name, i.chunk_schema, i.chunk_name, i.range_start, i.range_end
            FROM timescaledb_information.chunks i
            JOIN _timescaledb_catalog.chunk c
              ON c.relid = format('%%I.%%I', i.chunk_schema, i.chunk_name)::regclass
            WHERE i.hypertable_schema = 'public'
              AND i.hypertable_name LIKE %(pattern)s ESCAPE '\\'
              AND c.status & %(partial)s != 0
            ORDER BY i.hypertable_name, i.range_start
        """, {'pattern': cagg_name_like_pattern(table_name_prefix), 'partial': _CHUNK_STATUS_COMPRESSED_PARTIAL})
        return [PartiallyCompressedChunk(*row) for row in cur.fetchall()]


def select_partially_compressed_chunks(table_name: str, spans: Collection[TimeSpan]) -> List[Tuple[str, str]]:
    """Return (schema, name) of each of table_name's partially-compressed chunks overlapping any of spans, once."""
    if len(spans) == 0:
        return []
    with get_db_cursor() as cur:
        cur.execute("""
            SELECT i.chunk_schema, i.chunk_name
            FROM timescaledb_information.chunks i
            JOIN _timescaledb_catalog.chunk c
              ON c.relid = format('%%I.%%I', i.chunk_schema, i.chunk_name)::regclass
            WHERE i.hypertable_schema = 'public'
              AND i.hypertable_name   = %(table_name)s
              AND c.status & %(partial)s != 0
              AND EXISTS (
                  SELECT 1
                  FROM unnest(%(begins)s::timestamptz[], %(ends)s::timestamptz[]) AS s(span_begin, span_end)
                  WHERE i.range_start < s.span_end AND i.range_end > s.span_begin
              )
            ORDER BY i.range_start
        """, {'table_name': table_name, 'partial': _CHUNK_STATUS_COMPRESSED_PARTIAL,
              'begins': [span.begin for span in spans], 'ends': [span.end for span in spans]})
        return cur.fetchall()


def recompress_chunk(schema: str, name: str) -> None:
    """
    Recompress one partially-compressed chunk and reclaim the row-store space its reload left behind.
    compress_chunk moves the reinserted rows back into the columnstore; VACUUM + REINDEX then reclaim the heap and index
    bloat.  Each step waits at most RECOMPRESS_LOCK_TIMEOUT for its locks, raising LockNotAvailable otherwise.
    """
    chunk = f'{schema}.{name}'
    with get_db_cursor() as cur:
        cur.execute(f"SET LOCAL lock_timeout = '{RECOMPRESS_LOCK_TIMEOUT}'")
        cur.execute('SELECT compress_chunk(%s, if_not_compressed => true)', (chunk,))
    # VACUUM and REINDEX cannot run in a transaction block, so SET LOCAL is unavailable: set lock_timeout for the
    # session and reset it before the connection returns to the pool.  Without it, a REINDEX queued behind an ingest
    # worker's reload of this chunk would block every later writer and index reader of it.
    with get_db_cursor(autocommit=True) as cur:
        cur.execute(f"SET lock_timeout = '{RECOMPRESS_LOCK_TIMEOUT}'")
        try:
            cur.execute(f'VACUUM {chunk}')
            cur.execute(f'REINDEX TABLE {chunk}')
        finally:
            cur.execute('RESET lock_timeout')


def recompress_reloaded_chunks(table_name: str, spans: Collection[TimeSpan]) -> int:
    """
    Recompress each of table_name's partially-compressed chunks overlapping spans (changed windows of the table), once.
    Best-effort: never raises, logging any chunk which could not be recompressed.  Returns the number recompressed.
    """
    try:
        chunks = select_partially_compressed_chunks(table_name, spans)
    except Exception as e:
        log.warning(f'Recompression of reloaded chunks of {table_name} skipped: could not select chunks: {e}')
        return 0

    recompressed_count = 0
    for schema, name in chunks:
        log.info(f'Recompressing reloaded chunk {schema}.{name} of {table_name}')
        try:
            recompress_chunk(schema, name)
            recompressed_count += 1
        except Exception as e:
            log.warning(f'Recompression of reloaded chunk {schema}.{name} of {table_name} failed: {e}')
    return recompressed_count
