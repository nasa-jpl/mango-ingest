"""
Queue of continuous-aggregate refresh requests.

Ingest workers (and ensure) record the window of a dataset's base table which they changed, in the same transaction as
the change itself.  The cagg refresher service consumes these requests, refreshes every aggregation level of the dataset
over the requested windows, then deletes the requests.

Each request describes a window of the base (level-0) table only.  The window to refresh at each aggregation level is
derived from it by the refresher (see caggs.refresh_dataset_windows).
"""
import logging
from dataclasses import dataclass
from datetime import timedelta
from typing import Collection, Dict, List, Optional, Tuple

from masschange.dataproducts.datasetfactory import DatasetFactory
from masschange.dataproducts.datasetversion import DatasetVersion
from masschange.dataproducts.timeseriesdataset import TimeSeriesDataset
from masschange.dataproducts.utils import resolve_dataproduct
from masschange.db.conn import get_db_cursor
from masschange.db.constants.tablenames import CAGG_REFRESH_REQUESTS_TABLE_NAME
from masschange.utils.timespan import TimeSpan

log = logging.getLogger()

# Backoff after a failed refresh is min(2^attempts * BACKOFF_BASE, BACKOFF_MAX)
BACKOFF_BASE = timedelta(minutes=1)
BACKOFF_MAX = timedelta(hours=1)

# Matches rows belonging to one dataset.  version is NULL for the legacy null version, hence IS NOT DISTINCT FROM.
_DATASET_CONDITION = """
    product_id_str = %(product_id_str)s
    AND version IS NOT DISTINCT FROM %(version)s
    AND instrument_id = %(instrument_id)s
"""


@dataclass(frozen=True)
class DatasetKey:
    """Identifies a dataset in the request table, independently of DataProduct instances"""
    product_id_str: str
    version: Optional[str]
    instrument_id: str

    @classmethod
    def from_dataset(cls, dataset: TimeSeriesDataset) -> 'DatasetKey':
        return cls(product_id_str=dataset.product.get_full_id(),
                   version=dataset.version.value,
                   instrument_id=dataset.instrument_id)

    def to_dataset(self) -> TimeSeriesDataset:
        product = resolve_dataproduct(self.product_id_str)
        return DatasetFactory.create(product, DatasetVersion(self.version), self.instrument_id)

    def as_params(self) -> dict:
        return {'product_id_str': self.product_id_str, 'version': self.version, 'instrument_id': self.instrument_id}

    def __str__(self):
        return f'{self.product_id_str}/{self.version}/{self.instrument_id}'


def enqueue_refresh(cur, dataset: TimeSeriesDataset, span: TimeSpan) -> None:
    """
    Request a refresh of all of dataset's caggs over span (a window of the base table).
    Uses the caller's cursor, so that the request commits or rolls back together with the caller's data change.
    """
    sql = f"""
        INSERT INTO {CAGG_REFRESH_REQUESTS_TABLE_NAME} (product_id_str, version, instrument_id, span_begin, span_end)
        VALUES (%(product_id_str)s, %(version)s, %(instrument_id)s, %(span_begin)s, %(span_end)s)
    """
    params = DatasetKey.from_dataset(dataset).as_params()
    params.update({'span_begin': span.begin, 'span_end': span.end})
    cur.execute(sql, params)
    log.debug(f'enqueued cagg refresh request for {dataset.get_table_name()} over {span}')


def list_pending_datasets() -> List[DatasetKey]:
    """
    Return the datasets having pending refresh requests, oldest request first, excluding any dataset which is backing
    off after a failed refresh.
    """
    sql = f"""
        SELECT product_id_str, version, instrument_id
        FROM {CAGG_REFRESH_REQUESTS_TABLE_NAME}
        GROUP BY product_id_str, version, instrument_id
        HAVING bool_and(
            last_attempt_at IS NULL
            OR last_attempt_at + LEAST(
                    power(2, LEAST(attempts, 10)) * %(backoff_base)s::interval,
                    %(backoff_max)s::interval
               ) <= NOW()
        )
        ORDER BY min(requested_at), min(id)
    """
    with get_db_cursor() as cur:
        cur.execute(sql, {'backoff_base': BACKOFF_BASE, 'backoff_max': BACKOFF_MAX})
        return [DatasetKey(*row) for row in cur.fetchall()]


def list_pending_spans(product_id_strs: Collection[str]) -> Dict[DatasetKey, List[TimeSpan]]:
    """Return the requested spans of every pending request of the given products' datasets, whether or not backing off"""
    sql = f"""
        SELECT product_id_str, version, instrument_id, span_begin, span_end
        FROM {CAGG_REFRESH_REQUESTS_TABLE_NAME}
        WHERE product_id_str = ANY(%(product_id_strs)s)
    """
    spans: Dict[DatasetKey, List[TimeSpan]] = {}
    with get_db_cursor() as cur:
        cur.execute(sql, {'product_id_strs': list(product_id_strs)})
        for product_id_str, version, instrument_id, span_begin, span_end in cur.fetchall():
            key = DatasetKey(product_id_str, version, instrument_id)
            spans.setdefault(key, []).append(TimeSpan(begin=span_begin, end=span_end))
    return spans


def claim(key: DatasetKey, max_span: Optional[timedelta] = None,
          max_count: Optional[int] = None) -> Tuple[List[int], List[TimeSpan]]:
    """
    Return the ids and spans of the dataset's oldest pending requests: all of them by default, or, with max_span and/or
    max_count, as many as fit within that total span duration and count, so that one dataset's backlog cannot
    monopolise a refresher.  At least one request is always returned; if the oldest request alone exceeds max_span, it
    is first split in the table into a leading part of max_span, which is returned, and the remainder, which stays
    pending (with the same requested_at and backoff state).
    Requests are not removed: pass the returned ids to complete() once every level has been refreshed, so that
    requests survive a crash mid-cascade and requests arriving meanwhile are kept for the next pass.
    Returns ([], []) if nothing is pending.

    Using the exact id list (rather than max_id) prevents complete() from deleting a request whose id was assigned
    before claim() ran but whose transaction committed after.

    Exclusivity between refreshers is provided by the per-dataset advisory lock held by the caller, not by row locks.
    """
    select_sql = f"""
        SELECT id, span_begin, span_end
        FROM {CAGG_REFRESH_REQUESTS_TABLE_NAME}
        WHERE {_DATASET_CONDITION}
        ORDER BY id
        LIMIT %(max_count)s
    """
    split_sql = f"""
        WITH head AS (
            UPDATE {CAGG_REFRESH_REQUESTS_TABLE_NAME}
            SET span_end = %(cut)s
            WHERE id = %(id)s
            RETURNING *
        )
        INSERT INTO {CAGG_REFRESH_REQUESTS_TABLE_NAME}
            (product_id_str, version, instrument_id, span_begin, span_end, requested_at, attempts, last_attempt_at,
             last_error)
        SELECT product_id_str, version, instrument_id, %(cut)s, %(end)s, requested_at, attempts, last_attempt_at,
               last_error
        FROM head
    """
    params = key.as_params()
    params['max_count'] = max_count  # LIMIT NULL is no limit
    with get_db_cursor() as cur:
        cur.execute(select_sql, params)
        rows = cur.fetchall()
        if len(rows) == 0:
            return [], []

        if max_span is not None:
            taken = []
            total_span = timedelta(0)
            for row in rows:
                total_span += row[2] - row[1]
                if taken and total_span > max_span:
                    break
                taken.append(row)
            rows = taken

            first_id, first_begin, first_end = rows[0]
            if first_end - first_begin > max_span:
                cut = first_begin + max_span
                cur.execute(split_sql, {'id': first_id, 'cut': cut, 'end': first_end})
                log.info(f'split cagg refresh request {first_id} of {key} at {cut}, leaving [{cut}, {first_end}] pending')
                rows = [(first_id, first_begin, cut)]

    ids = [row[0] for row in rows]
    spans = [TimeSpan(begin=row[1], end=row[2]) for row in rows]
    return ids, spans


def complete(key: DatasetKey, ids: List[int]) -> int:
    """Delete the dataset's requests whose ids were returned by claim().  Returns the number deleted."""
    sql = f"""
        DELETE FROM {CAGG_REFRESH_REQUESTS_TABLE_NAME}
        WHERE {_DATASET_CONDITION}
            AND id = ANY(%(ids)s)
    """
    params = key.as_params()
    params['ids'] = ids
    with get_db_cursor() as cur:
        cur.execute(sql, params)
        return cur.rowcount


def record_failure(key: DatasetKey, ids: List[int], err_msg: str) -> None:
    """Record a failed refresh attempt against the dataset's claimed requests, starting their backoff."""
    sql = f"""
        UPDATE {CAGG_REFRESH_REQUESTS_TABLE_NAME}
        SET attempts = attempts + 1, last_attempt_at = NOW(), last_error = %(err_msg)s
        WHERE {_DATASET_CONDITION}
            AND id = ANY(%(ids)s)
    """
    params = key.as_params()
    params.update({'ids': ids, 'err_msg': err_msg})
    with get_db_cursor() as cur:
        cur.execute(sql, params)
