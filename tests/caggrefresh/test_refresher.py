import glob
import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

import psycopg2

from masschange.caggrefresher.main import CaggRefresher, dataset_refresh_lock
from masschange.dataproducts.datasetfactory import DatasetFactory
from masschange.dataproducts.datasetversion import DatasetVersion
from masschange.dataproducts.implementations.gracefo.primary.acc1a import GraceFOAcc1ADataProduct
from masschange.dataproducts.implementations.gracefo.offred.offred import GraceFOOffredDataProduct
from masschange.db.conn import get_db_cursor, get_conn_pool
from masschange.db.constants.tablenames import CAGG_REFRESH_REQUESTS_TABLE_NAME
from masschange.db.data import caggrefreshqueue, caggs
from masschange.db.data.caggrefreshqueue import DatasetKey, enqueue_refresh, claim, complete, record_failure, \
    list_pending_datasets, BACKOFF_MAX
from masschange.db.data.caggs import cagg_name_like_pattern, merge_spans, get_level_refresh_spans, delete_caggs, \
    get_extant_continuous_aggregates, _floor_to_bucket, _TIMESCALEDB_BUCKET_ORIGIN
from masschange.ingest.executor import ingest
from masschange.ingest.executor.ingest import ingest_file_to_db
from masschange.utils.timespan import TimeSpan
from tests.ingest.base import IngestTestCaseBase

T0 = datetime(2023, 6, 1, tzinfo=timezone.utc)


def _span(begin_hours: float, end_hours: float) -> TimeSpan:
    return TimeSpan(begin=T0 + timedelta(hours=begin_hours), end=T0 + timedelta(hours=end_hours))


def _pending_rows():
    with get_db_cursor() as cur:
        cur.execute(f'SELECT id, span_begin, span_end, attempts, last_error FROM {CAGG_REFRESH_REQUESTS_TABLE_NAME} ORDER BY id')
        return cur.fetchall()


class SpanLogicTestCase(unittest.TestCase):
    """Pure logic: no database access"""
    dataset = DatasetFactory.create(GraceFOAcc1ADataProduct(), DatasetVersion('04'), 'C')

    def test_cagg_name_like_pattern_escapes_wildcards_and_separator(self):
        self.assertEqual('a\\_b\\%c\\\\d\\_%', cagg_name_like_pattern('a_b%c\\d'))

    def test_merge_spans_merges_overlapping_and_adjacent(self):
        merged = merge_spans([_span(5, 6), _span(0, 1), _span(1, 2), _span(1.5, 3)])
        self.assertEqual([_span(0, 3), _span(5, 6)], merged)

    def test_merge_spans_empty(self):
        self.assertEqual([], merge_spans([]))

    def test_level_spans_are_padded_by_level_bucket(self):
        product = self.dataset.product
        for level in product.get_available_aggregation_levels():
            bucket = product.get_cagg_bucket_interval(level)
            spans = get_level_refresh_spans(self.dataset, level, [_span(0, 1)], chunk_max_row_count=float('inf'))
            self.assertEqual([TimeSpan(begin=T0 - bucket, end=T0 + timedelta(hours=1) + bucket)], spans)

    def test_level_spans_are_split_contiguously_when_large(self):
        level = 1
        spans = get_level_refresh_spans(self.dataset, level, [_span(0, 10)], chunk_max_row_count=1000)
        self.assertGreater(len(spans), 1)
        bucket = self.dataset.product.get_cagg_bucket_interval(level)
        self.assertEqual(T0 - bucket, spans[0].begin)
        self.assertEqual(T0 + timedelta(hours=10) + bucket, spans[-1].end)
        for earlier, later in zip(spans, spans[1:]):
            self.assertEqual(earlier.end, later.begin)


class RefreshQueueTestCase(IngestTestCaseBase):
    product = GraceFOAcc1ADataProduct()
    version = DatasetVersion('04')
    instrument_id = 'C'
    input_dir = './tests/input_data/ingest/test_ingest/'

    def setUp(self):
        super().setUp()
        self.dataset = DatasetFactory.create(self.product, self.version, self.instrument_id)
        self.key = DatasetKey.from_dataset(self.dataset)
        # TRUNCATE does not empty cagg materializations, so drop the caggs: the first ingest recreates them empty
        delete_caggs(get_extant_continuous_aggregates(self.dataset))
        self.input_filepaths = sorted(f for f in glob.glob(os.path.join(self.input_dir, '*', '*')) if os.path.isfile(f))

    def _ingest_all(self):
        for fp in self.input_filepaths:
            ingest_file_to_db(self.product, fp)

    def _cagg_row_counts(self):
        counts = {}
        with get_db_cursor() as cur:
            for level in self.product.get_available_aggregation_levels():
                cur.execute(f'SELECT count(*) FROM {self.dataset.get_table_or_view_name(level)}')
                counts[level] = cur.fetchone()[0]
        return counts

    def test_ingest_enqueues_one_request_per_file(self):
        self._ingest_all()
        rows = _pending_rows()
        self.assertEqual(len(self.input_filepaths), len(rows))
        for _, span_begin, span_end, attempts, _ in rows:
            self.assertLessEqual(span_begin, span_end)
            self.assertEqual(0, attempts)

    def test_failed_load_rolls_back_delete_and_request(self):
        self._ingest_all()
        count_before = len(self.dataset.select(datetime(2000, 1, 1, tzinfo=timezone.utc),
                                               datetime(2999, 1, 1, tzinfo=timezone.utc),
                                               aggregation_level=0, limit_data_span=False))
        requests_before = len(_pending_rows())

        with mock.patch.object(ingest, 'ingest_df', side_effect=RuntimeError('forced COPY failure')):
            with self.assertRaises(RuntimeError):
                ingest_file_to_db(self.product, self.input_filepaths[0])

        count_after = len(self.dataset.select(datetime(2000, 1, 1, tzinfo=timezone.utc),
                                              datetime(2999, 1, 1, tzinfo=timezone.utc),
                                              aggregation_level=0, limit_data_span=False))
        self.assertEqual(count_before, count_after)
        self.assertEqual(requests_before, len(_pending_rows()))

    def test_refresher_populates_every_level_completely_and_drains_queue(self):
        self._ingest_all()
        CaggRefresher(poll_sleep_delay=timedelta(0)).run(loop_forever=False)

        self.assertEqual([], _pending_rows())
        counts = self._cagg_row_counts()
        for level, count in counts.items():
            self.assertGreater(count, 0, f'level {level} cagg is empty')

        # a refresh over all the data must find nothing left to materialise
        _refresh_whole_data_extent(self.dataset)
        self.assertEqual(counts, self._cagg_row_counts())

    def test_complete_keeps_requests_arriving_after_claim(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 1))
        ids, spans = claim(self.key)
        self.assertEqual([_span(0, 1)], spans)

        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(2, 3))
        self.assertEqual(1, complete(self.key, ids))

        remaining = _pending_rows()
        self.assertEqual(1, len(remaining))
        self.assertEqual(_span(2, 3), TimeSpan(begin=remaining[0][1], end=remaining[0][2]))

    def test_failure_keeps_requests_and_backs_off(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 1))
        self.assertEqual([self.key], list_pending_datasets())

        with mock.patch('masschange.caggrefresher.main.refresh_dataset_windows', side_effect=RuntimeError('boom')):
            CaggRefresher(poll_sleep_delay=timedelta(0)).process_pending()

        rows = _pending_rows()
        self.assertEqual(1, len(rows))
        self.assertEqual(1, rows[0][3])
        self.assertIn('boom', rows[0][4])
        self.assertEqual([], list_pending_datasets())  # in backoff

        with mock.patch.object(caggrefreshqueue, 'BACKOFF_BASE', timedelta(0)):
            self.assertEqual([self.key], list_pending_datasets())

    def test_statement_cancel_is_a_dataset_failure_and_backs_off(self):
        """OperationalError-class failures of the refresh itself (here 57014) must back off, not retry forever"""
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 1))

        def cancelled_refresh(dataset, spans, cur):
            cur.execute("SET statement_timeout = '10ms'")
            try:
                cur.execute('SELECT pg_sleep(1)')
            finally:
                cur.execute('RESET statement_timeout')

        with mock.patch('masschange.caggrefresher.main.refresh_dataset_windows', side_effect=cancelled_refresh):
            self.assertTrue(CaggRefresher(poll_sleep_delay=timedelta(0)).process_dataset(self.key))

        rows = _pending_rows()
        self.assertEqual(1, rows[0][3])
        self.assertIn('QueryCanceled', rows[0][4])
        self.assertEqual([], list_pending_datasets())  # in backoff

    def test_connection_loss_is_raised_without_backoff(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 1))

        lost = psycopg2.OperationalError('server closed the connection unexpectedly')
        with mock.patch('masschange.caggrefresher.main.refresh_dataset_windows', side_effect=lost):
            with self.assertRaises(psycopg2.OperationalError):
                CaggRefresher(poll_sleep_delay=timedelta(0)).process_dataset(self.key)

        self.assertEqual(0, _pending_rows()[0][3])

    def test_bounded_claim_takes_oldest_requests_within_span_budget(self):
        with get_db_cursor() as cur:
            for begin in (0, 2, 4):
                enqueue_refresh(cur, self.dataset, _span(begin, begin + 1))
        ids, spans = claim(self.key, max_span=timedelta(hours=2))
        self.assertEqual([_span(0, 1), _span(2, 3)], spans)
        ids, spans = claim(self.key, max_count=1)
        self.assertEqual([_span(0, 1)], spans)
        self.assertEqual(3, len(_pending_rows()))

    def test_bounded_claim_splits_oversized_request(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 10))
        ids, spans = claim(self.key, max_span=timedelta(hours=4))
        self.assertEqual([_span(0, 4)], spans)
        self.assertEqual(1, complete(self.key, ids))

        remaining = _pending_rows()
        self.assertEqual(1, len(remaining))
        self.assertEqual(_span(4, 10), TimeSpan(begin=remaining[0][1], end=remaining[0][2]))

    def test_refresher_bounds_work_per_dataset_per_pass(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 10))
        refresher = CaggRefresher(poll_sleep_delay=timedelta(0), max_span_per_pass=timedelta(hours=4))
        with mock.patch('masschange.caggrefresher.main.refresh_dataset_windows') as refresh:
            self.assertEqual(1, refresher.process_pending())
            self.assertEqual([_span(0, 4)], refresh.call_args.args[1])
            refresher.run(loop_forever=False)
        self.assertEqual(3, refresh.call_count)  # [0,4), [4,8), [8,10)
        self.assertEqual([], _pending_rows())

    def test_one_shot_run_raises_rather_than_retrying_forever(self):
        refresher = CaggRefresher(poll_sleep_delay=timedelta(0))
        with mock.patch('masschange.caggrefresher.main.list_pending_datasets', side_effect=RuntimeError('boom')), \
                mock.patch('masschange.caggrefresher.main.time.sleep') as sleep:
            with self.assertRaises(RuntimeError):
                refresher.run(loop_forever=False)
        sleep.assert_not_called()

    def test_record_failure_only_marks_claimed_requests(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 1))
        ids, _ = claim(self.key)
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(2, 3))
        record_failure(self.key, ids, 'err')
        self.assertEqual([1, 0], [row[3] for row in _pending_rows()])

    def test_dataset_held_by_another_refresher_is_skipped(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 1))

        with dataset_refresh_lock(self.dataset.get_table_name()) as (acquired, _):
            self.assertTrue(acquired)
            processed = CaggRefresher(poll_sleep_delay=timedelta(0)).process_dataset(self.key)
            self.assertFalse(processed)
            self.assertEqual(1, len(_pending_rows()))

    def _register_refresh_window(self, holder_pid: int, created_at_sql: str) -> None:
        """Plant a TimescaleDB refresh-window registration covering all time on the level-1 cagg"""
        with get_db_cursor() as cur:
            cur.execute(f"""
                INSERT INTO _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges
                    (materialization_id, start_range, end_range, pid, job_id, created_at)
                SELECT mat_hypertable_id, -9223372036854775807, 9223372036854775807, %(pid)s, 0, {created_at_sql}
                FROM _timescaledb_catalog.continuous_agg
                WHERE user_view_name = %(view)s
            """, {'pid': holder_pid, 'view': self.dataset.get_table_or_view_name(1)})
            self.assertEqual(1, cur.rowcount)

    def _registration_count(self) -> int:
        with get_db_cursor() as cur:
            cur.execute('SELECT count(*) FROM _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges')
            return cur.fetchone()[0]

    def _with_other_backend(self, test):
        """Run test(pid) while another live backend, started now, holds pid"""
        pool = get_conn_pool()
        holder = pool.getconn()
        try:
            test(holder.get_backend_pid())
        finally:
            pool.putconn(holder)

    def test_stale_registration_with_reused_pid_is_cleared_and_refresh_retried(self):
        self._ingest_all()

        def test(holder_pid):
            # registered a day before the backend now holding its pid started, so that backend cannot have made it
            self._register_refresh_window(holder_pid, "now() - interval '1 day'")
            refresher = CaggRefresher(poll_sleep_delay=timedelta(0))
            self.assertFalse(refresher.process_dataset(self.key))  # conflict, stale registration cleared
            self.assertEqual(0, self._registration_count())
            self.assertTrue(refresher.process_dataset(self.key))  # retried at once, without waiting
            self.assertEqual([], _pending_rows())

        self._with_other_backend(test)

    def test_live_registration_is_kept_and_refresh_deferred(self):
        self._ingest_all()

        def test(holder_pid):
            # registered after the backend holding its pid started: possibly a live refresh, so must be kept
            self._register_refresh_window(holder_pid, 'clock_timestamp()')
            try:
                refresher = CaggRefresher(poll_sleep_delay=timedelta(0))
                self.assertFalse(refresher.process_dataset(self.key))
                self.assertEqual(1, self._registration_count())
                self.assertEqual(0, refresher.process_pending())  # deferred for CONFLICT_RETRY_DELAY
                self.assertEqual(len(self.input_filepaths), len(_pending_rows()))
            finally:
                with get_db_cursor() as cur:
                    cur.execute('DELETE FROM _timescaledb_catalog.continuous_aggs_jobs_refresh_ranges '
                                'WHERE pid = %s', (holder_pid,))

        self._with_other_backend(test)

    def test_autocommit_is_reset_when_connection_returns_to_pool(self):
        with get_db_cursor(autocommit=True):
            pass
        pool = get_conn_pool()
        for conn in pool._pool:
            self.assertFalse(conn.autocommit)

    def test_excluded_products_are_not_refreshed(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 1))
        refresher = CaggRefresher(poll_sleep_delay=timedelta(0), excluded_product_ids=[self.product.get_full_id()])
        self.assertEqual(0, refresher.process_pending())
        self.assertEqual(1, len(_pending_rows()))

    def test_list_pending_datasets_with_extreme_attempts(self):
        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, _span(0, 1))
        with get_db_cursor() as cur:
            cur.execute(
                f"UPDATE {CAGG_REFRESH_REQUESTS_TABLE_NAME} SET attempts = 1000, last_attempt_at = NOW()"
            )
        # Must not raise (overflow was: power(2,1000) * interval raises 'interval out of range')
        result = list_pending_datasets()
        # With attempts=1000 and last_attempt_at=NOW(), the dataset is in backoff (BACKOFF_MAX applied)
        self.assertEqual([], result)

    def test_complete_does_not_delete_concurrently_inserted_request(self):
        pool = get_conn_pool()
        conn_a = pool.getconn()
        conn_b = pool.getconn()
        try:
            # Worker A inserts, does not commit yet
            cur_a = conn_a.cursor()
            cur_a.execute(
                f"INSERT INTO {CAGG_REFRESH_REQUESTS_TABLE_NAME} "
                f"(product_id_str, version, instrument_id, span_begin, span_end) "
                f"VALUES (%(product_id_str)s, %(version)s, %(instrument_id)s, %(span_begin)s, %(span_end)s)",
                {**self.key.as_params(), 'span_begin': _span(0, 1).begin, 'span_end': _span(0, 1).end}
            )

            # Worker B inserts and commits
            cur_b = conn_b.cursor()
            cur_b.execute(
                f"INSERT INTO {CAGG_REFRESH_REQUESTS_TABLE_NAME} "
                f"(product_id_str, version, instrument_id, span_begin, span_end) "
                f"VALUES (%(product_id_str)s, %(version)s, %(instrument_id)s, %(span_begin)s, %(span_end)s)",
                {**self.key.as_params(), 'span_begin': _span(2, 3).begin, 'span_end': _span(2, 3).end}
            )
            conn_b.commit()

            # Refresher claims (only sees B's row)
            ids, spans = claim(self.key)
            self.assertEqual(1, len(ids))
            self.assertEqual([_span(2, 3)], spans)

            # A's transaction commits after claim
            conn_a.commit()

            # complete() with B's ids must not delete A's row
            self.assertEqual(1, complete(self.key, ids))

            remaining = _pending_rows()
            self.assertEqual(1, len(remaining))
            self.assertEqual(_span(0, 1), TimeSpan(begin=remaining[0][1], end=remaining[0][2]))
        finally:
            conn_a.rollback()
            pool.putconn(conn_a)
            pool.putconn(conn_b)


class BucketAlignmentTestCase(unittest.TestCase):
    """Pure-logic tests: verify split boundaries are bucket-aligned for every product level."""

    @classmethod
    def setUpClass(cls):
        os.environ.setdefault('OFFRED_METADATA_FILEPATH', './tests/input_data/offred/fake_fields_metadata.json')

    def _assert_internal_boundaries_aligned(self, dataset, level):
        bucket = dataset.product.get_cagg_bucket_interval(level)
        # Force splitting by using chunk_max_row_count=1
        spans = get_level_refresh_spans(dataset, level, [_span(0, 48)], chunk_max_row_count=1)
        if len(spans) <= 1:
            return  # no internal boundary to check
        for earlier, later in zip(spans[:-1], spans[1:]):
            self.assertEqual(earlier.end, later.begin, f'level {level}: gap between pieces')
            # Each internal boundary must be bucket-aligned
            aligned = _floor_to_bucket(earlier.end, bucket)
            self.assertEqual(aligned, earlier.end,
                             f'level {level}: boundary {earlier.end} is not aligned to bucket {bucket}')

    def test_acc1a_split_boundaries_are_bucket_aligned(self):
        dataset = DatasetFactory.create(GraceFOAcc1ADataProduct(), DatasetVersion('04'), 'C')
        for level in dataset.product.get_available_aggregation_levels():
            self._assert_internal_boundaries_aligned(dataset, level)

    def test_offred_split_boundaries_are_bucket_aligned(self):
        dataset = DatasetFactory.create(GraceFOOffredDataProduct(), DatasetVersion('00'), 'GF1')
        for level in dataset.product.get_available_aggregation_levels():
            self._assert_internal_boundaries_aligned(dataset, level)


class LargeRefreshTestCase(IngestTestCaseBase):
    """
    Refreshes large enough to be split into several refresh_continuous_aggregate() calls per level, and across several
    refresher passes, must materialise every bucket.  A bucket straddling a split point lies wholly inside neither
    piece, so is never materialised unless split points are bucket edges.
    """
    product = GraceFOAcc1ADataProduct()
    version = DatasetVersion('04')
    instrument_id = 'C'
    input_filepath = sorted(f for f in glob.glob('./tests/input_data/ingest/test_ingest/*/*') if os.path.isfile(f))[0]

    # deliberately not bucket-aligned at any level, and next to (not overlapping) the input file's data, since the
    # final whole-extent refresh costs time in proportion to the span between the earliest and latest data
    synthetic_begin = datetime(2023, 6, 3, 1, 13, 7, 250000, tzinfo=timezone.utc)  # the file holds 2023-06-03 00:00:00-01
    synthetic_duration = timedelta(hours=6)
    background_row_interval = timedelta(minutes=7, seconds=11)

    # Split thresholds lowered so that a 6-hour request is split at most levels.  At the production thresholds (at least
    # 1 day or 2000 buckets per piece) splitting most levels needs a request of months, and a refresh costs time in
    # proportion to its bucket count however sparse the data (~10s per day at ACC1A level 1), so the test would take hours.
    test_max_buckets_per_refresh = 10
    test_min_max_refresh_duration = timedelta(minutes=10)

    def setUp(self):
        super().setUp()
        for name, value in [('_REFRESH_CHUNK_MAX_BUCKETS', self.test_max_buckets_per_refresh),
                            ('_REFRESH_CHUNK_MIN_MAX_DURATION', self.test_min_max_refresh_duration)]:
            patcher = mock.patch.object(caggs, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.dataset = DatasetFactory.create(self.product, self.version, self.instrument_id)
        self.key = DatasetKey.from_dataset(self.dataset)
        delete_caggs(get_extant_continuous_aggregates(self.dataset))
        ingest_file_to_db(self.product, self.input_filepath)  # creates the table and its (empty) caggs
        CaggRefresher(poll_sleep_delay=timedelta(0)).run(loop_forever=False)
        self.request_span = TimeSpan(begin=self.synthetic_begin, end=self.synthetic_begin + self.synthetic_duration)

    def _naive_split_points(self):
        """
        For each level, the points at which the request's refresh window would be split if split points were not
        snapped to bucket edges, i.e. where an unaligned split would cut a bucket in two.
        """
        points_by_level = {}
        for level in self.product.get_available_aggregation_levels():
            with mock.patch('masschange.db.data.caggs._floor_to_bucket', wraps=_floor_to_bucket) as floor_spy:
                get_level_refresh_spans(self.dataset, level, [self.request_span])
            points_by_level[level] = [c.args[0] for c in floor_spy.call_args_list]
        return points_by_level

    def _insert_synthetic_rows(self, timestamps):
        """Insert copies of the table's first row at each of timestamps, as a load into the base table would"""
        table_name = self.dataset.get_table_name()
        ts_column = self.product.TIMESTAMP_COLUMN_NAME
        with get_db_cursor() as cur:
            cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' "
                        "AND table_name = %s ORDER BY ordinal_position", (table_name,))
            columns = [row[0] for row in cur.fetchall()]
            other_columns = ', '.join(f'"{c}"' for c in columns if c != ts_column)
            cur.execute(f"""
                INSERT INTO {table_name} ({other_columns}, "{ts_column}")
                SELECT {other_columns}, ts
                FROM (SELECT * FROM {table_name} ORDER BY "{ts_column}" LIMIT 1) template,
                     unnest(%s::timestamptz[]) AS ts
            """, (list(timestamps),))

    def _prepare_large_request(self):
        """Insert synthetic data across the request span, and request its refresh.  Returns the naive split points."""
        naive_points_by_level = self._naive_split_points()
        split_level_count = sum(1 for points in naive_points_by_level.values() if len(points) > 0)
        self.assertGreaterEqual(split_level_count, 5, 'the request is too small to be split at most levels')

        background = []
        ts = self.request_span.begin
        while ts < self.request_span.end:
            background.append(ts)
            ts += self.background_row_interval
        self._insert_synthetic_rows(background + [p for points in naive_points_by_level.values() for p in points])

        with get_db_cursor() as cur:
            enqueue_refresh(cur, self.dataset, self.request_span)
        return naive_points_by_level

    def _cagg_contents(self):
        """A digest and row count of each level's materialised contents"""
        contents = {}
        with get_db_cursor() as cur:
            for level in self.product.get_available_aggregation_levels():
                cur.execute(f"SELECT md5(coalesce(string_agg(v::text, '|' ORDER BY v::text), '')), count(*) "
                            f"FROM {self.dataset.get_table_or_view_name(level)} v")
                contents[level] = cur.fetchone()
        return contents

    def _assert_fully_materialised(self, naive_points_by_level):
        self.assertEqual([], _pending_rows())
        contents = self._cagg_contents()

        # every bucket holding a naive split point is materialised
        with get_db_cursor() as cur:
            for level, points in naive_points_by_level.items():
                if not points:
                    continue
                bucket = self.product.get_cagg_bucket_interval(level)
                expected_buckets = {_floor_to_bucket(p, bucket) for p in points}
                cur.execute(f'SELECT "{self.product.TIMESTAMP_COLUMN_NAME}" '
                            f'FROM {self.dataset.get_table_or_view_name(level)} '
                            f'WHERE "{self.product.TIMESTAMP_COLUMN_NAME}" = ANY(%s)', (list(expected_buckets),))
                missing = expected_buckets - {row[0] for row in cur.fetchall()}
                self.assertEqual(set(), missing, f'level {level}: buckets straddling split points not materialised')

        # a refresh over all the data must find nothing left to materialise
        _refresh_whole_data_extent(self.dataset)
        self.assertEqual(contents, self._cagg_contents())

    def test_request_split_within_one_pass_is_fully_materialised(self):
        naive_points_by_level = self._prepare_large_request()
        refresher = CaggRefresher(poll_sleep_delay=timedelta(0), max_span_per_pass=self.synthetic_duration * 2)
        with mock.patch('masschange.db.data.caggs._refresh_continuous_aggregate',
                        wraps=caggs._refresh_continuous_aggregate) as refresh_spy:
            refresher.run(loop_forever=False)
        self.assertGreater(refresh_spy.call_count, 5 * len(self.product.get_available_aggregation_levels()),
                           'the request was not split into many refresh calls')
        self._assert_fully_materialised(naive_points_by_level)

    def test_request_split_across_passes_is_fully_materialised(self):
        naive_points_by_level = self._prepare_large_request()
        # an unaligned per-pass span, so that claim() cuts the request at points which are not bucket edges either
        max_span_per_pass = timedelta(hours=1, minutes=23, seconds=7)
        refresher = CaggRefresher(poll_sleep_delay=timedelta(0), max_span_per_pass=max_span_per_pass)
        with mock.patch.object(refresher, 'process_dataset', wraps=refresher.process_dataset) as pass_spy:
            refresher.run(loop_forever=False)
        self.assertGreater(pass_spy.call_count, self.synthetic_duration / max_span_per_pass,
                           'the request was not refreshed over several passes')
        self._assert_fully_materialised(naive_points_by_level)


class BucketAlignmentAgainstDatabaseTestCase(IngestTestCaseBase):
    """
    Split points must be edges of the buckets TimescaleDB actually uses, rather than of buckets computed by the same
    Python logic as the split points (_floor_to_bucket and its assumed origin).
    """

    def _internal_boundaries(self, dataset, level):
        # chunk_max_row_count=1 splits as finely as possible (at every bucket edge, for low levels)
        spans = get_level_refresh_spans(dataset, level, [_span(0.123, 3.456)], chunk_max_row_count=1)
        return [span.end for span in spans[:-1]]

    def _assert_boundaries_are_bucket_edges(self, cur, bucket_width_sql: str, boundaries, description: str):
        cur.execute(f'SELECT b FROM unnest(%s::timestamptz[]) AS b WHERE time_bucket({bucket_width_sql}, b) != b',
                    (boundaries,))
        misaligned = [row[0] for row in cur.fetchall()]
        self.assertEqual([], misaligned, f'{description}: split points which are not bucket edges')

    def test_split_points_are_edges_of_the_caggs_own_buckets(self):
        # checked against each cagg's bucket definition as stored by TimescaleDB
        product = GraceFOAcc1ADataProduct()
        dataset = DatasetFactory.create(product, DatasetVersion('04'), 'C')
        delete_caggs(get_extant_continuous_aggregates(dataset))
        ingest_file_to_db(product, sorted(f for f in glob.glob('./tests/input_data/ingest/test_ingest/*/*')
                                          if os.path.isfile(f))[0])

        with get_db_cursor() as cur:
            for level in product.get_available_aggregation_levels():
                cur.execute("""
                    SELECT bf.bucket_width, bf.bucket_origin, bf.bucket_offset, bf.bucket_timezone
                    FROM _timescaledb_catalog.continuous_agg ca
                    JOIN _timescaledb_catalog.continuous_aggs_bucket_function bf
                      ON bf.mat_hypertable_id = ca.mat_hypertable_id
                    WHERE ca.user_view_schema = 'public' AND ca.user_view_name = %s
                """, (dataset.get_table_or_view_name(level),))
                bucket_width, origin, offset, tz = cur.fetchone()
                self.assertEqual((None, None, None), (origin, offset, tz),
                                 f'level {level}: cagg buckets no longer use the default origin')
                self.assertEqual(product.get_cagg_bucket_interval(level), _interval_to_timedelta(cur, bucket_width))

                boundaries = self._internal_boundaries(dataset, level)
                self.assertGreater(len(boundaries), 0)
                self._assert_boundaries_are_bucket_edges(cur, cur.mogrify('%s::interval', (bucket_width,)).decode(),
                                                         boundaries, f'ACC1A level {level}')

    def test_offred_split_points_are_edges_of_timescaledb_buckets(self):
        # OFFRED caggs are not created here: check against time_bucket() with the bucket width its caggs are created
        # with (see get_continuous_aggregate_create_statements)
        os.environ.setdefault('OFFRED_METADATA_FILEPATH', './tests/input_data/offred/fake_fields_metadata.json')
        product = GraceFOOffredDataProduct()
        dataset = DatasetFactory.create(product, DatasetVersion('00'), 'GF1')
        with get_db_cursor() as cur:
            for level in product.get_available_aggregation_levels():
                boundaries = self._internal_boundaries(dataset, level)
                if not boundaries:
                    continue
                seconds = product.get_nominal_data_interval(level).total_seconds()
                self._assert_boundaries_are_bucket_edges(cur, f"INTERVAL '{seconds} SECOND'", boundaries,
                                                         f'OFFRED level {level}')


def _refresh_whole_data_extent(dataset) -> None:
    """
    Refresh every cagg of dataset over the whole extent of its base table's data, padded by one bucket of each level, so
    that every bucket holding data is wholly inside the window.  Unlike a refresh with NULL bounds, which is equivalent
    for this purpose, this does not take time in proportion to the buckets between the data and now (minutes, for
    sub-second buckets).
    """
    ts_column = dataset.product.TIMESTAMP_COLUMN_NAME
    with get_db_cursor() as cur:
        cur.execute(f'SELECT min("{ts_column}"), max("{ts_column}") FROM {dataset.get_table_name()}')
        data_begin, data_end = cur.fetchone()
    with get_db_cursor(autocommit=True) as cur:
        for level in dataset.product.get_available_aggregation_levels():
            bucket = dataset.product.get_cagg_bucket_interval(level)
            cur.execute(f"CALL refresh_continuous_aggregate('{dataset.get_table_or_view_name(level)}', %s, %s);",
                        (data_begin - bucket, data_end + bucket))


def _interval_to_timedelta(cur, interval_text: str) -> timedelta:
    cur.execute('SELECT %s::interval', (interval_text,))
    return cur.fetchone()[0]
