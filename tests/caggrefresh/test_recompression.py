import os
import tempfile
from datetime import timedelta
from unittest import mock

from masschange.caggrefresher.main import CaggRefresher, dataset_refresh_lock, _is_dataset_table_of
from masschange.dataproducts.datasetfactory import DatasetFactory
from masschange.dataproducts.datasetversion import DatasetVersion
from masschange.db.conn import get_db_cursor
from masschange.db.data import compression
from masschange.db.data.caggs import delete_caggs, get_extant_continuous_aggregates
from masschange.ingest.executor.ingest import ingest_file_to_db
from tests.ingest.base import IngestTestCaseBase
from tests.ingest.test_ingest_delete_overlaps_by_source_fname import StabGraceFOOffredDataProduct


class RecompressionTestCaseBase(IngestTestCaseBase):
    """OFFRED data whose chunks can be compressed, then reloaded"""
    product = StabGraceFOOffredDataProduct()
    data_file1 = './tests/input_data/offred_unzipped/GF1_CX_777777_YYY_4_777777777_7777_77777777777_77777777777.out'
    data_file2 = './tests/input_data/offred_unzipped/GF1_CX_777777_ZZZ_4_777777777_7777_77777777777_77777777777.out'

    def setUp(self):
        super().setUp()
        os.environ['OFFRED_METADATA_FILEPATH'] = './tests/input_data/offred/fake_fields_metadata.json'
        self.dataset = DatasetFactory.create(self.product, DatasetVersion('00'), 'GF1')
        self.table_name = self.dataset.get_table_name()
        delete_caggs(get_extant_continuous_aggregates(self.dataset))
        with get_db_cursor() as cur:
            cur.execute('DELETE FROM _cagg_refresh_requests')

    def _chunk_statuses(self):
        with get_db_cursor() as cur:
            cur.execute("""
                SELECT c.status
                FROM timescaledb_information.chunks i
                JOIN _timescaledb_catalog.chunk c
                  ON c.relid = format('%%I.%%I', i.chunk_schema, i.chunk_name)::regclass
                WHERE i.hypertable_schema = 'public' AND i.hypertable_name = %s
            """, (self.table_name,))
            return [row[0] for row in cur.fetchall()]

    def _load_compressed_then_reload(self):
        """Load both files, compress every chunk, then reload both, leaving the chunks they touch partially compressed"""
        ingest_file_to_db(self.product, self.data_file1)
        ingest_file_to_db(self.product, self.data_file2)
        CaggRefresher(poll_sleep_delay=timedelta(0)).run(loop_forever=False)
        with get_db_cursor() as cur:
            cur.execute('SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks(%s) c',
                        (self.table_name,))
        statuses = self._chunk_statuses()
        self.assertTrue(statuses and all(s & 1 and not s & 8 for s in statuses), statuses)

        ingest_file_to_db(self.product, self.data_file1)
        ingest_file_to_db(self.product, self.data_file2)



class RecompressionTestCase(RecompressionTestCaseBase):
    """Chunks left partially compressed by reloads are recompressed by the cagg refresher, once per chunk"""

    def test_ingest_leaves_recompression_to_the_refresher(self):
        self._load_compressed_then_reload()
        self.assertTrue(any(s & 8 for s in self._chunk_statuses()))

    def test_refresher_recompresses_each_reloaded_chunk_once(self):
        self._load_compressed_then_reload()
        partial_count = sum(1 for s in self._chunk_statuses() if s & 8)

        with mock.patch.object(compression, 'recompress_chunk', wraps=compression.recompress_chunk) as recompress:
            CaggRefresher(poll_sleep_delay=timedelta(0)).run(loop_forever=False)

        # two reloaded files (two refresh requests) per chunk, but one recompression each
        self.assertEqual(partial_count, recompress.call_count)
        self.assertEqual(len({tuple(c.args) for c in recompress.call_args_list}), recompress.call_count)
        self.assertGreater(recompress.call_count, 0)
        statuses = self._chunk_statuses()
        self.assertTrue(all(s & 1 and not s & 8 for s in statuses), statuses)

    def test_recompression_failure_does_not_fail_the_refresh(self):
        self._load_compressed_then_reload()
        with mock.patch.object(compression, 'recompress_chunk', side_effect=RuntimeError('lock timeout')):
            CaggRefresher(poll_sleep_delay=timedelta(0)).run(loop_forever=False)
        with get_db_cursor() as cur:
            cur.execute('SELECT count(*) FROM _cagg_refresh_requests')
            self.assertEqual(0, cur.fetchone()[0])

    def test_chunk_selection_failure_does_not_raise(self):
        with mock.patch.object(compression, 'select_partially_compressed_chunks', side_effect=RuntimeError('catalog')):
            self.assertEqual(0, compression.recompress_reloaded_chunks(self.table_name, [mock.Mock()]))


class RecompressionSweepTestCase(RecompressionTestCaseBase):
    """Chunks missed by the refresh path are recompressed by the refresher's periodic sweep"""

    def _partial_count(self):
        return sum(1 for s in self._chunk_statuses() if s & 8)

    def _drop_requests(self):
        """Simulate the refresh path having missed the chunks (e.g. skipped on a lock timeout)"""
        with get_db_cursor() as cur:
            cur.execute('DELETE FROM _cagg_refresh_requests')

    def test_sweep_recompresses_chunks_missed_by_the_refresh_path(self):
        self._load_compressed_then_reload()
        self._drop_requests()
        partial_count = self._partial_count()
        self.assertGreater(partial_count, 0)

        self.assertEqual(partial_count, CaggRefresher(poll_sleep_delay=timedelta(0)).sweep_partially_compressed_chunks())
        self.assertEqual(0, self._partial_count())

    def test_sweep_leaves_chunks_with_pending_requests_to_the_refresh_path(self):
        self._load_compressed_then_reload()
        self.assertEqual(0, CaggRefresher(poll_sleep_delay=timedelta(0)).sweep_partially_compressed_chunks())
        self.assertGreater(self._partial_count(), 0)

    def _load_two_partial_chunks(self, instrument_id: str):
        """
        Switch to instrument_id's dataset, and leave it with two partially compressed chunks and no pending requests.
        The fixture files' rows all fall in one 3h chunk, so the second file is shifted by 6h.
        """
        self.dataset = DatasetFactory.create(self.product, DatasetVersion('00'), instrument_id)
        self.table_name = self.dataset.get_table_name()
        with tempfile.TemporaryDirectory() as temp_dir:
            loaded_files = []
            for source_file, obt_prefix in [(RecompressionTestCaseBase.data_file1, '133333333'),
                                            (RecompressionTestCaseBase.data_file2, '133335493')]:
                loaded_file = os.path.join(temp_dir, os.path.basename(source_file).replace('GF1', instrument_id))
                with open(source_file) as src, open(loaded_file, 'w') as dest:
                    dest.write(src.read().replace('133333333', obt_prefix))  # leading digits of OBT_Integer (seconds)
                loaded_files.append(loaded_file)
            self.data_file1, self.data_file2 = loaded_files
            self._load_compressed_then_reload()
        self._drop_requests()
        self.assertEqual(2, self._partial_count())

    def test_sweep_respects_chunk_budget(self):
        self._load_two_partial_chunks('GF1')

        disabled = CaggRefresher(poll_sleep_delay=timedelta(0), recompress_sweep_max_chunks=0)
        self.assertEqual(0, disabled.sweep_partially_compressed_chunks())
        self.assertEqual(2, self._partial_count())

        refresher = CaggRefresher(poll_sleep_delay=timedelta(0), recompress_sweep_max_chunks=1)
        self.assertEqual(1, refresher.sweep_partially_compressed_chunks())
        self.assertEqual(1, self._partial_count())  # left for the next sweep
        self.assertEqual(1, refresher.sweep_partially_compressed_chunks())
        self.assertEqual(0, self._partial_count())

    def test_sweep_chunk_budget_is_per_dataset(self):
        # one dataset's backlog must not use up another's budget
        table_names = []
        for instrument_id in ('GF1', 'GF2'):
            self._load_two_partial_chunks(instrument_id)
            table_names.append(self.table_name)

        refresher = CaggRefresher(poll_sleep_delay=timedelta(0), recompress_sweep_max_chunks=1)
        self.assertEqual(2, refresher.sweep_partially_compressed_chunks())
        for self.table_name in table_names:
            self.assertEqual(1, self._partial_count(), self.table_name)

    def test_sweep_respects_exclusions(self):
        self._load_compressed_then_reload()
        self._drop_requests()
        self.assertEqual(0, CaggRefresher(poll_sleep_delay=timedelta(0),
                                          excluded_product_ids=[self.product.get_full_id()])
                         .sweep_partially_compressed_chunks())
        self.assertGreater(self._partial_count(), 0)

    def test_sweep_skips_datasets_held_by_another_refresher(self):
        self._load_compressed_then_reload()
        self._drop_requests()
        with dataset_refresh_lock(self.table_name) as (acquired, _):
            self.assertTrue(acquired)
            self.assertEqual(0, CaggRefresher(poll_sleep_delay=timedelta(0)).sweep_partially_compressed_chunks())
        self.assertGreater(self._partial_count(), 0)

    def test_sweep_runs_at_most_once_per_interval_and_never_raises(self):
        refresher = CaggRefresher(poll_sleep_delay=timedelta(0), recompress_sweep_interval=timedelta(hours=1))
        with mock.patch.object(refresher, 'sweep_partially_compressed_chunks', side_effect=RuntimeError('boom')) as sweep:
            refresher.sweep_if_due()
            refresher.sweep_if_due()
        self.assertEqual(1, sweep.call_count)

        disabled = CaggRefresher(poll_sleep_delay=timedelta(0), recompress_sweep_interval=None)
        with mock.patch.object(disabled, 'sweep_partially_compressed_chunks') as sweep:
            disabled.sweep_if_due()
        sweep.assert_not_called()

    def test_is_dataset_table_of(self):
        self.assertTrue(_is_dataset_table_of(self.product, 'gracefo_offred_00_gf1'))
        self.assertTrue(_is_dataset_table_of(self.product, 'gracefo_offred_gf2'))
        self.assertFalse(_is_dataset_table_of(self.product, 'gracefo_offred_00_gf3'))
        self.assertFalse(_is_dataset_table_of(self.product, 'gracefo_offred_x_00_gf1'))
        self.assertFalse(_is_dataset_table_of(self.product, 'gracefo_offredx_00_gf1'))
