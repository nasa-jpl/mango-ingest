import os
from datetime import timedelta
from unittest import mock

from masschange.caggrefresher.main import CaggRefresher
from masschange.dataproducts.datasetfactory import DatasetFactory
from masschange.dataproducts.datasetversion import DatasetVersion
from masschange.db.conn import get_db_cursor
from masschange.db.data import compression
from masschange.db.data.caggs import delete_caggs, get_extant_continuous_aggregates
from masschange.ingest.executor.ingest import ingest_file_to_db
from tests.ingest.base import IngestTestCaseBase
from tests.ingest.test_ingest_delete_overlaps_by_source_fname import StabGraceFOOffredDataProduct


class RecompressionTestCase(IngestTestCaseBase):
    """Chunks left partially compressed by reloads are recompressed by the cagg refresher, once per chunk"""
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
