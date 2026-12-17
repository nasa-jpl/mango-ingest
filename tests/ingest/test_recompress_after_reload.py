import unittest
from datetime import datetime, timezone
from unittest import mock

from masschange.ingest.executor import ingest
from masschange.utils.timespan import TimeSpan

SPAN = TimeSpan(begin=datetime(2023, 6, 1, tzinfo=timezone.utc), end=datetime(2023, 6, 2, tzinfo=timezone.utc))


class RecompressAfterReloadTestCase(unittest.TestCase):
    """Post-reload recompression runs after the ingest has committed, so it must never fail the ingest"""

    def test_chunk_selection_failure_does_not_raise(self):
        with mock.patch.object(ingest, '_select_partially_compressed_chunks', side_effect=RuntimeError('catalog')):
            ingest._recompress_chunks_after_reload('some_table', SPAN)

    def test_chunk_maintenance_failure_does_not_raise(self):
        with mock.patch.object(ingest, '_select_partially_compressed_chunks', return_value=[('s', 'c')]), \
                mock.patch.object(ingest, 'get_db_cursor', side_effect=RuntimeError('lock timeout')):
            ingest._recompress_chunks_after_reload('some_table', SPAN)
