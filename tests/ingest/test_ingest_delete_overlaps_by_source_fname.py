import os
import shutil
import tempfile
import unittest
from tests.ingest.base import IngestTestCaseBase
from datetime import datetime, timezone, timedelta

from masschange.dataproducts.implementations.gracefo.offred.offred import GraceFOOffredDataProduct
from masschange.ingest.executor.datafilereaders.gracefo.offred.offred import GraceFOOffredDataFileReader
from masschange.db.conn import get_db_cursor
from masschange.ingest.executor.ingest import ingest_file_to_db
from masschange.dataproducts.datasetversion import DatasetVersion
from masschange.dataproducts.datasetfactory import DatasetFactory

class StubGraceFOOffredDataFileReader(GraceFOOffredDataFileReader):

    @classmethod
    def _get_current_input_file_column_def(cls, data_fpath: str):
        return super()._get_current_input_file_column_def(data_fpath, check_time_col_names=False)

    @classmethod
    def validate_timestamp(cls, filepath: str, timestamps) -> bool:
            #OFFRED unit tests uses mock input data, so skip the check for timestamp outliers
            return True

class StabGraceFOOffredDataProduct(GraceFOOffredDataProduct):
    @classmethod
    def get_reader(cls):
        return StubGraceFOOffredDataFileReader()

class DataOverwriteByFileNameIngestTestCase(IngestTestCaseBase):
    """Test behaviour related to deleting old data based on source file name when new overlapping data is ingested"""
    ingest_repetitions = 3
    product = StabGraceFOOffredDataProduct()
    version = DatasetVersion('04')
    data_file1 = './tests/input_data/offred_unzipped/GF1_CX_777777_YYY_4_777777777_7777_77777777777_77777777777.out'
    data_file2 = './tests/input_data/offred_unzipped/GF1_CX_777777_ZZZ_4_777777777_7777_77777777777_77777777777.out'
    expected_record_count = 132 # 6 lines, 11 variables, 2 files
    def setUp(self):
        super().setUp()
        self.dataset = DatasetFactory.create(self.product, DatasetVersion('00'), 'GF1' )
        os.environ['OFFRED_METADATA_FILEPATH'] = './tests/input_data/offred/fake_fields_metadata.json'

    def test_repeated_ingestion_does_not_accumulate_data(self):
        previous_record_count = None

        for _ in range(self.ingest_repetitions):
            ingest_file_to_db(self.product, self.data_file1)
            current_record_count = len(self.dataset.select(datetime(2000, 1, 1, tzinfo=timezone.utc),
                                                           datetime(2999, 1, 1, tzinfo=timezone.utc),
                                                           aggregation_level=0,
                                                           limit_data_span=False))
            if previous_record_count is None:
                previous_record_count = current_record_count

            self.assertEqual(previous_record_count, current_record_count)

            previous_record_count = current_record_count

    def test_ingestion_same_data_from_different_files_accumulates_data(self):

        # Test that ingestion of a file with a different file name, but the same content will increase the count 2 times

        # ingest from file1
        for _ in range(self.ingest_repetitions):
            ingest_file_to_db(self.product, self.data_file1)

        previous_record_count = len(self.dataset.select(datetime(2000, 1, 1, tzinfo=timezone.utc),
                                                       datetime(2999, 1, 1, tzinfo=timezone.utc),
                                                       aggregation_level=0,
                                                       limit_data_span=False))
        # ingest from file 2 (same data, but different file name)
        for _ in range(self.ingest_repetitions):
            ingest_file_to_db(self.product, self.data_file2)

        current_record_count = len(self.dataset.select(datetime(2000, 1, 1, tzinfo=timezone.utc),
                                                        datetime(2999, 1, 1, tzinfo=timezone.utc),
                                                        aggregation_level=0,
                                                        limit_data_span=False))

        self.assertEqual(previous_record_count * 2, current_record_count)
        self.assertEqual(self.expected_record_count, current_record_count)

    def test_files_differing_only_in_start_and_end_times_are_kept_apart(self):
        # Files whose names differ only in fields the source file id once omitted (the 4-digit field and the start/end
        # times) shared an id, so loading the second deleted the first's rows.  Same content, so the rows double.
        temp_dir = tempfile.mkdtemp()
        try:
            renamed_files = [os.path.join(temp_dir, name) for name in
                             ['GF1_CX_777777_YYY_4_777777777_7777_22152062134_22152083936.out',
                              'GF1_CX_777777_YYY_4_777777777_7777_22152083936_22152110000.out']]
            for renamed_file in renamed_files:
                shutil.copy(self.data_file1, renamed_file)

            ingest_file_to_db(self.product, renamed_files[0])
            single_file_record_count = len(self._select_all())
            ingest_file_to_db(self.product, renamed_files[1])
            ingest_file_to_db(self.product, renamed_files[0])  # a reload replaces only its own rows

            rows = self._select_all()
            self.assertEqual(single_file_record_count * 2, len(rows))
            with get_db_cursor() as cur:
                cur.execute(f'SELECT DISTINCT source_file_name FROM {self.dataset.get_table_name()}')
                stored_ids = {row[0] for row in cur.fetchall()}
            self.assertEqual({os.path.splitext(os.path.basename(f))[0] for f in renamed_files}, stored_ids)
        finally:
            shutil.rmtree(temp_dir)

    def _select_all(self):
        return self.dataset.select(datetime(2000, 1, 1, tzinfo=timezone.utc), datetime(2999, 1, 1, tzinfo=timezone.utc),
                                   aggregation_level=0, limit_data_span=False)


if __name__ == '__main__':
    unittest.main()
