import logging
import unittest
import os
from datetime import datetime, timezone
from typing import Union

import pandas as pd

from masschange.dataproducts.implementations.gracefo.offred.offred import GraceFOOffredDataProduct
from masschange.ingest.executor.ingest import _reject_out_of_range_timestamps
from tests.ingest.datasets.base import DatasetReaderTestCaseBase
from masschange.ingest.executor.datafilereaders.gracefo.offred.offred import GraceFOOffredDataFileReader
from masschange.ingest.executor.datafilereaders.base_columns import AsciiDataFileReaderColumn


class StubGraceFOOffredDataFileReader(GraceFOOffredDataFileReader):

    @classmethod
    def _get_current_input_file_column_def(cls, data_fpath: str):
        return super()._get_current_input_file_column_def(data_fpath, check_time_col_names = False)

    @classmethod
    def validate_timestamp(cls, filepath: str, timestamps) -> bool:
        # OFFRED unit tests uses mock input data, so skip the check for timestamp outliers
        return True

class GraceFOOffredDatasetReaderTestCase(DatasetReaderTestCaseBase):
    class StubGraceFOOffredDataProduct(GraceFOOffredDataProduct):
        @classmethod
        def get_reader(cls):
            return StubGraceFOOffredDataFileReader()

    @classmethod
    def setUpClass(cls) -> None:
        # must be present for setUpClass() to perform ingest
        os.environ['OFFRED_METADATA_FILEPATH'] = './tests/input_data/offred/fake_fields_metadata.json'
        super().setUpClass()

    @classmethod
    def tearDownClass(cls):
        os.environ.pop('OFFRED_METADATA_FILEPATH', None)
        super().tearDownClass()

    test_data_path = './tests/input_data/offred/'
    data_is_zipped = True
    maxDiff = None
    dataset_cls = StubGraceFOOffredDataProduct
    expected_table_names = ['gracefo_offred_00_gf1', 'gracefo_offred_00_gf2']
    expected_field_types = [str, str, str, Union[str, None], Union[int, None], Union[float, None],
                            Union[str, None], datetime]
    expected_table_row_counts = [42, 42]
    expected_table_first_rows = [
        ('YYY',  'GF1_CX_777777_XXX_4_777777777_7777_77777777777_77777777777',
         'GGG.ff', None, None, None, 'TTTTT', datetime(2022, 4, 7, 2, 22, 12, 555000, tzinfo=timezone.utc)),
        ('SSS', 'GF2_CX_777777_XXX_D_777777777_7777_77777777777_77777777777',
         'DDD.en', 'un_d', None, None, 'ZZZZ',
         datetime(2022, 4, 7, 2, 22, 13, 777000, tzinfo=timezone.utc))
    ]

class OffredTimestampRejectionTestCase(unittest.TestCase):
    """Unit tests for OFFRED-specific out-of-range timestamp filtering (no DB required)."""

    product = GraceFOOffredDataProduct()
    ts_col = GraceFOOffredDataProduct.TIMESTAMP_COLUMN_NAME

    def _make_df(self, timestamps):
        return pd.DataFrame({self.ts_col: [pd.Timestamp(ts) for ts in timestamps]})

    def test_gps_epoch_row_is_rejected(self):
        gps_epoch = datetime(1980, 1, 6)
        valid = datetime(2022, 4, 7, 2, 22, 12)
        df = self._make_df([gps_epoch, valid])
        with self.assertLogs(level=logging.WARNING) as cm:
            result = _reject_out_of_range_timestamps(df, self.product, 'fake_file.csv')
        self.assertEqual(1, len(result))
        self.assertEqual(pd.Timestamp(valid), result.iloc[0][self.ts_col])
        self.assertTrue(any('Rejected' in msg for msg in cm.output))

    def test_pre_launch_row_is_rejected(self):
        pre_launch = datetime(2000, 1, 1, 12, 0, 0)
        valid = datetime(2022, 4, 7, 2, 22, 12)
        df = self._make_df([pre_launch, valid])
        result = _reject_out_of_range_timestamps(df, self.product, 'fake_file.csv')
        self.assertEqual(1, len(result))

    def test_all_valid_rows_pass_through(self):
        df = self._make_df([datetime(2022, 4, 7, 2, 22, 12), datetime(2023, 1, 1)])
        result = _reject_out_of_range_timestamps(df, self.product, 'fake_file.csv')
        self.assertEqual(2, len(result))

    def test_reject_all_raises_empty_product_exception(self):
        from masschange.ingest.executor.errors import EmptyProductException
        df = self._make_df([datetime(1980, 1, 6)])
        with self.assertRaises(EmptyProductException):
            _reject_out_of_range_timestamps(df, self.product, 'fake_file.csv')


if __name__ == '__main__':
    unittest.main()
