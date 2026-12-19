import json
import logging
import shutil
import tempfile
import unittest
from datetime import datetime
import os

import numpy as np
import pandas as pd
from masschange.ingest.executor.datafilereaders.base_offred import OffredFileReader
from masschange.ingest.executor.datafilereaders.gracefo.offred.offred import GraceFOOffredDataFileReader
from masschange.ingest.executor.datafilereaders.base_columns import AsciiDataFileReaderColumn

log = logging.getLogger()

class StubGraceFOOffredDataFileReader(GraceFOOffredDataFileReader):

    @classmethod
    def _get_current_input_file_column_def(cls, data_fpath: str):
        return super()._get_current_input_file_column_def(data_fpath, check_time_col_names = False)

class OffredFileReaderTestCase(unittest.TestCase):
    data_file = './tests/input_data/offred_unzipped/GF1_CX_777777_YYY_4_777777777_7777_77777777777_77777777777.out'
    @classmethod
    def setUpClass(cls)-> None:
        super().setUpClass()
        os.environ['OFFRED_METADATA_FILEPATH'] = './tests/input_data/offred/fake_fields_metadata.json'

    @classmethod
    def tearDownClass(cls):
        os.environ.pop('OFFRED_METADATA_FILEPATH', None)
        super().tearDownClass()

    def test_get_field_names(self):

        field_names = GraceFOOffredDataFileReader._get_field_names(self.data_file)
        self.assertEqual(field_names[1], 'XXX2')
        self.assertEqual(field_names[-6], 'EEE.en')

    def test_load_raw_data_from_file(self):
        data = StubGraceFOOffredDataFileReader._load_raw_data_from_file(self.data_file)
        self.assertEqual(data['value_str'][24], '')
        self.assertEqual(data['value_int'][24], None)
        self.assertEqual(data['unit'][24], '')
        self.assertEqual(data['pcf_name'][24], 'FFF.ev')
        self.assertEqual(data['value_int'][30],'7')
        self.assertEqual(data['unit'][30], 'un_e')
        self.assertEqual(data['pcf_name'][30],'EEE.en')

    def test_get_data_column_types(self):
        types = GraceFOOffredDataFileReader._get_data_column_types(self.data_file, 100)

        self.assertEqual(types[0], pd.Int64Dtype)
        self.assertEqual(types[1], np.float32)
        self.assertEqual(types[2], np.float32)
        self.assertEqual(types[3], np.float32)
        self.assertEqual(types[4], 'U23')
        self.assertEqual(types[5], pd.Int64Dtype)
        self.assertEqual(types[6], 'U23')
        self.assertEqual(types[7], 'U23')
        self.assertEqual(types[8], 'U23')
        self.assertEqual(types[9], np.float32)


class OffredSourceFileIdTestCase(unittest.TestCase):
    """The source file id identifies the individual file: a reload deletes every row with its id in the file's window"""

    def test_source_file_id_is_basename_without_extension(self):
        self.assertEqual('GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221',
                         GraceFOOffredDataFileReader.get_source_file_id(
                             '/some/dir/GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221.out'))

    def test_files_differing_only_in_dropped_fields_have_distinct_ids(self):
        # these once shared the id '40300NYA4220010052', which omitted the 4-digit field and the start/end times
        names = ['GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221.out',
                 'GF1_CX_40300_NYA_4_220010052_0002_21365214022_22001005221.out',
                 'GF1_CX_40300_NYA_4_220010052_0001_22001005221_22001022000.out']
        self.assertEqual(len(names), len({GraceFOOffredDataFileReader.get_source_file_id(n) for n in names}))


class OffredLongStringValuesTestCase(unittest.TestCase):
    """Derived string columns must hold their values in full, rather than being truncated to a fixed width"""

    source_file = './tests/input_data/offred_unzipped/GF1_CX_777777_YYY_4_777777777_7777_77777777777_77777777777.out'
    # agree in their first 11 characters, so were once merged into one pcf_name
    long_pcf_prefixes = ('LONGPCFNAME1', 'LONGPCFNAME2')
    long_units = {'LONGPCFNAME1': 'deg/s^2', 'LONGPCFNAME2': 'rad/s^2'}

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        with open(self.source_file) as f:
            lines = f.readlines()
        # rename the first two data columns (AAA.en, BBB.er) to long .en names
        lines[1] = lines[1].replace('AAA.en', f'{self.long_pcf_prefixes[0]}.en') \
                           .replace('BBB.er', f'{self.long_pcf_prefixes[1]}.en')
        self.data_file = os.path.join(self.temp_dir, 'GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221.out')
        with open(self.data_file, 'w') as f:
            f.writelines(lines)

        with open('./tests/input_data/offred/fake_fields_metadata.json') as f:
            metadata = json.load(f)
        metadata.update({name: {'DESCR': name, 'UNIT': unit} for name, unit in self.long_units.items()})
        metadata_file = os.path.join(self.temp_dir, 'metadata.json')
        with open(metadata_file, 'w') as f:
            json.dump(metadata, f)
        self.previous_metadata_filepath = os.environ.get('OFFRED_METADATA_FILEPATH')
        os.environ['OFFRED_METADATA_FILEPATH'] = metadata_file

    def tearDown(self):
        if self.previous_metadata_filepath is None:
            os.environ.pop('OFFRED_METADATA_FILEPATH', None)
        else:
            os.environ['OFFRED_METADATA_FILEPATH'] = self.previous_metadata_filepath
        shutil.rmtree(self.temp_dir)

    def test_long_values_are_not_truncated(self):
        data = StubGraceFOOffredDataFileReader._load_raw_data_from_file(self.data_file)

        self.assertEqual({'GF1_CX_40300_NYA_4_220010052_0001_21365214022_22001005221'}, set(data['source_file_name']))
        pcf_names = set(data['pcf_name'])
        for prefix in self.long_pcf_prefixes:
            self.assertIn(f'{prefix}.en', pcf_names)
        units_by_pcf_name = {pcf_name: unit for pcf_name, unit in zip(data['pcf_name'], data['unit'])}
        for prefix, unit in self.long_units.items():
            self.assertEqual(unit, units_by_pcf_name[f'{prefix}.en'])
