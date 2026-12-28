"""
Regression tests for SQL injection via the version_id path parameter and "filter" query parameter keys.

These do not require a database: every malicious input must be rejected before any query is built.
"""
import os

import pytest
from fastapi.testclient import TestClient
from psycopg2.sql import SQL, Placeholder

os.environ.setdefault('API_PROXY_HOST', 'localhost')

from masschange.api.app import app
from masschange.api.utils.misc import KeyValueFilterSet, KeyValueQueryParameter
from masschange.dataproducts.datasetversion import DatasetVersion
from masschange.dataproducts.db.utils import prepare_where_clause_conditions, prepare_where_clause_parameters

client = TestClient(app)

DATASET_ROOT = '/missions/GRACEFO/products/TNK1A/versions/{version}/instruments/C'
STATISTIC_PATH = '/fields/reg_pres/statistics/avg'

MALICIOUS_VERSIONS = [
    "04_c; DROP TABLE _jsonstore; --",
    "04 OR 1",
    "04\"",
    "04'",
    "04%s",
]


@pytest.mark.parametrize('version', ['00', '04', 4, 'v2'])
def test_dataset_version_accepts_alphanumeric(version):
    assert DatasetVersion(version).value == str(version)


def test_dataset_version_accepts_null():
    assert DatasetVersion(None).is_null


@pytest.mark.parametrize('version', MALICIOUS_VERSIONS + ['', '-1', '04_c'])
def test_dataset_version_rejects_non_alphanumeric(version):
    with pytest.raises(ValueError):
        DatasetVersion(version)


@pytest.mark.parametrize('version', MALICIOUS_VERSIONS)
@pytest.mark.parametrize('suffix', ['/data?filter=tank_id=1', STATISTIC_PATH + '?filter=tank_id=1'])
def test_api_rejects_malicious_version_id(version, suffix):
    response = client.get(DATASET_ROOT.format(version=version) + suffix)
    assert response.status_code == 400
    assert 'version id' in response.json()['detail']


MALICIOUS_FILTER_KEYS = [
    'tank_id)s OR pg_sleep(5) IS NULL --',
    '%(filter_tank_id)s',
    'not_a_field',
]


@pytest.mark.parametrize('key', MALICIOUS_FILTER_KEYS)
@pytest.mark.parametrize('suffix', ['/data', STATISTIC_PATH])
def test_api_rejects_unrecognised_filter_key(key, suffix):
    response = client.get(DATASET_ROOT.format(version='04') + suffix,
                          params=[('filter', 'tank_id=1'), ('filter', f'{key}=1')])
    assert response.status_code == 400
    assert 'Unrecognised "filter" field' in response.json()['detail']


def test_where_clause_never_puts_filter_key_in_raw_sql():
    key = 'tank_id)s OR TRUE --'
    filters = KeyValueFilterSet([KeyValueQueryParameter(f'{key}=1'), KeyValueQueryParameter('b=2')])

    conditions = prepare_where_clause_conditions('timestamp', filters)
    parameters = prepare_where_clause_parameters(None, None, filters)

    raw_sql_parts = [part.string for condition in conditions for part in condition.seq if isinstance(part, SQL)]
    assert not any('tank_id' in part or 'TRUE' in part for part in raw_sql_parts)

    placeholder_names = {part.name for condition in conditions for part in condition.seq if isinstance(part, Placeholder)}
    assert placeholder_names == {'filter_0', 'filter_1'}
    # keys are sorted, so the malicious key (beginning "t") is the second filter
    assert parameters['filter_0'] == ('2',)
    assert parameters['filter_1'] == ('1',)


def test_where_clause_rejects_percent_in_filter_key():
    filters = KeyValueFilterSet([KeyValueQueryParameter('a%(from_dt)s=1')])
    with pytest.raises(ValueError):
        prepare_where_clause_conditions('timestamp', filters)
