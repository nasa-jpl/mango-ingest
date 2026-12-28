import os
from datetime import datetime
from typing import List, Dict, Set, Union

import psycopg2
from psycopg2.sql import Composed, SQL, Identifier, Placeholder

from masschange.api.utils.misc import KeyValueFilterSet
from masschange.db.conn import get_db_cursor


def list_table_columns(table_name: str) -> Set[str]:
    with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        try:
            sql = SQL("""
                       SELECT *
                       FROM {}
                       LIMIT 1
                       """).format(Identifier(table_name))
            cur.execute(sql)
            results = cur.fetchone()
            return set(results.keys())
        except psycopg2.errors.UndefinedTable:
            raise ValueError(f'Table "{table_name}" does not exist in db')


def prepare_where_clause_conditions(timestamp_column_name: str, filters: KeyValueFilterSet) -> List[
    Composed]:
    """
    Given a start/end datetime and a set of filter conditions, prepare conditions for use in SQL WHERE
    Multiple values provided for the same key will be combined with OR (e.g. "key in (value1, value2, value3)")
    """
    # Placeholder names are derived from the filter's position, never from its (user-supplied) key, which is only ever
    # passed to SQL as a quoted Identifier.  Must stay in step with prepare_where_clause_parameters()
    for filter_key in filters.as_dict():
        # psycopg2 would treat a '%' inside the quoted identifier as the start of a parameter placeholder
        if '%' in filter_key:
            raise ValueError(f'Filter key must not contain "%" (got {filter_key!r})')

    conditions = [
                     SQL('{} >= %(from_dt)s').format(Identifier(timestamp_column_name)),
                     SQL('{} <= %(to_dt)s').format(Identifier(timestamp_column_name))
                 ] + [SQL('{} in {}').format(Identifier(filter_key), Placeholder(_get_filter_placeholder_name(idx)))
                      for idx, filter_key in enumerate(sorted(filters.as_dict()))]

    return conditions


def prepare_where_clause_parameters(from_dt: datetime, to_dt: datetime, filters: KeyValueFilterSet) -> Dict:
    """Given a start/end datetime and a set of filter conditions, prepare parameters for use in SQL parametrized query"""
    parameters: dict[str, Union[datetime, str, tuple]] = {'from_dt': from_dt, 'to_dt': to_dt}
    filters_by_key = filters.as_dict()
    filter_parameters = {_get_filter_placeholder_name(idx): tuple(filters_by_key[k])
                         for idx, k in enumerate(sorted(filters_by_key))}
    parameters.update(filter_parameters)

    return parameters


def _get_filter_placeholder_name(filter_idx: int) -> str:
    return f'filter_{filter_idx}'
