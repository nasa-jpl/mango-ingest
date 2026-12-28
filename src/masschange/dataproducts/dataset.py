import logging
import psycopg2
from psycopg2 import extras
from typing import List, Iterable
from psycopg2.sql import SQL, Identifier
from collections.abc import Collection, Mapping, Set
from typing import Dict
from masschange.dataproducts.dataproduct import DataProduct
from masschange.dataproducts.datasetfactory import DatasetFactory
from masschange.dataproducts.implementations.gracefo.primary.gnv1a import GraceFOGnv1ADataProduct
from masschange.dataproducts.datasetversion import DatasetVersion
from masschange.ingest.overwritebehaviours import ReaderOverwriteBehavior
from masschange.utils.timespan import TimeSpan
from typing import Union
from datetime import datetime
from masschange.db.conn import get_db_cursor
from psycopg2.extensions import cursor as Cursor
from masschange.api.errors import TooMuchDataRequestedError
from masschange.utils.misc import get_human_readable_timedelta
from masschange.dataproducts.db.utils import list_table_columns as list_db_table_columns, \
    prepare_where_clause_conditions, prepare_where_clause_parameters
from masschange.dataproducts.dataproductfield import DataProductField, \
    TimeSeriesDataProductLocationLookupField
from masschange.api.utils.misc import KeyValueFilterSet

log = logging.getLogger()


class Dataset:
    product: DataProduct
    version: DatasetVersion
    instrument_id: str

    def __init__(self, product: DataProduct, version: DatasetVersion, instrument_id: str):
        self.product = product
        self.version = version
        self.instrument_id = instrument_id

    def get_table_name(self) -> str:
        """Return the name of the SQL table storing the data for this dataset for a given instruments"""
        table_base_name = (f'{self.product.get_table_name_prefix()}_{self.instrument_id}'.lower()
                           if self.version.is_null
                           else f'{self.product.get_table_name_prefix()}_{str(self.version)}_{self.instrument_id}'.lower())
        return table_base_name

    def get_sql_table_create_statement(self) -> str:
        # TODO: Perhaps generate this from column definitions rather than hardcoding per-class?  Need to think about it.
        """Get an SQL statement to create a table for this dataset/instruments"""
        if self.instrument_id not in self.product.instrument_ids:
            raise ValueError(
                f'instrument_id {self.instrument_id} not in {self.product.__name__}.instrument_ids - expected one of {self.product.instrument_ids}')

        sql = f"""
            create table public.{self.get_table_name()}
            (
                {self.product.get_sql_table_schema()}
            );
        """

        # TODO: validate this for non-OFFRED products - should be fine but need to confirm
        indexable_field_names = [f.name for f in self.product.get_available_fields() if f.is_channel_id_column]

        if self.product.get_reader().OVERWRITE_BEHAVIOR is ReaderOverwriteBehavior.OVERWRITE_ROWS_WITH_MATCHING_SRC_FNAME:
            indexable_field_names.append(self.product.get_reader().SOURCE_FILE_COLUMN_NAME)

        for column in indexable_field_names:
            sql += f"""
             create index {self.get_table_name()}_{column}_idx
                on {self.get_table_name()} ({column});
            """


        return sql

    def get_data_span(self, use_cache: bool = False) -> Union[TimeSpan, None]:
        """
        Return the TimeSpan corresponding to the span of extant data, or None if no data exists
        :param use_cache: Use stateful metadata cache rather than deriving the value from the data itself, which is
                           expensive if the number of partitions is large.
                           (~1-2min for 30 years, chunked at 24hr intervals, at time of testing)
        :return:
        """
        if use_cache:
            with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                metadata = self._get_basic_metadata(cur, ['data_begin', 'data_end'])
            begin = metadata['data_begin']
            end = metadata['data_end']
        else:
            begin = self._get_data_begin()
            end = self._get_data_end()

        if begin is not None and end is not None:
            return TimeSpan(begin=begin, end=end)
        else:
            return None

    def _get_data_begin(self) -> Union[datetime, None]:
        return self._get_data_span_stat('min')

    def _get_data_end(self) -> Union[datetime, None]:
        return self._get_data_span_stat('max')

    def _get_data_span_stat(self, agg: str) -> Union[datetime, None]:
        """Get either the min or max timestamp for a given dataset, version and instruments"""
        if agg not in {'min', 'max'}:
            raise ValueError(f'"{agg}" is not a supported timespan stat')

        with get_db_cursor() as cur:
            table_name = self.get_table_name()

            try:
                sql = f"""
                       SELECT {agg}({self.product.TIMESTAMP_COLUMN_NAME})
                       FROM {table_name}
                       """
                cur.execute(sql)
                result = cur.fetchone()[0]
            except Exception as err:
                logging.warning(f'query failed with {err}: {sql}')
                return None

        return result

    def get_metadata_properties(self) -> Union[Dict, None]:
        """
        Get available values from tables _meta_dataproducts_versions_instruments and _meta_dataproducts_channelidvalues for
        the corresponding row
        """
        supported_properties = {'data_begin', 'data_end', 'last_updated'}

        with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            try:
                metadata = self._get_basic_metadata(cur, supported_properties)
                metadata['channel_id_enums'] = {field.name: [str(v) for v in values] for field, values in self.product.fetch_channel_id_values().items()}
            except Exception as err:
                logging.warning(f'Failed to resolve metadata for dataset {self.get_table_name()}: {err}')
                return None

        return metadata
    
    def _get_basic_metadata(self, cur: Cursor, supported_properties: Collection[str]) -> Dict:
        sql = f"""
            SELECT {','.join(sorted(supported_properties))}
            FROM _meta_dataproducts_versions_instruments as mdpvi
            WHERE mdpvi._meta_dataproducts_versions_id in (
                SELECT id 
                FROM _meta_dataproducts_versions as mdpv
                WHERE mdpv.name=%(version_name)s
                AND mdpv._meta_dataproducts_id in (
                    SELECT id
                    FROM _meta_dataproducts as mdp
                    WHERE mdp.name=%(data_product_name)s
                )
            )
            AND mdpvi._meta_instruments_id in (
                SELECT id 
                FROM _meta_instruments as mi
                WHERE mi.name=%(instrument_name)s
            );
            """
        try:
            cur.execute(sql, {'data_product_name': self.product.get_full_id(), 'version_name': self.version.value,
                              'instrument_name': self.instrument_id})
        except Exception as err:
            raise err.__class__(f'query failed with {err}: {sql}')
        result = cur.fetchone()
        return result

    @staticmethod
    def _get_sql_select_columns_clause(column_names: Collection[str]):
        """
        Given a collection of column names, return a select clause to fetch those columns when querying SQL.
        Processes special cases (in this case, just location) where some transformation must be applied between SQL-land
        and Python-land.

        This type of behaviour may end up being necessary for fields other than location.  If this is necessary, this
        should be refactored, as this implementation is a stopgap approach.
        """
        column_names = list(set(column_names))  # deduplicate and store in indexable format
        clause = ''
        for idx, column_name in enumerate(column_names):
            if column_name == DataProduct.LOCATION_COLUMN_NAME:
                clause += f"st_x({DataProduct.LOCATION_COLUMN_NAME}) as longitude, st_y({DataProduct.LOCATION_COLUMN_NAME}) as latitude"
            else:
                clause += column_name

            if idx < len(column_names) - 1:
                clause += ", "

        return clause

    def select(self, from_dt: datetime, to_dt: datetime,
               fields: Collection[DataProductField] = None, aggregation_level: int = None,
               limit_data_span: bool = True, resolve_location: bool = False,
               filters: KeyValueFilterSet = None) -> List[Dict]:

        filters = filters or KeyValueFilterSet([])
        requested_aggregation_level = aggregation_level or 0

        # validate aggregation level if limit_data_span is True
        if limit_data_span:
            aggregation_level = self.product.validate_requested_aggregation_level(requested_aggregation_level, from_dt, to_dt)
        using_aggregations = aggregation_level > 0

        if fields is None:
            fields = {f for f in self.product.get_available_fields() \
                      if not f.is_constant \
                      and not f.is_lookup_field \
                      and (f.has_aggregations or not using_aggregations)}

            # TODO: remove temporary pre-migration bandaid once new server is available and data re-ingested - edunn 20251022
            # this exists to filter out fields which are not yet present in the db schema but which will be once the
            # data is reloaded on the new server
            # BEGIN TEMPORARY BANDAID
            available_fields_in_db = list_db_table_columns(self.get_table_name())
            fields = {f for f in fields if f.name in available_fields_in_db}
            # END TEMPORARY BANDAID

            if resolve_location:
                try:
                    location_lookup_field = next(
                        f for f in fields if isinstance(f, TimeSeriesDataProductLocationLookupField))
                    fields.add(location_lookup_field)
                except StopIteration:
                    pass

        non_lookup_fields = [f for f in fields if not f.is_lookup_field]

        self.product.validate_requested_fields(non_lookup_fields, using_aggregations=using_aggregations)

        if not using_aggregations:
            column_names = {field.name for field in non_lookup_fields}
        else:
            column_names = set()
            for field in non_lookup_fields:
                if field.has_aggregations:
                    aggregate_column_names = {agg.get_aggregated_name(field.name) for agg in field.aggregations}
                    column_names.update(aggregate_column_names)
                else:
                    column_names.add(field.name)

        downsampling_factor = self.product.get_downsampling_factor(aggregation_level)
        max_query_temporal_span = self.product.get_max_query_temporal_span(downsampling_factor)
        requested_temporal_span = to_dt - from_dt
        if limit_data_span and requested_temporal_span > max_query_temporal_span:
            raise TooMuchDataRequestedError(
                f'Requested temporal span {get_human_readable_timedelta(requested_temporal_span)} at 1:{downsampling_factor} aggregation exceeds maximum allowed by server ({get_human_readable_timedelta(max_query_temporal_span)})')

        with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            table_name = self.get_table_or_view_name(aggregation_level)
            select_columns_clause = self._get_sql_select_columns_clause(column_names)

            parameters = prepare_where_clause_parameters(from_dt, to_dt, filters)
            conditions = prepare_where_clause_conditions(self.product.TIMESTAMP_COLUMN_NAME, filters)
            where_clause = SQL(' AND ').join(conditions).as_string(cur.connection)
            quoted_table_name = Identifier(table_name).as_string(cur.connection)

            try:
                sql = f"""
                    SELECT {select_columns_clause}
                    FROM {quoted_table_name}
                    WHERE {where_clause}
                    ORDER BY {self.product.TIMESTAMP_COLUMN_NAME}
                    """
                cur.execute(sql, parameters)
                results = cur.fetchall()
            except psycopg2.errors.UndefinedTable as err:
                logging.warning(f'Query failed with {err}: {sql}')
                raise RuntimeError(
                    f'Table {table_name} is not present in db.  Files may not been ingested for this dataset.')
            except psycopg2.errors.UndefinedColumn as err:
                logging.error(f'Query failed due to mismatch between dataset definition and database schema: {err}')
                available_columns = list_db_table_columns(table_name)
                lookup_field_names = {f.name for f in fields if f.is_lookup_field}
                missing_columns = {column_name for column_name in column_names if
                                   column_name not in available_columns and column_name not in lookup_field_names}
                raise ValueError(
                    f'Some fields are currently unavailable: {missing_columns}. Please remove these fields from your request and try again.')
            except Exception as err:
                logging.warning(f'query failed with {err}: {sql}')
                raise Exception

        try:
            if resolve_location:
                self.attach_lat_lon(from_dt, to_dt, results)
        except psycopg2.Error as err:
            log.error(f'Failed to resolve location data for {self.get_table_name()} over span ({from_dt}, {to_dt}) '
                      f'due to {err}')

        return [self.product.structure_results(fields, using_aggregations, result) for result in results]

    def get_table_or_view_name(self, aggregation_depth: int) -> str:
        return self.get_table_name()

    @classmethod
    def is_time_series_dataset(cls) -> bool:
        return False

    def attach_lat_lon(self, from_dt: datetime, to_dt: datetime, data: Iterable[Dict]) -> None:
        """
        Assign approximate locations to a set of results from TimeSeriesDataset.select(), using ingested GNV data to map
        datum timestamps to a lat/lon.  The format is 'location': {'latitude': $value, 'longitude': $value}
        The maximal error will be equal to +/- the satellite's movement in one second (i.e. half the temporal resolution
        of the GNV dataset).
        TODO: N.B. this may only hold true for timespans where downsampling of the GNV is not required - need to confirm
        For downsampling data, the location assigned at a time of the start of the bucket.
        The buckets are aligned in an orderly fashion according to the bucket size, relative to some epoch, which
        is a single system-wide value. So the bucket will almost invariable start some period of time prior to the first
        datum. The time delta could be up to product.time_series_interval. For low-frequency datasets the time delta
        could lead to a noticeable error in bucket's geolocation.

        A value of None will be assigned to input data for which there is no GNV data available.
        """

        # If GraceFOGnv1ADataProduct does not have a version equal the current product's version,
        # try use version '00' (per recommendation from Chris). If '00' is not available, use the
        # latest available GNV1A version
        gnv_available_versions_values = GraceFOGnv1ADataProduct.describe()['available_versions']
        if self.version.value not in gnv_available_versions_values:
            if '00' in gnv_available_versions_values:
                gnv_version = DatasetVersion('00')
                logging.warning(
                    f'Version {self.version.value} of GNV1A is not available. Falling back to version "00" for geolocation')
            else:
                gnv_available_versions_values.sort()
                gnv_version = DatasetVersion(gnv_available_versions_values[-1])
                logging.warning(
                    f'Version {self.version.value} of GNV1A is not available. Using the latest version '
                    f'{gnv_version.value} for geolocation')
        else:
            gnv_version = self.version

        gnv_dataset: Dataset = DatasetFactory.create(GraceFOGnv1ADataProduct(), gnv_version, self.instrument_id)

        gnv_field_names = {gnv_dataset.product.TIMESTAMP_COLUMN_NAME, 'location'}
        gnv_fields = [f for f in gnv_dataset.product.get_available_fields() if f.name in gnv_field_names]

        # Need to ensure that the GNV data span fully encloses the input data span
        gnv_from_dt = from_dt - GraceFOGnv1ADataProduct.time_series_interval
        gnv_to_dt = to_dt + GraceFOGnv1ADataProduct.time_series_interval
        gnv_data = gnv_dataset.select(gnv_from_dt, gnv_to_dt, gnv_fields)

        try:
            data_iter = iter(data)
            geo_iter = iter(gnv_data)

            data_el = next(data_iter)
            gnv_pair_begin = None
            gnv_pair_end = next(geo_iter)

            # DEV WARNING: Here be dragons - the nested iteration is easy to mess up and unit tests don't exist yet.
            while True:  # iterate until a StopIteration
                gnv_pair_begin = gnv_pair_end
                gnv_pair_end = next(geo_iter)

                gnv_begin_ts = gnv_pair_begin[GraceFOGnv1ADataProduct.TIMESTAMP_COLUMN_NAME]
                gnv_end_ts = gnv_pair_end[GraceFOGnv1ADataProduct.TIMESTAMP_COLUMN_NAME]
                el_ts = data_el[self.product.TIMESTAMP_COLUMN_NAME]

                # If datum exists before start of the GNV pair, assign it a null value and move on
                # This should ONLY occur for the first GNV pair, and should loop through all data elements with
                # timestamps earlier than the available GNV data
                if (el_ts < gnv_begin_ts):
                    data_el[self.product.LOCATION_COLUMN_NAME] = None
                    data_el = next(data_iter)
                    continue

                # for each datum falling within the timespan bounded by the gnv pair, assign it the location of
                #  the closest bounding gnv record
                while (gnv_begin_ts <= el_ts <= gnv_end_ts):
                    if abs(el_ts - gnv_begin_ts) <= abs(el_ts - gnv_end_ts):
                        data_el[self.product.LOCATION_COLUMN_NAME] = gnv_pair_begin[
                            GraceFOGnv1ADataProduct.LOCATION_COLUMN_NAME]
                    else:
                        data_el[self.product.LOCATION_COLUMN_NAME] = gnv_pair_end[
                            GraceFOGnv1ADataProduct.LOCATION_COLUMN_NAME]

                    data_el = next(data_iter)
                    el_ts = data_el[self.product.TIMESTAMP_COLUMN_NAME]

        except StopIteration:
            pass

        # Assign null location to all data after end of available GNV data
        while (data_el := next(data_iter, None)) is not None:
            data_el[self.product.LOCATION_COLUMN_NAME] = None

    def _enumerate_channel_id_values(self) -> Mapping[DataProductField, Set[str]]:
        """
        Derive channel id values from the raw data - this is expensive and should be avoided in favor of
        DataProduct.fetch_channel_id_values(), which uses the stateful metadata cache
        """
        if not self.product.has_channel_id_fields():
            return {}

        channel_id_fields = [f for f in self.product.get_available_fields() if f.is_channel_id_column]
        channel_id_column_names = [f.name for f in channel_id_fields]
        # To avoid long queries, a view is used rather than the full-res dataset.  The level must be low enough that it
        # is safe to assume all possible values have been written to that materialized view. 5 is a good starting point.
        view_depth = min(([0, *self.product.get_available_aggregation_levels()])[-1], 5)

        with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            sql = f"""
                SELECT DISTINCT {','.join(sorted(channel_id_column_names))}
                FROM {self.get_table_or_view_name(view_depth)};
                """
            try:
                cur.execute(sql)
            except Exception as err:
                raise err.__class__(f'query failed with {err}: {sql}')

            metadata = {field: set() for field in channel_id_fields}
            for row in cur.fetchall():
                for field in channel_id_fields:
                    column = field.name
                    metadata[field].add(row[column])

        return {field: sorted(values) for field, values in metadata.items()}
