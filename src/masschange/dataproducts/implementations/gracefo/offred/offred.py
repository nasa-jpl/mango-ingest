from datetime import timedelta

from masschange.dataproducts.timeseriesdataproduct import TimeSeriesDataProduct
from masschange.ingest.executor.datafilereaders.base import DataFileReader
from masschange.ingest.executor.datafilereaders.gracefo.offred.offred import GraceFOOffredDataFileReader
from masschange.missions import Missions


class GraceFOOffredDataProduct(TimeSeriesDataProduct):

    @classmethod
    def get_reader(cls) -> DataFileReader:
        return GraceFOOffredDataFileReader()

    mission = Missions.GraceFO
    id_suffix = 'OFFRED'
    instrument_ids = {'GF1', 'GF2'}
    # TODO: frequency is different per type of data. Need to figure out optimal common frequency
    time_series_interval = timedelta(seconds=10)
    processing_level = '0' # TODO: confirm it. May be it is 'None'

    # testing hypothesis that aligned_bucket_span < time_series_interval is causing performance issues
    # aligned_bucket_span = timedelta(minutes=10)

    def get_chunk_time_interval(cls) -> timedelta:
        return timedelta(hours=3)

    @classmethod
    def get_sql_table_schema(cls) -> str:
        return f"""
            obt_type VARCHAR(4),
            source_file_name VARCHAR(100),

            pcf_name VARCHAR(15),
            unit VARCHAR(15),
            value_int bigint ,
            value_float float,
            value_str VARCHAR(100),

            timestamp timestamptz not null
        """

    @classmethod
    def get_index_sql(cls, table_name: str) -> str:
        return f"""
            CREATE INDEX {table_name}_pcf_name_timestamp_idx ON {table_name} (pcf_name, "{cls.TIMESTAMP_COLUMN_NAME}" DESC);
            CREATE INDEX {table_name}_source_file_name_idx   ON {table_name} (source_file_name);
            CREATE INDEX {table_name}_timestamp_idx          ON {table_name} ("{cls.TIMESTAMP_COLUMN_NAME}" DESC);
        """

    @classmethod
    def get_post_hypertable_sql(cls, table_name: str) -> str:
        return f"""
            ALTER TABLE public.{table_name} SET (
                timescaledb.enable_columnstore = true,
                timescaledb.segmentby    = 'pcf_name, source_file_name',
                timescaledb.orderby      = '"{cls.TIMESTAMP_COLUMN_NAME}" DESC',
                timescaledb.sparse_index = ''
            );
            DO $$
            DECLARE jid integer;
            BEGIN
                SELECT add_columnstore_policy('public.{table_name}', after => INTERVAL '7 days', if_not_exists => true) INTO jid;
                PERFORM alter_job(jid, scheduled => false);
            END $$;
        """

    @classmethod
    def get_cagg_create_statements(cls, dataset, aggregation_level: int) -> str:
        from masschange.db.data.caggs import get_offred_continuous_aggregate_create_statements
        return get_offred_continuous_aggregate_create_statements(dataset, aggregation_level)
