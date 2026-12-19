import logging

from masschange.db.conn import get_db_cursor
from masschange.db.constants.tablenames import INGEST_MANAGER_TABLE_NAME, INGEST_MANAGER_ACTIVE_PARTITION_TABLE_NAME, \
    INGEST_MANAGER_COMPLETED_PARTITION_TABLE_NAME, CAGG_REFRESH_REQUESTS_TABLE_NAME

log = logging.getLogger()


def ensure_ingest_manager_tables_exist() -> None:
    """
    Ensure existence of ingest-manager tables used to track files which have been or have yet to be ingested.
    """

    with get_db_cursor() as cur:
        id_seq_name = f'{INGEST_MANAGER_TABLE_NAME}_id_seq'
        sql = f"""
            -- sequence is necessary due to inability to apply SERIAL to a partitioned table
            CREATE SEQUENCE IF NOT EXISTS {id_seq_name};
        
            CREATE TABLE IF NOT EXISTS {INGEST_MANAGER_TABLE_NAME}
            (
            id INTEGER NOT NULL DEFAULT nextval('{id_seq_name}'),
            src_filepath  VARCHAR NOT NULL,
            staged_filepath  VARCHAR DEFAULT NULL,
            status  VARCHAR NOT NULL,
            product_id_str  VARCHAR NOT NULL, -- TODO: fkey this off _meta_dataproducts
            src_file_last_modified TIMESTAMP NOT NULL,
            crawled_at TIMESTAMP DEFAULT NOW(),
            rejected_at TIMESTAMP DEFAULT NULL,
            staged_at TIMESTAMP DEFAULT NULL,
            ingest_started_at TIMESTAMP DEFAULT NULL,
            ingest_terminated_at TIMESTAMP DEFAULT NULL,
            ingestion_error_msg TEXT DEFAULT NULL,
            
--             TODO: product_id_str is currently used as a proxy for the disambiguation string, though that assumes a 1:1 
--              relationship between reader and product.  If this results in a problem, an explicit column for the 
--              reader disambiguation string must be created and used instead
            UNIQUE (src_filepath, product_id_str, src_file_last_modified, status)
            ) PARTITION BY LIST (status);
            
            ALTER SEQUENCE {INGEST_MANAGER_TABLE_NAME}_id_seq
            OWNED BY {INGEST_MANAGER_TABLE_NAME}.id;
            
            -- partitions prevent active-job query performance from degrading as completed jobs pile up
            CREATE TABLE IF NOT EXISTS {INGEST_MANAGER_ACTIVE_PARTITION_TABLE_NAME}
            PARTITION OF {INGEST_MANAGER_TABLE_NAME}
            FOR VALUES IN ('CRAWLED', 'STAGED', 'INGEST_STARTED', 'INGEST_TERMINATED', 'REJECTED');
        
            CREATE TABLE IF NOT EXISTS {INGEST_MANAGER_COMPLETED_PARTITION_TABLE_NAME}
            PARTITION OF {INGEST_MANAGER_TABLE_NAME}
            FOR VALUES IN ('INGEST_SUCCESS');
            
            -- sparse partial indices for common query patterns
            CREATE INDEX IF NOT EXISTS idx_ready_jobs
            ON {INGEST_MANAGER_TABLE_NAME} (id, product_id_str)
            WHERE status = 'STAGED';
            
            CREATE INDEX IF NOT EXISTS idx_inprogress_jobs
            ON {INGEST_MANAGER_TABLE_NAME} (id, product_id_str)
            WHERE status = 'INGEST_STARTED';
            
            CREATE INDEX IF NOT EXISTS idx_terminated_jobs
            ON {INGEST_MANAGER_TABLE_NAME} (id, product_id_str)
            WHERE status = 'INGEST_TERMINATED';
        """
        cur.execute(sql)
        log.info(f'Ensured presence of ingest manager tables!')


def ensure_cagg_refresh_request_table_exists() -> None:
    """
    Ensure existence of the queue table through which ingest workers (and ensure) request continuous-aggregate
    refreshes, to be performed by the cagg refresher service.  Each row describes a changed window of a dataset's base
    (level-0) table; the refresher derives the window for each aggregation level itself.
    """

    with get_db_cursor() as cur:
        sql = f"""
            CREATE TABLE IF NOT EXISTS {CAGG_REFRESH_REQUESTS_TABLE_NAME}
            (
            id              BIGSERIAL PRIMARY KEY,
            product_id_str  VARCHAR NOT NULL,
            version         VARCHAR,  -- NULL denotes the legacy null version
            instrument_id   VARCHAR NOT NULL,
            span_begin      TIMESTAMPTZ NOT NULL,
            span_end        TIMESTAMPTZ NOT NULL,
            requested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            attempts        INTEGER NOT NULL DEFAULT 0,
            last_attempt_at TIMESTAMPTZ DEFAULT NULL,
            last_error      TEXT DEFAULT NULL,
            CHECK (span_begin <= span_end)
            );

            CREATE INDEX IF NOT EXISTS idx_cagg_refresh_requests_dataset
            ON {CAGG_REFRESH_REQUESTS_TABLE_NAME} (product_id_str, version, instrument_id, id);
        """
        cur.execute(sql)
        log.info(f'Ensured presence of cagg refresh request table!')
