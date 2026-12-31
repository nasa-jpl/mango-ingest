import os
from datetime import datetime
from pathlib import Path
from typing import Union, Optional

import psycopg2
from psycopg2 import extras

from masschange.dataproducts.dataproduct import DataProduct
from masschange.db.conn import get_db_cursor
from masschange.db.constants.tablenames import INGEST_MANAGER_TABLE_NAME, INGEST_MANAGER_ACTIVE_PARTITION_TABLE_NAME
from masschange.db.ingestmanagement.ensure import ensure_ingest_manager_tables_exist, \
    ensure_cagg_refresh_request_table_exists
from masschange.ingest.manager.fileingestrecord import FileIngestRecord
from masschange.ingest.manager.filestatus import FileStatus


class IngestManager:

    def __init__(self):
        ensure_ingest_manager_tables_exist()
        # executor workers enqueue cagg refresh requests with every ingest
        ensure_cagg_refresh_request_table_exists()

    def register(self, filepath: Path, product: DataProduct) -> FileIngestRecord:
        # TODO: integrate product attribute (currently not included in

        file_last_modified = datetime.fromtimestamp(
            os.stat(filepath).st_ctime)  # TODO: double-check that this behaves as expected

        sql = f"""
              INSERT INTO {INGEST_MANAGER_TABLE_NAME} (id, src_filepath, product_id_str, status, src_file_last_modified)
              VALUES (DEFAULT, %(filepath)s, %(product_full_id_str)s, %(status)s, %(last_modified)s)
              ON CONFLICT (src_filepath, product_id_str, src_file_last_modified, status) DO UPDATE SET status = excluded.status, crawled_at = excluded.crawled_at
              RETURNING *
              """

        with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor, autocommit=True) as cur:
            try:
                cur.execute(sql, {'filepath': str(filepath), 'product_full_id_str': product.get_full_id(),
                                  'status': str(FileStatus.CRAWLED), 'last_modified': file_last_modified})
                result = cur.fetchone()
                return FileIngestRecord.from_postgres_dict(result)

            except Exception as e:
                raise RuntimeError(f'Registration of {filepath} with ingest manager failed with {e.__class__}:{e}')

    @staticmethod
    def set_staged(record: FileIngestRecord, staged_path: Union[Path, str]) -> FileIngestRecord:
        # TODO: This does not use set_status() due to specific staged_path argument but the duplication is still not ideal...
        #  Consider reworking this sometime - edunn 20260311

        status = FileStatus.STAGED
        sql = f"""
                      UPDATE {INGEST_MANAGER_TABLE_NAME}
                      SET status = %(status)s, staged_filepath = %(staged_filepath)s, {status.db_column_name} = NOW()
                      WHERE id = %(id)s
                      RETURNING *
                      """

        with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor, autocommit=True) as cur:
            try:
                cur.execute(sql, {'id': record.id, 'status': str(status), 'staged_filepath': staged_path})
                result = cur.fetchone()
                return FileIngestRecord.from_postgres_dict(result)

            except Exception as e:
                raise RuntimeError(f'Updating record id "{record.id}" to status {status} failed with "{e}"')

    @staticmethod
    def set_terminated(record: FileIngestRecord, success: bool, err_msg: Optional[str] = None) -> FileIngestRecord:
        status = FileStatus.INGEST_SUCCESS if success else FileStatus.INGEST_TERMINATED
        IngestManager.set_status(record, status, err_msg=err_msg)

    @staticmethod
    def set_status(record: FileIngestRecord, status: FileStatus, err_msg: Optional[str] = None) -> FileIngestRecord:
        """
        Update the status of the row corresponding to the given file ingest record (by id).
        :param record:
        :param status:
        :param err_msg:
        :return: the up-to-date file ingest record
        """

        # TODO: rename ingestion_error_msg to error_msg or add new column for pre-ingest error, as this is now used for
        #  errors related to rejection of files for staging, too
        sql = f"""
              UPDATE {INGEST_MANAGER_TABLE_NAME}
              SET status = %(status)s, {status.db_column_name} = NOW(), ingestion_error_msg = %(err_msg)s
              WHERE id = %(id)s
              RETURNING *
              """

        with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor, autocommit=True) as cur:
            try:
                cur.execute(sql, {'id': record.id, 'status': str(status), 'err_msg': err_msg})
                # TODO: sanity check that exactly one result was changed
                result = cur.fetchone()
                return FileIngestRecord.from_postgres_dict(result)

            except Exception as e:
                raise RuntimeError(f'Updating record id "{record.id}" to status {status} failed with "{e}"')


    @staticmethod
    def fetch_next_valid_job(exclude_offred: bool = True) -> Union[FileIngestRecord, None]:
        with get_db_cursor(cursor_factory=psycopg2.extras.RealDictCursor, autocommit=True) as cur:
            cur.execute(IngestManager.fetch_next_valid_job_sql(exclude_offred))
            result = cur.fetchone()
            return None if result is None else FileIngestRecord.from_postgres_dict(result)

    @staticmethod
    def fetch_next_valid_job_sql(exclude_offred: bool = True) -> str:
        # SKIP LOCKED: without it, every idle worker selects the same first row and blocks on its lock.  When the holder
        # commits, the row moves to another partition (status is the partition key), failing every waiter.
        offred_exclusion_condition = "product_id_str!='GRACEFO_OFFRED'"
        return f"""
            WITH successfully_locked_valid_job_rows AS (
                SELECT *
                FROM {INGEST_MANAGER_ACTIVE_PARTITION_TABLE_NAME}
                WHERE status = 'STAGED'
                    AND src_filepath NOT IN (
        --             The set of all src_filepaths with a job currently ingesting
                        SELECT DISTINCT src_filepath
                        FROM {INGEST_MANAGER_ACTIVE_PARTITION_TABLE_NAME}
                        WHERE status = '{FileStatus.INGEST_STARTED}'
                    )
                    AND {offred_exclusion_condition if exclude_offred else 'TRUE'}
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
        
            UPDATE {INGEST_MANAGER_ACTIVE_PARTITION_TABLE_NAME}
            SET status = '{FileStatus.INGEST_STARTED}', ingest_started_at = NOW()
            FROM successfully_locked_valid_job_rows
            WHERE {INGEST_MANAGER_ACTIVE_PARTITION_TABLE_NAME}.id = successfully_locked_valid_job_rows.id
            RETURNING *
        """
