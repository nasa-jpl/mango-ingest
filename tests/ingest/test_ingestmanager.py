import threading
from datetime import datetime
from unittest import mock

import psycopg2

from masschange.db.conn import get_conn_pool, get_db_cursor
from masschange.db.constants.tablenames import INGEST_MANAGER_TABLE_NAME
from masschange.ingest.executor.main import IngestExecutor
from masschange.ingest.manager.filestatus import FileStatus
from masschange.ingest.manager.ingestmanager import IngestManager
from tests.ingest.base import IngestTestCaseBase


class FetchNextValidJobConcurrencyTestCase(IngestTestCaseBase):

    def setUp(self) -> None:
        super().setUp()
        IngestManager()
        with get_db_cursor(autocommit=True) as cur:
            cur.execute(f'TRUNCATE TABLE {INGEST_MANAGER_TABLE_NAME}')
            for i in range(2):
                cur.execute(
                    f"INSERT INTO {INGEST_MANAGER_TABLE_NAME} "
                    f"(src_filepath, staged_filepath, product_id_str, status, src_file_last_modified) "
                    f"VALUES (%(src)s, %(staged)s, 'GRACEFO_ACC1A', %(status)s, %(modified)s)",
                    {'src': f'/src/file_{i}', 'staged': f'/staging/{i}/file_{i}', 'status': str(FileStatus.STAGED),
                     'modified': datetime(2026, 1, 1)})

    def tearDown(self) -> None:
        with get_db_cursor(autocommit=True) as cur:
            cur.execute(f'TRUNCATE TABLE {INGEST_MANAGER_TABLE_NAME}')
        super().tearDown()

    def test_concurrent_worker_claims_another_job_instead_of_waiting_on_a_locked_one(self):
        pool = get_conn_pool()
        conn_a = pool.getconn()
        try:
            # Worker A claims a job, and its transaction stays open, holding the row lock
            cur_a = conn_a.cursor()
            cur_a.execute(IngestManager.fetch_next_valid_job_sql(exclude_offred=True))
            claimed_by_a = cur_a.fetchone()
            self.assertIsNotNone(claimed_by_a)

            # Worker B must claim the other job rather than wait on A's row lock
            result = {}
            worker_b = threading.Thread(target=lambda: result.update(job=IngestManager.fetch_next_valid_job()))
            worker_b.start()
            worker_b.join(timeout=5)
            blocked = worker_b.is_alive()

            # A finishes its job, moving the row to the completed partition: a blocked B fails as it wakes
            cur_a.execute(f"UPDATE {INGEST_MANAGER_TABLE_NAME} SET status = %(status)s WHERE id = %(id)s",
                          {'status': str(FileStatus.INGEST_SUCCESS), 'id': claimed_by_a[0]})
            conn_a.commit()
            worker_b.join(timeout=5)

            self.assertFalse(blocked, 'worker B waited on the job locked by worker A')
            self.assertIsNotNone(result.get('job'))
            self.assertNotEqual(claimed_by_a[0], result['job'].id)
        finally:
            conn_a.rollback()
            pool.putconn(conn_a)


class IngestExecutorDbErrorTestCase(IngestTestCaseBase):

    def _run_once_raising(self, error: Exception):
        executor = IngestExecutor()
        manager = mock.Mock()
        manager.fetch_next_valid_job.side_effect = [error, None]
        with mock.patch.object(IngestExecutor, '_create_ingest_manager', return_value=manager), \
                mock.patch('masschange.ingest.executor.main.time.sleep') as sleep:
            executor.run(loop_forever=False)
        self.assertEqual(2, manager.fetch_next_valid_job.call_count)
        return sleep

    def test_lost_claim_race_is_retried_without_backoff(self):
        sleep = self._run_once_raising(psycopg2.errors.SerializationFailure('moved to another partition'))
        sleep.assert_not_called()

    def test_database_unavailable_backs_off(self):
        sleep = self._run_once_raising(psycopg2.OperationalError('connection refused'))
        sleep.assert_called_once_with(IngestExecutor.db_error_sleep_delay.total_seconds())
