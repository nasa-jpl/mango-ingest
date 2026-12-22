import os
import unittest
from unittest.mock import patch

from masschange.db.conn import get_db_connection, _instantiate_conn_pool


class ServerSessionOptionsTestCase(unittest.TestCase):
    """Sessions of vanished clients must be ended by the server promptly, as they hold their locks until then"""

    expected_settings = {
        'TimeZone': 'UTC',
        'tcp_keepalives_idle': '60',
        'tcp_keepalives_interval': '10',
        'tcp_keepalives_count': '6',
    }

    def _assert_expected_settings(self, conn):
        with conn.cursor() as cur:
            for name, expected in self.expected_settings.items():
                # pg_settings reports the value in effect on the server's socket, which is 0 for a non-TCP connection
                cur.execute('SELECT setting FROM pg_settings WHERE name = %s', (name,))
                self.assertEqual(expected, cur.fetchone()[0], name)

    def test_connection_without_db(self):
        conn = get_db_connection(without_db=True)
        try:
            self._assert_expected_settings(conn)
        finally:
            conn.close()

    def test_pooled_connection(self):
        # A separate pool, so as not to bind the singleton to this database for later tests
        with patch.dict(os.environ, {'TSDB_DATABASE': 'postgres'}):
            pool = _instantiate_conn_pool()
        try:
            self._assert_expected_settings(pool.getconn())
        finally:
            pool.closeall()


if __name__ == '__main__':
    unittest.main()
