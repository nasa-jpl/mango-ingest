import unittest
from datetime import datetime, timezone

from masschange.missions import Missions


class MissionTestCase(unittest.TestCase):
    def test_asdict_excludes_internal_fields(self):
        # asdict() is the API representation (/missions, product descriptions): launch_date is internal only
        self.assertEqual({'id': 'GRACEFO', 'label': 'GRACE-FO'}, Missions.GraceFO.asdict())

    def test_launch_date_remains_available_internally(self):
        self.assertEqual(datetime(2018, 5, 22, tzinfo=timezone.utc), Missions.GraceFO.launch_date)
        self.assertEqual(datetime(2018, 5, 22, tzinfo=timezone.utc), Missions.GraceFO.value.launch_date)
