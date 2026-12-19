from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from enum import Enum
from typing import Optional

from typing_extensions import Callable


@dataclass(frozen=True)
class Mission:
    """Contains basic mission-wide configuration used by member datasets"""
    id: str
    label: str
    # Used internally (e.g. to reject pre-launch timestamps of products which opt in); not part of the API, so excluded
    # from asdict(), whose output is served by /missions and in product descriptions
    launch_date: Optional[datetime] = None

    _NON_API_FIELDS = ('launch_date',)

    def asdict(self):
        """Return the mission's API representation"""
        return {key: value for key, value in asdict(self).items() if key not in self._NON_API_FIELDS}


class Missions(Enum):
    GraceFO = Mission(id='GRACEFO', label='GRACE-FO', launch_date=datetime(2018, 5, 22, tzinfo=timezone.utc))

    def __init__(self, item):
        self.id = item.id
        self.label = item.label
        self.launch_date = item.launch_date
        self.asdict: Callable = item.asdict
