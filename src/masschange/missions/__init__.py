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
    launch_date: Optional[datetime] = None

    def asdict(self):
        return asdict(self)


class Missions(Enum):
    GraceFO = Mission(id='GRACEFO', label='GRACE-FO', launch_date=datetime(2018, 5, 22, tzinfo=timezone.utc))

    def __init__(self, item):
        self.id = item.id
        self.label = item.label
        self.launch_date = item.launch_date
        self.asdict: Callable = item.asdict
