import re
from typing import Union

# Version ids are interpolated into SQL table/view names, so they must be restricted to characters which are safe in an
# unquoted Postgres identifier.  Ingested versions are currently always two digits (e.g. "04").
_VALID_VERSION_PATTERN = re.compile(r'[A-Za-z0-9]+')


class DatasetVersion:
    _value: str

    def __init__(self, value: Union[int, str, None]):
        """TODO: Remove None support once legacy support is no longer needed"""
        if value is not None and not isinstance(value, (int, str)):
            raise ValueError(f'arg "value" must be of type int or str (got {type(value)})')

        if value is not None and not _VALID_VERSION_PATTERN.fullmatch(str(value)):
            raise ValueError(f'version id must be alphanumeric (got {str(value)!r})')

        self._value = str(value) if value is not None else None

    @property
    def is_null(self):
        return self._value is None

    @property
    def value(self):
        return self._value

    def __str__(self):
        return str(self._value)

    def __repr__(self):
        return f'DatasetVersion("{self.value}")'
