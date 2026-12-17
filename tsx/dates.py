"""Calendar dates and time-zone-specific civil days."""

from __future__ import annotations

from datetime import date as _Date
from datetime import datetime, time, timedelta
from functools import total_ordering
from typing import TYPE_CHECKING, Never, Self, overload, override
from zoneinfo import ZoneInfo

from . import _date_native as _native
from .tz import TZ, _resolve_tz

if TYPE_CHECKING:
    from .ts import BaseTS, dTS, iTS


class Date:
    """Construct a NaiveDate or a TZDate from calendar fields, display text or a compact key."""

    __slots__ = ()

    def __new__(cls, year: int | str, month: int | None = None, day: int | None = None, tz: TZ | str | ZoneInfo | None = None) -> Self:
        zone = None if tz is None else _resolve_tz(tz)
        return _native.new_date(cls, NaiveDate, TZDate, year, month, day, zone)

    @classmethod
    def parse(cls, text: str) -> Self:
        """Read a display date or compact key, retaining any time zone."""
        return cls(text)

    @classmethod
    def from_key(cls, text: str) -> Self:
        """Read YYYYMMDD followed by an optional short zone code."""
        return _native.new_date(cls, NaiveDate, TZDate, text, None, None, None, "compact")

    @classmethod
    def today(cls, tz: TZ | str | ZoneInfo) -> Self:
        """Return the civil day containing the current instant in tz."""
        zone = _resolve_tz(tz)
        now = datetime.now(zone.zone)
        return cls(now.year, now.month, now.day, zone)

    @property
    def date(self) -> NaiveDate:
        raise NotImplementedError

    @property
    def tz(self) -> TZ | None:
        return None

    def compact(self) -> str:
        """Format YYYYMMDD followed by the short zone code when present."""
        return _native.format_compact(self)

    def to_key(self) -> str:
        """Return the compact key accepted by from_key."""
        return self.compact()

    def next(self) -> Self:
        """Return the next existing calendar day."""
        return self + 1

    def previous(self) -> Self:
        """Return the preceding existing calendar day."""
        return self + -1

    def __add__(self, days: int, /) -> Self:
        raise NotImplementedError

    def __radd__(self, days: int, /) -> Self:
        return self + days


class NaiveDate(_Date, Date):
    """A Gregorian date with datetime.date equality and hashing."""

    __slots__ = ()

    def __new__(cls, year: int | str, month: int | None = None, day: int | None = None) -> Self:
        return _native.new_date(cls, NaiveDate, TZDate, year, month, day, None)

    @classmethod
    @override
    def today(cls, tz: TZ | str | ZoneInfo | None = None) -> Self:
        """Read today's date in tz, defaulting to the system zone."""
        now = datetime.now(None if tz is None else _resolve_tz(tz).zone)
        return cls(now.year, now.month, now.day)

    @property
    @override
    def date(self) -> Self:
        return self

    def in_tz(self, tz: TZ | str | ZoneInfo) -> TZDate:
        """Interpret these calendar fields in tz."""
        return TZDate(self.year, self.month, self.day, tz)

    @override
    def __add__(self, days: int | timedelta, /) -> Self:
        if isinstance(days, timedelta):
            return super().__add__(days)
        return _native.add_days(self, days)

    @override
    def __radd__(self, days: int | timedelta, /) -> Self:
        return self + days

    # Preserve date subtraction and extend its operand types to integer days.
    @overload  # type: ignore[override]
    def __sub__(self, other: datetime, /) -> Never: ...
    @overload
    def __sub__(self, other: _Date, /) -> timedelta: ...
    @overload
    def __sub__(self, other: int | timedelta, /) -> Self: ...

    @override
    def __sub__(self, other: int | timedelta | _Date, /) -> Self | timedelta:
        if isinstance(other, int) and not isinstance(other, bool):
            return _native.add_days(self, -other)
        if isinstance(other, _Date) and not isinstance(other, datetime):
            return _native.subtract_dates(self, None, other, None)
        if isinstance(other, timedelta):
            return super().__sub__(other)
        return NotImplemented

    @override
    def __reduce__(self) -> tuple[type[Self], tuple[int, int, int]]:
        return type(self), (self.year, self.month, self.day)


class _SkippedDay(ValueError):
    """The time zone advanced past the entire day."""

    __slots__ = ()


_native.bind_naive(NaiveDate)


@_native.create_storage
@total_ordering
class TZDate(Date):
    """A calendar day in one time zone.

    A historical clock change that moved back across midnight can split a date into
    separate intervals. The start and end are the first instants of this date and
    the next existing date. The duration is their difference. Membership checks
    the instant's actual local date, even when it falls outside those bounds.
    """

    __slots__ = ()
    _date: NaiveDate
    _tz: TZ

    if TYPE_CHECKING:

        @property
        def year(self) -> int: ...
        @property
        def month(self) -> int: ...
        @property
        def day(self) -> int: ...

    @staticmethod
    def clear_cache() -> None:
        """Clear skipped-day rules after changing tzdata or TZPATH and clearing ZoneInfo's cache.

        Reconfigure time zones between batches, while no threads are constructing dates.
        """
        _native.clear_skipped_days()

    @override
    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("TZDate is immutable")

    @override
    def __delattr__(self, name: str) -> None:
        raise AttributeError("TZDate is immutable")

    @classmethod
    def from_date(cls, day: _Date, tz: TZ | str | ZoneInfo) -> Self:
        """Interpret a datetime.date as a civil day in tz."""
        if not isinstance(day, _Date) or isinstance(day, datetime):
            raise TypeError("expected a date without a time")
        return cls(day.year, day.month, day.day, tz)

    @property
    @override
    def date(self) -> NaiveDate:
        return self._date

    @property
    @override
    def tz(self) -> TZ:
        return self._tz

    @property
    def zone(self) -> ZoneInfo:
        return self._tz.zone

    @staticmethod
    def _validate_day(day: NaiveDate, tz: TZ) -> None:
        zone = tz.zone
        # Only a gap at midnight can erase the entire day.
        midnight = datetime.combine(day, time.min, zone)
        if midnight.utcoffset() != midnight.replace(fold=1).utcoffset():
            TZDate._first_instant(day, zone)

    @staticmethod
    def _first_instant(day: NaiveDate, zone: ZoneInfo) -> int:
        # Fold 0 is the first occurrence when midnight repeats. Only a gap reverses the order.
        midnight = datetime.combine(day, time.min, zone)
        high = int(midnight.timestamp())
        low = int(midnight.replace(fold=1).timestamp())
        if low >= high:
            return high

        # The two folds bracket a missing midnight. Find the first second after the gap.
        while low + 1 < high:
            middle = (low + high) // 2
            if datetime.fromtimestamp(middle, zone).date() < day:
                low = middle
            else:
                high = middle
        if datetime.fromtimestamp(high, zone).date() != day:
            raise _SkippedDay(f"Local day {day} does not exist in {zone.key}")
        return high

    @property
    def start(self) -> iTS:
        """First instant belonging to this local date."""
        from .ts import iTS

        return iTS(self._first_instant(self._date, self.zone))

    @property
    def end(self) -> iTS:
        """First instant after this local date."""
        return self.next().start

    @property
    def duration(self) -> dTS:
        """Elapsed time including any change in UTC offset."""
        from .ts import dTS

        return dTS(seconds=int(self.end) - int(self.start))

    def __contains__(self, timestamp: BaseTS) -> bool:
        from .ts import BaseTS

        return isinstance(timestamp, BaseTS) and timestamp.as_date(self._tz) == self._date

    @override
    def __repr__(self) -> str:
        return f"TZDate('{self}')"

    @override
    def __reduce__(self) -> tuple[type[Self], tuple[int, int, int, TZ]]:
        return type(self), (self.year, self.month, self.day, self._tz)

    @override
    def __hash__(self) -> int:
        return _native.hash_date(self._date, self._tz)

    @override
    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TZDate):
            return NotImplemented
        return _native.equal_date(self._date, self._tz, other._date, other._tz)

    def __lt__(self, other: TZDate) -> bool:
        if not isinstance(other, TZDate):
            return NotImplemented
        return _native.compare_date(self._date, self._tz, other._date, other._tz) < 0

    @override
    def __add__(self, days: int, /) -> Self:
        return type(self).from_date(_native.add_days(self._date, days), self._tz)

    @overload
    def __sub__(self, other: int, /) -> Self: ...
    @overload
    def __sub__(self, other: TZDate, /) -> timedelta: ...

    def __sub__(self, other: int | TZDate, /) -> Self | timedelta:
        if isinstance(other, int) and not isinstance(other, bool):
            return self + -other
        if isinstance(other, TZDate):
            return _native.subtract_dates(self._date, self._tz, other._date, other._tz)
        return NotImplemented

    def _adjacent(self, step: int) -> Self:
        offset = step
        while True:
            try:
                return self + offset
            except _SkippedDay:
                offset += step

    @override
    def next(self) -> Self:
        return self._adjacent(1)

    @override
    def previous(self) -> Self:
        return self._adjacent(-1)
