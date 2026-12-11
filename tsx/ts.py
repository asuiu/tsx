#!/usr/bin/env python
# coding:utf-8
# mypy: ignore-errors
# Author: ASU --<andrei.suiu@gmail.com>
# Purpose:
# Created: 8/4/2021

__author__ = "ASU"

import math
import re
import warnings
from abc import ABC, ABCMeta, abstractmethod
from copyreg import __newobj__, __newobj_ex__
from datetime import date, datetime, time, timedelta, timezone
from datetime import tzinfo as dt_tzinfo
from functools import total_ordering
from inspect import Parameter, Signature
from numbers import Integral, Number, Real
from operator import index
from time import time_ns
from typing import Any, Literal, Optional, Self, SupportsIndex, Tuple, Type, Union, override

try:
    from pydantic_core.core_schema import general_plain_validator_function as pydantic_general_plain_validator_function
except ImportError:

    def __func_raising(*args, **kwargs):
        raise ImportError("pydantic V2 is not installed")

    pydantic_general_plain_validator_function = __func_raising

import numpy as np
import pytz
from dateutil import parser as date_util_parser
from dateutil.relativedelta import relativedelta

try:
    from ._timestamp_native import _parse_timestamp as _parse_iso_tsns_native
    from ._timestamp_native import _reconstruct_timestamp as _reconstruct_timestamp_native
    from ._timestamp_native import _TimestampConstructor
except ModuleNotFoundError as e:
    if e.name != f"{__package__}._timestamp_native":
        raise
    _parse_iso_tsns_native = None
    _reconstruct_timestamp_native = None

    class _TimestampConstructor(int):
        __slots__ = ()

        def __new__(cls, ts: Union[int, float, str], utc: bool = True):
            # The public subclass supplies the constructor resolver.
            # pylint: disable-next=no-member
            value, passthrough = cls._resolve_constructor_value(ts, utc)
            return value if passthrough else int.__new__(cls, value)


DEFAULT_ISO_PARSER = datetime.fromisoformat

FIRST_MONDAY_TS = 345600
DAY_SEC = 24 * 3600
DAY_MSEC = DAY_SEC * 1000
DAY_NSEC = DAY_SEC * 1_000_000_000
WEEK_SEC = 7 * DAY_SEC
SECONDS_PER_DAY = 86400
AVG_DAYS_PER_YEAR = 365.25  # Average considering leap years
EPOCH_DT = datetime(1970, 1, 1)
EPOCH_DT_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)
SUBSEC_TS_RE = re.compile(r"^(.+\d)\.(\d{1,9})([^0-9].*)?$")
_DTS_MISSING = object()


class dTS:
    """
    Represents a delta timestamp.
    It can be used to represent a delta in time, like 1h, 1d, 1w, 1M, 1Y, etc.
    It can be used to add or subtract a delta from a timestamp.
    It can be used to represent a delta in months, like 1M, 2M, 3M, etc.
    It can be used to represent a delta in years, like 1Y, 2Y, 3Y, etc.
    """

    PATTERN_RE = re.compile(r"^(-?\d+)(ms|us|ns|s|m|h|d|w|M|Y)$")
    NS_BY_UNIT = {
        "w": 7 * 24 * 60 * 60 * 1_000_000_000,
        "d": 24 * 60 * 60 * 1_000_000_000,
        "h": 60 * 60 * 1_000_000_000,
        "m": 60 * 1_000_000_000,
        "s": 1_000_000_000,
        "ms": 1_000_000,
        "us": 1_000,
        "ns": 1,
    }

    __slots__ = ("_delta_ns", "_months")

    def __new__(
        cls,
        delta: Union[str, Number, timedelta] = _DTS_MISSING,
        unit: Optional[Literal["Y", "M", "w", "d", "h", "m", "s", "ms", "us", "ns"]] = None,
        *,
        days: Union[int, float] = 0,
        seconds: Union[int, float] = 0,
        microseconds: Union[int, float] = 0,
        milliseconds: Union[int, float] = 0,
        minutes: Union[int, float] = 0,
        hours: Union[int, float] = 0,
        weeks: Union[int, float] = 0,
        months: int = 0,
        years: int = 0,
    ) -> Self:
        components = (days, seconds, microseconds, milliseconds, minutes, hours, weeks, months, years)
        if delta is not _DTS_MISSING and any(component != 0 for component in components):
            raise TypeError("delta/unit cannot be combined with duration component arguments")

        if delta is _DTS_MISSING:
            if unit is not None:
                raise TypeError("unit requires a delta value")
            if isinstance(months, bool) or not isinstance(months, Integral) or isinstance(years, bool) or not isinstance(years, Integral):
                raise TypeError("months and years must be integers")
            fixed_delta = timedelta(days=days, seconds=seconds, microseconds=microseconds, milliseconds=milliseconds, minutes=minutes, hours=hours, weeks=weeks)
            delta_ns = cls._timedelta_to_nsec(fixed_delta)
            calendar_months = int(months) + int(years) * 12
        elif isinstance(delta, str):
            match = cls.PATTERN_RE.match(delta)
            if not match:
                raise ValueError(f"Invalid delta string: {delta}")
            value, parsed_unit = match.groups()
            delta_ns, calendar_months = cls._get_deltas(int(value), parsed_unit)
        elif isinstance(delta, timedelta):
            if unit is not None:
                raise TypeError("unit cannot be used with timedelta")
            delta_ns = cls._timedelta_to_nsec(delta)
            calendar_months = 0
        elif isinstance(delta, Number):
            parsed_unit = unit or "s"
            delta_ns, calendar_months = cls._get_deltas(round(delta), parsed_unit)
        else:
            raise TypeError(f"delta must be a string, number, or timedelta, got {type(delta)}")

        return cls._from_raw(delta_ns, calendar_months)

    @classmethod
    def _from_raw(cls, delta_ns: int, months: int) -> Self:
        self = super().__new__(cls)
        object.__setattr__(self, "_delta_ns", delta_ns)
        object.__setattr__(self, "_months", months)
        return self

    @staticmethod
    def _timedelta_to_nsec(delta: timedelta) -> int:
        seconds = delta.days * SECONDS_PER_DAY + delta.seconds
        return seconds * 1_000_000_000 + delta.microseconds * 1_000

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{type(self).__name__} instances are immutable")

    def __delattr__(self, name: str) -> None:
        raise AttributeError(f"{type(self).__name__} instances are immutable")

    @classmethod
    def _get_deltas(cls, delta: int, unit: str) -> Tuple[int, int]:
        """
        Returns the delta in nanoseconds & months
        :param delta: the delta in the specified unit
        :param unit: (default: sec) the unit of the delta, if it's not specified, it will be parsed from the delta string

        :return: (delta_ns, months)
        """
        if unit == "M":
            return 0, delta
        if unit == "Y":
            return 0, delta * 12
        delta_ns = round(delta * cls.NS_BY_UNIT[unit])
        return delta_ns, 0

    @staticmethod
    def _add_raw(ts_ns: int, delta_ns: int, months: int) -> int:
        if type(ts_ns) is not int:
            ts_ns = int(ts_ns)
        if months != 0:
            day_ns = ts_ns % DAY_NSEC
            date_ts = (ts_ns - day_ns) // 1_000_000_000
            dt = datetime.fromtimestamp(date_ts, tz=timezone.utc)
            months_delta = relativedelta(months=months)
            new_dt: datetime = dt + months_delta
            new_ts_ns = round(new_dt.timestamp()) * 1_000_000_000 + day_ns + delta_ns
            return new_ts_ns
        return ts_ns + delta_ns

    def _add(self, ts_ns: int) -> int:
        """
        Adds the delta to the timestamp in nanoseconds
        :param ts_ns: the timestamp in nanoseconds
        """
        return self._add_raw(ts_ns, self._delta_ns, self._months)

    def _sub(self, ts_ns: int) -> int:
        """
        Subtracts the delta from the timestamp in nanoseconds
        :param ts_ns: the timestamp in nanoseconds
        """
        return self._add_raw(ts_ns, -self._delta_ns, -self._months)

    def __str__(self) -> str:
        parts = []
        if self._months != 0:
            if self._months % 12 == 0:
                parts.append(f"{self._months // 12}Y")
            else:
                parts.append(f"{self._months}M")
        if self._delta_ns != 0 or not parts:
            for unit, ns in self.NS_BY_UNIT.items():
                if self._delta_ns % ns == 0:
                    parts.append(f"{self._delta_ns // ns}{unit}")
                    break
            else:
                raise RuntimeError(f"dTS class corrupted: dTS(delta_ns={self._delta_ns}, months={self._months})")
        return "+".join(parts)

    def __repr__(self) -> str:
        if self._months != 0 and self._delta_ns != 0:
            return f"{self.__class__.__name__}._from_raw({self._delta_ns}, {self._months})"
        return f'{self.__class__.__name__}("{self.__str__()}")'

    def __eq__(self, o: "dTS") -> bool:
        if not isinstance(o, dTS):
            return False
        return self._months == o._months and self._delta_ns == o._delta_ns

    def __hash__(self) -> int:
        return hash((self._delta_ns, self._months))

    def __reduce__(self):
        return type(self)._from_raw, (self._delta_ns, self._months)

    def _assert_scalar_ns(self) -> int:
        if self._months != 0:
            raise ValueError("Cannot convert month-based dTS to scalar units")
        return self._delta_ns

    def as_nsec(self) -> int:
        """Return the delta expressed in nanoseconds."""
        return self._assert_scalar_ns()

    def as_usec(self) -> int:
        """Return the delta expressed in microseconds."""
        return round(self.as_nsec() / 1_000)

    def as_msec(self) -> int:
        """Return the delta expressed in milliseconds."""
        return round(self.as_nsec() / 1_000_000)

    def as_sec(self) -> int:
        """Return the delta expressed in seconds."""
        return round(self.as_nsec() / 1_000_000_000)

    def __radd__(self, other):
        return self.__add__(other)

    def __add__(self, other):
        if isinstance(other, BaseTS):
            return other + self
        return self._add(other)


@total_ordering
class BaseTS(ABC, metaclass=ABCMeta):
    __slots__ = ()

    @classmethod
    def __get_validators__(cls):
        yield cls._pydantic_validator

    @classmethod
    def _pydantic_validator(cls, v):
        if isinstance(v, cls):
            return v
        if isinstance(v, (str, Integral, Real)):
            try:
                return cls(v)
            except Exception:
                raise TypeError(f"{repr(v)} of class {type(v)} CAN'T be converted to {cls}")
        raise TypeError(f"{repr(v)} of class {type(v)} CAN'T be converted to {cls}")

    @classmethod
    def __get_pydantic_core_schema__(cls, source, handler):
        def validate_and_convert(value, *a, **kw):
            if isinstance(value, cls):
                return value
            if isinstance(value, (str, Integral, Real)):
                try:
                    return cls(value)
                except Exception:
                    raise TypeError(f"{repr(value)} of class {type(value)} CAN'T be converted to {cls}")
            raise TypeError(f"{repr(value)} of class {type(value)} CAN'T be converted to {cls}")

        return pydantic_general_plain_validator_function(validate_and_convert)

    @classmethod
    def from_parts_utc(cls, y: int, m: int = 1, d: int = 1, hh: int = 0, mm: int = 0, ss: int = 0, ms: int = 0, us: int = 0, ns: int = 0) -> Self:
        return cls.from_parts(y, m, d, hh, mm, ss, ms, us, ns, tzinfo=timezone.utc)

    @classmethod
    def from_parts(
        cls, y: int, m: int = 1, d: int = 1, hh: int = 0, mm: int = 0, ss: int = 0, ms: int = 0, us: int = 0, ns: int = 0, tzinfo: dt_tzinfo | str = timezone.utc
    ) -> Self:
        total_us = ms * 1000 + us
        if isinstance(tzinfo, str):
            tzinfo = pytz.timezone(tzinfo)
            naive_dt = datetime(y, m, d, hh, mm, ss, total_us)
            dt = tzinfo.localize(naive_dt)
        else:
            assert isinstance(tzinfo, dt_tzinfo)
            dt = datetime(y, m, d, hh, mm, ss, total_us, tzinfo=tzinfo)
        if ns != 0:
            f = dt.timestamp()
            f += ns / 1e9
            return cls(f)
        return cls(dt)

    @classmethod
    def timestamp_from_iso(cls, ts: str, utc: bool = True) -> float:
        """
        Attention: if timestamp has TZ info, it will ignore the utc parameter
        This method exists because dateutil.parser is too generic and wrongly parses basic ISO date like `20210101`
        It will allow any of ISO-8601 formats, but will not allow any other formats
        """
        return BaseTS._parse_iso_datetime(ts, utc).timestamp()

    @staticmethod
    def _parse_iso_datetime(ts: str, utc: bool) -> datetime:
        try:
            dt = DEFAULT_ISO_PARSER(ts)
        except ValueError:
            if ts.endswith("Z"):
                ts = ts[:-1]
                utc = True
            ts = ts.replace("-", "")
            if len(ts) == 6:
                ts += "01"
            elif len(ts) == 4:
                ts += "0101"
            dt = DEFAULT_ISO_PARSER(ts)
        if utc and dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt

    @classmethod
    def _parse_iso_to_us_ts(cls, ts: str, utc: bool = True) -> int:
        """
        Attention: if timestamp has TZ info, it will ignore the utc parameter
        This method exists because dateutil.parser is too generic and wrongly parses basic ISO date like `20210101`
        It will allow any of ISO-8601 formats, but will not allow any other formats
        """
        try:
            dt = DEFAULT_ISO_PARSER(ts)
        except ValueError:
            stripped_ts = ts.replace("-", "")
            if stripped_ts.endswith("Z"):
                stripped_ts = stripped_ts[:-1]
                utc = True

            if len(stripped_ts) == 6:
                stripped_ts += "01"
            elif len(stripped_ts) == 4:
                stripped_ts += "0101"
            try:
                dt = DEFAULT_ISO_PARSER(stripped_ts)
            except ValueError as e:
                raise ValueError(f"Invalid ISO timestamp: {ts!r}. Expected ISO-8601 format. Parsing error: {e}") from e

        if dt.tzinfo is None:
            if utc:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone()
        else:
            if utc:
                dt = dt.astimezone(timezone.utc)
        d_dt = dt - EPOCH_DT_UTC
        total_us = (d_dt.days * 86400 + d_dt.seconds) * 10**6 + d_dt.microseconds
        return total_us

    @classmethod
    def ns_timestamp_from_iso(cls, ts: str, utc: bool = True) -> int:
        """
        Attention: if timestamp has TZ info, it will ignore the utc parameter. It will allow any of ISO-8601 formats, but will not allow any other formats.
        If utc is False, we'll use the iTSms to compute the timestamp in milliseconds (as it properly computes the tzone), and just append the microseconds
        """
        m = SUBSEC_TS_RE.match(ts)
        if m is None:
            return cls._parse_iso_to_us_ts(ts) * 1_000
        ts, subsec, rest = m.groups()
        ts_and_z = ts + rest if rest else ts
        ns_no_z = subsec.ljust(9, "0")

        float_val = cls._parse_to_float(ts_and_z, prec="s", utc=utc)
        int_val = round(float_val)
        return int_val * 1_000_000_000 + int(ns_no_z)

    @classmethod
    def _from_number(cls, ts: Union[float, int], prec: Literal["s", "ms", "us", "ns"]):
        if prec == "s":
            return ts
        elif prec == "ms":
            return ts / 1000
        elif prec == "us":
            return ts / 1_000_000
        elif prec == "ns":
            return ts / 1_000_000_000
        raise ValueError(f"Invalid precision: {prec}")

    @classmethod
    def _parse_to_float(cls, ts: Union[int, float, str, datetime, date], prec: Literal["s", "ms", "us", "ns"], utc: bool = True) -> float:
        if isinstance(ts, str):
            if prec == "ns" and iTSns.RE_NS_ISO.match(ts):
                return iTSns.ns_timestamp_from_iso(ts, utc) / 1e9
            else:
                try:
                    return cls.timestamp_from_iso(ts, utc)
                except Exception:
                    pass
            try:
                dt = date_util_parser.parse(ts)
                if utc:
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                float_val = dt.timestamp()
                return float_val
            except Exception:
                pass
        elif isinstance(ts, (datetime, date)):
            if isinstance(ts, datetime):
                return ts.timestamp()
            if isinstance(ts, date):
                if utc:
                    dt = datetime.combine(ts, time.min, tzinfo=timezone.utc)
                else:
                    dt = datetime.combine(ts, time.min).astimezone()
                return dt.timestamp()

            float_val = ts.timestamp()
            return float_val
        return cls._from_number(float(ts), prec)

    @abstractmethod
    def timestamp(self) -> "TS":
        """
        Return POSIX timestamp corresponding to the datetime instance. The return value is a float similar to that returned by time.time().
        Returns the same as datetime.timestamp() but it is timezone aware
        Note: The returned value in fact is a TS instance, but since it's a subclass of float, it can be used as a float.

        :return: TS
        """
        raise NotImplementedError()

    def as_dt(self, tz: dt_tzinfo | str = timezone.utc) -> datetime:
        """
        Returns an "aware" datetime object in UTC by default
        """
        ts = float(self.timestamp())
        try:
            if isinstance(tz, str):
                tz = pytz.timezone(tz)
            dt = datetime.fromtimestamp(ts, tz=timezone.utc)
            if tz != timezone.utc:
                dt = dt.astimezone(tz)
            return dt
        except OSError:
            # can't convert due to overflow error, so we need to do it using other method
            # return datetime.utcfromtimestamp(float(ts)) also fails
            days = ts // SECONDS_PER_DAY
            years = int(days / AVG_DAYS_PER_YEAR)  # Average considering leap years
            year = 1970 + years
            year_date = datetime(year, 1, 1, tzinfo=timezone.utc)
            td_to_year_beginning = year_date - datetime(1970, 1, 1, tzinfo=timezone.utc)
            year_remaining_sec = ts - td_to_year_beginning.total_seconds()
            td = timedelta(seconds=year_remaining_sec)
            res = year_date + td
            if tz != timezone.utc:
                res = res.astimezone(tz)
            return res

    def as_local_dt(self) -> datetime:
        """
        Returns an "aware" datetime object in local time
        Note: We need to call astimezone as fromtimestamp returns a naive datetime otherwise
        """
        return datetime.fromtimestamp(self.timestamp(), tz=None).astimezone()

    def isoformat(self, sep="T", timespec="auto") -> str:
        """
        Return a string representing the date and time in ISO 8601 format:
            YYYY-MM-DDTHH:MM:SS.ffffff, if microsecond is not 0
            YYYY-MM-DDTHH:MM:SS, if microsecond is 0

        If utcoffset() does not return None, a string is appended, giving the UTC offset:
            YYYY-MM-DDTHH:MM:SS.ffffff+HH:MM[:SS[.ffffff]], if microsecond is not 0
            YYYY-MM-DDTHH:MM:SS+HH:MM[:SS[.ffffff]], if microsecond is 0

        - The optional argument sep (default 'T') is a one-character separator, placed between the date and time portions of the result.
            For example: 2002-12-25T00:00:00-06:39

        The optional argument timespec specifies the number of additional components of the time to include (the default is 'auto'). It can be one of the following:
            'auto': Same as 'seconds' if microsecond is 0, same as 'microseconds' otherwise.
            'hours': Include the hour in the two-digit HH format.
            'minutes': Include hour and minute in HH:MM format.
            'seconds': Include hour, minute, and second in HH:MM:SS format.
            'milliseconds': Include full time, but truncate fractional second part to milliseconds. HH:MM:SS.sss format.
            'microseconds': Include full time in HH:MM:SS.ffffff format.

        Note: Excluded time components are truncated, not rounded.
        """
        # Let subclasses override the default 'auto' behavior for their precision
        effective_timespec = self._get_auto_timespec() if timespec == "auto" else timespec
        s = self.as_dt().isoformat(sep=sep, timespec=effective_timespec)
        s = s.replace("+00:00", "Z")
        return s

    def _get_auto_timespec(self) -> str:
        """
        Return the appropriate timespec for 'auto' mode based on the timestamp class precision.
        Subclasses can override this to provide precision-specific behavior.
        """
        return "auto"  # Use datetime's default auto behavior

    iso = isoformat

    def iso_date(self, sep="-", use_zulu: bool = False) -> str:
        """
        Returns Extended ISO date format.
        Example: 2021-01-01
        """
        zulu_designator = "Z" if use_zulu else ""
        return self.as_dt().strftime(f"%Y{sep}%m{sep}%d{zulu_designator}")

    def iso_date_basic(self, use_zulu: bool = False) -> str:
        """
        Returns Basic ISO date format.
        Example: 20210101
        """
        return self.iso_date(sep="", use_zulu=use_zulu)

    def iso_tz(self, tz: dt_tzinfo | str) -> str:
        """
        Returns ISO date format with TZ info.
        Example: 2021-01-01
        """
        dt = self.as_dt(tz=tz)
        s = dt.isoformat()
        return s.replace("+00:00", "Z")

    def iso_basic(self, sep="-", use_zulu: bool = False) -> str:
        """
        Returns Basic ISO date format.
        Example: 20210101-000000
        """
        dt = self.as_dt()
        zulu_designator = "Z" if use_zulu else ""
        return dt.strftime(f"%Y%m%d{sep}%H%M%S{zulu_designator}")

    def as_sec(self) -> "iTS":
        """
        Converts to iTS (integer timestamp in seconds)
        Note: it will round the timestamp to seconds
        """
        return iTS(round(self.timestamp()))

    def as_msec(self) -> "iTSms":
        """
        Converts to iTSms (integer timestamp in milliseconds).
        Note: it will round the timestamp to milliseconds
        """
        return iTSms(round(self.timestamp() * 1000))

    def as_usec(self) -> "iTSus":
        """
        Converts to iTSus (integer timestamp in microseconds)
        Note: it will round the timestamp to microseconds
        """
        return iTSus(round(self.timestamp() * 1_000_000))

    @abstractmethod
    def as_nsec(self) -> "iTSns":
        """
        Converts to iTSns (integer timestamp in nanoseconds)
        Note: it will round the timestamp to nanoseconds
        """
        raise NotImplementedError()

    @abstractmethod
    def floor(self, unit: Union[int, float]) -> "BaseTS":
        """
        Returns the timestamp floored to the specified unit.

        :param unit: the unit in is expressed in timeunits of the same precision as the class, i.e. for iTSms it's ms, and for TS it's sec
        """
        raise NotImplementedError()

    @abstractmethod
    def ceil(self, unit: int) -> "BaseTS":
        """
        Returns the timestamp ceiled to the specified unit
        :param unit: the unit to ceil which should be of the same precision as the timestamp
        """
        raise NotImplementedError()

    def weekday(self, utc: bool = True) -> int:
        """
        Return the day of the week as an integer, where Monday is 0 and Sunday is 6. See also isoweekday().
        """
        if utc:
            return int((self - FIRST_MONDAY_TS) / (24 * 3600)) % 7
        else:
            dt = self.as_local_dt()
            return dt.weekday()

    @classmethod
    @abstractmethod
    def from_iso(cls, ts: str, utc: bool = True) -> "TS":
        raise NotImplementedError()

    def isoweekday(self, utc: bool = True) -> int:
        """
        Return the day of the week as an integer, where Monday is 1 and Sunday is 7. See also weekday().
        """
        return self.weekday(utc) + 1

    def __int__(self) -> int:
        return round(self)

    def __str__(self) -> str:
        return self.isoformat()

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({self.isoformat()!r})"

    def __eq__(self, o: Union[Number, Self, object], /) -> bool:
        if isinstance(o, BaseTS):
            # we assume microsecond precision for TS since the float doesn't have enough precision for more
            return int.__eq__(self.as_nsec(), o.as_nsec())
        if isinstance(o, Number):
            return abs(float(self) - o) < 1e-6
        return False

    def __ne__(self, o: Union[Number, Self, object], /) -> bool:
        return not self.__eq__(o)

    def __lt__(self, o: Union[Number, Self, object], /) -> bool:
        if isinstance(o, BaseTS):
            return int.__lt__(self.as_nsec(), o.as_nsec())
        return False

    def __hash__(self) -> int:
        """
        We compute the seconds and nanoseconds as separate ints, make their sum and hash over this sum,
        in this way we avoid the hash collisions for the same timestamp with different precisions
        """
        nsec = self.as_nsec()
        return int.__hash__(nsec)


class TS(BaseTS, float):
    """
    Represents Unix timestamp in seconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.

    This class is a subclass of float, so it can be used as a float, but it also has some extra methods.
    """

    @staticmethod
    def now_dt() -> datetime:
        return datetime.now(timezone.utc)

    @staticmethod
    def now_ms() -> "iTSms":
        return iTSms.now()

    @staticmethod
    def now_us() -> "iTSus":
        return iTSus.now()

    @staticmethod
    def now_ns() -> "iTSns":
        return iTSns.now()

    @classmethod
    def now(cls) -> "TS":
        return cls(cls.now_ns() / 1e9)

    @classmethod
    @override
    def from_iso(cls, ts: str, utc: bool = True) -> "TS":
        """
        Attention: if timestamp has TZ info, it will ignore the utc parameter
        This method exists because dateutil.parser is too generic and wrongly parses basic ISO date like `20210101`
        It will allow any of ISO-8601 formats, but will not allow any other formats
        """
        float_val = cls.timestamp_from_iso(ts, utc)
        return cls(float_val, prec="s")

    def __new__(cls, ts: Union[int, float, str], prec: Literal["s", "ms", "us", "ns"] = "s", utc: bool = True):
        if isinstance(ts, TS):
            return ts
        float_val = cls._parse_to_float(ts, prec, utc)
        return float.__new__(cls, float_val)

    def __init__(self, *args, **kwargs) -> None:
        """This empty method is required by static analysis tools/IDEs to work properly for auto-completion"""
        pass

    def timestamp(self) -> "TS":
        return self

    @property
    def as_iso(self) -> str:
        s = self.as_dt().isoformat()
        s = s.replace("+00:00", "Z")
        return s

    @property
    def as_iso_date(self) -> str:
        """Returns Extended ISO date format"""
        s = self.as_dt().strftime("%Y-%m-%d")
        return s

    @property
    def as_iso_date_basic(self) -> str:
        """Returns Basic ISO date format"""
        s = self.as_dt().strftime("%Y%m%d")
        return s

    def as_iso_tz(self, tz: dt_tzinfo | str) -> str:
        if isinstance(tz, str):
            tz = pytz.timezone(tz)
        dt = self.as_dt(tz=tz)
        s = dt.isoformat()
        s = s.replace("+00:00", "Z")
        return s

    @property
    def as_iso_basic(self) -> str:
        dt = self.as_dt()
        s = dt.strftime("%Y%m%d-%H%M%S")
        return s

    as_file_ts = as_iso_basic
    as_file_date = as_iso_date_basic

    @property
    def as_ms(self) -> "iTSms":
        """
        Represents Unix timestamp in MilliSeconds since Epoch

        # ToDo: This property will be removed after few versions, so now it's deprecated
        """
        warnings.warn("Call to deprecated property TS.as_ms", category=DeprecationWarning, stacklevel=2)
        return iTSms(self)

    @override
    def as_sec(self) -> "iTS":
        """
        Converts to iTS (integer timestamp in seconds).
        Note: it will round the timestamp to seconds.
        """
        return iTS(self)

    @override
    def as_nsec(self) -> "iTSns":
        """
        We limit the TS precision to usec, since float doesn't have enough precision for nanoseconds
        """
        return iTSns(self.as_usec() * 1_000)

    def to_sec(self) -> "iTS":
        """
        Represents Unix timestamp in seconds since Epoch

        ToDo: this is a temporary replacement of as_sec
        """
        return iTS(self)

    def floor(self, unit: float) -> "TS":
        """
        Returns the timestamp floored to the specified unit.
        unit is rounded to the ms precision, so it can be 0.100 for example, to floow to 100ms

        :param unit: the unit in seconds, to floor to.
        """
        ms_unit = round(unit * 1000)
        if ms_unit < 1:
            raise ValueError(f"Invalid unit for flooring. It should be multiple of milliseconds: {unit}")
        self_ms = self * 1000
        return TS(math.floor(self_ms / ms_unit) * ms_unit / 1000)

    def ceil(self, unit: float) -> "TS":
        """
        Returns the timestamp ceiled to the specified unit
        :param unit: the unit to ceil to which should be multiple of milliseconds
        """
        ms_unit = round(unit * 1000)
        if ms_unit < 1:
            raise ValueError(f"Invalid unit for ceiling. It should be multiple of milliseconds: {unit}")
        self_ms = self * 1000
        return TS(math.ceil(self_ms / ms_unit) * ms_unit / 1000)

    def weekday(self, utc: bool = True) -> int:
        """
        Return the day of the week as an integer, where Monday is 0 and Sunday is 6. See also isoweekday().
        """
        if utc:
            return int((self - FIRST_MONDAY_TS) / (24 * 3600)) % 7
        else:
            dt = self.as_local_dt()
            return dt.weekday()

    def isoweekday(self, utc: bool = True) -> int:
        """
        Return the day of the week as an integer, where Monday is 1 and Sunday is 7. See also weekday().
        """
        return self.weekday(utc) + 1

    def __int__(self) -> int:
        return iTS(self)

    def __str__(self) -> str:
        return self.isoformat()

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}({self.isoformat()!r})"

    def __add__(self, x: Union[float, dTS, timedelta]) -> "TS":
        if isinstance(x, dTS):
            return TS(x._add(self.as_nsec()), prec="ns")
        if isinstance(x, timedelta):
            return TS(float(self) + x.total_seconds())
        return TS(float.__add__(self, x))

    def __radd__(self, other) -> "TS":
        if isinstance(other, timedelta):
            return TS(float(self) + other.total_seconds())
        return self.__add__(other)

    def __sub__(self, x: Union[float, dTS, timedelta]) -> "TS":
        if isinstance(x, dTS):
            return TS(x._sub(self.as_nsec()), prec="ns")
        if isinstance(x, timedelta):
            return TS(float(self) - x.total_seconds())
        return TS(float.__sub__(self, x))

    def __rsub__(self, x) -> "TS":
        if isinstance(x, timedelta):
            return TS(x.total_seconds() - float(self))
        return TS(float.__rsub__(self, x))

    def __lt__(self, o: object) -> bool:
        if isinstance(o, BaseTS):
            return int.__lt__(self.as_nsec(), o.as_nsec())
        if isinstance(o, Number):
            return float.__lt__(self, float(o))
        return False


class TSMsec(TS):
    def __new__(cls, ts: Union[int, float, str], prec: Literal["s", "ms"] = "ms"):
        if isinstance(ts, TS):
            return ts
        return super().__new__(TS, ts, prec)

    @classmethod
    def from_parts_utc(cls, y: int, m: int = 1, d: int = 1, hh: int = 0, mm: int = 0, ss: int = 0, ms: int = 0, us: int = 0, ns: int = 0) -> Self:
        dt = datetime(y, m, d, hh, mm, ss, ms * 1000 + us, tzinfo=timezone.utc)
        return cls(dt)


@total_ordering
class TSInterval:
    """
    Represents a time interval with start and end timestamps.
    Provides utilities for interval manipulation, querying, and comparison.
    """

    __slots__ = ("_start", "_end")
    _start: BaseTS
    _end: BaseTS

    def __init__(self, start: BaseTS, end: BaseTS):
        """
        Initialize a time interval with start and end timestamps.

        :param start: Start timestamp (BaseTS)
        :param end: End timestamp (BaseTS)
        :raises ValueError: If start >= end
        """
        if not isinstance(start, BaseTS):
            raise TypeError(f"start must be a BaseTS, got {type(start)}")
        if not isinstance(end, BaseTS):
            raise TypeError(f"end must be a BaseTS, got {type(end)}")
        object.__setattr__(self, "_start", start)
        object.__setattr__(self, "_end", end)
        if self._start >= self._end:
            raise ValueError(f"Start timestamp ({self._start}) must be before end timestamp ({self._end})")

    def __setattr__(self, name: str, value: Any) -> None:
        if name in self.__slots__ and hasattr(self, name):
            raise AttributeError("TSInterval instances are immutable")
        object.__setattr__(self, name, value)

    @classmethod
    def from_year(cls, year: int, tz: dt_tzinfo | str = timezone.utc, dtype: Optional[Type[BaseTS]] = None) -> "TSInterval":
        """
        Create an interval covering the full calendar year in the requested timezone (defaults to UTC).
        """
        if dtype is None:
            dtype = iTS
        start_ts = dtype.from_parts(year, 1, 1, 0, 0, 0, 0, 0, 0, tzinfo=tz)
        end_ts = dtype.from_parts(year + 1, 1, 1, 0, 0, 0, 0, 0, 0, tzinfo=tz)
        return cls(start_ts, end_ts)

    @property
    def start(self) -> BaseTS:
        """Returns the start timestamp of the interval"""
        return self._start

    @property
    def end(self) -> BaseTS:
        """Returns the end timestamp of the interval"""
        return self._end

    @property
    def duration(self) -> dTS:
        """Returns the duration of the interval as dTS (time delta in nanoseconds)"""
        # Calculate duration in nanoseconds for precision
        start_ns = int(self._start.as_nsec())
        end_ns = int(self._end.as_nsec())
        delta_ns = end_ns - start_ns
        return dTS(delta_ns, unit="ns")

    @property
    def midpoint(self) -> TS:
        """Returns the midpoint timestamp of the interval"""
        return TS((float(self._start) + float(self._end)) / 2)

    def isoformat(self, stampsep: str = "/", timesep: str = "T", timespec: str = "auto") -> str:
        """
        Returns ISO 8601 interval representation: start/end

        :param ts_sep: Separator between start and end timestamps (default: "/")
        :return: ISO 8601 formatted interval string
        """
        return f"{self._start.isoformat(sep=timesep, timespec=timespec)}{stampsep}{self._end.isoformat(sep=timesep, timespec=timespec)}"

    @property
    def as_iso(self) -> str:
        """Returns ISO 8601 interval representation: start/end (deprecated, use isoformat() instead)"""
        return self.isoformat()

    @property
    def as_iso_basic(self) -> str:
        """Returns basic ISO interval representation"""
        return f"{self._start.as_iso_basic}/{self._end.as_iso_basic}"

    def contains(self, ts: BaseTS) -> bool:
        """
        Check if a timestamp is within this interval (inclusive on both ends).

        :param ts: Timestamp to check
        :return: True if timestamp is within the interval
        """
        return self._start <= ts <= self._end

    def __contains__(self, ts: BaseTS) -> bool:
        """Enable `in` checks for timestamps inside the interval."""
        return self.contains(ts)

    def contains_exclusive(self, ts: BaseTS) -> bool:
        """
        Check if a timestamp is within this interval (exclusive on both ends).

        :param ts: Timestamp to check
        :return: True if timestamp is strictly within the interval
        """
        return self._start < ts < self._end

    def overlaps(self, other: "TSInterval") -> bool:
        """
        Check if this interval overlaps with another interval.

        :param other: Another TSInterval to check against
        :return: True if intervals overlap
        """
        return self._start < other._end and self._end > other._start

    def overlaps_inclusive(self, other: "TSInterval") -> bool:
        """
        Check if intervals overlap or touch (inclusive boundaries).

        :param other: Another TSInterval to check against
        :return: True if intervals overlap or touch
        """
        return self._start <= other._end and self._end >= other._start

    def intersection(self, other: "TSInterval") -> Optional["TSInterval"]:
        """
        Get the intersection of this interval with another interval.

        :param other: Another TSInterval to intersect with
        :return: New TSInterval representing the intersection, or None if no overlap
        """
        if not self.overlaps(other):
            return None
        start_intersect = max(self._start, other._start)
        end_intersect = min(self._end, other._end)
        return TSInterval(start_intersect, end_intersect)

    def union(self, other: "TSInterval") -> Optional["TSInterval"]:
        """
        Get the union of this interval with another interval (only if they overlap or touch).

        :param other: Another TSInterval to union with
        :return: New TSInterval representing the union, or None if intervals don't overlap/touch
        """
        if not self.overlaps_inclusive(other):
            return None
        start_union = min(self._start, other._start)
        end_union = max(self._end, other._end)
        return TSInterval(start_union, end_union)

    def __and__(self, other: object) -> Optional["TSInterval"]:
        if not isinstance(other, TSInterval):
            return NotImplemented
        return self.intersection(other)

    def __rand__(self, other: object) -> Optional["TSInterval"]:
        return self.__and__(other)

    def __or__(self, other: object) -> Optional["TSInterval"]:
        if not isinstance(other, TSInterval):
            return NotImplemented
        return self.union(other)

    def __ror__(self, other: object) -> Optional["TSInterval"]:
        return self.__or__(other)

    @staticmethod
    def _to_dts(delta: Union[dTS, timedelta, float, int]) -> Union[dTS, timedelta]:
        """Convert numeric delta to dTS (in seconds), pass through dTS/timedelta unchanged."""
        if isinstance(delta, (float, int)):
            return dTS(delta, unit="s")
        return delta

    def shift(self, delta: Union[dTS, timedelta, float]) -> "TSInterval":
        """
        Create a new interval shifted by a given delta.

        :param delta: Time delta (dTS, timedelta, or float seconds)
        :return: New shifted TSInterval
        """
        delta = self._to_dts(delta)
        new_start = self._start + delta
        new_end = self._end + delta
        return TSInterval(new_start, new_end)

    def expand(self, before: Union[dTS, timedelta, float] = 0, after: Union[dTS, timedelta, float] = 0) -> "TSInterval":
        """
        Create a new interval expanded by given deltas.

        :param before: Expand before start (dTS, timedelta, or float seconds)
        :param after: Expand after end (dTS, timedelta, or float seconds)
        :return: New expanded TSInterval
        """
        before_delta = self._to_dts(before)
        after_delta = self._to_dts(after)
        new_start = self._start - before_delta
        new_end = self._end + after_delta
        return TSInterval(new_start, new_end)

    def shrink(self, from_start: Union[dTS, timedelta, float] = 0, from_end: Union[dTS, timedelta, float] = 0) -> "TSInterval":
        """
        Create a new interval shrunk by given deltas from each end.

        :param from_start: Shrink from start (dTS, timedelta, or float seconds)
        :param from_end: Shrink from end (dTS, timedelta, or float seconds)
        :return: New shrunk TSInterval
        :raises ValueError: If resulting interval would be invalid
        """
        if isinstance(from_start, (float, int)):
            start_delta = dTS(from_start, unit="s")
        else:
            start_delta = from_start
        if isinstance(from_end, (float, int)):
            end_delta = dTS(from_end, unit="s")
        else:
            end_delta = from_end

        new_start = self._start + start_delta
        new_end = self._end - end_delta
        return TSInterval(new_start, new_end)

    def split(self, ts: BaseTS) -> Tuple["TSInterval", "TSInterval"]:
        """
        Split the interval at a given timestamp into two intervals.

        :param ts: Timestamp to split at
        :return: Tuple of two TSIntervals (before and after)
        :raises ValueError: If timestamp is not within the interval
        """
        if not self.contains(ts):
            raise ValueError(f"Timestamp {ts} is not within the interval {self}")
        return TSInterval(self._start, ts), TSInterval(ts, self._end)

    def gap_to(self, other: "TSInterval") -> Optional[float]:
        """
        Get the gap (in seconds) between this interval and another.
        Returns 0 if intervals touch, negative if they overlap.

        :param other: Another TSInterval
        :return: Gap in seconds, or 0 if touching/overlapping
        """
        if self._end <= other._start:
            return float(other._start - self._end)
        elif other._end <= self._start:
            return float(self._start - other._end)
        else:
            # Overlapping - return negative value representing overlap
            overlap = min(self._end, other._end) - max(self._start, other._start)
            return -float(overlap)

    def is_before(self, other: "TSInterval") -> bool:
        """Check if this interval is completely before another interval"""
        return self._end <= other._start

    def is_after(self, other: "TSInterval") -> bool:
        """Check if this interval is completely after another interval"""
        return self._start >= other._end

    def is_adjacent_to(self, other: "TSInterval") -> bool:
        """Check if intervals are adjacent (touching but not overlapping)"""
        return self._end == other._start or other._end == self._start

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TSInterval):
            return False
        return self._start == other._start and self._end == other._end

    def __lt__(self, other: "TSInterval") -> bool:
        if not isinstance(other, TSInterval):
            return NotImplemented
        if self._start != other._start:
            return self._start < other._start
        return self._end < other._end

    def __hash__(self) -> int:
        return hash((self._start.as_nsec(), self._end.as_nsec()))

    def __repr__(self) -> str:
        return f"TSInterval({self._start.isoformat()!r}, {self._end.isoformat()!r})"

    def __str__(self) -> str:
        return self.isoformat()


class iBaseTS(BaseTS, int):
    __slots__ = ()

    UNITS_IN_SEC: int
    UNITS_IN_MS: int
    UNITS_IN_US: int
    UNITS_IN_NS: int
    NANOS_PER_UNIT: int

    PREC_STR: str

    @override
    @classmethod
    def from_parts(
        cls, y: int, m: int = 1, d: int = 1, hh: int = 0, mm: int = 0, ss: int = 0, ms: int = 0, us: int = 0, ns: int = 0, tzinfo: dt_tzinfo | str = timezone.utc
    ) -> Self:
        if isinstance(tzinfo, str):
            tzinfo = pytz.timezone(tzinfo)
            naive_dt = datetime(y, m, d, hh, mm, ss, 0)
            dt = tzinfo.localize(naive_dt)
        else:
            assert isinstance(tzinfo, dt_tzinfo)
            dt = datetime(y, m, d, hh, mm, ss, 0, tzinfo=tzinfo)

        i = round(dt.timestamp()) * cls.UNITS_IN_SEC

        i += (ms * cls.UNITS_IN_MS) + (us * cls.UNITS_IN_US) + ns * cls.UNITS_IN_NS
        return cls(i)

    @classmethod
    def now(cls) -> Self:
        tns = time_ns()
        precision = 1_000_000_000 // cls.UNITS_IN_SEC
        rounded_val = round(tns / precision)
        return cls(rounded_val)

    @classmethod
    def from_iso(cls, ts: str, utc: bool = True) -> Self:
        """
        Attention: if timestamp has TZ info, it will ignore the utc parameter
        This method exists because dateutil.parser is too generic and wrongly parses basic ISO date like `20210101`
        It will allow any of ISO-8601 formats, but will not allow any other formats
        """
        float_val = cls.timestamp_from_iso(ts, utc)
        return cls(float_val * cls.UNITS_IN_SEC)

    def timestamp(self) -> "TS":
        return TS(self, prec=self.PREC_STR)

    def floor(self, unit: int) -> Self:
        """
        Returns the timestamp floored to the specified unit.

        :param unit: the unit in is expressed in timeunits of the same precision as the class, i.e. for iTSms it's ms, and for TS it's sec
        """
        assert isinstance(unit, Integral) and unit > 0, f"Invalid unit for flooring. It should be multiple of nanoseconds: {unit}"
        floored_int = (self // unit) * unit
        return type(self)(floored_int)

    def ceil(self, unit: int) -> Self:
        """
        Returns the timestamp ceiled to the specified unit
        :param unit: the unit to ceil in seconds
        """
        assert isinstance(unit, Integral) and unit > 0, f"Invalid unit for ceiling. It should be multiple of nanoseconds: {unit}"
        ceiled_int = -(-self // unit) * unit  # this performs a ceiling division
        # ceiled_int = math.ceil(self / unit) * unit
        return type(self)(ceiled_int)

    @override
    def as_nsec(self) -> "iTSns":
        return iTSns(self * self.NANOS_PER_UNIT)

    def __int__(self) -> int:
        return round(self)

    @classmethod
    def _from_nsec(cls, ts_ns: int) -> Self:
        """Convert nanoseconds to this class' precision with exact half-even rounding."""
        quotient, remainder = divmod(ts_ns, cls.NANOS_PER_UNIT)
        doubled_remainder = remainder * 2
        if doubled_remainder > cls.NANOS_PER_UNIT or (doubled_remainder == cls.NANOS_PER_UNIT and quotient % 2):
            quotient += 1
        return cls(quotient)

    def __add__(self, x: int | Number | dTS | timedelta | Self, /) -> Self:
        if isinstance(x, dTS):
            return type(self)._from_nsec(x._add(int(self.as_nsec())))
        if isinstance(x, timedelta):
            delta_units = round(x.total_seconds() * self.UNITS_IN_SEC)
            return type(self)(int(self) + delta_units)
        return type(self)(int(self) + x)

    def __radd__(self, x: int | Number | dTS | timedelta | Self, /) -> Self:
        if isinstance(x, dTS):
            return self.__add__(x)
        if isinstance(x, timedelta):
            delta_units = round(x.total_seconds() * self.UNITS_IN_SEC)
            return type(self)(delta_units + int(self))
        return type(self)(x + int(self))

    def __sub__(self, x: int | Number | dTS | timedelta | Self, /) -> Self:
        if isinstance(x, dTS):
            return type(self)._from_nsec(x._sub(int(self.as_nsec())))
        if isinstance(x, timedelta):
            delta_units = round(x.total_seconds() * self.UNITS_IN_SEC)
            return type(self)(int(self) - delta_units)
        d = int(self) - x
        return type(self)(d)

    def __rsub__(self, x: int | Number | timedelta | Self, /) -> Self:
        if isinstance(x, timedelta):
            delta_units = round(x.total_seconds() * self.UNITS_IN_SEC)
            return type(self)(delta_units - int(self))
        d = x - int(self)
        return type(self)(d)

    def __lt__(self, o: int | Number | BaseTS | Self, /) -> bool:
        if isinstance(o, BaseTS):
            return int.__lt__(self.as_nsec(), o.as_nsec())
        if isinstance(o, Number):
            return int(self) < o
        return False

    def __eq__(self, o: int | Number | BaseTS | Self, /) -> bool:
        if isinstance(o, BaseTS):
            return int.__eq__(self.as_nsec(), o.as_nsec())
        if isinstance(o, Number):
            return int.__eq__(int(self), o)
        return False

    def __ne__(self, o: int | Number | BaseTS | Self, /) -> bool:
        return not self.__eq__(o)

    def __hash__(self) -> int:
        # Keep hash consistent with __eq__ which compares nanoseconds via as_nsec()
        nsec = self.as_nsec()
        return int.__hash__(nsec)


class iTS(iBaseTS):
    """
    Represents Unix timestamp in seconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.
    This class is a subclass of int, so it can be used as an int, but it also has some extra methods.
    """

    __slots__ = ()

    UNITS_IN_SEC: int = 1
    UNITS_IN_MS = UNITS_IN_SEC // 1_000
    UNITS_IN_US = UNITS_IN_SEC // 1_000_000
    UNITS_IN_NS = UNITS_IN_SEC // 1_000_000_000
    NANOS_PER_UNIT = 1_000_000_000 // UNITS_IN_SEC

    PREC_STR: str = "s"

    def __new__(cls, ts: Union[int, float, str], utc: bool = True):
        if isinstance(ts, iTS):
            return ts
        if isinstance(ts, iTSms):
            return int.__new__(cls, round(ts / 1_000))
        if isinstance(ts, iTSus):
            return int.__new__(cls, round(ts / 1_000_000))
        if isinstance(ts, iTSns):
            return int.__new__(cls, round(ts / 1_000_000_000))
        if isinstance(ts, TS):
            int_val = round(ts.timestamp())
            return int.__new__(cls, int_val)
        float_val = cls._parse_to_float(ts, prec="s", utc=utc)
        int_val = round(float_val)
        return int.__new__(cls, int_val)

    def as_sec(self) -> "iTS":
        return self

    def _get_auto_timespec(self) -> str:
        """
        For second precision timestamps, 'auto' should default to seconds.
        """
        return "seconds"

    def as_dt(self, tz: dt_tzinfo | str = timezone.utc) -> datetime:
        """
        Returns an "aware" datetime object in UTC by default
        """
        if isinstance(tz, str):
            tz = pytz.timezone(tz)
        assert isinstance(tz, dt_tzinfo)
        utc_dt = datetime.fromtimestamp(int(self), tz=timezone.utc)
        if tz != timezone.utc:
            utc_dt = utc_dt.astimezone(tz)
        return utc_dt


class iTSms(iBaseTS):
    """
    Represents Unix timestamp in milliseconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.
    This class is a subclass of int, so it can be used as an int, but it also has some extra methods.
    """

    __slots__ = ()

    UNITS_IN_SEC: int = 1_000
    UNITS_IN_MS = UNITS_IN_SEC // 1_000
    UNITS_IN_US = UNITS_IN_SEC // 1_000_000
    UNITS_IN_NS = UNITS_IN_SEC // 1_000_000_000
    NANOS_PER_UNIT = 1_000_000_000 // UNITS_IN_SEC

    PREC_STR: str = "ms"

    def __new__(cls, ts: Union[int, float, str], utc: bool = True):
        if isinstance(ts, iTS):
            return int.__new__(cls, ts * 1_000)
        if isinstance(ts, iTSms):
            return ts
        if isinstance(ts, iTSus):
            return int.__new__(cls, round(ts / 1_000))
        if isinstance(ts, iTSns):
            return int.__new__(cls, round(ts / 1_000_000))
        if isinstance(ts, TS):
            int_val = round(ts.timestamp() * cls.UNITS_IN_SEC)
            return int.__new__(cls, int_val)
        if isinstance(ts, Number):
            return int.__new__(cls, round(ts))

        float_val = cls._parse_to_float(ts, prec="ms", utc=utc)
        int_val = round(float_val * cls.UNITS_IN_SEC)
        return int.__new__(cls, int_val)

    def as_msec(self) -> "iTSms":
        return self

    def as_dt(self, tz: dt_tzinfo | str = timezone.utc) -> datetime:
        """
        Returns an "aware" datetime object in UTC by default
        """
        seconds, ms = divmod(self, 1000)
        utc_dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds, milliseconds=ms)
        if isinstance(tz, str):
            tz = pytz.timezone(tz)
        assert isinstance(tz, dt_tzinfo)
        return utc_dt.astimezone(tz)

    def _get_auto_timespec(self) -> str:
        """
        For millisecond precision timestamps, 'auto' should default to milliseconds.
        """
        return "milliseconds"

    def iso_basic(self, sep="-", use_zulu: bool = True) -> str:
        """
        Returns Basic ISO date format with millisecond precision, like: 20210101-000000.123Z
        When (sep='T', use_zulu=False) produces: 20210101T131121.098
        """
        seconds, ms = divmod(self, 1_000)
        zulu_designator = "Z" if use_zulu else ""
        dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds)
        return dt.strftime(f"%Y%m%d{sep}%H%M%S.{ms:03d}{zulu_designator}")


class iTSus(iBaseTS):
    """
    Represents Unix timestamp in microseconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.
    This class is a subclass of int, so it can be used as an int, but it also has some extra methods.
    """

    __slots__ = ()

    UNITS_IN_SEC = 1_000_000
    UNITS_IN_MS = UNITS_IN_SEC // 1_000
    UNITS_IN_US = UNITS_IN_SEC // 1_000_000
    UNITS_IN_NS = UNITS_IN_SEC // 1_000_000_000
    NANOS_PER_UNIT = 1_000_000_000 // UNITS_IN_SEC

    PREC_STR = "us"

    def __new__(cls, ts: Union[int, float, str], utc: bool = True):
        if isinstance(ts, iTS):
            return int.__new__(cls, ts * 1_000_000)
        if isinstance(ts, iTSms):
            return int.__new__(cls, ts * 1_000)
        if isinstance(ts, iTSus):
            return ts
        if isinstance(ts, iTSns):
            return int.__new__(cls, round(ts / 1_000))
        if isinstance(ts, TS):
            int_val = round(ts.timestamp() * cls.UNITS_IN_SEC)
            return int.__new__(cls, int_val)
        if isinstance(ts, Integral):
            return int.__new__(cls, ts)
        if isinstance(ts, Number):
            return int.__new__(cls, round(ts))
        try:
            int_val = cls._parse_iso_to_us_ts(ts, utc=utc)
        except ValueError:
            float_val = cls._parse_to_float(ts, prec="us", utc=utc)
            int_val = round(float_val * cls.UNITS_IN_SEC)
        return int.__new__(cls, int_val)

    def as_usec(self) -> "iTSus":
        return self

    def _get_auto_timespec(self) -> str:
        """
        For microsecond precision timestamps, 'auto' should default to microseconds.
        """
        return "microseconds"

    def as_dt(self, tz: dt_tzinfo | str = timezone.utc) -> datetime:
        """
        Returns an "aware" datetime object in UTC by default
        """
        seconds, us = divmod(self, 1_000_000)
        utc_dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds, microseconds=us)
        if isinstance(tz, str):
            tz = pytz.timezone(tz)
        assert isinstance(tz, dt_tzinfo)
        return utc_dt.astimezone(tz)

    def iso_basic(self, sep="-", use_zulu: bool = True) -> str:
        """
        Returns Basic ISO date format with microsecond precision, like: 20210101-000000.123456Z
        When (sep='T', use_zulu=False) produces: 20210101T131121.098321
        """
        seconds, us = divmod(self, 1_000_000)
        zulu_designator = "Z" if use_zulu else ""
        dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds)
        return dt.strftime(f"%Y%m%d{sep}%H%M%S.{us:06d}{zulu_designator}")


def _reconstruct_timestamp(cls: type["iTSns"], value: int) -> "iTSns":
    if _reconstruct_timestamp_native is not None:
        return _reconstruct_timestamp_native(cls, value)
    return int.__new__(cls, value)


class _TimestampSignature:
    _signature = Signature(
        (Parameter("ts", Parameter.POSITIONAL_OR_KEYWORD, annotation=Union[int, float, str]), Parameter("utc", Parameter.POSITIONAL_OR_KEYWORD, default=True, annotation=bool))
    )

    def __get__(self, _instance: "iTSns | None", cls: type["iTSns"]) -> Signature | None:
        # Inspect a subclass's own constructor when it customizes construction.
        if cls.__new__ is iTSns.__new__ and cls.__init__ is iTSns.__init__:
            return self._signature
        return None


class iTSns(_TimestampConstructor, iBaseTS):
    """
    Represents Unix timestamp in nanoseconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.
    This class is a subclass of int, so it can be used as an int, but it also has some extra methods.
    """

    __slots__ = ()
    __signature__ = _TimestampSignature()

    UNITS_IN_SEC = 1_000_000_000
    UNITS_IN_MS = UNITS_IN_SEC // 1_000
    UNITS_IN_US = UNITS_IN_SEC // 1_000_000
    UNITS_IN_NS = UNITS_IN_SEC // 1_000_000_000
    NANOS_PER_UNIT = 1_000_000_000 // UNITS_IN_SEC

    PREC_STR = "ns"
    RE_NS_ISO = re.compile(r".+\d\.\d{7,9}([^0-9].*)?$")
    _PICKLE_HOOK_MISSING = object()

    def __reduce__(self) -> tuple[object, ...]:
        # The standard legacy reconstructor calls int.__new__ directly, which rejects our native slot.
        reduction = _reconstruct_timestamp, (type(self), int(self))
        state = self.__getstate__()
        return (*reduction, state) if state else reduction

    def __reduce_ex__(self, protocol: SupportsIndex, /) -> str | tuple[object, ...]:
        protocol_number = index(protocol)
        if type(self).__reduce__ is not iTSns.__reduce__:
            return self.__reduce__()
        if protocol_number < 2:
            return iTSns.__reduce__(self)

        # The inherited __reduce_ex__ would use the override above for every protocol.
        # Keep the new-object recipe and any constructor arguments from the subclass.
        getnewargs_ex = iTSns._lookup_pickle_hook(self, "__getnewargs_ex__")
        if getnewargs_ex is iTSns._PICKLE_HOOK_MISSING:
            args = iTSns._lookup_pickle_hook(self, "__getnewargs__")()
            kwargs = {}
        else:
            result = getnewargs_ex()
            if not isinstance(result, tuple) or len(result) != 2 or not isinstance(result[1], dict):
                raise TypeError("__getnewargs_ex__ must return a tuple of arguments and a dict of keyword arguments")
            args, kwargs = result
        if not isinstance(args, tuple):
            raise TypeError("pickle constructor arguments must be a tuple")
        cls = type(self)
        if kwargs:
            return __newobj_ex__, (cls, args, kwargs), self.__getstate__(), None, None
        return __newobj__, (cls, *args), self.__getstate__(), None, None

    def _lookup_pickle_hook(self, name: str) -> object:
        # Pickle looks up these special methods on the type, bypassing instance attributes.
        cls = type(self)
        for base in type.__getattribute__(cls, "__mro__"):
            members = type.__getattribute__(base, "__dict__")
            if name in members:
                hook = members[name]
                bind = getattr(type(hook), "__get__", None)
                return bind(hook, self, cls) if bind is not None else hook
        return iTSns._PICKLE_HOOK_MISSING

    @classmethod
    def _resolve_constructor_value(cls, ts: Union[int, float, str], utc: bool) -> tuple[int, bool]:
        if isinstance(ts, iTS):
            return ts * 1_000_000_000, False
        if isinstance(ts, iTSms):
            return ts * 1_000_000, False
        if isinstance(ts, iTSus):
            return ts * 1_000, False
        if isinstance(ts, iTSns):
            return ts, True
        if isinstance(ts, TS):
            return ts.as_nsec(), True
        if isinstance(ts, Integral):
            return ts, False
        if isinstance(ts, Number):
            return round(ts), False
        if isinstance(ts, str):
            if cls.RE_NS_ISO.match(ts):
                return cls.ns_timestamp_from_iso(ts, utc), False

        return cls._parse_iso_to_us_ts(ts, utc=utc) * 1_000, False

    @classmethod
    def now(cls) -> Self:
        tns = time_ns()
        return cls(tns)

    @classmethod
    def from_iso(cls, ts: str, utc: bool = True) -> Self:
        """
        Attention: if timestamp has TZ info, it will ignore the utc parameter
        This method exists because dateutil.parser is too generic and wrongly parses basic ISO date like `20210101`
        It will allow any of ISO-8601 formats, but will not allow any other formats
        """
        if cls is iTSns and _parse_iso_tsns_native is not None:
            parsed = _parse_iso_tsns_native(cls, ts, utc)
            if parsed is not None:
                return parsed
        if len(ts) <= 14:  # has <= seconds precision
            return super().from_iso(ts, utc)
        i = cls.ns_timestamp_from_iso(ts, utc)
        return cls(i)

    def as_nsec(self) -> "iTSns":
        return self

    def isoformat(self, sep="T", timespec="auto") -> str:
        """Format the timestamp as an ISO date and time separated by ``sep``.

        ``auto`` and ``nanoseconds`` emit nine fractional digits and a trailing ``Z``.
        These forms use NumPy's signed 64-bit nanosecond range. Other timespec values
        use the base timestamp formatter.
        """
        # Handle nanosecond precision specially since datetime doesn't support it
        if timespec in ("auto", "nanoseconds"):
            dt = np.datetime64(int(self), "ns")
            s = str(dt)
            if sep != "T":
                s = s.replace("T", sep)
            s = s + "Z"
            return s

        # For other timespec values, use the base class implementation
        return super().isoformat(sep=sep, timespec=timespec)

    def as_usec(self) -> "iTSus":
        """
        Converts to iTSus (integer timestamp in microseconds)
        Note: it will round the timestamp to microseconds
        """
        us, ns = divmod(self, 1_000)
        if ns > 500:
            us += 1
        return iTSus(us)

    def as_dt(self, tz: dt_tzinfo | str = timezone.utc) -> datetime:
        """
        Returns an "aware" datetime object in UTC by default;
        Since the datetime object has a microsecond resolution, we'll convert to iTSus and return it
        """
        return self.as_usec().as_dt(tz)

    def iso_basic(self, sep="-", use_zulu: bool = True) -> str:
        """
        Returns Basic ISO date format with nanosecond precision, like example: 20210101-000000.123456789Z
        When (sep='T',use_zulu=False) produces: 20210101T131121.098321827
        """
        seconds, ns = divmod(self, 1_000_000_000)
        zulu_designator = "Z" if use_zulu else ""
        dt = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=seconds)
        return dt.strftime(f"%Y%m%d{sep}%H%M%S.{ns:09d}{zulu_designator}")
