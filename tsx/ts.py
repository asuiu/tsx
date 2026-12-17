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
from collections.abc import Iterable
from datetime import UTC, date, datetime, time, timedelta, timezone
from datetime import tzinfo as dt_tzinfo
from functools import total_ordering
from inspect import Parameter, Signature
from numbers import Integral, Number, Real
from operator import index
from time import time_ns
from types import ModuleType
from typing import TYPE_CHECKING, Any, Literal, Optional, Self, SupportsIndex, Tuple, Type, Union, cast, final, override
from zoneinfo import ZoneInfo

try:
    from pydantic_core.core_schema import general_plain_validator_function as pydantic_general_plain_validator_function
except ImportError:

    def __func_raising(*args, **kwargs):
        raise ImportError("pydantic V2 is not installed")

    pydantic_general_plain_validator_function = __func_raising

import pytz
from dateutil import parser as date_util_parser
from dateutil.relativedelta import relativedelta

if TYPE_CHECKING:
    import numpy as np
    from numpy.typing import NDArray

from ._iso_native import _format_iso, _format_iso_basic, _format_iso_date, _format_iso_utc, _parse_rounded_units  # pylint: disable=no-name-in-module
from ._timestamp_native import (  # pylint: disable=no-name-in-module
    _configure_conversion,
    _from_int64_buffer,
    _from_int64_scalar,
    _pack_int64,
    _reconstruct_timestamp,
    _TimestampConstructor,
    _TimestampConstructorMs,
    _TimestampConstructorS,
    _TimestampConstructorUs,
)
from .dates import NaiveDate, TZDate
from .tz import TZ, _resolve_tz


def _expand_zone_code(tz: str) -> ZoneInfo | str:
    if isinstance(tz, TZ):
        return tz.zone
    # Preserve pytz semantics for existing names, including codes such as GB and NZ.
    if "/" not in tz and tz not in pytz.all_timezones_set:
        try:
            return TZ.from_code(tz).zone  # pylint: disable=not-callable
        except ValueError:
            pass
    return tz


def _timestamp_zone(tz: str) -> dt_tzinfo:
    zone = _expand_zone_code(tz)
    return pytz.timezone(zone) if isinstance(zone, str) else zone


def _localize(naive: datetime, tz: dt_tzinfo | str) -> datetime:
    if tz is None:
        raise TypeError("tzinfo cannot be None")
    if isinstance(tz, str):
        tz = _expand_zone_code(tz)
        if isinstance(tz, str):
            return pytz.timezone(tz).localize(naive)
    return naive.replace(tzinfo=tz)


def _native_method[F](signature: F) -> F:
    """Expose a source signature and install the matching C++ descriptor directly.

    Runs once at class definition, including for classmethods. Looking in __dict__
    preserves the original descriptor without binding it to the native base class.
    """
    function = signature.__func__ if isinstance(signature, classmethod) else signature
    return cast(F, _TimestampConstructor.__dict__[function.__name__])


_INTEGER_TIMESTAMP_SIGNATURE = Signature(
    (Parameter("ts", Parameter.POSITIONAL_OR_KEYWORD, annotation=int | float | str), Parameter("utc", Parameter.POSITIONAL_OR_KEYWORD, default=True, annotation=bool))
)

DEFAULT_ISO_PARSER = datetime.fromisoformat

FIRST_MONDAY_TS = 345600
DAY_SEC = 24 * 3600
DAY_MSEC = DAY_SEC * 1000
DAY_NSEC = DAY_SEC * 1_000_000_000
WEEK_SEC = 7 * DAY_SEC
SECONDS_PER_DAY = 86400
AVG_DAYS_PER_YEAR = 365.25  # Average considering leap years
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


def _check_timestamp_comparison(left: "BaseTS", right: object) -> None:
    if isinstance(right, BaseTS):
        left_unit = left.NANOS_PER_UNIT if isinstance(left, iBaseTS) else 1_000_000_000
        right_unit = right.NANOS_PER_UNIT if isinstance(right, iBaseTS) else 1_000_000_000
        if left_unit != right_unit:
            raise TypeError("cannot compare timestamps in different units; convert to a common unit first")
    elif isinstance(left, iBaseTS) and not isinstance(right, int):
        raise TypeError(f"cannot compare {type(left).__name__} with {type(right).__name__}")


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
        naive_dt = datetime(y, m, d, hh, mm, ss, total_us)
        dt = _localize(naive_dt, tzinfo)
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

    def _local_date(self, tz: dt_tzinfo) -> date:
        # Keep the last fractional second before midnight on its original day, including before 1970.
        seconds = int(self) // self.UNITS_IN_SEC if isinstance(self, iBaseTS) else math.floor(self.timestamp())
        return (EPOCH_DT_UTC + timedelta(seconds=seconds)).astimezone(tz).date()

    def as_date(self, tz: dt_tzinfo | str = UTC) -> NaiveDate:
        """Return the calendar date in the requested zone, discarding the zone."""
        if isinstance(tz, str):
            tz = _expand_zone_code(tz)
            if isinstance(tz, str):
                tz = ZoneInfo(tz)
        day = self._local_date(tz)
        return NaiveDate(day.year, day.month, day.day)

    def as_tz_date(self, tz: TZ | str | ZoneInfo) -> TZDate:
        """Return the zoned calendar day containing this instant."""
        zone = _resolve_tz(tz)
        day = self._local_date(zone.zone)
        return TZDate.from_date(day, zone)

    def as_dt(self, tz: dt_tzinfo | str = timezone.utc) -> datetime:
        """
        Returns an "aware" datetime object in UTC by default
        """
        ts = float(self.timestamp())
        try:
            if isinstance(tz, str):
                tz = _timestamp_zone(tz)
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

    def __eq__(self, other: object, /) -> bool:
        if type(other) is not type(self) and type(other) is not float and type(other) is not int:
            _check_timestamp_comparison(self, other)
        return float.__eq__(self, other)

    def __ne__(self, other: object, /) -> bool:
        if type(other) is not type(self) and type(other) is not float and type(other) is not int:
            _check_timestamp_comparison(self, other)
        return float.__ne__(self, other)

    def __lt__(self, other: object, /) -> bool:
        if type(other) is not type(self) and type(other) is not float and type(other) is not int:
            _check_timestamp_comparison(self, other)
        return float.__lt__(self, other)

    def __le__(self, other: object, /) -> bool:
        if type(other) is not type(self) and type(other) is not float and type(other) is not int:
            _check_timestamp_comparison(self, other)
        return float.__le__(self, other)

    def __gt__(self, other: object, /) -> bool:
        if type(other) is not type(self) and type(other) is not float and type(other) is not int:
            _check_timestamp_comparison(self, other)
        return float.__gt__(self, other)

    def __ge__(self, other: object, /) -> bool:
        if type(other) is not type(self) and type(other) is not float and type(other) is not int:
            _check_timestamp_comparison(self, other)
        return float.__ge__(self, other)

    __hash__ = float.__hash__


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
        if self._start.as_nsec() >= self._end.as_nsec():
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
        return self._start.as_nsec() <= ts.as_nsec() <= self._end.as_nsec()

    def __contains__(self, ts: BaseTS) -> bool:
        """Enable `in` checks for timestamps inside the interval."""
        return self.contains(ts)

    def contains_exclusive(self, ts: BaseTS) -> bool:
        """
        Check if a timestamp is within this interval (exclusive on both ends).

        :param ts: Timestamp to check
        :return: True if timestamp is strictly within the interval
        """
        return self._start.as_nsec() < ts.as_nsec() < self._end.as_nsec()

    def overlaps(self, other: "TSInterval") -> bool:
        """
        Check if this interval overlaps with another interval.

        :param other: Another TSInterval to check against
        :return: True if intervals overlap
        """
        return self._start.as_nsec() < other._end.as_nsec() and self._end.as_nsec() > other._start.as_nsec()

    def overlaps_inclusive(self, other: "TSInterval") -> bool:
        """
        Check if intervals overlap or touch (inclusive boundaries).

        :param other: Another TSInterval to check against
        :return: True if intervals overlap or touch
        """
        return self._start.as_nsec() <= other._end.as_nsec() and self._end.as_nsec() >= other._start.as_nsec()

    def intersection(self, other: "TSInterval") -> Optional["TSInterval"]:
        """
        Get the intersection of this interval with another interval.

        :param other: Another TSInterval to intersect with
        :return: New TSInterval representing the intersection, or None if no overlap
        """
        if not self.overlaps(other):
            return None
        start_intersect = max(self._start, other._start, key=lambda bound: bound.as_nsec())
        end_intersect = min(self._end, other._end, key=lambda bound: bound.as_nsec())
        return TSInterval(start_intersect, end_intersect)

    def union(self, other: "TSInterval") -> Optional["TSInterval"]:
        """
        Get the union of this interval with another interval (only if they overlap or touch).

        :param other: Another TSInterval to union with
        :return: New TSInterval representing the union, or None if intervals don't overlap/touch
        """
        if not self.overlaps_inclusive(other):
            return None
        start_union = min(self._start, other._start, key=lambda bound: bound.as_nsec())
        end_union = max(self._end, other._end, key=lambda bound: bound.as_nsec())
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
        start, end = self._bounds_nsec()
        other_start, other_end = other._bounds_nsec()
        return float((max(start, other_start) - min(end, other_end)) / 1_000_000_000)

    def is_before(self, other: "TSInterval") -> bool:
        """Check if this interval is completely before another interval"""
        return self._end.as_nsec() <= other._start.as_nsec()

    def is_after(self, other: "TSInterval") -> bool:
        """Check if this interval is completely after another interval"""
        return self._start.as_nsec() >= other._end.as_nsec()

    def is_adjacent_to(self, other: "TSInterval") -> bool:
        """Check if intervals are adjacent (touching but not overlapping)"""
        return self._end.as_nsec() == other._start.as_nsec() or other._end.as_nsec() == self._start.as_nsec()

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TSInterval):
            return False
        return self._bounds_nsec() == other._bounds_nsec()

    def __lt__(self, other: "TSInterval") -> bool:
        if not isinstance(other, TSInterval):
            return NotImplemented
        return self._bounds_nsec() < other._bounds_nsec()

    def _bounds_nsec(self) -> tuple[int, int]:
        return int(self._start.as_nsec()), int(self._end.as_nsec())

    def __hash__(self) -> int:
        return hash(self._bounds_nsec())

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

    @classmethod
    def from_int(cls, value: int, /) -> Self:
        """Construct from a raw integer count in this class's unit."""
        if type(value) is int:
            return cls(value)
        if not issubclass(type(value), int):
            raise TypeError("expected an int timestamp count")
        return cls(int(value))

    @classmethod
    def from_str(cls, text: str, /, *, utc: bool = True) -> Self:
        """Parse text using the same rules as the timestamp constructor."""
        if not issubclass(type(text), str):
            raise TypeError("expected timestamp text")
        return cls(text, utc)

    @classmethod
    def from_int64(cls, value: "np.int64 | np.longlong", /) -> Self:
        """Construct from a NumPy signed 64-bit scalar in this class's unit."""
        timestamp = _from_int64_scalar(cls, value)
        if timestamp is not None:
            return timestamp
        np = cls._import_numpy()
        if type(value) is not np.int64 and type(value) is not np.longlong:
            raise TypeError("expected a signed NumPy int64 scalar")
        return cls(index(value))

    @staticmethod
    def _import_numpy() -> ModuleType:
        try:
            import numpy
        except ModuleNotFoundError as e:
            if e.name != "numpy":
                raise
            raise ModuleNotFoundError("NumPy conversion requires NumPy. Install tsx[numpy].", name="numpy") from e
        return numpy

    @classmethod
    def from_int64_array(cls, values: "NDArray[np.int64]") -> list[Self]:
        """Convert a one-dimensional signed int64 array of counts in this class's unit.

        Requires NumPy (``tsx[numpy]``). Strided and byte-swapped arrays are supported.
        Keep the source array and any views into its memory unchanged during conversion.
        """
        np = cls._import_numpy()
        if not isinstance(values, np.ndarray) or isinstance(values, np.ma.MaskedArray):
            raise TypeError("expected a NumPy array without a mask")
        # Strip subclass overrides before validating the buffer we will read.
        array = np.asarray(values)
        if array.ndim != 1:
            raise ValueError("expected a one-dimensional array")
        if array.dtype.kind != "i" or array.dtype.itemsize != 8:
            raise TypeError("expected a signed int64 array")
        return _from_int64_buffer(cls, np.ascontiguousarray(array, dtype=np.int64))

    @staticmethod
    def to_int64_array(values: Iterable[SupportsIndex]) -> "NDArray[np.int64]":
        """Pack raw integer counts into a writable, native-endian int64 array.

        Requires NumPy (``tsx[numpy]``). Values must be integers or implement __index__.
        Out-of-range values raise OverflowError. The result has its own backing storage.
        """
        np = iBaseTS._import_numpy()
        return np.frombuffer(_pack_int64(values), dtype=np.int64)

    def __reduce__(self) -> tuple[object, ...]:
        return _reconstruct_timestamp, (type(self), int(self))

    def __reduce_ex__(self, protocol: SupportsIndex, /) -> tuple[object, ...]:
        index(protocol)
        return self.__reduce__()

    @override
    @classmethod
    def from_parts(
        cls, y: int, m: int = 1, d: int = 1, hh: int = 0, mm: int = 0, ss: int = 0, ms: int = 0, us: int = 0, ns: int = 0, tzinfo: dt_tzinfo | str = timezone.utc
    ) -> Self:
        naive_dt = datetime(y, m, d, hh, mm, ss, 0)
        dt = _localize(naive_dt, tzinfo)

        i = round(dt.timestamp()) * cls.UNITS_IN_SEC

        i += (ms * cls.UNITS_IN_MS) + (us * cls.UNITS_IN_US) + ns * cls.UNITS_IN_NS
        return cls(i)

    @classmethod
    def now(cls) -> Self:
        return cls(round(time_ns() / cls.NANOS_PER_UNIT))

    def isoformat(self, sep: str = "T", timespec: str = "auto") -> str:
        """Format the integer timestamp using its native precision."""
        formatted = _format_iso(self, self._ISO_FRACTION_DIGITS, sep, timespec)
        if formatted is not None:
            return formatted
        return BaseTS.isoformat(self, sep, timespec)

    iso = isoformat

    def iso_date(self, sep: str = "-", use_zulu: bool = False) -> str:
        """Return the date in ISO format."""
        formatted = _format_iso_date(self, self._ISO_FRACTION_DIGITS, sep, use_zulu)
        if formatted is not None:
            return formatted
        return BaseTS.iso_date(self, sep, use_zulu)

    def iso_tz(self, tz: dt_tzinfo | str) -> str:
        """Return ISO format in the requested timezone."""
        if tz is timezone.utc:
            formatted = _format_iso_utc(self, self._ISO_FRACTION_DIGITS)
            if formatted is not None:
                return formatted
        return BaseTS.iso_tz(self, tz)

    def iso_basic(self, sep: str = "-", use_zulu: bool = False) -> str:
        """Return basic ISO format with second precision."""
        formatted = _format_iso_basic(self, self._ISO_FRACTION_DIGITS, sep, use_zulu)
        if formatted is not None:
            return formatted
        return BaseTS.iso_basic(self, sep, use_zulu)

    @classmethod
    def from_iso(cls, ts: str, utc: bool = True) -> Self:
        """
        Attention: if timestamp has TZ info, it will ignore the utc parameter
        This method exists because dateutil.parser is too generic and wrongly parses basic ISO date like `20210101`
        It will allow any of ISO-8601 formats, but will not allow any other formats
        """
        parsed = _parse_rounded_units(ts, utc, cls._ISO_FRACTION_DIGITS)
        if parsed is not None:
            return int.__new__(cls, parsed)
        float_val = cls.timestamp_from_iso(ts, utc)
        return cls(float_val * cls.UNITS_IN_SEC)

    def timestamp(self) -> "TS":
        return float.__new__(TS, float(self) / self.UNITS_IN_SEC)

    def floor(self, unit: int) -> Self:
        """
        Returns the timestamp floored to the specified unit.

        :param unit: the unit in is expressed in timeunits of the same precision as the class, i.e. for iTSms it's ms, and for TS it's sec
        """
        assert (type(unit) is int or isinstance(unit, Integral)) and unit > 0, f"Invalid unit for flooring. It should be multiple of nanoseconds: {unit}"
        floored_int = (self // unit) * unit
        return type(self)(floored_int)

    def ceil(self, unit: int) -> Self:
        """
        Returns the timestamp ceiled to the specified unit
        :param unit: the unit to ceil in seconds
        """
        assert (type(unit) is int or isinstance(unit, Integral)) and unit > 0, f"Invalid unit for ceiling. It should be multiple of nanoseconds: {unit}"
        ceiled_int = -(-self // unit) * unit  # this performs a ceiling division
        return type(self)(ceiled_int)

    @override
    def as_nsec(self) -> "iTSns":
        return iTSns(self * self.NANOS_PER_UNIT)

    def __int__(self) -> int:
        return round(self)

    @classmethod
    def _from_nsec(cls, ts_ns: int) -> Self:
        """Convert nanoseconds to this class' precision with exact half-even rounding."""
        nanos_per_unit = cls.NANOS_PER_UNIT
        quotient, remainder = divmod(ts_ns, nanos_per_unit)
        doubled_remainder = remainder * 2
        if doubled_remainder > nanos_per_unit or (doubled_remainder == nanos_per_unit and quotient % 2):
            quotient += 1
        return cls(quotient)

    def __add__(self, x: int | Number | dTS | timedelta | Self, /) -> Self:
        if type(x) is not int:
            if isinstance(x, dTS):
                return type(self)._from_nsec(x._add(int(self.as_nsec())))
            if isinstance(x, timedelta):
                delta_units = round(x.total_seconds() * self.UNITS_IN_SEC)
                return type(self)(int(self) + delta_units)
        return type(self)(int(self) + x)

    def __radd__(self, x: int | Number | dTS | timedelta | Self, /) -> Self:
        if type(x) is not int:
            if isinstance(x, dTS):
                return self.__add__(x)
            if isinstance(x, timedelta):
                delta_units = round(x.total_seconds() * self.UNITS_IN_SEC)
                return type(self)(delta_units + int(self))
        return type(self)(x + int(self))

    def __sub__(self, x: int | Number | dTS | timedelta | Self, /) -> Self:
        if type(x) is not int:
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

    def __eq__(self, other: object, /) -> bool:
        if type(other) is not int and type(other) is not type(self):
            _check_timestamp_comparison(self, other)
        return int.__eq__(self, other)

    def __ne__(self, other: object, /) -> bool:
        if type(other) is not int and type(other) is not type(self):
            _check_timestamp_comparison(self, other)
        return int.__ne__(self, other)

    def __lt__(self, other: object, /) -> bool:
        if type(other) is not int and type(other) is not type(self):
            _check_timestamp_comparison(self, other)
        return int.__lt__(self, other)

    def __le__(self, other: object, /) -> bool:
        if type(other) is not int and type(other) is not type(self):
            _check_timestamp_comparison(self, other)
        return int.__le__(self, other)

    def __gt__(self, other: object, /) -> bool:
        if type(other) is not int and type(other) is not type(self):
            _check_timestamp_comparison(self, other)
        return int.__gt__(self, other)

    def __ge__(self, other: object, /) -> bool:
        if type(other) is not int and type(other) is not type(self):
            _check_timestamp_comparison(self, other)
        return int.__ge__(self, other)

    __hash__ = int.__hash__


@final
class iTS(_TimestampConstructorS, iBaseTS):
    """
    Represents Unix timestamp in seconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.
    This class is a subclass of int, so it can be used as an int, but it also has some extra methods.
    """

    __slots__ = ()
    __signature__ = _INTEGER_TIMESTAMP_SIGNATURE

    def __init_subclass__(cls, **kwargs: Any) -> None:
        raise TypeError("iTS is final and cannot be subclassed")

    UNITS_IN_SEC: int = 1
    UNITS_IN_MS = UNITS_IN_SEC // 1_000
    UNITS_IN_US = UNITS_IN_SEC // 1_000_000
    UNITS_IN_NS = UNITS_IN_SEC // 1_000_000_000
    NANOS_PER_UNIT = 1_000_000_000 // UNITS_IN_SEC

    PREC_STR: str = "s"
    _ISO_FRACTION_DIGITS = 0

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
        if tz is timezone.utc:
            return datetime.fromtimestamp(self, tz=timezone.utc)
        if isinstance(tz, str):
            tz = _timestamp_zone(tz)
        assert isinstance(tz, dt_tzinfo)
        utc_dt = datetime.fromtimestamp(int(self), tz=timezone.utc)
        if tz != timezone.utc:
            utc_dt = utc_dt.astimezone(tz)
        return utc_dt


@final
class iTSms(_TimestampConstructorMs, iBaseTS):
    """
    Represents Unix timestamp in milliseconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.
    This class is a subclass of int, so it can be used as an int, but it also has some extra methods.
    """

    __slots__ = ()
    __signature__ = _INTEGER_TIMESTAMP_SIGNATURE

    def __init_subclass__(cls, **kwargs: Any) -> None:
        raise TypeError("iTSms is final and cannot be subclassed")

    UNITS_IN_SEC: int = 1_000
    UNITS_IN_MS = UNITS_IN_SEC // 1_000
    UNITS_IN_US = UNITS_IN_SEC // 1_000_000
    UNITS_IN_NS = UNITS_IN_SEC // 1_000_000_000
    NANOS_PER_UNIT = 1_000_000_000 // UNITS_IN_SEC

    PREC_STR: str = "ms"
    _ISO_FRACTION_DIGITS = 3

    def as_msec(self) -> "iTSms":
        return self

    def as_dt(self, tz: dt_tzinfo | str = timezone.utc) -> datetime:
        """
        Returns an "aware" datetime object in UTC by default
        """
        utc_dt = EPOCH_DT_UTC + timedelta(milliseconds=self)
        if tz is timezone.utc:
            return utc_dt
        if isinstance(tz, str):
            tz = _timestamp_zone(tz)
        assert isinstance(tz, dt_tzinfo)
        return utc_dt.astimezone(tz)

    def _get_auto_timespec(self) -> str:
        """
        For millisecond precision timestamps, 'auto' should default to milliseconds.
        """
        return "milliseconds"


@final
class iTSus(_TimestampConstructorUs, iBaseTS):
    """
    Represents Unix timestamp in microseconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.
    This class is a subclass of int, so it can be used as an int, but it also has some extra methods.
    """

    __slots__ = ()
    __signature__ = _INTEGER_TIMESTAMP_SIGNATURE

    def __init_subclass__(cls, **kwargs: Any) -> None:
        raise TypeError("iTSus is final and cannot be subclassed")

    UNITS_IN_SEC = 1_000_000
    UNITS_IN_MS = UNITS_IN_SEC // 1_000
    UNITS_IN_US = UNITS_IN_SEC // 1_000_000
    UNITS_IN_NS = UNITS_IN_SEC // 1_000_000_000
    NANOS_PER_UNIT = 1_000_000_000 // UNITS_IN_SEC

    PREC_STR = "us"
    _ISO_FRACTION_DIGITS = 6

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
        utc_dt = EPOCH_DT_UTC + timedelta(microseconds=self)
        if tz is timezone.utc:
            return utc_dt
        if isinstance(tz, str):
            tz = _timestamp_zone(tz)
        assert isinstance(tz, dt_tzinfo)
        return utc_dt.astimezone(tz)


@final
class iTSns(_TimestampConstructor, iBaseTS):
    """
    Represents Unix timestamp in nanoseconds since Epoch, by default in UTC.
    It can use local time-zone if utc=False is specified at construction.
    This class is a subclass of int, so it can be used as an int, but it also has some extra methods.
    """

    __slots__ = ()
    __signature__ = _INTEGER_TIMESTAMP_SIGNATURE

    UNITS_IN_SEC = 1_000_000_000
    UNITS_IN_MS = UNITS_IN_SEC // 1_000
    UNITS_IN_US = UNITS_IN_SEC // 1_000_000
    UNITS_IN_NS = UNITS_IN_SEC // 1_000_000_000
    NANOS_PER_UNIT = 1_000_000_000 // UNITS_IN_SEC

    PREC_STR = "ns"
    _ISO_FRACTION_DIGITS = 9
    RE_NS_ISO = re.compile(r".+\d\.\d{7,9}([^0-9].*)?$")

    def __init_subclass__(cls, **kwargs: Any) -> None:
        raise TypeError("iTSns is final and cannot be subclassed")

    @classmethod
    def now(cls) -> Self:
        tns = time_ns()
        return cls(tns)

    @_native_method
    @classmethod
    def from_iso(cls, ts: str, utc: bool = True) -> Self:
        """Parse an ISO timestamp into Unix nanoseconds."""
        ...

    def timestamp(self) -> "TS":
        return float.__new__(TS, float(self) / 1_000_000_000)

    def as_nsec(self) -> "iTSns":
        return self

    @_native_method
    def isoformat(self, sep: str = "T", timespec: str = "auto") -> str:
        """Format the timestamp as an ISO date and time separated by ``sep``.

        ``auto`` and ``nanoseconds`` emit nine fractional digits and a trailing ``Z``.
        """
        ...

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
        if tz is timezone.utc:
            microseconds, nanoseconds = divmod(self, 1_000)
            if nanoseconds > 500:
                microseconds += 1
            return EPOCH_DT_UTC + timedelta(microseconds=microseconds)
        return self.as_usec().as_dt(tz)

    @_native_method
    def iso_basic(self, sep: str = "-", use_zulu: bool = True) -> str:
        """Return basic ISO format with nanosecond precision: 20210101-000000.123456789Z.

        sep must contain at most one ASCII character, excluding '%' and NUL.
        use_zulu must be a bool. Implemented by iso_basic in _timestamp_native.cpp.
        """
        ...


# A final timestamp type always binds from_iso to itself. Reuse that binding on every lookup.
for _timestamp_type in (iTS, iTSms, iTSus, iTSns):
    _timestamp_type.from_iso = _timestamp_type.from_iso

_configure_conversion((iTS, iTSms, iTSus, iTSns, TS, Integral, Number, round, BaseTS.isoformat, BaseTS.iso_basic, "T", "-", ("auto", "nanoseconds"), _check_timestamp_comparison))
