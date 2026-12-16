"""Read the same installed TZif data as ZoneInfo for native calendar validation."""

from datetime import date
from importlib import import_module
from struct import error as StructError
from zoneinfo import ZoneInfoNotFoundError

_DAY = 86_400
_EPOCH = date(1970, 1, 1).toordinal()


def load_skipped_days(name: str) -> tuple[int, ...] | None:
    """Return absent local dates as YYYYMMDD, or None to request per-day validation."""
    try:
        from zoneinfo import _common, _tzpath

        path = _tzpath.find_tzfile(name)
        with open(path, "rb") if path else _common.load_tzdata(name) as source:
            indices, transitions, offsets, is_dst, _, tail = _common.load_data(source)

        # Recurring rules extend beyond the last explicit transition.
        if tail:
            parser = import_module("zoneinfo._zoneinfo")
            rule = parser._parse_tz_str(tail.decode())
            if isinstance(rule, parser._TZStr):
                if abs(rule.dst_diff) >= _DAY:
                    return None
            elif not isinstance(rule, parser._ttinfo):
                return None

        # ZoneInfo uses the first non-DST offset before the first transition.
        before = offsets[is_dst.index(0)]
        skipped: list[int] = []
        for instant, index in zip(transitions, indices, strict=True):
            after = offsets[index]
            if after - before >= _DAY:
                # The gap [instant + before, instant + after) must cover midnight to midnight.
                first_day = (instant + before + _DAY - 1) // _DAY
                for day in range(first_day, (instant + after) // _DAY):
                    local = date.fromordinal(_EPOCH + day)
                    skipped.append(local.year * 10000 + local.month * 100 + local.day)
            before = after
        return tuple(skipped)
    except (ImportError, AttributeError, OSError, ZoneInfoNotFoundError, ValueError, TypeError, IndexError, OverflowError, StructError, AssertionError):
        return None
