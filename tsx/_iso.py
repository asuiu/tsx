import re
from datetime import datetime, timedelta, timezone

from ._timestamp_native import _try_parse_ns  # pylint: disable=no-name-in-module
from .ts import EPOCH_DT_UTC, SUBSEC_TS_RE, iTSns

_FRACTIONAL_OFFSET = re.compile(r"([+-])([0-9]{2}(?::?[0-9]{2}){0,2})[.,]([0-9]+)\Z")
_UTC_DATE = re.compile(r"(?:[0-9]{4}(?:[0-9]{2}(?:[0-9]{2})?|-[0-9]{2}(?:-[0-9]{2})?)?|[0-9]{4}(?:W[0-9]{2}[1-7]?|-W[0-9]{2}(?:-[1-7])?))Z\Z")


def _convert_datetime_to_ns(parsed: datetime) -> int:
    if parsed.tzinfo is None:
        seconds = int(parsed.replace(microsecond=0).timestamp())
        return seconds * 1_000_000_000 + parsed.microsecond * 1_000
    delta = parsed - EPOCH_DT_UTC
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


def parse_iso_ns(text: str, *, utc: bool = True) -> int:
    """Return epoch nanoseconds, preserving up to nine period-separated clock fraction digits.

    A comma or a longer clock fraction uses the legacy parser's microsecond precision.
    """
    native = _try_parse_ns(text, utc)
    if native is not None:
        return native
    if len(text) <= 14:
        # Preserve the timezone resolution and avoid scaling datetime.timestamp() as a float.
        return _convert_datetime_to_ns(iTSns._parse_iso_datetime(text, utc))

    offset = _FRACTIONAL_OFFSET.search(text)
    if offset is not None:
        # The legacy expression can read the offset's decimal fraction as a clock fraction.
        try:
            parsed = iTSns._parse_iso_datetime(text, utc=False)
        except ValueError:
            pass
        else:
            if parsed.tzinfo is not None:
                clock = SUBSEC_TS_RE.match(text, endpos=offset.start())
                extra_ns = int(clock[2].ljust(9, "0")) % 1_000 if clock else 0
                if "\0" in text:
                    # The parser can stop at NUL. Distinguish an ignored suffix from a NUL date separator.
                    try:
                        probe = datetime.fromisoformat(text[: offset.start()] + "+00:00:01")
                    except ValueError:
                        probe = None
                    if probe is None or probe.utcoffset() != timedelta(seconds=1):
                        return _convert_datetime_to_ns(parsed) + extra_ns
                # datetime truncates the offset to microseconds and can ignore a subsecond-only offset.
                sign, whole, fraction = offset.groups()
                digits = whole.replace(":", "").ljust(6, "0")
                offset_seconds = int(digits[:2]) * 3_600 + int(digits[2:4]) * 60 + int(digits[4:])
                offset_ns = offset_seconds * 1_000_000_000 + int(fraction[:9].ljust(9, "0"))
                if sign == "-":
                    offset_ns = -offset_ns
                clock_ns = _convert_datetime_to_ns(parsed.replace(tzinfo=timezone.utc))
                return clock_ns + extra_ns - offset_ns

    if SUBSEC_TS_RE.match(text) is None:
        try:
            parsed = iTSns._parse_iso_datetime(text, utc)
        except ValueError:
            pass
        else:
            # Subtract the epoch directly because the UTC calendar date may exceed datetime's range.
            return _convert_datetime_to_ns(parsed)

    return iTSns.ns_timestamp_from_iso(text, utc)


def parse_iso_ns_strict(text: str) -> int:
    """Return epoch nanoseconds for an ISO timestamp with an explicit UTC offset."""
    if str.__contains__(text, "\0"):
        raise ValueError("ISO timestamps must not contain NUL characters")
    native = _try_parse_ns(text, False)
    if native is not None:
        return native
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        if _UTC_DATE.fullmatch(text) is None:
            raise
        return parse_iso_ns(text)
    if parsed.tzinfo is None and _UTC_DATE.fullmatch(text) is None:
        raise ValueError("ISO timestamp requires an explicit UTC offset")
    return parse_iso_ns(text)


def parse_iso_us(text: str, *, utc: bool = True) -> int:
    """Return epoch microseconds rounded down after UTC normalization."""
    return parse_iso_ns(text, utc=utc) // 1_000


def parse_iso_ms(text: str, *, utc: bool = True) -> int:
    """Return epoch milliseconds rounded down after UTC normalization."""
    return parse_iso_ns(text, utc=utc) // 1_000_000


def parse_iso_s(text: str, *, utc: bool = True) -> int:
    """Return epoch seconds rounded down after UTC normalization."""
    return parse_iso_ns(text, utc=utc) // 1_000_000_000
