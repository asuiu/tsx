import re
from datetime import datetime

from aicodesign import ai_draft

from .ts import EPOCH_DT_UTC, SUBSEC_TS_RE, iTSns

_FRACTIONAL_OFFSET = re.compile(r"[+-][0-9]{2}(?::?[0-9]{2}){0,2}[.,][0-9]+\Z")


@ai_draft("gpt-6.2-sol", show_warning=False)
def _convert_datetime_to_ns(parsed: datetime) -> int:
    if parsed.tzinfo is None:
        seconds = int(parsed.replace(microsecond=0).timestamp())
        return seconds * 1_000_000_000 + parsed.microsecond * 1_000
    delta = parsed - EPOCH_DT_UTC
    return (delta.days * 86_400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000


@ai_draft("gpt-6.2-sol", show_warning=False)
def parse_iso_ns(text: str, *, utc: bool = True) -> int:
    """Return exact epoch nanoseconds using iTSns.from_iso timezone semantics."""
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
                return _convert_datetime_to_ns(parsed) + extra_ns

    return iTSns.ns_timestamp_from_iso(text, utc)


@ai_draft("gpt-6.2-sol", show_warning=False)
def parse_iso_us(text: str, *, utc: bool = True) -> int:
    """Return epoch microseconds rounded down after UTC normalization."""
    return parse_iso_ns(text, utc=utc) // 1_000


@ai_draft("gpt-6.2-sol", show_warning=False)
def parse_iso_ms(text: str, *, utc: bool = True) -> int:
    """Return epoch milliseconds rounded down after UTC normalization."""
    return parse_iso_ns(text, utc=utc) // 1_000_000


@ai_draft("gpt-6.2-sol", show_warning=False)
def parse_iso_s(text: str, *, utc: bool = True) -> int:
    """Return epoch seconds rounded down after UTC normalization."""
    return parse_iso_ns(text, utc=utc) // 1_000_000_000
