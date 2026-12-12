## API Quick‑Reference (tsx) to be used by LLMs

Use this section as a compact, lossless summary of the public API and semantics.

- Requires Python 3.12 or newer.
- NumPy is optional. Install `tsx[numpy]` to use the NumPy array conversion methods on iTSns.

- Core types
  - TS(float): Unix seconds since Epoch, subclass of float
  - TSMsec(float): TS factory with default prec="ms" during construction
  - iTS(int): integer seconds; iTSms(int): integer milliseconds; iTSus(int): integer microseconds; iTSns(int): integer nanoseconds. All subclass int and BaseTS
  - All timestamp classes share BaseTS helpers (formatting, tz conversions, floor/ceil)
  - Exact iTS, iTSms, iTSus and iTSns instances have no instance dictionary. Arbitrary attribute assignment raises AttributeError and vars() raises TypeError
  - Keep integer timestamp metadata in a separate object; the four integer classes are final

- Construction
  - TS(ts, prec="s", utc=True) where ts ∈ {int|float|str|datetime|date|TS}
    - Strings: ISO‑8601. If string has TZ info, utc arg is ignored. If no TZ: utc=True → treat as UTC; utc=False → treat as local time
    - prec indicates input numeric unit: "s"|"ms"|"us"|"ns"
  - TSMsec(ts, prec="ms") same as TS but default prec="ms"
  - iTS/iTSms/iTSus/iTSns accept numbers/strings/TS/other iTS* and convert to their precision. Their .timestamp() always returns TS

- Now/Time
  - TS.now() → TS; iTS*.now() → respective integer class using time_ns()
  - TS.now_dt() → datetime(tz=UTC)

- Formatting and conversion
  - x.isoformat(sep="T", timespec) → ISO string; TS supports standard timespec; iTSns defaults to nanoseconds with trailing Z
  - iTSns accepts arbitrary Python integers. Native nanosecond parsing and formatting support years 0000 through 9999; values outside the calendar range raise ValueError on formatting. The value -(2**63) formats as NaTZ for compatibility
  - x.as_iso, x.as_iso_date, x.as_iso_date_basic, x.as_iso_tz(tzinfo|"Area/City"), x.as_iso_basic
  - x.as_sec()->iTS; x.as_msec()->iTSms; x.as_usec()->iTSus; x.as_nsec()->iTSns. The deprecated TS.as_ms property exists for backward compatibility.
  - x.as_dt(tz=UTC) returns aware datetime; x.as_local_dt() returns aware local datetime

- Arithmetic (return types preserve class of left operand)
  - +/‑ with numbers:
    - TS: number interpreted in seconds
    - iTS*: number interpreted in that class’s unit (sec, ms, us, ns)
  - +/‑ with datetime.timedelta (supported for TS and all iTS*):
    - TS: adds td.total_seconds() (float)
    - iTS*: adds round(td.total_seconds()*UNITS_IN_SEC). Rounding uses Python round() (banker’s rounding)
  - +/‑ with dTS (calendar delta): months/years/weeks/days/hours/minutes/seconds/ms/us/ns; months/years applied via relativedelta while keeping time‑of‑day remainder; computed internally at ns granularity
  - TS‑TS and iTS*‑iTS* produce same class with appropriate difference semantics

- Intervals
  - TSInterval normalizes bounds to integer nanoseconds using timestamp conversions. TS retains its existing microsecond rounding; iTSns retains individual nanoseconds. Bounds equal after conversion raise ValueError

- Floor/Ceil
  - TS.floor(unit_s: float)->TS, TS.ceil(unit_s: float)->TS; unit must be multiple of 1ms (checked via rounding to ms)
  - iTS*.floor(unit)->same class; unit in the class’s integral units

- Parsing
  - TS.from_iso(s, utc=True) like constructor but explicit. BaseTS.ns_timestamp_from_iso(s, utc) handles 7‑9 fractional digits; iTSns also parses basic/extended ISO with 7‑9 decimals
  - iTS, iTSms, iTSus and iTSns are final. Subclassing raises TypeError. All four use native C++ constructors and implement from_iso, isoformat and iso_basic in C++
  - All four expose from_int(value), from_str(text, utc=True), from_int64(value), from_int64_array(values) and to_int64_array(values). Integer and NumPy builders use raw counts in the selected class's unit. NumPy conversion requires tsx[numpy]
  - The Python parser uses datetime.fromisoformat with python‑dateutil for supported fallback forms
  - parse_iso_ns/us/ms/s(text, *, utc=True) return plain ints. The coarser functions floor after UTC normalization
  - parse_iso_ns_strict(text: str) -> int returns Unix nanoseconds and requires Z or a signed numeric UTC offset. Missing offsets raise ValueError
  - Dot-separated time fractions of up to nine digits retain nanoseconds on supported inputs. Accepted comma-separated or longer time fractions use microsecond precision
  - The parse_iso_* functions apply accepted fractional UTC offsets to nanosecond precision, truncating offset fractions beyond nine digits

- Timezones
  - An explicit offset or Z determines the instant. Offsetless input uses UTC by default
  - With utc=False, the scalar parsers interpret offsetless input in the system's local timezone
  - With utc=False, the timestamp classes apply their existing timezone rules. Some forms passed to iTSns.from_iso still resolve as UTC

- Serialization
  - New pickles with protocols 0–5 preserve type and value with the mandatory native extensions
  - Historical integer timestamp pickles using protocols 0 or 1 can raise TypeError when loading calls int.__new__ directly. Historical pickles carrying arbitrary attributes can also fail with the compact types

- Pydantic
  - Pydantic v1: __get_validators__; v2: __get_pydantic_core_schema__ using pydantic‑core

- Constants (exported)
  - FIRST_MONDAY_TS, DAY_SEC, DAY_MSEC, WEEK_SEC

- Edge/Notes
  - TS.as_dt handles very large years (>2038) without overflow
  - timedelta has microsecond resolution; iTSns arithmetic with timedelta is limited by that resolution and float precision
  - iTSns.isoformat defaults to nanoseconds and appends Z
