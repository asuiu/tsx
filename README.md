# tsx

**T**ime **S**tamp e**X**tensions for Python

[![Build Status](https://github.com/asuiu/tsx/actions/workflows/python-package.yml/badge.svg?branch=master)](https://github.com/asuiu/tsx/actions/workflows/python-package.yml)

**The fastest ISO 8601 ↔ Unix timestamp conversion in single & multi-threaded Python, ahead of `datetime` and `ciso8601` [(reproducible benchmarks)](#benchmarks).**

`tsx` provides Unix timestamps in seconds, milliseconds, microseconds and nanoseconds. It parses and formats ISO 8601 timestamps and supports timezone conversion and calendar
arithmetic. For high throughput, integer timestamp construction, common ISO parsing, formatting and comparisons run in compiled C++ extensions through the Python C
API. [MIT license](https://github.com/asuiu/tsx/blob/master/LICENSE)

## Installation

```bash
pip install tsx
```

Parsing and formatting work without NumPy. Install `tsx[numpy]` for NumPy array conversions:

```bash
pip install 'tsx[numpy]'
```

The release workflow targets CPython 3.12 through 3.15 and the free-threaded 3.14 and 3.15 builds. It also builds Linux x86-64 `manylinux_2_28` wheels for PyPy 3.12 and GraalPy
3.12 and 3.13.

The NumPy extra requires a NumPy distribution compatible with your interpreter. The PyPy 8.1 wheel is tested without NumPy because NumPy does not provide wheels for that ABI.

| Platform | Architectures | Wheel coverage                        |
|----------|---------------|---------------------------------------|
| Linux    | x86-64, ARM64 | `manylinux_2_28` and `musllinux_1_2`  |
| macOS    | x86-64, ARM64 | Separate wheels for each architecture |
| Windows  | x86-64, ARM64 | Windows ARM64 starts at CPython 3.13  |

tsx requires both native extensions. Install a wheel that matches your interpreter and platform. If a wheel is unavailable, pip can build the source distribution with a C++
compiler, headers for your interpreter, and the build dependencies in `pyproject.toml`. Use `pip install --only-binary=:all: tsx` to skip source builds. For a Python-only
installation, use `pip install 'tsx<0.4.0'`.

## Benchmarks

On the 30-thread run below, `iTSns` formatted Unix nanoseconds as ISO text at **19.34×** the throughput of the measured stdlib implementation and parsed ISO text to Unix nanoseconds at **24.01×**. Ordering two existing timestamps was slightly faster with `datetime`.

The benchmark measures four operations: format a Unix nanosecond integer as ISO text, parse ISO text to a nanosecond count, extract that count from an existing timestamp as a plain `int`, and compare two existing timestamps.

![Throughput relative to datetime on 1 and 30 threads.](docs/benchmarks/datetime.svg)

**Million operations per second**, median of six samples per cell. Parentheses show the ratio to `datetime` at the same thread count.

| Operation | Threads | datetime | iTSus | iTSns |
| --- | ---: | ---: | ---: | ---: |
| Integer Unix ns → ISO text | 1 | 2.24 | 10.07 (4.49×) | 11.12 (4.96×) |
|  | 30 | 3.22 | 55.94 (17.39×) | 62.20 (19.34×) |
| ISO text → integer Unix ns | 1 | 3.00 | 10.63 (3.55×) | 15.79 (5.27×) |
|  | 30 | 3.24 | 52.93 (16.33×) | 77.83 (24.01×) |
| Existing timestamp → plain Unix ns int | 1 | 8.84 | 30.65 (3.47×) | 55.62 (6.29×) |
|  | 30 | 45.97 | 154.35 (3.36×) | 276.03 (6.00×) |
| `left < right` | 1 | 73.88 | 74.45 (1.01×) | 73.31 (0.99×) |
|  | 30 | 338.74 | 333.90 (0.99×) | 332.05 (0.98×) |

The stdlib formatting path splits Unix nanoseconds into integer seconds and a remainder, calls `datetime.fromtimestamp(seconds, timezone.utc)`, restores microseconds and emits the same UTC text with a trailing `Z`.

Measured on an Intel Core Ultra 9 275HX running Linux with tsx 0.4.1 and CPython 3.15.2t, GIL disabled. The process had 24 logical CPUs available. The 30-thread figures are aggregate throughput. All inputs have six fractional digits and an explicit UTC offset. Parsing with `iTSns(text)` returns an `int` subclass whose value is already Unix nanoseconds. The separate extraction row measures `int(value)` for a prebuilt `iTSns`, `int(value) * 1000` for `iTSus`, and exact integer arithmetic on the difference from the UTC epoch for datetime. Inputs are microsecond-aligned so every implementation can produce identical text.

[Interactive Plotly chart](docs/benchmarks/datetime.html) (download and open in a browser with internet access) · [Raw samples](docs/benchmarks/datetime.csv) · [Benchmark source: `datetime_throughput()`](testsPerformance/test_performance.py) · [Reproduce these measurements](testsPerformance/README.md#readme-comparison-with-datetime)

To reproduce just the chart measurements on free-threaded Python, run:

```bash
uv run --locked --python 3.15t python -X gil=0 testsPerformance/test_performance.py TestPerformance.test_timestamp_throughput
```

## Usage

#### Parse ISO timestamps as integers

```python
from tsx import parse_iso_ms, parse_iso_ns, parse_iso_s, parse_iso_us

text = "1970-01-01T01:00:00.123456789+01:00"
assert parse_iso_ns(text) == 123_456_789
assert parse_iso_us(text) == 123_456
assert parse_iso_ms(text) == 123
assert parse_iso_s(text) == 0
```

Each function returns a Python `int` in the named unit. An explicit offset determines the instant. For timestamps without an offset, the default `utc=True` interprets the input as
UTC. Pass `utc=False` to interpret a timestamp without an offset in the system's local timezone. The microsecond, millisecond, and second functions round down after UTC
normalization, including for negative timestamps.

A clock fraction written with a period and up to nine digits retains nanosecond precision on supported timestamps. Accepted comma-separated clock fractions and clock fractions
longer than nine digits use the legacy microsecond precision. The integer parsers apply accepted fractional UTC offsets to nanosecond precision, truncating offset fractions beyond
nine digits.

#### Require an explicit UTC offset

`parse_iso_ns_strict(text)` returns Unix nanoseconds as a Python `int`. The input must include `Z` or a signed numeric UTC offset. Invalid strings and timestamps without an offset
raise `ValueError`. The precision rules are the same as for `parse_iso_ns`. A valid date and offset can produce a value outside the signed 64-bit nanosecond range.

```python
from tsx import parse_iso_ns_strict

assert parse_iso_ns_strict("1970-01-01T00:00:00.123456789Z") == 123_456_789
assert parse_iso_ns_strict("1970-01-01T01:00:00.123456789+01:00") == 123_456_789
```

The C++ parser handles common ISO forms directly, including `iTSns.from_iso()`. The installed package also retains compatibility parsing for additional forms.

### Floating-point timestamps

`TS` subclasses `float` and stores seconds since the Unix epoch. Use the integer timestamp classes when you need exact values in a fixed
unit. [API quick reference](https://github.com/asuiu/tsx/blob/master/LLM-README.md)

The `TSMsec` is the same `TS` with the only difference that its constructor by default expects millisecond precision, i.e. number
of milliseconds since epoch, while internally it stores a float number of seconds since Epoch.

```text
TS(ts: Union[int, float, str, datetime, date], prec: Literal["s", "ms", "us", "ns"] = "s")

TSMsec(ts: Union[int, float, str, datetime, date], prec: Literal["s", "ms"] = "ms")
```

- `prec` - is precision of the `ts` argument.
    - If `prec=="s"` - the `ts` argument will be interpreted as nr of seconds since epoch,
    - If `prec=="ms"` - the `ts` argument will be interpreted as nr of milliseconds since epoch

#### Example

```python
ts = TS(ts="1519855200.123856", prec="s")

ts == 1519855200.123856
ts.as_iso == '2018-02-28T22:00:00.123856Z'
ts.as_iso_tz(pytz.timezone("Europe/Bucharest")) == '2018-03-01T00:00:00.123856+02:00'

TS("2018-02-28T22:00:00.123Z")
TS("2018-02-28T22:00:00.123")

TS("2018-02-28T22:00:00.123+00:00")
```

```python
ts = TS(1234567890.123)

ts.as_sec() == 1234567890
ts.as_ms == 1234567890123
ts.as_file_date == '20090213'
ts.as_file_ts == '20090213-233130'
```

## Classes

### `TS`

The TS class, a subclass of float, represents Unix timestamps in seconds. It includes additional methods for timestamp manipulation and formatting.

#### Key Methods and Properties

- `now_dt()`: Returns the current datetime in UTC.
- `now_ms()`, now_us, now_ns: Returns the current timestamp in various precisions.
- `now()`: Returns the current TS instance.
- `from_iso()`: Parses an ISO string to a TS instance.
- `timestamp()`: Returns the timestamp as a TS instance.
- `as_iso`, `as_iso_date`, `as_iso_date_basic`, `as_iso_tz()`, `as_iso_basic`: Various ISO format representations.
- `as_file_ts` and `as_file_date`: File-friendly timestamp formats.
- `as_sec()`, `as_ms`, `to_sec()`: Conversions to integer timestamps. The `as_ms` property is deprecated.
- `floor()` and `ceil()`: Methods for flooring and ceiling the timestamp.
- `weekday()` and `isoweekday()`: Methods to get the day of the week.
- *Arithmetic Operations*: Overloaded methods for arithmetic, including support for datetime.timedelta and calendar deltas via dTS (months/years).

#### now_dt

- **Description**: Returns the current datetime in UTC.
- **Example**:
  ```python
  from datetime import timezone

  current_dt = TS.now_dt()
  assert current_dt.tzinfo == timezone.utc
  ```

#### now

- **Description**: Returns the current timestamp in seconds.
- **Example**:
  ```python
  current_ts = TS.now()
  assert type(current_ts) is TS
  ```

#### now_ms

- **Description**: Returns the current timestamp in milliseconds.
- **Example**:
  ```python
  current_ts = TS.now_ms()
  assert type(current_ts) is iTSms
  ```

#### now_us

- **Description**: Returns the current timestamp in microseconds.
- **Example**:
  ```python
  current_ts = TS.now_us()
  assert type(current_ts) is iTSus
  ```

#### now_ns

- **Description**: Returns the current timestamp in nanoseconds.
- **Example**:
  ```python
  current_ts = TS.now_ns()
  assert type(current_ts) is iTSns
  ```

#### from_iso

- **Description**: Parses an ISO string to a TS instance.
- **Example**:
  ```python
  ts = TS.from_iso("2021-10-15T12:00:00.123456Z")
  ts == TS(1634299200.123456) == 1634299200.123456
  ```

#### timestamp

- **Description**: Returns the timestamp as a TS instance.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  assert ts.timestamp() is ts
  ```

#### as_iso

- **Description**: Returns the timestamp as an ISO string.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.as_iso == '2021-10-15T10:40:00.123456Z'
  ```

#### as_iso_date

- **Description**: Returns the timestamp as an ISO date string.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.as_iso_date == '2021-10-15'
  ```

#### as_iso_date_basic

- **Description**: Returns the timestamp as an ISO date string in basic format.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.as_iso_date_basic == '20211015'
  ```

#### as_iso_tz

- **Description**: Returns the timestamp as an ISO string with timezone.
    - **Parameters**:
        - `tz: str|tzinfo`: The timezone to use.
    - **Example**:
      ```python
      ts = TS(1634294400.123456)
      ts.as_iso_tz(pytz.timezone("Europe/Bucharest")) == '2021-10-15T13:40:00.123456+03:00'
      ```

#### as_iso_basic

- **Description**: Returns the timestamp as an ISO string in basic format.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.as_iso_basic == '20211015-104000'
  ```

#### as_file_ts

- **Description**: Returns the timestamp as a file-friendly timestamp string.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.as_file_ts == '20211015-104000'
  ```

#### as_file_date

- **Description**: Returns the timestamp as a file-friendly date string.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.as_file_date == '20211015'
  ```

#### as_sec

- **Description**: Returns the timestamp as an `iTS` in seconds.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.as_sec() == iTS(1634294400) == 1634294400
  ```

#### as_ms

- **Description**: Returns the timestamp as an `iTSms` in milliseconds.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.as_ms == iTSms(1634294400123) == 1634294400123
  ```

#### to_sec

- **Description**: Returns the timestamp as an `iTS` in seconds.
- **Example**:
  ```python
  ts = TS(1634294400.123456)
  ts.to_sec() == iTS(1634294400) == 1634294400
  ```

#### floor

- **Description**: Rounds down to a multiple of the requested unit.
    - **Parameters**:
        - `unit: int|float`: the unit in seconds, rounded to the nearest millisecond
- **Example**:
  ```python
  ts = TS(1634294413.123456)
  ts.floor(100) == TS(1634294400.0) == 1634294400.0

  ts.floor(0.025) == TS(1634294413.1) == 1634294413.1
  ```

#### ceil

- **Description**: Rounds up to a multiple of the requested unit.
    - **Parameters**:
        - `unit: int|float`: the unit in seconds, rounded to the nearest millisecond
    - **Example**:
      ```python
      ts = TS(1634294413.123456)
      ts.ceil(100) == TS(1634294500.0) == 1634294500.0

      ts.ceil(0.025) == TS(1634294413.125) == 1634294413.125
      ```

#### weekday

- **Description**: Return the day of the week as an integer, where Monday is 0 and Sunday is 6. See also isoweekday().
    - **Parameters**:
        - `utc: bool = True`: Whether to use UTC or local time.
    - **Example**:
      ```python
      ts = TS(1634294400.123456)
      ts.weekday() == 4
      ```

- **Description**: Return the day of the week as an integer, where Monday is 1 and Sunday is 7. See also weekday().
    - **Parameters**:
        - `utc: bool = True`: Whether to use UTC or local time.
    - **Example**:
      ```python
      ts = TS(1634294400.123456)
      ts.isoweekday() == 5
      ```

#### Arithmetic Operations

- **Description**: Overloaded methods for arithmetic including datetime.timedelta and dTS support.
    - **Parameters**:
        - `other: Union[int, float, datetime.timedelta, dTS]`
    - **Examples**:
      ```python
      from datetime import timedelta
      from tsx.ts import dTS

      ts = TS(1634294400.123456)
      ts + 100                          # add seconds
      ts + timedelta(milliseconds=250)  # add timedelta
      ts + dTS("2M")                    # add 2 calendar months
      ```

### `TSMsec`

The TSMsec class, a subclass of float, and it's used as a factory class to instantiate TS from milliseconds precision.

After instantiation, the TSMsec instance is identical to TS instance, and it includes all the same methods and properties.

### `iTS`

`iTS` is an `int` subclass that stores Unix seconds. The integer timestamp classes share the formatting, timezone conversion and arithmetic methods of `BaseTS`. Their `timestamp()`
method returns a `TS` in seconds.

### `iTSms`

`iTSms` is an `int` subclass that stores Unix milliseconds.

### `iTSus`

`iTSus` is an `int` subclass that stores Unix microseconds.

### `iTSns`

`iTSns` is an `int` subclass that stores Unix nanoseconds. Its default ISO format includes nine fractional digits and a trailing `Z`. The resolution of `datetime.timedelta`
operands is one microsecond.

`iTSns` accepts arbitrary Python integers as nanosecond counts. The native ISO parser and nanosecond formatter support calendar years 0000 through 9999, including
`0000-01-01T00:00:00.999999999Z` and `9999-12-31T23:59:59.999999999Z`. The same range applies to `iTSns.iso_basic()`. Year zero requires UTC or an explicit UTC offset. Python
`datetime` cannot represent year zero. Calendar operations can reject values outside their date range. For compatibility, `-(2**63)` formats as `NaTZ` with the default nanosecond
formatter. Export to NumPy `int64` still checks the signed 64-bit range.

All six comparison operators raise `TypeError` for timestamps in different units. Convert explicitly to a common unit first. Integer timestamp operators accept Python integers
(including subclasses) as raw counts in their own unit and reject other plain numeric types. A foreign left operand can implement its own comparison without calling the timestamp
operator. Integer timestamp hashes match the corresponding `int`. `TS` stores seconds, like `iTS`, and uses exact numeric equality. Sets and dictionaries can raise `TypeError` when
different units have the same raw hash. Other mixed-unit entries can coexist in the same collection. `TSInterval` compares integer nanoseconds using the existing timestamp
conversions, so its interval operations accept timestamps in different units. `TS` retains its existing microsecond rounding and `iTSns` retains individual nanoseconds; bounds that
become equal after conversion raise `ValueError`.

```python
ms = iTSms(1_000)
assert ms == 1_000
assert hash(ms) == hash(1_000)
assert len({ms, 1_000}) == 1
assert ms.as_nsec() == iTSns(1_000_000_000)
```

For integer timestamps, `isoformat` requires a single ASCII separator. `iso_basic` and `iso_date` accept an empty or single ASCII separator other than `%` or NUL, and `use_zulu`
must be a `bool`. Invalid types raise `TypeError`; invalid separator values raise `ValueError`. Date-only formats and basic formats other than `iTSns.iso_basic()` support years
1000 through 9999.

All four integer timestamp classes use native C++ constructors and provide native `from_iso()`, `isoformat()` and `iso_basic()` methods. They accept arbitrary Python integers in
their respective units. Use the timestamp constructor or `from_int()` for raw counts. Calling `int.__new__` directly with a timestamp class raises
`TypeError`. [Python methods](https://github.com/asuiu/tsx/blob/master/tsx/ts.py) · [Native constructor and ISO methods](https://github.com/asuiu/tsx/blob/master/tsx/_timestamp_native.cpp)

The `iTSns` constructor reads NumPy `int64` scalars and ordinary `int` subclasses as raw nanosecond counts. For unit conversion, pass an instance of one integer timestamp class to
another class's constructor. Registering a foreign numeric type as a virtual subclass of a timestamp class does not change its unit on the native path.

Each class provides `from_int(value)` for a raw count in that class's unit, `from_str(text, utc=True)` for the constructor's text parsing rules, and `from_int64(value)` for a NumPy
signed 64-bit scalar. `from_int` treats an integer timestamp argument as a raw count. For example, `iTSns.from_int(iTS(2))` stores two nanoseconds, while `iTSns(iTS(2))` stores two
seconds.

For large conversions between NumPy and any integer timestamp class, install `tsx[numpy]` and pass the whole array or iterable.

```python
import numpy as np
from tsx import iTSns

values = np.array([1_700_000_000_000_000_000, 1_700_000_000_000_000_001], dtype=np.int64)
first = iTSns.from_int64(values[0])
timestamps = iTSns.from_int64_array(values)  # list[iTSns]
restored = iTSns.to_int64_array(timestamps)  # writable ndarray with dtype=int64
assert np.array_equal(restored, values)
```

`from_int64_array` takes a one-dimensional signed 64-bit array in the selected class's unit. Strided and byte-swapped arrays work, with a copy when needed. Fill or filter masked
arrays explicitly before converting, and keep the source and its backing memory unchanged during conversion. `to_int64_array` accepts raw integer counts, including objects with
`__index__`, and raises `OverflowError` on values outside the signed 64-bit range. Both methods preserve the full signed 64-bit range.

```python
import pickle

from tsx import iTSns

value = iTSns("1970-01-01T01:00:00.123456789+01:00")
assert type(value) is iTSns and isinstance(value, int)
assert int(value) == 123_456_789
assert value.isoformat() == "1970-01-01T00:00:00.123456789Z"
assert value.as_usec() == 123_457

shifted = value + 1
assert type(shifted) is iTSns and shifted == 123_456_790

restored = pickle.loads(pickle.dumps(value, protocol=5))
assert type(restored) is iTSns and restored == value
```

#### Integer timestamp instance metadata

Exact `iTS`, `iTSms`, `iTSus` and `iTSns` instances have a compact layout without an instance dictionary. Assigning an arbitrary attribute raises `AttributeError`, and
`vars(value)` raises `TypeError`. Store metadata alongside the timestamp. `iTS`, `iTSms`, `iTSus` and `iTSns` are final: subclassing any of them raises `TypeError`.

```python
from tsx import iTSns

value = iTSns(123_456_789)
try:
    value.source = "meter"
except AttributeError:
    print("The timestamp has no writable source attribute")
else:
    raise AssertionError("Unexpected writable attribute")

try:
    vars(value)
except TypeError:
    print("The timestamp has no instance dictionary")
else:
    raise AssertionError("Unexpected instance dictionary")
```

New pickles written with protocols 0–5 preserve the exact type and value. Historical integer timestamp pickles written with protocol 0 or 1 can call `int.__new__` during loading and raise `TypeError`. Historical pickles with arbitrary instance attributes can also fail to load into the compact types. To migrate them, read them with the version that wrote them and export the timestamp values and metadata separately.

### `dTS`

`dTS` is an immutable duration with both fixed and calendar components. It supports the existing compact/scalar interface, Python `timedelta`, and timedelta-style keyword arguments
extended with integer `months` and `years`:

```python
from datetime import timedelta
from tsx.ts import dTS

dTS("7d")
dTS(7, unit="d")
dTS(timedelta(days=7, seconds=30))
dTS(weeks=1, hours=2, microseconds=3)
dTS(years=1, months=2)
dTS(months=1, days=2)  # calendar adjustment, then fixed-duration adjustment
```

The positional `delta/unit` form and component keyword form cannot be mixed. Calendar months and years must be integers. All timestamp classes support `timestamp + delta`,
`delta + timestamp`, and `timestamp - delta`, preserving the timestamp class and its native precision.

### Releases

GitHub Actions builds wheels on native x86-64 and ARM64 runners. It installs each wheel into a fresh environment and runs the test suite outside the checkout. The workflow also
rebuilds a wheel from the source distribution and tests the rebuilt native wheel before publishing. On free-threaded CPython the smoke test verifies that importing the installed
package leaves the GIL disabled.

Before the first release through Trusted Publishing, configure the GitHub environment `pypi` to allow version tags matching `v*`. In the PyPI project `tsx`, add a GitHub Actions
Trusted Publisher for owner `asuiu`, repository `tsx`, workflow `python-package.yml`, and environment `pypi`.
See [PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/adding-a-publisher/).

Set the version in `pyproject.toml` and update [CHANGELOG.md](https://github.com/asuiu/tsx/blob/master/CHANGELOG.md). After the changes land on the default branch and pass CI, push
the matching version tag. For version 0.4.1, use `v0.4.1`. A successful tag run publishes the wheels and source distribution to PyPI.

To build a source archive and a wheel locally, run this command from the repository root. uv installs the build tools from `pyproject.toml` using `uv.lock`.

```bash
uv run --locked --only-group build python -m build
```

### Changelog

See the complete release history in [CHANGELOG.md](https://github.com/asuiu/tsx/blob/master/CHANGELOG.md).
