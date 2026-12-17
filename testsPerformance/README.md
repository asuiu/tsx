Run `.venv/bin/python testsPerformance/test_performance.py` or `.venv/bin/python -m unittest discover -s testsPerformance` with the native extension and test dependencies installed.

`TestPerformance.test_performance` runs the functional suite first. It then measures bisect, formatting, parsing and constructor throughput at one and 30 threads, bulk NumPy conversions against scalar alternatives, and memory for small and large integers. It then measures the API. Where a reference exists, candidate and reference batches are timed alternately in the same process, and the test checks a 50% overhead budget for the integer comparison operators and public ISO parsers. Integer comparisons use plain integers and ISO parsing uses datetime. Bulk conversions and timestamp conversion helpers report their live comparisons for diagnosis. The report shows the reference expression and the percentage difference. Operations without a suitable counterpart report elapsed time only. Sleep cases stub the clock.

Each throughput row shows calls per second for tsx and its live reference, plus the throughput difference. Negative percentages mean lower throughput. Bisect uses a list of plain integers as its reference, comparisons use two plain integers, and constructors call int on the same input type. An exact int input can be returned unchanged by int. ISO diagnostics use datetime. Its formatter emits at most six fractional digits and uses a UTC offset rather than Z, so the nanosecond formatting comparison is a speed reference with different output.

## README benchmarks

Both tables show **peak throughput in millions of operations per second**. 1T means one thread and 30T means 30 threads combined.

### Timestamps

For ISO → Unix, tsx achieved **1.56–2.38×** the throughput of `datetime` on one thread and **1.59–2.37×** on 30 threads.
Against `ciso8601` plus integer conversion, the ratios were **1.44–2.26×** and **17.31–26.06×**, respectively.
For Unix → ISO, tsx achieved **4.43–5.71×** the throughput of `datetime` on one thread and **25.95–32.47×** on 30 threads.

| Operation | Unit | tsx 1T | datetime 1T | ciso8601† 1T | tsx 30T | datetime 30T | ciso8601† 30T |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Unix → ISO     | `iTS` |   14.09 |    3.18 |    3.13 |  180.15 |    5.55 |    2.73 |
|                | `iTSms` |   14.08 |    2.47 |    2.48 |  176.42 |    5.58 |    2.10 |
|                | `iTSns` |   12.49 |    2.39 |    2.37 |  132.64 |    5.11 |    2.00 |
| ISO → Unix     | `iTS` |   17.08 |   10.95 |   11.90 |  172.26 |  108.37 |    9.95 |
|                | `iTSms` |   16.63 |    7.55 |    8.09 |  162.37 |   72.56 |    6.38 |
|                | `iTSns` |   17.83 |    7.48 |    7.89 |  167.21 |   70.67 |    6.42 |
| Object → Unix  | `iTS` |   60.29 |   15.74 |   15.42 |  548.76 |  147.78 |   12.58 |
|                | `iTSms` |   60.16 |    9.44 |    9.86 |  570.78 |   96.11 |    7.98 |
|                | `iTSns` |   59.25 |    9.67 |    9.20 |  589.07 |   91.82 |    7.68 |
| `left < right` | `iTS` |   81.05 |   82.77 |   81.55 |  693.47 |  694.02 |   64.69 |
|                | `iTSms` |   80.94 |   81.48 |   82.94 |  722.16 |  708.15 |   64.87 |
|                | `iTSns` |   80.95 |   83.02 |   79.62 |  694.75 |  695.03 |   66.35 |

† **GIL behavior:** Both timestamp processes started with the GIL disabled. Importing `ciso8601` 2.4.1 enabled it, limiting parallel execution of the parsing loop. Importing `tsx` left
it disabled, so multiple threads could run the loop concurrently. The ciso8601 columns measure `ciso8601.parse_datetime` plus conversion to a Unix integer for **ISO → Unix**. For
the other three operations they show **stdlib `datetime` with the GIL enabled**. `ciso8601` has no ISO formatter.

[Benchmark source](test_performance.py) · [datetime samples](../docs/benchmarks/datetime.csv) · [ciso8601 samples](../docs/benchmarks/ciso8601.csv)

Download the interactive charts for [datetime](../docs/benchmarks/datetime.html) and [ciso8601](../docs/benchmarks/ciso8601.html) and open them in a browser with internet access.

### Calendar dates and time zones

**`TZDate` parsed 24.21 million compact keys per second on one thread and 253.60 million on 30 threads.**
With full IANA names, it parsed 23.55 and 232.94 million dates per second, respectively.
The standalone `TZ.from_code` lookup reached 29.40 million calls per second on one thread and 5.73 million on 30 threads.

| Operation | tsx | Reference | tsx 1T | Ref 1T | tsx 30T | Ref 30T |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| Parse compact (naive) | `Date` | `date` |   13.07 |   25.99 |  130.55 |  271.84 |
| Parse compact (naive) | `NaiveDate` | `date` |   13.26 |   25.99 |  127.76 |  271.84 |
| Parse extended (naive) | `Date` | `date` |   13.45 |   25.97 |  124.64 |  252.57 |
| Parse extended (naive) | `NaiveDate` | `date` |   13.40 |   25.97 |  129.76 |  252.57 |
| Format compact (naive) | `Date` | `date` |   28.19 |    7.54 |  284.84 |   82.41 |
| Format extended (naive) | `Date` | `date` |    9.60 |   10.08 |   92.87 |  113.68 |
| Parse compact (zoned) | `Date` | `date+ZoneInfo` |   12.59 |   10.25 |  133.19 |   32.01 |
| Parse compact (zoned) | `TZDate` | `date+ZoneInfo` |   24.21 |   10.25 |  253.60 |   32.01 |
| Parse extended (zoned) | `Date` | `date+ZoneInfo` |   12.61 |    7.35 |  123.60 |    0.94 |
| Parse extended (zoned) | `TZDate` | `date+ZoneInfo` |   23.55 |    7.35 |  232.94 |    0.94 |
| Format compact (zoned) | `Date` | `date+ZoneInfo` |   41.98 |    6.62 |  424.01 |   44.56 |
| Format extended (zoned) | `Date` | `date+ZoneInfo` |   42.60 |    6.86 |  402.80 |   41.89 |
| Look up code | `TZ` | `dict` |   12.20 |   53.52 |   54.05 |   35.30 |
| Look up code | `TZ.from_code` | `dict` |   29.40 |   53.52 |    5.73 |   35.30 |

Each worker cycles through 32 valid dates starting on 1 February 2024, including leap day. Zoned inputs rotate through eight zones. The date run keeps the GIL disabled.
The warm-up includes the first lookup of each zone's transition rules. The parser stores skipped-day information per zone and does not cache parsed dates.
If an application replaces tzdata or changes `TZPATH` at runtime, call `ZoneInfo.clear_cache()` and then `TZDate.clear_cache()` between batches.

Compact and extended inputs represent the same day. For example, `20240331` and `2024-03-31` have no zone.
The zoned forms `20240331RO` and `2024-03-31[Europe/Bucharest]` also identify the time zone.

- **Parsing.** `Date` selects the result type from the text. The other constructors take a known type. The reference calls `datetime.date.fromisoformat` on the date portion.
  For zoned text it returns a pair of the date and a `ZoneInfo` object, using a prebuilt code lookup for compact text and `ZoneInfo(name)` for extended text.
  The reference assumes valid syntax and skips the check for days that a time zone omitted. The compact lookup covers the eight test zones.
- **Formatting.** tsx calls `value.compact()` or `str(value)` on prebuilt dates. The reference uses `date.isoformat()` and removes the hyphens for compact output. For zoned dates it appends the short code from a prebuilt mapping
  or the zone name in brackets.
- **Code lookup.** The reference reads the same `TZ` member from a dictionary of all 450 short codes. The loop queries the eight codes used in the date cases.

[Date and time zone samples](../docs/benchmarks/dates.csv)

### Methodology and reproduction

Run from the repository root on free-threaded CPython with `PYTHON_GIL` unset. Each benchmark starts a fresh process. The second command installs ciso8601 only in the temporary benchmark environment. Do not force `-X gil=0`: that would override the interpreter's default response to importing the extension.

```bash
uv run --locked --python 3.15t python testsPerformance/test_performance.py TestPerformance.test_timestamp_throughput > datetime-local.csv
uv run --locked --python 3.15t --with ciso8601==2.4.1 python -c 'from testsPerformance.test_performance import timestamp_benchmark; timestamp_benchmark(True)' > ciso8601-local.csv
uv run --locked --python 3.15t python -m unittest testsPerformance.test_performance.TestPerformance.test_date_throughput > dates-local.csv
```

The published run used a local tsx working tree with the new date APIs. Its package metadata still read 0.4.1. The measurements apply to this checkout. The host ran Linux, CPython 3.15.2t and an Intel Core Ultra 9 275HX with 24 logical CPUs available. The [first process](../docs/benchmarks/datetime.csv) alternates tsx and datetime, with the GIL disabled. The [second process](../docs/benchmarks/ciso8601.csv) starts with the GIL disabled and records it enabled after importing ciso8601 2.4.1. Only the ISO → Unix row times `ciso8601.parse_datetime`. The remaining rows measure datetime operations in that process. Both charts use the same tsx samples from the first process.

Each timestamp worker prepares 32 UTC timestamps one second apart. The inputs for each unit have matching precision:

| Class | Unix integer unit | Example input and expected output |
| --- | --- | --- |
| `iTS` | seconds | `2024-01-02T03:04:00Z` |
| `iTSms` | milliseconds | `2024-01-02T03:04:00.123Z` |
| `iTSns` | nanoseconds | `2024-01-02T03:04:00.123456Z` |

Nanosecond counts are multiples of 1,000 because datetime stores at most six fractional digits. The benchmark checks the result of every operation before timing.

- **ISO → Unix:** construct the corresponding tsx integer subclass, or call the bound `datetime.fromisoformat` or `ciso8601.parse_datetime` function and convert its return value to an exact integer in that unit. The reference subtracts the epoch using `timezone.utc` and combines days, seconds and microseconds without floats. This measures the complete conversion, not parser-only speed.
- **Unix → ISO:** construct the tsx object and call `isoformat()` (with `timespec="microseconds"` for `iTSns`). The reference calls `datetime.fromtimestamp` with integer seconds, restores any fractional part from `divmod`, removes the timezone and appends `Z`. All implementations emit identical strings for each unit.
- **Object → Unix:** call `int(value)` or use the same epoch arithmetic on prebuilt datetime objects.
- **Comparison:** evaluate `left < right` on prebuilt pairs in the same unit. The datetime pairs share a UTC timezone.

Workers warm up, synchronize at a barrier and run batches of 256 operations for at least 0.6 seconds. Aggregate throughput divides total completed operations by elapsed wall time through the last worker. The date benchmark also reports each peak against the published peak on stderr when the GIL state matches. Each chart divides the highest of six tsx rates by the highest of six reference rates for the same unit, operation and thread count. Results include Python loop overhead. Bars start at 1× on a logarithmic axis, so 0.5× and 2× extend equally far in opposite directions.

To regenerate both SVGs and interactive HTML files, place the two CSVs in `docs/benchmarks/` as `datetime.csv` and `ciso8601.csv`, then run `uv run docs/benchmarks/render.py` with Chrome available to Kaleido.
