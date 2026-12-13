Run `.venv/bin/python testsPerformance/test_performance.py` or `.venv/bin/python -m unittest discover -s testsPerformance` with the native extension and test dependencies installed.

The functional suite runs first. Each performance run then measures bisect, formatting, parsing and constructor throughput at one and 30 threads, bulk NumPy conversions against scalar alternatives, and memory for small and large integers. It then measures the API. Where a reference exists, candidate and reference batches are timed alternately in the same process, and the test checks a 50% overhead budget for the integer comparison operators and public ISO parsers. Integer comparisons use plain integers and ISO parsing uses datetime. Bulk conversions and timestamp conversion helpers report their live comparisons for diagnosis. The report shows the reference expression and the percentage difference. Operations without a suitable counterpart report elapsed time only. Sleep cases stub the clock.

Each throughput row shows calls per second for tsx and its live reference, plus the throughput difference. Negative percentages mean lower throughput. Bisect uses a list of plain integers as its reference, comparisons use two plain integers, and constructors call int on the same input type. An exact int input can be returned unchanged by int. ISO diagnostics use datetime. Its formatter emits at most six fractional digits and uses a UTC offset rather than Z, so the nanosecond formatting comparison is a speed reference with different output.

## README benchmarks

On one thread, tsx converted ISO to Unix at **1.60–2.45×** the peak throughput of `datetime` and formatted Unix integers as ISO at **4.54–5.89×**. With 30 threads the ranges were
**1.59–2.38×** and **19.59–23.89×**, respectively.

For ISO → Unix, tsx achieved **1.52–2.35×** the peak throughput of `ciso8601` plus integer conversion on one thread and **9.10–14.10×** on 30 threads.

**Peak throughput in millions of operations per second.** 1T and 30T mean one and 30 threads. Bars extend left of 1× when tsx is slower and right when it is faster.

| Operation      | Unit    | tsx 1T | datetime 1T | ciso8601† 1T | tsx 30T | datetime 30T | ciso8601† 30T |
|----------------|---------|-------:|------------:|-------------:|--------:|-------------:|--------------:|
| Unix → ISO     | `iTS`   |  13.19 |        2.91 |         2.74 | 77.23 |         3.31 |          2.48 |
|                | `iTSms` |  13.11 |        2.23 |         2.22 | 77.30 |         3.24 |          2.05 |
|                | `iTSns` |  11.59 |        2.13 |         2.07 | 64.29 |         3.28 | 2.02 |
| ISO → Unix     | `iTS`   |  16.15 | 10.10 |        10.65 |   78.38 | 49.37 | 8.61 |
|                | `iTSms` |  15.44 |         7.00 |          6.72 | 76.57 | 33.85 | 5.94 |
|                | `iTSns` |  16.36 |        6.68 |          6.96 | 83.58 | 35.06 | 5.93 |
| Object → Unix  | `iTS`   |  54.57 |       14.82 |        13.93 | 276.09 | 75.01 |         12.62 |
|                | `iTSms` |  56.23 |        8.99 | 8.97 | 268.10 | 46.38 | 6.98 |
|                | `iTSns` |  55.61 | 9.17 |         8.54 | 262.56 | 43.84 | 6.39 |
| `left < right` | `iTS`   |  76.67 |       75.81 | 62.97 | 337.99 | 344.93 | 61.73 |
|                | `iTSms` |  75.76 | 76.51 | 72.15 | 338.13 | 342.14 | 59.67 |
|                | `iTSns` |  76.38 |        75.11 | 69.69 | 333.23 | 338.22 | 65.00 |

† **GIL behavior:** Both processes started with the GIL disabled. Importing `ciso8601` 2.4.1 enabled it, limiting parallel execution of the parsing loop. Importing `tsx` 0.4.1 left
it disabled, so multiple threads could run the loop concurrently. The ciso8601 columns measure `ciso8601.parse_datetime` plus conversion to a Unix integer for **ISO → Unix**. For
the other three operations they show **stdlib `datetime` with the GIL enabled**. `ciso8601` has no ISO formatter.

[Benchmark source](test_performance.py) · [datetime samples](../docs/benchmarks/datetime.csv) · [ciso8601 samples](../docs/benchmarks/ciso8601.csv)

Download the interactive charts for [datetime](../docs/benchmarks/datetime.html) and [ciso8601](../docs/benchmarks/ciso8601.html) and open them in a browser with internet access.

### Methodology and reproduction

Run from the repository root on free-threaded CPython with `PYTHON_GIL` unset. Each benchmark starts a fresh process. The second command installs ciso8601 only in the temporary benchmark environment. Do not force `-X gil=0`: that would override the interpreter's default response to importing the extension.

```bash
uv run --locked --python 3.15t python testsPerformance/test_performance.py TestPerformance.test_timestamp_throughput > datetime-local.csv
uv run --locked --python 3.15t --with ciso8601==2.4.1 python -c 'from testsPerformance.test_performance import timestamp_benchmark; timestamp_benchmark(True)' > ciso8601-local.csv
```

The published run used tsx 0.4.1 on Linux, CPython 3.15.2t and an Intel Core Ultra 9 275HX with 24 logical CPUs available. The [first process](../docs/benchmarks/datetime.csv) alternates tsx and datetime, with the GIL disabled. The [second process](../docs/benchmarks/ciso8601.csv) starts with the GIL disabled and records it enabled after importing ciso8601 2.4.1. Only the ISO → Unix row times `ciso8601.parse_datetime`. The remaining rows measure datetime operations in that process. Both charts use the same tsx samples from the first process.

Each worker prepares 32 UTC timestamps one second apart. The inputs for each unit have matching precision:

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

Workers warm up, synchronize at a barrier and run batches of 256 operations for at least 0.6 seconds. Aggregate throughput divides total completed operations by elapsed wall time through the last worker. Each chart divides the highest of six tsx rates by the highest of six reference rates for the same unit, operation and thread count. Results include Python loop overhead. Bars start at 1× on a logarithmic axis, so 0.5× and 2× extend equally far in opposite directions.

To regenerate both SVGs and interactive HTML files, place the two CSVs in `docs/benchmarks/` as `datetime.csv` and `ciso8601.csv`, then run `uv run docs/benchmarks/render.py` with Chrome available to Kaleido.
