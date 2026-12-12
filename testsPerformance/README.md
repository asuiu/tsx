Run `.venv/bin/python testsPerformance/test_performance.py` or `.venv/bin/python -m unittest discover -s testsPerformance` with the native extension and test dependencies installed.

The functional suite runs first. Each performance run then measures bisect, formatting, parsing and constructor throughput at one and 30 threads, bulk NumPy conversions against scalar alternatives, and memory for small and large integers. It then measures the API. Where a reference exists, candidate and reference batches are timed alternately in the same process, and the test checks a 50% overhead budget for the integer comparison operators and public ISO parsers. Integer comparisons use plain integers and ISO parsing uses datetime. Bulk conversions and timestamp conversion helpers report their live comparisons for diagnosis. The report shows the reference expression and the percentage difference. Operations without a suitable counterpart report elapsed time only. Sleep cases stub the clock.

Each throughput row shows calls per second for tsx and its live reference, plus the throughput difference. Negative percentages mean lower throughput. Bisect uses a list of plain integers as its reference, comparisons use two plain integers, and constructors call int on the same input type. An exact int input can be returned unchanged by int. ISO diagnostics use datetime. Its formatter emits at most six fractional digits and uses a UTC offset rather than Z, so the nanosecond formatting comparison is a speed reference with different output.

### README comparison with datetime

The published run used tsx 0.4.1 (commit `e31fcd1`), Ubuntu 26.04 x86-64, CPython 3.15.2t with the GIL disabled, and an Intel Core Ultra 9 275HX with 24 logical CPUs available. Each worker builds 32 UTC-aware values one second apart, with the same microsecond fraction and its own fixed-offset timezone. Inputs and pools are prepared outside the timed interval. The operations are:

- Parse the same six-digit ISO strings and obtain a Python integer in Unix nanoseconds. For datetime, subtract the UTC epoch and compute `(delta.days * 86400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1_000`. For tsx, use `iTSns(text)` directly (an `int` subclass), or `int(iTSus(text)) * 1000`. The integer arithmetic avoids floating-point rounding; datetime input precision is microseconds.
- Format the same plain integers (Unix nanoseconds) as UTC strings with six fractional digits and a trailing `Z`. The inputs are exact multiples of 1,000 ns. The stdlib path uses `seconds, nanos = divmod(ns, 1_000_000_000)` followed by `datetime.fromtimestamp(seconds, timezone.utc).replace(tzinfo=None, microsecond=nanos // 1000).isoformat() + "Z"`. tsx uses `iTSus(ns // 1000).isoformat()` or `iTSns(ns).isoformat(timespec="microseconds")`. Each worker checks every formatted string against the expected ISO text before timing.
- Extract Unix nanoseconds from prebuilt objects. For `iTSns`, time `int(value)`. For `iTSus`, time `int(value) * 1000`. For datetime, time subtraction of the epoch and the same exact nanosecond calculation as in the parsing case. Both parsing and extraction are checked against the expected integer counts before timing.
- Compare prebuilt objects of the same type using `left < right`. Each batch has 16 true and 16 false outcomes. The datetime pairs use the same timezone object within each worker.

Workers warm up, synchronize at a barrier and run batches of 256 operations for at least 0.6 seconds. Aggregate throughput divides total completed operations by elapsed wall time through the last worker. Each operation runs sequentially for each implementation, with six samples and balanced implementation order. The chart divides each implementation’s median by the corresponding datetime median. These figures include Python loop overhead and describe this workload and machine.

The full suite includes these cases. To reproduce just the README measurements from the repository root:

```bash
uv run --locked --python 3.15t python -X gil=0 testsPerformance/test_performance.py TestPerformance.test_timestamp_throughput > datetime-local.csv
```

The [published CSV](../docs/benchmarks/datetime.csv) is a snapshot for the figures. Performance checks continue to use live references. To regenerate the SVG and interactive HTML from that CSV, run `uv run docs/benchmarks/render.py` with Chrome available to Kaleido.
