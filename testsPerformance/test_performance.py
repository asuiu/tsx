"""Run functional tests, measure the exported class API, then validate every budget."""

import bisect
import csv
import gc
import inspect
import statistics
import subprocess
import sys
import timeit
import tracemalloc
import unittest
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from threading import Barrier
from time import perf_counter
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import tsx  # noqa: E402
from tsx.ts import dTS  # noqa: E402

ARGS = {
    "as_tz_date": "zone",
    "iso_tz": "utc",
    "as_iso_tz": "utc",
    "floor": "10",
    "ceil": "10",
    "from_parts": "2024, 1, 2",
    "from_parts_utc": "2024, 1, 2",
    "from_year": "2024",
    "from_int": "raw",
    "from_int64": "scalar",
    "from_int64_array": "array",
    "to_int64_array": "array",
    **dict.fromkeys(("from_iso", "from_str", "ns_timestamp_from_iso", "timestamp_from_iso"), "text"),
    **dict.fromkeys(("contains", "contains_exclusive", "split"), "mid"),
    **dict.fromkeys(("overlaps", "overlaps_inclusive", "intersection", "union", "gap_to", "is_before", "is_after", "is_adjacent_to"), "peer"),
    "shift": "1",
    "expand": "1",
    "shrink": "1",
    "advance": "delta",
    "sleep": "delta",
    "wait_and_execute_ns": "0, noop",
    "set_ns": "1",
    **dict.fromkeys(("advance_ns", "advance_us", "advance_ms", "advance_s", "sleep_ns", "sleep_us", "sleep_ms", "sleep_s"), "1"),
}
OPS = {"__lt__": "<", "__le__": "<=", "__eq__": "==", "__ne__": "!=", "__gt__": ">", "__ge__": ">="}


def cases() -> Iterator[tuple[str, str, dict[str, object], str | None]]:
    import numpy as np

    for name in tsx.__all__:
        cls = getattr(tsx, name)
        if not inspect.isclass(cls):
            continue
        if cls is tsx.TZ:
            env = {"cls": cls, "a": tsx.TZ.RO}
            for method, expr in {
                "constructor": 'cls("RO")',
                "from_code": 'cls.from_code("RO")',
                "from_iana": 'cls.from_iana("Europe/Bucharest")',
                "from_cldr": 'cls.from_cldr("robuh")',
                "for_country": 'cls.for_country("RO")',
            }.items():
                yield f"{name}.{method}", expr, env, None
            for field in ("code", "iana_name", "country_code", "zone", "cldr_id", "description", "aliases", "since"):
                yield f"{name}.{field}", f"a.{field}", env, None
            continue
        if issubclass(cls, tsx.Date):
            key = "20240229" if cls is tsx.NaiveDate else "20240229RO"
            sample = cls(key)  # pylint: disable=not-callable
            env = {"cls": cls, "a": sample, "key": key, "text": str(sample), "zone": tsx.TZ.RO, "day": sample.date}
            for method, expr in {"constructor": "cls(text)", "parse": "cls.parse(text)", "from_key": "cls.from_key(key)", "today": "cls.today(zone)", "str": "str(a)"}.items():
                yield f"{name}.{method}", expr, env, None
            for field in ("date", "tz", "compact()", "to_key()", "next()", "previous()"):
                yield f"{name}.{field.removesuffix('()')}", f"a.{field}", env, None
            if cls is tsx.NaiveDate:
                yield "NaiveDate.in_tz", "a.in_tz(zone)", env, None
            elif cls is tsx.TZDate:
                yield "TZDate.from_date", "cls.from_date(day, zone)", env, None
                for field in ("zone", "year", "month", "day", "start", "end", "duration"):
                    yield f"TZDate.{field}", f"a.{field}", env, None
            continue
        provider = issubclass(cls, tsx.iTSBaseProvider)
        interval = cls is tsx.TSInterval
        raw = 1700000000
        mid = tsx.TS(15)
        bounds = tsx.TS(10), tsx.TS(20)
        a = cls() if provider else cls(*bounds) if interval else cls(raw)  # pylint: disable=not-callable
        peer = cls(tsx.TS(12), tsx.TS(23)) if interval else None if provider else cls(raw + 1)  # pylint: disable=not-callable
        env = dict(
            cls=cls,
            a=a,
            b=peer,
            peer=peer,
            mid=mid,
            bounds=bounds,
            raw=raw,
            j=raw + 1,
            utc=timezone.utc,
            zone=tsx.TZ.RO,
            text="2024-01-02T03:04:05.123456789Z",
            scalar=np.int64(raw),
            array=np.arange(32, dtype=np.int64),
            delta=dTS(seconds=1),
            noop=lambda: None,
        )
        yield (name + ".constructor", "cls()" if provider else "cls(*bounds)" if interval else "cls(raw)", env, None)
        methods = {
            n
            for base in cls.__mro__
            if base.__module__.startswith("tsx")
            for n in vars(base)
            if not n.startswith("_") and (callable(getattr(cls, n)) or isinstance(getattr(cls, n), property))
        }
        for n in sorted(methods):
            expr = "a." + n
            if not isinstance(getattr(cls, n), property):
                target = "cls" if isinstance(inspect.getattr_static(cls, n), (classmethod, staticmethod)) or n == "from_iso" else "a"
                expr = f"{target}.{n}({ARGS.get(n, '')})"
            if provider and n == "now" and cls.now is tsx.iTSBaseProvider.now:
                expr = "try: a.now()\nexcept NotImplementedError: pass"
            if n == "set_ns":
                env = dict(env, a=cls())  # pylint: disable=not-callable
            yield name + "." + n, expr, env, None
        if interval:
            for n, expr in {
                "contains_op": "mid in a",
                "intersection_op": "a & b",
                "union_op": "a | b",
                "rand": "a.__rand__(b)",
                "ror": "a.__ror__(b)",
                "eq": "a == b",
                "lt": "a < b",
                "hash": "hash(a)",
                "repr": "repr(a)",
                "str": "str(a)",
            }.items():
                yield name + "." + n, expr, env, None
        if not provider and not interval:
            for n, op in OPS.items():
                yield (name + "." + n, f"a {op} b", env, f"raw {op} j" if issubclass(cls, int) else None)
            for n, expr in {"int": "int(a)", "hash": "hash(a)", "repr": "repr(a)", "str": "str(a)", "add": "a+1", "sub": "a-1", "radd": "1+a", "rsub": "1-a"}.items():
                yield name + "." + n, expr, env, None
    for unit, divisor in (("ns", 1), ("us", 1000), ("ms", 1000000), ("s", 1000000000)):
        name = f"parse_iso_{unit}"
        env = dict(parse=getattr(tsx, name), text="2024-01-02T03:04:05.123456789Z", divisor=divisor)
        yield name, "parse(text)", env, "iso_to_ns(text) // divisor"
    env = dict(parse=tsx.parse_iso_ns_strict, text="2024-01-02T03:04:05.123456789Z")
    yield "parse_iso_ns_strict", "parse(text)", env, "iso_to_ns(text)"

    env = dict(a=dTS(seconds=1), b=dTS(seconds=2), cls=dTS)
    for name, stmt in {
        "constructor": "cls(seconds=1)",
        "as_nsec": "a.as_nsec()",
        "as_usec": "a.as_usec()",
        "as_msec": "a.as_msec()",
        "as_sec": "a.as_sec()",
        "add": "a+1",
        "radd": "1+a",
        "eq": "a==b",
        "hash": "hash(a)",
        "repr": "repr(a)",
        "str": "str(a)",
        "reduce": "a.__reduce__()",
    }.items():
        yield "dTS." + name, stmt, env, None


def measure(stmt: str, env: dict[str, object]) -> float:
    timer = timeit.Timer(stmt, globals=env)
    loops = 1
    while timer.timeit(loops) < 0.001:
        loops *= 2
    return statistics.median(timer.repeat(7, loops)) * 1e9 / loops


def measure_threads(factory: Callable[[], Callable[[], object]], workers: int) -> float:
    start = [0.0]
    barrier = Barrier(workers, action=lambda: start.__setitem__(0, perf_counter()), timeout=30)

    def worker(_: int) -> tuple[int, float]:
        try:
            operation = factory()
            operation()
        except BaseException:
            barrier.abort()
            raise
        barrier.wait()
        count = 0
        while perf_counter() < start[0] + 0.1:
            for _ in range(128):
                operation()
            count += 128
        return count, perf_counter()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(worker, range(workers)))
    return sum(count for count, _ in results) / (max(end for _, end in results) - start[0])


def threaded_cases() -> Iterator[tuple[str, Callable[[], Callable[[], object]], str, Callable[[], Callable[[], object]]]]:
    import numpy as np

    class CustomInt(int):
        pass

    def search(cls: Any) -> Any:
        values = [cls(n) for n in range(1700000000, 1700001000)]
        key = int("1700000501")
        return lambda: bisect.bisect_left(values, key)

    def compare(cls: Any) -> Any:
        # int(existing_int) would reuse a shared code constant across workers.
        left = cls(int("1700000000"))
        right = cls(int("1700000001"))
        return lambda: left < right

    def parse(parser: Any, method_name: str | None = None) -> Any:
        text = b"2024-01-02T03:04:05.123456789Z".decode()
        if method_name is not None:
            return lambda: getattr(parser, method_name)(text)
        return lambda: parser(text)

    def format_iso(cls: Any) -> Any:
        timestamp = cls.from_iso("2024-01-02T03:04:05.123456789Z")
        return lambda: timestamp.isoformat()

    def format_datetime(timespec: str) -> Any:
        # Use a worker-owned tzinfo. UTC singleton refcounts otherwise
        # enter the hot loop only for the datetime reference.
        zone = timezone(timedelta(0), "UTC")
        timestamp = datetime(2024, 1, 2, 3, 4, 5, 123456, tzinfo=zone)
        local_timespec = timespec.encode().decode()
        return lambda: timestamp.isoformat(timespec=local_timespec)

    for cls, timespec in ((tsx.iTS, "seconds"), (tsx.iTSms, "milliseconds"), (tsx.iTSus, "microseconds"), (tsx.iTSns, "microseconds")):
        name = cls.__name__
        yield (f"bisect_left(list[{name}], int)", partial(search, cls), "bisect(list[int], int)", partial(search, int))
        yield (f"{name} < {name}", partial(compare, cls), "int < int", partial(compare, int))
        for call, method_name in ((f"{name}.from_iso(text)", "from_iso"), (f"{name}(text)", None)):
            yield (call, partial(parse, cls, method_name), "datetime.fromisoformat(text) [microseconds]", partial(parse, datetime, "fromisoformat"))
        yield (f"{name}.isoformat()", partial(format_iso, cls), f"datetime.isoformat(timespec={timespec!r})", partial(format_datetime, timespec))

        def construct_number(constructor: Any, input_type: Any) -> Any:
            value = input_type(int("1700000000"))
            return lambda: constructor(value)

        for input_type in (int, cls, CustomInt, np.int64):
            source = input_type.__name__
            yield (f"{name}({source} value)", partial(construct_number, cls, input_type), f"int({source})", partial(construct_number, int, input_type))


def _measure_throughput(prepare: Callable[[], tuple[timeit.Timer, int]], workers: int) -> float:
    start = [0.0]
    barrier = Barrier(workers, action=lambda: start.__setitem__(0, perf_counter()), timeout=30)

    def worker() -> tuple[int, float]:
        try:
            timer, size = prepare()
            # inner() avoids timeit's process-wide GC toggling on concurrent threads.
            batch = timer.inner  # type: ignore[attr-defined]
            batch(range(8), perf_counter)
        except BaseException:
            barrier.abort()
            raise
        barrier.wait()
        count = 0
        end = perf_counter()
        while end < start[0] + 0.6:
            batch(range(8), perf_counter)
            count += 8 * size
            end = perf_counter()
        return count, end

    with ThreadPoolExecutor(max_workers=workers) as pool:
        jobs = [pool.submit(worker) for _ in range(workers)]
        results = [job.result() for job in jobs]
    return sum(count for count, _ in results) / (max(end for _, end in results) - start[0])


def timestamp_benchmark(use_ciso: bool = False) -> None:
    """Print per-unit samples. Run ciso8601 separately to isolate its GIL setting."""
    from importlib import import_module

    gil_enabled = getattr(sys, "_is_gil_enabled", lambda: True)
    if use_ciso and gil_enabled():
        raise RuntimeError("Start with the GIL disabled")
    parse = import_module("ciso8601").parse_datetime if use_ciso else datetime.fromisoformat
    units = {
        tsx.iTS: (1, 0, "seconds", "delta.days * 86400 + delta.seconds"),
        tsx.iTSms: (1000, 123000, "milliseconds", "(delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000"),
        tsx.iTSns: (10**9, 123456, "microseconds", "(delta.days * 86400 + delta.seconds) * 1_000_000_000 + delta.microseconds * 1000"),
    }

    def rate(operation: str, unit: type[tsx.ts.iBaseTS], cls: type, workers: int) -> float:
        scale, micros, precision, delta_expr = units[unit]
        if cls is datetime:
            if scale == 1:
                fmt = 'result = cls.fromtimestamp(raw, utc).replace(tzinfo=None).isoformat() + "Z"'
            else:
                fraction = "part * 1000" if scale == 1000 else "part // 1000"
                fmt = (
                    f"seconds, part = divmod(raw, {scale}); "
                    f"result = cls.fromtimestamp(seconds, utc).replace(tzinfo=None, microsecond={fraction})"
                    f'.isoformat(timespec="{precision}") + "Z"'
                )
            decode = f"delta = parse(text) - epoch; result = {delta_expr}"
            extract = f"delta = value - epoch; result = {delta_expr}"
        else:
            fmt = 'result = cls(raw).isoformat(timespec="microseconds")' if unit is tsx.iTSns else "result = cls(raw).isoformat()"
            decode = "result = cls(text)"
            extract = "result = int(value)"

        def prepare() -> tuple[timeit.Timer, int]:
            dates = [datetime(2024, 1, 2, 3, 4, second, micros) for second in range(32)]
            texts = [value.isoformat(timespec=precision) + "Z" for value in dates]
            counts = [(1_704_164_640 + second) * scale + micros * scale // 1_000_000 for second in range(32)]
            values = [parse(text) for text in texts] if cls is datetime else [cls(text) for text in texts]
            pairs = list(zip(values, reversed(values)))
            env = dict(cls=cls, parse=parse, texts=texts, values=values, pairs=pairs, counts=counts, utc=timezone.utc, epoch=datetime(1970, 1, 1, tzinfo=timezone.utc))
            if operation == "compare":
                if [left < right for left, right in pairs] != [a < b for a, b in zip(counts, reversed(counts))]:
                    raise AssertionError("Unexpected ordering")
                stmt = "for left, right in pairs: left < right"
            else:
                loop, body = {"parse": ("text in texts", decode), "format": ("raw in counts", fmt), "unix": ("value in values", extract)}[operation]
                stmt = f"for {loop}: {body}"
                validation = env.copy()
                exec(f"results = []\n{stmt}; results.append(result)", validation)
                if validation["results"] != (texts if operation == "format" else counts):
                    raise AssertionError(f"{cls.__name__} failed {operation}")
            return timeit.Timer(stmt, globals=env), len(values)

        return _measure_throughput(prepare, workers)

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(("operation", "threads", "unit", "implementation", "sample", "ops_per_second", "gil_enabled"))
    for workers in (1, 30):
        for operation in ("format", "parse", "unix", "compare"):
            for unit in units:
                for repeat in range(6):
                    order = (datetime, unit) if repeat % 2 == 0 else (unit, datetime)
                    for cls in (datetime,) if use_ciso else order:
                        name = "ciso8601" if use_ciso and operation == "parse" else cls.__name__
                        result = rate(operation, unit, cls, workers)
                        writer.writerow((operation, workers, unit.__name__, name, repeat + 1, round(result), gil_enabled()))


def _date_cases() -> Iterator[tuple[str, str, dict[str, str]]]:
    for style in ("compact", "extended"):
        plain = "value.isoformat()"
        if style == "compact":
            plain += '.replace("-", "")'
            parse_zoned = "date.fromisoformat(value[:8]), by_code[value[8:]]"
            format_zoned = 'value[0].isoformat().replace("-", "") + by_zone[value[1]]'
            format_date = "value.compact()"
        else:
            parse_zoned = "date.fromisoformat(value[:10]), ZoneInfo(value[11:-1])"
            format_zoned = 'value[0].isoformat() + "[" + value[1].key + "]"'
            format_date = "str(value)"
        yield f"parse_{style}", "NaiveDate", {"date": "date.fromisoformat(value)", "Date": "Date(value)", "NaiveDate": "NaiveDate(value)"}
        yield f"parse_{style}", "TZDate", {"date+ZoneInfo": parse_zoned, "Date": "Date(value)", "TZDate": "TZDate(value)"}
        yield f"format_{style}", "NaiveDate", {"date": plain, "Date": format_date}
        yield f"format_{style}", "TZDate", {"date+ZoneInfo": format_zoned, "Date": format_date}
    yield "lookup", "TZ", {"dict": "members[value]", "TZ": "TZ(value)", "TZ.from_code": "TZ.from_code(value)"}


def _prepare_date_timer(operation: str, unit: str, implementation: str, expression: str) -> tuple[timeit.Timer, int]:
    days = [date(2024, 2, 1) + timedelta(days=index) for index in range(32)]
    zones = [tsx.TZ.UTC, tsx.TZ.RO, tsx.TZ.USNYC, tsx.TZ.AUSYD, tsx.TZ.JP, tsx.TZ.GB, tsx.TZ.IN, tsx.TZ.NZ] * 4
    members = {tz.code: tz for tz in tsx.TZ}
    by_code = {tz.code: ZoneInfo(tz.iana_name) for tz in zones}
    by_zone = {zone: code for code, zone in by_code.items()}
    codes = [tz.code.encode().decode() for tz in zones]
    zoned = [(day, by_code[code]) for day, code in zip(days, codes)]
    texts = []
    for day, tz in zip(days, zones):
        text = day.isoformat()
        if operation.endswith("_compact"):
            text = text.replace("-", "")
            if unit == "TZDate":
                text += tz.code
        elif unit == "TZDate":
            text += f"[{tz.iana_name}]"
        texts.append(text)

    values: list[str] | list[tsx.Date] | list[date] | list[tuple[date, ZoneInfo]]
    if operation == "lookup":
        values = codes
    elif operation.startswith("parse"):
        values = texts
    elif implementation == "Date":
        values = [tsx.Date(text) for text in texts]
    else:
        values = days if unit == "NaiveDate" else zoned
    env = {
        "values": values,
        "Date": tsx.Date,
        "NaiveDate": tsx.NaiveDate,
        "TZDate": tsx.TZDate,
        "TZ": tsx.TZ,
        "date": date,
        "ZoneInfo": ZoneInfo,
        "by_code": by_code,
        "by_zone": by_zone,
        "members": members,
    }
    stmt = f"for value in values: result = {expression}"
    results: list[str | date | tsx.Date | tuple[date, ZoneInfo]] = []
    validation = timeit.Timer(f"{stmt}; results.append(result)", globals={**env, "results": results})
    validation.inner(range(1), perf_counter)  # type: ignore[attr-defined]
    if operation == "lookup":
        valid = all(actual is expected for actual, expected in zip(results, zones, strict=True))
    elif operation.startswith("format"):
        valid = results == texts
    elif unit == "NaiveDate":
        expected_type = date if implementation == "date" else tsx.NaiveDate
        valid = results == days and all(type(value) is expected_type for value in results)
    elif implementation == "date+ZoneInfo":
        valid = results == zoned
    else:
        valid = all(isinstance(value, tsx.TZDate) and (value.date, value.zone) == pair for value, pair in zip(results, zoned, strict=True))
    if not valid:
        raise AssertionError(f"{implementation} failed {operation} for {unit}")
    return timeit.Timer(stmt, globals=env), len(values)


def date_benchmark() -> None:
    """Print raw date samples as CSV and compare peak rates with the published run on stderr."""
    gil_enabled = getattr(sys, "_is_gil_enabled", lambda: True)
    baseline = ROOT / "docs" / "benchmarks" / "dates.csv"
    peaks: dict[tuple[str, int, str, str, str], int] = {}
    if baseline.is_file():
        with baseline.open(newline="", encoding="utf-8") as source:
            for row in csv.DictReader(source):
                key = row["operation"], int(row["threads"]), row["unit"], row["implementation"], row["gil_enabled"]
                peaks[key] = max(peaks.get(key, 0), int(row["ops_per_second"]))

    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(("operation", "threads", "unit", "implementation", "sample", "ops_per_second", "gil_enabled"))
    for workers in (1, 30):
        for operation, unit, expressions in _date_cases():
            measured = dict.fromkeys(expressions, 0)
            for repeat in range(6):
                for name in expressions if repeat % 2 == 0 else reversed(expressions):
                    prepare = partial(_prepare_date_timer, operation, unit, name, expressions[name])
                    rate = round(_measure_throughput(prepare, workers))
                    measured[name] = max(measured[name], rate)
                    writer.writerow((operation, workers, unit, name, repeat + 1, rate, gil_enabled()))
            for name, peak in measured.items():
                reference = peaks.get((operation, workers, unit, name, str(gil_enabled())))
                if reference:
                    print(f"{operation} {workers} threads {unit} {name}: {peak:,} ops/s ({peak / reference - 1:+.1%} vs published peak)", file=sys.stderr)


def run_diagnostics() -> None:
    import numpy as np

    print("\nThroughput (calls/s; Δ is candidate throughput vs reference)", flush=True)
    for name, factory, reference_name, reference in threaded_cases():
        for workers in (1, 30):
            samples: list[list[float]] = [[], []]
            factories = (factory, reference)
            for repeat in range(3):
                for index in (repeat % 2, 1 - repeat % 2):
                    samples[index].append(measure_threads(factories[index], workers))
            actual, baseline = map(statistics.median, samples)
            delta = 100 * (actual / baseline - 1)
            print(f"{name:35} {workers:2} threads  {actual:12,.0f} vs {baseline:12,.0f}" f"  {delta:+6.1f}%  {reference_name}", flush=True)

    values = np.arange(100_000, dtype=np.int64)
    timestamps = tsx.iTSns.from_int64_array(values)
    np.testing.assert_array_equal(tsx.iTSns.to_int64_array(timestamps), values)
    env = dict(np=np, cls=tsx.iTSns, values=values, timestamps=timestamps)
    print("\nNumPy bulk conversions (ns/value)")
    for stmt in ("cls.from_int64_array(values)", "list(map(cls, values.tolist()))", "cls.to_int64_array(timestamps)", "np.asarray(timestamps, dtype=np.int64)"):
        print(f"{stmt:46} {measure(stmt, env) / len(values):8.1f}")

    print("\nInstance size and retained bytes per object")
    for cls in (int, tsx.iTS, tsx.iTSms, tsx.iTSus, tsx.iTSns):
        for start in (100_000, 1700000000000000000):
            gc.collect()
            tracemalloc.start()
            try:
                objects = [cls(value) for value in range(start, start + 10_000)]
                retained, _ = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
            print(f"{cls.__name__:8} {start:19}  size={sys.getsizeof(objects[0]):2}  retained={(retained - sys.getsizeof(objects)) / len(objects):.1f}")
            del objects


def live_reference(name: str, control: str | None) -> str | None:
    if control:
        return control

    method = name.rsplit(".", 1)[1]
    return {
        "from_int64_array": "list(map(cls, array.tolist()))",
        "to_int64_array": "np.asarray(array, dtype=np.int64)",
        "timestamp_from_iso": "datetime.fromisoformat(text).timestamp()",
        "ns_timestamp_from_iso": "iso_to_ns(text)",
    }.get(method)


def iso_to_ns(text: str) -> int:
    # datetime keeps six digits. Add the final three for the UTC fixture.
    delta = datetime.fromisoformat(text) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return delta // timedelta(microseconds=1) * 1000 + int(text[-4:-1])


def measure_pair(stmt: str, reference: str, env: dict[str, object]) -> tuple[float, float]:
    timers = [timeit.Timer(expression, globals=env) for expression in (stmt, reference)]
    loops = 1
    while min(timer.timeit(loops) for timer in timers) < 0.001:
        loops *= 2
    samples: list[list[float]] = [[], []]
    for repeat in range(7):
        for index in (repeat % 2, 1 - repeat % 2):
            samples[index].append(timers[index].timeit(loops))
    return (statistics.median(samples[0]) * 1e9 / loops, statistics.median(samples[1]) * 1e9 / loops)


def run_api_budgets() -> None:
    import numpy as np

    max_overhead = 50
    failures = []
    compared = 0
    timed_only = 0
    with patch("tsx.time_provider.time", SimpleNamespace(sleep=lambda _: None)):
        for name, stmt, env, control in cases():
            try:
                reference = live_reference(name, control)
                if reference is None:
                    elapsed = measure(stmt, env)
                    print(f"INFO {name:42} {elapsed:9.1f} ns  no equivalent reference")
                    timed_only += 1
                    continue
                env.update(np=np, iso_to_ns=iso_to_ns, datetime=datetime)
                if name.endswith(".to_int64_array"):
                    env = dict(env, array=list(map(env["cls"], env["array"].tolist())))  # type: ignore[call-overload,attr-defined]
                actual, baseline = measure_pair(stmt, reference, env)
                delta = 100 * (actual / baseline - 1)
                gated = control is not None
                ok = delta <= max_overhead
                status = ("PASS" if ok else "FAIL") if gated else "INFO"
                compared += 1
                print(f"{status:4} {name:42} {actual:9.1f} ns / {baseline:9.1f} ns {delta:+7.1f}%  {reference}")
                if gated and not ok:
                    failures.append(f"{name}: {delta:+.1f}%")
            except Exception as exc:
                print(f"FAIL {name}: {exc!r}")
                failures.append(f"{name}: {exc!r}")
    print(f"{compared} compared, {timed_only} timed without reference; {len(failures)} failures; limit +{max_overhead:g}%")
    if failures:
        raise AssertionError("\n".join(failures))


class TestPerformance(unittest.TestCase):
    def test_performance(self) -> None:
        subprocess.run([sys.executable, "-m", "unittest", "discover", "-s", "tests"], cwd=ROOT, check=True)
        with self.subTest(suite="diagnostics"):
            run_diagnostics()
        with self.subTest(suite="API budgets"):
            run_api_budgets()

    def test_date_throughput(self) -> None:
        date_benchmark()

    def test_timestamp_throughput(self) -> None:
        """Print the measurements behind the README charts as CSV."""
        timestamp_benchmark()


if __name__ == "__main__":
    unittest.main()
