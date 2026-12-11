"""Measure retained memory for timestamp integers on CPython."""

import argparse
import gc
import json
import platform
import sys
import sysconfig
import tracemalloc
from collections.abc import Callable
from pathlib import Path

_SMALL_START = 1 << 20
_EPOCH_SECONDS_2026 = 1_767_225_600


def _copy_int(value: int) -> int:
    # int(value) can return the original object. Use disjoint, uncached inputs and outputs.
    return int.from_bytes(value.to_bytes(8, "little"), "little")


def _measure_retained_bytes(values: range, allocate: Callable[[int], int] | None) -> int:
    gc.collect()
    tracemalloc.start()
    try:
        # Keep the output list itself in the measurement so one identical list can be subtracted.
        results: list[int | None] = [None] * len(values)
        if allocate is not None:
            for index, value in enumerate(values):
                results[index] = allocate(value)
        retained, _ = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    if allocate is not None:
        for index, value in enumerate(values):
            result = results[index]
            if result != value or result is value:
                raise ValueError(f"Allocation did not produce a distinct object with value {value}")
    return retained


def _is_gil_enabled() -> bool:
    if sys.version_info >= (3, 13):
        return sys._is_gil_enabled()
    return True


def main() -> None:
    """Compare untouched timestamp instances with ordinary integer instances."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=100_000, help="distinct values per class and magnitude (default: 100000)")
    parser.add_argument("--output", type=Path, help="write the runtime, class layouts, and measurements to JSON")
    args = parser.parse_args()
    count = args.count
    if not 0 < count <= (1 << sys.int_info.bits_per_digit) - _SMALL_START:
        parser.error("--count must keep the small input range within one integer digit")
    if platform.python_implementation() != "CPython":
        parser.error("this benchmark uses CPython's object layouts and tracemalloc")

    gil_before_import = _is_gil_enabled()
    try:
        import tsx
    except ImportError as error:
        parser.exit(2, f"The benchmark requires an installed tsx package. {error}\n")

    print(f"{platform.python_implementation()} {platform.python_version()}, GIL enabled={_is_gil_enabled()}, {count:,} distinct values per batch")
    small = range(_SMALL_START, _SMALL_START + count)
    list_bytes = _measure_retained_bytes(small, None)
    constructors = ((tsx.iTS, 1), (tsx.iTSms, 1_000), (tsx.iTSus, 1_000_000), (tsx.iTSns, 1_000_000_000))
    results = []
    for timestamp_type, units in constructors:
        modern_start = _EPOCH_SECONDS_2026 * units
        modern = range(modern_start, modern_start + count)
        for label, inputs in (("small", small), ("modern", modern)):
            timestamp_bytes = _measure_retained_bytes(inputs, timestamp_type)
            int_bytes = _measure_retained_bytes(inputs, _copy_int)
            sample = timestamp_type(inputs[0])
            sample_size = sys.getsizeof(sample)
            timestamp_mean = (timestamp_bytes - list_bytes) / count
            int_mean = (int_bytes - list_bytes) / count
            results.append(
                {
                    "type": timestamp_type.__name__,
                    "magnitude": label,
                    "min_value": inputs[0],
                    "max_value": inputs[-1],
                    "basicsize": timestamp_type.__basicsize__,
                    "itemsize": timestamp_type.__itemsize__,
                    "dict_offset": timestamp_type.__dictoffset__,
                    "weakref_offset": timestamp_type.__weakrefoffset__,
                    "gc_tracked": gc.is_tracked(sample),
                    "getsizeof_bytes": sample_size,
                    "timestamp_batch_bytes": timestamp_bytes,
                    "int_batch_bytes": int_bytes,
                    "timestamp_bytes_per_instance": timestamp_mean,
                    "int_bytes_per_instance": int_mean,
                }
            )
            print(f"{timestamp_type.__name__:5} {label:6}  getsizeof {sample_size:3} B  retained {timestamp_mean:6.1f} B  plain int {int_mean:6.1f} B")

    if args.output:
        report = {
            "python": sys.version,
            "platform": platform.platform(),
            "tsx_package": tsx.__file__,
            "free_threaded_build": bool(sysconfig.get_config_var("Py_GIL_DISABLED")),
            "gil_enabled_before_import": gil_before_import,
            "gil_enabled_after_benchmark": _is_gil_enabled(),
            "count": count,
            "list_bytes": list_bytes,
            "results": results,
        }
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
