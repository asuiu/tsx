"""Benchmark the public iTSns constructor and ISO parser on a deterministic corpus."""

import argparse
import json
import os
import platform
import sys
import sysconfig
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from statistics import median
from threading import Barrier, Event
from time import perf_counter, process_time
from typing import NamedTuple, TypedDict

_CORPUS_SIZE = 98_304
_NS_PER_SECOND = 1_000_000_000
_WORKER_START_TIMEOUT_S = 30
_EDGE_CASES = (
    ("1969-12-31T23:59:59.999999999Z", -1),
    ("1970-01-01T00:00:00Z", 0),
    ("1970-01-01T01:00:00.123456789+01:00", 123_456_789),
    ("0001-01-01T00:00:00.123456789Z", -62_135_596_799_876_543_211),
    ("9999-12-31T23:59:59.123456789Z", 253_402_300_799_123_456_789),
)


class _Case[T: (str, int)](NamedTuple):
    name: str
    parse: Callable[[T], int]
    result_type: type[int]


class _Sample(TypedDict):
    wall_s: float
    cpu_s: float
    timestamps_per_second: float


def _build_corpus() -> tuple[list[str], list[int]]:
    forms = (
        ("1969-12-31T23:59:", "Z", -60),
        ("1970-01-01 00:00:", "", 0),
        ("1970-01-01T01:00:", "+01:00", 0),
        ("1969-12-31T23:00:", "-01:00", 0),
        ("1970-01-01T00:59:", "+01:00", -60),
        ("1970-01-01T00:01:", "+00:00", 60),
        ("2024-01-01T00:00:", "Z", 1_704_067_200),
        ("2024-01-01T01:00:", "+01:00", 1_704_067_200),
        ("2024-02-29 00:00:", "", 1_709_164_800),
        ("2025-12-31T19:00:", "-05:00", 1_767_225_600),
    )
    texts = []
    values = []
    for index in range(_CORPUS_SIZE):
        prefix, suffix, epoch_minute = forms[index % len(forms)]
        seconds = index // len(forms) % 60
        fraction = (index * 104_729) % _NS_PER_SECOND
        texts.append(f"{prefix}{seconds:02d}.{fraction:09d}{suffix}")
        values.append((epoch_minute + seconds) * _NS_PER_SECOND + fraction)
    return texts, values


def _check_result(case_name: str, expected_type: type[int], result: int, expected: int) -> None:
    if type(result) is not expected_type or result != expected:
        raise ValueError(f"{case_name} returned {result!r} of type {type(result).__name__}, expected {expected!r} of type {expected_type.__name__}")


def _validate_cases[T: (str, int)](cases: Sequence[_Case[T]], inputs: Sequence[T], expected: Sequence[int], edges: Sequence[tuple[T, int]]) -> None:
    for case in cases:
        for value, result in edges:
            _check_result(case.name, case.result_type, case.parse(value), result)
        for value, result in zip(inputs, expected, strict=True):
            _check_result(case.name, case.result_type, case.parse(value), result)


def _parse_block[T: (str, int)](parse: Callable[[T], int], block: Sequence[T], loops: int, cpu: int | None, ready: Barrier, start: Event) -> int:
    try:
        if cpu is not None:
            os.sched_setaffinity(0, {cpu})
    finally:
        ready.wait()
    start.wait()
    last = 0
    for _ in range(loops):
        for value in block:
            last = parse(value)
    return last


def _measure_case[T: (str, int)](case: _Case[T], inputs: Sequence[T], expected: Sequence[int], threads: int, loops: int, affinity: Sequence[int]) -> _Sample:
    ready = Barrier(threads + 1, timeout=_WORKER_START_TIMEOUT_S)
    start = Event()
    ends = [len(inputs) * worker // threads for worker in range(threads + 1)]
    with ThreadPoolExecutor(max_workers=threads) as pool:
        try:
            futures = []
            for worker in range(threads):
                block = inputs[ends[worker] : ends[worker + 1]]
                cpu = affinity[worker] if worker < len(affinity) else None
                futures.append(pool.submit(_parse_block, case.parse, block, loops, cpu, ready, start))
            ready.wait()
            cpu_start = process_time()
            wall_start = perf_counter()
            start.set()
            results = [future.result() for future in futures]
            wall_s = perf_counter() - wall_start
            cpu_s = process_time() - cpu_start
        except BaseException:
            # Release workers waiting on either gate before the executor joins them.
            ready.abort()
            start.set()
            raise
    for end, result in zip(ends[1:], results, strict=True):
        _check_result(case.name, case.result_type, result, expected[end - 1])
    return {"wall_s": wall_s, "cpu_s": cpu_s, "timestamps_per_second": len(inputs) * loops / wall_s}


def _measure_workload[T: (str, int)](
    cases: Sequence[_Case[T]], inputs: Sequence[T], expected: Sequence[int], threads: Sequence[int], repeats: int, loops: int, affinity: Sequence[int]
) -> dict[tuple[str, int], list[_Sample]]:
    measurements: dict[tuple[str, int], list[_Sample]] = {(case.name, workers): [] for case in cases for workers in threads}
    for repeat in range(repeats):
        offset = repeat % len(cases)
        order = list(cases[offset:]) + list(cases[:offset])
        worker_counts = reversed(threads) if repeat % 2 else iter(threads)
        for workers in worker_counts:
            for case in order:
                samples = measurements[case.name, workers]
                samples.append(_measure_case(case, inputs, expected, workers, loops, affinity))
    return measurements


def _read_cpu_model() -> str:
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.is_file():
        for line in cpuinfo.read_text(encoding="utf-8").splitlines():
            field, _, value = line.partition(":")
            if field.strip() == "model name":
                return value.strip()
    return platform.processor() or platform.machine()


def _is_gil_enabled() -> bool:
    if sys.version_info >= (3, 13):
        return sys._is_gil_enabled()
    return True


def main() -> None:
    """Run the benchmark and optionally save every sample as JSON."""
    parser = argparse.ArgumentParser(description=__doc__, epilog="Linux workers use the first CPUs in the process affinity mask. Use taskset to choose those CPUs.")
    parser.add_argument("--threads", type=int, nargs="+", default=[1, 2, 4, 8], help="worker counts (default: 1 2 4 8)")
    parser.add_argument("--repeats", type=int, default=3, help="timing samples per case and worker count (default: 3)")
    parser.add_argument("--loops", type=int, default=96, help="passes over the corpus in each sample (default: 96)")
    parser.add_argument("--output", type=Path, help="write environment, medians, and raw samples to this JSON file")
    args = parser.parse_args()
    threads = sorted(set(args.threads))
    if args.repeats < 1 or args.loops < 1 or threads[0] < 1 or threads[-1] > _CORPUS_SIZE:
        parser.error(f"--repeats and --loops must be positive, and --threads must be between 1 and {_CORPUS_SIZE}")

    gil_before_import = _is_gil_enabled()
    try:
        import tsx
    except ImportError as error:
        parser.exit(2, f"The benchmark requires an installed tsx package. {error}\n")
    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else []
    if affinity and threads[-1] > len(affinity):
        parser.error(f"{threads[-1]} workers exceed the {len(affinity)} CPUs available in the affinity mask")

    gil_after_import = _is_gil_enabled()
    texts, values = _build_corpus()
    text_cases: list[_Case[str]] = [_Case("iTSns(str)", tsx.iTSns, tsx.iTSns), _Case("iTSns.from_iso", tsx.iTSns.from_iso, tsx.iTSns), _Case("parse_iso_ns", tsx.parse_iso_ns, int)]
    int_cases: list[_Case[int]] = [_Case("iTSns(int)", tsx.iTSns, tsx.iTSns)]
    int_edges = [(value, value) for _, value in _EDGE_CASES]
    _validate_cases(text_cases, texts, values, _EDGE_CASES)
    _validate_cases(int_cases, values, values, int_edges)

    cpu_model = _read_cpu_model()
    print(f"{platform.python_implementation()} {platform.python_version()}, GIL enabled={gil_after_import}, CPU {cpu_model}", flush=True)
    print(f"{len(texts):,} inputs × {args.loops} passes, {args.repeats} samples per worker count", flush=True)
    text_samples = _measure_workload(text_cases, texts, values, threads, args.repeats, args.loops, affinity)
    int_samples = _measure_workload(int_cases, values, values, threads, args.repeats, args.loops, affinity)
    results = []
    for (name, workers), samples in (text_samples | int_samples).items():
        wall_s = median(sample["wall_s"] for sample in samples)
        cpu_s = median(sample["cpu_s"] for sample in samples)
        rate = median(sample["timestamps_per_second"] for sample in samples)
        results.append({"name": name, "threads": workers, "wall_s": wall_s, "cpu_s": cpu_s, "timestamps_per_second": rate, "samples": samples})
        print(f"{name:28} {workers:2} threads {rate / 1_000_000:8.2f} M/s  wall {wall_s:.4f} s  CPU {cpu_s:.4f} s")

    if args.output:
        report = {
            "python": sys.version,
            "platform": platform.platform(),
            "cpu": cpu_model,
            "affinity": affinity,
            "tsx_package": tsx.__file__,
            "free_threaded_build": bool(sysconfig.get_config_var("Py_GIL_DISABLED")),
            "gil_enabled_before_import": gil_before_import,
            "gil_enabled_after_import": gil_after_import,
            "gil_enabled_after_benchmark": _is_gil_enabled(),
            "corpus_size": len(texts),
            "corpus_sha256": sha256("\n".join(texts).encode("ascii")).hexdigest(),
            "loops": args.loops,
            "repeats": args.repeats,
            "results": results,
        }
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
