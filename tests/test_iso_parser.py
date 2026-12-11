import os
import pickle
import sys
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from copy import copy, deepcopy
from datetime import datetime, timedelta, timezone
from functools import partial
from importlib.util import find_spec
from inspect import Parameter, signature
from random import Random
from threading import Barrier
from types import FrameType
from typing import Self
from unittest import TestCase, skipUnless

import tsx
from tsx import TS, iTS, iTSms, iTSns, iTSus
from tsx.ts import dTS

NS_PER_SECOND = 1_000_000_000
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class TaggedTimestamp(iTSns):
    tag: str


class ExtendedReductionTimestamp(TaggedTimestamp):
    def __reduce__(self) -> tuple[object, ...]:
        reduction = super().__reduce__()
        assert isinstance(reduction, tuple)
        reconstruct, args, state = reduction
        assert isinstance(state, dict)
        return reconstruct, args, {**state, "reduced_by": "subclass"}


class StatelessReductionTimestamp(iTSns):
    def __reduce__(self) -> tuple[Callable[..., iTSns], tuple[type[iTSns], int]]:
        reconstruct, args = super().__reduce__()
        assert callable(reconstruct)
        assert isinstance(args, tuple) and len(args) == 2
        return reconstruct, args


class EmptyStateTimestamp(iTSns):
    def __getstate__(self) -> dict[str, str]:
        return {}

    def __setstate__(self, _state: dict[str, str]) -> None:
        self.state_was_restored = True


class KeywordTimestamp(iTSns):
    constructed_with: tuple[int, int]

    def __new__(cls, source: int, *, add: int) -> Self:
        value = super().__new__(cls, source + add)
        value.constructed_with = source, add
        return value

    def __getnewargs_ex__(self) -> tuple[tuple[int], dict[str, int]]:
        return (int(self) - 2,), {"add": 2}


class TestIsoParser(TestCase):
    def _assert_scalar_units(self, text: str, expected_ns: int, *, utc: bool = True) -> None:
        for parse, divisor in ((tsx.parse_iso_ns, 1), (tsx.parse_iso_us, 1_000), (tsx.parse_iso_ms, 1_000_000), (tsx.parse_iso_s, NS_PER_SECOND)):
            with self.subTest(text=text, divisor=divisor, utc=utc):
                value = parse(text, utc=utc)

                self.assertIs(type(value), int)
                self.assertEqual(value, expected_ns // divisor)

    def test_scalar_units_floor_after_applying_explicit_offset(self) -> None:
        cases = (
            ("1970-01-01T00:00:00Z", 0),
            ("1970-01-01T00:00:00.123456789", 123_456_789),
            ("1970-01-01T01:00:00.123456789+01:00", 123_456_789),
            ("1969-12-31T23:59:59.999999999Z", -1),
            ("1970-01-01T00:29:59.999999999+00:30", -1),
            ("1969-12-31T20:30:01.987654321-0330", 1_987_654_321),
            ("1970-01-01 00:00:00.1-03", 10_800_100_000_000),
            ("2000-02-29T00:00:00Z", 951_782_400_000_000_000),
        )

        for text, expected_ns in cases:
            self._assert_scalar_units(text, expected_ns)

    def test_scalar_units_at_and_beyond_signed_int64_nanosecond_limits(self) -> None:
        cases = (
            ("1677-09-21T00:12:43.145224191Z", -(2**63) - 1),
            ("1677-09-21T00:12:43.145224192Z", -(2**63)),
            ("2262-04-11T23:47:16.854775807Z", 2**63 - 1),
            ("2262-04-11T23:47:16.854775808Z", 2**63),
            ("0001-01-01T00:00:00.123456789Z", -62_135_596_799_876_543_211),
            ("9999-12-31T23:59:59.999999999Z", 253_402_300_799_999_999_999),
        )

        for text, expected_ns in cases:
            self._assert_scalar_units(text, expected_ns)

    def test_short_basic_form_at_calendar_maximum_retains_integer_precision(self) -> None:
        self._assert_scalar_units("99991231T2359Z", 253_402_300_740_000_000_000)

    @skipUnless(sys.version_info >= (3, 11), "Requires datetime.fromisoformat as the legacy parser")
    def test_scalar_units_apply_fractional_offset_before_flooring(self) -> None:
        self._assert_scalar_units("1970-01-01T00:00:00+00:00:30.5", -30_500_000_000)
        self._assert_scalar_units("1970-01-01T00:00:00.123456789+00:00:30.5", -30_376_543_211)

    def test_explicit_fractional_offsets_keep_all_nanoseconds_and_ignore_utc_flag(self) -> None:
        cases = (
            ("1970-01-01T00:00:00+00:00:00.5", -500_000_000),
            ("1970-01-01T00:00:00-00:00:00.5", 500_000_000),
            ("1970-01-01T00:00:01.100000000+00:00:01.100000001", -1),
            ("1969-12-31T23:59:58.900000000-00:00:01.100000001", 1),
        )

        for text, expected_ns in cases:
            for utc in (True, False):
                self._assert_scalar_units(text, expected_ns, utc=utc)

    def test_less_common_iso_forms_preserve_legacy_parsing(self) -> None:
        cases = (
            ("1970", 0),
            ("1970-01Z", 0),
            ("19700101T000000.123456789Z", 123_456_789),
            ("1970-W01-4T00:00:00.123456789Z", 123_456_789),
            ("1970-01-01T00:00:00.123456789123Z", 123_456_000),
            ("1970-01-01T00:00:00,123456789Z", 123_456_000),
            ("1970-01-01T00:00:00.１２３４５６７８９Z", 123_456_789),
        )

        for text, expected_ns in cases:
            with self.subTest(text=text):
                self.assertEqual(int(iTSns.from_iso(text)), expected_ns)
                self.assertEqual(int(iTSns(text)), expected_ns)
                self._assert_scalar_units(text, expected_ns)

    @skipUnless(sys.version_info >= (3, 11), "Requires datetime.fromisoformat as the legacy parser")
    def test_datetime_parser_preserves_unicode_separator_and_embedded_nul_behavior(self) -> None:
        cases = ("1970-01-01🗓00:00:02.123456789Z", "1970-01-01\0" "00:00:02.123456789Z", "1970-01-01T00:00:02.123456789Z\0tail")

        for text in cases:
            with self.subTest(text=text):
                self.assertEqual(int(iTSns.from_iso(text)), 2_123_456_789)
                self.assertEqual(int(iTSns(text)), 2_123_456_789)
                self._assert_scalar_units(text, 2_123_456_789)

    def test_invalid_calendar_clock_offset_and_suffix_raise_value_error(self) -> None:
        cases = (
            "",
            "1900-02-29T00:00:00Z",
            "2024-13-01T00:00:00Z",
            "2024-01-01T00:00:60Z",
            "2024-01-01T00:00:00+24:00",
            "2024-01-01T00:00:00.123456789+01:00junk",
            "2024-01-01T00:00:00.123456789Z🗓",
        )

        for text in cases:
            for parse in (iTSns.from_iso, iTSns):
                with self.subTest(text=text, parse=parse), self.assertRaises(ValueError):
                    parse(text)
            for scalar_parse in (tsx.parse_iso_ns, tsx.parse_iso_us, tsx.parse_iso_ms, tsx.parse_iso_s):
                with self.subTest(text=text, parse=scalar_parse), self.assertRaises(ValueError):
                    scalar_parse(text)

    def test_parse_timestamp_requires_str(self) -> None:
        for parse in (tsx.parse_iso_ns, tsx.parse_iso_us, tsx.parse_iso_ms, tsx.parse_iso_s, iTSns.from_iso):
            for invalid_input in (None, b"1970-01-01", 0):
                with self.subTest(parse=parse, invalid_input=invalid_input):
                    self.assertRaises(TypeError, parse, invalid_input)

    def test_scalar_utc_argument_is_keyword_only(self) -> None:
        for parse in (tsx.parse_iso_ns, tsx.parse_iso_us, tsx.parse_iso_ms, tsx.parse_iso_s):
            with self.subTest(parse=parse):
                self.assertRaises(TypeError, parse, "1970-01-01", False)

    def test_strict_nanoseconds_preserve_explicit_timezone_values(self) -> None:
        cases = (
            ("1970-01-01T00:00:00.123456789Z", 123_456_789),
            ("1970-01-01T01:00:00.123456789+01:00", 123_456_789),
            ("19700101T010000.123456789+0100", 123_456_789),
            ("1970-01-01T00:00:00+00:00:00.5", -500_000_000),
            ("1970-01-01Z", 0),
            ("0001-01-01T00:00:00+01:00", -62_135_600_400 * NS_PER_SECOND),
        )

        for text, expected_ns in cases:
            with self.subTest(text=text):
                result = tsx.parse_iso_ns_strict(text=text)

                self.assertIs(type(result), int)
                self.assertEqual(result, expected_ns)
                self.assertEqual(result, tsx.parse_iso_ns(text))

    def test_strict_nanoseconds_require_a_parsed_offset_and_complete_input(self) -> None:
        cases = (
            "1970-01-01T00:00:00",
            "19700101T000000",
            "1970-01-01+01:00",  # The plus sign is a date-time separator, not an offset.
            "1970-01-01T00:00:00Z\0tail",
            "1970-01-01T00:00:00Ztail",
            "1970-01-01T00:00:00--Z",
        )

        for text in cases:
            with self.subTest(text=text), self.assertRaises(ValueError):
                tsx.parse_iso_ns_strict(text)

    def test_strict_nanoseconds_reject_the_utc_argument(self) -> None:
        self.assertRaises(TypeError, tsx.parse_iso_ns_strict, "1970-01-01T00:00:00Z", utc=True)

    @skipUnless(find_spec("tsx._iso_native") is not None, "Requires the native wheel")
    def test_native_strict_nanoseconds_handle_canonical_text_without_python_frames(self) -> None:
        calls: list[str] = []

        def record_python_call(frame: FrameType, event: str, _arg: object) -> None:
            if event == "call":
                calls.append(frame.f_code.co_qualname)

        cases = (("1970-01-01T00:00:00Z", 0), ("1970-01-01T01:00:00+01:00", 0), ("1970-01-01T00:00:00", None))
        previous_profile = sys.getprofile()
        for text, expected_ns in cases:
            with self.subTest(text=text):
                calls.clear()
                try:
                    sys.setprofile(record_python_call)
                    try:
                        result = tsx.parse_iso_ns_strict(text)
                    except ValueError:
                        result = None
                finally:
                    sys.setprofile(previous_profile)

                self.assertEqual(result, expected_ns)
                self.assertEqual(calls, [])

    def test_end_of_day_depends_on_legacy_iso_parser(self) -> None:
        text = "1970-01-01T24:00:00Z"

        if sys.version_info >= (3, 11):
            try:
                datetime.fromisoformat(text)
            except ValueError:
                for parse in (iTSns.from_iso, iTSns, tsx.parse_iso_ns, tsx.parse_iso_us, tsx.parse_iso_ms, tsx.parse_iso_s):
                    with self.subTest(parse=parse), self.assertRaises(ValueError):
                        parse(text)
                return

        self.assertEqual(int(iTSns.from_iso(text)), 86_400 * NS_PER_SECOND)
        self.assertEqual(int(iTSns(text)), 86_400 * NS_PER_SECOND)
        self._assert_scalar_units(text, 86_400 * NS_PER_SECOND)

    @skipUnless(hasattr(time, "tzset"), "Requires POSIX local timezone rules")
    def test_local_time_uses_legacy_dst_transition_and_precision_rules(self) -> None:
        previous_tz = os.environ.get("TZ")
        os.environ["TZ"] = "EST5EDT,M3.2.0/2,M11.1.0/2"

        try:
            time.tzset()
            # The constructor uses datetime.astimezone() for a local time in the DST gap.
            spring_gap_local_s = int(datetime(2024, 3, 10, 2, 30).astimezone().timestamp())
            cases = (
                ("1970-01-01", 18_000 * NS_PER_SECOND, 18_000 * NS_PER_SECOND, 18_000 * NS_PER_SECOND),
                ("2024-03-10T02:30:00", 1_710_037_800 * NS_PER_SECOND, spring_gap_local_s * NS_PER_SECOND, 1_710_055_800 * NS_PER_SECOND),
                ("2024-03-10T02:30:00.123456789", 1_710_055_800_123_456_789, 1_710_055_800_123_456_789, 1_710_055_800_123_456_789),
                ("2024-11-03T01:30:00", 1_730_597_400 * NS_PER_SECOND, 1_730_611_800 * NS_PER_SECOND, 1_730_611_800 * NS_PER_SECOND),
                ("2024-11-03T01:30:00.123456789", 1_730_611_800_123_456_789, 1_730_611_800_123_456_789, 1_730_611_800_123_456_789),
                ("2024-11-03T01:30:00.123456789-05:00", 1_730_615_400_123_456_789, 1_730_615_400_123_456_789, 1_730_615_400_123_456_789),
            )
            for text, expected_from_iso_ns, expected_constructor_ns, expected_scalar_ns in cases:
                with self.subTest(text=text):
                    self.assertEqual(int(iTSns.from_iso(text, False)), expected_from_iso_ns)
                    self.assertEqual(int(iTSns(text, False)), expected_constructor_ns)
                    self._assert_scalar_units(text, expected_scalar_ns, utc=False)
        finally:
            if previous_tz is None:
                del os.environ["TZ"]
            else:
                os.environ["TZ"] = previous_tz
            time.tzset()

    def test_scalar_offsets_can_cross_datetime_calendar_limits(self) -> None:
        cases = (("0001-01-01T00:00:00+01:00", -62_135_600_400), ("9999-12-31T23:59:59-01:00", 253_402_304_399))

        for text, expected_seconds in cases:
            self._assert_scalar_units(text, expected_seconds * NS_PER_SECOND)

    def test_concurrent_parsing_preserves_nanoseconds_on_generated_inputs(self) -> None:
        worker_count = 8
        ready = Barrier(worker_count, timeout=10)
        random = Random(107)
        inputs = []
        for _ in range(worker_count * 32):
            seconds = random.randrange(-2_000_000_000, 2_000_000_000)
            subsecond_ns = random.randrange(NS_PER_SECOND)
            offset = timezone(timedelta(minutes=random.randrange(-12 * 60, 14 * 60 + 1)))
            local = (EPOCH + timedelta(seconds=seconds)).astimezone(offset)
            offset_text = local.strftime("%z")
            text = f"{local:%Y-%m-%dT%H:%M:%S}.{subsecond_ns:09d}{offset_text[:3]}:{offset_text[3:]}"
            inputs.append((text, seconds * NS_PER_SECOND + subsecond_ns))

        def parse_batch(worker_index: int) -> list[tuple[int, int, int]]:
            ready.wait()
            return [(tsx.parse_iso_ns(text), int(iTSns.from_iso(text)), int(iTSns(text))) for text, _ in inputs[worker_index::worker_count]]

        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            actual = list(executor.map(parse_batch, range(worker_count)))

        for worker_index, batch in enumerate(actual):
            expected = [(expected_ns, expected_ns, expected_ns) for _, expected_ns in inputs[worker_index::worker_count]]
            self.assertEqual(batch, expected)


class TestITsNsIsoCompatibility(TestCase):
    @skipUnless(find_spec("tsx._iso_native") is not None, "Requires the native wheel")
    def test_native_constructor_uses_no_python_frames_for_exact_string_or_int(self) -> None:
        python_calls: list[str] = []

        def record_python_call(frame: FrameType, event: str, _arg: object) -> None:
            if event == "call":
                python_calls.append(frame.f_code.co_qualname)

        previous_profile = sys.getprofile()
        for source, expected_ns in (("1970-01-01T00:00:00.123456789Z", 123_456_789), (17, 17)):
            with self.subTest(source=source):
                python_calls.clear()
                try:
                    sys.setprofile(record_python_call)
                    value = iTSns(source)
                finally:
                    sys.setprofile(previous_profile)

                self.assertIs(type(value), iTSns)
                self.assertEqual(int(value), expected_ns)
                self.assertEqual(python_calls, [])

        self.assertNotIsInstance(iTSns.__new__, partial)
        self.assertNotIn("__new__", vars(iTSns))

    def test_constructor_retains_public_signature(self) -> None:
        parameters = tuple(signature(iTSns).parameters.values())
        expected = (
            Parameter("ts", Parameter.POSITIONAL_OR_KEYWORD, annotation=int | float | str),
            Parameter("utc", Parameter.POSITIONAL_OR_KEYWORD, default=True, annotation=bool),
        )

        self.assertEqual(parameters, expected)

    def test_constructor_supports_keywords_and_explicit_new(self) -> None:
        text = "1970-01-01T00:00:00.123456789Z"

        by_keyword = iTSns(ts=text, utc=False)
        by_position = iTSns(text, False)
        explicit_new = iTSns.__new__(iTSns, ts=text, utc=False)

        for value in (by_keyword, by_position, explicit_new):
            self.assertIs(type(value), iTSns)
            self.assertEqual(int(value), 123_456_789)

    def test_constructor_rejects_missing_duplicate_and_unexpected_arguments(self) -> None:
        self.assertRaises(TypeError, iTSns)
        self.assertRaises(TypeError, iTSns, 1, True, False)
        self.assertRaises(TypeError, iTSns, 1, ts=2)
        self.assertRaises(TypeError, iTSns, 1, unknown=True)

    def test_subclass_init_receives_original_arguments(self) -> None:
        class InitializedTimestamp(iTSns):
            def __init__(self, ts: int | str, utc: bool = True) -> None:
                self.initialized_with = (ts, utc)

        text = "1970-01-01T00:00:00.123456789Z"
        value = InitializedTimestamp(ts=text, utc=False)

        self.assertIs(type(value), InitializedTimestamp)
        self.assertEqual(int(value), 123_456_789)
        self.assertEqual(value.initialized_with, (text, False))
        self.assertIs(iTSns(value), value)

    def test_subclass_copy_and_pickle_preserve_type_value_and_state(self) -> None:
        value = TaggedTimestamp("1970-01-01T00:00:00.123456789Z")
        value.tag = "meter"

        restored_values = [copy(value), deepcopy(value)]
        for protocol in range(pickle.HIGHEST_PROTOCOL + 1):
            with self.subTest(protocol=protocol):
                restored_values.append(pickle.loads(pickle.dumps(value, protocol)))

        for restored in restored_values:
            self.assertIs(type(restored), TaggedTimestamp)
            self.assertEqual(int(restored), 123_456_789)
            self.assertEqual(restored.tag, "meter")

    def test_subclass_pickle_honors_custom_reduce_in_every_protocol(self) -> None:
        class CustomReductionTimestamp(iTSns):
            def __reduce__(self) -> tuple[type[int], tuple[int]]:
                return int, (int(self) + 71,)

        value = CustomReductionTimestamp(123_456_789)

        for protocol in range(pickle.HIGHEST_PROTOCOL + 1):
            with self.subTest(protocol=protocol):
                restored = pickle.loads(pickle.dumps(value, protocol))

                self.assertIs(type(restored), int)
                self.assertEqual(restored, 123_456_860)

    def test_subclass_pickle_can_extend_the_parent_reduction(self) -> None:
        value = ExtendedReductionTimestamp(123_456_789)
        value.tag = "meter"

        for protocol in range(pickle.HIGHEST_PROTOCOL + 1):
            with self.subTest(protocol=protocol):
                restored = pickle.loads(pickle.dumps(value, protocol))

                self.assertIs(type(restored), ExtendedReductionTimestamp)
                self.assertEqual(int(restored), 123_456_789)
                self.assertEqual(vars(restored), {"tag": "meter", "reduced_by": "subclass"})

    def test_subclass_pickle_can_unpack_the_parent_reduction_without_state(self) -> None:
        value = StatelessReductionTimestamp(123_456_789)

        for protocol in range(pickle.HIGHEST_PROTOCOL + 1):
            with self.subTest(protocol=protocol):
                restored = pickle.loads(pickle.dumps(value, protocol))

                self.assertIs(type(restored), StatelessReductionTimestamp)
                self.assertEqual(int(restored), 123_456_789)

    def test_legacy_pickle_skips_restoring_empty_state(self) -> None:
        value = EmptyStateTimestamp(123_456_789)

        for protocol in (0, 1):
            with self.subTest(protocol=protocol):
                restored = pickle.loads(pickle.dumps(value, protocol))

                self.assertIs(type(restored), EmptyStateTimestamp)
                self.assertEqual(int(restored), 123_456_789)
                self.assertEqual(vars(restored), {})

    def test_subclass_pickle_uses_class_hook_when_instance_state_shadows_it(self) -> None:
        value = KeywordTimestamp(17, add=2)
        del value.constructed_with
        vars(value)["__getnewargs_ex__"] = "metadata"

        for protocol in range(pickle.HIGHEST_PROTOCOL + 1):
            with self.subTest(protocol=protocol):
                restored = pickle.loads(pickle.dumps(value, protocol))

                self.assertIs(type(restored), KeywordTimestamp)
                self.assertEqual(int(restored), 19)
                self.assertEqual(vars(restored)["__getnewargs_ex__"], "metadata")
                if protocol >= 2:
                    self.assertEqual(restored.constructed_with, (17, 2))

    def test_short_basic_form_preserves_constructor_and_from_iso_results(self) -> None:
        text = "99991231T2359Z"

        self.assertEqual(int(iTSns(text)), 253_402_300_740_000_000_000)
        self.assertEqual(int(iTSns.from_iso(text)), 253_402_300_739_999_989_760)

    @skipUnless(sys.version_info >= (3, 11), "Requires datetime.fromisoformat as the legacy parser")
    def test_fractional_offset_preserves_constructor_and_from_iso_results(self) -> None:
        text = "1970-01-01T00:00:00+00:00:30.5"

        self.assertEqual(int(iTSns(text)), -30_500_000_000)
        self.assertEqual(int(iTSns.from_iso(text)), -29_500_000_000)

    def test_offset_crossing_calendar_minimum_preserves_overflow_error(self) -> None:
        text = "0001-01-01T00:00:00+01:00"

        for parse in (iTSns.from_iso, iTSns):
            with self.subTest(parse=parse), self.assertRaises(OverflowError):
                parse(text)

    def test_object_parsing_preserves_nanoseconds_at_and_beyond_signed_int64_limits(self) -> None:
        cases = (
            ("1677-09-21T00:12:43.145224191Z", -(2**63) - 1),
            ("1677-09-21T00:12:43.145224192Z", -(2**63)),
            ("2262-04-11T23:47:16.854775807Z", 2**63 - 1),
            ("2262-04-11T23:47:16.854775808Z", 2**63),
        )

        for text, expected_ns in cases:
            for parse in (iTSns, iTSns.from_iso):
                with self.subTest(text=text, parse=parse):
                    value = parse(text)

                    self.assertIs(type(value), iTSns)
                    self.assertEqual(int(value), expected_ns)

    def test_from_iso_and_constructor_produce_exact_public_type_with_pickle_round_trip(self) -> None:
        text = "2025-11-02T13:45:14.012345678Z"

        for parse in (iTSns.from_iso, iTSns):
            value = parse(text)
            restored = pickle.loads(pickle.dumps(value))

            with self.subTest(parse=parse):
                self.assertIs(type(value), iTSns)
                self.assertIsInstance(value, int)
                self.assertEqual(int(value), 1_762_091_114_012_345_678)
                self.assertIs(type(restored), iTSns)
                self.assertEqual(int(restored), int(value))

    def test_parsed_object_preserves_conversion_rounding(self) -> None:
        value = iTSns.from_iso("1969-12-31T23:59:59.999999999Z")

        for converted, expected_type in ((value.as_usec(), iTSus), (value.as_msec(), iTSms), (value.as_sec(), iTS)):
            with self.subTest(expected_type=expected_type):
                self.assertIs(type(converted), expected_type)
                self.assertEqual(int(converted), 0)
        self.assertIs(value.as_nsec(), value)

    def test_parsed_object_preserves_nanosecond_arithmetic(self) -> None:
        value = iTSns.from_iso("1969-12-31T23:59:59.999999999Z")

        for result, expected_ns in ((value + 1, 0), (value + dTS("2ns"), 1), (value - timedelta(microseconds=1), -1_001)):
            with self.subTest(expected_ns=expected_ns):
                self.assertIs(type(result), iTSns)
                self.assertEqual(int(result), expected_ns)

    def test_numeric_construction_preserves_source_unit_and_rounding(self) -> None:
        cases = ((17, 17), (1.5, 2), (iTS(-1), -1_000_000_000), (iTSms(-1), -1_000_000), (iTSus(-1), -1_000), (TS(-1), -1_000_000_000))

        for source, expected_ns in cases:
            value = iTSns(source)

            with self.subTest(source_type=type(source), expected_ns=expected_ns):
                self.assertIs(type(value), iTSns)
                self.assertEqual(int(value), expected_ns)
        value = iTSns(-1)
        self.assertIs(iTSns(value), value)

    def test_mixed_precision_subclass_construction_prefers_milliseconds_over_identity(self) -> None:
        class MillisecondNanoseconds(iTSns, iTSms):
            pass

        source = MillisecondNanoseconds(17)
        converted = MillisecondNanoseconds(source)

        self.assertIs(type(converted), MillisecondNanoseconds)
        self.assertIsNot(converted, source)
        self.assertEqual(int(converted), 17_000_000)

    def test_subclass_from_iso_dispatches_through_overridden_new(self) -> None:
        class AdjustedTimestamp(iTSns):
            def __new__(cls, ts: int | str, utc: bool = True) -> "AdjustedTimestamp":
                if isinstance(ts, int):
                    ts += 71
                return super().__new__(cls, ts, utc)

        text = "1970-01-01T00:00:00.123456789Z"

        from_iso_value = AdjustedTimestamp.from_iso(text)
        constructed_value = AdjustedTimestamp(text)

        self.assertIs(type(from_iso_value), AdjustedTimestamp)
        self.assertEqual(int(from_iso_value), 123_456_860)
        self.assertIs(type(constructed_value), AdjustedTimestamp)
        self.assertEqual(int(constructed_value), 123_456_789)
