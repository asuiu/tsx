import os
import pickle
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from random import Random
from threading import Barrier
from unittest import TestCase, skipUnless

from aicodesign import ai_draft

import tsx
from tsx import TS, iTS, iTSms, iTSns, iTSus
from tsx.ts import dTS


NS_PER_SECOND = 1_000_000_000
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MODEL = "gpt-6.2-sol"


@ai_draft(MODEL, show_warning=False)
class TestIsoParser(TestCase):
    @ai_draft(MODEL, show_warning=False)
    def _assert_scalar_units(self, text: str, expected_ns: int, *, utc: bool = True) -> None:
        for parse, divisor in ((tsx.parse_iso_ns, 1), (tsx.parse_iso_us, 1_000), (tsx.parse_iso_ms, 1_000_000), (tsx.parse_iso_s, NS_PER_SECOND)):
            with self.subTest(text=text, divisor=divisor, utc=utc):
                value = parse(text, utc=utc)

                self.assertIs(type(value), int)
                self.assertEqual(value, expected_ns // divisor)

    @ai_draft(MODEL, show_warning=False)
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

    @ai_draft(MODEL, show_warning=False)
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

    @ai_draft(MODEL, show_warning=False)
    def test_short_basic_form_at_calendar_maximum_retains_integer_precision(self) -> None:
        self._assert_scalar_units("99991231T2359Z", 253_402_300_740_000_000_000)

    @skipUnless(sys.version_info >= (3, 11), "Requires datetime.fromisoformat as the legacy parser")
    @ai_draft(MODEL, show_warning=False)
    def test_scalar_units_apply_fractional_offset_before_flooring(self) -> None:
        self._assert_scalar_units("1970-01-01T00:00:00+00:00:30.5", -30_500_000_000)
        self._assert_scalar_units("1970-01-01T00:00:00.123456789+00:00:30.5", -30_376_543_211)

    @ai_draft(MODEL, show_warning=False)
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
    @ai_draft(MODEL, show_warning=False)
    def test_datetime_parser_preserves_unicode_separator_and_embedded_nul_behavior(self) -> None:
        cases = (
            "1970-01-01🗓00:00:02.123456789Z",
            "1970-01-01\0" "00:00:02.123456789Z",
            "1970-01-01T00:00:02.123456789Z\0tail",
        )

        for text in cases:
            with self.subTest(text=text):
                self.assertEqual(int(iTSns.from_iso(text)), 2_123_456_789)
                self.assertEqual(int(iTSns(text)), 2_123_456_789)
                self._assert_scalar_units(text, 2_123_456_789)

    @ai_draft(MODEL, show_warning=False)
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

    @ai_draft(MODEL, show_warning=False)
    def test_parse_timestamp_requires_str(self) -> None:
        for parse in (tsx.parse_iso_ns, tsx.parse_iso_us, tsx.parse_iso_ms, tsx.parse_iso_s, iTSns.from_iso):
            for invalid_input in (None, b"1970-01-01", 0):
                with self.subTest(parse=parse, invalid_input=invalid_input):
                    self.assertRaises(TypeError, parse, invalid_input)

    @ai_draft(MODEL, show_warning=False)
    def test_scalar_utc_argument_is_keyword_only(self) -> None:
        for parse in (tsx.parse_iso_ns, tsx.parse_iso_us, tsx.parse_iso_ms, tsx.parse_iso_s):
            with self.subTest(parse=parse):
                self.assertRaises(TypeError, parse, "1970-01-01", False)

    @ai_draft(MODEL, show_warning=False)
    def test_end_of_day_depends_on_legacy_iso_parser(self) -> None:
        text = "1970-01-01T24:00:00Z"

        if sys.version_info < (3, 11) or sys.version_info >= (3, 15):
            self.assertEqual(int(iTSns.from_iso(text)), 86_400 * NS_PER_SECOND)
            self.assertEqual(int(iTSns(text)), 86_400 * NS_PER_SECOND)
            self._assert_scalar_units(text, 86_400 * NS_PER_SECOND)
        else:
            for parse in (iTSns.from_iso, iTSns):
                with self.subTest(parse=parse), self.assertRaises(ValueError):
                    parse(text)
            for scalar_parse in (tsx.parse_iso_ns, tsx.parse_iso_us, tsx.parse_iso_ms, tsx.parse_iso_s):
                with self.subTest(parse=scalar_parse), self.assertRaises(ValueError):
                    scalar_parse(text)

    @skipUnless(hasattr(time, "tzset"), "Requires POSIX local timezone rules")
    @ai_draft(MODEL, show_warning=False)
    def test_local_time_uses_legacy_dst_transition_and_precision_rules(self) -> None:
        previous_tz = os.environ.get("TZ")
        os.environ["TZ"] = "EST5EDT,M3.2.0/2,M11.1.0/2"

        try:
            time.tzset()
            # The constructor uses datetime.astimezone() for a local time in the DST gap.
            spring_gap_local_s = int(datetime(2024, 3, 10, 2, 30).astimezone().timestamp())
            cases = (
                ("1970-01-01", 18_000 * NS_PER_SECOND, 18_000 * NS_PER_SECOND),
                ("2024-03-10T02:30:00", 1_710_037_800 * NS_PER_SECOND, spring_gap_local_s * NS_PER_SECOND),
                ("2024-03-10T02:30:00.123456789", 1_710_055_800_123_456_789, 1_710_055_800_123_456_789),
                ("2024-11-03T01:30:00", 1_730_597_400 * NS_PER_SECOND, 1_730_611_800 * NS_PER_SECOND),
                ("2024-11-03T01:30:00.123456789", 1_730_611_800_123_456_789, 1_730_611_800_123_456_789),
                ("2024-11-03T01:30:00.123456789-05:00", 1_730_615_400_123_456_789, 1_730_615_400_123_456_789),
            )
            for text, expected_from_iso_ns, expected_constructor_ns in cases:
                with self.subTest(text=text):
                    self.assertEqual(int(iTSns.from_iso(text, False)), expected_from_iso_ns)
                    self.assertEqual(int(iTSns(text, False)), expected_constructor_ns)
                    self._assert_scalar_units(text, expected_from_iso_ns, utc=False)
        finally:
            if previous_tz is None:
                del os.environ["TZ"]
            else:
                os.environ["TZ"] = previous_tz
            time.tzset()

    @ai_draft(MODEL, show_warning=False)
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

        @ai_draft(MODEL, show_warning=False)
        def parse_batch(worker_index: int) -> list[tuple[int, int, int]]:
            ready.wait()
            return [(tsx.parse_iso_ns(text), int(iTSns.from_iso(text)), int(iTSns(text))) for text, _ in inputs[worker_index::worker_count]]

        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            actual = list(executor.map(parse_batch, range(worker_count)))

        for worker_index, batch in enumerate(actual):
            expected = [(expected_ns, expected_ns, expected_ns) for _, expected_ns in inputs[worker_index::worker_count]]
            self.assertEqual(batch, expected)


@ai_draft(MODEL, show_warning=False)
class TestITsNsIsoCompatibility(TestCase):
    @ai_draft(MODEL, show_warning=False)
    def test_short_basic_form_preserves_constructor_and_from_iso_results(self) -> None:
        text = "99991231T2359Z"

        self.assertEqual(int(iTSns(text)), 253_402_300_740_000_000_000)
        self.assertEqual(int(iTSns.from_iso(text)), 253_402_300_739_999_989_760)

    @skipUnless(sys.version_info >= (3, 11), "Requires datetime.fromisoformat as the legacy parser")
    @ai_draft(MODEL, show_warning=False)
    def test_fractional_offset_preserves_constructor_and_from_iso_results(self) -> None:
        text = "1970-01-01T00:00:00+00:00:30.5"

        self.assertEqual(int(iTSns(text)), -30_500_000_000)
        self.assertEqual(int(iTSns.from_iso(text)), -29_500_000_000)

    @ai_draft(MODEL, show_warning=False)
    def test_offset_crossing_calendar_minimum_preserves_overflow_error(self) -> None:
        text = "0001-01-01T00:00:00+01:00"

        for parse in (iTSns.from_iso, iTSns):
            with self.subTest(parse=parse), self.assertRaises(OverflowError):
                parse(text)

    @ai_draft(MODEL, show_warning=False)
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

    @ai_draft(MODEL, show_warning=False)
    def test_parsed_object_preserves_conversion_rounding(self) -> None:
        value = iTSns.from_iso("1969-12-31T23:59:59.999999999Z")

        for converted, expected_type in ((value.as_usec(), iTSus), (value.as_msec(), iTSms), (value.as_sec(), iTS)):
            with self.subTest(expected_type=expected_type):
                self.assertIs(type(converted), expected_type)
                self.assertEqual(int(converted), 0)
        self.assertIs(value.as_nsec(), value)

    @ai_draft(MODEL, show_warning=False)
    def test_parsed_object_preserves_nanosecond_arithmetic(self) -> None:
        value = iTSns.from_iso("1969-12-31T23:59:59.999999999Z")

        for result, expected_ns in ((value + 1, 0), (value + dTS("2ns"), 1), (value - timedelta(microseconds=1), -1_001)):
            with self.subTest(expected_ns=expected_ns):
                self.assertIs(type(result), iTSns)
                self.assertEqual(int(result), expected_ns)

    @ai_draft(MODEL, show_warning=False)
    def test_numeric_construction_preserves_source_unit_and_rounding(self) -> None:
        cases = ((17, 17), (1.5, 2), (iTS(-1), -1_000_000_000), (iTSms(-1), -1_000_000), (iTSus(-1), -1_000), (TS(-1), -1_000_000_000))

        for source, expected_ns in cases:
            value = iTSns(source)  # type: ignore[arg-type]

            with self.subTest(source_type=type(source), expected_ns=expected_ns):
                self.assertIs(type(value), iTSns)
                self.assertEqual(int(value), expected_ns)
        value = iTSns(-1)
        self.assertIs(iTSns(value), value)

    @ai_draft(MODEL, show_warning=False)
    def test_subclass_from_iso_dispatches_through_overridden_new(self) -> None:
        @ai_draft(MODEL, show_warning=False)
        class AdjustedTimestamp(iTSns):
            @ai_draft(MODEL, show_warning=False)
            def __new__(cls, ts: int | str, utc: bool = True) -> "AdjustedTimestamp":
                if isinstance(ts, int):
                    ts += 71
                return super().__new__(cls, ts, utc)  # type: ignore[no-any-return]

        text = "1970-01-01T00:00:00.123456789Z"

        from_iso_value = AdjustedTimestamp.from_iso(text)
        constructed_value = AdjustedTimestamp(text)

        self.assertIs(type(from_iso_value), AdjustedTimestamp)
        self.assertEqual(int(from_iso_value), 123_456_860)
        self.assertIs(type(constructed_value), AdjustedTimestamp)
        self.assertEqual(int(constructed_value), 123_456_789)
