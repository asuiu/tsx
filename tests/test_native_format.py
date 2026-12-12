import sys
from datetime import datetime, timezone
from types import FrameType
from unittest import TestCase

from tsx import iTS, iTSms, iTSns, iTSus


class TestIntegerTimestampSerialization(TestCase):
    def test_nanosecond_isoformat_bypasses_python_for_native_options(self) -> None:
        timestamp = iTSns(1)
        calls = []

        def profile(frame: FrameType, event: str, _arg: object) -> None:
            if event == "call":
                calls.append(frame.f_code.co_qualname)

        previous_profile = sys.getprofile()
        try:
            sys.setprofile(profile)
            default = timestamp.isoformat()
            separated = timestamp.isoformat(sep=" ")
            seconds = timestamp.isoformat(sep=" ", timespec="seconds")
        finally:
            sys.setprofile(previous_profile)
        self.assertEqual(calls, [])
        self.assertEqual(default, "1970-01-01T00:00:00.000000001Z")
        self.assertEqual(separated, "1970-01-01 00:00:00.000000001Z")
        self.assertEqual(seconds, "1970-01-01 00:00:00Z")

    def test_year_zero_nanosecond_round_trip(self) -> None:
        text = "0000-01-01T00:00:00.999999999"
        count = -62_167_219_199_000_000_001
        ts = iTSns(text)
        self.assertEqual(int(ts), count)
        self.assertEqual(int(iTSns.from_iso(text)), count)
        self.assertEqual(ts.isoformat(), text + "Z")
        self.assertEqual(ts.iso_basic(), "00000101-000000.999999999Z")
        self.assertEqual(iTSns(ts.iso_basic()), ts)
        self.assertEqual(iTSns("0000-02-29T00:00:00Z").isoformat(), "0000-02-29T00:00:00.000000000Z")
        with self.assertRaises(ValueError):
            iTSns("0000-02-30T00:00:00Z")
        with self.assertRaises(ValueError):
            iTSns(-62_167_219_200_000_000_001).iso_basic()

    def test_auto_retains_precision_before_epoch(self) -> None:
        for cls, expected in ((iTSms, "1969-12-31T23:59:59.999Z"), (iTSus, "1969-12-31T23:59:59.999999Z"), (iTSns, "1969-12-31T23:59:59.999999999Z")):
            with self.subTest(cls=cls):
                self.assertEqual(cls(-1).isoformat(), expected)

    def test_timespec_retains_microsecond_rounding_for_nanosecond_timestamps(self) -> None:
        tie = iTSns(-500)
        past_tie = iTSns(-499)

        self.assertEqual(tie.isoformat(timespec="microseconds"), "1969-12-31T23:59:59.999999Z")
        self.assertEqual(past_tie.isoformat(timespec="microseconds"), "1970-01-01T00:00:00.000000Z")
        self.assertEqual(past_tie.isoformat(timespec="milliseconds"), "1970-01-01T00:00:00.000Z")
        self.assertEqual(past_tie.isoformat(timespec="minutes"), "1970-01-01T00:00Z")

    def test_nanosecond_alias_and_zoned_formats_keep_datetime_precision(self) -> None:
        timestamp = iTSns(-500)

        self.assertEqual(timestamp.iso(), "1969-12-31T23:59:59.999999Z")
        self.assertEqual(timestamp.iso_tz(timezone.utc), "1969-12-31T23:59:59.999999Z")

    def test_basic_and_date_forms(self) -> None:
        timestamp = iTSns(951_782_400_000_000_001)

        self.assertEqual(timestamp.iso_basic(), "20000229-000000.000000001Z")
        self.assertEqual(timestamp.iso_basic(sep="", use_zulu=False), "20000229000000.000000001")
        self.assertEqual(timestamp.iso_date(sep="/", use_zulu=True), "2000/02/29Z")
        self.assertEqual(timestamp.iso_date_basic(), "20000229")

    def test_nanosecond_range_and_sentinel(self) -> None:
        min_int64 = -(2**63)
        max_int64 = 2**63 - 1

        self.assertEqual(iTSns(min_int64 + 1).isoformat(), "1677-09-21T00:12:43.145224193Z")
        self.assertEqual(iTSns(max_int64).isoformat(), "2262-04-11T23:47:16.854775807Z")
        self.assertEqual(iTSns(min_int64).isoformat(), "NaTZ")
        self.assertEqual(iTSns(max_int64 + 1).isoformat(), "2262-04-11T23:47:16.854775808Z")
        self.assertEqual(iTSns(min_int64 - 1).isoformat(), "1677-09-21T00:12:43.145224191Z")

    def test_wide_nanosecond_formatting(self) -> None:
        text = "9999-12-31T23:59:59.999999999"
        value = iTSns(text)
        self.assertEqual(int(value), 253_402_300_799_999_999_999)
        self.assertEqual(value.iso_basic(), "99991231-235959.999999999Z")
        self.assertEqual(value.iso_basic(use_zulu=False, sep="T"), "99991231T235959.999999999")
        self.assertEqual(value.isoformat(), text + "Z")
        self.assertEqual(iTSns("1000-01-01T00:00:00.000000001Z").iso_basic(), "10000101-000000.000000001Z")
        for value in (253_402_300_800_000_000_000, 1 << 200, -(1 << 200)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                iTSns(value).iso_basic()

    def test_extended_milliseconds_span_datetime_year_limits(self) -> None:
        self.assertEqual(iTSms(-62_135_596_800_000).isoformat(), "0001-01-01T00:00:00.000Z")
        self.assertEqual(iTSms(253_402_300_799_999).isoformat(), "9999-12-31T23:59:59.999Z")

    def test_seconds_follow_platform_datetime_range(self) -> None:
        for value in (-62_135_596_800, -1, 0, 253_402_300_799):
            with self.subTest(value=value):
                timestamp = iTS(value)
                try:
                    expected = datetime.fromtimestamp(value, tz=timezone.utc).isoformat().replace("+00:00", "Z")
                except (OSError, OverflowError, ValueError) as error:
                    with self.assertRaises(type(error)):
                        timestamp.isoformat()
                else:
                    self.assertEqual(timestamp.isoformat(), expected)

    def test_formatting_keeps_unicode_and_custom_nanosecond_separators(self) -> None:
        with self.assertRaises(ValueError):
            iTSms(0).isoformat(sep="·")
        with self.assertRaises(ValueError):
            iTSns(0).isoformat(sep=" at ")
        self.assertEqual(iTSns(-(2**63)).isoformat(sep="!"), "Na!Z")

    def test_datetime_separator_preserves_legacy_midnight_replacement(self) -> None:
        self.assertEqual(iTS(0).isoformat(sep="+"), "1970-01-01Z:00Z")
        self.assertEqual(iTSns(0).isoformat(sep="+"), "1970-01-01+00:00:00.000000000Z")
