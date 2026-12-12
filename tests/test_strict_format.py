from unittest import TestCase

from tsx import iTS, iTSms, iTSns, iTSus


class TestStrictFormat(TestCase):
    def test_basic_and_date_reject_invalid_separators(self) -> None:
        for timestamp_type in (iTS, iTSms, iTSus, iTSns):
            timestamp = timestamp_type(0)
            for method in (timestamp.iso_basic, timestamp.iso_date):
                for separator in ("ab", "é", "%", "\0"):
                    with self.subTest(timestamp_type=timestamp_type, method=method.__name__, separator=separator):
                        with self.assertRaises(ValueError):
                            method(sep=separator)
                with self.assertRaises(TypeError):
                    method(sep=1)

    def test_extended_rejects_invalid_separators(self) -> None:
        for timestamp_type in (iTS, iTSms, iTSus, iTSns):
            timestamp = timestamp_type(0)
            for separator in ("", "ab", "é"):
                with self.subTest(timestamp_type=timestamp_type, separator=separator):
                    with self.assertRaises(ValueError):
                        timestamp.isoformat(sep=separator)
            with self.assertRaises(TypeError):
                timestamp.isoformat(sep=1)

    def test_basic_and_date_require_boolean_zulu_flag(self) -> None:
        for timestamp_type in (iTS, iTSms, iTSus, iTSns):
            timestamp = timestamp_type(0)
            for method in (timestamp.iso_basic, timestamp.iso_date):
                for value in (0, 1, None):
                    with self.subTest(timestamp_type=timestamp_type, method=method.__name__, value=value):
                        with self.assertRaises(TypeError):
                            method(use_zulu=value)

    def test_valid_separator_and_boolean_values(self) -> None:
        timestamp = iTS(0)
        self.assertEqual(timestamp.iso_basic(sep="", use_zulu=True), "19700101000000Z")
        self.assertEqual(timestamp.iso_date(sep="/", use_zulu=False), "1970/01/01")
        self.assertEqual(timestamp.isoformat(sep=" "), "1970-01-01 00:00:00Z")

    def test_integer_overflow_and_unsupported_dates_are_explicit(self) -> None:
        for value in (-(1 << 63) - 2048, 1 << 63):
            with self.subTest(value=value):
                with self.assertRaises(OverflowError):
                    iTS(value).iso_basic()
        for value in (-62135596801, 253402300800, -30610224001):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    iTS(value).iso_date()
