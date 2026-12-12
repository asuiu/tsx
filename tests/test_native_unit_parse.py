from unittest import TestCase

from tsx import iTS, iTSms, iTSns, iTSus, parse_iso_ms, parse_iso_s


class TestNativeIntegerTimestampParsing(TestCase):
    def test_seconds_and_milliseconds_keep_legacy_half_even_rounding(self) -> None:
        cases = (
            (iTS, parse_iso_s, "1970-01-01T00:00:01.500000Z", 2, 1),
            (iTS, parse_iso_s, "1969-12-31T23:59:58.500000Z", -2, -2),
            (iTSms, parse_iso_ms, "1970-01-01T00:00:00.001500Z", 2, 1),
            (iTSms, parse_iso_ms, "1969-12-31T23:59:59.998500Z", -2, -2),
            (iTSms, parse_iso_ms, "1970-01-01T00:00:00.000500999Z", 0, 0),
        )
        for timestamp, parse_scalar, text, rounded, floored in cases:
            with self.subTest(timestamp=timestamp, text=text):
                self.assertEqual(int(timestamp(text)), rounded)
                self.assertEqual(int(timestamp.from_iso(text)), rounded)
                self.assertEqual(parse_scalar(text), floored)

    def test_microsecond_constructor_keeps_digits_that_float_factory_rounds(self) -> None:
        text = "2500-01-01T12:56:59.123457Z"

        constructed = iTSus(text)
        converted = iTSus.from_iso(text)

        self.assertEqual(int(constructed), 16_725_272_219_123_457)
        self.assertEqual(int(converted), 16_725_272_219_123_456)

    def test_explicit_offset_wins_in_non_utc_mode(self) -> None:
        text = "1970-01-01T00:00:00.123456789-02:30"
        cases = ((iTS, 9_000), (iTSms, 9_000_123), (iTSus, 9_000_123_456), (iTSns, 9_000_123_456_789))

        for timestamp, expected in cases:
            with self.subTest(timestamp=timestamp):
                self.assertEqual(int(timestamp(text, utc=False)), expected)
                self.assertEqual(int(timestamp.from_iso(text, utc=False)), expected)

    def test_iso_basic_round_trips_at_each_integer_precision(self) -> None:
        values = (iTS(1_700_000_000), iTSms(1_700_000_000_123), iTSus(1_700_000_000_123_456), iTSns(1_700_000_000_123_456_789))

        for value in values:
            timestamp = type(value)
            text = value.iso_basic(use_zulu=True)

            with self.subTest(timestamp=timestamp):
                self.assertEqual(int(timestamp(text)), int(value))
                self.assertEqual(int(timestamp.from_iso(text)), int(value))
