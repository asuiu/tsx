from importlib.util import find_spec
from unittest import TestCase, skipUnless

from tsx import iTS, iTSms, iTSns, iTSus


class TestIntegerTimestampParity(TestCase):
    def test_default_formatting_preserves_each_precision_and_zulu_default(self) -> None:
        cases = (
            (iTS, "1970-01-01T00:00:00Z", "19700101-000000"),
            (iTSms, "1970-01-01T00:00:00.000Z", "19700101-000000.000Z"),
            (iTSus, "1970-01-01T00:00:00.000000Z", "19700101-000000.000000Z"),
            (iTSns, "1970-01-01T00:00:00.000000000Z", "19700101-000000.000000000Z"),
        )
        for timestamp_type, extended, basic in cases:
            with self.subTest(timestamp_type=timestamp_type):
                timestamp = timestamp_type(0)

                self.assertEqual(timestamp.isoformat(), extended)
                self.assertEqual(timestamp.iso_basic(), basic)
                self.assertEqual(timestamp.iso_date(), "1970-01-01")
                self.assertEqual(timestamp.isoformat(sep=" ", timespec="seconds"), "1970-01-01 00:00:00Z")
                self.assertEqual(timestamp.iso_date(sep="/", use_zulu=True), "1970/01/01Z")

    def test_construction_from_same_type_keeps_integer_identity(self) -> None:
        for timestamp_type in (iTS, iTSms, iTSus, iTSns):
            with self.subTest(timestamp_type=timestamp_type):
                timestamp = timestamp_type(-1)

                self.assertIsInstance(timestamp, int)
                self.assertIs(timestamp_type(timestamp), timestamp)
                self.assertEqual(int(timestamp), -1)

    def test_typed_builders_preserve_raw_units_and_constructor_string_semantics(self) -> None:
        text = "1969-12-31T23:59:59.998500Z"
        for timestamp_type in (iTS, iTSms, iTSus, iTSns):
            with self.subTest(timestamp_type=timestamp_type):
                integer = timestamp_type.from_int(-123)
                parsed = timestamp_type.from_str(text)

                self.assertIs(type(integer), timestamp_type)
                self.assertEqual(int(integer), -123)
                self.assertIs(type(parsed), timestamp_type)
                self.assertEqual(parsed, timestamp_type(text))

    @skipUnless(find_spec("numpy") is not None, "requires NumPy")
    def test_int64_builders_preserve_values_and_types(self) -> None:
        import numpy as np

        source = np.array([-123, 0, 456], dtype=np.int64)
        for timestamp_type in (iTS, iTSms, iTSus, iTSns):
            with self.subTest(timestamp_type=timestamp_type):
                scalar = timestamp_type.from_int64(np.int64(-123))
                timestamps = timestamp_type.from_int64_array(source)
                restored = timestamp_type.to_int64_array(timestamps)

                self.assertIs(type(scalar), timestamp_type)
                self.assertEqual(int(scalar), -123)
                self.assertTrue(all(type(timestamp) is timestamp_type for timestamp in timestamps))
                np.testing.assert_array_equal(restored, source)
