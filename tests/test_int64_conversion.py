from unittest import SkipTest, TestCase

from tsx import iTS, iTSms, iTSns, iTSus

try:
    import numpy as np
except ModuleNotFoundError as exc:
    if exc.name != "numpy":
        raise
    raise SkipTest("requires NumPy") from exc

INT64_VALUES = (-(1 << 63), -7, 0, (1 << 63) - 1)


class TestInt64Conversion(TestCase):
    def test_from_array_preserves_signed_int64_range_and_timestamp_type(self) -> None:
        source = np.array(INT64_VALUES, dtype=np.int64)

        timestamps = iTSns.from_int64_array(source)

        self.assertIsInstance(timestamps, list)
        self.assertEqual(list(map(int, timestamps)), list(INT64_VALUES))
        for timestamp in timestamps:
            self.assertIs(type(timestamp), iTSns)

    def test_from_array_accepts_readonly_strided_data(self) -> None:
        source = np.array([3, 5, 7, 11, 13], dtype=np.int64)[::-2]
        source.flags.writeable = False

        timestamps = iTSns.from_int64_array(source)

        self.assertEqual(list(map(int, timestamps)), [13, 7, 3])

    def test_from_array_accepts_non_native_byte_order(self) -> None:
        dtype = np.dtype(np.int64).newbyteorder("S")
        source = np.array(INT64_VALUES, dtype=dtype)

        timestamps = iTSns.from_int64_array(source)

        self.assertEqual(list(map(int, timestamps)), list(INT64_VALUES))

    def test_from_array_accepts_unaligned_signed_int64_alias(self) -> None:
        storage = bytearray(1 + 8 * len(INT64_VALUES))
        source = np.ndarray(len(INT64_VALUES), dtype=np.longlong, buffer=storage, offset=1)
        source[:] = INT64_VALUES

        timestamps = iTSns.from_int64_array(source)

        self.assertEqual(list(map(int, timestamps)), list(INT64_VALUES))

    def test_from_array_accepts_empty_input(self) -> None:
        self.assertEqual(iTSns.from_int64_array(np.empty(0, dtype=np.int64)), [])

    def test_from_array_rejects_non_array_and_incompatible_dtypes(self) -> None:
        for source in ([1], np.array([1], dtype=np.int32), np.array([1], dtype=np.uint64), np.array([1], dtype=np.float64)):
            with self.subTest(source=source):
                with self.assertRaises(TypeError):
                    iTSns.from_int64_array(source)

    def test_from_array_rejects_non_vector_shape(self) -> None:
        for source in (np.array(1, dtype=np.int64), np.array([[1]], dtype=np.int64)):
            with self.subTest(shape=source.shape):
                with self.assertRaises(ValueError):
                    iTSns.from_int64_array(source)

    def test_from_array_rejects_missing_values_in_a_masked_array(self) -> None:
        source = np.ma.array([1, 2], dtype=np.int64, mask=[False, True])

        with self.assertRaises(TypeError):
            iTSns.from_int64_array(source)

    def test_to_array_packs_full_range_from_an_iterable(self) -> None:
        class IndexValue:
            def __index__(self) -> int:
                return 0

        values = (iTSns(INT64_VALUES[0]), np.int64(INT64_VALUES[1]), IndexValue(), INT64_VALUES[3])

        result = iTSns.to_int64_array(iter(values))

        self.assertEqual(result.dtype, np.dtype(np.int64))
        self.assertEqual(result.shape, (4,))
        self.assertEqual(result.tolist(), list(INT64_VALUES))
        result[0] = 33  # pylint: disable=unsupported-assignment-operation
        self.assertEqual(result[0], 33)  # pylint: disable=unsubscriptable-object

    def test_to_array_returns_empty_int64_array(self) -> None:
        result = iTSns.to_int64_array([])

        self.assertEqual(result.dtype, np.dtype(np.int64))
        self.assertEqual(result.shape, (0,))

    def test_to_array_checks_both_overflow_directions(self) -> None:
        for value in (-(1 << 63) - 1, 1 << 63, np.uint64(1 << 63)):
            with self.subTest(value=int(value)):
                with self.assertRaises(OverflowError):
                    iTSns.to_int64_array([iTSns(5), value])

    def test_to_array_rejects_non_index_values(self) -> None:
        for value in (1.0, "1"):
            with self.subTest(value=value):
                with self.assertRaises(TypeError):
                    iTSns.to_int64_array([value])

    def test_to_array_uses_index_semantics_on_int_subclasses(self) -> None:
        class CustomInt(int):
            def __int__(self) -> int:
                return 101

        result = iTSns.to_int64_array([CustomInt(19)])

        self.assertEqual(result.tolist(), [19])

    def test_scalar_accepts_numpy_signed_int64_types(self) -> None:
        for dtype in (np.int64, np.longlong):
            for value in INT64_VALUES:
                with self.subTest(dtype=dtype, value=value):
                    timestamp = iTSns(dtype(value))

                    self.assertIs(type(timestamp), iTSns)
                    self.assertEqual(int(timestamp), value)

    def test_explicit_int64_builder_preserves_the_full_scalar_range(self) -> None:
        for dtype in (np.int64, np.longlong):
            for value in INT64_VALUES:
                with self.subTest(dtype=dtype, value=value):
                    timestamp = iTSns.from_int64(dtype(value))

                    self.assertIs(type(timestamp), iTSns)
                    self.assertEqual(int(timestamp), value)
        with self.assertRaises(TypeError):
            iTSns.from_int64(np.int32(1))

    def test_explicit_int_builder_interprets_raw_timestamp_ticks(self) -> None:
        self.assertEqual(int(iTSns.from_int(iTS(2))), 2)
        self.assertEqual(int(iTSns.from_int(1 << 80)), 1 << 80)

    def test_explicit_str_builder_uses_constructor_parsing(self) -> None:
        text = "1970-01-01T01:00:00.123456789+01:00"
        self.assertEqual(int(iTSns.from_str(text)), 123_456_789)

    def test_scalar_preserves_int_subclass_conversion_hooks(self) -> None:
        class PlainInt(int):
            pass

        class CustomInt(int):
            def __int__(self) -> int:
                return 101

        self.assertEqual(int(iTSns(PlainInt(-37))), -37)
        self.assertEqual(int(iTSns(CustomInt(19))), 101)

    def test_scalar_preserves_timestamp_units_and_nanosecond_identity(self) -> None:
        self.assertEqual(int(iTSns(iTS(-2))), -2_000_000_000)
        self.assertEqual(int(iTSns(iTSms(-2))), -2_000_000)
        self.assertEqual(int(iTSns(iTSus(-2))), -2_000)
        timestamp = iTSns(-2)
        self.assertIs(iTSns(timestamp), timestamp)
