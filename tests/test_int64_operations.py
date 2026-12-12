import bisect
import operator
import pickle
import unittest
from fractions import Fraction

from tsx import TS, TSInterval, TSMsec, iTS, iTSms, iTSns, iTSus


class TimestampInt64ContractTests(unittest.TestCase):
    def test_python_integer_counts_and_pickle_are_unbounded(self):
        for value in (-(1 << 200), -(1 << 63) - 1, -(1 << 63), (1 << 63) - 1, 1 << 63, 1 << 200):
            with self.subTest(value=value):
                timestamp = iTSns(value)
                self.assertEqual(int(timestamp), value)
                self.assertEqual(int(iTSns(ts=value)), value)
                self.assertEqual(int(iTSns.from_int(value)), value)
                for protocol in (0, pickle.HIGHEST_PROTOCOL):
                    self.assertEqual(pickle.loads(pickle.dumps(timestamp, protocol)), timestamp)

    def test_int_subclass_can_return_a_large_integer(self):
        class WideInt(int):
            def __int__(self):
                return 1 << 100

        self.assertEqual(int(iTSns(WideInt(0))), 1 << 100)

    def test_builders_and_arithmetic_cross_int64_boundary(self):
        self.assertEqual(int(iTSns(iTS(10_000_000_000))), 10**19)
        self.assertEqual(iTSns.from_parts(2263), iTSns.from_iso("2263-01-01T00:00:00Z"))
        self.assertEqual(int(iTSns((1 << 63) - 1) + 1), 1 << 63)

    def test_numeric_helpers_at_rounding_and_range_boundaries(self):
        for value in (-(1 << 63), -1501, -1500, -1499, -1, 0, 499, 500, 501, (1 << 63) - 1):
            timestamp = iTSns(value)
            with self.subTest(value=value):
                self.assertEqual(timestamp.timestamp(), TS(timestamp, prec="ns"))
                self.assertEqual(timestamp.as_dt(), timestamp.as_usec().as_dt())
                self.assertEqual(int(timestamp.floor(1)), value)
                self.assertEqual(int(timestamp.ceil(1)), value)
        for unit in (0, -1, 1.0):
            with self.subTest(unit=unit):
                with self.assertRaises(AssertionError):
                    iTSns(42).floor(unit)
                with self.assertRaises(AssertionError):
                    iTSns(42).ceil(unit)

    def test_large_timestamp_subclass_comparisons(self):
        class Seconds(TS):
            pass

        self.assertEqual(Seconds(10_000_000_000), iTS(10_000_000_000))
        self.assertEqual(iTS(10_000_000_000), TS(10_000_000_000))

    def test_comparison_units_and_numbers(self):
        classes = (iTS, iTSms, iTSus, iTSns)
        for left in classes:
            for right in classes:
                for op in (operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge):
                    if left is right:
                        self.assertEqual(op(left(1), right(2)), op(1, 2))
                    else:
                        with self.subTest(left=left, right=right, op=op), self.assertRaises(TypeError):
                            op(left(1), right(2))
        for cls in classes:
            self.assertEqual(hash(cls(1)), hash(1))
            self.assertEqual(len({cls(1), 1}), 1)
        with self.assertRaises(TypeError):
            {iTSms(1), iTSns(1)}
        for a, b in ((iTSns(2), 3), (3, iTSns(2))):
            for op in (operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge):
                self.assertEqual(op(a, b), op(int(a), int(b)))
        for cls in classes:
            for other in (Fraction(5, 2), 2.5):
                for op in (operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge):
                    with self.subTest(cls=cls, other=other, op=op), self.assertRaises(TypeError):
                        op(cls(2), other)
        self.assertEqual(bisect.bisect_left([iTSns(1), iTSns(3)], 2), 1)

    def test_seconds_timestamp_comparisons(self):
        operations = (operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge)
        seconds = (TS(1), TSMsec(1000), iTS(1))
        for left in seconds:
            for right in seconds:
                self.assertEqual(left, right)
                self.assertEqual(hash(left), hash(right))
                self.assertEqual({left: "value"}[right], "value")
        for left in (iTSms(1),):
            for right in (iTSns(1), TS(1)):
                for op in operations:
                    with self.subTest(left=left, right=right, op=op), self.assertRaises(TypeError):
                        op(left, right)
                    with self.subTest(left=right, right=left, op=op), self.assertRaises(TypeError):
                        op(right, left)

    def test_interval_uses_timestamp_nanosecond_conversion(self):
        start = TS(1.0000001)
        end = TS(2)
        interval = TSInterval(start, end)
        converted = TSInterval(start.as_nsec(), end.as_nsec())
        self.assertEqual(interval, converted)
        self.assertEqual(hash(interval), hash(converted))
        self.assertEqual(interval.contains_exclusive(start), converted.contains_exclusive(start.as_nsec()))
        for bound in interval._bounds_nsec():
            self.assertIs(type(bound), int)

    def test_interval_rejects_bounds_equal_after_timestamp_conversion(self):
        with self.assertRaises(ValueError):
            TSInterval(TS(1), TS(1.0000002))

    def test_integer_interval_preserves_nanosecond_bounds(self):
        interval = TSInterval(iTSns(1_000_000_000), iTSns(1_000_000_200))
        self.assertTrue(interval.contains_exclusive(iTSns(1_000_000_100)))
        self.assertFalse(interval.contains(iTSns(1_000_000_300)))

    def test_mixed_unit_intervals(self):
        interval = TSInterval(iTS(1), iTSms(3000))
        other = TSInterval(iTSms(2000), iTSns(4_000_000_000))
        self.assertTrue(interval.contains(iTSns(2_000_000_000)))
        self.assertTrue(interval.overlaps(other))
        self.assertEqual(interval.intersection(other), TSInterval(iTS(2), iTS(3)))
        self.assertEqual(hash(interval), hash(TSInterval(iTSms(1000), iTS(3))))


if __name__ == "__main__":
    unittest.main()
