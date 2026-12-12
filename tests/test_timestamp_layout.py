import pickle
from copy import copy, deepcopy
from unittest import TestCase
from weakref import ref

from tsx import TS, TSMsec, iTS, iTSms, iTSns, iTSus
from tsx.ts import BaseTS

INTEGER_TIMESTAMP_TYPES = (iTS, iTSms, iTSus, iTSns)


class TestTimestampLayout(TestCase):
    def test_integer_timestamps_are_final(self) -> None:
        for timestamp_type in INTEGER_TIMESTAMP_TYPES:
            with self.subTest(timestamp_type=timestamp_type):
                with self.assertRaisesRegex(TypeError, "is final"):
                    type("DerivedTimestamp", (timestamp_type,), {})
                self.assertTrue(timestamp_type.__final__)

    def test_final_timestamp_copy_preserves_value_and_type(self) -> None:
        for timestamp_type in INTEGER_TIMESTAMP_TYPES:
            value = timestamp_type(123_456_789)
            for clone in (copy(value), deepcopy(value)):
                with self.subTest(timestamp_type=timestamp_type):
                    self.assertIs(type(clone), timestamp_type)
                    self.assertEqual(clone, value)

    def test_exact_integer_timestamps_have_no_instance_dict(self) -> None:
        for timestamp_type in INTEGER_TIMESTAMP_TYPES:
            timestamp = timestamp_type(17)

            with self.subTest(timestamp_type=timestamp_type):
                self.assertIs(type(timestamp), timestamp_type)
                self.assertIsInstance(timestamp, int)
                self.assertIsInstance(timestamp, BaseTS)
                self.assertEqual(int(timestamp), 17)
                self.assertRaises(TypeError, vars, timestamp)
                self.assertRaises(AttributeError, setattr, timestamp, "tag", "meter")

    def test_floating_timestamp_types_retain_instance_state_and_weakrefs(self) -> None:
        for constructor in (TS, TSMsec):
            timestamp = constructor(17)
            setattr(timestamp, "tag", "meter")

            with self.subTest(constructor=constructor):
                self.assertEqual(vars(timestamp), {"tag": "meter"})
                self.assertIs(ref(timestamp)(), timestamp)

    def test_exact_integer_timestamps_round_trip_in_all_pickle_protocols(self) -> None:
        for timestamp_type in INTEGER_TIMESTAMP_TYPES:
            timestamp = timestamp_type(-1_234_567_890)

            for protocol in range(pickle.HIGHEST_PROTOCOL + 1):
                with self.subTest(timestamp_type=timestamp_type, protocol=protocol):
                    restored = pickle.loads(pickle.dumps(timestamp, protocol))

                    self.assertIs(type(restored), timestamp_type)
                    self.assertEqual(int(restored), -1_234_567_890)
