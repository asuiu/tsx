import pickle
import sys
from unittest import TestCase, skipUnless
from weakref import ref

from tsx import TS, TSMsec, iTS, iTSms, iTSns, iTSus
from tsx.ts import BaseTS

INTEGER_TIMESTAMP_TYPES = (iTS, iTSms, iTSus, iTSns)


class TestTimestampLayout(TestCase):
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

    def test_integer_timestamp_subclasses_can_choose_instance_state(self) -> None:
        for timestamp_type in INTEGER_TIMESTAMP_TYPES:

            class SlottedTimestamp(timestamp_type):  # type: ignore[misc, valid-type]
                __slots__ = ()

            class TaggedTimestamp(timestamp_type):  # type: ignore[misc, valid-type]
                pass

            slotted = SlottedTimestamp(17)
            tagged = TaggedTimestamp(17)
            tagged.tag = "meter"

            with self.subTest(timestamp_type=timestamp_type):
                self.assertRaises(TypeError, vars, slotted)
                self.assertRaises(AttributeError, setattr, slotted, "tag", "meter")
                self.assertEqual(vars(tagged), {"tag": "meter"})

    @skipUnless(sys.implementation.name == "cpython", "Requires CPython object size reporting")
    def test_exact_integer_timestamp_uses_less_memory_than_dictful_subclass(self) -> None:
        for timestamp_type in INTEGER_TIMESTAMP_TYPES:

            class TaggedTimestamp(timestamp_type):  # type: ignore[misc, valid-type]
                pass

            compact = timestamp_type(17)
            dictful = TaggedTimestamp(17)

            with self.subTest(timestamp_type=timestamp_type):
                self.assertLess(sys.getsizeof(compact), sys.getsizeof(dictful))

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
