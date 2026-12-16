#!/usr/bin/env python

import pickle
import shutil
import tempfile
import unittest
import zoneinfo
from datetime import date, timedelta
from importlib.resources import files
from pathlib import Path
from unittest import TestCase
from zoneinfo import ZoneInfo

from tsx import TS, TZ, Date, NaiveDate, TZDate, iTS, iTSns


class TestDate(TestCase):
    def test_calendar_constructor_and_compact_round_trip(self) -> None:
        day = Date(2024, 2, 29)

        self.assertIsInstance(day, NaiveDate)
        self.assertIsInstance(day, date)
        self.assertEqual(day, date(2024, 2, 29))
        self.assertEqual((day.year, day.month, day.day), (2024, 2, 29))
        self.assertEqual(str(day), "2024-02-29")
        self.assertEqual(day.compact(), "20240229")
        self.assertEqual(Date.from_key(day.to_key()), day)
        self.assertEqual(Date.parse("2024-02-29"), day)

    def test_calendar_arithmetic_and_difference_use_whole_days(self) -> None:
        day = Date("2024-03-01")

        self.assertEqual(day.next(), Date("2024-03-02"))
        self.assertEqual(day.previous(), Date("2024-02-29"))
        self.assertEqual(day + 3, Date("2024-03-04"))
        self.assertEqual(day - 1, Date("2024-02-29"))
        self.assertEqual(Date("2024-03-04") - day, timedelta(days=3))

    def test_boolean_is_not_accepted_as_calendar_day_offset(self) -> None:
        naive_day = Date("20240101")
        zoned_day = Date("2024-01-01[Europe/Bucharest]")

        with self.assertRaises(TypeError):
            _ = naive_day + True
        with self.assertRaises(TypeError):
            _ = zoned_day + True

    def test_zoned_text_compact_and_extended_key_round_trip(self) -> None:
        day = Date("2024-03-31[Europe/Bucharest]")

        self.assertIsInstance(day, TZDate)
        self.assertEqual(str(day), "2024-03-31[Europe/Bucharest]")
        self.assertEqual(day.compact(), "20240331RO")
        self.assertEqual(Date(day.to_key()), day)
        self.assertEqual(Date.parse(str(day)), day)

    def test_naive_and_zoned_classes_accept_their_public_constructors(self) -> None:
        naive_day = NaiveDate(2024, 2, 29)
        zoned_day = TZDate(2024, 2, 29, TZ.RO)

        self.assertEqual(naive_day, Date(2024, 2, 29))
        self.assertEqual(zoned_day, Date(2024, 2, 29, TZ.RO))
        self.assertEqual(NaiveDate("2024-02-29"), naive_day)
        self.assertEqual(TZDate("2024-02-29[Europe/Bucharest]"), zoned_day)

    def test_timezone_date_uses_local_day_bounds_and_duration(self) -> None:
        day = Date(2024, 3, 31, TZ.RO)

        self.assertIsInstance(day, TZDate)
        self.assertEqual(day.tz, TZ.RO)
        self.assertEqual(day.zone, ZoneInfo("Europe/Bucharest"))
        self.assertEqual(day.date, Date(2024, 3, 31))
        self.assertEqual(day.start, iTS("2024-03-30T22:00:00Z"))
        self.assertEqual(day.end, iTS("2024-03-31T21:00:00Z"))
        self.assertEqual(day.duration.as_sec(), 82_800)
        self.assertTrue(iTS("2024-03-31T12:00:00Z") in day)  # pylint: disable=unsupported-membership-test
        self.assertFalse(iTS("2024-03-31T21:00:00Z") in day)  # pylint: disable=unsupported-membership-test

    def test_zoned_day_duration_can_be_twenty_five_hours(self) -> None:
        day = Date(2024, 11, 3, "America/New_York")

        self.assertEqual(day.duration.as_sec(), 90_000)
        self.assertEqual(day.start, iTS("2024-11-03T04:00:00Z"))
        self.assertEqual(day.end, iTS("2024-11-04T05:00:00Z"))

    def test_skipped_local_day_is_rejected_and_arithmetic_skips_it(self) -> None:
        with self.assertRaises(ValueError):
            Date(2011, 12, 30, "Pacific/Apia")

        self.assertEqual(Date(2011, 12, 29, "Pacific/Apia").next(), Date(2011, 12, 31, "Pacific/Apia"))
        self.assertEqual(Date(2011, 12, 31, "Pacific/Apia").previous(), Date(2011, 12, 29, "Pacific/Apia"))

    def test_naive_date_can_become_zoned_date(self) -> None:
        day = Date(2024, 1, 1)

        zoned = day.in_tz("Europe/Bucharest")

        self.assertEqual(zoned, Date(2024, 1, 1, TZ.RO))
        self.assertEqual(zoned.date, day)

    def test_zone_catalog_resolves_short_iana_cldr_and_country_names(self) -> None:
        self.assertEqual(TZ.from_iana("Europe/Bucharest"), TZ.RO)
        self.assertEqual(TZ.RO.iana_name, "Europe/Bucharest")
        self.assertEqual(TZ.RO.value, "RO")
        self.assertEqual(TZ.RO.country_code, "RO")
        self.assertEqual(TZ.RO.cldr_id, "robuh")
        self.assertEqual(TZ.from_cldr("robuh"), TZ.RO)
        self.assertIn(TZ.RO, TZ.for_country("RO"))
        self.assertEqual(TZ.UTC.value, "Z")
        self.assertEqual(TZ.UTCE01.value, "UTCE01")

    def test_every_zone_round_trips_through_its_public_codes(self) -> None:
        self.assertGreaterEqual(len(TZ), 450)
        for zone in TZ:
            with self.subTest(zone=zone):
                self.assertIs(TZ(zone.value), zone)
                self.assertIs(TZ.from_code(zone.value), zone)  # pylint: disable=not-callable
                self.assertIs(TZ.from_iana(zone.iana_name), zone)

    def test_zoned_text_and_keys_round_trip_every_zone_and_alias(self) -> None:
        for zone in TZ:
            with self.subTest(zone=zone):
                expected = TZDate(2024, 2, 29, zone)
                self.assertEqual(Date.parse(expected.compact()), expected)
                self.assertEqual(TZDate(expected.compact()), expected)
                self.assertEqual(Date.compact(expected), expected.compact())
                self.assertEqual(Date.from_key(expected.to_key()), expected)
                self.assertEqual(Date.parse(str(expected)), expected)
                for name in (zone.iana_name, *zone.aliases):
                    with self.subTest(name=name):
                        self.assertEqual(TZDate(f"2024-02-29[{name}]"), expected)

    def test_skipped_day_text_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            TZDate("2011-12-30[Pacific/Apia]")

    def test_clear_cache_reloads_skipped_day_rules(self) -> None:
        original_path = zoneinfo.TZPATH
        try:
            with tempfile.TemporaryDirectory() as temporary_directory:
                apia = Path(temporary_directory) / "Pacific" / "Apia"
                apia.parent.mkdir()
                with files("tzdata.zoneinfo.Etc").joinpath("UTC").open("rb") as source, apia.open("wb") as target:
                    shutil.copyfileobj(source, target)
                ZoneInfo.clear_cache()
                TZDate.clear_cache()
                with self.assertRaises(ValueError):
                    TZDate("2011-12-30[Pacific/Apia]")

                zoneinfo.reset_tzpath([temporary_directory])
                ZoneInfo.clear_cache()
                TZDate.clear_cache()
                self.assertEqual(TZDate("2011-12-30[Pacific/Apia]").date, Date(2011, 12, 30))
        finally:
            zoneinfo.reset_tzpath(original_path)
            ZoneInfo.clear_cache()
            TZDate.clear_cache()

        with self.assertRaises(ValueError):
            TZDate("2011-12-30[Pacific/Apia]")

    def test_midnight_gap_starts_at_first_existing_instant(self) -> None:
        day = Date("2018-11-04[America/Sao_Paulo]")
        self.assertEqual(day.start, iTS("2018-11-04T03:00:00Z"))
        self.assertEqual(day.duration.as_sec(), 82_800)

    def test_zoned_text_rejects_invalid_calendar_and_zone(self) -> None:
        for text in ("2024-02-30[Europe/Bucharest]", "20240230RO", "2024-01-01[Invalid/Zone]", "20240101INVALID"):
            with self.subTest(text=text), self.assertRaises((ValueError, KeyError)):
                TZDate(text)

    def test_malformed_zone_enum_is_rejected_by_field_constructor(self) -> None:
        malformed_zone = str.__new__(TZ, chr(0xD800))

        with self.assertRaises(ValueError):
            TZDate(2024, 1, 1, malformed_zone)

    def test_zoned_keyword_construction_and_subclass_preserve_type(self) -> None:
        class CustomTZDate(TZDate):
            __slots__ = ()

        day = CustomTZDate(year=2024, month=2, day=29, tz=TZ.RO)
        self.assertEqual(day, TZDate(2024, 2, 29, TZ.RO))
        self.assertIsInstance(CustomTZDate.parse(str(day)), CustomTZDate)
        self.assertIsInstance(day.next(), CustomTZDate)

    def test_timestamp_conversion_accepts_zone_enum_and_short_code(self) -> None:
        instant = iTS("2024-01-01T22:00:00Z")

        self.assertEqual(instant.as_date(tz=TZ.UTC), Date(2024, 1, 1))
        self.assertEqual(instant.as_date(tz=TZ.RO), Date(2024, 1, 2))
        self.assertEqual(instant.as_tz_date(TZ.RO), Date(2024, 1, 2, TZ.RO))
        self.assertEqual(instant.as_dt(TZ.RO).date(), date(2024, 1, 2))
        self.assertEqual(instant.as_dt("RO").date(), date(2024, 1, 2))

    def test_timestamp_datetime_conversion_matches_date_conversion_in_ro(self) -> None:
        instant = iTS("2040-06-01T21:30:00Z")
        expected_day = instant.as_date(TZ.RO)

        self.assertEqual(expected_day, Date(2040, 6, 2))
        self.assertEqual(instant.as_dt(TZ.RO).date(), expected_day)
        self.assertEqual(instant.as_dt("RO").date(), expected_day)

    def test_ro_from_parts_uses_summer_zone_offset(self) -> None:
        local_dt = iTS.from_parts(2040, 6, 2, 0, 30, 0, tzinfo=TZ.RO)
        zoneinfo_result = iTS.from_parts(2040, 6, 2, 0, 30, 0, tzinfo=ZoneInfo("Europe/Bucharest"))

        self.assertEqual(local_dt, zoneinfo_result)

    def test_from_parts_rejects_none_timezone(self) -> None:
        for timestamp_type in (TS, iTS):
            with self.subTest(timestamp_type=timestamp_type), self.assertRaises(TypeError):
                timestamp_type.from_parts(2024, tzinfo=None)

    def test_nanosecond_before_local_midnight_stays_in_previous_day(self) -> None:
        instant = iTSns("2024-01-01T21:59:59.999999999Z")

        self.assertEqual(instant.as_tz_date(TZ.RO), Date(2024, 1, 1, TZ.RO))

    def test_negative_nanosecond_maps_to_previous_utc_date(self) -> None:
        self.assertEqual(iTSns(-1).as_date(tz=TZ.UTC), Date(1969, 12, 31))

    def test_different_zones_are_not_equal_and_cannot_be_ordered(self) -> None:
        utc_day = Date(2024, 1, 1, TZ.UTC)
        local_day = Date(2024, 1, 1, TZ.RO)

        self.assertNotEqual(utc_day, local_day)
        with self.assertRaises(TypeError):
            _ = utc_day < local_day

    def test_equal_dates_have_equal_hashes_and_pickle_round_trip(self) -> None:
        day = Date(2024, 1, 1, TZ.RO)
        equal_day = Date.from_key(day.to_key())

        self.assertEqual(day, equal_day)
        self.assertEqual(hash(day), hash(equal_day))
        self.assertEqual(pickle.loads(pickle.dumps(day)), day)

    def test_date_is_immutable_and_has_no_instance_dictionary(self) -> None:
        day = Date(2024, 1, 1)

        self.assertFalse(hasattr(day, "__dict__"))
        with self.assertRaises((AttributeError, TypeError)):
            day.year = 2025  # pylint: disable=assigning-non-slot

    def test_invalid_calendar_and_zone_inputs_are_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Date("2024-02-30")
        with self.assertRaises((ValueError, KeyError)):
            Date(2024, 1, 1, "Invalid/Zone")


if __name__ == "__main__":
    unittest.main()
