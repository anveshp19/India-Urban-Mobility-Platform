from __future__ import annotations

import unittest

from ingestion.silver.transforms import (
    normalize_column_names,
    parse_gtfs_time,
    referential_rejection_reasons,
    transform_record,
    transform_records,
    validate_silver_destination,
)


class SilverTransformationTests(unittest.TestCase):
    def test_silver_write_allowlist_excludes_bronze_and_unrelated_tables(self):
        self.assertTrue(validate_silver_destination("anvesh.silver.silver_stops"))
        with self.assertRaises(ValueError):
            validate_silver_destination("anvesh.default.bronze_stops")
        with self.assertRaises(ValueError):
            validate_silver_destination("anvesh.silver.unrelated_table")

    def test_all_ten_dataset_transforms_accept_valid_gtfs_rows(self):
        valid = {
            "stops": {"stop_id": "S1", "stop_name": "Stop", "stop_lat": "17.4", "stop_lon": "78.4"},
            "routes": {"route_id": "R1", "agency_id": "A1", "route_short_name": "1", "route_long_name": "Line", "route_type": "1"},
            "agency": {"agency_id": "A1", "agency_name": "Metro", "agency_url": "https://example.test", "agency_timezone": "Asia/Kolkata"},
            "calendar": {"service_id": "WK", "monday": "1", "tuesday": "1", "wednesday": "1", "thursday": "1", "friday": "1"},
            "trips": {"trip_id": "T1", "route_id": "R1", "service_id": "WK"},
            "stop_times": {"trip_id": "T1", "stop_sequence": "1", "stop_id": "S1", "arrival_time": "25:10:00", "departure_time": "25:10:00"},
            "shapes": {"shape_id": "SH1", "shape_pt_lat": "17.4", "shape_pt_lon": "78.4", "shape_pt_sequence": "1"},
            "fare_attributes": {"fare_id": "F1", "price": "10.5", "currency_type": "INR", "payment_method": "0", "transfers": "0"},
            "fare_rules": {"fare_id": "F1"},
            "feed_info": {"feed_publisher_name": "HMRL", "feed_publisher_url": "https://example.test", "feed_lang": "en"},
        }
        self.assertEqual(len(valid), 10)
        for dataset, record in valid.items():
            with self.subTest(dataset=dataset):
                result = transform_record(dataset, record)
                self.assertEqual(result.rejection_reasons, ())

    def test_normalizes_columns_and_rejects_collisions(self):
        self.assertEqual(
            normalize_column_names((" Stop ID ", "ROUTE-Name", "_ingestion_run_id")),
            ("stop_id", "route_name", "_ingestion_run_id"),
        )
        with self.assertRaises(ValueError):
            normalize_column_names(("stop-id", "stop_id"))

    def test_gtfs_time_retains_hours_beyond_midnight(self):
        self.assertEqual(parse_gtfs_time("25:10:00"), 90_600)
        self.assertEqual(parse_gtfs_time("123:59:59"), 446_399)
        self.assertIsNone(parse_gtfs_time(""))

    def test_invalid_gtfs_time_is_quarantinable_and_preserves_original_value(self):
        result = transform_record("stop_times", {
            "trip_id": " T1 ", "stop_id": " S1 ", "stop_sequence": "1",
            "arrival_time": "25:61:00", "departure_time": "25:10:00",
        })
        self.assertTrue(any(reason.startswith("INVALID_TIME:arrival_time") for reason in result.rejection_reasons))
        self.assertEqual(result.record["departure_time_seconds"], 90_600)
        self.assertIn('"arrival_time": "25:61:00"', result.record["_silver_original_values"])

    def test_types_whitespace_empty_values_and_calendar_dates(self):
        route = transform_record("routes", {
            "route_id": " R1 ", "agency_id": " A ", "route_short_name": " 1 ",
            "route_long_name": " Line ", "route_type": "1", "route_color": " ",
        })
        self.assertEqual(route.record["route_id"], "R1")
        self.assertEqual(route.record["route_type"], 1)
        self.assertIsNone(route.record["route_color"])
        self.assertEqual(route.rejection_reasons, ())

        calendar = transform_record("calendar", {
            "service_id": "WK", "monday": "1", "tuesday": "0", "wednesday": "1",
            "thursday": "1", "friday": "1", "start_date": "20240101",
            "end_date": "20241231",
        })
        self.assertEqual(calendar.record["start_date"].isoformat(), "2024-01-01")
        self.assertEqual(calendar.record["monday"], 1)
        self.assertEqual(calendar.rejection_reasons, ())

    def test_invalid_calendar_date_and_null_identifier_are_rejected(self):
        result = transform_record("calendar", {
            "service_id": " ", "monday": "1", "tuesday": "0", "wednesday": "1",
            "thursday": "1", "friday": "1", "start_date": "20240230",
        })
        self.assertTrue(any(reason.startswith("INVALID_DATE:start_date") for reason in result.rejection_reasons))
        self.assertIn("NULL_REQUIRED:service_id", result.rejection_reasons)
        self.assertIn("start_date", result.record["_silver_original_values"])

    def test_invalid_numeric_and_coordinates_are_rejected(self):
        result = transform_record("stops", {
            "stop_id": "S1", "stop_name": "Station", "stop_lat": "99",
            "stop_lon": "not-a-number",
        })
        self.assertIn("OUT_OF_RANGE:stop_lat", result.rejection_reasons)
        self.assertTrue(any(reason.startswith("INVALID_NUMBER:stop_lon") for reason in result.rejection_reasons))

    def test_exact_duplicates_are_quarantined_and_unique_rows_retained(self):
        row = {"stop_id": "S1", "stop_name": "One", "stop_lat": "17.4", "stop_lon": "78.4"}
        batch = transform_records("stops", (row, dict(row)))
        self.assertEqual(len(batch.accepted), 1)
        self.assertEqual(batch.exact_duplicates, 1)
        self.assertEqual(batch.rejected[0]["rejection_reason"], "EXACT_DUPLICATE_RECORD")

    def test_conflicting_business_key_rows_are_quarantined(self):
        rows = (
            {"stop_id": "S1", "stop_name": "One", "stop_lat": "17.4", "stop_lon": "78.4"},
            {"stop_id": "S1", "stop_name": "Different", "stop_lat": "17.4", "stop_lon": "78.4"},
        )
        batch = transform_records("stops", rows)
        self.assertEqual(batch.accepted, ())
        self.assertEqual(batch.conflicting_duplicate_groups, 1)
        self.assertTrue(all(row["rejection_reason"] == "CONFLICTING_DUPLICATE_KEY" for row in batch.rejected))

    def test_referential_integrity_violations_go_to_quarantine(self):
        row = {
            "trip_id": "T1", "route_id": "R-missing", "service_id": "S1",
            "shape_id": "SH1",
        }
        reasons = referential_rejection_reasons("trips", row, {
            "route_ids": {"R1"}, "shape_ids": set(),
        })
        self.assertEqual(set(reasons), {"UNKNOWN_ROUTE", "UNKNOWN_SHAPE"})
        route_reasons = referential_rejection_reasons(
            "routes", {"agency_id": "A-missing"}, {"agency_ids": {"A1"}}
        )
        self.assertEqual(route_reasons, ("UNKNOWN_AGENCY",))

        batch = transform_records("stop_times", ({
            "trip_id": "T-missing", "stop_id": "S-missing", "stop_sequence": "0",
            "arrival_time": "24:00:00", "departure_time": "",
        },), references={"trip_ids": set(), "stop_ids": set()})
        self.assertEqual(batch.accepted, ())
        self.assertIn("UNKNOWN_TRIP", batch.rejected[0]["rejection_reason"])
        self.assertIn("UNKNOWN_STOP", batch.rejected[0]["rejection_reason"])

    def test_reprocessing_same_records_is_deterministic(self):
        rows = (
            {"route_id": "R1", "agency_id": "A1", "route_short_name": "1",
             "route_long_name": "Line 1", "route_type": "1"},
        )
        first = transform_records("routes", rows)
        again = transform_records("routes", rows)
        self.assertEqual(first, again)

    def test_missing_required_columns_are_rejected(self):
        result = transform_record("stops", {"stop_id": "S1"})
        self.assertTrue(any(reason.startswith("MISSING_REQUIRED_COLUMNS") for reason in result.rejection_reasons))


if __name__ == "__main__":
    unittest.main()
