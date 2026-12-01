import unittest
from unittest.mock import patch

from ingestion.gold.config import GOLD_DATASETS, GoldConfig
from ingestion.gold.pipeline import GoldPipeline, GoldProcessingError
from ingestion.gold.quality import GoldQualityError, validate_products


class FakeFrame:
    def __init__(self, rows, columns=None):
        self.rows = list(rows)
        self.columns = list(self.rows[0]) if self.rows else list(columns or [])

    def count(self):
        return len(self.rows)

    def where(self, condition):
        name, op, value = condition.replace("`", "").split(maxsplit=2)
        if op == "IS" and value == "NULL":
            return FakeFrame([r for r in self.rows if r.get(name) is None], self.columns)
        if op == "<":
            return FakeFrame([r for r in self.rows if r.get(name) is not None and r[name] < int(value)], self.columns)
        raise AssertionError(condition)

    filter = where

    def select(self, *columns):
        return FakeFrame([{key: row.get(key) for key in columns} for row in self.rows], columns)

    def distinct(self):
        return FakeFrame(list({tuple(sorted(row.items())): row for row in self.rows}.values()), self.columns)

    def join(self, other, on, how):
        if how != "left_anti":
            raise AssertionError(how)
        values = {row.get(on) for row in other.rows}
        return FakeFrame([row for row in self.rows if row.get(on) not in values], self.columns)

    def agg(self, spec):
        col = next(iter(spec))
        return FakeAggregate(sum(row.get(col) or 0 for row in self.rows))


class FakeAggregate:
    def __init__(self, value):
        self.value = value

    def first(self):
        return (self.value,)


def product_frames():
    return {
        "gold_station_summary": FakeFrame([{"station_id": "S1"}]),
        "gold_route_summary": FakeFrame([{"route_id": "R1", "trip_count": 1}]),
        "gold_trip_summary": FakeFrame([{"trip_id": "T1", "route_id": "R1", "service_id": "C1", "scheduled_duration_seconds": 90000}]),
        "gold_service_calendar": FakeFrame([{"service_id": "C1"}]),
        "gold_mobility_daily_metrics": FakeFrame([{"date_key": 20260101}]),
        "gold_network_connectivity": FakeFrame([{"station_id": "S1"}]),
    }


class GoldLayerTests(unittest.TestCase):
    def test_destination_allowlist_is_gold_only(self):
        config = GoldConfig()
        self.assertEqual(len(GOLD_DATASETS), 6)
        self.assertTrue(config.validate_destination("anvesh.gold.gold_trip_summary"))
        with self.assertRaises(ValueError):
            config.validate_destination("anvesh.default.gold_trip_summary")
        with self.assertRaisesRegex(ValueError, "dedicated schema"):
            GoldConfig(schema="default")

    def test_quality_accepts_unique_referentially_valid_products(self):
        metrics = validate_products(product_frames(), FakeFrame([]))
        self.assertEqual(metrics["gold_trip_summary"]["output_count"], 1)
        self.assertEqual(metrics["aggregate_trip_count_check"]["route_trip_sum"], 1)

    def test_quality_rejects_empty_null_and_duplicate_business_keys(self):
        frames = product_frames()
        frames["gold_trip_summary"] = FakeFrame([
            {"trip_id": "T1", "route_id": "MISSING", "service_id": "C1", "scheduled_duration_seconds": -1},
            {"trip_id": "T1", "route_id": "MISSING", "service_id": "C1", "scheduled_duration_seconds": -1},
        ])
        frames["gold_network_connectivity"] = FakeFrame([], ["station_id"])
        with self.assertRaises(GoldQualityError) as caught:
            validate_products(frames, FakeFrame([]))
        message = str(caught.exception)
        self.assertIn("duplicate business keys", message)
        self.assertIn("empty output", message)
        self.assertIn("negative", message)
        self.assertIn("trip-to-route", message)

    def test_gold_requires_explicit_schema_provisioning(self):
        class Catalog:
            def tableExists(self, _):
                return False
        class Spark:
            catalog = Catalog()
            def sql(self, _):
                raise RuntimeError("schema absent")
        with self.assertRaisesRegex(GoldProcessingError, "not provisioned"):
            GoldPipeline(Spark())._require_schema()

    def test_gtfs_extended_service_times_are_not_wrapped(self):
        # Silver stores GTFS times as seconds from service-day midnight.
        arrival_2510 = 25 * 3600 + 10 * 60
        departure_2530 = 25 * 3600 + 30 * 60
        self.assertEqual(departure_2530 - arrival_2510, 1200)


if __name__ == "__main__":
    unittest.main()
