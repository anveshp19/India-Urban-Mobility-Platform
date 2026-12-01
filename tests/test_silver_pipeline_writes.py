from __future__ import annotations

import sys
import types
import unittest

from ingestion.silver.pipeline import SilverPipeline, SilverProcessingError


class FakeType:
    def simpleString(self):
        return "string"


class FakeField:
    def __init__(self, name):
        self.name = name
        self.dataType = FakeType()


class FakeFrame:
    def __init__(self, columns):
        self.columns = list(columns)
        self.schema = types.SimpleNamespace(fields=[FakeField(name) for name in columns])
        self.write = FakeWriter()

    def alias(self, _name):
        return self

    def format(self, value):
        self.write.format_value = value
        return self


class FakeWriter:
    def __init__(self):
        self.format_value = None
        self.mode_value = None
        self.saved_table = None

    def format(self, value):
        self.format_value = value
        return self

    def mode(self, value):
        self.mode_value = value
        return self

    def saveAsTable(self, table):
        self.saved_table = table


class FakeCatalog:
    def __init__(self, exists):
        self.exists = exists

    def tableExists(self, _table):
        return self.exists


class FakeDeltaMerge:
    def __init__(self):
        self.condition = None
        self.updated = False
        self.inserted = False
        self.executed = False

    def alias(self, _name):
        return self

    def merge(self, _dataframe, condition):
        self.condition = condition
        return self

    def whenMatchedUpdateAll(self):
        self.updated = True
        return self

    def whenNotMatchedInsertAll(self):
        self.inserted = True
        return self

    def execute(self):
        self.executed = True


class SilverPipelineWriteTests(unittest.TestCase):
    def test_new_table_uses_error_if_exists(self):
        spark = types.SimpleNamespace(catalog=FakeCatalog(False))
        pipeline = SilverPipeline(spark, manifest_store=object())
        frame = FakeFrame(("stop_id", "_silver_merge_key"))
        pipeline._merge_or_create(frame, "anvesh.silver.silver_stops", ("_silver_merge_key",))
        self.assertEqual(frame.write.format_value, "delta")
        self.assertEqual(frame.write.mode_value, "errorifexists")
        self.assertEqual(frame.write.saved_table, "anvesh.silver.silver_stops")

    def test_existing_table_uses_keyed_delta_merge(self):
        merge = FakeDeltaMerge()

        class FakeDeltaTable:
            @staticmethod
            def forName(_spark, _table):
                return merge

        delta_module = types.ModuleType("delta")
        delta_tables = types.ModuleType("delta.tables")
        delta_tables.DeltaTable = FakeDeltaTable
        previous_delta = sys.modules.get("delta")
        previous_tables = sys.modules.get("delta.tables")
        sys.modules["delta"] = delta_module
        sys.modules["delta.tables"] = delta_tables
        try:
            frame = FakeFrame(("stop_id", "_silver_merge_key"))
            spark = types.SimpleNamespace(
                catalog=FakeCatalog(True),
                table=lambda _table: FakeFrame(("stop_id", "_silver_merge_key")),
            )
            pipeline = SilverPipeline(spark, manifest_store=object())
            pipeline._merge_or_create(
                frame, "anvesh.silver.silver_stops", ("_silver_merge_key",)
            )
        finally:
            if previous_delta is None:
                sys.modules.pop("delta", None)
            else:
                sys.modules["delta"] = previous_delta
            if previous_tables is None:
                sys.modules.pop("delta.tables", None)
            else:
                sys.modules["delta.tables"] = previous_tables

        self.assertEqual(merge.condition, "target.`_silver_merge_key` = source.`_silver_merge_key`")
        self.assertTrue(merge.updated and merge.inserted and merge.executed)

    def test_non_allowlisted_destination_fails_before_any_write(self):
        spark = types.SimpleNamespace(catalog=FakeCatalog(False))
        pipeline = SilverPipeline(spark, manifest_store=object())
        frame = FakeFrame(("stop_id",))
        with self.assertRaises(SilverProcessingError):
            pipeline._merge_or_create(frame, "anvesh.default.bronze_stops", ("stop_id",))
        self.assertIsNone(frame.write.saved_table)

    def test_existing_schema_mismatch_fails_closed(self):
        spark = types.SimpleNamespace(
            catalog=FakeCatalog(True),
            table=lambda _table: FakeFrame(("old_column",)),
        )
        pipeline = SilverPipeline(spark, manifest_store=object())
        frame = FakeFrame(("stop_id", "_silver_merge_key"))
        with self.assertRaisesRegex(SilverProcessingError, "schema/order/types"):
            pipeline._merge_or_create(
                frame, "anvesh.silver.silver_stops", ("_silver_merge_key",)
            )


if __name__ == "__main__":
    unittest.main()
