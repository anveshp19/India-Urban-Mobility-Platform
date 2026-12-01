from __future__ import annotations

import tempfile
import unittest
import uuid
from pathlib import Path

from ingestion.bronze.manifest import (
    DEFAULT_MANIFEST_TABLE,
    DeltaManifestStore,
    InMemoryManifestStore,
    ManifestConflict,
    ManifestTableUnavailable,
)
from ingestion.bronze.orchestration import BronzePipelineOrchestrator
from ingestion.bronze.staging_ingestion import (
    FEED_SPECS,
    FeedManifestRecord,
    StagingRunFailed,
    StagingRunResult,
    schema_fingerprint,
    staging_table_name,
)
from ingestion.bronze.staging_validation import validate_staging_run
from test_bronze_staging_ingestion import (
    FakeDataFrame,
    FakeSpark,
    make_frames,
    test_metadata_enricher,
    write_source_csvs,
)


def event(run_id, spec, attempt_id, status="STARTED", **kwargs):
    target = staging_table_name(run_id, attempt_id, spec.logical_table)
    completed = kwargs.get("completed_at")
    return FeedManifestRecord(
        pipeline_run_id=run_id,
        pipeline_name="test-pipeline",
        logical_table=spec.logical_table,
        source_file=spec.source_file,
        attempt_id=attempt_id,
        staging_table=target,
        status=status,
        record_count=kwargs.get("record_count"),
        schema_fingerprint=kwargs.get("schema_fingerprint"),
        ingestion_timestamp=completed or "2026-01-01T00:00:00Z",
        started_at=kwargs.get("started_at", "2026-01-01T00:00:00Z"),
        completed_at=completed,
        error_details=kwargs.get("error_details"),
    )


def successful_record(run_id, spec, frame, attempt_id=None, count=2):
    attempt_id = attempt_id or str(uuid.uuid4())
    return event(
        run_id,
        spec,
        attempt_id,
        "SUCCESS",
        completed_at="2026-01-01T00:01:00Z",
        record_count=count,
        schema_fingerprint=schema_fingerprint(frame),
    )


def successful_run(run_id, store, spark, *, count=2, omit=None):
    records = []
    for spec in FEED_SPECS:
        attempt = str(uuid.uuid4())
        if spec.logical_table == omit:
            continue
        start = event(run_id, spec, attempt)
        frame = FakeDataFrame(
            spec.schema_contract.required_columns,
            count=count,
        )
        for column in (
            "_source_file", "_source_system", "_ingestion_run_id", "_ingestion_timestamp"
        ):
            frame = frame.withColumn(column, None)
        terminal = event(
            run_id,
            spec,
            attempt,
            "SUCCESS",
            started_at=start.started_at,
            completed_at="2026-01-01T00:01:00Z",
            record_count=count,
            schema_fingerprint=schema_fingerprint(frame),
        )
        store.record(start)
        store.record(terminal)
        spark.tables[terminal.staging_table] = frame
        records.append(terminal)
    return records


class FakeCatalog:
    def __init__(self, spark):
        self.spark = spark

    def tableExists(self, name):
        return name in self.spark.tables


class FakeValidationSpark(FakeSpark):
    def __init__(self, frames):
        super().__init__(frames)
        self.catalog = FakeCatalog(self)
        self.read_tables = []

    def table(self, name):
        self.read_tables.append(name)
        return self.tables[name]


class ManifestStoreTests(unittest.TestCase):
    def test_manifest_creation_and_terminal_update(self):
        run_id = str(uuid.uuid4())
        spec = FEED_SPECS[0]
        attempt = str(uuid.uuid4())
        store = InMemoryManifestStore()
        started = event(run_id, spec, attempt)
        terminal = event(
            run_id, spec, attempt, "SUCCESS",
            completed_at="2026-01-01T00:01:00Z", record_count=2,
            schema_fingerprint="a" * 64,
        )
        store.record(started)
        store.record(terminal)
        self.assertEqual(store.get_run_records(run_id), (terminal,))
        self.assertEqual(store.write_count, 2)

    def test_duplicate_event_is_idempotent_and_conflicting_terminal_rejected(self):
        run_id = str(uuid.uuid4())
        spec = FEED_SPECS[0]
        attempt = str(uuid.uuid4())
        store = InMemoryManifestStore()
        started = event(run_id, spec, attempt)
        store.record(started)
        store.record(started)
        self.assertEqual(store.write_count, 1)
        success = event(
            run_id, spec, attempt, "SUCCESS", completed_at="2026-01-01T00:01:00Z",
            record_count=2, schema_fingerprint="a" * 64,
        )
        store.record(success)
        store.record(success)
        self.assertEqual(store.write_count, 2)
        failed = event(
            run_id, spec, attempt, "FAILED", completed_at="2026-01-01T00:02:00Z",
            error_details="late conflicting result",
        )
        with self.assertRaises(ManifestConflict):
            store.record(failed)

    def test_retry_uses_distinct_attempt_and_retains_both_attempts(self):
        run_id = str(uuid.uuid4())
        spec = FEED_SPECS[0]
        first, retry = str(uuid.uuid4()), str(uuid.uuid4())
        store = InMemoryManifestStore()
        store.record(event(
            run_id, spec, first, "FAILED", completed_at="2026-01-01T00:01:00Z",
            error_details="synthetic failure",
        ))
        store.record(event(
            run_id, spec, retry, "SUCCESS", completed_at="2026-01-01T00:02:00Z",
            record_count=2, schema_fingerprint="b" * 64,
        ))
        self.assertEqual(len(store.get_run_records(run_id)), 2)
        self.assertNotEqual(first, retry)

    def test_delta_store_fails_closed_without_creating_manifest_table(self):
        class Catalog:
            def tableExists(self, _name):
                return False

        class Spark:
            catalog = Catalog()

        store = DeltaManifestStore(Spark())
        record = event(str(uuid.uuid4()), FEED_SPECS[0], str(uuid.uuid4()))
        with self.assertRaises(ManifestTableUnavailable):
            store.record(record)
        self.assertEqual(store.table_name, DEFAULT_MANIFEST_TABLE)

    def test_delta_store_accepts_exact_ordered_manifest_schema(self):
        from ingestion.bronze.manifest import MANIFEST_COLUMNS

        types = {
            "pipeline_run_id": "string",
            "pipeline_name": "string",
            "attempt_id": "string",
            "dataset_name": "string",
            "source_file": "string",
            "staging_table": "string",
            "execution_status": "string",
            "started_at": "timestamp",
            "completed_at": "timestamp",
            "row_count": "bigint",
            "schema_fingerprint": "string",
            "error_details": "string",
        }

        class DataType:
            def __init__(self, name):
                self.name = name

            def simpleString(self):
                return self.name

        class Field:
            def __init__(self, name):
                self.name = name
                self.dataType = DataType(types[name])

        class Frame:
            schema = type("Schema", (), {"fields": [Field(name) for name in MANIFEST_COLUMNS]})()

        class Catalog:
            def tableExists(self, _name):
                return True

        class Spark:
            catalog = Catalog()

            def table(self, _name):
                return Frame()

        self.assertIsInstance(DeltaManifestStore(Spark())._table_and_schema(), Frame)

    def test_delta_store_rejects_extra_manifest_column(self):
        from ingestion.bronze.manifest import MANIFEST_COLUMNS

        names = (*MANIFEST_COLUMNS, "unexpected")

        class DataType:
            def simpleString(self):
                return "string"

        class Field:
            def __init__(self, name):
                self.name = name
                self.dataType = DataType()

        class Frame:
            schema = type("Schema", (), {"fields": [Field(name) for name in names]})()

        class Catalog:
            def tableExists(self, _name):
                return True

        class Spark:
            catalog = Catalog()

            def table(self, _name):
                return Frame()

        with self.assertRaisesRegex(ManifestTableUnavailable, "exact required order"):
            DeltaManifestStore(Spark())._table_and_schema()

    def test_delta_store_rejects_wrong_manifest_column_order(self):
        from ingestion.bronze.manifest import MANIFEST_COLUMNS

        names = (MANIFEST_COLUMNS[1], MANIFEST_COLUMNS[0], *MANIFEST_COLUMNS[2:])

        class DataType:
            def simpleString(self):
                return "string"

        class Field:
            def __init__(self, name):
                self.name = name
                self.dataType = DataType()

        class Frame:
            schema = type("Schema", (), {"fields": [Field(name) for name in names]})()

        class Catalog:
            def tableExists(self, _name):
                return True

        class Spark:
            catalog = Catalog()

            def table(self, _name):
                return Frame()

        with self.assertRaisesRegex(ManifestTableUnavailable, "exact required order"):
            DeltaManifestStore(Spark())._table_and_schema()

    def test_delta_store_rejects_manifest_type_mismatch(self):
        from ingestion.bronze.manifest import MANIFEST_COLUMNS

        types = {
            name: "string" for name in MANIFEST_COLUMNS
        }
        types.update({"started_at": "timestamp", "completed_at": "timestamp", "row_count": "int"})

        class DataType:
            def __init__(self, name):
                self.name = name

            def simpleString(self):
                return self.name

        class Field:
            def __init__(self, name):
                self.name = name
                self.dataType = DataType(types[name])

        class Frame:
            schema = type("Schema", (), {"fields": [Field(name) for name in MANIFEST_COLUMNS]})()

        class Catalog:
            def tableExists(self, _name):
                return True

        class Spark:
            catalog = Catalog()

            def table(self, _name):
                return Frame()

        with self.assertRaisesRegex(ManifestTableUnavailable, "row_count"):
            DeltaManifestStore(Spark())._table_and_schema()

    def test_delta_store_rejects_non_control_destinations(self):
        class Spark:
            pass

        with self.assertRaises(ValueError):
            DeltaManifestStore(Spark(), "anvesh.default.bronze_stops")


class StagingValidationTests(unittest.TestCase):
    def setUp(self):
        self.run_id = str(uuid.uuid4())
        self.store = InMemoryManifestStore()
        self.spark = FakeValidationSpark(make_frames())

    def test_successful_validation_requires_all_ten_run_scoped_staging_tables(self):
        successful_run(self.run_id, self.store, self.spark)
        result = validate_staging_run(
            self.spark, self.store, self.run_id, quality_check=lambda _df, _name: ()
        )
        self.assertEqual(result.status, "PASS")
        self.assertEqual(len(result.feeds), 10)
        self.assertTrue(all(name.startswith("anvesh.bronze_staging.") for name in self.spark.read_tables))
        self.assertFalse(any(name.startswith("anvesh.default.") for name in self.spark.read_tables))

    def test_missing_feed_fails_validation(self):
        successful_run(self.run_id, self.store, self.spark, omit="bronze_feed_info")
        result = validate_staging_run(
            self.spark, self.store, self.run_id, quality_check=lambda _df, _name: ()
        )
        self.assertEqual(result.status, "FAIL")
        self.assertIn("MISSING_FEED", {issue.code for issue in result.issues})

    def test_failed_feed_fails_validation(self):
        successful_run(self.run_id, self.store, self.spark, omit="bronze_feed_info")
        spec = next(spec for spec in FEED_SPECS if spec.logical_table == "bronze_feed_info")
        self.store.record(event(
            self.run_id, spec, str(uuid.uuid4()), "FAILED",
            completed_at="2026-01-01T00:01:00Z", error_details="source missing",
        ))
        result = validate_staging_run(
            self.spark, self.store, self.run_id, quality_check=lambda _df, _name: ()
        )
        self.assertEqual(result.status, "FAIL")
        self.assertTrue(any(issue.dataset_name == "bronze_feed_info" for issue in result.issues))

    def test_retry_attempts_require_explicit_selection(self):
        successful_run(self.run_id, self.store, self.spark)
        spec = FEED_SPECS[0]
        self.store.record(event(
            self.run_id, spec, str(uuid.uuid4()), "FAILED",
            completed_at="2026-01-01T00:02:00Z", error_details="earlier failed attempt",
        ))
        result = validate_staging_run(
            self.spark, self.store, self.run_id, quality_check=lambda _df, _name: ()
        )
        self.assertEqual(result.status, "FAIL")
        self.assertIn("AMBIGUOUS_ATTEMPTS", {issue.code for issue in result.issues})

    def test_wrong_run_manifest_is_rejected(self):
        wrong_id = str(uuid.uuid4())
        records = successful_run(wrong_id, self.store, self.spark)

        class MisreportingStore:
            def get_run_records(self, _run_id):
                return tuple(records)

        result = validate_staging_run(
            self.spark, MisreportingStore(), self.run_id,
            quality_check=lambda _df, _name: (),
        )
        self.assertEqual(result.status, "FAIL")
        self.assertIn("RUN_ID_MISMATCH", {issue.code for issue in result.issues})

    def test_missing_staging_table_fails_without_active_fallback(self):
        successful_run(self.run_id, self.store, self.spark)
        missing_target = self.store.get_run_records(self.run_id)[0].staging_table
        del self.spark.tables[missing_target]
        result = validate_staging_run(
            self.spark, self.store, self.run_id, quality_check=lambda _df, _name: ()
        )
        self.assertEqual(result.status, "FAIL")
        self.assertIn("STAGING_TABLE_CHECK_FAILED", {issue.code for issue in result.issues})
        self.assertFalse(any(name.startswith("anvesh.default.") for name in self.spark.read_tables))

    def test_invalid_count_schema_and_quality_failures_are_reported(self):
        successful_run(self.run_id, self.store, self.spark, count=2)
        first = self.store.get_run_records(self.run_id)[0]
        self.spark.tables[first.staging_table]._count = 9
        result = validate_staging_run(
            self.spark,
            self.store,
            self.run_id,
            expected_counts={spec.logical_table: 2 for spec in FEED_SPECS},
            quality_check=lambda _df, name: ("injected quality failure",) if name == first.logical_table else (),
        )
        codes = {issue.code for issue in result.issues}
        self.assertEqual(result.status, "FAIL")
        self.assertIn("ROW_COUNT_MISMATCH", codes)
        self.assertIn("PROFILE_COUNT_MISMATCH", codes)
        self.assertIn("DATA_QUALITY", codes)


class OrchestrationTests(unittest.TestCase):
    def test_successful_run_validates_before_downstream(self):
        run_id = str(uuid.uuid4())
        store = InMemoryManifestStore()
        spark = FakeValidationSpark(make_frames())
        downstream_calls = []

        class SuccessfulIngestor:
            def __init__(self, _spark, _source_dir, *, pipeline_run_id, pipeline_name, manifest_recorder):
                self.run_id = pipeline_run_id
                self.pipeline_name = pipeline_name

            def run_all(self):
                records = successful_run(self.run_id, store, spark)
                return StagingRunResult(
                    self.run_id, self.pipeline_name, "SUCCESS", tuple(records)
                )

        result = BronzePipelineOrchestrator(
            spark,
            ".",
            store,
            ingestor_factory=SuccessfulIngestor,
            quality_check=lambda _df, _name: (),
        ).run(run_id, downstream=lambda *_: downstream_calls.append("called"))
        self.assertEqual(result.status, "SUCCESS")
        self.assertEqual(result.validation_status, "PASS")
        self.assertEqual(downstream_calls, ["called"])

    def test_ingestion_failure_propagates_and_prevents_downstream(self):
        run_id = str(uuid.uuid4())
        store = InMemoryManifestStore()
        spark = FakeValidationSpark(make_frames())
        downstream_calls = []

        class FailingIngestor:
            def __init__(self, _spark, _source_dir, *, pipeline_run_id, pipeline_name, manifest_recorder):
                self.run_id = pipeline_run_id
                self.pipeline_name = pipeline_name
                self.recorder = manifest_recorder

            def run_all(self):
                records = []
                for spec in FEED_SPECS:
                    attempt = str(uuid.uuid4())
                    start = event(self.run_id, spec, attempt)
                    self.recorder(start)
                    if spec.logical_table == "bronze_stops":
                        terminal = event(
                            self.run_id, spec, attempt, "FAILED",
                            completed_at="2026-01-01T00:01:00Z", error_details="failed feed",
                        )
                    else:
                        terminal = event(
                            self.run_id, spec, attempt, "SUCCESS",
                            completed_at="2026-01-01T00:01:00Z", record_count=1,
                            schema_fingerprint="c" * 64,
                        )
                    self.recorder(terminal)
                    records.append(terminal)
                raise StagingRunFailed(self.run_id, records)

        orchestrator = BronzePipelineOrchestrator(
            spark, ".", store, ingestor_factory=FailingIngestor
        )
        result = orchestrator.run(
            run_id,
            downstream=lambda *_: downstream_calls.append("called"),
        )
        self.assertEqual(result.status, "FAILED")
        self.assertEqual(result.validation_status, "NOT_RUN")
        self.assertEqual(downstream_calls, [])

    def test_validation_failure_propagates_and_prevents_downstream(self):
        run_id = str(uuid.uuid4())
        store = InMemoryManifestStore()
        spark = FakeValidationSpark(make_frames())
        downstream_calls = []

        class SuccessfulIngestor:
            def __init__(self, _spark, _source_dir, *, pipeline_run_id, pipeline_name, manifest_recorder):
                self.run_id = pipeline_run_id
                self.pipeline_name = pipeline_name
                self.recorder = manifest_recorder

            def run_all(self):
                records = []
                for spec in FEED_SPECS:
                    attempt = str(uuid.uuid4())
                    start = event(self.run_id, spec, attempt)
                    self.recorder(start)
                    frame = FakeDataFrame(spec.schema_contract.required_columns, 2)
                    for col_name in (
                        "_source_file", "_source_system", "_ingestion_run_id", "_ingestion_timestamp"
                    ):
                        frame = frame.withColumn(col_name, None)
                    terminal = event(
                        self.run_id, spec, attempt, "SUCCESS",
                        completed_at="2026-01-01T00:01:00Z", record_count=2,
                        schema_fingerprint=schema_fingerprint(frame),
                    )
                    self.recorder(terminal)
                    records.append(terminal)
                    # Deliberately leave the staging table absent to cause validation failure.
                return StagingRunResult(self.run_id, self.pipeline_name, "SUCCESS", tuple(records))

        result = BronzePipelineOrchestrator(
            spark,
            ".",
            store,
            ingestor_factory=SuccessfulIngestor,
            quality_check=lambda _df, _name: (),
        ).run(run_id, downstream=lambda *_: downstream_calls.append("called"))
        self.assertEqual(result.status, "FAILED")
        self.assertEqual(result.validation_status, "FAIL")
        self.assertEqual(downstream_calls, [])


if __name__ == "__main__":
    unittest.main()
