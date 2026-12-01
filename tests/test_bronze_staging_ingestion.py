"""Local-only tests for isolated Bronze staging primitives (no PySpark)."""

from __future__ import annotations

import tempfile
import unittest
import uuid
from pathlib import Path

from ingestion.bronze.staging_ingestion import (
    ACTIVE_BRONZE_TABLES,
    FEED_BY_FILE,
    FEED_SPECS,
    STAGING_LOGICAL_TABLES,
    FeedManifestRecord,
    InvalidStagingDestination,
    ManifestConsistencyError,
    SchemaValidationError,
    StagingIngestor,
    StagingRunFailed,
    create_attempt_id,
    create_pipeline_run_id,
    staging_table_name,
    validate_dataframe_schema,
    validate_manifest_consistency,
    validate_staging_destination,
)
from ingestion.bronze.manifest import InMemoryManifestStore


class FakeType:
    def __init__(self, name: str):
        self.name = name

    def simpleString(self) -> str:
        return self.name


class FakeField:
    def __init__(self, name: str, data_type: str = "string", nullable: bool = True):
        self.name = name
        self.dataType = FakeType(data_type)
        self.nullable = nullable


class FakeSchema:
    def __init__(self, names: tuple[str, ...]):
        self.fields = [FakeField(name) for name in names]


class FakeWriter:
    def __init__(self, dataframe: "FakeDataFrame", spark: "FakeSpark"):
        self.dataframe = dataframe
        self.spark = spark
        self.write_format = None
        self.write_mode = None

    def format(self, value: str) -> "FakeWriter":
        self.write_format = value
        return self

    def mode(self, value: str) -> "FakeWriter":
        self.write_mode = value
        return self

    def saveAsTable(self, destination: str) -> None:
        if self.write_format != "delta" or self.write_mode != "errorifexists":
            raise AssertionError("Staging writer must use Delta + errorifexists.")
        if destination in self.spark.tables:
            raise FileExistsError(destination)
        self.spark.tables[destination] = self.dataframe
        self.spark.write_destinations.append(destination)


class FakeDataFrame:
    def __init__(self, names: tuple[str, ...], count: int = 2, spark=None):
        self.schema = FakeSchema(names)
        self._count = count
        self._spark = spark
        self.write = FakeWriter(self, spark) if spark is not None else None

    def count(self) -> int:
        return self._count

    def withColumn(self, name: str, _value) -> "FakeDataFrame":
        columns = [field.name for field in self.schema.fields]
        if name in columns:
            columns.remove(name)
        result = FakeDataFrame(tuple(columns + [name]), self._count, self._spark)
        return result


class FakeRead:
    def __init__(self, spark: "FakeSpark"):
        self.spark = spark
        self.options = {}

    def option(self, name: str, value) -> "FakeRead":
        self.options[name] = value
        return self

    def csv(self, path: str) -> FakeDataFrame:
        filename = Path(path).name
        return self.spark.frames[filename]


class FakeSpark:
    def __init__(self, frames: dict[str, FakeDataFrame]):
        self.frames = frames
        self.tables = {}
        self.write_destinations = []
        self.read = FakeRead(self)
        for frame in frames.values():
            frame._spark = self
            frame.write = FakeWriter(frame, self)

    def table(self, name: str) -> FakeDataFrame:
        return self.tables[name]


def make_frames(missing_column_file: str | None = None) -> dict[str, FakeDataFrame]:
    result = {}
    for spec in FEED_SPECS:
        columns = list(spec.schema_contract.required_columns)
        if spec.source_file == missing_column_file:
            columns.pop()
        result[spec.source_file] = FakeDataFrame(tuple(columns))
    return result


def write_source_csvs(directory: str, *, omit_file: str | None = None) -> None:
    for spec in FEED_SPECS:
        if spec.source_file == omit_file:
            continue
        headers = ",".join(spec.schema_contract.required_columns)
        Path(directory, spec.source_file).write_text(
            f"{headers}\n{','.join('x' for _ in spec.schema_contract.required_columns)}\n",
            encoding="utf-8",
        )


def make_record(run_id: str, spec, attempt_id: str, status: str = "SUCCESS"):
    target = staging_table_name(run_id, attempt_id, spec.logical_table)
    return FeedManifestRecord(
        pipeline_run_id=run_id,
        pipeline_name="test",
        logical_table=spec.logical_table,
        source_file=spec.source_file,
        attempt_id=attempt_id,
        staging_table=target,
        status=status,
        record_count=2 if status == "SUCCESS" else None,
        schema_fingerprint="f" * 64 if status == "SUCCESS" else None,
        ingestion_timestamp="2026-01-01T00:00:00Z",
        started_at="2026-01-01T00:00:00Z",
        completed_at="2026-01-01T00:00:00Z",
        error_details=None if status == "SUCCESS" else "synthetic failure",
    )


class BronzeStagingTests(unittest.TestCase):
    def test_run_and_attempt_ids_are_unique_uuids(self):
        runs = {create_pipeline_run_id() for _ in range(100)}
        attempts = {create_attempt_id() for _ in range(100)}
        self.assertEqual(len(runs), 100)
        self.assertEqual(len(attempts), 100)
        for value in runs | attempts:
            self.assertEqual(str(uuid.UUID(value)), value)

    def test_exact_mapping_of_all_ten_feeds(self):
        self.assertEqual(len(FEED_SPECS), 10)
        self.assertEqual(set(FEED_BY_FILE), {spec.source_file for spec in FEED_SPECS})
        self.assertEqual(STAGING_LOGICAL_TABLES, {spec.logical_table for spec in FEED_SPECS})
        self.assertEqual(
            {"stops.txt", "routes.txt", "agency.txt", "calendar.txt", "trips.txt",
             "stop_times.txt", "shapes.txt", "fare_attributes.txt", "fare_rules.txt",
             "feed_info.txt"},
            set(FEED_BY_FILE),
        )

    def test_staging_destination_is_deterministic_and_validated(self):
        run_id = "00000000-0000-0000-0000-000000000001"
        attempt_id = "00000000-0000-0000-0000-000000000002"
        target = staging_table_name(run_id, attempt_id, "bronze_stops")
        self.assertEqual(
            target,
            "anvesh.bronze_staging.r_00000000000000000000000000000001_"
            "a_00000000000000000000000000000002_bronze_stops",
        )
        self.assertEqual(
            validate_staging_destination(target, run_id, attempt_id, "bronze_stops"),
            target,
        )

    def test_active_bronze_destinations_are_rejected(self):
        run_id = str(uuid.uuid4())
        attempt_id = str(uuid.uuid4())
        for active in ACTIVE_BRONZE_TABLES:
            with self.subTest(active=active), self.assertRaises(InvalidStagingDestination):
                validate_staging_destination(active, run_id, attempt_id, "bronze_stops")

    def test_invalid_or_non_allowlisted_destination_is_rejected(self):
        with self.assertRaises(InvalidStagingDestination):
            validate_staging_destination(
                "anvesh.default.bronze_stops", str(uuid.uuid4()), str(uuid.uuid4()),
                "bronze_stops",
            )
        with self.assertRaises(InvalidStagingDestination):
            staging_table_name(str(uuid.uuid4()), str(uuid.uuid4()), "bronze_unknown")

    def test_missing_source_is_failed_and_never_written(self):
        run_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as directory:
            spark = FakeSpark(make_frames())
            ingestor = StagingIngestor(spark, directory, pipeline_run_id=run_id)
            record = ingestor.stage_feed("stops.txt")
        self.assertEqual(record.status, "FAILED")
        self.assertIn("not found", record.error_details)
        self.assertEqual(spark.write_destinations, [])

    def test_malformed_csv_row_is_failed_before_spark_write(self):
        run_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "stops.txt").write_text(
                "stop_id,stop_name,stop_lat,stop_lon\n1,Stop,17.4\n",
                encoding="utf-8",
            )
            spark = FakeSpark(make_frames())
            ingestor = StagingIngestor(
                spark, directory, pipeline_run_id=run_id,
                metadata_enricher=test_metadata_enricher,
            )
            record = ingestor.stage_feed("stops.txt")
        self.assertEqual(record.status, "FAILED")
        self.assertIn("expected 4", record.error_details)
        self.assertEqual(spark.write_destinations, [])

    def test_schema_mismatch_fails_before_write(self):
        run_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "stops.txt").touch()
            # Header validity is checked before the mocked Spark schema.
            Path(directory, "stops.txt").write_text(
                ",".join(FEED_BY_FILE["stops.txt"].schema_contract.required_columns)
                + "\n1,Stop,17.4,78.4\n",
                encoding="utf-8",
            )
            spark = FakeSpark(make_frames("stops.txt"))
            ingestor = StagingIngestor(spark, directory, pipeline_run_id=run_id)
            record = ingestor.stage_feed("stops.txt")
        self.assertEqual(record.status, "FAILED")
        self.assertIn("Missing required columns", record.error_details)
        self.assertEqual(spark.write_destinations, [])

    def test_successful_run_writes_only_staging_and_collects_counts(self):
        run_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as directory:
            write_source_csvs(directory)
            spark = FakeSpark(make_frames())
            ingestor = StagingIngestor(
                spark,
                directory,
                pipeline_run_id=run_id,
                metadata_enricher=test_metadata_enricher,
            )
            result = ingestor.run_all()
        self.assertEqual(result.status, "SUCCESS")
        self.assertEqual(len(result.records), 10)
        self.assertTrue(all(record.status == "SUCCESS" for record in result.records))
        self.assertTrue(all(record.record_count == 2 for record in result.records))
        self.assertEqual(len(spark.write_destinations), 10)
        self.assertEqual(spark.read.options.get("encoding"), "UTF-8")
        self.assertIs(spark.read.options.get("multiLine"), True)
        self.assertEqual(spark.read.options.get("mode"), "FAILFAST")
        self.assertTrue(all(name.startswith("anvesh.bronze_staging.") for name in spark.write_destinations))
        self.assertTrue(all(name not in ACTIVE_BRONZE_TABLES for name in spark.write_destinations))
        self.assertTrue(all(spark.tables[name].write.write_mode == "errorifexists" for name in spark.write_destinations))
        self.assertTrue(
            all(
                {"_source_file", "_source_system", "_ingestion_run_id", "_ingestion_timestamp"}
                <= {field.name for field in spark.tables[name].schema.fields}
                for name in spark.write_destinations
            )
        )

    def test_existing_staging_destination_is_not_overwritten(self):
        run_id = str(uuid.uuid4())
        attempt_id = str(uuid.uuid4())
        target = staging_table_name(run_id, attempt_id, "bronze_stops")
        existing = FakeDataFrame(("sentinel",), count=7)
        with tempfile.TemporaryDirectory() as directory:
            write_source_csvs(directory)
            spark = FakeSpark(make_frames())
            spark.tables[target] = existing
            ingestor = StagingIngestor(
                spark,
                directory,
                pipeline_run_id=run_id,
                attempt_id_factory=lambda: attempt_id,
                metadata_enricher=test_metadata_enricher,
            )
            result = ingestor.stage_feed("stops.txt")
        self.assertEqual(result.status, "FAILED")
        self.assertIn(target, result.error_details)
        self.assertIs(spark.tables[target], existing)
        self.assertEqual(spark.write_destinations, [])

    def test_partial_failures_are_persisted_as_failed_manifest_outcomes(self):
        run_id = str(uuid.uuid4())
        store = InMemoryManifestStore()
        with tempfile.TemporaryDirectory() as directory:
            write_source_csvs(directory, omit_file="stops.txt")
            spark = FakeSpark(make_frames())
            ingestor = StagingIngestor(
                spark,
                directory,
                pipeline_run_id=run_id,
                metadata_enricher=test_metadata_enricher,
                manifest_recorder=store.record,
            )
            with self.assertRaises(StagingRunFailed):
                ingestor.run_all()
        records = store.get_run_records(run_id)
        self.assertEqual(len(records), 10)
        failed = [record for record in records if record.status == "FAILED"]
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0].logical_table, "bronze_stops")
        self.assertIn("not found", failed[0].error_details)

    def test_failed_feed_makes_whole_run_failed(self):
        run_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as directory:
            write_source_csvs(directory, omit_file="stops.txt")
            spark = FakeSpark(make_frames())
            ingestor = StagingIngestor(
                spark,
                directory,
                pipeline_run_id=run_id,
                metadata_enricher=test_metadata_enricher,
            )
            with self.assertRaises(StagingRunFailed) as raised:
                ingestor.run_all()
        self.assertEqual(raised.exception.status, "FAILED")
        self.assertEqual(len(raised.exception.records), 10)
        self.assertIn("bronze_stops", raised.exception.failed_feeds)
        self.assertEqual(sum(record.status == "FAILED" for record in raised.exception.records), 1)

    def test_multiple_failed_feeds_are_retained_in_run_failure(self):
        run_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as directory:
            write_source_csvs(directory, omit_file="stops.txt")
            Path(directory, "routes.txt").unlink()
            spark = FakeSpark(make_frames())
            ingestor = StagingIngestor(
                spark, directory, pipeline_run_id=run_id,
                metadata_enricher=test_metadata_enricher,
            )
            with self.assertRaises(StagingRunFailed) as raised:
                ingestor.run_all()
        self.assertEqual(set(raised.exception.failed_feeds), {"bronze_stops", "bronze_routes"})

    def test_manifest_recorder_receives_started_and_terminal_feed_events(self):
        run_id = str(uuid.uuid4())
        store = InMemoryManifestStore()
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "stops.txt").write_text(
                "stop_id,stop_name,stop_lat,stop_lon\n1,Stop,17.4,78.4\n",
                encoding="utf-8",
            )
            spark = FakeSpark(make_frames())
            ingestor = StagingIngestor(
                spark, directory, pipeline_run_id=run_id,
                metadata_enricher=test_metadata_enricher,
                manifest_recorder=store.record,
            )
            result = ingestor.stage_feed("stops.txt")
        persisted = store.get_run_records(run_id)
        self.assertEqual(result.status, "SUCCESS")
        self.assertEqual(len(persisted), 1)
        self.assertEqual(persisted[0].status, "SUCCESS")
        self.assertEqual(persisted[0].record_count, 2)

    def test_manifest_requires_one_selected_successful_attempt_per_feed(self):
        run_id = str(uuid.uuid4())
        records = [make_record(run_id, spec, str(uuid.uuid4())) for spec in FEED_SPECS]
        selected = {record.logical_table: record.attempt_id for record in records}
        validate_manifest_consistency(records, run_id, selected)
        with self.assertRaises(ManifestConsistencyError):
            validate_manifest_consistency(records[:-1], run_id, selected)
        with self.assertRaises(ManifestConsistencyError):
            validate_manifest_consistency(records, run_id, {**selected, "bronze_stops": str(uuid.uuid4())})

    def test_retry_has_new_attempt_and_selection_can_choose_retry(self):
        run_id = str(uuid.uuid4())
        stop_spec = FEED_BY_FILE["stops.txt"]
        first_attempt, retry_attempt = str(uuid.uuid4()), str(uuid.uuid4())
        records = [make_record(run_id, spec, str(uuid.uuid4())) for spec in FEED_SPECS if spec != stop_spec]
        records.extend((
            make_record(run_id, stop_spec, first_attempt, "FAILED"),
            make_record(run_id, stop_spec, retry_attempt, "SUCCESS"),
        ))
        self.assertNotEqual(
            staging_table_name(run_id, first_attempt, "bronze_stops"),
            staging_table_name(run_id, retry_attempt, "bronze_stops"),
        )
        selected = {record.logical_table: record.attempt_id for record in records if record.status == "SUCCESS"}
        validate_manifest_consistency(records, run_id, selected)
        selected["bronze_stops"] = first_attempt
        with self.assertRaises(ManifestConsistencyError):
            validate_manifest_consistency(records, run_id, selected)

    def test_schema_validator_rejects_missing_required_field(self):
        dataframe = FakeDataFrame(("stop_id",))
        with self.assertRaises(SchemaValidationError):
            validate_dataframe_schema(dataframe, FEED_BY_FILE["stops.txt"].schema_contract)

    def test_csv_header_validation_fails_before_spark_write(self):
        run_id = str(uuid.uuid4())
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "stops.txt").write_text("stop_id,stop_name\n1,Stop\n", encoding="utf-8")
            spark = FakeSpark(make_frames())
            ingestor = StagingIngestor(
                spark,
                directory,
                pipeline_run_id=run_id,
                metadata_enricher=test_metadata_enricher,
            )
            record = ingestor.stage_feed("stops.txt")
        self.assertEqual(record.status, "FAILED")
        self.assertIn("CSV is missing required columns", record.error_details)
        self.assertEqual(spark.write_destinations, [])


def test_metadata_enricher(dataframe: FakeDataFrame, source_file: str, pipeline_run_id: str):
    for name in ("_source_file", "_source_system", "_ingestion_run_id", "_ingestion_timestamp"):
        dataframe = dataframe.withColumn(name, (source_file, pipeline_run_id))
    return dataframe


if __name__ == "__main__":
    unittest.main()
