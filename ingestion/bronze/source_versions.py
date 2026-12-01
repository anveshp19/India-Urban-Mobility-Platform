"""Content-addressed GTFS feed version detection and isolated state storage.

This state is deliberately separate from the Bronze ingestion manifest. The
manifest remains an immutable ten-feed attempt contract.
"""
from __future__ import annotations

import hashlib
import os
import re
import shutil
import tempfile
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping, Protocol, Sequence

from .staging_ingestion import FEED_SPECS, FeedSpec

DEFAULT_SOURCE_VERSION_TABLE = "anvesh.bronze_control.gtfs_source_versions"
SOURCE_VERSION_COLUMNS = (
    "event_id", "pipeline_run_id", "stage_execution_id", "source_file", "dataset_name",
    "file_size_bytes", "checksum", "previous_version", "current_version",
    "processing_decision", "processing_status", "detection_timestamp", "started_at",
    "completed_at", "rows_processed", "error_details",
)
SOURCE_VERSION_TABLE_DDL = """CREATE TABLE anvesh.bronze_control.gtfs_source_versions (
  event_id STRING NOT NULL, pipeline_run_id STRING NOT NULL,
  stage_execution_id STRING NOT NULL, source_file STRING NOT NULL,
  dataset_name STRING NOT NULL, file_size_bytes BIGINT, checksum STRING,
  previous_version STRING, current_version STRING,
  processing_decision STRING NOT NULL, processing_status STRING NOT NULL,
  detection_timestamp TIMESTAMP NOT NULL, started_at TIMESTAMP NOT NULL,
  completed_at TIMESTAMP, rows_processed BIGINT, error_details STRING
) USING DELTA"""


def utc_now():
    return datetime.now(timezone.utc)


class SourceVersionError(RuntimeError):
    pass


@dataclass(frozen=True)
class SourceVersionRecord:
    event_id: str
    pipeline_run_id: str
    stage_execution_id: str
    source_file: str
    dataset_name: str
    file_size_bytes: int | None
    checksum: str | None
    previous_version: str | None
    current_version: str | None
    processing_decision: str
    processing_status: str
    detection_timestamp: datetime
    started_at: datetime
    completed_at: datetime | None = None
    rows_processed: int | None = None
    error_details: str | None = None


@dataclass(frozen=True)
class SourceSnapshot:
    records: tuple[SourceVersionRecord, ...]

    @property
    def failures(self):
        return tuple(record for record in self.records if record.processing_decision == "FAILED")

    @property
    def changed_datasets(self):
        return tuple(record.dataset_name for record in self.records
                     if record.processing_decision in {"NEW", "CHANGED"})

    @property
    def unchanged_datasets(self):
        return tuple(record.dataset_name for record in self.records
                     if record.processing_decision == "UNCHANGED")


class SourceVersionStore(Protocol):
    def latest_successful_versions(self) -> Mapping[str, str]: ...
    def record(self, record: SourceVersionRecord) -> None: ...
    def record_many(self, records: Sequence[SourceVersionRecord]) -> None: ...


class SourceVersionDetector:
    def __init__(self, feed_specs: Sequence[FeedSpec] = FEED_SPECS, *, chunk_size: int = 1024 * 1024):
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        self.feed_specs = tuple(feed_specs)
        self.chunk_size = chunk_size

    def _fingerprint(self, root: Path, source_file: str) -> tuple[int, str]:
        path = root / source_file
        resolved_root = root.resolve(strict=True)
        resolved_path = path.resolve(strict=True)
        try:
            resolved_path.relative_to(resolved_root)
        except ValueError as error:
            raise SourceVersionError(f"GTFS file resolves outside source directory: {source_file}") from error
        if not resolved_path.is_file():
            raise FileNotFoundError(f"GTFS source file is not a regular file: {source_file}")

        digest = hashlib.sha256()
        bytes_read = 0
        with resolved_path.open("rb") as source:
            before = os.fstat(source.fileno())
            while True:
                chunk = source.read(self.chunk_size)
                if not chunk:
                    break
                digest.update(chunk)
                bytes_read += len(chunk)
            after = os.fstat(source.fileno())
        current_path = resolved_path.stat()
        if (before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns
                or before.st_ino != after.st_ino or bytes_read != after.st_size
                or current_path.st_ino != after.st_ino):
            raise SourceVersionError(f"Source changed while checksum was being calculated: {source_file}")
        return bytes_read, digest.hexdigest()

    @contextmanager
    def materialize_snapshot(self, source_dir, snapshot: SourceSnapshot, *, snapshot_root=None):
        """Copy and verify all ten feeds before Spark reads an immutable run snapshot.

        A shared snapshot root is required for cluster execution so executors can
        access the copied files. Local execution may use an automatically cleaned
        temporary directory.
        """
        if snapshot.failures or len(snapshot.records) != len(self.feed_specs):
            raise SourceVersionError("Cannot materialize an incomplete source snapshot.")
        root = Path(source_dir)
        if snapshot_root is not None:
            shared_root = Path(snapshot_root)
            if not shared_root.is_dir():
                raise SourceVersionError(
                    f"Shared GTFS snapshot directory is not provisioned or accessible: {shared_root}"
                )
            first = snapshot.records[0]
            target_root = shared_root / f"run_{first.pipeline_run_id}_stage_{first.stage_execution_id}"
            try:
                target_root.mkdir(exist_ok=False)
            except Exception as error:
                raise SourceVersionError(f"Cannot create unique shared feed snapshot {target_root}: {error}") from error
            yield from self._copy_verified(root, target_root, snapshot)
            return

        with tempfile.TemporaryDirectory(prefix="gtfs_snapshot_") as temporary:
            target_root = Path(temporary)
            yield from self._copy_verified(root, target_root, snapshot)

    def _copy_verified(self, root: Path, target_root: Path, snapshot: SourceSnapshot):
        by_name = {item.source_file: item for item in snapshot.records}
        if set(by_name) != {item.source_file for item in self.feed_specs}:
            raise SourceVersionError("Snapshot does not contain exactly the configured GTFS feeds.")
        for spec in self.feed_specs:
            expected = by_name[spec.source_file]
            source = root / spec.source_file
            target = target_root / spec.source_file
            try:
                shutil.copyfile(source, target)
                size, checksum = self._fingerprint(target_root, spec.source_file)
            except Exception as error:
                raise SourceVersionError(f"Cannot create immutable snapshot for {spec.source_file}: {error}") from error
            if size != expected.file_size_bytes or checksum != expected.checksum:
                raise SourceVersionError(
                    f"Feed changed after version detection; refusing a mixed snapshot: {spec.source_file}"
                )
            if target_root.parent != target_root and target_root.name.startswith("run_"):
                target.chmod(0o444)
        if target_root.name.startswith("run_"):
            target_root.chmod(0o555)
        yield target_root

    def detect(self, source_dir, previous_versions: Mapping[str, str], *,
               pipeline_run_id: str, stage_execution_id: str) -> SourceSnapshot:
        root = Path(source_dir)
        detected_at = utc_now()
        records = []
        for spec in self.feed_specs:
            previous = previous_versions.get(spec.logical_table)
            try:
                size, checksum = self._fingerprint(root, spec.source_file)
                decision = "NEW" if previous is None else ("UNCHANGED" if checksum == previous else "CHANGED")
                error = None
            except Exception as exc:
                size, checksum, decision = None, None, "FAILED"
                error = f"{exc.__class__.__name__}: {exc}"[:4000]
            event_seed = f"{pipeline_run_id}:{stage_execution_id}:{spec.logical_table}"
            records.append(SourceVersionRecord(
                event_id=str(uuid.uuid5(uuid.NAMESPACE_URL, event_seed)),
                pipeline_run_id=pipeline_run_id, stage_execution_id=stage_execution_id,
                source_file=spec.source_file, dataset_name=spec.logical_table,
                file_size_bytes=size, checksum=checksum, previous_version=previous,
                current_version=checksum, processing_decision=decision,
                processing_status="PENDING" if decision != "FAILED" else "FAILED",
                detection_timestamp=detected_at, started_at=detected_at,
                completed_at=detected_at if decision == "FAILED" else None,
                error_details=error,
            ))
        return SourceSnapshot(tuple(records))


class InMemorySourceVersionStore:
    """Local fake with the same successful-version rules as the Delta adapter."""
    def __init__(self):
        self.records: dict[str, SourceVersionRecord] = {}

    def latest_successful_versions(self) -> Mapping[str, str]:
        latest = {}
        for item in sorted(self.records.values(), key=lambda r: r.completed_at or r.detection_timestamp):
            if item.processing_status == "SUCCESS" and item.current_version:
                latest[item.dataset_name] = item.current_version
        return latest

    def record(self, record: SourceVersionRecord) -> None:
        self.records[record.event_id] = record

    def record_many(self, records: Sequence[SourceVersionRecord]) -> None:
        for record in records:
            self.record(record)

    def complete(self, record: SourceVersionRecord, *, success: bool, rows_processed=None, error=None):
        decision = record.processing_decision if success else "FAILED"
        updated = replace(record, processing_decision=decision,
                          processing_status="SUCCESS" if success else "FAILED",
                          completed_at=utc_now(), rows_processed=rows_processed,
                          error_details=(str(error)[:4000] if error else None))
        self.record(updated)
        return updated

    def complete_many(self, records: Sequence[SourceVersionRecord], *, success: bool,
                      rows_processed: Mapping[str, int | None] | None = None, error=None):
        return tuple(self.complete(record, success=success,
            rows_processed=(rows_processed or {}).get(record.dataset_name), error=error)
            for record in records)


class DeltaSourceVersionStore:
    """MERGE-backed source history; the exact isolated table must be provisioned first."""
    def __init__(self, spark, table_name: str = DEFAULT_SOURCE_VERSION_TABLE):
        parts = table_name.split(".") if isinstance(table_name, str) else ()
        if (len(parts) != 3 or parts[1:] != ["bronze_control", "gtfs_source_versions"]
                or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", parts[0])):
            raise ValueError("Source-version persistence is restricted to <catalog>.bronze_control.gtfs_source_versions.")
        self.spark = spark
        self.table_name = table_name

    @staticmethod
    def _schema():
        from pyspark.sql.types import (LongType, StringType, StructField, StructType, TimestampType)
        return StructType([
            StructField("event_id", StringType(), False),
            StructField("pipeline_run_id", StringType(), False),
            StructField("stage_execution_id", StringType(), False),
            StructField("source_file", StringType(), False),
            StructField("dataset_name", StringType(), False),
            StructField("file_size_bytes", LongType(), True),
            StructField("checksum", StringType(), True),
            StructField("previous_version", StringType(), True),
            StructField("current_version", StringType(), True),
            StructField("processing_decision", StringType(), False),
            StructField("processing_status", StringType(), False),
            StructField("detection_timestamp", TimestampType(), False),
            StructField("started_at", TimestampType(), False),
            StructField("completed_at", TimestampType(), True),
            StructField("rows_processed", LongType(), True),
            StructField("error_details", StringType(), True),
        ])

    def _existing(self):
        try:
            if not self.spark.catalog.tableExists(self.table_name):
                raise SourceVersionError(f"Source-version table {self.table_name} is not provisioned.")
            frame = self.spark.table(self.table_name)
        except SourceVersionError:
            raise
        except Exception as error:
            raise SourceVersionError(f"Cannot verify source-version table {self.table_name}: {error}") from error
        expected = self._schema().fields
        observed = frame.schema.fields
        expected_shape = tuple((f.name, f.dataType.simpleString()) for f in expected)
        observed_shape = tuple((f.name, f.dataType.simpleString()) for f in observed)
        if expected_shape != observed_shape:
            raise SourceVersionError(f"Source-version table schema mismatch: expected {expected_shape}, got {observed_shape}")
        return frame

    def latest_successful_versions(self) -> Mapping[str, str]:
        from pyspark.sql import Window, functions as F
        frame = self._existing().where("processing_status = 'SUCCESS' AND current_version IS NOT NULL")
        window = Window.partitionBy("dataset_name").orderBy(F.col("completed_at").desc(), F.col("event_id").desc())
        rows = frame.withColumn("_rank", F.row_number().over(window)).where("_rank = 1").collect()
        return {row["dataset_name"]: row["current_version"] for row in rows}

    def record(self, record: SourceVersionRecord) -> None:
        self.record_many((record,))

    def record_many(self, records: Sequence[SourceVersionRecord]) -> None:
        records = tuple(records)
        if not records:
            return
        from delta.tables import DeltaTable
        target_frame = self._existing()
        source = self.spark.createDataFrame([record.__dict__ for record in records], schema=target_frame.schema)
        (DeltaTable.forName(self.spark, self.table_name).alias("target")
         .merge(source.alias("source"), "target.event_id = source.event_id")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

    def complete(self, record: SourceVersionRecord, *, success: bool, rows_processed=None, error=None):
        updated = replace(record,
            processing_decision=record.processing_decision if success else "FAILED",
            processing_status="SUCCESS" if success else "FAILED",
            completed_at=utc_now(), rows_processed=rows_processed,
            error_details=(str(error)[:4000] if error else None))
        self.record(updated)
        return updated

    def complete_many(self, records: Sequence[SourceVersionRecord], *, success: bool,
                      rows_processed: Mapping[str, int | None] | None = None, error=None):
        updated = tuple(replace(record,
            processing_decision=record.processing_decision if success else "FAILED",
            processing_status="SUCCESS" if success else "FAILED",
            completed_at=utc_now(), rows_processed=(rows_processed or {}).get(record.dataset_name),
            error_details=(str(error)[:4000] if error else None)) for record in records)
        self.record_many(updated)
        return updated
