"""Attempt-level manifest stores for isolated Bronze staging.

The Delta adapter only writes to an already-existing, schema-compatible table.
It never creates a schema or table. Local orchestration tests use the in-memory
store and do not import PySpark or Delta Lake.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Protocol, Sequence

from ingestion.bronze.staging_ingestion import (
    FEED_BY_TABLE,
    FeedManifestRecord,
    _normalize_uuid,
    validate_staging_destination,
)


DEFAULT_MANIFEST_TABLE = "anvesh.bronze_control.bronze_ingestion_manifest"
MANIFEST_COLUMNS = (
    "pipeline_run_id",
    "pipeline_name",
    "attempt_id",
    "dataset_name",
    "source_file",
    "staging_table",
    "execution_status",
    "started_at",
    "completed_at",
    "row_count",
    "schema_fingerprint",
    "error_details",
)
_TERMINAL_STATUSES = frozenset({"SUCCESS", "FAILED"})


class ManifestError(RuntimeError):
    """Base class for manifest persistence and state-transition errors."""


class ManifestTableUnavailable(ManifestError):
    """The configured control table is absent or inaccessible."""


class ManifestConflict(ManifestError):
    """An attempt key already has a conflicting event or terminal result."""


class ManifestStore(Protocol):
    def record(self, record: FeedManifestRecord) -> None: ...

    def get_run_records(self, pipeline_run_id: str) -> tuple[FeedManifestRecord, ...]: ...

    def get_all_records(self) -> tuple[FeedManifestRecord, ...]: ...


def _key(record: FeedManifestRecord) -> tuple[str, str, str]:
    return (
        _normalize_uuid(record.pipeline_run_id, "pipeline_run_id"),
        _normalize_uuid(record.attempt_id, "attempt_id"),
        record.logical_table,
    )


def _validate_record(record: FeedManifestRecord) -> None:
    normalized_run_id = _normalize_uuid(record.pipeline_run_id, "pipeline_run_id")
    normalized_attempt_id = _normalize_uuid(record.attempt_id, "attempt_id")
    if record.pipeline_run_id != normalized_run_id:
        raise ManifestError("pipeline_run_id must use canonical lowercase UUID formatting.")
    if record.attempt_id != normalized_attempt_id:
        raise ManifestError("attempt_id must use canonical lowercase UUID formatting.")
    if record.status not in {"STARTED", *_TERMINAL_STATUSES}:
        raise ManifestError(f"Unsupported attempt status: {record.status!r}")
    if not record.pipeline_name.strip():
        raise ManifestError("pipeline_name must not be empty.")
    if not record.logical_table or not record.source_file or not record.staging_table:
        raise ManifestError("dataset, source file, and staging table are required.")
    spec = FEED_BY_TABLE.get(record.logical_table)
    if spec is None or record.source_file != spec.source_file:
        raise ManifestError("dataset_name/source_file does not match the GTFS allowlist.")
    try:
        validate_staging_destination(
            record.staging_table,
            record.pipeline_run_id,
            record.attempt_id,
            record.logical_table,
        )
    except Exception as error:
        raise ManifestError(f"Manifest destination is not an allowed staging table: {error}") from error
    if record.status == "STARTED":
        if record.completed_at is not None or record.record_count is not None:
            raise ManifestError("STARTED records cannot contain completion/count values.")
    else:
        if record.completed_at is None:
            raise ManifestError("Terminal records require completed_at.")
        if record.status == "SUCCESS":
            if record.record_count is None or record.record_count < 0:
                raise ManifestError("SUCCESS records require a non-negative row_count.")
            import re
            if not record.schema_fingerprint or not re.fullmatch(
                r"[0-9a-f]{64}", record.schema_fingerprint
            ):
                raise ManifestError("SUCCESS records require a SHA-256 schema fingerprint.")
            if record.error_details:
                raise ManifestError("SUCCESS records cannot contain error_details.")
        elif not record.error_details:
            raise ManifestError("FAILED records require error_details.")


def _same_start_identity(left: FeedManifestRecord, right: FeedManifestRecord) -> bool:
    return all(
        getattr(left, name) == getattr(right, name)
        for name in (
            "pipeline_run_id",
            "pipeline_name",
            "logical_table",
            "source_file",
            "attempt_id",
            "staging_table",
            "started_at",
        )
    )


class InMemoryManifestStore:
    """Idempotent run/attempt store used by unit tests and local orchestration."""

    def __init__(self) -> None:
        self._records: dict[tuple[str, str, str], FeedManifestRecord] = {}
        self.write_count = 0

    def record(self, record: FeedManifestRecord) -> None:
        _validate_record(record)
        key = _key(record)
        existing = self._records.get(key)
        if existing == record:
            return
        if existing is None:
            self._records[key] = record
            self.write_count += 1
            return
        if (
            existing.status == "STARTED"
            and record.status in _TERMINAL_STATUSES
            and _same_start_identity(existing, record)
        ):
            self._records[key] = record
            self.write_count += 1
            return
        raise ManifestConflict(f"Conflicting event for attempt key {key}.")

    def get_run_records(self, pipeline_run_id: str) -> tuple[FeedManifestRecord, ...]:
        run_id = _normalize_uuid(pipeline_run_id, "pipeline_run_id")
        return tuple(
            record for record in self._records.values()
            if record.pipeline_run_id == run_id
        )

    def get_all_records(self) -> tuple[FeedManifestRecord, ...]:
        return tuple(self._records.values())


class DeltaManifestStore:
    """Delta MERGE adapter for an administrator-provisioned manifest table.

    The table must already exist with the documented columns and types. The
    adapter checks before every write and raises instead of creating it. Delta
    MERGE is used to make sequential duplicate events idempotent. This class
    does not claim a uniqueness constraint or cross-writer serialization.
    """

    def __init__(self, spark, table_name: str = DEFAULT_MANIFEST_TABLE) -> None:
        if table_name != DEFAULT_MANIFEST_TABLE:
            raise ValueError(
                "Manifest persistence is restricted to the configured control table "
                f"{DEFAULT_MANIFEST_TABLE!r}."
            )
        self.spark = spark
        self.table_name = table_name

    def _table_and_schema(self):
        try:
            exists = self.spark.catalog.tableExists(self.table_name)
        except Exception as error:
            raise ManifestTableUnavailable(
                f"Cannot verify manifest table {self.table_name}: {error}"
            ) from error
        if not exists:
            raise ManifestTableUnavailable(
                f"Manifest table {self.table_name} does not exist or is not visible; "
                "no table was created."
            )

        dataframe = self.spark.table(self.table_name)
        observed_columns = tuple(field.name for field in dataframe.schema.fields)
        expected_types = {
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
        observed_types = {
            field.name: field.dataType.simpleString().lower()
            for field in dataframe.schema.fields
        }
        if observed_columns != MANIFEST_COLUMNS:
            raise ManifestTableUnavailable(
                "Manifest table schema is incompatible; columns must match the exact "
                f"required order with no extras. expected={MANIFEST_COLUMNS}, "
                f"observed={observed_columns}."
            )
        mismatched = {
            name: (expected, observed_types.get(name))
            for name, expected in expected_types.items()
            if observed_types.get(name) != expected
        }
        if mismatched:
            raise ManifestTableUnavailable(
                f"Manifest table schema is incompatible; mismatched={mismatched}."
            )
        return dataframe

    @staticmethod
    def _to_datetime(value: str | None):
        if value is None:
            return None
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).replace(tzinfo=None)

    @staticmethod
    def _from_row(row) -> FeedManifestRecord:
        def as_iso(value):
            if value is None:
                return None
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

        return FeedManifestRecord(
            pipeline_run_id=row.pipeline_run_id,
            pipeline_name=row.pipeline_name,
            logical_table=row.dataset_name,
            source_file=row.source_file,
            attempt_id=row.attempt_id,
            staging_table=row.staging_table,
            status=row.execution_status,
            record_count=row.row_count,
            schema_fingerprint=row.schema_fingerprint,
            ingestion_timestamp=as_iso(row.completed_at or row.started_at),
            started_at=as_iso(row.started_at),
            completed_at=as_iso(row.completed_at),
            error_details=row.error_details,
        )

    def _find_key(self, record: FeedManifestRecord):
        from pyspark.sql.functions import col

        run_id, attempt_id, dataset = _key(record)
        matches = (
            self.spark.table(self.table_name)
            .filter(
                (col("pipeline_run_id") == run_id)
                & (col("attempt_id") == attempt_id)
                & (col("dataset_name") == dataset)
            )
            .collect()
        )
        if len(matches) > 1:
            raise ManifestConflict(f"Duplicate rows already exist for attempt key {_key(record)}.")
        return self._from_row(matches[0]) if matches else None

    def record(self, record: FeedManifestRecord) -> None:
        _validate_record(record)
        self._table_and_schema()
        key = _key(record)
        existing = self._find_key(record)
        if existing == record:
            return
        if existing is not None and not (
            existing.status == "STARTED"
            and record.status in _TERMINAL_STATUSES
            and _same_start_identity(existing, record)
        ):
            raise ManifestConflict(f"Conflicting event for attempt key {key}.")

        from delta.tables import DeltaTable
        from pyspark.sql.types import (
            LongType,
            StringType,
            StructField,
            StructType,
            TimestampType,
        )

        schema = StructType([
            StructField("pipeline_run_id", StringType(), False),
            StructField("pipeline_name", StringType(), False),
            StructField("attempt_id", StringType(), False),
            StructField("dataset_name", StringType(), False),
            StructField("source_file", StringType(), False),
            StructField("staging_table", StringType(), False),
            StructField("execution_status", StringType(), False),
            StructField("started_at", TimestampType(), False),
            StructField("completed_at", TimestampType(), True),
            StructField("row_count", LongType(), True),
            StructField("schema_fingerprint", StringType(), True),
            StructField("error_details", StringType(), True),
        ])
        values = [
            record.pipeline_run_id,
            record.pipeline_name,
            record.attempt_id,
            record.logical_table,
            record.source_file,
            record.staging_table,
            record.status,
            self._to_datetime(record.started_at),
            self._to_datetime(record.completed_at),
            record.record_count,
            record.schema_fingerprint,
            record.error_details,
        ]
        source = self.spark.createDataFrame([values], schema=schema)
        target = DeltaTable.forName(self.spark, self.table_name)
        condition = (
            "target.pipeline_run_id = source.pipeline_run_id AND "
            "target.attempt_id = source.attempt_id AND "
            "target.dataset_name = source.dataset_name"
        )
        builder = target.alias("target").merge(source.alias("source"), condition)
        builder.whenMatchedUpdateAll(
            condition=(
                "target.execution_status = 'STARTED' AND "
                "source.execution_status IN ('SUCCESS', 'FAILED')"
            )
        ).whenNotMatchedInsertAll().execute()

        persisted = self._find_key(record)
        if persisted != record:
            raise ManifestConflict(
                f"Manifest read-back did not match event for attempt key {key}."
            )

    def get_run_records(self, pipeline_run_id: str) -> tuple[FeedManifestRecord, ...]:
        run_id = _normalize_uuid(pipeline_run_id, "pipeline_run_id")
        self._table_and_schema()
        from pyspark.sql.functions import col

        rows = (
            self.spark.table(self.table_name)
            .filter(col("pipeline_run_id") == run_id)
            .collect()
        )
        return tuple(self._from_row(row) for row in rows)

    def get_all_records(self) -> tuple[FeedManifestRecord, ...]:
        """Read all manifest outcomes without changing the table or schema."""

        self._table_and_schema()
        return tuple(
            self._from_row(row)
            for row in self.spark.table(self.table_name).collect()
        )


def records_for_run(
    store: ManifestStore,
    pipeline_run_id: str,
) -> Sequence[FeedManifestRecord]:
    """Read persisted attempt states for one exact run ID."""

    return store.get_run_records(_normalize_uuid(pipeline_run_id, "pipeline_run_id"))
