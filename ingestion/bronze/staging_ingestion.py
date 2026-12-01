"""Isolated GTFS-to-Delta staging primitives.

Notebook integrations may import this module to write only to run/attempt-
specific tables in the configured staging schema. It never creates schemas
and never targets the active ``anvesh.default.bronze_*`` tables. Manifest
records can be persisted through the separate manifest-store interface.
"""

from __future__ import annotations

import hashlib
import csv
import json
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence


STAGING_CATALOG = "anvesh"
STAGING_SCHEMA = "bronze_staging"
STAGING_NAMESPACE = f"{STAGING_CATALOG}.{STAGING_SCHEMA}"
PIPELINE_NAME = "hyderabad_metro_gtfs_bronze"
SCHEMA_CONTRACT_VERSION = "gtfs-required-columns-v1"
MAX_ERROR_DETAILS = 4000
SOURCE_SYSTEM = "HMRL_GTFS"
INGESTION_METADATA_COLUMNS = frozenset(
    {"_source_file", "_source_system", "_ingestion_run_id", "_ingestion_timestamp"}
)


@dataclass(frozen=True)
class FeedSchemaContract:
    """Minimum schema requirements for one source feed.

    Required column names are checked before a write. ``expected_types`` can
    pin selected fields to Spark ``simpleString`` types when the project has an
    approved type contract. The full observed schema is fingerprinted in each
    manifest record, including column order, type, and nullability.
    """

    required_columns: tuple[str, ...]
    expected_types: Mapping[str, str] = field(default_factory=dict)
    contract_version: str = SCHEMA_CONTRACT_VERSION


@dataclass(frozen=True)
class FeedSpec:
    source_file: str
    logical_table: str
    schema_contract: FeedSchemaContract


FEED_SPECS: tuple[FeedSpec, ...] = (
    FeedSpec(
        "stops.txt",
        "bronze_stops",
        FeedSchemaContract(("stop_id", "stop_name", "stop_lat", "stop_lon")),
    ),
    FeedSpec(
        "routes.txt",
        "bronze_routes",
        FeedSchemaContract(
            ("route_id", "agency_id", "route_short_name", "route_long_name", "route_type")
        ),
    ),
    FeedSpec(
        "agency.txt",
        "bronze_agency",
        FeedSchemaContract(("agency_id", "agency_name", "agency_url", "agency_timezone")),
    ),
    FeedSpec(
        "calendar.txt",
        "bronze_calendar",
        # Match the existing repository validator's established contract.
        # Date and weekend columns are not assumed until the feed schema is
        # separately approved from live/source evidence.
        FeedSchemaContract(
            ("service_id", "monday", "tuesday", "wednesday", "thursday", "friday")
        ),
    ),
    FeedSpec(
        "trips.txt",
        "bronze_trips",
        FeedSchemaContract(("service_id", "route_id", "trip_id")),
    ),
    FeedSpec(
        "stop_times.txt",
        "bronze_stop_times",
        FeedSchemaContract(
            ("trip_id", "stop_sequence", "stop_id", "arrival_time", "departure_time")
        ),
    ),
    FeedSpec(
        "shapes.txt",
        "bronze_shapes",
        FeedSchemaContract(("shape_id", "shape_pt_lat", "shape_pt_lon", "shape_pt_sequence")),
    ),
    FeedSpec(
        "fare_attributes.txt",
        "bronze_fare_attributes",
        FeedSchemaContract(
            ("fare_id", "price", "currency_type", "payment_method", "transfers")
        ),
    ),
    FeedSpec(
        "fare_rules.txt",
        "bronze_fare_rules",
        FeedSchemaContract(("fare_id",)),
    ),
    FeedSpec(
        "feed_info.txt",
        "bronze_feed_info",
        FeedSchemaContract(
            ("feed_publisher_name", "feed_publisher_url", "feed_lang")
        ),
    ),
)

FEED_BY_FILE: Mapping[str, FeedSpec] = {spec.source_file: spec for spec in FEED_SPECS}
FEED_BY_TABLE: Mapping[str, FeedSpec] = {spec.logical_table: spec for spec in FEED_SPECS}
STAGING_LOGICAL_TABLES = frozenset(FEED_BY_TABLE)

ACTIVE_BRONZE_TABLES = frozenset(
    f"anvesh.default.{logical_table}" for logical_table in STAGING_LOGICAL_TABLES
)

_STAGING_NAME_RE = re.compile(
    r"^anvesh\.bronze_staging\."
    r"r_[0-9a-f]{32}_a_[0-9a-f]{32}_"
    r"(?P<logical_table>bronze_[a-z_]+)$"
)


class StagingError(RuntimeError):
    """Base exception for invalid or failed staging operations."""


class InvalidStagingDestination(StagingError):
    """Raised when a target is outside the generated staging allowlist."""


class SchemaValidationError(StagingError):
    """Raised when a feed DataFrame does not satisfy its schema contract."""


class ManifestConsistencyError(StagingError):
    """Raised when attempts cannot form an unambiguous ten-feed manifest."""


class StagingRunFailed(StagingError):
    """A complete ten-feed attempt set with one or more failed feed records."""

    status = "FAILED"

    def __init__(self, pipeline_run_id: str, records: Sequence["FeedManifestRecord"]):
        self.pipeline_run_id = pipeline_run_id
        self.records = tuple(records)
        failed = [record.logical_table for record in records if record.status == "FAILED"]
        self.failed_feeds = tuple(failed)
        super().__init__(
            f"Staging run {pipeline_run_id} failed for {len(failed)} feed(s): "
            + ", ".join(failed)
        )


@dataclass(frozen=True)
class FeedManifestRecord:
    pipeline_run_id: str
    pipeline_name: str
    logical_table: str
    source_file: str
    attempt_id: str
    staging_table: str
    status: str
    record_count: int | None
    schema_fingerprint: str | None
    ingestion_timestamp: str
    started_at: str
    completed_at: str | None
    validation_status: str = "NOT_RUN"
    error_details: str | None = None


@dataclass(frozen=True)
class StagingRunResult:
    pipeline_run_id: str
    pipeline_name: str
    status: str
    records: tuple[FeedManifestRecord, ...]


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _normalize_uuid(value: str, field_name: str) -> str:
    try:
        return str(uuid.UUID(str(value)))
    except (ValueError, TypeError, AttributeError) as error:
        raise ValueError(f"{field_name} must be a valid UUID.") from error


def create_pipeline_run_id() -> str:
    """Return a fresh UUID for a new ingestion run."""

    return str(uuid.uuid4())


def create_attempt_id() -> str:
    """Return a fresh UUID for a feed attempt or retry."""

    return str(uuid.uuid4())


def staging_table_name(
    pipeline_run_id: str,
    attempt_id: str,
    logical_table: str,
) -> str:
    """Generate the deterministic destination for one run/feed attempt."""

    normalized_run_id = _normalize_uuid(pipeline_run_id, "pipeline_run_id")
    normalized_attempt_id = _normalize_uuid(attempt_id, "attempt_id")
    if logical_table not in STAGING_LOGICAL_TABLES:
        raise InvalidStagingDestination(f"Unknown logical table: {logical_table!r}")

    return (
        f"{STAGING_NAMESPACE}.r_{uuid.UUID(normalized_run_id).hex}"
        f"_a_{uuid.UUID(normalized_attempt_id).hex}_{logical_table}"
    )


def validate_staging_destination(
    destination: str,
    pipeline_run_id: str,
    attempt_id: str,
    logical_table: str,
) -> str:
    """Fail closed unless a destination exactly matches its generated target.

    Active table protection is checked first and case-insensitively because
    Unity Catalog identifiers are not a safe boundary for case variation.
    """

    if not isinstance(destination, str):
        raise InvalidStagingDestination("Destination must be a string.")
    if destination.casefold() in {name.casefold() for name in ACTIVE_BRONZE_TABLES}:
        raise InvalidStagingDestination(
            f"Refusing active Bronze destination: {destination}"
        )

    match = _STAGING_NAME_RE.fullmatch(destination)
    if match is None:
        raise InvalidStagingDestination(
            f"Destination is not in the explicit staging allowlist: {destination!r}"
        )
    if match.group("logical_table") not in STAGING_LOGICAL_TABLES:
        raise InvalidStagingDestination(
            f"Logical table is not allowlisted: {match.group('logical_table')!r}"
        )

    expected = staging_table_name(pipeline_run_id, attempt_id, logical_table)
    if destination != expected:
        raise InvalidStagingDestination(
            f"Destination does not match the generated run/attempt target: {destination!r}"
        )
    return destination


def _field_type(field: Any) -> str:
    data_type = getattr(field, "dataType", None)
    simple_string = getattr(data_type, "simpleString", None)
    if callable(simple_string):
        return str(simple_string()).lower()
    return str(data_type).lower()


def _schema_fields(dataframe: Any) -> tuple[Any, ...]:
    schema = getattr(dataframe, "schema", None)
    fields = getattr(schema, "fields", None)
    if fields is None:
        raise SchemaValidationError("DataFrame has no inspectable Spark schema fields.")
    return tuple(fields)


def schema_fingerprint(dataframe: Any) -> str:
    """Hash the observed ordered schema (names, Spark types, nullability)."""

    fields = _schema_fields(dataframe)
    serialized = [
        {
            "name": str(field.name),
            "type": _field_type(field),
            "nullable": bool(getattr(field, "nullable", True)),
            "position": index,
        }
        for index, field in enumerate(fields)
    ]
    payload = json.dumps(serialized, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def validate_dataframe_schema(dataframe: Any, contract: FeedSchemaContract) -> str:
    """Validate required columns/type pins and return the observed fingerprint."""

    fields = _schema_fields(dataframe)
    names = [str(field.name) for field in fields]
    if len(names) != len(set(names)):
        raise SchemaValidationError("DataFrame schema contains duplicate column names.")

    missing = sorted(set(contract.required_columns) - set(names))
    if missing:
        raise SchemaValidationError(f"Missing required columns: {missing}")
    collisions = sorted(INGESTION_METADATA_COLUMNS.intersection(names))
    if collisions:
        raise SchemaValidationError(
            f"Source feed uses reserved ingestion metadata columns: {collisions}"
        )

    by_name = {str(field.name): field for field in fields}
    mismatches = {
        name: {
            "expected": str(expected).lower(),
            "actual": _field_type(by_name[name]),
        }
        for name, expected in contract.expected_types.items()
        if name not in by_name or _field_type(by_name[name]) != str(expected).lower()
    }
    if mismatches:
        raise SchemaValidationError(f"Column type mismatch: {mismatches}")

    return schema_fingerprint(dataframe)


def validate_source_csv(source_path: str | Path, contract: FeedSchemaContract) -> None:
    """Validate CSV readability and required headers before Spark inference."""

    path = Path(source_path)
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as source:
            reader = csv.reader(source, strict=True)
            header = next(reader, None)
            if not header:
                raise SchemaValidationError(f"CSV has no header row: {path}")
            if len(header) != len(set(header)):
                raise SchemaValidationError(f"CSV header has duplicate columns: {path}")
            missing = sorted(set(contract.required_columns) - set(header))
            if missing:
                raise SchemaValidationError(
                    f"CSV is missing required columns {missing}: {path}"
                )
            for line_number, row in enumerate(reader, start=2):
                if len(row) != len(header):
                    raise SchemaValidationError(
                        f"CSV row {line_number} has {len(row)} values; "
                        f"expected {len(header)}: {path}"
                    )
    except (csv.Error, UnicodeDecodeError) as error:
        raise SchemaValidationError(f"CSV cannot be parsed: {path}: {error}") from error


def _add_ingestion_metadata(dataframe: Any, source_file: str, pipeline_run_id: str) -> Any:
    """Preserve the existing Bronze row metadata contract in staging tables."""

    # Imported only when Spark execution is explicitly requested. This keeps
    # module import and unit tests independent of PySpark installation.
    from pyspark.sql.functions import current_timestamp, lit

    return (
        dataframe
        .withColumn("_source_file", lit(source_file))
        .withColumn("_source_system", lit(SOURCE_SYSTEM))
        .withColumn("_ingestion_run_id", lit(pipeline_run_id))
        .withColumn("_ingestion_timestamp", current_timestamp())
    )


def validate_manifest_consistency(
    records: Iterable[FeedManifestRecord],
    pipeline_run_id: str,
    selected_attempt_ids: Mapping[str, str],
    expected_logical_tables: Iterable[str] = STAGING_LOGICAL_TABLES,
) -> None:
    """Validate one explicit successful selection for every feed in a run.

    Failed and superseded attempts may remain in ``records`` for audit. Exactly
    one successful attempt must be selected for each allowlisted feed.
    """

    normalized_run_id = _normalize_uuid(pipeline_run_id, "pipeline_run_id")
    expected = set(expected_logical_tables)
    if expected != set(STAGING_LOGICAL_TABLES):
        raise ManifestConsistencyError("Expected feed set must match the ten-feed allowlist.")
    if set(selected_attempt_ids) != expected:
        raise ManifestConsistencyError(
            "Selected attempts must contain exactly one entry for each of the ten feeds."
        )

    record_list = tuple(records)
    if not record_list:
        raise ManifestConsistencyError("Manifest contains no attempt records.")

    seen_attempts: set[str] = set()
    by_key: dict[tuple[str, str], FeedManifestRecord] = {}
    pipeline_names: set[str] = set()
    for record in record_list:
        if _normalize_uuid(record.pipeline_run_id, "manifest pipeline_run_id") != normalized_run_id:
            raise ManifestConsistencyError("Manifest contains a mismatched pipeline_run_id.")
        if record.logical_table not in expected:
            raise ManifestConsistencyError(f"Manifest contains unknown feed {record.logical_table!r}.")
        expected_spec = FEED_BY_TABLE[record.logical_table]
        if record.source_file != expected_spec.source_file:
            raise ManifestConsistencyError(
                f"Manifest source file does not match {record.logical_table}: "
                f"{record.source_file!r}"
            )
        if not record.pipeline_name or not record.pipeline_name.strip():
            raise ManifestConsistencyError("Manifest contains an empty pipeline_name.")
        pipeline_names.add(record.pipeline_name.strip())
        if record.status not in {"SUCCESS", "FAILED"}:
            raise ManifestConsistencyError(
                f"Manifest contains invalid attempt status {record.status!r}."
            )
        normalized_attempt = _normalize_uuid(record.attempt_id, "manifest attempt_id")
        if normalized_attempt in seen_attempts:
            raise ManifestConsistencyError("Manifest contains a duplicate attempt_id.")
        seen_attempts.add(normalized_attempt)
        key = (record.logical_table, normalized_attempt)
        if key in by_key:
            raise ManifestConsistencyError("Manifest contains a duplicate feed attempt record.")
        by_key[key] = record
        validate_staging_destination(
            record.staging_table,
            record.pipeline_run_id,
            record.attempt_id,
            record.logical_table,
        )
    if len(pipeline_names) != 1:
        raise ManifestConsistencyError("Manifest contains multiple pipeline_name values.")

    for logical_table in expected:
        selected_id = _normalize_uuid(
            selected_attempt_ids[logical_table], f"selected attempt for {logical_table}"
        )
        selected = by_key.get((logical_table, selected_id))
        if selected is None:
            raise ManifestConsistencyError(
                f"Selected attempt is missing for {logical_table}: {selected_id}"
            )
        if selected.status != "SUCCESS":
            raise ManifestConsistencyError(
                f"Selected attempt is not successful for {logical_table}: {selected.status}"
            )
        if selected.record_count is None or not selected.schema_fingerprint:
            raise ManifestConsistencyError(
                f"Selected attempt lacks count/schema evidence for {logical_table}."
            )
        if selected.record_count < 0 or not re.fullmatch(
            r"[0-9a-f]{64}", selected.schema_fingerprint
        ):
            raise ManifestConsistencyError(
                f"Selected attempt has invalid count/schema evidence for {logical_table}."
            )


class StagingIngestor:
    """Read ten local/volume CSV feeds and write isolated Delta staging tables.

    ``spark`` and its writer are used only when a caller explicitly invokes
    ``stage_feed`` or ``run_all``. Construction and the local tests do not
    contact Databricks. This class never creates a schema; a missing or
    unauthorized staging schema makes its Delta write fail as a FAILED feed.
    """

    def __init__(
        self,
        spark: Any,
        source_dir: str | Path,
        pipeline_run_id: str | None = None,
        pipeline_name: str = PIPELINE_NAME,
        feed_specs: Sequence[FeedSpec] = FEED_SPECS,
        attempt_id_factory: Callable[[], str] = create_attempt_id,
        metadata_enricher: Callable[[Any, str, str], Any] = _add_ingestion_metadata,
        manifest_recorder: Callable[[FeedManifestRecord], None] | None = None,
    ) -> None:
        self.spark = spark
        self.source_dir = Path(source_dir)
        self.pipeline_run_id = _normalize_uuid(
            create_pipeline_run_id() if pipeline_run_id is None else pipeline_run_id,
            "pipeline_run_id",
        )
        if not pipeline_name or not pipeline_name.strip():
            raise ValueError("pipeline_name must be a non-empty string.")
        self.pipeline_name = pipeline_name.strip()
        self.feed_specs = tuple(feed_specs)
        if (
            len(self.feed_specs) != len(STAGING_LOGICAL_TABLES)
            or {spec.logical_table for spec in self.feed_specs} != set(STAGING_LOGICAL_TABLES)
        ):
            raise ValueError("feed_specs must map exactly the ten allowlisted logical tables.")
        if (
            len(self.feed_specs) != len(FEED_BY_FILE)
            or {spec.source_file for spec in self.feed_specs} != set(FEED_BY_FILE)
        ):
            raise ValueError("feed_specs must map exactly the ten allowlisted GTFS files.")
        self.attempt_id_factory = attempt_id_factory
        self.metadata_enricher = metadata_enricher
        self.manifest_recorder = manifest_recorder
        self.feed_by_file = {spec.source_file: spec for spec in self.feed_specs}
        self._issued_attempt_ids: set[str] = set()

    def _new_attempt_id(self) -> str:
        attempt_id = _normalize_uuid(self.attempt_id_factory(), "attempt_id")
        if attempt_id in self._issued_attempt_ids:
            raise ValueError(f"Duplicate attempt_id generated: {attempt_id}")
        self._issued_attempt_ids.add(attempt_id)
        return attempt_id

    def stage_feed(self, source_file: str) -> FeedManifestRecord:
        """Stage one allowlisted feed attempt and return an explicit outcome."""

        spec = self.feed_by_file.get(source_file)
        if spec is None:
            raise ValueError(f"Unsupported GTFS source file: {source_file!r}")

        attempt_id = self._new_attempt_id()
        destination = staging_table_name(
            self.pipeline_run_id, attempt_id, spec.logical_table
        )
        validate_staging_destination(
            destination, self.pipeline_run_id, attempt_id, spec.logical_table
        )

        started_at = _utc_now()
        if self.manifest_recorder is not None:
            self.manifest_recorder(
                FeedManifestRecord(
                    pipeline_run_id=self.pipeline_run_id,
                    pipeline_name=self.pipeline_name,
                    logical_table=spec.logical_table,
                    source_file=spec.source_file,
                    attempt_id=attempt_id,
                    staging_table=destination,
                    status="STARTED",
                    record_count=None,
                    schema_fingerprint=None,
                    ingestion_timestamp=started_at,
                    started_at=started_at,
                    completed_at=None,
                    validation_status="NOT_RUN",
                    error_details=None,
                )
            )
        record_count: int | None = None
        fingerprint: str | None = None
        status = "FAILED"
        error_details: str | None = None

        try:
            source_path = self.source_dir / spec.source_file
            if not source_path.is_file():
                raise FileNotFoundError(f"GTFS source file not found: {source_path}")
            validate_source_csv(source_path, spec.schema_contract)

            dataframe = (
                self.spark.read
                .option("header", True)
                .option("inferSchema", True)
                .option("encoding", "UTF-8")
                .option("multiLine", True)
                .option("mode", "FAILFAST")
                .csv(str(source_path))
            )
            validate_dataframe_schema(dataframe, spec.schema_contract)
            staged_dataframe = self.metadata_enricher(
                dataframe, spec.source_file, self.pipeline_run_id
            )
            fingerprint = schema_fingerprint(staged_dataframe)

            # Validate immediately before the writer call. errorifexists ensures
            # even a UUID collision cannot overwrite an existing staging table.
            validate_staging_destination(
                destination, self.pipeline_run_id, attempt_id, spec.logical_table
            )
            (
                staged_dataframe.write
                .format("delta")
                .mode("errorifexists")
                .saveAsTable(destination)
            )

            record_count = int(self.spark.table(destination).count())
            if record_count < 0:
                raise StagingError("Stored row count cannot be negative.")
            status = "SUCCESS"
        except Exception as error:
            error_details = str(error)[:MAX_ERROR_DETAILS] or error.__class__.__name__

        completed_at = _utc_now()
        record = FeedManifestRecord(
            pipeline_run_id=self.pipeline_run_id,
            pipeline_name=self.pipeline_name,
            logical_table=spec.logical_table,
            source_file=spec.source_file,
            attempt_id=attempt_id,
            staging_table=destination,
            status=status,
            record_count=record_count,
            schema_fingerprint=fingerprint,
            ingestion_timestamp=completed_at,
            started_at=started_at,
            completed_at=completed_at,
            validation_status="NOT_RUN",
            error_details=error_details,
        )
        if self.manifest_recorder is not None:
            self.manifest_recorder(record)
        return record

    def run_all(self) -> StagingRunResult:
        """Attempt all ten feeds, then fail the run if any feed failed."""

        records = tuple(self.stage_feed(spec.source_file) for spec in self.feed_specs)
        if len(records) != len(STAGING_LOGICAL_TABLES):
            raise StagingError("Internal feed map did not produce exactly ten records.")

        failed = [record for record in records if record.status != "SUCCESS"]
        if failed:
            raise StagingRunFailed(self.pipeline_run_id, records)

        selected = {record.logical_table: record.attempt_id for record in records}
        validate_manifest_consistency(records, self.pipeline_run_id, selected)
        return StagingRunResult(
            pipeline_run_id=self.pipeline_run_id,
            pipeline_name=self.pipeline_name,
            status="SUCCESS",
            records=records,
        )
