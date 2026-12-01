"""Restartable Bronze-staging to Silver Delta pipeline."""

from __future__ import annotations

import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Mapping, Sequence

from ingestion.bronze.manifest import (
    DEFAULT_MANIFEST_TABLE,
    DeltaManifestStore,
    ManifestStore,
)
from ingestion.bronze.staging_ingestion import (
    FEED_SPECS,
    PIPELINE_NAME as BRONZE_PIPELINE_NAME,
    FeedManifestRecord,
    ManifestConsistencyError,
    schema_fingerprint,
    validate_manifest_consistency,
    validate_staging_destination,
)
from ingestion.silver.transforms import (
    DATASET_NAMES,
    METRICS_TABLE,
    QUARANTINE_TABLES,
    SILVER_TABLES,
    transform_spark_dataframe,
    validate_silver_destination,
)
from ingestion.quality import (DEFAULT_QUALITY_POLICY, QualityGateError,
                                QualityPolicy, QualityReport, Severity,
                                reconcile_bronze_silver)


class SilverProcessingError(RuntimeError):
    """A Silver run failed before all output datasets were committed."""


@dataclass(frozen=True)
class BronzeRunSelection:
    pipeline_run_id: str
    pipeline_name: str
    records: tuple[FeedManifestRecord, ...]
    selected_attempt_ids: Mapping[str, str]
    completed_at: datetime


@dataclass(frozen=True)
class SilverRunResult:
    bronze_pipeline_run_id: str
    silver_execution_id: str
    status: str
    dataset_metrics: tuple[Mapping[str, object], ...]
    quality_checks: tuple = ()
    reconciliations: tuple = ()


def _parse_timestamp(value: str | None) -> datetime:
    if not value:
        raise ManifestConsistencyError("Successful manifest record has no completed_at.")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def select_latest_complete_run(records: Sequence[FeedManifestRecord]) -> BronzeRunSelection:
    """Select the newest unambiguous successful run from attempt-level records.

    Since the existing manifest has no run-level commit marker, a complete run
    is defined conservatively as exactly one SUCCESS attempt for each of the
    ten allowlisted datasets. Runs with retries, failures, or STARTED records
    are not eligible for automatic selection.
    """

    by_run: dict[str, list[FeedManifestRecord]] = defaultdict(list)
    for record in records:
        if record.pipeline_name == BRONZE_PIPELINE_NAME:
            by_run[record.pipeline_run_id].append(record)

    required = {spec.logical_table for spec in FEED_SPECS}
    eligible: list[BronzeRunSelection] = []
    for run_id, run_records in by_run.items():
        if len(run_records) != len(required):
            continue
        names = [record.logical_table for record in run_records]
        if set(names) != required or len(set(names)) != len(required):
            continue
        if any(record.status != "SUCCESS" for record in run_records):
            continue
        if any(record.record_count is None or not record.schema_fingerprint for record in run_records):
            continue
        if len({record.pipeline_name for record in run_records}) != 1:
            continue
        try:
            selected = {record.logical_table: record.attempt_id for record in run_records}
            validate_manifest_consistency(run_records, run_id, selected)
            times = [_parse_timestamp(record.completed_at) for record in run_records]
            latest = max(times)
        except (ValueError, ManifestConsistencyError):
            continue
        eligible.append(
            BronzeRunSelection(
                run_id,
                run_records[0].pipeline_name,
                tuple(run_records),
                selected,
                latest,
            )
        )

    if not eligible:
        raise SilverProcessingError(
            "No complete successful Bronze run is available: expected exactly one "
            "successful manifest attempt for each of the ten feeds."
        )
    eligible.sort(key=lambda item: item.completed_at, reverse=True)
    if len(eligible) > 1 and eligible[0].completed_at == eligible[1].completed_at:
        raise SilverProcessingError(
            "Latest complete Bronze run is ambiguous because multiple runs share "
            "the same completion timestamp."
        )
    return eligible[0]


def _utc_now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class SilverPipeline:
    """Transform one complete Bronze staging run into idempotent Silver tables."""

    def __init__(self, spark, manifest_store: ManifestStore | None = None,
                 quality_policy: QualityPolicy | None = None) -> None:
        self.spark = spark
        self.manifest_store = manifest_store or DeltaManifestStore(spark)
        self.quality_policy = quality_policy or DEFAULT_QUALITY_POLICY

    def _table_exists(self, table_name: str) -> bool:
        return bool(self.spark.catalog.tableExists(table_name))

    def _merge_or_create(self, dataframe, table_name: str, merge_keys: tuple[str, ...]) -> None:
        try:
            validate_silver_destination(table_name)
        except ValueError as error:
            raise SilverProcessingError(str(error)) from error
        if table_name.startswith("anvesh.default.") or table_name.startswith("anvesh.bronze_staging."):
            raise SilverProcessingError(f"Refusing protected Bronze write destination {table_name!r}.")

        if not self._table_exists(table_name):
            (
                dataframe.write
                .format("delta")
                .mode("errorifexists")
                .saveAsTable(table_name)
            )
            return

        target_dataframe = self.spark.table(table_name)
        target_schema = tuple(
            (field.name, field.dataType.simpleString())
            for field in target_dataframe.schema.fields
        )
        source_schema = tuple(
            (field.name, field.dataType.simpleString())
            for field in dataframe.schema.fields
        )
        if target_schema != source_schema:
            raise SilverProcessingError(
                f"Existing Silver table schema/order/types differ from incoming data for {table_name}; "
                "refusing schema evolution or replacement."
            )
        if any(key not in dataframe.columns for key in merge_keys):
            raise SilverProcessingError(f"Missing merge key for {table_name}: {merge_keys}.")

        from delta.tables import DeltaTable

        condition = " AND ".join(
            f"target.`{key}` = source.`{key}`" for key in merge_keys
        )
        (
            DeltaTable.forName(self.spark, table_name)
            .alias("target")
            .merge(dataframe.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def _metrics_schema(self):
        from pyspark.sql.types import (
            LongType, StringType, StructField, StructType, TimestampType,
        )

        return StructType([
            StructField("bronze_pipeline_run_id", StringType(), True),
            StructField("silver_execution_id", StringType(), False),
            StructField("dataset_name", StringType(), False),
            StructField("source_table", StringType(), True),
            StructField("target_table", StringType(), True),
            StructField("input_count", LongType(), True),
            StructField("output_count", LongType(), True),
            StructField("rejected_count", LongType(), True),
            StructField("warning_count", LongType(), True),
            StructField("execution_status", StringType(), False),
            StructField("started_at", TimestampType(), False),
            StructField("completed_at", TimestampType(), True),
            StructField("error_details", StringType(), True),
        ])

    def _record_metrics(self, records: Sequence[Mapping[str, object]]) -> None:
        dataframe = self.spark.createDataFrame(list(records), schema=self._metrics_schema())
        self._merge_or_create(
            dataframe,
            METRICS_TABLE,
            ("silver_execution_id", "dataset_name"),
        )

    @staticmethod
    def _metric(
        bronze_run_id: str | None,
        execution_id: str,
        dataset: str,
        source_table: str | None,
        target_table: str | None,
        status: str,
        started_at: datetime,
        *,
        completed_at: datetime | None = None,
        input_count: int | None = None,
        output_count: int | None = None,
        rejected_count: int | None = None,
        warning_count: int | None = None,
        error: str | None = None,
    ) -> dict[str, object]:
        return {
            "bronze_pipeline_run_id": bronze_run_id,
            "silver_execution_id": execution_id,
            "dataset_name": dataset,
            "source_table": source_table,
            "target_table": target_table,
            "input_count": input_count,
            "output_count": output_count,
            "rejected_count": rejected_count,
            "warning_count": warning_count,
            "execution_status": status,
            "started_at": started_at,
            "completed_at": completed_at,
            "error_details": error[:4000] if error else None,
        }

    def _read_selected_sources(self, selection: BronzeRunSelection):
        by_dataset = {record.logical_table.removeprefix("bronze_"): record for record in selection.records}
        frames = {}
        for dataset in DATASET_NAMES:
            record = by_dataset[dataset]
            validate_staging_destination(
                record.staging_table,
                selection.pipeline_run_id,
                record.attempt_id,
                record.logical_table,
            )
            if not self._table_exists(record.staging_table):
                raise SilverProcessingError(
                    f"Manifest-selected staging table is missing: {record.staging_table}."
                )
            frame = self.spark.table(record.staging_table)
            actual_count = int(frame.count())
            if actual_count != record.record_count:
                raise SilverProcessingError(
                    f"Staging count mismatch for {dataset}: manifest={record.record_count}, "
                    f"table={actual_count}."
                )
            if schema_fingerprint(frame) != record.schema_fingerprint:
                raise SilverProcessingError(
                    f"Staging schema fingerprint mismatch for {dataset}."
                )
            frames[dataset] = (record, frame)
        return frames

    @staticmethod
    def _reference_values(frame, column_name: str) -> set[object]:
        from pyspark.sql import functions as F

        if column_name not in frame.columns:
            return set()
        rows = (
            frame.select(F.trim(F.col(column_name).cast("string")).alias("_ref"))
            .where(F.col("_ref").isNotNull() & (F.col("_ref") != ""))
            .distinct()
            .collect()
        )
        return {row["_ref"] for row in rows}

    def _collect_references(self, frames) -> dict[str, set[object]]:
        return {
            "stop_ids": self._reference_values(frames["stops"][1], "stop_id"),
            "route_ids": self._reference_values(frames["routes"][1], "route_id"),
            "agency_ids": self._reference_values(frames["agency"][1], "agency_id"),
            "trip_ids": self._reference_values(frames["trips"][1], "trip_id"),
            "shape_ids": self._reference_values(frames["shapes"][1], "shape_id"),
            "fare_ids": self._reference_values(frames["fare_attributes"][1], "fare_id"),
            "service_ids": self._reference_values(frames["calendar"][1], "service_id"),
        }

    def _write_quarantine(self, dataset: str, dataframe, bronze_run_id: str):
        from pyspark.sql import functions as F

        if dataframe.limit(1).count() == 0:
            return 0
        output = (
            dataframe
            .withColumnRenamed("_dq_rejection_reason", "rejection_reason")
            .withColumn("_silver_source_pipeline_run_id", F.lit(bronze_run_id))
            .withColumn("_silver_processed_at", F.current_timestamp())
        )
        identity_columns = [
            name for name in output.columns
            if name not in {"_silver_processed_at", "_quarantine_id"}
        ]
        output = output.withColumn(
            "_quarantine_id",
            F.sha2(F.to_json(F.struct(*[F.col(name) for name in identity_columns]), options={"ignoreNullFields": "false"}), 256),
        )
        table = QUARANTINE_TABLES[dataset]
        self._merge_or_create(output, table, ("_quarantine_id",))
        return int(dataframe.count())

    def run(self, bronze_pipeline_run_id: str | None = None,
            stage_execution_id: str | None = None) -> SilverRunResult:
        execution_id = str(uuid.uuid4())
        started_at = _utc_now_naive()
        selection = None
        dataset_metrics: list[Mapping[str, object]] = []
        quality_checks = []
        reconciliations = []
        try:
            selection = select_latest_complete_run(self.manifest_store.get_all_records())
            if bronze_pipeline_run_id is not None and selection.pipeline_run_id != bronze_pipeline_run_id:
                raise SilverProcessingError(
                    f"Requested Bronze run {bronze_pipeline_run_id} is not the latest complete run; "
                    f"selected {selection.pipeline_run_id}. Refusing cross-run transformation."
                )
            self._record_metrics([
                self._metric(
                    selection.pipeline_run_id, execution_id, "__pipeline__", None, None,
                    "STARTED", started_at,
                )
            ])

            frames = self._read_selected_sources(selection)
            references = self._collect_references(frames)
            transformed = {}
            for dataset in DATASET_NAMES:
                _record, source = frames[dataset]
                transformed[dataset] = transform_spark_dataframe(
                    self.spark, dataset, source, references
                )

            # Validate complete Bronze -> Silver accounting before the first Silver write.
            for dataset in DATASET_NAMES:
                record, _source = frames[dataset]
                _accepted, _quarantined, counts = transformed[dataset]
                reconciliation = reconcile_bronze_silver(
                    pipeline_run_id=selection.pipeline_run_id,
                    stage_execution_id=stage_execution_id,
                    dataset_name=dataset,
                    bronze_count=int(record.record_count or 0),
                    silver_input_count=counts["input_count"],
                    valid_count=counts["output_count"],
                    rejected_count=counts["rejected_count"],
                    duplicate_count=counts.get("duplicate_count", 0),
                    policy=self.quality_policy,
                )
                quality_checks.extend(reconciliation.quality_checks)
                reconciliations.append(reconciliation)
                empty_report = QualityReport(selection.pipeline_run_id, stage_execution_id,
                                             self.quality_policy)
                empty_report.add(dataset, "empty_dataset", expected="> 0",
                    actual=counts["output_count"], passed=counts["output_count"] > 0,
                    severity=Severity.WARNING,
                    error_details="Silver accepted output is empty; rejected rows remain separately quarantined."
                    if not counts["output_count"] else None)
                quality_checks.extend(empty_report.results)
                rejection_report = QualityReport(selection.pipeline_run_id, stage_execution_id,
                                                 self.quality_policy)
                rejection_report.add(dataset, "rejected_records", expected=0,
                    actual=counts["rejected_count"], passed=counts["rejected_count"] == 0,
                    rejected_row_count=counts["rejected_count"], severity=Severity.WARNING,
                    error_details="Rows were quarantined with explicit reasons."
                    if counts["rejected_count"] else None)
                quality_checks.extend(rejection_report.results)
            blocking = [item for item in quality_checks
                        if not item.passed and self.quality_policy.blocks(item)]
            if blocking:
                raise QualityGateError("Bronze-to-Silver reconciliation failed: " + "; ".join(
                    f"{item.dataset_name}/{item.check_name}: {item.error_details}" for item in blocking),
                    results=quality_checks)

            from pyspark.sql import functions as F

            # Calendar-dates.txt is outside the configured ten-feed input set.
            # Unmatched service IDs are retained and counted as warnings.
            for dataset in DATASET_NAMES:
                record, _source = frames[dataset]
                accepted, quarantined, counts = transformed[dataset]
                accepted_out = (
                    accepted
                    .withColumn("_silver_source_pipeline_run_id", F.lit(selection.pipeline_run_id))
                    .withColumn("_silver_processed_at", F.current_timestamp())
                )
                self._merge_or_create(
                    accepted_out,
                    SILVER_TABLES[dataset],
                    ("_silver_merge_key",),
                )
                rejected_count = self._write_quarantine(
                    dataset, quarantined, selection.pipeline_run_id
                )
                dataset_status = "SUCCESS_WITH_REJECTIONS" if rejected_count else "SUCCESS"
                metric = self._metric(
                    selection.pipeline_run_id,
                    execution_id,
                    dataset,
                    record.staging_table,
                    SILVER_TABLES[dataset],
                    dataset_status,
                    started_at,
                    completed_at=_utc_now_naive(),
                    input_count=counts["input_count"],
                    output_count=counts["output_count"],
                    rejected_count=rejected_count,
                    warning_count=counts["unresolved_calendar_service_count"],
                )
                dataset_metrics.append(metric)
                self._record_metrics([metric])

            overall_status = (
                "SUCCESS_WITH_REJECTIONS"
                if any(metric["rejected_count"] for metric in dataset_metrics)
                else "SUCCESS"
            )
            pipeline_metric = self._metric(
                selection.pipeline_run_id, execution_id, "__pipeline__", None, None,
                overall_status, started_at, completed_at=_utc_now_naive(),
                input_count=sum(int(item["input_count"] or 0) for item in dataset_metrics),
                output_count=sum(int(item["output_count"] or 0) for item in dataset_metrics),
                rejected_count=sum(int(item["rejected_count"] or 0) for item in dataset_metrics),
                warning_count=sum(int(item["warning_count"] or 0) for item in dataset_metrics),
            )
            self._record_metrics([pipeline_metric])
            return SilverRunResult(
                selection.pipeline_run_id,
                execution_id,
                overall_status,
                tuple(dataset_metrics),
                tuple(quality_checks),
                tuple(reconciliations),
            )
        except Exception as error:
            failure = self._metric(
                selection.pipeline_run_id if selection else None,
                execution_id,
                "__pipeline__",
                None,
                None,
                "FAILED",
                started_at,
                completed_at=_utc_now_naive(),
                error=str(error),
            )
            try:
                self._record_metrics([failure])
            except Exception as metrics_error:
                raise SilverProcessingError(
                    f"Silver processing failed ({error}); failure metrics also failed ({metrics_error})."
                ) from error
            failure_error = SilverProcessingError(f"Silver processing failed: {error}")
            failure_error.quality_results = tuple(getattr(error, "quality_results", ()))
            raise failure_error from error
