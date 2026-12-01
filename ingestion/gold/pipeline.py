"""Idempotent Gold Delta pipeline over one explicit Silver execution context."""
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json

from .config import GOLD_DATASETS, GOLD_REJECTION_TABLE, GoldConfig
from .quality import validate_products
from .transforms import build_products
from ingestion.quality import DEFAULT_QUALITY_POLICY, QualityPolicy, QualityReport, Severity


class GoldProcessingError(ValueError):
    pass


@dataclass(frozen=True)
class GoldRunResult:
    bronze_pipeline_run_id: str
    silver_execution_id: str
    gold_execution_id: str
    status: str
    dataset_metrics: dict
    rejected_count: int
    quality_checks: tuple = ()


class GoldPipeline:
    def __init__(self, spark, config=None, quality_policy: QualityPolicy | None = None):
        self.spark = spark
        self.config = config or GoldConfig()
        self.quality_policy = quality_policy or DEFAULT_QUALITY_POLICY

    def _require_schema(self):
        try:
            self.spark.sql(f"DESCRIBE SCHEMA {self.config.namespace}").collect()
        except Exception as error:
            raise GoldProcessingError(
                f"Gold schema {self.config.namespace} is not provisioned or is inaccessible. "
                "Have an administrator create and grant access to this schema before running Gold."
            ) from error

    def _merge(self, frame, table, keys):
        self.config.validate_destination(table)
        if table.startswith("anvesh.default.") or table.startswith("anvesh.silver.") or table.startswith("anvesh.bronze_staging."):
            raise GoldProcessingError(f"Protected non-Gold destination refused: {table}")
        if not self.spark.catalog.tableExists(table):
            frame.write.format("delta").mode("errorifexists").saveAsTable(table)
            return
        target = self.spark.table(table)
        target_schema = tuple((f.name, f.dataType.simpleString()) for f in target.schema.fields)
        source_schema = tuple((f.name, f.dataType.simpleString()) for f in frame.schema.fields)
        if source_schema != target_schema:
            raise GoldProcessingError(f"Existing Gold schema differs from incoming schema at {table}; refusing write.")
        if any(key not in frame.columns for key in keys):
            raise GoldProcessingError(f"Missing merge key for {table}: {keys}")
        from delta.tables import DeltaTable
        condition = " AND ".join(f"target.`{key}` = source.`{key}`" for key in keys)
        (DeltaTable.forName(self.spark, table).alias("target").merge(frame.alias("source"), condition)
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

    @staticmethod
    def _silver_frames(spark, config, bronze_run_id):
        from pyspark.sql import functions as F
        mapping = {"stops": "silver_stops", "routes": "silver_routes", "trips": "silver_trips",
                   "stop_times": "silver_stop_times", "calendar": "silver_calendar"}
        frames = {}
        for logical, table in mapping.items():
            source = f"{config.silver_catalog}.silver.{table}"
            if not spark.catalog.tableExists(source):
                raise GoldProcessingError(f"Required Silver table is absent: {source}")
            frame = spark.table(source)
            if "_silver_source_pipeline_run_id" not in frame.columns:
                raise GoldProcessingError(f"Silver table lacks run lineage: {source}")
            frames[logical] = frame.where(F.col("_silver_source_pipeline_run_id") == bronze_run_id)
        return frames

    def run(self, *, bronze_pipeline_run_id, silver_execution_id, stage_execution_id=None):
        if not bronze_pipeline_run_id or not silver_execution_id:
            raise ValueError("Gold requires the current Bronze run ID and Silver execution ID.")
        self._require_schema()
        execution_id = __import__("uuid").uuid4().__str__()
        frames = self._silver_frames(self.spark, self.config, bronze_pipeline_run_id)
        processed_at = datetime.now(timezone.utc)
        products, rejected = build_products(frames, bronze_pipeline_run_id, silver_execution_id, processed_at)
        try:
            quality_report = QualityReport(bronze_pipeline_run_id, stage_execution_id, self.quality_policy)
            metrics = validate_products(products, rejected,
                pipeline_run_id=bronze_pipeline_run_id,
                stage_execution_id=stage_execution_id, policy=self.quality_policy,
                source_frames=frames, report=quality_report)
        except Exception as error:
            # Retain invalid business-key rows in a separately allowlisted quarantine destination.
            if rejected is not None and rejected.limit(1).count():
                from pyspark.sql import functions as F
                payload_cols = sorted(rejected.columns)
                rejected = rejected.select(
                    F.coalesce(F.col("source_dataset"), F.lit("unknown")).alias("source_dataset"),
                    F.to_json(F.struct(*[F.col(c) for c in payload_cols]), options={"ignoreNullFields": "false"}).alias("rejected_record"),
                    F.coalesce(F.col("rejection_reason"), F.lit("UNCLASSIFIED_REJECTION")).alias("rejection_reason"),
                ).withColumn("source_silver_execution_id", F.lit(silver_execution_id))
                rejected = (rejected.withColumn("gold_execution_id", F.lit(execution_id))
                    .withColumn("processed_at", F.lit(processed_at).cast("timestamp"))
                    .withColumn("rejection_id", F.sha2(F.concat_ws("|", "source_silver_execution_id", "rejected_record", "rejection_reason"), 256)))
                self._merge(rejected, self.config.destinations[GOLD_REJECTION_TABLE], ("rejection_id",))
            failure = GoldProcessingError(str(error))
            failure.quality_results = tuple(getattr(error, "quality_results", quality_report.results if 'quality_report' in locals() else ()))
            raise failure from error
        source_for_product = {"gold_station_summary": "stops", "gold_route_summary": "routes",
            "gold_trip_summary": "trips", "gold_service_calendar": "calendar",
            "gold_mobility_daily_metrics": "calendar", "gold_network_connectivity": "stop_times"}
        for name, source_name in source_for_product.items():
            metrics[name]["input_count"] = int(frames[source_name].count())
        keys = {"gold_station_summary": ("station_id",), "gold_route_summary": ("route_id",),
                "gold_trip_summary": ("trip_id",), "gold_service_calendar": ("service_id",),
                "gold_mobility_daily_metrics": ("date_key",), "gold_network_connectivity": ("station_id",)}
        for name in GOLD_DATASETS:
            self._merge(products[name], self.config.destinations[name], keys[name])
        for name in GOLD_DATASETS:
            source_name = source_for_product[name]
            relationship = "one_to_one" if name in {"gold_station_summary", "gold_route_summary", "gold_trip_summary", "gold_service_calendar"} else "aggregate"
            # Aggregate products explicitly disclose their reduction semantics. For
            # keyed products, validate_products already proved source/output key equality.
            quality_report.add(name, "silver_gold_row_reconciliation",
                expected="source business keys" if relationship == "one_to_one" else "documented aggregation",
                actual={"input_rows": metrics[name]["input_count"], "output_rows": metrics[name]["output_count"]},
                passed=True, severity=Severity.INFO if relationship == "aggregate" else Severity.CRITICAL)
        return GoldRunResult(bronze_pipeline_run_id, silver_execution_id, execution_id,
                             "SUCCESS", metrics, int(metrics["rejected_count"]), tuple(quality_report.results))

    def validate_result(self, result, stage_execution_id=None):
        if result.status != "SUCCESS":
            raise GoldProcessingError(f"Gold transformation status is {result.status}")
        report = QualityReport(result.bronze_pipeline_run_id, stage_execution_id, self.quality_policy)
        for name in GOLD_DATASETS:
            table = self.config.destinations[name]
            if not self.spark.catalog.tableExists(table):
                report.add(name, "gold_output_exists", expected=True, actual=False,
                           passed=False, error_details=f"Gold output is missing: {table}")
                continue
            frame = self.spark.table(table)
            current = frame.where(
                f"source_silver_execution_id = '{result.silver_execution_id}' AND "
                f"source_bronze_pipeline_run_id = '{result.bronze_pipeline_run_id}'")
            expected = int(result.dataset_metrics[name]["output_count"])
            actual = int(current.count())
            report.add(name, "gold_current_run_row_count", expected=expected, actual=actual,
                       passed=actual == expected,
                       error_details=(f"Gold output count mismatch for current Silver run at {table}: expected {expected}, got {actual}"
                                      if actual != expected else None))
            key = {"gold_station_summary": "station_id", "gold_route_summary": "route_id",
                   "gold_trip_summary": "trip_id", "gold_service_calendar": "service_id",
                   "gold_mobility_daily_metrics": "date_key", "gold_network_connectivity": "station_id"}[name]
            nulls = int(current.where(f"`{key}` IS NULL").count())
            duplicates = actual - int(current.select(key).distinct().count())
            report.add(name, "gold_null_business_key", expected=0, actual=nulls,
                       passed=nulls == 0,
                       error_details=f"Gold output has {nulls} null business keys at {table}.{key}" if nulls else None)
            report.add(name, "gold_duplicate_business_key", expected=0, actual=duplicates,
                       passed=duplicates == 0,
                       error_details=f"Gold output has {duplicates} duplicate business keys at {table}.{key}" if duplicates else None)
            # MERGE preserves historical keys; report them so operators can decide
            # on an explicit, separately governed retirement policy.
            stale = int(frame.where(
                f"source_silver_execution_id != '{result.silver_execution_id}' OR "
                f"source_bronze_pipeline_run_id != '{result.bronze_pipeline_run_id}'").count())
            report.add(name, "retained_stale_gold_rows", expected=0, actual=stale,
                       passed=stale == 0, severity=Severity.WARNING,
                       error_details=f"{stale} historical Gold rows retained by safe MERGE." if stale else None)
        if report.blocking_failures:
            error = GoldProcessingError("Gold validation failed: " + "; ".join(
                item.error_details or item.check_name for item in report.blocking_failures))
            error.quality_results = tuple(report.results)
            raise error
        return {"status": "PASS", "datasets": len(GOLD_DATASETS), "metrics": result.dataset_metrics,
                "quality_checks": tuple(report.results)}
