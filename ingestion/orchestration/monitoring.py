"""Isolated in-memory execution tracker; persistence is opt-in and fail-closed."""
from dataclasses import asdict
import logging

logger = logging.getLogger("ingestion.orchestration")
PERSISTED_COLUMNS = (
    "pipeline_run_id", "stage_name", "execution_id", "attempt_number",
    "execution_status", "started_at", "completed_at", "duration_seconds",
    "input_row_count", "output_row_count", "rejected_row_count", "error_details",
)


class ExecutionTracker:
    def __init__(self, *, spark=None, table_name=None):
        if table_name and spark is None:
            raise ValueError("Spark is required to persist monitoring records.")
        self.spark, self.table_name = spark, table_name
        self.records = []
        self.quality_records = []

    def record_quality(self, result):
        from dataclasses import asdict
        row = asdict(result)
        row["severity"] = result.severity.value
        row["status"] = result.status
        self.quality_records.append(row)
        logger.info("pipeline_quality_check", extra=row)

    def record(self, pipeline_run_id, stage):
        row = {"pipeline_run_id": pipeline_run_id, **asdict(stage)}
        row.pop("result", None)
        row["duration_seconds"] = stage.duration_seconds
        row["execution_status"] = stage.status
        row = {key: row[key] for key in PERSISTED_COLUMNS}
        self.records.append(row)
        logger.info("pipeline_stage", extra={"pipeline_run_id": pipeline_run_id, **row})

    def persist(self):
        if not self.table_name:
            return False
        if not self.spark.catalog.tableExists(self.table_name):
            raise RuntimeError(f"Monitoring table {self.table_name} is not provisioned.")
        # No create/overwrite: append only to an explicitly provisioned isolated table.
        existing = self.spark.table(self.table_name)
        columns = tuple(field.name for field in existing.schema.fields)
        if columns != PERSISTED_COLUMNS:
            raise RuntimeError(f"Monitoring table schema mismatch; expected columns {PERSISTED_COLUMNS}, got {columns}.")
        expected_types = ("string", "string", "string", "bigint", "string", "timestamp", "timestamp",
                          "double", "bigint", "bigint", "bigint", "string")
        observed_types = tuple(field.dataType.simpleString().lower() for field in existing.schema.fields)
        if observed_types != expected_types:
            raise RuntimeError(f"Monitoring table type mismatch; expected {expected_types}, got {observed_types}.")
        self.spark.createDataFrame(self.records, schema=existing.schema).write.format("delta").mode("append").saveAsTable(self.table_name)
        return True
