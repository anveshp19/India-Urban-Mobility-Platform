# Databricks notebook source
# Unified Bronze to Gold orchestration entry point.
# COMMAND ----------

from pathlib import Path
import json
import sys


def _repo_root():
    candidates = [Path.cwd(), *Path.cwd().parents]
    try:
        path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        candidate = Path("/Workspace") / path.lstrip("/")
        candidates.extend((candidate, *candidate.parents))
    except Exception:
        pass
    return next((p for p in candidates if (p / "ingestion" / "orchestration" / "pipeline.py").is_file()), None)


root = _repo_root()
if root is None:
    raise RuntimeError("Cannot locate the deployed ingestion orchestration package.")
if str(root) not in sys.path:
    sys.path.insert(0, str(root))

from ingestion.bronze.manifest import DeltaManifestStore
from ingestion.bronze.runtime_config import DEFAULT_GTFS_SOURCE_DIR
from ingestion.bronze.source_versions import (DEFAULT_SOURCE_VERSION_TABLE,
                                               DeltaSourceVersionStore)
from ingestion.orchestration import ExecutionContext, build_default_pipeline
from ingestion.orchestration import ExecutionTracker

try:
    parameters = {"catalog": dbutils.widgets.get("catalog"), "schema": dbutils.widgets.get("schema"),
                  "gold_catalog": dbutils.widgets.get("gold_catalog"),
                  "gold_schema": dbutils.widgets.get("gold_schema"),
                  "silver_catalog": dbutils.widgets.get("silver_catalog"),
                  "source_state_table": dbutils.widgets.get("source_state_table"),
                  "snapshot_dir": dbutils.widgets.get("snapshot_dir"),
                  "monitoring_table": dbutils.widgets.get("monitoring_table"),
                  "runtime_environment": dbutils.widgets.get("runtime_environment")}
except Exception:
    parameters = {"catalog": "anvesh", "schema": "default", "gold_catalog": "anvesh",
                  "gold_schema": "gold", "silver_catalog": "anvesh",
                  "source_state_table": DEFAULT_SOURCE_VERSION_TABLE,
                  "snapshot_dir": "",
                  "monitoring_table": "",
                  "runtime_environment": "databricks"}
context = ExecutionContext(catalog=parameters["catalog"], schema=parameters["schema"],
                           runtime_environment=parameters["runtime_environment"], parameters=parameters)
store = DeltaManifestStore(spark)
tracker = ExecutionTracker(spark=spark, table_name=parameters["monitoring_table"] or None)
source_versions = DeltaSourceVersionStore(
    spark, parameters.get("source_state_table") or DEFAULT_SOURCE_VERSION_TABLE)
pipeline = build_default_pipeline(spark, DEFAULT_GTFS_SOURCE_DIR, store,
                                  tracker=tracker, source_version_store=source_versions)
result = pipeline.run(context)
summary = pipeline.summary(result)
try:
    tracker.persist()
except Exception as error:
    result.status = "FAILED"
    summary["status"] = "FAILED"
    summary["monitoring_persistence_error"] = str(error)
print(json.dumps(summary, default=str, indent=2))

if result.status != "SUCCESS":
    raise RuntimeError(f"Unified pipeline ended with status {result.status}; see execution summary.")
