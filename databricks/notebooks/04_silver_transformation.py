# Databricks notebook source
# INDIA URBAN MOBILITY PLATFORM
# SILVER LAYER — BRONZE STAGING TO SILVER DELTA
#
# This notebook reads a complete manifest-selected Bronze staging run. It
# writes only allowlisted anvesh.silver Silver, quarantine, and metrics tables.

# COMMAND ----------

from pathlib import Path
import sys


def _find_repository_root():
    candidates = [*Path.cwd().parents, Path.cwd()]
    try:
        notebook_path = (
            dbutils.notebook.entry_point.getDbutils()
            .notebook()
            .getContext()
            .notebookPath()
            .get()
        )
        workspace_relative = notebook_path.lstrip("/")
        workspace_file = (
            Path("/") / workspace_relative
            if workspace_relative.startswith("Workspace/")
            else Path("/Workspace") / workspace_relative
        )
        candidates.extend((workspace_file, *workspace_file.parents))
    except Exception:
        pass
    for candidate in candidates:
        if (candidate / "ingestion" / "silver" / "pipeline.py").is_file():
            return candidate
    return None


_repository_root = _find_repository_root()
if _repository_root is None:
    raise RuntimeError(
        "Cannot locate the deployed ingestion/silver package. "
        "Sync the configured bundle files before running this notebook."
    )
if str(_repository_root) not in sys.path:
    sys.path.insert(0, str(_repository_root))

from ingestion.bronze.manifest import DeltaManifestStore
from ingestion.silver.pipeline import SilverPipeline

print("Silver output namespace: anvesh.silver")
print("Bronze manifest: anvesh.bronze_control.bronze_ingestion_manifest")

# COMMAND ----------

silver_pipeline = SilverPipeline(
    spark,
    manifest_store=DeltaManifestStore(spark),
)
silver_result = silver_pipeline.run()

print(f"Bronze pipeline_run_id: {silver_result.bronze_pipeline_run_id}")
print(f"Silver execution_id: {silver_result.silver_execution_id}")
print(f"Silver execution status: {silver_result.status}")

for metric in silver_result.dataset_metrics:
    print(
        f"{metric['dataset_name']}: status={metric['execution_status']}, "
        f"input={metric['input_count']}, output={metric['output_count']}, "
        f"quarantined={metric['rejected_count']}, warnings={metric['warning_count']}"
    )

if silver_result.status not in {"SUCCESS", "SUCCESS_WITH_REJECTIONS"}:
    raise RuntimeError(
        f"Silver transformation ended with unexpected status {silver_result.status}."
    )
