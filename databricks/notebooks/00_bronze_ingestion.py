# Databricks notebook source
# INDIA URBAN MOBILITY PLATFORM
# BRONZE LAYER — RUN-SCOPED STAGING INGESTION
#
# This notebook writes only unique attempt-specific Delta tables under
# anvesh.bronze_staging and records feed outcomes in the pre-provisioned
# anvesh.bronze_control.bronze_ingestion_manifest table. It never promotes
# data or writes to anvesh.default active Bronze tables.

# COMMAND ----------

from pathlib import Path
import sys


def _find_ingestion_root():
    candidates = []
    candidates.extend((Path.cwd(), *Path.cwd().parents))

    # Bundle-synced notebooks can run with a working directory outside the
    # bundle root on older runtimes. Resolve the current Workspace notebook
    # path as a second local-file candidate when that interface is available.
    try:
        notebook_path = (
            dbutils.notebook.entry_point.getDbutils()
            .notebook()
            .getContext()
            .notebookPath()
            .get()
        )
        workspace_relative = notebook_path.lstrip("/")
        if workspace_relative.startswith("Workspace/"):
            workspace_file = Path("/") / workspace_relative
        else:
            workspace_file = Path("/Workspace") / workspace_relative
        candidates.extend((workspace_file, *workspace_file.parents))
    except Exception:
        pass

    for candidate in candidates:
        if (candidate / "ingestion" / "bronze" / "staging_ingestion.py").is_file():
            return candidate
    return None


_repo_root = _find_ingestion_root()
if _repo_root is None:
    raise RuntimeError(
        "Cannot locate the checked-out repository root containing "
        "ingestion/bronze/staging_ingestion.py; refusing to run ingestion."
    )
if str(_repo_root) not in sys.path:
    sys.path.insert(0, str(_repo_root))

from ingestion.bronze.manifest import DeltaManifestStore
from ingestion.bronze.orchestration import BronzePipelineOrchestrator
from ingestion.bronze.runtime_config import DEFAULT_GTFS_SOURCE_DIR
from ingestion.bronze.staging_ingestion import (
    FEED_SPECS,
    PIPELINE_NAME,
    create_pipeline_run_id,
)

# This is the existing source Volume. No source or active-table configuration
# is changed by this notebook.
SOURCE_DIR = DEFAULT_GTFS_SOURCE_DIR
MANIFEST_TABLE = "anvesh.bronze_control.bronze_ingestion_manifest"

print(f"Pipeline: {PIPELINE_NAME}")
print(f"Required GTFS feeds: {len(FEED_SPECS)}")
print(f"Source directory: {SOURCE_DIR}")
print(f"Manifest table: {MANIFEST_TABLE}")

# COMMAND ----------

# A new run ID is created on every notebook invocation. StagingIngestor creates
# a distinct attempt ID for every feed attempt, including retries.
pipeline_run_id = create_pipeline_run_id()
manifest_store = DeltaManifestStore(spark, table_name=MANIFEST_TABLE)
orchestrator = BronzePipelineOrchestrator(
    spark,
    SOURCE_DIR,
    manifest_store,
    pipeline_name=PIPELINE_NAME,
)

print(f"Starting isolated Bronze staging run: {pipeline_run_id}")
pipeline_result = orchestrator.run(pipeline_run_id)

# COMMAND ----------

# Read back the durable run records for a clear summary, including partial
# failures. If the manifest cannot be read, fail the notebook rather than
# presenting an incomplete summary as success.
run_records = manifest_store.get_run_records(pipeline_run_id)
records_by_feed = {record.logical_table: record for record in run_records}

print("\nBronze staging execution summary")
print(f"pipeline_run_id: {pipeline_run_id}")
print(f"pipeline_status: {pipeline_result.status}")
print(f"ingestion_status: {pipeline_result.ingestion_status}")
print(f"validation_status: {pipeline_result.validation_status}")
print(f"feed records: {len(run_records)} / {len(FEED_SPECS)}")

for feed in FEED_SPECS:
    record = records_by_feed.get(feed.logical_table)
    if record is None:
        print(f"{feed.source_file} -> {feed.logical_table}: MISSING MANIFEST RECORD")
        continue
    print(
        f"{feed.source_file} -> {record.staging_table}: {record.status}; "
        f"attempt_id={record.attempt_id}; row_count={record.record_count}; "
        f"schema_fingerprint={record.schema_fingerprint}"
    )
    if record.error_details:
        print(f"  error: {record.error_details}")

if pipeline_result.errors:
    print("Pipeline errors:")
    for error in pipeline_result.errors:
        print(f"- {error}")

if pipeline_result.status != "SUCCESS":
    raise RuntimeError(
        f"Bronze staging run {pipeline_run_id} failed; "
        "see per-feed manifest records and errors above."
    )

print(
    f"Bronze staging run {pipeline_run_id} completed successfully. "
    "No active Bronze table was promoted or written."
)
