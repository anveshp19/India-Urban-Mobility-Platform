# India Urban Mobility Platform
## Complete Project Documentation

**Project type:** End-to-end Data Engineering / Lakehouse project  
**Primary source:** Hyderabad Metro GTFS data  
**Platform:** Databricks  
**Processing:** Apache Spark / PySpark  
**Storage format:** Delta Lake  
**Version control:** Git / GitHub  

> **Documentation note:** This document consolidates the project details confirmed during development discussions. Any implementation detail that has not been checked against the current notebook source or live Databricks tables is marked **To verify**. Historical row counts are observations from earlier runs, not guaranteed current counts.

---

## 1. Project Overview

The India Urban Mobility Platform is an end-to-end data engineering project designed to ingest Hyderabad Metro public-transport GTFS data, store it in a Databricks lakehouse, transform it through Bronze, Silver and Gold layers, validate data quality, and orchestrate the processing workflow.

The project demonstrates practical data engineering capabilities including:

- Batch ingestion of structured GTFS files.
- Bronze, Silver and Gold lakehouse layers.
- PySpark transformations.
- Delta Lake table management.
- Data quality validation.
- Incremental-processing demonstrations.
- Delta `MERGE`, deduplication and idempotency.
- Schema evolution and time travel.
- Optimization and monitoring.
- Custom notebook orchestration and execution auditing.

The intended outcome is a portfolio-grade project that demonstrates the design and implementation of a practical data pipeline.

## 2. Objectives

1. Ingest Hyderabad Metro GTFS source data into Databricks.
2. Preserve source lineage and ingestion metadata.
3. Clean and transform raw data into analytics-ready datasets.
4. Create Gold-layer analytical outputs.
5. Validate data at appropriate pipeline stages.
6. Record pipeline and task execution details.
7. Demonstrate reliable and repeatable processing.
8. Maintain the project source code and documentation in GitHub.

## 3. Technology Stack

| Area | Technology |
|---|---|
| Programming | Python |
| Distributed processing | Apache Spark / PySpark |
| Lakehouse platform | Databricks |
| Table format | Delta Lake |
| Source data format | GTFS text/CSV files |
| Development environment | Visual Studio Code |
| Version control | Git and GitHub |
| Databricks tooling | Databricks CLI |
| Data organization | Bronze, Silver and Gold layers |

Other technologies from the developer's broader learning stack are not claimed as implemented components of this project unless confirmed in the repository code.

## 4. Repository and Environment

**GitHub repository:**  
https://github.com/anveshp19/India-Urban-Mobility-Platform

**Local Windows path:**
```text
D:\Data Enginnering Project\India-Urban-Mobility-Platform
```

**Databricks catalog and schema:**
```text
Catalog: anvesh
Schema:  default
Namespace: anvesh.default
```

**Databricks profile recorded during development:**
```text
mobility-dev
```

**Source Volume path used by the ingestion code:**
```text
/Volumes/anvesh/default/test/bronze/gtfs/hyderabad_metro/{file_name}
```

Confirm that the workspace, profile and Volume path are still current before running the pipeline.

## 5. High-Level Architecture

```mermaid
flowchart TD
    A[Hyderabad Metro GTFS files] --> B[00_bronze_ingestion]
    B --> C[(Bronze Delta tables)]
    C --> D[04_bronze_quality_validation]
    D --> E[01_bronze_to_silver_stops]
    E --> F[(Silver tables)]
    F --> G[02_silver_to_gold]
    G --> H[(Gold analytical tables)]
    H --> I[03_gold_quality_validation]
    J[09_end_to_end_pipeline_orchestration] --> B
    J --> D
    J --> E
    J --> G
    J --> I
    J --> K[(pipeline_execution_audit)]
```

### Bronze layer

The Bronze layer stores ingested GTFS source data in Delta tables. Its purpose is to preserve source records and ingestion lineage.

Expected metadata columns:

| Column | Description |
|---|---|
| `_source_file` | Original GTFS filename |
| `_source_system` | Source identifier; `HMRL_GTFS` was observed |
| `_ingestion_timestamp` | Ingestion timestamp |
| `_ingestion_run_id` | Identifier for the ingestion batch |

### Silver layer

The Silver layer applies cleaning and transformation logic to Bronze data and prepares structured datasets for analytical processing.

A table named `anvesh.default.silver_stops` was observed with 705 records at an earlier development checkpoint.

**To verify:** complete Silver table inventory, schemas, business keys, data-cleaning rules and write strategy.

### Gold layer

The Gold layer contains analytical outputs built from Silver data. Development discussions describe dimensional, fact and summary tables.

**To verify:** exact Gold table names, table grain, dimensions, measures, relationships and aggregation logic from the current Gold notebook.

## 6. Source Data: Hyderabad Metro GTFS

The project uses Hyderabad Metro GTFS data. An archive recorded during development was:

```text
telangana_opendata_gtfs_hmrl_03_july_2026.zip
```

The extracted feed included these files:

- `agency.txt`
- `routes.txt`
- `stops.txt`
- `trips.txt`
- `stop_times.txt`
- `calendar.txt`
- `shapes.txt`
- `fare_attributes.txt`
- `fare_rules.txt`
- `feed_info.txt`

### Historical Bronze table inventory

| GTFS file | Bronze table | Previously observed rows |
|---|---|---:|
| `agency.txt` | `bronze_agency` | 1 |
| `routes.txt` | `bronze_routes` | 3 |
| `stops.txt` | `bronze_stops` | 705 |
| `trips.txt` | `bronze_trips` | 2,820 |
| `stop_times.txt` | `bronze_stop_times` | 61,236 |
| `calendar.txt` | `bronze_calendar` | 3 |
| `shapes.txt` | `bronze_shapes` | 2,450 |
| `fare_attributes.txt` | `bronze_fare_attributes` | 10 |
| `fare_rules.txt` | `bronze_fare_rules` | 3,249 |
| `feed_info.txt` | `bronze_feed_info` | 1 |
| **Total** | | **70,478** |

These are historical observed counts from development and should be rechecked against the live tables.

### Observed `bronze_stops` columns

```text
stop_id
stop_name
stop_lat
stop_lon
zone_id
location_type
parent_station
platform_code
_source_file
_source_system
_ingestion_timestamp
_ingestion_run_id
```

A debugging inspection found 705 records in `bronze_stops`, with `_ingestion_run_id` NULL for all 705 rows in that inspected state. This is a known issue from that checkpoint, not the intended final state.

## 7. Databricks Notebooks and Responsibilities

The existing notebook names and responsibilities are:

| Notebook | Responsibility |
|---|---|
| `00_bronze_ingestion` | Reads GTFS files, adds metadata and writes Bronze Delta tables |
| `04_bronze_quality_validation` | Performs Bronze data quality validation |
| `01_bronze_to_silver_stops` | Transforms Bronze stops into Silver stops |
| `02_silver_to_gold` | Builds Gold analytical outputs |
| `03_gold_quality_validation` | Validates Gold-layer outputs |
| `09_end_to_end_pipeline_orchestration` | Executes the five pipeline tasks sequentially and records audit information |

Workspace paths recorded during development:

```text
/Users/anveshp222002@gmail.com/00_bronze_ingestion
/Users/anveshp222002@gmail.com/04_bronze_quality_validation
/Users/anveshp222002@gmail.com/01_bronze_to_silver_stops
/Users/anveshp222002@gmail.com/02_silver_to_gold
/Users/anveshp222002@gmail.com/03_gold_quality_validation
/Users/anveshp222002@gmail.com/09_end_to_end_pipeline_orchestration
```

### 7.1 Bronze ingestion

The ingestion notebook reads GTFS files from the configured Volume path, adds metadata and writes Delta tables into `anvesh.default`.

The reviewed function pattern included:

```python
.withColumn("_source_file", lit(file_name))
.withColumn("_source_system", lit("HMRL_GTFS"))
.withColumn("_ingestion_run_id", lit(ingestion_run_id))
.withColumn("_ingestion_timestamp", current_timestamp())
```

The UUID/run ID must be initialized before the function is called. The active function definition must be the one that adds `_ingestion_run_id`.

**Important:** the function version inspected during debugging used `.mode("overwrite")`. This replaces the target table contents. Confirm that overwrite is intended and that the source is correct before rerunning ingestion.

### 7.2 Bronze quality validation

The Bronze Quality notebook validates the Bronze data and uses ingestion metadata to associate checks with an ingestion run.

Quality-related tables observed during development:

- `bronze_quality_report`
- `bronze_quality_history`
- `data_quality_test_audit`

A previous failure occurred where code attempted to use `source_ingestion_run_id` before it had been defined. Another diagnostic could not find a non-null ingestion run ID because the inspected `bronze_stops` rows had NULL `_ingestion_run_id`.

The exact current validation rules and variable initialization must be confirmed from the notebook source.

### 7.3 Bronze to Silver

`01_bronze_to_silver_stops` transforms the Bronze stops dataset into the Silver stops table.

Previously observed output:
```text
anvesh.default.silver_stops
Historical observed count: 705
```

Exact transformation, cleaning and validation rules: **To verify from the current notebook**.

### 7.4 Silver to Gold

`02_silver_to_gold` creates analytical outputs from Silver data. Development history describes dimensional, fact and summary outputs.

Exact table inventory, keys, grain, joins and measures: **To verify from the current notebook**.

### 7.5 Gold quality validation

`03_gold_quality_validation` validates the Gold outputs. Exact checks, thresholds and output tables: **To verify from the current notebook**.

## 8. Data Quality and Reliability

The project has included development work on:

- Source and schema validation.
- Null and duplicate checks.
- Delta `MERGE`.
- Deduplication.
- Idempotency.
- Incremental-processing demonstrations.
- Delta time travel.
- Schema evolution.
- Optimization.
- CDC / soft-delete demonstrations.
- Quality reporting and history.
- Monitoring and audit logging.
- Standalone tests.

Historical quality artifact counts observed during development:

| Table | Historical rows observed |
|---|---:|
| `bronze_quality_report` | 60 |
| `bronze_quality_history` | 170 |
| `data_quality_test_audit` | 53 |

These counts are historical snapshots, not current guarantees.

**Important qualification:** incremental processing included simulated batches demonstrating Delta `MERGE`. It should not be described as production source CDC unless actual source change tracking is implemented and verified.

A recommended validation sequence for each stage is:
1. Confirm required input tables/files exist.
2. Confirm required columns and keys exist.
3. Check nulls and duplicates where applicable.
4. Run transformations.
5. Validate output schema and row counts.
6. Record task status and relevant metrics.
7. Fail clearly when required data invariants are not met.

Exact rules and thresholds must come from the current validation notebooks.

## 9. Phase 8: Custom End-to-End Orchestration

The project retains its existing custom orchestration notebook:

```text
09_end_to_end_pipeline_orchestration
```

The five tasks run sequentially:

```text
bronze_ingestion
    |
    v
bronze_quality
    |
    v
bronze_to_silver
    |
    v
silver_to_gold
    |
    v
gold_quality
```

The parent uses the Databricks notebook execution pattern:

```python
dbutils.notebook.run(notebook_path, TIMEOUT_SECONDS, {})
```

The intended orchestration responsibilities are:
- Generate or maintain a pipeline run ID.
- Execute child notebooks sequentially.
- Capture task start and completion times.
- Calculate task duration.
- Record task status and result.
- Capture errors.
- Stop at the first critical failure.
- Produce a final pipeline execution summary.

### Pipeline audit table

Fully qualified table:

```text
anvesh.default.pipeline_execution_audit
```

Observed columns:

| Column | Purpose |
|---|---|
| `pipeline_run_id` | Overall pipeline execution identifier |
| `pipeline_name` | Pipeline name |
| `task_name` | Task identifier |
| `notebook_path` | Child notebook path |
| `status` | Task status |
| `started_at` | Task start timestamp |
| `completed_at` | Task completion timestamp |
| `duration_seconds` | Task duration |
| `result` | Returned task result |
| `error_message` | Captured error details |
| `recorded_at` | Audit record timestamp |

Example audit query:

```sql
SELECT
    pipeline_run_id,
    pipeline_name,
    task_name,
    notebook_path,
    status,
    started_at,
    completed_at,
    duration_seconds,
    result,
    error_message,
    recorded_at
FROM anvesh.default.pipeline_execution_audit
ORDER BY recorded_at DESC;
```

Use the live table schema if column names have changed.

### Child notebook execution context

A child notebook invoked using `dbutils.notebook.run` executes in its own notebook context. Python variables and functions defined in the parent are not automatically shared with the child.

Therefore:
- Initialize variables inside the child notebook if it needs them.
- Define functions inside the child notebook before calling them.
- If a value must be passed from parent to child, pass it explicitly using notebook arguments/widgets and read it in the child.
- Do not rely on variables left in another notebook's interactive session.

## 10. Development Environment and Setup

Known development environment:
- Windows
- Python 3.12.6
- Git 2.47.1
- VS Code
- Databricks CLI
- Databricks profile `mobility-dev`

### Clone and open the repository

```powershell
git clone https://github.com/anveshp19/India-Urban-Mobility-Platform.git
cd India-Urban-Mobility-Platform
code .
```

If already cloned:

```powershell
cd "D:\Data Enginnering Project\India-Urban-Mobility-Platform"
code .
```

### Python virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python --version
```

If the repository contains a maintained `requirements.txt`:

```powershell
pip install -r requirements.txt
```

### Databricks CLI checks

```powershell
databricks auth profiles
databricks current-user me --profile mobility-dev
```

Never commit access tokens, passwords, secrets or local credential files.

### Git ignore guidance

Review the existing `.gitignore` and ensure local environments, secrets and generated cache files are excluded. Potential entries include:

```gitignore
.venv/
__pycache__/
*.py[cod]
.env
.env.*
.databrickscfg
.pytest_cache/
.ipynb_checkpoints/
```

Merge appropriate entries into the existing file; do not replace project-specific rules.

## 11. Troubleshooting History and Known Issues

### `NameError: name 'ingest_gtfs_file' is not defined`

Meaning: the function was not defined in the Python execution context where it was called.

Possible causes to check:
- The function-definition cell had not executed.
- The Python session had restarted.
- The call was made in a different notebook context.
- The function cell failed before defining the function.
- A different notebook or execution context was being inspected.

### `NameError: name 'source_ingestion_run_id' is not defined`

Meaning: the variable was referenced before it was assigned in that notebook execution.

Check the initialization cell and execution order. Do not assume variables in a parent notebook are automatically available in a child notebook.

### `_ingestion_run_id` was NULL for all 705 inspected `bronze_stops` rows

This showed that the inspected Bronze data did not have the expected run ID metadata populated.

Checks required:
- Inspect the active `ingest_gtfs_file` function.
- Confirm it adds `_ingestion_run_id`.
- Confirm the UUID is initialized before ingestion.
- Confirm the intended function definition was the one actually executed.
- Re-ingest only after confirming the effect of overwrite mode.

### Generic `Py4JJavaError` / `WorkflowException`

A parent-side error such as:

```text
Py4JJavaError
WorkflowException
NotebookExecutionException:
FAILED: Workload failed, see run output for details
```

indicates that the child notebook failed, but the parent wrapper traceback may not reveal the original Python exception.

Correct diagnostic process:
1. Open the failed child run associated with the parent orchestration attempt.
2. Locate the first failing cell.
3. Capture its full original exception and code.
4. Identify the missing variable, failed operation or invalid dependency.
5. Apply the smallest verified correction.
6. Rerun the child notebook.
7. Rerun the parent orchestration.

### Known Phase 8 status

At the latest recorded debugging checkpoint, the parent orchestration reported a generic child failure during Bronze Quality execution. The actual underlying exception from that exact child run had not yet been captured.

The project should therefore be described as **Phase 8 in progress**, not as a successfully validated end-to-end pipeline.

## 12. Current Project Status and Completion Checklist

### Bronze ingestion
- [ ] Confirm the current source Volume path and GTFS feed version.
- [ ] Confirm all ten GTFS files are present.
- [ ] Confirm one active ingestion function definition.
- [ ] Confirm UUID initialization occurs before ingestion.
- [ ] Confirm all ten Bronze tables exist with expected columns.
- [ ] Confirm `_ingestion_run_id` is populated for the current batch.
- [ ] Validate current row counts and source lineage.

### Quality and transformations
- [ ] Confirm Bronze Quality variable initialization and rules.
- [ ] Confirm Silver table inventory and schemas.
- [ ] Confirm Silver transformation rules.
- [ ] Confirm Gold table inventory, grain, keys and measures.
- [ ] Confirm Gold quality rules and outputs.

### Phase 8 orchestration
- [ ] Confirm all five child notebook paths.
- [ ] Confirm sequential execution.
- [ ] Confirm task-level audit records are written.
- [ ] Confirm critical failure stops later tasks.
- [ ] Confirm the underlying child error can be identified from run output.
- [ ] Complete one successful end-to-end pipeline run.

### Portfolio readiness
- [ ] Verify the architecture diagram against the final code.
- [ ] Add exact data dictionary from live table schemas.
- [ ] Capture successful pipeline and quality-validation evidence.
- [ ] Test setup instructions from a clean Git clone.
- [ ] Remove secrets and local environment files from Git.
- [ ] Commit and tag a stable project version.

## 13. Documentation Maintenance

Keep this document as the single project documentation file. When implementation changes:
1. Update the notebook descriptions.
2. Update source and table inventories.
3. Update architecture and execution flow.
4. Update quality and audit behavior.
5. Update the current project status and checklist.
6. Commit the code and corresponding documentation changes together.

---

**Project repository:** https://github.com/anveshp19/India-Urban-Mobility-Platform
