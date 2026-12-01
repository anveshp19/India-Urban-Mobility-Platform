# Databricks notebook source
# INDIA URBAN MOBILITY PLATFORM

# BRONZE LAYER - DATA QUALITY VALIDATION

## Objective
Validate the quality and reliability of Bronze Delta tables.

## Validation Scope
1. Table Existence Validation
2. Required Column Validation
3. NULL Value Validation
4. Duplicate Record Validation
5. Ingestion Metadata Validation
6. Source-to-Bronze Record Count Validation

## Catalog
anvesh.default

## Source System
HMRL_GTFS

# COMMAND ----------

# ==========================================
# BRONZE TABLE EXISTENCE VALIDATION
# ==========================================

bronze_tables = [
    "bronze_stops",
    "bronze_routes",
    "bronze_agency",
    "bronze_calendar",
    "bronze_trips",
    "bronze_stop_times",
    "bronze_shapes",
    "bronze_fare_attributes",
    "bronze_fare_rules",
    "bronze_feed_info"
]

validation_results = []

for table_name in bronze_tables:

    full_table_name = f"anvesh.default.{table_name}"

    if spark.catalog.tableExists(full_table_name):
        status = "PASS"
    else:
        status = "FAIL"

    validation_results.append(
        (table_name, status)
    )

    print(f"{table_name}: {status}")

print("\nTable Existence Validation Completed")

missing_tables = [
    table_name
    for table_name, status in validation_results
    if status != "PASS"
]

if missing_tables:
    raise RuntimeError(
        f"Bronze quality validation cannot continue; missing tables: {missing_tables}"
    )

# COMMAND ----------

# ==========================================
# BRONZE REQUIRED COLUMN VALIDATION
# ==========================================

required_columns = {
    "bronze_stops": [
        "stop_id", "stop_name", "stop_lat", "stop_lon"
    ],
    "bronze_routes": [
        "route_id", "route_short_name"
    ],
    "bronze_agency": [
        "agency_id", "agency_name"
    ],
    "bronze_calendar": [
        "service_id", "start_date", "end_date"
    ],
    "bronze_trips": [
        "trip_id", "route_id", "service_id"
    ],
    "bronze_stop_times": [
        "trip_id", "stop_id", "stop_sequence"
    ],
    "bronze_shapes": [
        "shape_id", "shape_pt_lat", "shape_pt_lon"
    ],
    "bronze_fare_attributes": [
        "fare_id", "price", "currency_type"
    ],
    "bronze_fare_rules": [
        "fare_id", "origin_id", "destination_id"
    ],
    "bronze_feed_info": [
        "feed_publisher_name", "feed_lang"
    ]
}

metadata_columns = [
    "_source_file",
    "_source_system",
    "_ingestion_run_id",
    "_ingestion_timestamp"
]

# Keep the null checks aligned with the business columns validated above.
mandatory_columns = required_columns

for table_name, expected_columns in required_columns.items():

    df = spark.table(f"anvesh.default.{table_name}")

    actual_columns = set(df.columns)

    missing_columns = [
        column
        for column in expected_columns + metadata_columns
        if column not in actual_columns
    ]

    if len(missing_columns) == 0:
        status = "PASS"
    else:
        status = "FAIL"

    print(f"{table_name}: {status}")

    if missing_columns:
        print("Missing columns:", missing_columns)

# COMMAND ----------

from pyspark.sql.functions import col, sum as spark_sum, when

import builtins

null_validation_results = []

for table_name, columns in mandatory_columns.items():

    df = spark.table(f"anvesh.default.{table_name}")

    null_counts = df.select([
        spark_sum(
            when(col(column).isNull(), 1).otherwise(0)
        ).alias(column)
        for column in columns
    ]).first().asDict()

    total_nulls = builtins.sum(
        value or 0 for value in null_counts.values()
    )

    status = "PASS" if total_nulls == 0 else "FAIL"

    null_validation_results.append(
        (table_name, total_nulls, status)
    )

    print(
        f"{table_name}: {status} | "
        f"Total NULL values: {total_nulls}"
    )

print("\nNULL Validation Completed")

# COMMAND ----------

# ==========================================
# BRONZE DUPLICATE RECORD VALIDATION
# ==========================================

primary_keys = {
    "bronze_stops": ["stop_id"],
    "bronze_routes": ["route_id"],
    "bronze_agency": ["agency_id"],
    "bronze_calendar": ["service_id"],
    "bronze_trips": ["trip_id"],
    "bronze_stop_times": ["trip_id", "stop_sequence"],
    "bronze_shapes": ["shape_id", "shape_pt_sequence"],
    "bronze_fare_attributes": ["fare_id"],
    "bronze_fare_rules": [
        "fare_id", "origin_id", "destination_id"
    ],
    "bronze_feed_info": [
        "feed_publisher_name", "feed_lang"
    ]
}

duplicate_validation_results = []

for table_name, key_columns in primary_keys.items():

    df = spark.table(f"anvesh.default.{table_name}")

    total_records = df.count()

    distinct_records = (
        df.select(*key_columns)
        .distinct()
        .count()
    )

    duplicate_count = total_records - distinct_records

    status = "PASS" if duplicate_count == 0 else "FAIL"

    duplicate_validation_results.append(
        (table_name, duplicate_count, status)
    )

    print(
        f"{table_name}: {status} | "
        f"Duplicate records: {duplicate_count}"
    )

print("\nDuplicate Validation Completed")

# COMMAND ----------

import uuid
import json

for widget_name, default_value in [
    ("persist_reports", "false"),
    ("feed_version", "HMRL_GTFS_BASELINE_70478_V1")
]:
    try:
        dbutils.widgets.get(widget_name)
    except Exception:
        dbutils.widgets.text(widget_name, default_value)

def get_widget_value(name):
    return dbutils.widgets.get(name).strip()

FEED_VERSION = get_widget_value("feed_version")
EXPECTED_COUNTS_BY_FEED_VERSION = {
    "HMRL_GTFS_BASELINE_70478_V1": {
        "bronze_stops": 705,
        "bronze_routes": 3,
        "bronze_agency": 1,
        "bronze_calendar": 3,
        "bronze_trips": 2820,
        "bronze_stop_times": 61236,
        "bronze_shapes": 2450,
        "bronze_fare_attributes": 10,
        "bronze_fare_rules": 3249,
        "bronze_feed_info": 1
    }
}
if FEED_VERSION not in EXPECTED_COUNTS_BY_FEED_VERSION:
    raise RuntimeError(
        f"Unknown feed_version {FEED_VERSION!r}; add an explicit "
        "per-table count profile before validating this feed."
    )

baseline_counts = EXPECTED_COUNTS_BY_FEED_VERSION[FEED_VERSION]
if set(baseline_counts) != set(bronze_tables):
    raise RuntimeError(f"Incomplete per-table count profile: {FEED_VERSION}")
if (
    FEED_VERSION == "HMRL_GTFS_BASELINE_70478_V1"
    and sum(baseline_counts.values()) != 70478
):
    raise RuntimeError("The 70,478 baseline profile total changed unexpectedly.")

print("Validating feed profile:", FEED_VERSION)
validation_run_id = str(uuid.uuid4())

# COMMAND ----------

# ==========================================
# BRONZE INGESTION METADATA VALIDATION
# ==========================================

from pyspark.sql.functions import col, count, when

metadata_columns = [
    "_source_file",
    "_source_system",
    "_ingestion_run_id",
    "_ingestion_timestamp"
]

metadata_validation_results = []
run_ids_by_table = {}

for table_name in bronze_tables:

    df = spark.table(f"anvesh.default.{table_name}")

    distinct_run_ids = {
        row["_ingestion_run_id"]
        for row in df.select("_ingestion_run_id").distinct().collect()
        if row["_ingestion_run_id"] is not None
    }
    if len(distinct_run_ids) != 1:
        raise RuntimeError(
            f"Expected one non-null current ingestion run ID in "
            f"{table_name}; found {len(distinct_run_ids)}."
        )
    table_run_id = next(iter(distinct_run_ids))
    run_ids_by_table[table_name] = table_run_id

    total_records = df.count()

    null_condition = None

    for column in metadata_columns:
        condition = col(column).isNull()

        null_condition = (
            condition if null_condition is None
            else null_condition | condition
        )

    invalid_records = df.filter(null_condition).count()

    wrong_run_records = df.filter(
        col("_ingestion_run_id") != table_run_id
    ).count()

    status = (
        "PASS"
        if invalid_records == 0 and wrong_run_records == 0
        else "FAIL"
    )

    metadata_validation_results.append(
        (table_name, total_records, invalid_records,
         wrong_run_records, status)
    )

    print(
        f"{table_name}: {status} | "
        f"Total: {total_records} | "
        f"Invalid metadata: {invalid_records} | "
        f"Wrong run ID: {wrong_run_records}"
    )

print("\nMetadata Validation Completed")

# COMMAND ----------

# ==========================================
# SOURCE-TO-BRONZE RECORD COUNT VALIDATION
# ==========================================

audit_table = "anvesh.default.bronze_ingestion_audit"
audit_df = spark.table(audit_table)
audit_required = {
    "run_id", "target_table", "record_count", "status",
    "started_at", "completed_at"
}
missing_audit_columns = audit_required - set(audit_df.columns)
if missing_audit_columns:
    raise RuntimeError(
        f"Audit schema is missing required columns: "
        f"{sorted(missing_audit_columns)}"
    )

count_validation_results = []

for table_name in bronze_tables:
    full_table_name = f"anvesh.default.{table_name}"
    table_run_id = run_ids_by_table[table_name]
    attempts = (
        audit_df
        .filter(
            (col("target_table") == full_table_name) &
            (col("run_id") == table_run_id)
        )
        .select(
            "run_id", "target_table", "record_count", "status",
            "started_at", "completed_at"
        )
        .collect()
    )
    if not attempts:
        raise RuntimeError(
            f"No audit attempt for {full_table_name}, run {table_run_id}."
        )
    if any(
        row["started_at"] is None or row["completed_at"] is None
        for row in attempts
    ):
        raise RuntimeError(
            f"Cannot deterministically resolve incomplete audit timestamps "
            f"for {full_table_name}, run {table_run_id}."
        )

    intervals = sorted(
        attempts,
        key=lambda row: (row["started_at"], row["completed_at"])
    )
    if len({
        (row["started_at"], row["completed_at"])
        for row in intervals
    }) != len(intervals):
        raise RuntimeError(
            f"Ambiguous duplicate audit attempt timestamps for "
            f"{full_table_name}, run {table_run_id}."
        )
    for previous, current in zip(intervals, intervals[1:]):
        if current["started_at"] < previous["completed_at"]:
            raise RuntimeError(
                f"Overlapping audit attempts cannot be ordered reliably "
                f"for {full_table_name}, run {table_run_id}."
            )

    latest_attempt = intervals[-1]
    if latest_attempt["status"] != "SUCCESS":
        raise RuntimeError(
            f"Latest audit attempt failed for {full_table_name}, "
            f"run {table_run_id}: {latest_attempt['status']}."
        )
    audit_count = latest_attempt["record_count"]
    if audit_count is None:
        raise RuntimeError(
            f"Latest successful audit attempt has no record count for "
            f"{full_table_name}, run {table_run_id}."
        )

    expected_count = baseline_counts[table_name]
    if audit_count != expected_count:
        raise RuntimeError(
            f"Audit count {audit_count} does not match feed profile count "
            f"{expected_count} for {table_name} ({FEED_VERSION})."
        )

    df = spark.table(f"anvesh.default.{table_name}")

    actual_count = df.count()

    difference = actual_count - expected_count

    status = "PASS" if difference == 0 else "FAIL"

    count_validation_results.append(
        (table_name, expected_count, actual_count, difference, status)
    )

    print(
        f"{table_name}: {status} | "
        f"Expected: {expected_count} | "
        f"Actual: {actual_count} | "
        f"Difference: {difference}"
    )

print("\nSource-to-Bronze Validation Completed")

# COMMAND ----------

# ==========================================
# CONSOLIDATED BRONZE QUALITY REPORT
# ==========================================

report_records = []

# 1. Table existence
for table_name, status in validation_results:
    report_records.append((
        table_name,
        "TABLE_EXISTENCE",
        0,
        0 if status == "PASS" else 1,
        status
    ))

# 2. Required column validation
for table_name, expected_cols in required_columns.items():

    actual_cols = set(
        spark.table(f"anvesh.default.{table_name}").columns
    )

    missing = [
        c for c in expected_cols + metadata_columns
        if c not in actual_cols
    ]

    report_records.append((
        table_name,
        "REQUIRED_COLUMNS",
        spark.table(f"anvesh.default.{table_name}").count(),
        len(missing),
        "PASS" if len(missing) == 0 else "FAIL"
    ))

# 3. NULL validation
for table_name, null_count, status in null_validation_results:
    report_records.append((
        table_name,
        "NULL_VALIDATION",
        spark.table(f"anvesh.default.{table_name}").count(),
        null_count,
        status
    ))

# 4. Duplicate validation
for table_name, duplicate_count, status in duplicate_validation_results:
    report_records.append((
        table_name,
        "DUPLICATE_VALIDATION",
        spark.table(f"anvesh.default.{table_name}").count(),
        duplicate_count,
        status
    ))

# 5. Metadata validation
for table_name, total, invalid, wrong_run, status in metadata_validation_results:
    report_records.append((
        table_name,
        "METADATA_VALIDATION",
        total,
        invalid + wrong_run,
        status
    ))

# 6. Source-to-Bronze reconciliation
for table_name, expected, actual, difference, status in count_validation_results:
    report_records.append((
        table_name,
        "COUNT_RECONCILIATION",
        actual,
        abs(difference),
        status
    ))

print("Total validation report rows:", len(report_records))

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)

report_schema = StructType([
    StructField("table_name", StringType(), False),
    StructField("validation_type", StringType(), False),
    StructField("total_records", LongType(), False),
    StructField("failed_records", LongType(), False),
    StructField("status", StringType(), False)
])

bronze_quality_df = spark.createDataFrame(
    report_records,
    schema=report_schema
)

display(bronze_quality_df)

# COMMAND ----------

# Display validation summary

bronze_quality_df.groupBy(
    "validation_type",
    "status"
).count().orderBy(
    "validation_type",
    "status"
).show(truncate=False)

# COMMAND ----------

# Overall validation summary

bronze_quality_df.groupBy(
    "status"
).count().show()

# COMMAND ----------

# ==========================================
# SAVE BRONZE QUALITY REPORT
# ==========================================

target_table = (
    "anvesh.default.bronze_quality_report"
)

persist_reports = (
    get_widget_value("persist_reports").lower() == "true"
)

if persist_reports:
    (
        bronze_quality_df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    print("Quality report saved successfully!")
    print("Target table:", target_table)
    print("Total report records:", spark.table(target_table).count())
else:
    print("Report persistence disabled; validation remains read-only.")

# COMMAND ----------

if persist_reports:
    spark.sql(f"""
        SELECT
            validation_type,
            status,
            COUNT(*) AS total_checks,
            SUM(failed_records) AS total_failures
        FROM {target_table}
        GROUP BY validation_type, status
        ORDER BY validation_type
    """).show(truncate=False)
else:
    display(
        bronze_quality_df
        .groupBy("validation_type", "status")
        .count()
        .orderBy("validation_type", "status")
    )

# COMMAND ----------

# ==========================================
# VALIDATION RUN INITIALIZATION
# ==========================================

from datetime import datetime, timezone

# Unique validation execution ID
# Validation execution timestamp
validation_timestamp = datetime.now(timezone.utc)

print("Validation Run Initialized")
print("--------------------------------")
print("Validation Run ID:", validation_run_id)
print("Per-table source run IDs:", run_ids_by_table)
print("Validation Timestamp:", validation_timestamp)

# COMMAND ----------

# Add run information to every validation record

enriched_report_records = [
    (
        record[0],
        record[1],
        record[2],
        record[3],
        record[4],
        validation_run_id,
        run_ids_by_table[record[0]],
        validation_timestamp.replace(tzinfo=None)
    )
    for record in report_records
]

print("Enriched report records:", len(enriched_report_records))
print("Validation Run ID:", validation_run_id)

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

enriched_report_schema = StructType([
    StructField("table_name", StringType(), False),
    StructField("validation_type", StringType(), False),
    StructField("total_records", LongType(), False),
    StructField("failed_records", LongType(), False),
    StructField("status", StringType(), False),
    StructField("validation_run_id", StringType(), False),
    StructField("source_ingestion_run_id", StringType(), False),
    StructField("validation_timestamp", TimestampType(), False)
])

print("Enriched report schema created successfully!")

# COMMAND ----------

# Create enriched Bronze quality DataFrame

enriched_quality_df = spark.createDataFrame(
    enriched_report_records,
    schema=enriched_report_schema
)

print("Enriched DataFrame created successfully!")

print("Total records:", enriched_quality_df.count())

enriched_quality_df.printSchema()

display(enriched_quality_df.limit(5))

# COMMAND ----------

# ==========================================
# SAVE HISTORICAL BRONZE QUALITY REPORT
# ==========================================

target_table = "anvesh.default.bronze_quality_history"

if persist_reports:
    (
        enriched_quality_df.write
        .format("delta")
        .mode("append")
        .saveAsTable(target_table)
    )

    print("Historical quality report saved!")
    print("Target table:", target_table)

    print(
        "Total historical records:",
        spark.table(target_table).count()
    )
else:
    print("Historical report persistence disabled.")

# COMMAND ----------

if persist_reports:
    spark.sql("""
        SELECT
            validation_run_id,
            source_ingestion_run_id,
            validation_type,
            status,
            COUNT(*) AS total_checks,
            SUM(failed_records) AS total_failures
        FROM anvesh.default.bronze_quality_history
        GROUP BY
            validation_run_id,
            source_ingestion_run_id,
            validation_type,
            status
        ORDER BY validation_type
    """).show(truncate=False)
else:
    display(
        enriched_quality_df
        .groupBy("validation_type", "status")
        .count()
        .orderBy("validation_type", "status")
    )

# COMMAND ----------

if persist_reports:
    spark.sql("""
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT validation_run_id) AS validation_runs,
            COUNT(DISTINCT source_ingestion_run_id) AS ingestion_runs
        FROM anvesh.default.bronze_quality_history
    """).show()
else:
    print("Current in-memory validation rows:", enriched_quality_df.count())

# COMMAND ----------

if persist_reports:
    spark.sql("""
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT validation_run_id) AS validation_runs,
            COUNT(DISTINCT source_ingestion_run_id) AS ingestion_runs
        FROM anvesh.default.bronze_quality_history
    """).show()
else:
    print(
        "Current validation run IDs:",
        validation_run_id,
        run_ids_by_table
    )

# COMMAND ----------

# ==========================================
# DATA QUALITY FAILURE HANDLING
# ==========================================

def check_validation_status(validation_df):

    failed_count = (
        validation_df
        .filter("status = 'FAIL'")
        .count()
    )

    if failed_count > 0:
        raise RuntimeError(
            f"DATA QUALITY FAILED! "
            f"{failed_count} validation checks failed."
        )

    print("DATA QUALITY PASSED!")
    print("All validation checks are successful.")


check_validation_status(enriched_quality_df)

# COMMAND ----------

# Create a temporary failed validation record

from pyspark.sql.functions import lit

failed_test_df = (
    enriched_quality_df
    .limit(1)
    .withColumn("status", lit("FAIL"))
    .withColumn("failed_records", lit(5))
)

display(failed_test_df)

# COMMAND ----------

try:
    check_validation_status(failed_test_df)
except RuntimeError as expected_error:
    print("Expected simulated quality failure:", str(expected_error))
else:
    raise AssertionError(
        "Simulated failed validation unexpectedly passed."
    )

# COMMAND ----------

print("Original report status:")

enriched_quality_df.groupBy("status").count().show()

print("Temporary test status:")

failed_test_df.groupBy("status").count().show()

# COMMAND ----------

check_validation_status(
    enriched_quality_df
)

# COMMAND ----------

from pyspark.sql.functions import col, lit

failed_quality_report = (
    enriched_quality_df
    .limit(1)
    .withColumn("status", lit("FAIL"))
    .withColumn("failed_records", lit(5))
)

display(failed_quality_report)

# COMMAND ----------

from pyspark.sql.functions import col

def bronze_quality_gate(quality_df):

    failed_count = (
        quality_df
        .filter(col("status") != "PASS")
        .count()
    )

    if failed_count > 0:
        raise Exception(
            f"Pipeline blocked! "
            f"{failed_count} validation checks failed."
        )

    print("BRONZE QUALITY GATE: PASSED")
    print("Downstream processing is allowed.")

# COMMAND ----------

from pyspark.sql.functions import col

def bronze_quality_gate(quality_df):

    failed_count = (
        quality_df
        .filter(col("status") != "PASS")
        .count()
    )

    if failed_count > 0:
        raise Exception(
            f"Pipeline blocked! "
            f"{failed_count} validation checks failed."
        )

    print("BRONZE QUALITY GATE: PASSED")
    print("Downstream processing is allowed.")

print("Pipeline gate function defined successfully")

bronze_quality_gate(enriched_quality_df)
dbutils.notebook.exit(json.dumps({
    "status": "SUCCESS",
    "validation_run_id": validation_run_id,
    "total_checks": enriched_quality_df.count()
}))

# COMMAND ----------

