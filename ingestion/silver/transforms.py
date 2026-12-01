"""GTFS normalization and Spark transformation helpers for the Silver layer.

Rules here are intentionally limited to GTFS identifiers, documented value
formats, and types. Invalid rows are returned with reasons; callers quarantine
them instead of dropping them silently.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from typing import Iterable, Mapping

from ingestion.bronze.staging_ingestion import FEED_BY_TABLE, FEED_SPECS


SILVER_CATALOG = "anvesh"
SILVER_SCHEMA = "silver"
SILVER_NAMESPACE = f"{SILVER_CATALOG}.{SILVER_SCHEMA}"
DATASET_NAMES = tuple(spec.logical_table.removeprefix("bronze_") for spec in FEED_SPECS)
SILVER_TABLES = {
    dataset: f"{SILVER_NAMESPACE}.silver_{dataset}" for dataset in DATASET_NAMES
}
QUARANTINE_TABLES = {
    dataset: f"{SILVER_NAMESPACE}.silver_quarantine_{dataset}"
    for dataset in DATASET_NAMES
}
METRICS_TABLE = f"{SILVER_NAMESPACE}.silver_processing_metrics"
ALLOWED_SILVER_OUTPUTS = frozenset(
    set(SILVER_TABLES.values()) | set(QUARANTINE_TABLES.values()) | {METRICS_TABLE}
)

BUSINESS_KEYS: Mapping[str, tuple[str, ...]] = {
    "stops": ("stop_id",),
    "routes": ("route_id",),
    # agency_id can be blank for a single-agency feed; such rows use content identity.
    "agency": ("agency_id",),
    "calendar": ("service_id",),
    "trips": ("trip_id",),
    "stop_times": ("trip_id", "stop_sequence"),
    "shapes": ("shape_id", "shape_pt_sequence"),
    "fare_attributes": ("fare_id",),
    # fare_rules and feed_info have no single unambiguous key in this project scope.
    "fare_rules": (),
    "feed_info": (),
}

REQUIRED_NON_NULL: Mapping[str, tuple[str, ...]] = {
    "stops": ("stop_id", "stop_lat", "stop_lon"),
    "routes": ("route_id", "route_type"),
    "agency": ("agency_name", "agency_url", "agency_timezone"),
    "calendar": ("service_id", "monday", "tuesday", "wednesday", "thursday", "friday"),
    "trips": ("trip_id", "route_id", "service_id"),
    "stop_times": ("trip_id", "stop_id", "stop_sequence"),
    "shapes": ("shape_id", "shape_pt_sequence", "shape_pt_lat", "shape_pt_lon"),
    "fare_attributes": ("fare_id", "price", "currency_type", "payment_method", "transfers"),
    "fare_rules": ("fare_id",),
    "feed_info": ("feed_publisher_name", "feed_publisher_url", "feed_lang"),
}

INTEGER_FIELDS = frozenset({
    "route_type", "route_sort_order", "location_type", "wheelchair_boarding",
    "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
    "direction_id", "stop_sequence", "shape_pt_sequence", "payment_method",
    "transfers", "transfer_duration", "wheelchair_accessible", "bikes_allowed",
    "pickup_type", "drop_off_type", "timepoint", "continuous_pickup",
    "continuous_drop_off",
})
FLOAT_FIELDS = frozenset({
    "stop_lat", "stop_lon", "shape_pt_lat", "shape_pt_lon", "shape_dist_traveled", "price",
})
STRING_FIELDS = frozenset({
    "stop_id", "stop_code", "stop_name", "stop_desc", "stop_url",
    "parent_station", "stop_timezone", "platform_code", "zone_id", "agency_id",
    "agency_name", "agency_url", "agency_timezone", "agency_lang", "agency_phone",
    "agency_fare_url", "route_id", "route_short_name", "route_long_name", "route_desc",
    "route_url", "route_color", "route_text_color", "service_id", "trip_id", "shape_id",
    "block_id", "headsign", "trip_headsign", "trip_short_name",
    "arrival_time", "departure_time", "currency_type", "fare_id", "origin_id",
    "destination_id", "contains_id", "feed_publisher_name", "feed_publisher_url",
    "feed_lang", "feed_version",
})
DATE_FIELDS = frozenset({"start_date", "end_date", "feed_start_date", "feed_end_date"})
TIME_FIELDS = {"arrival_time": "arrival_time_seconds", "departure_time": "departure_time_seconds"}
LINEAGE_FIELDS = frozenset({
    "_source_file", "_source_system", "_ingestion_run_id", "_ingestion_timestamp",
    "_silver_source_pipeline_run_id", "_silver_processed_at", "_silver_merge_key",
})


class SilverValidationError(ValueError):
    """Raised when a Silver input violates a structural contract."""


def validate_silver_destination(table_name: str) -> str:
    """Allow writes only to the explicitly enumerated Silver targets."""

    if table_name not in ALLOWED_SILVER_OUTPUTS:
        raise SilverValidationError(f"Refusing non-allowlisted Silver destination {table_name!r}.")
    return table_name


@dataclass(frozen=True)
class RecordTransform:
    record: Mapping[str, object]
    rejection_reasons: tuple[str, ...]


@dataclass(frozen=True)
class DatasetBatch:
    accepted: tuple[Mapping[str, object], ...]
    rejected: tuple[Mapping[str, object], ...]
    input_count: int
    exact_duplicates: int
    conflicting_duplicate_groups: int


def normalize_column_name(name: str) -> str:
    """Normalize GTFS headers while retaining underscore metadata names."""

    value = str(name).strip().lower()
    value = re.sub(r"[\s-]+", "_", value)
    value = re.sub(r"[^a-z0-9_]+", "", value)
    value = re.sub(r"_+", "_", value).rstrip("_")
    if not value:
        raise SilverValidationError(f"Column name {name!r} normalizes to empty.")
    return value


def normalize_column_names(names: Iterable[str]) -> tuple[str, ...]:
    normalized = tuple(normalize_column_name(name) for name in names)
    if len(set(normalized)) != len(normalized):
        raise SilverValidationError("Column names collide after standardization.")
    return normalized


def parse_gtfs_time(value: object) -> int | None:
    """Convert GTFS HH:MM:SS to seconds without wrapping hours at 24."""

    if value is None or str(value).strip() == "":
        return None
    match = re.fullmatch(r"(\d+):([0-5]\d):([0-5]\d)", str(value).strip())
    if match is None:
        raise ValueError(f"Invalid GTFS time {value!r}; expected HH:MM:SS.")
    hours, minutes, seconds = (int(part) for part in match.groups())
    total_seconds = hours * 3600 + minutes * 60 + seconds
    if total_seconds > 9_223_372_036_854_775_807:
        raise ValueError("GTFS time is too large to represent as BIGINT seconds.")
    return total_seconds


def _clean_value(value: object) -> object:
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned if cleaned else None
    return value


def _json_value(value: object) -> object:
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if hasattr(value, "as_tuple") and value.__class__.__name__ == "Decimal":
        return str(value)
    return value


def _canonical_payload(record: Mapping[str, object]) -> str:
    body = {
        key: _json_value(value)
        for key, value in sorted(record.items())
        if key not in LINEAGE_FIELDS
    }
    return json.dumps(body, sort_keys=True, separators=(",", ":"), default=str)


def _cast_integer(value: object, field_name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{field_name} must be an integer, not boolean.")
    text = str(value).strip()
    if not re.fullmatch(r"[+-]?\d+", text):
        raise ValueError(f"{field_name} is not an integer: {value!r}.")
    parsed = int(text)
    if not -2_147_483_648 <= parsed <= 2_147_483_647:
        raise ValueError(f"{field_name} is outside the Spark INTEGER range.")
    return parsed


def _cast_float(value: object, field_name: str) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{field_name} is not numeric: {value!r}.") from error
    if not math.isfinite(parsed):
        raise ValueError(f"{field_name} must be finite: {value!r}.")
    return parsed


def transform_record(dataset: str, values: Mapping[str, object]) -> RecordTransform:
    """Normalize one record, parse known types, and return every row-level issue."""

    if dataset not in DATASET_NAMES:
        raise SilverValidationError(f"Unknown Silver dataset: {dataset!r}.")
    names = normalize_column_names(values.keys())
    record = {
        normalized: _clean_value(value)
        for normalized, value in zip(names, values.values())
    }
    original_record = dict(record)
    reasons: list[str] = []

    contract = FEED_BY_TABLE[f"bronze_{dataset}"].schema_contract
    missing_columns = sorted(set(contract.required_columns) - set(record))
    if missing_columns:
        reasons.append(f"MISSING_REQUIRED_COLUMNS:{','.join(missing_columns)}")

    for field_name in STRING_FIELDS.intersection(record):
        if record[field_name] is not None:
            record[field_name] = str(record[field_name])

    for field_name in INTEGER_FIELDS.intersection(record):
        value = record[field_name]
        if value is not None:
            try:
                record[field_name] = _cast_integer(value, field_name)
            except ValueError as error:
                reasons.append(f"INVALID_INTEGER:{field_name}:{error}")
                record[field_name] = None

    for field_name in FLOAT_FIELDS.intersection(record):
        value = record[field_name]
        if value is not None:
            try:
                record[field_name] = _cast_float(value, field_name)
            except ValueError as error:
                reasons.append(f"INVALID_NUMBER:{field_name}:{error}")
                record[field_name] = None

    for field_name in DATE_FIELDS.intersection(record):
        value = record[field_name]
        if value is not None:
            try:
                if isinstance(value, datetime):
                    record[field_name] = value.date()
                elif isinstance(value, date):
                    record[field_name] = value
                elif re.fullmatch(r"\d{8}", str(value)):
                    record[field_name] = datetime.strptime(str(value), "%Y%m%d").date()
                else:
                    raise ValueError("expected YYYYMMDD")
            except ValueError as error:
                reasons.append(f"INVALID_DATE:{field_name}:{error}")
                record[field_name] = None

    for field_name, seconds_name in TIME_FIELDS.items():
        if field_name in record:
            try:
                record[seconds_name] = parse_gtfs_time(record[field_name])
            except ValueError as error:
                reasons.append(f"INVALID_TIME:{field_name}:{error}")
                record[seconds_name] = None

    for field_name in REQUIRED_NON_NULL[dataset]:
        if field_name in record and record[field_name] is None:
            reasons.append(f"NULL_REQUIRED:{field_name}")

    if dataset == "calendar":
        # Validate optional calendar endpoints only when the source provides them.
        for field_name in ("start_date", "end_date"):
            if field_name in record and record[field_name] is None:
                reasons.append(f"NULL_REQUIRED:{field_name}")
        for field_name in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"):
            if field_name in record and record[field_name] is not None and record[field_name] not in (0, 1):
                reasons.append(f"INVALID_CALENDAR_FLAG:{field_name}")

    for field_name, lower, upper in (
        ("stop_lat", -90.0, 90.0), ("shape_pt_lat", -90.0, 90.0),
        ("stop_lon", -180.0, 180.0), ("shape_pt_lon", -180.0, 180.0),
    ):
        value = record.get(field_name)
        if value is not None and isinstance(value, (int, float)) and not lower <= value <= upper:
            reasons.append(f"OUT_OF_RANGE:{field_name}")

    for field_name in ("stop_sequence", "shape_pt_sequence"):
        value = record.get(field_name)
        if value is not None and isinstance(value, int) and value < 0:
            reasons.append(f"NEGATIVE_SEQUENCE:{field_name}")

    if dataset == "stop_times":
        has_arrival = record.get("arrival_time") is not None
        has_departure = record.get("departure_time") is not None
        if not has_arrival and not has_departure:
            reasons.append("MISSING_STOP_TIME_VALUE")

    unique_reasons = tuple(dict.fromkeys(reasons))
    if unique_reasons:
        record["_silver_original_values"] = json.dumps(
            {key: _json_value(value) for key, value in original_record.items()},
            sort_keys=True,
            default=str,
        )
    return RecordTransform(record, unique_reasons)


def referential_rejection_reasons(
    dataset: str,
    record: Mapping[str, object],
    references: Mapping[str, set[object]],
) -> tuple[str, ...]:
    """Check GTFS relationships supported by the ten-feed project scope.

    calendar_dates.txt is not among the ten inputs. A trip service_id absent
    from calendar.txt is therefore measured as unresolved, not rejected: the
    service may legitimately be defined only by calendar_dates.txt.
    """

    checks = {
        "stops": (("parent_station", "stop_ids", "UNKNOWN_PARENT_STATION"),),
        "routes": (("agency_id", "agency_ids", "UNKNOWN_AGENCY"),),
        "trips": (("route_id", "route_ids", "UNKNOWN_ROUTE"), ("shape_id", "shape_ids", "UNKNOWN_SHAPE")),
        "stop_times": (("trip_id", "trip_ids", "UNKNOWN_TRIP"), ("stop_id", "stop_ids", "UNKNOWN_STOP")),
        "fare_rules": (("fare_id", "fare_ids", "UNKNOWN_FARE"), ("route_id", "route_ids", "UNKNOWN_FARE_ROUTE")),
    }.get(dataset, ())
    reasons = []
    for field_name, ref_name, reason in checks:
        value = record.get(field_name)
        if value is not None and value not in references.get(ref_name, set()):
            reasons.append(reason)
    return tuple(reasons)


def _dedupe_key(dataset: str, record: Mapping[str, object]) -> tuple[object, ...]:
    keys = BUSINESS_KEYS[dataset]
    if keys and all(record.get(name) is not None for name in keys):
        return tuple(record[name] for name in keys)
    digest = hashlib.sha256(_canonical_payload(record).encode("utf-8")).hexdigest()
    return ("content", digest)


def transform_records(
    dataset: str,
    rows: Iterable[Mapping[str, object]],
    references: Mapping[str, set[object]] | None = None,
) -> DatasetBatch:
    """Local deterministic counterpart used by tests and small-file tooling."""

    input_rows = list(rows)
    transformed = [transform_record(dataset, row) for row in input_rows]
    grouped: dict[tuple[object, ...], list[RecordTransform]] = defaultdict(list)
    rejected: list[dict[str, object]] = []
    accepted: list[Mapping[str, object]] = []
    for item in transformed:
        if item.rejection_reasons:
            rejected.append({**item.record, "rejection_reason": ";".join(item.rejection_reasons)})
        else:
            grouped[_dedupe_key(dataset, item.record)].append(item)

    exact_duplicates = 0
    conflict_groups = 0
    for group in grouped.values():
        if len(group) == 1:
            survivors = group
        else:
            payloads = {_canonical_payload(item.record) for item in group}
            if len(payloads) > 1 and BUSINESS_KEYS[dataset]:
                conflict_groups += 1
                rejected.extend(
                    {**item.record, "rejection_reason": "CONFLICTING_DUPLICATE_KEY"}
                    for item in group
                )
                continue
            exact_duplicates += len(group) - 1
            survivors = group[:1]
            rejected.extend(
                {**item.record, "rejection_reason": "EXACT_DUPLICATE_RECORD"}
                for item in group[1:]
            )

        for item in survivors:
            reasons = referential_rejection_reasons(dataset, item.record, references or {})
            if reasons:
                rejected.append({**item.record, "rejection_reason": ";".join(reasons)})
            else:
                accepted.append(item.record)

    return DatasetBatch(
        tuple(accepted), tuple(rejected), len(input_rows), exact_duplicates, conflict_groups
    )


def transform_spark_dataframe(spark, dataset: str, dataframe, references=None):
    """Distributed Spark transformation returning (accepted, quarantined, stats).

    Row normalization runs in Spark partitions. Only reference identifiers are
    collected by the pipeline; source records remain distributed. Exact
    duplicates are quarantined after one deterministic representative is kept.
    """

    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        DateType, DoubleType, IntegerType, LongType, StringType, StructField,
        StructType,
    )

    if dataset not in DATASET_NAMES:
        raise SilverValidationError(f"Unknown Silver dataset: {dataset!r}.")
    original_names = tuple(dataframe.columns)
    normalized_names = normalize_column_names(original_names)
    reserved_columns = {
        "_silver_original_values", "_silver_payload_hash", "_silver_merge_key",
        "_silver_source_pipeline_run_id", "_silver_processed_at",
        "_dq_rejection_reason", "rejection_reason", "_quarantine_id",
    }
    collisions = sorted(reserved_columns.intersection(normalized_names))
    if collisions:
        raise SilverValidationError(f"Input uses reserved Silver columns: {collisions}.")
    source_fields = dict(zip(normalized_names, dataframe.schema.fields))
    spec = FEED_BY_TABLE[f"bronze_{dataset}"]
    missing = sorted(set(spec.schema_contract.required_columns) - set(normalized_names))
    if missing:
        raise SilverValidationError(f"{dataset} missing required columns: {missing}")

    normalized = dataframe.toDF(*normalized_names)
    output_names = list(normalized_names)
    for name in TIME_FIELDS.values():
        if name not in output_names and any(source in output_names for source in TIME_FIELDS):
            output_names.append(name)
    output_names.append("_silver_original_values")

    fields = []
    for name in output_names:
        if name in STRING_FIELDS or name == "_silver_original_values":
            data_type = StringType()
        elif name in INTEGER_FIELDS:
            data_type = IntegerType()
        elif name in FLOAT_FIELDS:
            data_type = DoubleType()
        elif name in DATE_FIELDS:
            data_type = DateType()
        elif name in TIME_FIELDS.values():
            data_type = LongType()
        else:
            source_field = source_fields.get(name)
            data_type = source_field.dataType if source_field is not None else StringType()
        fields.append(StructField(name, data_type, True))
    result_schema = StructType(fields + [StructField("_dq_rejection_reason", StringType(), True)])

    input_struct = F.struct(*[F.col(name) for name in normalized_names])

    def apply_record(spark_row):
        result = transform_record(dataset, spark_row.asDict(recursive=True))
        values = [result.record.get(name) for name in output_names]
        return tuple(values + [";".join(result.rejection_reasons) or None])

    transform_udf = F.udf(apply_record, result_schema)
    staged = normalized.withColumn("_silver_transform", transform_udf(input_struct)).select(
        "_silver_transform.*"
    )
    invalid = staged.filter(F.col("_dq_rejection_reason").isNotNull())
    valid = staged.filter(F.col("_dq_rejection_reason").isNull()).drop("_dq_rejection_reason")

    payload_columns = [name for name in output_names if name not in LINEAGE_FIELDS]
    valid = valid.withColumn(
        "_silver_payload_hash",
        F.sha2(F.to_json(F.struct(*[F.col(name) for name in payload_columns]), options={"ignoreNullFields": "false"}), 256),
    )
    business_keys = BUSINESS_KEYS[dataset]
    if business_keys:
        key_payload = F.to_json(F.struct(*[F.col(name) for name in business_keys]), options={"ignoreNullFields": "false"})
        valid = valid.withColumn("_silver_merge_key", F.when(
            F.expr(" AND ".join(f"`{name}` IS NOT NULL" for name in business_keys)),
            F.sha2(key_payload, 256),
        ).otherwise(F.col("_silver_payload_hash")))
    else:
        valid = valid.withColumn("_silver_merge_key", F.col("_silver_payload_hash"))

    duplicate_groups = valid.groupBy("_silver_merge_key").agg(
        F.count(F.lit(1)).alias("_key_count"),
        F.countDistinct("_silver_payload_hash").alias("_payload_count"),
    )
    conflicts = duplicate_groups.filter(F.col("_payload_count") > 1).select("_silver_merge_key")
    conflict_rows = valid.join(conflicts, "_silver_merge_key", "inner").withColumn(
        "_dq_rejection_reason", F.lit("CONFLICTING_DUPLICATE_KEY")
    )
    valid_without_conflicts = valid.join(conflicts, "_silver_merge_key", "left_anti")
    window = Window.partitionBy("_silver_merge_key").orderBy(F.col("_silver_payload_hash"))
    ranked = valid_without_conflicts.withColumn("_duplicate_rank", F.row_number().over(window))
    duplicate_rows = ranked.filter(F.col("_duplicate_rank") > 1).withColumn(
        "_dq_rejection_reason", F.lit("EXACT_DUPLICATE_RECORD")
    )
    accepted = ranked.filter(F.col("_duplicate_rank") == 1).drop("_duplicate_rank")
    quarantined = invalid.unionByName(conflict_rows, allowMissingColumns=True).unionByName(
        duplicate_rows, allowMissingColumns=True
    )

    reference_sets = references or {}
    accepted_names = accepted.columns

    def apply_relationships(spark_row):
        return list(
            referential_rejection_reasons(
                dataset,
                spark_row.asDict(recursive=True),
                reference_sets,
            )
        )

    relationship_udf = F.udf(apply_relationships, "array<string>")
    relation_checked = (
        accepted
        .withColumn("_relationship_errors", relationship_udf(F.struct(*[F.col(name) for name in accepted_names])))
        .withColumn(
            "_dq_rejection_reason",
            F.when(F.size(F.col("_relationship_errors")) > 0, F.concat_ws(";", F.col("_relationship_errors"))),
        )
        .drop("_relationship_errors")
    )
    relation_rejected = relation_checked.filter(F.col("_dq_rejection_reason").isNotNull())
    relation_accepted = relation_checked.filter(F.col("_dq_rejection_reason").isNull()).drop("_dq_rejection_reason")
    quarantined = quarantined.unionByName(relation_rejected, allowMissingColumns=True)
    metrics = {
        "input_count": int(dataframe.count()),
        "output_count": int(relation_accepted.count()),
        "rejected_count": int(quarantined.count()),
        "duplicate_count": int(quarantined.filter(
            F.col("_dq_rejection_reason").contains("EXACT_DUPLICATE_RECORD") |
            F.col("_dq_rejection_reason").contains("CONFLICTING_DUPLICATE_KEY")
        ).count()),
        "unresolved_calendar_service_count": 0,
    }
    if dataset == "trips" and "service_id" in names and reference_sets.get("service_ids") is not None:
        service_ids = reference_sets["service_ids"]
        metrics["unresolved_calendar_service_count"] = int(
            relation_accepted.filter(~F.col("service_id").isin(list(service_ids))).count()
        )
    accepted = relation_accepted.drop("_silver_payload_hash", "_silver_original_values")
    quarantined = quarantined.drop("_silver_payload_hash", "_duplicate_rank")
    return accepted, quarantined, metrics
