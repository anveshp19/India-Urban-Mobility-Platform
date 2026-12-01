"""Reusable Spark checks, imported lazily so local unit tests need no PySpark."""
from dataclasses import dataclass, field
from typing import Mapping

from .core import DEFAULT_QUALITY_POLICY, QualityPolicy, QualityReport


@dataclass(frozen=True)
class DatasetQualityConfig:
    required_columns: tuple[str, ...] = ()
    expected_types: Mapping[str, str] = field(default_factory=dict)
    non_null_columns: tuple[str, ...] = ()
    business_keys: tuple[str, ...] = ()
    coordinate_columns: tuple[str, ...] = ()
    date_columns: tuple[str, ...] = ()
    timestamp_columns: tuple[str, ...] = ()
    gtfs_service_time_columns: tuple[str, ...] = ()
    # column -> (reference DataFrame, reference key column)
    references: Mapping[str, tuple[object, str]] = field(default_factory=dict)
    allow_empty: bool = False


def evaluate_dataframe(dataframe, *, dataset_name: str, pipeline_run_id: str,
                       stage_execution_id: str | None, config: DatasetQualityConfig,
                       policy: QualityPolicy | None = None):
    """Run configured structural, GTFS, key and relationship checks.

    Checks return structured results and never mutate data. Spark execution
    errors are emitted as failed checks so callers can fail closed.
    """
    from pyspark.sql import functions as F

    report = QualityReport(pipeline_run_id, stage_execution_id, policy or DEFAULT_QUALITY_POLICY)
    columns = set(dataframe.columns)
    actual_schema = {field.name: field.dataType.simpleString().lower()
                     for field in dataframe.schema.fields}
    required_missing = sorted(set(config.required_columns) - columns)
    report.add(dataset_name, "schema_required_columns", expected=sorted(config.required_columns),
               actual=sorted(columns), passed=not required_missing,
               error_details=f"missing required columns {required_missing}" if required_missing else None)
    if required_missing:
        return report

    type_mismatches = {name: {"expected": expected.lower(), "actual": actual_schema.get(name)}
                       for name, expected in config.expected_types.items()
                       if actual_schema.get(name) != expected.lower()}
    report.add(dataset_name, "schema_data_types", expected=dict(config.expected_types),
               actual=actual_schema, passed=not type_mismatches,
               error_details=f"data type mismatches: {type_mismatches}" if type_mismatches else None)

    try:
        row_count = int(dataframe.count())
        report.add(dataset_name, "empty_dataset", expected=("> 0" if not config.allow_empty else "any"),
                   actual=row_count, passed=bool(row_count) or config.allow_empty,
                   error_details="dataset is empty" if not row_count and not config.allow_empty else None)

        for column in config.non_null_columns:
            null_count = int(dataframe.where(F.col(column).isNull()).count())
            report.add(dataset_name, f"null_constraint:{column}", expected=0,
                       actual=null_count, passed=null_count == 0,
                       error_details=f"{null_count} null values in {column}" if null_count else None)

        keys = config.business_keys
        if keys:
            duplicate_count = row_count - int(dataframe.select(*keys).distinct().count())
            report.add(dataset_name, "duplicate_business_key", expected=0,
                       actual=duplicate_count, passed=duplicate_count == 0,
                       error_details=f"{duplicate_count} duplicate key rows for {keys}" if duplicate_count else None)

        for column in config.coordinate_columns:
            lower, upper = (-90, 90) if column.casefold().endswith("lat") else (-180, 180)
            invalid = dataframe.where(F.col(column).isNull() | (F.col(column).cast("double") < lower) |
                                      (F.col(column).cast("double") > upper)).count()
            report.add(dataset_name, f"coordinate_range:{column}", expected=f"[{lower}, {upper}]",
                       actual=int(invalid), passed=invalid == 0,
                       error_details=f"{invalid} invalid coordinate values in {column}" if invalid else None)

        for column in config.date_columns:
            invalid = dataframe.where(F.col(column).isNotNull() &
                                      F.expr(f"try_cast(`{column}` AS DATE) IS NULL")).count()
            report.add(dataset_name, f"valid_date:{column}", expected="valid date or null",
                       actual=int(invalid), passed=invalid == 0,
                       error_details=f"{invalid} invalid dates in {column}" if invalid else None)
        for column in config.timestamp_columns:
            invalid = dataframe.where(F.col(column).isNotNull() &
                                      F.expr(f"try_cast(`{column}` AS TIMESTAMP) IS NULL")).count()
            report.add(dataset_name, f"valid_timestamp:{column}", expected="valid timestamp or null",
                       actual=int(invalid), passed=invalid == 0,
                       error_details=f"{invalid} invalid timestamps in {column}" if invalid else None)
        for column in config.gtfs_service_time_columns:
            invalid = dataframe.where(F.col(column).isNotNull() &
                ~F.col(column).cast("string").rlike(r"^\d+:[0-5]\d:[0-5]\d$")).count()
            report.add(dataset_name, f"valid_gtfs_service_time:{column}", expected="HH:MM:SS (hours may exceed 24)",
                       actual=int(invalid), passed=invalid == 0,
                       error_details=f"{invalid} invalid GTFS service times in {column}" if invalid else None)
        for column, (reference, reference_key) in config.references.items():
            orphans = dataframe.where(F.col(column).isNotNull()).join(
                reference.select(F.col(reference_key).alias("_reference_key")),
                F.col(column) == F.col("_reference_key"), "left_anti").count()
            report.add(dataset_name, f"referential_integrity:{column}", expected=0,
                       actual=int(orphans), passed=orphans == 0,
                       error_details=f"{orphans} orphan values in {column}" if orphans else None)
    except Exception as error:
        report.add(dataset_name, "quality_check_execution", expected="all configured checks completed",
                   actual="execution error", passed=False, error_details=str(error)[:4000])
    return report
