"""Run-scoped validation for the ten isolated Bronze staging tables."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Mapping

from ingestion.bronze.manifest import ManifestStore
from ingestion.bronze.staging_ingestion import (
    FEED_SPECS,
    INGESTION_METADATA_COLUMNS,
    FeedManifestRecord,
    _normalize_uuid,
    schema_fingerprint,
    validate_staging_destination,
)
from ingestion.quality import DEFAULT_QUALITY_POLICY, QualityPolicy, QualityReport, Severity


REQUIRED_FEEDS = frozenset(spec.logical_table for spec in FEED_SPECS)
UNIQUE_KEY_COLUMNS: Mapping[str, tuple[str, ...]] = {
    "bronze_stops": ("stop_id",),
    "bronze_routes": ("route_id",),
    "bronze_agency": ("agency_id",),
    "bronze_calendar": ("service_id",),
    "bronze_trips": ("trip_id",),
    "bronze_stop_times": ("trip_id", "stop_sequence"),
    "bronze_shapes": ("shape_id", "shape_pt_sequence"),
    "bronze_fare_attributes": ("fare_id",),
    # GTFS fare rules may legitimately have multiple rows for one fare_id.
    "bronze_fare_rules": (),
    "bronze_feed_info": (),
}


@dataclass(frozen=True)
class ValidationIssue:
    code: str
    dataset_name: str | None
    detail: str


@dataclass(frozen=True)
class FeedValidationResult:
    dataset_name: str
    attempt_id: str | None
    staging_table: str | None
    status: str
    row_count: int | None
    schema_fingerprint: str | None
    issues: tuple[ValidationIssue, ...]


@dataclass(frozen=True)
class StagingValidationResult:
    pipeline_run_id: str
    status: str
    selected_attempt_ids: Mapping[str, str]
    feeds: tuple[FeedValidationResult, ...]
    issues: tuple[ValidationIssue, ...]
    warnings: tuple[ValidationIssue, ...]
    quality_checks: tuple = ()


def _default_quality_check(dataframe, dataset_name: str) -> tuple[str, ...]:
    """Check null and duplicate natural keys where GTFS defines them."""

    from pyspark.sql.functions import col

    keys = UNIQUE_KEY_COLUMNS[dataset_name]
    issues = []
    for column_name in keys:
        if dataframe.filter(col(column_name).isNull()).limit(1).count():
            issues.append(f"null values found in key column {column_name}")
    if keys:
        duplicate_keys = (
            dataframe.groupBy(*keys)
            .count()
            .filter(col("count") > 1)
            .limit(1)
            .count()
        )
        if duplicate_keys:
            issues.append(f"duplicate natural key values found for {keys}")
    return tuple(issues)


def validate_staging_run(
    spark,
    manifest_store: ManifestStore,
    pipeline_run_id: str,
    *,
    selected_attempt_ids: Mapping[str, str] | None = None,
    expected_counts: Mapping[str, int] | None = None,
    quality_check: Callable[[object, str], tuple[str, ...]] = _default_quality_check,
    quality_policy: QualityPolicy | None = None,
    stage_execution_id: str | None = None,
) -> StagingValidationResult:
    """Validate only one run's manifest-selected staging tables.

    No active Bronze table name or fallback path is used. When retry attempts
    exist, callers must supply the exact selected attempt for each feed.
    """

    run_id = _normalize_uuid(pipeline_run_id, "pipeline_run_id")
    issues: list[ValidationIssue] = []
    warnings: list[ValidationIssue] = []
    feed_results: list[FeedValidationResult] = []
    selected: dict[str, str] = {}
    quality_report = QualityReport(run_id, stage_execution_id, quality_policy or DEFAULT_QUALITY_POLICY)

    if expected_counts is not None and set(expected_counts) != REQUIRED_FEEDS:
        issue = ValidationIssue(
            "INVALID_COUNT_PROFILE",
            None,
            "Expected-count profile must contain exactly the ten required feeds.",
        )
        return StagingValidationResult(run_id, "FAIL", selected, (), (issue,), ())
    if expected_counts is not None and any(
        not isinstance(value, int) or value < 0 for value in expected_counts.values()
    ):
        issue = ValidationIssue(
            "INVALID_COUNT_PROFILE",
            None,
            "Expected-count values must be non-negative integers.",
        )
        return StagingValidationResult(run_id, "FAIL", selected, (), (issue,), ())

    try:
        records = tuple(manifest_store.get_run_records(run_id))
    except Exception as error:
        issue = ValidationIssue("MANIFEST_READ_FAILED", None, str(error))
        return StagingValidationResult(run_id, "FAIL", selected, (), (issue,), ())

    if not records:
        issue = ValidationIssue("MANIFEST_EMPTY", None, "No ingestion records exist for this run.")
        return StagingValidationResult(run_id, "FAIL", selected, (), (issue,), ())

    by_dataset: dict[str, list[FeedManifestRecord]] = {}
    seen_attempt_ids: set[str] = set()
    pipeline_names: set[str] = set()
    for record in records:
        if record.pipeline_run_id != run_id:
            issues.append(
                ValidationIssue(
                    "RUN_ID_MISMATCH",
                    record.logical_table,
                    f"Manifest row belongs to {record.pipeline_run_id}, requested {run_id}.",
                )
            )
            continue
        try:
            normalized_attempt_id = _normalize_uuid(record.attempt_id, "attempt_id")
        except ValueError as error:
            issues.append(
                ValidationIssue("INVALID_ATTEMPT_ID", record.logical_table, str(error))
            )
            continue
        if normalized_attempt_id in seen_attempt_ids:
            issues.append(
                ValidationIssue(
                    "DUPLICATE_ATTEMPT_ID", record.logical_table,
                    f"Attempt ID {normalized_attempt_id} appears more than once.",
                )
            )
        seen_attempt_ids.add(normalized_attempt_id)
        if not record.pipeline_name.strip():
            issues.append(
                ValidationIssue("EMPTY_PIPELINE_NAME", record.logical_table, "pipeline_name is empty.")
            )
        pipeline_names.add(record.pipeline_name)
        if record.status not in {"STARTED", "SUCCESS", "FAILED"}:
            issues.append(
                ValidationIssue(
                    "INVALID_INGESTION_STATUS", record.logical_table,
                    f"Unsupported status {record.status!r}.",
                )
            )
        spec = next(
            (item for item in FEED_SPECS if item.logical_table == record.logical_table),
            None,
        )
        if spec is not None and record.source_file != spec.source_file:
            issues.append(
                ValidationIssue(
                    "SOURCE_FILE_MISMATCH", record.logical_table,
                    f"Expected {spec.source_file}, received {record.source_file}.",
                )
            )
        by_dataset.setdefault(record.logical_table, []).append(record)

    if len(pipeline_names) > 1:
        issues.append(
            ValidationIssue("PIPELINE_NAME_MISMATCH", None, "Manifest rows mix pipeline names.")
        )

    unknown = set(by_dataset) - REQUIRED_FEEDS
    for dataset in sorted(unknown):
        issues.append(ValidationIssue("UNKNOWN_FEED", dataset, "Feed is not allowlisted."))
    missing = REQUIRED_FEEDS - set(by_dataset)
    for dataset in sorted(missing):
        issues.append(ValidationIssue("MISSING_FEED", dataset, "No manifest attempt exists."))

    if selected_attempt_ids is None:
        for dataset, attempts in by_dataset.items():
            if len(attempts) != 1:
                issues.append(
                    ValidationIssue(
                        "AMBIGUOUS_ATTEMPTS",
                        dataset,
                        "An explicit successful attempt selection is required for retries.",
                    )
                )
            elif attempts[0].status == "SUCCESS":
                selected[dataset] = attempts[0].attempt_id
    else:
        if set(selected_attempt_ids) != REQUIRED_FEEDS:
            issues.append(
                ValidationIssue(
                    "INVALID_SELECTION_SET",
                    None,
                    "Selection must contain exactly the ten required logical feeds.",
                )
            )
        else:
            for dataset, attempt_id in selected_attempt_ids.items():
                try:
                    selected[dataset] = _normalize_uuid(
                        attempt_id, f"selected attempt for {dataset}"
                    )
                except ValueError as error:
                    issues.append(
                        ValidationIssue("INVALID_SELECTION", dataset, str(error))
                    )

    if len(set(selected.values())) != len(selected):
        issues.append(
            ValidationIssue("DUPLICATE_ATTEMPT_SELECTION", None, "Attempt IDs must be unique.")
        )

    for dataset in sorted(REQUIRED_FEEDS):
        dataset_issues: list[ValidationIssue] = []
        attempts = by_dataset.get(dataset, [])
        attempt_id = selected.get(dataset)
        selected_record = next(
            (record for record in attempts if record.attempt_id == attempt_id), None
        ) if attempt_id else None

        for attempt in attempts:
            if attempt.status in {"FAILED", "STARTED"} and attempt.attempt_id != attempt_id:
                warnings.append(
                    ValidationIssue(
                        "UNSELECTED_ATTEMPT",
                        dataset,
                        f"Unselected attempt {attempt.attempt_id} status={attempt.status}.",
                    )
                )

        if selected_record is None:
            dataset_issues.append(
                ValidationIssue(
                    "SELECTED_ATTEMPT_MISSING",
                    dataset,
                    "No manifest attempt matches the selected attempt ID.",
                )
            )
        elif selected_record.status != "SUCCESS":
            dataset_issues.append(
                ValidationIssue(
                    "FEED_NOT_SUCCESSFUL",
                    dataset,
                    f"Selected ingestion status is {selected_record.status}.",
                )
            )
        else:
            try:
                validate_staging_destination(
                    selected_record.staging_table,
                    run_id,
                    selected_record.attempt_id,
                    dataset,
                )
                if not spark.catalog.tableExists(selected_record.staging_table):
                    raise LookupError(
                        f"Staging table is absent or inaccessible: {selected_record.staging_table}"
                    )
                dataframe = spark.table(selected_record.staging_table)
                actual_columns = {field.name for field in dataframe.schema.fields}
                spec = next(spec for spec in FEED_SPECS if spec.logical_table == dataset)
                required_columns = set(spec.schema_contract.required_columns) | set(
                    INGESTION_METADATA_COLUMNS
                )
                missing_columns = sorted(required_columns - actual_columns)
                if missing_columns:
                    dataset_issues.append(
                        ValidationIssue(
                            "MISSING_COLUMNS",
                            dataset,
                            f"Missing required staging columns: {missing_columns}.",
                        )
                    )

                actual_count = int(dataframe.count())
                quality_report.add(dataset, "empty_dataset", expected="> 0", actual=actual_count,
                                   passed=actual_count > 0,
                                   severity=Severity.WARNING,
                                   error_details=None if actual_count else "Staging dataset is empty.")
                quality_report.add(dataset, "manifest_row_count", expected=selected_record.record_count,
                                   actual=actual_count, passed=actual_count == selected_record.record_count,
                                   error_details=None if actual_count == selected_record.record_count else
                                   "Observed rows differ from the selected manifest row count.")
                if actual_count < 0 or actual_count != selected_record.record_count:
                    dataset_issues.append(
                        ValidationIssue(
                            "ROW_COUNT_MISMATCH",
                            dataset,
                            f"Manifest={selected_record.record_count}, staged={actual_count}.",
                        )
                    )
                if expected_counts is not None:
                    expected = expected_counts.get(dataset)
                    if expected is None or actual_count != expected:
                        dataset_issues.append(
                            ValidationIssue(
                                "PROFILE_COUNT_MISMATCH",
                                dataset,
                                f"Expected profile count={expected}, staged={actual_count}.",
                            )
                        )
                actual_fingerprint = schema_fingerprint(dataframe)
                quality_report.add(dataset, "schema_fingerprint", expected=selected_record.schema_fingerprint,
                                   actual=actual_fingerprint, passed=actual_fingerprint == selected_record.schema_fingerprint,
                                   error_details=None if actual_fingerprint == selected_record.schema_fingerprint else
                                   "Staged schema differs from the manifest schema fingerprint.")
                if actual_fingerprint != selected_record.schema_fingerprint:
                    dataset_issues.append(
                        ValidationIssue(
                            "SCHEMA_FINGERPRINT_MISMATCH",
                            dataset,
                            "Staged table fingerprint differs from its manifest record.",
                        )
                    )
                try:
                    for detail in quality_check(dataframe, dataset):
                        check_name = ("null_constraint" if "null" in detail.casefold() else
                                      "duplicate_business_key" if "duplicate" in detail.casefold() else
                                      "bronze_data_quality")
                        result = quality_report.add(dataset, check_name, expected="no violations",
                            actual=detail, passed=False, error_details=detail)
                        if quality_report.policy.blocks(result):
                            dataset_issues.append(ValidationIssue("DATA_QUALITY", dataset, detail))
                        else:
                            warnings.append(ValidationIssue("DATA_QUALITY_WARNING", dataset, detail))
                except Exception as error:
                    dataset_issues.append(
                        ValidationIssue("DATA_QUALITY_CHECK_FAILED", dataset, str(error))
                    )
            except Exception as error:
                dataset_issues.append(
                    ValidationIssue("STAGING_TABLE_CHECK_FAILED", dataset, str(error))
                )

        issues.extend(dataset_issues)
        feed_results.append(
            FeedValidationResult(
                dataset_name=dataset,
                attempt_id=attempt_id,
                staging_table=selected_record.staging_table if selected_record else None,
                status="PASS" if not dataset_issues else "FAIL",
                row_count=selected_record.record_count if selected_record else None,
                schema_fingerprint=(
                    selected_record.schema_fingerprint if selected_record else None
                ),
                issues=tuple(dataset_issues),
            )
        )

    return StagingValidationResult(
        pipeline_run_id=run_id,
        status="PASS" if not issues else "FAIL",
        selected_attempt_ids=selected,
        feeds=tuple(feed_results),
        issues=tuple(issues),
        warnings=tuple(warnings),
        quality_checks=tuple(quality_report.results),
    )
