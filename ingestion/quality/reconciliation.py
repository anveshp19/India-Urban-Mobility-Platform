"""Count-based cross-layer reconciliation with explicit transform semantics."""
from __future__ import annotations
from dataclasses import dataclass

from .core import DEFAULT_QUALITY_POLICY, QualityPolicy, QualityReport, Severity


@dataclass(frozen=True)
class DatasetReconciliation:
    dataset_name: str
    source_count: int
    input_count: int
    valid_count: int
    rejected_count: int
    duplicate_count: int
    missing_count: int
    status: str
    quality_checks: tuple


def reconcile_bronze_silver(*, pipeline_run_id, stage_execution_id, dataset_name,
                            bronze_count, silver_input_count, valid_count,
                            rejected_count, duplicate_count=0,
                            policy: QualityPolicy | None = None):
    report = QualityReport(pipeline_run_id, stage_execution_id, policy or DEFAULT_QUALITY_POLICY)
    b, i, v, r, d = map(int, (bronze_count, silver_input_count, valid_count, rejected_count, duplicate_count))
    missing = max(0, b - v - r)
    report.add(dataset_name, "bronze_silver_source_count", expected=b, actual=i,
               passed=b == i, error_details=None if b == i else "Silver input differs from manifest-selected Bronze row count.")
    report.add(dataset_name, "bronze_silver_row_accounting", expected=i, actual=v + r,
               passed=i == v + r, rejected_row_count=r,
               error_details=None if i == v + r else "Valid plus rejected Silver rows do not account for the input.")
    report.add(dataset_name, "bronze_silver_duplicate_accounting", expected=f"0 <= duplicates <= rejected ({r})",
               actual=d, passed=0 <= d <= r, rejected_row_count=d,
               error_details=None if 0 <= d <= r else "Duplicate rows must be included among rejected rows.")
    report.add(dataset_name, "bronze_silver_missing_records", expected=0, actual=missing,
               passed=missing == 0, rejected_row_count=r,
               error_details=None if missing == 0 else "Input rows are neither accepted nor explicitly rejected.")
    return DatasetReconciliation(dataset_name, b, i, v, r, d, missing,
                                 "PASS" if report.passed else "FAIL", tuple(report.results))


def reconcile_silver_gold(*, pipeline_run_id, stage_execution_id, dataset_name,
                          input_count, output_count, rejected_count=0,
                          relationship="aggregate", source_key_missing=0,
                          output_key_extra=0, policy: QualityPolicy | None = None):
    """One-to-one products conserve rows; aggregates report reduction without false loss."""
    report = QualityReport(pipeline_run_id, stage_execution_id, policy or DEFAULT_QUALITY_POLICY)
    inputs, outputs, rejected = map(int, (input_count, output_count, rejected_count))
    if relationship == "one_to_one":
        expected = inputs - rejected
        report.add(dataset_name, "silver_gold_row_conservation", expected=expected,
                   actual=outputs, passed=outputs == expected, rejected_row_count=rejected,
                   error_details=None if outputs == expected else "One-to-one Gold output count is not reconciled.")
    elif relationship == "aggregate":
        report.add(dataset_name, "legitimate_aggregation", expected="documented aggregate; count need not equal source",
                   actual={"input_count": inputs, "output_count": outputs}, passed=True,
                   severity=Severity.INFO)
    else:
        report.add(dataset_name, "silver_gold_relationship", expected={"one_to_one", "aggregate"},
                   actual=relationship, passed=False, error_details="Unknown reconciliation relationship.")
    report.add(dataset_name, "silver_gold_missing_keys", expected=0, actual=int(source_key_missing),
               passed=int(source_key_missing) == 0, rejected_row_count=rejected,
               error_details=None if source_key_missing == 0 else "Expected source business keys are missing from Gold.")
    report.add(dataset_name, "silver_gold_unexpected_keys", expected=0, actual=int(output_key_extra),
               passed=int(output_key_extra) == 0,
               error_details=None if output_key_extra == 0 else "Gold contains keys outside the reconciled source set.")
    return tuple(report.results)
