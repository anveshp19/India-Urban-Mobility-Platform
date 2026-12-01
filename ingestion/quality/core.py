"""Shared quality policy and structured check results."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Mapping


class Severity(str, Enum):
    CRITICAL = "CRITICAL"
    ERROR = "ERROR"
    WARNING = "WARNING"
    INFO = "INFO"


@dataclass(frozen=True)
class QualityCheckResult:
    pipeline_run_id: str
    stage_execution_id: str | None
    dataset_name: str
    check_name: str
    expected: Any
    actual: Any
    severity: Severity
    passed: bool
    rejected_row_count: int = 0
    execution_timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    error_details: str | None = None

    @property
    def status(self):
        return "PASS" if self.passed else "FAIL"


@dataclass(frozen=True)
class QualityPolicy:
    """Severity overrides and failure gate; unconfigured checks default critical."""
    severity_overrides: Mapping[str, Severity] = field(default_factory=dict)
    fail_on: frozenset[Severity] = frozenset({Severity.CRITICAL, Severity.ERROR})
    default_severity: Severity = Severity.CRITICAL

    def severity_for(self, check_name: str) -> Severity:
        value = self.severity_overrides.get(check_name, self.default_severity)
        return value if isinstance(value, Severity) else Severity(str(value).upper())

    def blocks(self, result: QualityCheckResult) -> bool:
        return not result.passed and result.severity in self.fail_on


DEFAULT_QUALITY_POLICY = QualityPolicy(
    severity_overrides={
        "retained_stale_gold_rows": Severity.WARNING,
        "legitimate_aggregation": Severity.INFO,
    }
)


class QualityReport:
    def __init__(self, pipeline_run_id: str, stage_execution_id: str | None,
                 policy: QualityPolicy | None = None):
        self.pipeline_run_id = pipeline_run_id
        self.stage_execution_id = stage_execution_id
        self.policy = policy or DEFAULT_QUALITY_POLICY
        self.results: list[QualityCheckResult] = []

    def add(self, dataset_name: str, check_name: str, *, expected, actual,
            passed: bool, rejected_row_count: int = 0, error_details: str | None = None,
            severity: Severity | None = None) -> QualityCheckResult:
        result = QualityCheckResult(
            pipeline_run_id=self.pipeline_run_id,
            stage_execution_id=self.stage_execution_id,
            dataset_name=dataset_name,
            check_name=check_name,
            expected=expected,
            actual=actual,
            severity=severity or self.policy.severity_for(check_name),
            passed=bool(passed),
            rejected_row_count=int(rejected_row_count),
            error_details=error_details,
        )
        self.results.append(result)
        return result

    @property
    def blocking_failures(self):
        return tuple(result for result in self.results if self.policy.blocks(result))

    @property
    def passed(self):
        return not self.blocking_failures


class QualityGateError(ValueError):
    def __init__(self, message: str, *, results=()):
        self.quality_results = tuple(results)
        super().__init__(message)
