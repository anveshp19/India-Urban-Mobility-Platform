"""Execution state and metrics for unified pipeline runs (independent of Bronze manifest)."""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class StageExecution:
    stage_name: str
    execution_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    attempt_number: int = 1
    status: str = "PENDING"
    started_at: datetime | None = None
    completed_at: datetime | None = None
    input_row_count: int | None = None
    output_row_count: int | None = None
    rejected_row_count: int | None = None
    error_details: str | None = None
    result: Any = None
    attempt_history: list[dict[str, Any]] = field(default_factory=list)

    @property
    def duration_seconds(self):
        if self.started_at is None or self.completed_at is None:
            return None
        return (self.completed_at - self.started_at).total_seconds()


@dataclass
class ExecutionContext:
    pipeline_run_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    catalog: str = "anvesh"
    schema: str = "default"
    runtime_environment: str = "local"
    parameters: dict[str, Any] = field(default_factory=dict)
    stages: list[StageExecution] = field(default_factory=list)
    started_at: datetime = field(default_factory=utc_now)
    completed_at: datetime | None = None
    status: str = "PENDING"
    pipeline_decision: str = "PROCESSING"
    incremental_plan: dict[str, Any] = field(default_factory=dict)
    quality_checks: list[Any] = field(default_factory=list)

    @property
    def duration_seconds(self):
        end = self.completed_at or utc_now()
        return (end - self.started_at).total_seconds()
