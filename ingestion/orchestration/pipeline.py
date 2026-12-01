"""Dependency-gated, restartable orchestration over existing pipeline components."""
from __future__ import annotations
import logging
import uuid
from datetime import datetime, timezone
from .execution_context import ExecutionContext, StageExecution, utc_now
from .monitoring import ExecutionTracker
from .retry import PermanentStageError, RetryPolicy

logger = logging.getLogger("ingestion.orchestration")


class UnifiedPipeline:
    def __init__(self, stages, *, retry_policy=None, tracker=None):
        self.stages = tuple(stages)
        self.retry_policy = retry_policy or RetryPolicy()
        self.tracker = tracker or ExecutionTracker()
        names = [stage.name for stage in self.stages]
        if len(names) != len(set(names)):
            raise ValueError("Stage names must be unique.")
        known = set(names)
        for index, stage in enumerate(self.stages):
            missing = set(stage.dependencies) - known
            if missing:
                raise ValueError(f"{stage.name} has unknown dependencies: {sorted(missing)}")
            if any(names.index(dependency) >= index for dependency in stage.dependencies):
                raise ValueError(f"Dependencies for {stage.name} must appear earlier in execution order.")

    def run(self, context=None):
        ctx = context or ExecutionContext()
        if ctx.stages or ctx.completed_at is not None or ctx.status != "PENDING":
            raise ValueError("ExecutionContext is single-use; create a new pipeline run context to restart.")
        ctx.status = "RUNNING"
        completed = {}
        failed = False
        for definition in self.stages:
            execution = StageExecution(definition.name)
            execution.started_at = utc_now()
            ctx.stages.append(execution)
            if ctx.pipeline_decision == "NO_SOURCE_CHANGES":
                execution.status = "SKIPPED"
                execution.error_details = "All source checksums are unchanged; downstream processing was skipped."
                execution.completed_at = utc_now()
                completed[definition.name] = "SKIPPED"
                self.tracker.record(ctx.pipeline_run_id, execution)
                continue
            dependency_states = [completed.get(name) for name in definition.dependencies]
            if any(state != "SUCCESS" for state in dependency_states):
                execution.status = "SKIPPED"
                execution.error_details = "Required upstream stage did not succeed."
                execution.completed_at = utc_now()
                completed[definition.name] = "SKIPPED"
                self.tracker.record(ctx.pipeline_run_id, execution)
                continue
            # Keep any explicitly unavailable stage pending and fail the pipeline run.
            if definition.name == "gold_transformation" and not definition.implemented:
                execution.status = "PENDING"
                execution.error_details = "No reusable, validated Gold implementation is available."
                execution.completed_at = utc_now()
                completed[definition.name] = "PENDING"
                self.tracker.record(ctx.pipeline_run_id, execution)
                failed = True
                continue
            try:
                def invoke(attempt):
                    execution.execution_id = str(uuid.uuid4())
                    execution.attempt_number = attempt
                    execution.status = "RUNNING"
                    execution.started_at = utc_now()
                    attempt_record = {"execution_id": execution.execution_id,
                                      "attempt_number": attempt,
                                      "started_at": execution.started_at,
                                      "status": "RUNNING"}
                    execution.attempt_history.append(attempt_record)
                    try:
                        execution.result = definition.action(ctx)
                        quality_results = getattr(execution.result, "quality_checks", ())
                        if isinstance(execution.result, dict):
                            quality_results = execution.result.get("quality_checks", quality_results)
                        for quality_result in quality_results or ():
                            ctx.quality_checks.append(quality_result)
                            self.tracker.record_quality(quality_result)
                        if getattr(execution.result, "plan", None) is not None:
                            ctx.incremental_plan = execution.result.plan.__dict__.copy()
                        if getattr(execution.result, "no_changes", False):
                            ctx.pipeline_decision = "NO_SOURCE_CHANGES"
                        elif getattr(execution.result, "plan", None) is not None:
                            ctx.pipeline_decision = "SOURCE_CHANGES_DETECTED"
                        result = execution.result
                        if isinstance(result, dict):
                            execution.input_row_count = result.get("input_row_count", result.get("input_count"))
                            execution.output_row_count = result.get("output_row_count", result.get("output_count"))
                            execution.rejected_row_count = result.get("rejected_row_count", result.get("rejected_count"))
                        elif hasattr(result, "records"):
                            execution.output_row_count = sum(
                                int(record.record_count or 0) for record in result.records
                                if record.status == "SUCCESS"
                            )
                        elif hasattr(result, "dataset_metrics"):
                            metrics = result.dataset_metrics
                            if isinstance(metrics, dict):
                                execution.input_row_count = sum(int(m.get("input_count") or 0) for m in metrics.values() if isinstance(m, dict))
                                execution.output_row_count = sum(int(m.get("output_count") or 0) for m in metrics.values() if isinstance(m, dict))
                                execution.rejected_row_count = int(getattr(result, "rejected_count", metrics.get("rejected_count", 0)) or 0)
                            else:
                                execution.input_row_count = sum(int(m.get("input_count") or 0) for m in metrics)
                                execution.output_row_count = sum(int(m.get("output_count") or 0) for m in metrics)
                                execution.rejected_row_count = sum(int(m.get("rejected_count") or 0) for m in metrics)
                        execution.status = "SUCCESS"
                        attempt_record.update(status="SUCCESS", completed_at=utc_now())
                        return execution.result
                    except (ValueError, PermanentStageError) as error:
                        for quality_result in getattr(error, "quality_results", ()):
                            ctx.quality_checks.append(quality_result)
                            self.tracker.record_quality(quality_result)
                        execution.status = "FAILED"
                        execution.error_details = str(error)[:4000]
                        execution.completed_at = utc_now()
                        attempt_record.update(status="FAILED", completed_at=execution.completed_at,
                                              error_details=execution.error_details)
                        self.tracker.record(ctx.pipeline_run_id, execution)
                        raise
                    except Exception as error:
                        for quality_result in getattr(error, "quality_results", ()):
                            ctx.quality_checks.append(quality_result)
                            self.tracker.record_quality(quality_result)
                        execution.status = "FAILED"
                        execution.error_details = str(error)[:4000]
                        execution.completed_at = utc_now()
                        attempt_record.update(status="FAILED", completed_at=execution.completed_at,
                                              error_details=execution.error_details)
                        self.tracker.record(ctx.pipeline_run_id, execution)
                        raise
                self.retry_policy.execute(invoke)
                execution.completed_at = utc_now()
                completed[definition.name] = execution.status
                self.tracker.record(ctx.pipeline_run_id, execution)
            except Exception as error:
                execution.status = "FAILED"
                execution.error_details = str(error)[:4000]
                execution.completed_at = utc_now()
                completed[definition.name] = "FAILED"
                failed = True
        ctx.completed_at = utc_now()
        ctx.status = "FAILED" if failed or any(s.status in {"FAILED", "PENDING"} for s in ctx.stages if s.stage_name in {"gold_transformation", "gold_validation"}) else "SUCCESS"
        return ctx

    @staticmethod
    def summary(context):
        from dataclasses import asdict, is_dataclass
        def serialize_quality(item):
            if is_dataclass(item):
                row = asdict(item)
                row["severity"] = getattr(item.severity, "value", item.severity)
                row["execution_timestamp"] = item.execution_timestamp.isoformat()
                return row
            return item
        return {"pipeline_run_id": context.pipeline_run_id, "status": context.status,
                "started_at": context.started_at.isoformat(),
                "completed_at": context.completed_at.isoformat() if context.completed_at else None,
                "duration_seconds": context.duration_seconds,
                "pipeline_decision": context.pipeline_decision,
                "incremental_plan": context.incremental_plan,
                "quality_checks": [serialize_quality(item) for item in context.quality_checks],
                "stages": [{"stage_name": s.stage_name, "execution_id": s.execution_id,
                            "attempt_number": s.attempt_number, "status": s.status,
                            "started_at": s.started_at.isoformat() if s.started_at else None,
                            "completed_at": s.completed_at.isoformat() if s.completed_at else None,
                            "duration_seconds": s.duration_seconds, "input_row_count": s.input_row_count,
                            "output_row_count": s.output_row_count, "rejected_row_count": s.rejected_row_count,
                            "error_details": s.error_details,
                            "attempt_history": s.attempt_history} for s in context.stages]}


def build_default_pipeline(spark, source_dir, manifest_store, **kwargs):
    from .stages import default_stages
    source_version_store = kwargs.pop("source_version_store", None)
    stages = default_stages(spark, source_dir, manifest_store,
                            gold_transform=kwargs.pop("gold_transform", None),
                            gold_validate=kwargs.pop("gold_validate", None),
                            source_version_store=source_version_store)
    return UnifiedPipeline(stages, **kwargs)
