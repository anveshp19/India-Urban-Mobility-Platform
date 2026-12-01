"""Local orchestration contract for staging, manifest, validation, and gating."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Mapping

from ingestion.bronze.manifest import ManifestStore
from ingestion.bronze.staging_ingestion import (
    PIPELINE_NAME,
    StagingIngestor,
    StagingRunFailed,
    StagingRunResult,
    _normalize_uuid,
    create_pipeline_run_id,
)
from ingestion.bronze.staging_validation import (
    StagingValidationResult,
    validate_staging_run,
)


@dataclass(frozen=True)
class PipelineRunResult:
    pipeline_run_id: str
    status: str
    ingestion_status: str
    validation_status: str
    selected_attempt_ids: Mapping[str, str]
    errors: tuple[str, ...]
    ingestion_result: StagingRunResult | None
    validation_result: StagingValidationResult | None


class BronzePipelineOrchestrator:
    """Run ingestion and staging validation; gate an optional downstream step.

    This is a local architecture interface and is not connected to a notebook.
    It performs no promotion and has no active-Bronze write path.
    """

    def __init__(
        self,
        spark,
        source_dir,
        manifest_store: ManifestStore,
        *,
        pipeline_name: str = PIPELINE_NAME,
        ingestor_factory: Callable[..., StagingIngestor] = StagingIngestor,
        quality_check=None,
    ) -> None:
        self.spark = spark
        self.source_dir = source_dir
        self.manifest_store = manifest_store
        self.pipeline_name = pipeline_name
        self.ingestor_factory = ingestor_factory
        self.quality_check = quality_check

    def run(
        self,
        pipeline_run_id: str | None = None,
        *,
        expected_counts: Mapping[str, int] | None = None,
        downstream: Callable[[str, StagingValidationResult], object] | None = None,
    ) -> PipelineRunResult:
        run_id = _normalize_uuid(
            create_pipeline_run_id() if pipeline_run_id is None else pipeline_run_id,
            "pipeline_run_id",
        )
        selected: dict[str, str] = {}
        errors: list[str] = []
        ingestion_result = None
        validation_result = None

        try:
            ingestor = self.ingestor_factory(
                self.spark,
                self.source_dir,
                pipeline_run_id=run_id,
                pipeline_name=self.pipeline_name,
                manifest_recorder=self.manifest_store.record,
            )
            ingestion_result = ingestor.run_all()
            selected = {
                record.logical_table: record.attempt_id
                for record in ingestion_result.records
            }
        except StagingRunFailed as error:
            errors.append(str(error))
            return PipelineRunResult(
                pipeline_run_id=run_id,
                status="FAILED",
                ingestion_status="FAILED",
                validation_status="NOT_RUN",
                selected_attempt_ids=selected,
                errors=tuple(errors),
                ingestion_result=None,
                validation_result=None,
            )
        except Exception as error:
            errors.append(f"Ingestion or manifest persistence failed: {error}")
            return PipelineRunResult(
                pipeline_run_id=run_id,
                status="FAILED",
                ingestion_status="FAILED",
                validation_status="NOT_RUN",
                selected_attempt_ids=selected,
                errors=tuple(errors),
                ingestion_result=None,
                validation_result=None,
            )

        validation_kwargs = {"selected_attempt_ids": selected}
        if expected_counts is not None:
            validation_kwargs["expected_counts"] = expected_counts
        if self.quality_check is not None:
            validation_kwargs["quality_check"] = self.quality_check
        try:
            validation_result = validate_staging_run(
                self.spark,
                self.manifest_store,
                run_id,
                **validation_kwargs,
            )
        except Exception as error:
            return PipelineRunResult(
                pipeline_run_id=run_id,
                status="FAILED",
                ingestion_status="SUCCESS",
                validation_status="FAIL",
                selected_attempt_ids=selected,
                errors=(f"Validation raised an exception: {error}",),
                ingestion_result=ingestion_result,
                validation_result=None,
            )
        if validation_result.status != "PASS":
            errors.extend(issue.detail for issue in validation_result.issues)
            return PipelineRunResult(
                pipeline_run_id=run_id,
                status="FAILED",
                ingestion_status="SUCCESS",
                validation_status="FAIL",
                selected_attempt_ids=selected,
                errors=tuple(errors),
                ingestion_result=ingestion_result,
                validation_result=validation_result,
            )

        if downstream is not None:
            try:
                downstream(run_id, validation_result)
            except Exception as error:
                return PipelineRunResult(
                    pipeline_run_id=run_id,
                    status="FAILED",
                    ingestion_status="SUCCESS",
                    validation_status="PASS",
                    selected_attempt_ids=selected,
                    errors=(f"Downstream step failed: {error}",),
                    ingestion_result=ingestion_result,
                    validation_result=validation_result,
                )

        return PipelineRunResult(
            pipeline_run_id=run_id,
            status="SUCCESS",
            ingestion_status="SUCCESS",
            validation_status="PASS",
            selected_attempt_ids=selected,
            errors=(),
            ingestion_result=ingestion_result,
            validation_result=validation_result,
        )
