"""Adapters connecting Bronze, Silver and Gold with content-addressed source state."""
from dataclasses import dataclass
from typing import Callable

from ingestion.bronze.source_versions import (
    InMemorySourceVersionStore, SourceVersionDetector,
)
from ingestion.orchestration.incremental import IncrementalBronzeResult, plan_incremental
from ingestion.orchestration.retry import PermanentStageError


@dataclass(frozen=True)
class Stage:
    name: str
    dependencies: tuple[str, ...]
    action: Callable
    required: bool = True
    implemented: bool = True


def default_stages(spark, source_dir, manifest_store, *, gold_transform=None,
                   gold_validate=None, source_version_store=None):
    if (gold_transform is None) != (gold_validate is None):
        raise ValueError("Custom Gold integration must provide both transformation and validation callbacks.")
    from ingestion.bronze.orchestration import BronzePipelineOrchestrator
    from ingestion.bronze.staging_validation import validate_staging_run
    from ingestion.silver.pipeline import SilverPipeline
    from ingestion.gold import GoldConfig, GoldPipeline

    source_version_store = source_version_store or InMemorySourceVersionStore()
    detector = SourceVersionDetector()
    bronze_state, gold_state = {}, {}

    def finalize_source_events(success, *, error=None):
        result = bronze_state.get("incremental_result")
        if result is None:
            return
        rows = {}
        ingestion = result.ingestion_result
        if success and ingestion is not None:
            rows = {item.logical_table: item.record_count for item in ingestion.records}
        if hasattr(source_version_store, "complete_many"):
            source_version_store.complete_many(result.source_records, success=success,
                rows_processed={item.dataset_name: rows.get(item.dataset_name,
                                  0 if result.no_changes else None)
                                for item in result.source_records}, error=error)
            return
        for item in result.source_records:
            source_version_store.complete(item, success=success,
                rows_processed=rows.get(item.dataset_name, 0 if result.no_changes else None), error=error)

    def bronze(ctx):
        stage_execution_id = ctx.stages[-1].execution_id
        try:
            previous = source_version_store.latest_successful_versions()
            snapshot = detector.detect(source_dir, previous,
                pipeline_run_id=ctx.pipeline_run_id,
                stage_execution_id=stage_execution_id)
            if hasattr(source_version_store, "record_many"):
                source_version_store.record_many(snapshot.records)
            else:
                for item in snapshot.records:
                    source_version_store.record(item)
        except Exception as error:
            raise PermanentStageError(f"Source version detection or state persistence failed: {error}") from error

        if snapshot.failures:
            errors = "; ".join(f"{r.source_file}: {r.error_details}" for r in snapshot.failures)
            failed_result = IncrementalBronzeResult(None, snapshot.records,
                plan_incremental(snapshot.changed_datasets), False)
            bronze_state["incremental_result"] = failed_result
            finalize_source_events(False, error=errors)
            raise PermanentStageError(f"GTFS source snapshot is incomplete: {errors}")

        plan = plan_incremental(snapshot.changed_datasets)
        if not snapshot.changed_datasets:
            no_op = IncrementalBronzeResult(None, snapshot.records, plan, True)
            bronze_state["incremental_result"] = no_op
            finalize_source_events(True, error=None)
            return no_op

        try:
            snapshot_root = ctx.parameters.get("snapshot_dir")
            if ctx.runtime_environment.lower() == "databricks" and not snapshot_root:
                raise PermanentStageError(
                    "Set the pre-provisioned shared snapshot_dir Volume parameter before processing changed feeds."
                )
            if (ctx.runtime_environment.lower() == "databricks"
                    and not str(snapshot_root).replace("\\", "/").startswith("/Volumes/")):
                raise PermanentStageError("Databricks snapshot_dir must be inside a pre-provisioned Unity Catalog Volume.")
            with detector.materialize_snapshot(source_dir, snapshot,
                                               snapshot_root=snapshot_root) as immutable_source:
                ingestion = BronzePipelineOrchestrator(spark, immutable_source, manifest_store).run(ctx.pipeline_run_id)
            if ingestion.status != "SUCCESS":
                raise RuntimeError("Bronze full-feed snapshot failed: " + "; ".join(ingestion.errors))
        except Exception as error:
            failed_result = IncrementalBronzeResult(None, snapshot.records, plan, False)
            bronze_state["incremental_result"] = failed_result
            finalize_source_events(False, error=error)
            raise PermanentStageError(str(error)) from error

        result = IncrementalBronzeResult(ingestion.ingestion_result, snapshot.records, plan, False)
        bronze_state["incremental_result"] = result
        bronze_state["bronze_result"] = ingestion
        ctx.parameters["changed_bronze_datasets"] = list(plan.changed_bronze_datasets)
        ctx.parameters["affected_silver_datasets"] = list(plan.affected_silver_datasets)
        ctx.parameters["affected_gold_datasets"] = list(plan.affected_gold_datasets)
        return result

    def bronze_validate(ctx):
        result = bronze_state["bronze_result"]
        try:
            validation = validate_staging_run(spark, manifest_store, ctx.pipeline_run_id,
                selected_attempt_ids=result.selected_attempt_ids,
                quality_policy=ctx.parameters.get("quality_policy"),
                stage_execution_id=ctx.stages[-1].execution_id)
            if validation.status != "PASS":
                failure = ValueError("Bronze staging quality validation failed: " + "; ".join(i.detail for i in validation.issues))
                failure.quality_results = validation.quality_checks
                raise failure
            return validation
        except Exception as error:
            finalize_source_events(False, error=error)
            raise

    def manifest(ctx):
        from ingestion.bronze.staging_ingestion import validate_manifest_consistency
        result = bronze_state["bronze_result"]
        try:
            validate_manifest_consistency(manifest_store.get_run_records(ctx.pipeline_run_id),
                ctx.pipeline_run_id, result.selected_attempt_ids)
            return {"status": "PASS", "records": len(result.selected_attempt_ids)}
        except Exception as error:
            finalize_source_events(False, error=error)
            raise

    def silver(ctx):
        try:
            result = SilverPipeline(spark, manifest_store=manifest_store,
                quality_policy=ctx.parameters.get("quality_policy")).run(
                    ctx.pipeline_run_id, stage_execution_id=ctx.stages[-1].execution_id)
            if result.bronze_pipeline_run_id != ctx.pipeline_run_id:
                raise RuntimeError("Silver selected a different Bronze run than this pipeline execution.")
            return result
        except Exception as error:
            finalize_source_events(False, error=error)
            raise

    def previous_result(ctx, stage_name):
        for stage in reversed(ctx.stages[:-1]):
            if stage.stage_name == stage_name:
                return stage.result
        raise RuntimeError(f"Missing successful result for stage {stage_name}.")

    def silver_validate(ctx):
        try:
            result = previous_result(ctx, "silver_transformation")
            if result.status not in {"SUCCESS", "SUCCESS_WITH_REJECTIONS"}:
                raise ValueError(f"Silver validation failed: {result.status}")
            if result.bronze_pipeline_run_id != ctx.pipeline_run_id:
                raise ValueError("Silver output belongs to a different Bronze run.")
            return {"status": "PASS", "datasets": len(result.dataset_metrics)}
        except Exception as error:
            finalize_source_events(False, error=error)
            raise

    def gold_action(ctx):
        silver_result = previous_result(ctx, "silver_transformation")
        config = GoldConfig(ctx.parameters.get("gold_catalog", ctx.catalog),
                            ctx.parameters.get("gold_schema", "gold"),
                            ctx.parameters.get("silver_catalog", "anvesh"))
        try:
            result = (gold_transform(ctx) if gold_transform else
                GoldPipeline(spark, config, quality_policy=ctx.parameters.get("quality_policy")).run(
                    bronze_pipeline_run_id=silver_result.bronze_pipeline_run_id,
                    silver_execution_id=silver_result.silver_execution_id,
                    stage_execution_id=ctx.stages[-1].execution_id))
            gold_state.update(config=config, result=result)
            return result
        except Exception as error:
            finalize_source_events(False, error=error)
            raise

    def gold_check(ctx):
        try:
            if gold_validate:
                result = gold_validate(ctx)
            else:
                result = GoldPipeline(spark, gold_state["config"],
                    quality_policy=ctx.parameters.get("quality_policy")).validate_result(gold_state["result"],
                    stage_execution_id=ctx.stages[-1].execution_id)
            ingestion = bronze_state["bronze_result"].ingestion_result
            rows = {item.logical_table: item.record_count for item in ingestion.records}
            incremental_result = bronze_state["incremental_result"]
            source_version_store.complete_many(incremental_result.source_records, success=True,
                rows_processed=rows)
            return result
        except Exception as error:
            finalize_source_events(False, error=error)
            raise

    return [
        Stage("bronze_ingestion", (), bronze),
        Stage("bronze_validation", ("bronze_ingestion",), bronze_validate),
        Stage("manifest_verification", ("bronze_validation",), manifest),
        Stage("silver_transformation", ("manifest_verification",), silver),
        Stage("silver_validation", ("silver_transformation",), silver_validate),
        Stage("gold_transformation", ("silver_validation",), gold_action),
        Stage("gold_validation", ("gold_transformation",), gold_check),
    ]
