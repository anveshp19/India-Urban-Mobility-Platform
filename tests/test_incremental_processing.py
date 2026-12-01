import os
import tempfile
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from ingestion.bronze.source_versions import (
    DeltaSourceVersionStore, InMemorySourceVersionStore, SOURCE_VERSION_COLUMNS,
    SourceVersionDetector, SOURCE_VERSION_TABLE_DDL,
)
from ingestion.bronze.staging_ingestion import FEED_SPECS
from ingestion.orchestration.execution_context import ExecutionContext, StageExecution
from ingestion.orchestration.incremental import plan_incremental
from ingestion.orchestration.retry import PermanentStageError
from ingestion.orchestration.stages import default_stages


def write_feed_snapshot(directory):
    directory = Path(directory)
    for index, spec in enumerate(FEED_SPECS):
        (directory / spec.source_file).write_bytes(f"dataset={index}\nversion=1\n".encode())


def detect(detector, directory, store, run_id=None, stage_id=None):
    return detector.detect(directory, store.latest_successful_versions(),
        pipeline_run_id=run_id or str(uuid.uuid4()),
        stage_execution_id=stage_id or str(uuid.uuid4()))


def commit(store, snapshot, rows=10):
    for record in snapshot.records:
        store.record(record)
        store.complete(record, success=True, rows_processed=rows)


class IncrementalSourceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        write_feed_snapshot(self.root)
        self.detector = SourceVersionDetector(chunk_size=7)
        self.store = InMemorySourceVersionStore()

    def tearDown(self):
        self.temp.cleanup()

    def test_first_snapshot_detects_all_ten_as_new_with_sha256_metadata(self):
        result = detect(self.detector, self.root, self.store)
        self.assertEqual(len(result.records), 10)
        self.assertEqual({r.processing_decision for r in result.records}, {"NEW"})
        self.assertTrue(all(r.file_size_bytes > 0 and len(r.checksum) == 64 for r in result.records))
        self.assertTrue(all(r.current_version == r.checksum and r.previous_version is None for r in result.records))

    def test_identical_content_is_unchanged_even_when_mtime_changes(self):
        first = detect(self.detector, self.root, self.store)
        commit(self.store, first)
        path = self.root / FEED_SPECS[0].source_file
        old_stat = path.stat()
        os.utime(path, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns + 10_000_000_000))
        second = detect(self.detector, self.root, self.store)
        self.assertEqual({r.processing_decision for r in second.records}, {"UNCHANGED"})
        self.assertEqual(first.records[0].checksum, second.records[0].checksum)

    def test_changed_content_is_detected_by_checksum(self):
        first = detect(self.detector, self.root, self.store)
        commit(self.store, first)
        path = self.root / FEED_SPECS[2].source_file
        path.write_bytes(path.read_bytes().replace(b"version=1", b"version=2"))
        second = detect(self.detector, self.root, self.store)
        changed = [r for r in second.records if r.processing_decision == "CHANGED"]
        self.assertEqual([r.dataset_name for r in changed], [FEED_SPECS[2].logical_table])
        self.assertNotEqual(changed[0].previous_version, changed[0].current_version)

    def test_rename_and_missing_files_fail_closed(self):
        first = detect(self.detector, self.root, self.store)
        commit(self.store, first)
        expected = self.root / FEED_SPECS[0].source_file
        expected.rename(self.root / "renamed_feed.txt")
        snapshot = detect(self.detector, self.root, self.store)
        missing = next(r for r in snapshot.records if r.dataset_name == FEED_SPECS[0].logical_table)
        self.assertEqual(missing.processing_decision, "FAILED")
        self.assertTrue(any(text in missing.error_details.lower()
                            for text in ("not found", "cannot find", "no such file")))
        self.assertIsNone(missing.checksum)
        self.assertEqual(self.store.latest_successful_versions()[FEED_SPECS[0].logical_table], first.records[0].checksum)

    def test_checksum_errors_are_explicit_and_do_not_advance_state(self):
        with patch.object(self.detector, "_fingerprint", side_effect=OSError("read denied")):
            snapshot = detect(self.detector, self.root, self.store)
        self.assertEqual(len(snapshot.failures), len(FEED_SPECS))
        self.assertTrue(all("read denied" in r.error_details for r in snapshot.failures))
        self.assertEqual(self.store.latest_successful_versions(), {})

    def test_ingestion_snapshot_is_immutable_and_matches_detected_checksums(self):
        snapshot = detect(self.detector, self.root, self.store)
        with self.detector.materialize_snapshot(self.root, snapshot) as frozen:
            for record in snapshot.records:
                self.assertEqual((frozen / record.source_file).read_bytes(),
                                 (self.root / record.source_file).read_bytes())
        changed = detect(self.detector, self.root, self.store)
        path = self.root / FEED_SPECS[0].source_file
        path.write_bytes(b"different version")
        with self.assertRaisesRegex(Exception, "changed after version detection"):
            with self.detector.materialize_snapshot(self.root, changed):
                self.fail("Mismatched source must not reach Spark ingestion.")

    def test_shared_snapshot_requires_provisioned_root_and_retains_run_copy(self):
        snapshot = detect(self.detector, self.root, self.store)
        with tempfile.TemporaryDirectory() as shared:
            with self.detector.materialize_snapshot(self.root, snapshot, snapshot_root=shared) as frozen:
                retained = Path(frozen)
                self.assertTrue(all((retained / record.source_file).exists() for record in snapshot.records))
            self.assertTrue(retained.is_dir())
        with self.assertRaisesRegex(Exception, "not provisioned"):
            with self.detector.materialize_snapshot(self.root, snapshot,
                    snapshot_root=self.root / "absent"):
                pass

    def test_partial_change_selects_complete_snapshot_recompute(self):
        first = detect(self.detector, self.root, self.store)
        commit(self.store, first)
        (self.root / FEED_SPECS[1].source_file).write_bytes(b"changed")
        second = detect(self.detector, self.root, self.store)
        plan = plan_incremental(second.changed_datasets)
        self.assertEqual(plan.changed_bronze_datasets, (FEED_SPECS[1].logical_table.removeprefix("bronze_"),))
        self.assertEqual(plan.bronze_strategy, "FULL_TEN_FEED_SNAPSHOT")
        self.assertEqual(len(plan.affected_silver_datasets), len(FEED_SPECS))
        self.assertEqual(len(plan.affected_gold_datasets), 6)

    def test_failed_ingestion_then_new_run_retries_changed_snapshot(self):
        stages = default_stages(object(), self.root, object(), source_version_store=self.store)
        bronze_action = stages[0].action
        failed_ctx = ExecutionContext()
        failed_ctx.stages.append(StageExecution("bronze_ingestion"))
        with patch("ingestion.bronze.orchestration.BronzePipelineOrchestrator.run",
                   return_value=SimpleNamespace(status="FAILED", errors=("transient write error",))):
            with self.assertRaises(PermanentStageError):
                bronze_action(failed_ctx)
        self.assertEqual(self.store.latest_successful_versions(), {})
        self.assertTrue(all(r.processing_status == "FAILED" for r in self.store.records.values()))

        retry_ctx = ExecutionContext()
        retry_ctx.stages.append(StageExecution("bronze_ingestion"))
        rows = tuple(SimpleNamespace(logical_table=s.logical_table, record_count=4) for s in FEED_SPECS)
        ingest_result = SimpleNamespace(records=rows)
        success = SimpleNamespace(status="SUCCESS", errors=(),
                                  selected_attempt_ids={}, ingestion_result=ingest_result)
        with patch("ingestion.bronze.orchestration.BronzePipelineOrchestrator.run", return_value=success):
            result = bronze_action(retry_ctx)
        self.assertEqual(len(result.plan.changed_bronze_datasets), 10)
        self.assertEqual({r.processing_decision for r in result.source_records}, {"NEW"})
        for record in result.source_records:
            self.store.complete(record, success=True, rows_processed=4)
        self.assertEqual(len(self.store.latest_successful_versions()), 10)

    def test_source_event_rerun_is_idempotent_and_keeps_lineage(self):
        run_id, stage_id = str(uuid.uuid4()), str(uuid.uuid4())
        one = detect(self.detector, self.root, self.store, run_id, stage_id)
        two = detect(self.detector, self.root, self.store, run_id, stage_id)
        for record in one.records:
            self.store.record(record)
        for record in two.records:
            self.store.record(record)
        self.assertEqual(len(self.store.records), 10)
        self.assertTrue(all(r.pipeline_run_id == run_id and r.stage_execution_id == stage_id
                            for r in self.store.records.values()))

    def test_dependency_plan_recomputes_gold_aggregates(self):
        route_change = plan_incremental(["bronze_routes"])
        self.assertIn("trips", route_change.affected_silver_datasets)
        self.assertEqual(set(route_change.affected_gold_datasets), {
            "gold_station_summary", "gold_route_summary", "gold_trip_summary",
            "gold_service_calendar", "gold_mobility_daily_metrics", "gold_network_connectivity"})
        self.assertEqual(plan_incremental([]).silver_strategy, "NO_OP")

    def test_no_source_changes_skips_downstream_stages(self):
        first = detect(self.detector, self.root, self.store)
        commit(self.store, first)
        stages = default_stages(object(), self.root, object(), source_version_store=self.store)
        stages = [stages[0], *stages[1:]]
        from ingestion.orchestration.pipeline import UnifiedPipeline
        context = ExecutionContext()
        result = UnifiedPipeline(stages).run(context)
        self.assertEqual(result.status, "SUCCESS")
        self.assertEqual(result.pipeline_decision, "NO_SOURCE_CHANGES")
        self.assertTrue(all(s.status == "SKIPPED" for s in result.stages[1:]))
        with self.assertRaisesRegex(ValueError, "single-use"):
            UnifiedPipeline(stages).run(context)

    def test_incremental_modules_have_no_destructive_write_path(self):
        root = Path(__file__).resolve().parents[1]
        candidates = [root / "ingestion/bronze/source_versions.py",
                      root / "ingestion/orchestration/incremental.py",
                      root / "ingestion/bronze/staging_ingestion.py",
                      root / "ingestion/silver/pipeline.py",
                      root / "ingestion/gold/pipeline.py"]
        source = "\n".join(p.read_text(encoding="utf-8") for p in candidates)
        self.assertNotIn('.mode("overwrite")', source)
        self.assertNotIn("DROP TABLE", source.upper())
        self.assertNotIn("TRUNCATE TABLE", source.upper())

    def test_source_state_is_separate_and_destination_is_restricted(self):
        self.assertEqual(len(SOURCE_VERSION_COLUMNS), 16)
        self.assertIn("CREATE TABLE anvesh.bronze_control.gtfs_source_versions", SOURCE_VERSION_TABLE_DDL)
        with self.assertRaisesRegex(ValueError, "restricted"):
            DeltaSourceVersionStore(object(), "anvesh.bronze_control.bronze_ingestion_manifest")


if __name__ == "__main__":
    unittest.main()
