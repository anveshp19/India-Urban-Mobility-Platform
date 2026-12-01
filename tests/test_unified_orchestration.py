import unittest
from types import SimpleNamespace
from unittest.mock import patch

from ingestion.orchestration import (ExecutionContext, ExecutionTracker, RetryPolicy,
                                     Stage, UnifiedPipeline)


class UnifiedOrchestrationTests(unittest.TestCase):
    def test_default_gold_stage_passes_current_silver_context(self):
        from ingestion.orchestration.stages import default_stages
        from ingestion.orchestration import ExecutionContext
        from ingestion.orchestration.execution_context import StageExecution
        from ingestion.silver.pipeline import SilverRunResult
        stages = default_stages(object(), "unused", object())
        gold = next(stage for stage in stages if stage.name == "gold_transformation")
        context = ExecutionContext()
        context.stages.append(StageExecution("silver_transformation", status="SUCCESS",
            result=SilverRunResult("bronze-id", "silver-id", "SUCCESS", ())))
        context.stages.append(StageExecution("gold_transformation", status="RUNNING"))
        expected = SimpleNamespace(status="SUCCESS", dataset_metrics={}, rejected_count=0)
        with patch("ingestion.gold.pipeline.GoldPipeline.run", return_value=expected) as run:
            result = gold.action(context)
        self.assertIs(result, expected)
        run.assert_called_once_with(bronze_pipeline_run_id="bronze-id", silver_execution_id="silver-id",
                                    stage_execution_id=context.stages[-1].execution_id)

    def test_dependencies_pending_and_summary(self):
        calls = []
        stages = [Stage("bronze", (), lambda c: calls.append("bronze")),
                  Stage("silver", ("bronze",), lambda c: calls.append("silver")),
                  Stage("gold_transformation", ("silver",), lambda c: calls.append("gold"), False, False),
                  Stage("gold_validation", ("gold_transformation",), lambda c: None, False)]
        context = UnifiedPipeline(stages).run()
        self.assertEqual(calls, ["bronze", "silver"])
        self.assertEqual(context.stages[2].status, "PENDING")
        self.assertEqual(context.stages[3].status, "SKIPPED")
        self.assertEqual(context.status, "FAILED")
        self.assertEqual(len(UnifiedPipeline.summary(context)["stages"]), 4)

    def test_retry_attempt_ids_and_exhaustion(self):
        calls = []
        def flaky(_ctx):
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("temporary")
        tracker = ExecutionTracker()
        ctx = UnifiedPipeline([Stage("work", (), flaky)], retry_policy=RetryPolicy(1), tracker=tracker).run()
        self.assertEqual(ctx.stages[0].status, "SUCCESS")
        self.assertEqual([item["status"] for item in ctx.stages[0].attempt_history], ["FAILED", "SUCCESS"])
        self.assertEqual(len({r["execution_id"] for r in tracker.records}), 2)
        failed = UnifiedPipeline([Stage("work", (), lambda _c: (_ for _ in ()).throw(RuntimeError("x")))],
                                 retry_policy=RetryPolicy(1)).run()
        self.assertEqual(failed.stages[0].status, "FAILED")

    def test_failed_upstream_skips_downstream_and_ids_unique(self):
        stages = [Stage("one", (), lambda _c: (_ for _ in ()).throw(ValueError("bad"))),
                  Stage("two", ("one",), lambda _c: self.fail("must be skipped"))]
        first = UnifiedPipeline(stages).run()
        second = UnifiedPipeline(stages).run()
        self.assertEqual(first.stages[0].status, "FAILED")
        self.assertEqual(first.stages[1].status, "SKIPPED")
        self.assertNotEqual(first.pipeline_run_id, second.pipeline_run_id)

    def test_gold_success_when_available(self):
        ctx = ExecutionContext(parameters={"gold_available": True})
        pipeline = UnifiedPipeline([Stage("silver_validation", (), lambda _c: None),
                                   Stage("gold_transformation", ("silver_validation",), lambda _c: {"rows": 1}, False),
                                   Stage("gold_validation", ("gold_transformation",), lambda _c: {"status": "PASS"}, False)])
        result = pipeline.run(ctx)
        self.assertEqual([s.status for s in result.stages], ["SUCCESS", "SUCCESS", "SUCCESS"])
        self.assertEqual(result.status, "SUCCESS")


if __name__ == "__main__":
    unittest.main()
