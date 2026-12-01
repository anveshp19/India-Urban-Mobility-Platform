import unittest

from ingestion.quality import (
    QualityPolicy, QualityReport, Severity,
    reconcile_bronze_silver, reconcile_silver_gold,
)


class QualityReconciliationTests(unittest.TestCase):
    def test_severity_policy_blocks_critical_and_allows_warning(self):
        policy = QualityPolicy(severity_overrides={"retained": Severity.WARNING})
        report = QualityReport("run-1", "stage-1", policy)
        report.add("stops", "null_key", expected=0, actual=1, passed=False)
        report.add("gold", "retained", expected=0, actual=2, passed=False)
        self.assertEqual(len(report.blocking_failures), 1)
        self.assertEqual(report.blocking_failures[0].severity, Severity.CRITICAL)

    def test_bronze_silver_reconciles_accepted_rejected_and_duplicates(self):
        result = reconcile_bronze_silver(pipeline_run_id="r", stage_execution_id="s",
            dataset_name="trips", bronze_count=10, silver_input_count=10,
            valid_count=7, rejected_count=3, duplicate_count=1)
        self.assertEqual(result.status, "PASS")
        self.assertEqual(result.missing_count, 0)
        failed = reconcile_bronze_silver(pipeline_run_id="r", stage_execution_id="s",
            dataset_name="trips", bronze_count=10, silver_input_count=10,
            valid_count=7, rejected_count=2, duplicate_count=3)
        self.assertEqual(failed.status, "FAIL")

    def test_silver_gold_distinguishes_aggregate_from_one_to_one(self):
        aggregate = reconcile_silver_gold(pipeline_run_id="r", stage_execution_id="s",
            dataset_name="daily", input_count=50, output_count=4, relationship="aggregate")
        self.assertTrue(all(item.passed for item in aggregate))
        one_to_one = reconcile_silver_gold(pipeline_run_id="r", stage_execution_id="s",
            dataset_name="trips", input_count=50, output_count=49,
            relationship="one_to_one", source_key_missing=1)
        self.assertFalse(all(item.passed for item in one_to_one))

    def test_unknown_relationship_fails_closed(self):
        result = reconcile_silver_gold(pipeline_run_id="r", stage_execution_id="s",
            dataset_name="x", input_count=1, output_count=1, relationship="unknown")
        self.assertFalse(all(item.passed for item in result))


if __name__ == "__main__":
    unittest.main()
