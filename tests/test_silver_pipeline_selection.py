from __future__ import annotations

import unittest
import uuid

from ingestion.bronze.staging_ingestion import (
    FEED_SPECS,
    FeedManifestRecord,
    PIPELINE_NAME,
    create_attempt_id,
    staging_table_name,
)
from ingestion.silver.pipeline import SilverProcessingError, select_latest_complete_run


def successful_run(run_id: str, completed_at: str):
    records = []
    for spec in FEED_SPECS:
        attempt_id = create_attempt_id()
        records.append(FeedManifestRecord(
            pipeline_run_id=run_id,
            pipeline_name=PIPELINE_NAME,
            logical_table=spec.logical_table,
            source_file=spec.source_file,
            attempt_id=attempt_id,
            staging_table=staging_table_name(run_id, attempt_id, spec.logical_table),
            status="SUCCESS",
            record_count=1,
            schema_fingerprint="a" * 64,
            ingestion_timestamp=completed_at,
            started_at="2026-01-01T00:00:00Z",
            completed_at=completed_at,
        ))
    return records


class SilverRunSelectionTests(unittest.TestCase):
    def test_selects_latest_complete_successful_run(self):
        older = successful_run(str(uuid.uuid4()), "2026-01-01T00:10:00Z")
        newest = successful_run(str(uuid.uuid4()), "2026-01-02T00:10:00Z")
        selected = select_latest_complete_run(older + newest)
        self.assertEqual(selected.pipeline_run_id, newest[0].pipeline_run_id)
        self.assertEqual(len(selected.selected_attempt_ids), 10)

    def test_rejects_incomplete_or_failed_runs(self):
        incomplete = successful_run(str(uuid.uuid4()), "2026-01-02T00:10:00Z")[:-1]
        with self.assertRaises(SilverProcessingError):
            select_latest_complete_run(incomplete)

        failed = successful_run(str(uuid.uuid4()), "2026-01-02T00:10:00Z")
        failed[0] = FeedManifestRecord(
            **{**failed[0].__dict__, "status": "FAILED", "error_details": "feed failed"}
        )
        with self.assertRaises(SilverProcessingError):
            select_latest_complete_run(failed)

    def test_rejects_ambiguous_retry_attempts_in_same_run(self):
        records = successful_run(str(uuid.uuid4()), "2026-01-02T00:10:00Z")
        retry_source = records[0]
        retry_id = create_attempt_id()
        records.append(FeedManifestRecord(
            **{
                **retry_source.__dict__,
                "attempt_id": retry_id,
                "staging_table": staging_table_name(
                    retry_source.pipeline_run_id,
                    retry_id,
                    retry_source.logical_table,
                ),
            }
        ))
        with self.assertRaises(SilverProcessingError):
            select_latest_complete_run(records)


if __name__ == "__main__":
    unittest.main()
