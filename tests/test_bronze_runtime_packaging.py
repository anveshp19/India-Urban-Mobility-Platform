from __future__ import annotations

import unittest
from pathlib import Path

from ingestion.bronze.runtime_config import DEFAULT_GTFS_SOURCE_DIR
from ingestion.bronze.staging_ingestion import FEED_SPECS


ROOT = Path(__file__).resolve().parents[1]


class BronzeRuntimePackagingTests(unittest.TestCase):
    def test_default_volume_path_maps_all_ten_allowlisted_gtfs_files(self):
        self.assertEqual(
            DEFAULT_GTFS_SOURCE_DIR.as_posix(),
            "/Volumes/anvesh/default/test/bronze/gtfs/hyderabad_metro",
        )
        paths = {
            spec.source_file: DEFAULT_GTFS_SOURCE_DIR / spec.source_file
            for spec in FEED_SPECS
        }
        self.assertEqual(len(paths), 10)
        self.assertEqual(set(paths), {spec.source_file for spec in FEED_SPECS})
        self.assertTrue(
            all(path.parent == DEFAULT_GTFS_SOURCE_DIR for path in paths.values())
        )

    def test_bundle_sync_includes_notebook_and_every_imported_module(self):
        bundle = (ROOT / "databricks.yml").read_text(encoding="utf-8")
        required_paths = (
            "databricks/notebooks/00_bronze_ingestion.py",
            "databricks/notebooks/04_silver_transformation.py",
            "ingestion/__init__.py",
            "ingestion/bronze/__init__.py",
            "ingestion/bronze/runtime_config.py",
            "ingestion/bronze/staging_ingestion.py",
            "ingestion/bronze/manifest.py",
            "ingestion/bronze/staging_validation.py",
            "ingestion/bronze/orchestration.py",
            "ingestion/silver/__init__.py",
            "ingestion/silver/transforms.py",
            "ingestion/silver/pipeline.py",
        )
        for path in required_paths:
            with self.subTest(path=path):
                self.assertIn(f"- {path}", bundle)

    def test_bronze_package_initializers_are_present(self):
        self.assertTrue((ROOT / "ingestion" / "__init__.py").is_file())
        self.assertTrue((ROOT / "ingestion" / "bronze" / "__init__.py").is_file())


if __name__ == "__main__":
    unittest.main()
