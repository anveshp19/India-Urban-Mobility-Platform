from __future__ import annotations

import importlib.util
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "tools" / "validate_databricks_notebook_source.py"
SPEC = importlib.util.spec_from_file_location("notebook_source_validator", MODULE_PATH)
validator = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = validator
SPEC.loader.exec_module(validator)


class NotebookSourceValidatorTests(unittest.TestCase):
    def test_preserves_markdown_and_compiles_databricks_cells(self):
        source = (
            "# Databricks notebook source\n"
            "## Objective\nMarkdown remains in place.\n"
            "# COMMAND ----------\nvalue = 1\n"
            "# COMMAND ----------\n# MAGIC %sql\n# MAGIC SELECT 1\n"
        )
        report = validator.validate_notebook_source(source, "sample.py")
        self.assertEqual(report.code_cells_checked, 2)
        self.assertEqual(report.preamble_lines_preserved, 2)

    def test_reports_python_syntax_error_with_cell_location(self):
        source = (
            "# Databricks notebook source\n"
            "# title\n"
            "# COMMAND ----------\nif True print('bad')\n"
        )
        with self.assertRaises(validator.NotebookSourceError):
            validator.validate_notebook_source(source, "bad.py")

    def test_checks_repository_notebooks_without_executing_them(self):
        paths = (
            "databricks/notebooks/00_bronze_ingestion.py",
            "databricks/notebooks/04_bronze_quality_validation.py",
            "databricks/notebooks/08_advanced_pyspark_window_functions.py",
            "databricks/notebooks/09_end_to_end_pipeline_orchestration.py",
        )
        for relative_path in paths:
            with self.subTest(path=relative_path):
                path = ROOT / relative_path
                report = validator.validate_notebook_source(
                    path.read_text(encoding="utf-8"), str(path)
                )
                self.assertGreater(report.code_cells_checked, 0)


if __name__ == "__main__":
    unittest.main()
