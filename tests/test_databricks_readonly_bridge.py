from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MODULE_PATH = ROOT / "tools" / "databricks_readonly_preflight.py"
SPEC = importlib.util.spec_from_file_location("databricks_readonly_preflight", MODULE_PATH)
bridge = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = bridge
SPEC.loader.exec_module(bridge)


class ReadOnlyBridgeSafetyTests(unittest.TestCase):
    def test_every_generated_command_is_allowlisted(self):
        self.assertTrue(bridge.command_is_allowed(bridge.PROFILE_COMMAND))
        for check in bridge.fixed_read_checks():
            with self.subTest(check=check.name):
                self.assertTrue(bridge.command_is_allowed(check.argv))
        for securable_type, full_name in bridge.SECURABLES:
            for operation in ("get", "get-effective"):
                command = (
                    "databricks", "grants", operation, securable_type, full_name,
                    "--max-results", "1000", "-p", bridge.PROFILE, "-o", "json",
                )
                self.assertTrue(bridge.command_is_allowed(command))
                paginated = (
                    *command[:7], "--page-token", "opaque-page-token", *command[7:]
                )
                self.assertTrue(bridge.command_is_allowed(paginated))

    def test_write_or_execution_operations_are_rejected(self):
        denied = (
            ("databricks", "api", "post", "/api/2.1/unity-catalog/schemas"),
            ("databricks", "schemas", "create", "bronze_staging", "anvesh"),
            ("databricks", "tables", "create", "anvesh.bronze_control.example"),
            ("databricks", "sql", "execute", "INSERT INTO t VALUES (1)"),
            ("databricks", "jobs", "run-now", "123"),
            ("databricks", "notebooks", "execute", "/Users/example/notebook"),
            ("databricks", "clusters", "start", "abc"),
            ("powershell", "-Command", "databricks auth login"),
            ("databricks", "tables", "get", "anvesh.default.unknown_table",
             "-p", bridge.PROFILE, "-o", "json"),
        )
        for command in denied:
            with self.subTest(command=command):
                self.assertFalse(bridge.command_is_allowed(command))

    def test_profile_parser_requires_exact_mobility_dev_validity(self):
        self.assertTrue(bridge.parse_profile_validity(
            "Name                    Host                         Valid\n"
            "mobility-dev (Default)  https://example  YES\n"
        ))
        self.assertFalse(bridge.parse_profile_validity(
            "Name                    Host                         Valid\n"
            "mobility-dev (Default)  https://example  NO\n"
        ))
        self.assertIsNone(bridge.parse_profile_validity("other-profile https://example YES"))

    def test_manifest_schema_comparison_normalizes_uc_long_type(self):
        columns = [
            {"name": name, "type_name": "LONG" if expected == "bigint" else expected.upper()}
            for name, expected in bridge.MANIFEST_SCHEMA.items()
        ]
        checks = [{
            "check_name": f"table:{bridge.MANIFEST_TABLE}",
            "status": "SUCCESS",
            "sanitized_output": {"columns": columns},
        }]
        comparison = bridge._compare_manifest_schema(checks)
        self.assertEqual(comparison["status"], "SUCCESS")
        self.assertEqual(
            comparison["sanitized_output"]["comparison"],
            "REQUIRED_COLUMNS_COMPATIBLE",
        )

    def test_invalid_profile_stops_before_workspace_checks(self):
        fake_result = subprocess.CompletedProcess(
            bridge.PROFILE_COMMAND,
            0,
            "Name Host Valid\nmobility-dev https://workspace NO\n",
            "",
        )
        with tempfile.TemporaryDirectory() as directory, patch.object(
            bridge, "_run", return_value=fake_result
        ) as mocked:
            code, report_path = bridge.run_preflight(Path(directory))
            report = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertEqual(code, 2)
        self.assertEqual(mocked.call_count, 1)
        self.assertEqual(report["overall_status"], "BLOCKED_AUTHENTICATION")
        self.assertEqual(len(report["checks"]), 1)

    def test_sanitizer_redacts_secret_fields_and_inline_tokens(self):
        sanitized = bridge.sanitize({
            "access_token": "secret-value",
            "error": "Authorization: Bearer abc123 and dapi" + "a" * 32,
        })
        self.assertEqual(sanitized["access_token"], "[REDACTED]")
        self.assertNotIn("secret-value", sanitized["error"])
        self.assertNotIn("abc123", sanitized["error"])
        self.assertNotIn("dapi" + "a" * 32, sanitized["error"])

    def test_cmd_launcher_rejects_arguments_and_invokes_fixed_python_file(self):
        source = (ROOT / "tools" / "databricks_readonly_preflight.cmd").read_text(encoding="utf-8")
        self.assertIn('if not "%~1"==""', source)
        self.assertIn('databricks_readonly_preflight.py', source)
        self.assertNotIn("auth login", source.lower())
        self.assertNotIn("%*", source)
        self.assertNotIn(".databrickscfg", source.lower())


if __name__ == "__main__":
    unittest.main()
