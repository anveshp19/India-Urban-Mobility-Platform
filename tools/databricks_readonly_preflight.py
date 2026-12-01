"""Restricted Databricks metadata collector; performs only fixed read requests.

This program never invokes SQL, notebooks, Spark, write APIs, shell commands,
or caller-supplied CLI arguments. Results are projected and sanitized before
they are written under reports/databricks_preflight/.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


PROFILE = "mobility-dev"
MANIFEST_TABLE = "anvesh.bronze_control.bronze_ingestion_manifest"
ACTIVE_BRONZE_TABLES = (
    "anvesh.default.bronze_stops",
    "anvesh.default.bronze_routes",
    "anvesh.default.bronze_agency",
    "anvesh.default.bronze_calendar",
    "anvesh.default.bronze_trips",
    "anvesh.default.bronze_stop_times",
    "anvesh.default.bronze_shapes",
    "anvesh.default.bronze_fare_attributes",
    "anvesh.default.bronze_fare_rules",
    "anvesh.default.bronze_feed_info",
)
SCHEMAS = (
    "anvesh.default",
    "anvesh.bronze_staging",
    "anvesh.bronze_control",
)
SECURABLES = (
    ("catalog", "anvesh"),
    *(('schema', name) for name in SCHEMAS),
    *(('table', name) for name in ACTIVE_BRONZE_TABLES),
    ("table", MANIFEST_TABLE),
)

MANIFEST_SCHEMA = {
    "pipeline_run_id": "string",
    "pipeline_name": "string",
    "attempt_id": "string",
    "dataset_name": "string",
    "source_file": "string",
    "staging_table": "string",
    "execution_status": "string",
    "started_at": "timestamp",
    "completed_at": "timestamp",
    "row_count": "bigint",
    "schema_fingerprint": "string",
    "error_details": "string",
}

PROFILE_COMMAND = ("databricks", "auth", "profiles")
IDENTITY_COMMAND = (
    "databricks", "current-user", "me", "-p", PROFILE, "-o", "json"
)
CATALOG_COMMAND = (
    "databricks", "catalogs", "get", "anvesh", "-p", PROFILE, "-o", "json"
)
SCHEMA_COMMANDS = tuple(
    (
        f"schema:{schema}",
        ("databricks", "schemas", "get", schema, "-p", PROFILE, "-o", "json"),
    )
    for schema in SCHEMAS
)
TABLE_COMMANDS = tuple(
    (
        f"table:{table}",
        ("databricks", "tables", "get", table, "-p", PROFILE, "-o", "json"),
    )
    for table in (*ACTIVE_BRONZE_TABLES, MANIFEST_TABLE)
)
WAREHOUSE_COMMAND = (
    "databricks", "warehouses", "list", "--page-size", "1000",
    "-p", PROFILE, "-o", "json",
)
CLUSTER_COMMAND = (
    "databricks", "clusters", "list", "--page-size", "1000",
    "-p", PROFILE, "-o", "json",
)
JOB_COMMAND = (
    "databricks", "jobs", "list", "--expand-tasks", "--limit", "1000",
    "--offset", "0", "-p", PROFILE, "-o", "json",
)
JOB_COMMAND_PREFIX = (
    "databricks", "jobs", "list", "--expand-tasks", "--limit", "1000",
)

SECRET_KEY_RE = re.compile(
    r"token|secret|password|cookie|authorization|credential|private.?key|"
    r"access.?key|client.?secret|refresh.?token|session.?key|signature|api.?key|sas.?token",
    re.IGNORECASE,
)
BEARER_RE = re.compile(r"(?i)\bBearer\s+[^\s,;\"']+")
TOKEN_RE = re.compile(r"\bdapi[0-9a-fA-F]{32,}\b")
JWT_RE = re.compile(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b")
KEY_VALUE_SECRET_RE = re.compile(
    r"(?i)(token|secret|password|cookie|authorization|credential|signature|api.?key|sas.?token)"
    r"\s*[:=]\s*[^\s,;]+"
)
MAX_ERROR_CHARS = 3500
COMMAND_TIMEOUT_SECONDS = 60


@dataclass(frozen=True)
class CheckSpec:
    name: str
    argv: tuple[str, ...]
    projection: str


def _cli_args(argv: tuple[str, ...]) -> tuple[str, ...]:
    if not argv:
        return ()
    return (Path(argv[0]).name.lower(), *argv[1:])


def command_is_allowed(argv: tuple[str, ...] | list[str]) -> bool:
    """Return True only for the bridge's fixed, read-only CLI operations."""

    args = _cli_args(tuple(argv))
    if args in {
        _cli_args(PROFILE_COMMAND),
        _cli_args(IDENTITY_COMMAND),
        _cli_args(CATALOG_COMMAND),
        _cli_args(WAREHOUSE_COMMAND),
        _cli_args(CLUSTER_COMMAND),
        *(_cli_args(command) for _, command in SCHEMA_COMMANDS),
        *(_cli_args(command) for _, command in TABLE_COMMANDS),
    }:
        return True

    if (
        len(args) == 12
        and args[:6] == JOB_COMMAND_PREFIX
        and args[6] == "--offset"
        and args[7].isdigit()
        and int(args[7]) <= 100000
        and int(args[7]) % 1000 == 0
        and args[8:] == ("-p", PROFILE, "-o", "json")
    ):
        return True

    # Grants are the only paginated requests. The opaque page token can only be
    # supplied internally from a prior GET response; no shell is involved.
    if len(args) < 9 or args[:2] != ("databricks", "grants"):
        return False
    if args[2] not in {"get", "get-effective"}:
        return False
    if (args[3], args[4]) not in SECURABLES:
        return False
    required = (
        "--max-results", "1000", "-p", PROFILE, "-o", "json",
    )
    suffix = args[5:]
    if suffix == required:
        return True
    if (
        len(suffix) == len(required) + 2
        and suffix[:2] == ("--max-results", "1000")
        and suffix[2] == "--page-token"
        and bool(suffix[3])
        and suffix[4:] == ("-p", PROFILE, "-o", "json")
    ):
        return True
    return False


def sanitize_text(value: str) -> str:
    text = BEARER_RE.sub("Bearer [REDACTED]", value)
    text = TOKEN_RE.sub("[REDACTED_TOKEN]", text)
    text = JWT_RE.sub("[REDACTED_JWT]", text)
    text = KEY_VALUE_SECRET_RE.sub(lambda match: f"{match.group(1)}=[REDACTED]", text)
    return text[:MAX_ERROR_CHARS]


def sanitize(value: Any, key: str | None = None) -> Any:
    if key and SECRET_KEY_RE.search(key):
        return "[REDACTED]"
    if isinstance(value, dict):
        return {str(k): sanitize(v, str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [sanitize(item) for item in value]
    if isinstance(value, str):
        return sanitize_text(value)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return sanitize_text(str(value))


def parse_json_output(stdout: str) -> Any:
    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        for index, char in enumerate(stdout):
            if char in "[{":
                try:
                    return json.loads(stdout[index:])
                except json.JSONDecodeError:
                    continue
    raise ValueError("CLI output was not valid JSON.")


def parse_profile_validity(stdout: str, profile: str = PROFILE) -> bool | None:
    info = parse_profile_info(stdout, profile)
    return info["valid"] if info else None


def parse_profile_info(stdout: str, profile: str = PROFILE) -> dict | None:
    for line in stdout.splitlines():
        match = re.match(
            rf"^\s*{re.escape(profile)}(?:\s+\([^)]*\))?\s+(https?://\S+)\s+(YES|NO)\s*$",
            line,
            re.IGNORECASE,
        )
        if match:
            return {"host": sanitize_text(match.group(1)), "valid": match.group(2).upper() == "YES"}
    return None


def _run(argv: tuple[str, ...]) -> subprocess.CompletedProcess[str]:
    if not command_is_allowed(argv):
        raise PermissionError("Blocked command outside the read-only allowlist.")
    return subprocess.run(
        list(argv),
        shell=False,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=COMMAND_TIMEOUT_SECONDS,
        check=False,
    )


def _classify_error(stderr: str, stdout: str, returncode: int) -> tuple[str, str]:
    combined = (stderr + "\n" + stdout).lower()
    if "403" in combined or "permission denied" in combined or "forbidden" in combined:
        return "PERMISSION_DENIED", "The current identity was denied this check."
    if "404" in combined or "not found" in combined or "does not exist" in combined:
        return "NOT_FOUND_OR_NOT_VISIBLE", (
            "The object was not returned to this identity; this does not prove absence."
        )
    if returncode:
        return "CLI_ERROR", "The read-only CLI request failed."
    return "OUTPUT_ERROR", "The response could not be interpreted safely."


def _record_failure(name: str, kind: str, stderr: str, stdout: str, returncode: int) -> dict:
    error_text = sanitize_text((stderr or stdout or f"exit code {returncode}").strip())
    error_class, interpretation = _classify_error(stderr, stdout, returncode)
    return {
        "check_name": name,
        "status": "FAILURE",
        "sanitized_output": {"failure_class": error_class},
        "error_details": f"{interpretation} {error_text}".strip(),
    }


def _pick(mapping: Any, fields: tuple[str, ...]) -> dict:
    if not isinstance(mapping, dict):
        return {"response_type": type(mapping).__name__}
    return {field: sanitize(mapping[field], field) for field in fields if field in mapping}


def _project_identity(data: Any) -> dict:
    return _pick(data, ("id", "userName", "displayName", "active", "externalId", "applicationId"))


def _project_catalog(data: Any) -> dict:
    return _pick(
        data,
        ("name", "full_name", "comment", "owner", "storage_root", "storage_location",
         "provider_name", "isolation_mode", "metastore_id", "created_at", "updated_at"),
    )


def _project_schema(data: Any) -> dict:
    return _pick(
        data,
        ("name", "full_name", "catalog_name", "comment", "owner", "storage_root",
         "storage_location", "properties", "created_at", "updated_at"),
    )


def _project_table(data: Any) -> dict:
    result = _pick(
        data,
        ("name", "full_name", "catalog_name", "schema_name", "table_type",
         "data_source_format", "storage_location", "owner", "comment", "properties",
         "partition_columns", "created_at", "updated_at", "delta_features"),
    )
    columns = data.get("columns") if isinstance(data, dict) else None
    if isinstance(columns, list):
        result["columns"] = [
            _pick(column, ("name", "type_name", "type_text", "nullable", "comment", "position"))
            for column in columns
        ]
    return result


def _project_grants(data: Any) -> dict:
    if not isinstance(data, dict):
        return {"response_type": type(data).__name__, "assignments": []}
    possible = ("privilege_assignments", "permissions", "assignments")
    source_key = next((key for key in possible if isinstance(data.get(key), list)), None)
    assignments = data.get(source_key, []) if source_key else []
    projected = []
    for assignment in assignments:
        projected.append(
            _pick(
                assignment,
                ("principal", "privileges", "inherited_from_type", "inherited_from_name"),
            )
        )
    return {
        "assignments": projected,
        "assignment_count": len(projected),
        "response_fields": sorted(k for k in data if k != "next_page_token"),
        "empty_response_note": (
            "An empty or unrecognized payload is not interpreted as proof of no grants."
            if not projected
            else None
        ),
    }


def _project_warehouses(data: Any) -> dict:
    items = data.get("warehouses", []) if isinstance(data, dict) else []
    if not isinstance(items, list):
        items = []
    return {
        "warehouses": [
            _pick(item, ("id", "name", "state", "warehouse_type", "cluster_size",
                         "min_num_clusters", "max_num_clusters", "auto_stop_mins",
                         "creator_name", "enable_serverless_compute"))
            for item in items if isinstance(item, dict)
        ],
        "response_fields": sorted(data) if isinstance(data, dict) else [],
        "visibility_note": (
            "No visible rows returned; this is not proof that no warehouses exist."
            if not items else None
        ),
    }


def _project_clusters(data: Any) -> dict:
    items = data.get("clusters", []) if isinstance(data, dict) else []
    if not isinstance(items, list):
        items = []
    return {
        "clusters": [
            _pick(item, ("cluster_id", "cluster_name", "state", "spark_version",
                         "creator_user_name", "cluster_source", "driver_node_type_id",
                         "node_type_id", "autotermination_minutes"))
            for item in items if isinstance(item, dict)
        ],
        "response_fields": sorted(data) if isinstance(data, dict) else [],
        "visibility_note": (
            "No visible rows returned; this is not proof that no clusters exist."
            if not items else None
        ),
    }


def _project_jobs(data: Any) -> dict:
    items = data.get("jobs", []) if isinstance(data, dict) else []
    jobs = []
    for item in items:
        if not isinstance(item, dict):
            continue
        settings = item.get("settings") if isinstance(item.get("settings"), dict) else {}
        job_clusters = settings.get("job_clusters") or []
        tasks = settings.get("tasks") or []
        jobs.append({
            "job_id": item.get("job_id"),
            "creator_user_name": sanitize(item.get("creator_user_name")),
            "run_as": _pick(item.get("run_as", {}), ("user_name", "service_principal_name")),
            "name": sanitize(settings.get("name")),
            "job_clusters": [
                {
                    "job_cluster_key": sanitize(cluster.get("job_cluster_key")),
                    "spark_version": sanitize(
                        (cluster.get("new_cluster") or {}).get("spark_version")
                        if isinstance(cluster.get("new_cluster"), dict) else None
                    ),
                }
                for cluster in job_clusters if isinstance(cluster, dict)
            ],
            "tasks": [
                {
                    **_pick(task, (
                        "task_key", "existing_cluster_id", "job_cluster_key", "environment_key"
                    )),
                    "spark_version": sanitize(
                        (task.get("new_cluster") or {}).get("spark_version")
                        if isinstance(task.get("new_cluster"), dict) else None
                    ),
                }
                for task in tasks if isinstance(task, dict)
            ],
        })
    return {
        "jobs": jobs,
        "response_fields": sorted(data) if isinstance(data, dict) else [],
        "visibility_note": "No visible jobs returned; this is not proof that no jobs exist." if not jobs else None,
    }


PROJECTORS = {
    "identity": _project_identity,
    "catalog": _project_catalog,
    "schema": _project_schema,
    "table": _project_table,
    "grants": _project_grants,
    "warehouses": _project_warehouses,
    "clusters": _project_clusters,
    "jobs": _project_jobs,
}


def fixed_read_checks() -> tuple[CheckSpec, ...]:
    checks = [CheckSpec("current_user", IDENTITY_COMMAND, "identity")]
    checks.append(CheckSpec("catalog_anvesh", CATALOG_COMMAND, "catalog"))
    checks.extend(CheckSpec(name, command, "schema") for name, command in SCHEMA_COMMANDS)
    checks.extend(CheckSpec(name, command, "table") for name, command in TABLE_COMMANDS)
    checks.extend((
        CheckSpec("sql_warehouses", WAREHOUSE_COMMAND, "warehouses"),
        CheckSpec("existing_clusters_runtime", CLUSTER_COMMAND, "clusters"),
        CheckSpec("job_runtime_metadata", JOB_COMMAND, "jobs"),
    ))
    for securable_type, full_name in SECURABLES:
        name = f"grants_direct:{securable_type}:{full_name}"
        command = (
            "databricks", "grants", "get", securable_type, full_name,
            "--max-results", "1000", "-p", PROFILE, "-o", "json",
        )
        checks.append(CheckSpec(name, command, "grants"))
        name = f"grants_effective:{securable_type}:{full_name}"
        command = (
            "databricks", "grants", "get-effective", securable_type, full_name,
            "--max-results", "1000", "-p", PROFILE, "-o", "json",
        )
        checks.append(CheckSpec(name, command, "grants"))
    return tuple(checks)


def _run_check(check: CheckSpec) -> dict:
    try:
        result = _run(check.argv)
    except (OSError, subprocess.TimeoutExpired, PermissionError) as error:
        return _record_failure(check.name, "CLI", str(error), "", 1)
    if result.returncode != 0:
        return _record_failure(check.name, "CLI", result.stderr, result.stdout, result.returncode)
    try:
        parsed = parse_json_output(result.stdout)
    except ValueError as error:
        return _record_failure(check.name, "PARSE", result.stderr, str(error), 0)
    return {
        "check_name": check.name,
        "status": "SUCCESS",
        "sanitized_output": sanitize(PROJECTORS[check.projection](parsed)),
        "error_details": None,
    }


def _run_grants_paginated(check: CheckSpec) -> dict:
    pages = []
    page_token = None
    seen_tokens: set[str] = set()
    for _ in range(100):
        argv = check.argv
        if page_token:
            argv = (
                *check.argv[:7], "--page-token", page_token, *check.argv[7:]
            )
        try:
            result = _run(argv)
        except (OSError, subprocess.TimeoutExpired, PermissionError) as error:
            return _record_failure(check.name, "CLI", str(error), "", 1)
        if result.returncode != 0:
            return _record_failure(
                check.name, "CLI", result.stderr, result.stdout, result.returncode
            )
        try:
            parsed = parse_json_output(result.stdout)
        except ValueError as error:
            return _record_failure(check.name, "PARSE", result.stderr, str(error), 0)
        pages.append(PROJECTORS["grants"](parsed))
        token = parsed.get("next_page_token") if isinstance(parsed, dict) else None
        if not token:
            return {
                "check_name": check.name,
                "status": "SUCCESS",
                "sanitized_output": sanitize({"pages": pages, "pages_read": len(pages)}),
                "error_details": None,
            }
        if token in seen_tokens:
            return _record_failure(
                check.name, "PAGINATION", "Repeated pagination token; stopped safely.", "", 1
            )
        seen_tokens.add(token)
        page_token = token
    return _record_failure(
        check.name, "PAGINATION", "Page limit reached before pagination completed.", "", 1
    )


def _run_jobs_paginated(check: CheckSpec) -> dict:
    all_jobs = []
    offset = 0
    for _ in range(100):
        argv = (*check.argv[:7], str(offset), *check.argv[8:])
        try:
            result = _run(argv)
        except (OSError, subprocess.TimeoutExpired, PermissionError) as error:
            return _record_failure(check.name, "CLI", str(error), "", 1)
        if result.returncode != 0:
            return _record_failure(check.name, "CLI", result.stderr, result.stdout, result.returncode)
        try:
            parsed = parse_json_output(result.stdout)
        except ValueError as error:
            return _record_failure(check.name, "PARSE", result.stderr, str(error), 0)
        page_jobs = parsed.get("jobs", []) if isinstance(parsed, dict) else []
        if not isinstance(page_jobs, list):
            return _record_failure(check.name, "PARSE", "Jobs response has an invalid jobs field.", "", 0)
        all_jobs.extend(page_jobs)
        if len(page_jobs) < 1000:
            return {
                "check_name": check.name,
                "status": "SUCCESS",
                "sanitized_output": sanitize(_project_jobs({"jobs": all_jobs})),
                "error_details": None,
            }
        offset += len(page_jobs)
    return _record_failure(check.name, "PAGINATION", "Job page limit reached.", "", 1)


def _compare_manifest_schema(checks: list[dict]) -> dict:
    table_check = next(
        (item for item in checks if item.get("check_name") == f"table:{MANIFEST_TABLE}"),
        None,
    )
    if not table_check or table_check.get("status") != "SUCCESS":
        return {
            "check_name": "manifest_schema_compatibility",
            "status": "FAILURE",
            "sanitized_output": {"comparison": "NOT_VERIFIED"},
            "error_details": "Manifest table metadata was not accessible; no compatibility conclusion was made.",
        }
    columns = table_check.get("sanitized_output", {}).get("columns")
    if not isinstance(columns, list):
        return {
            "check_name": "manifest_schema_compatibility",
            "status": "FAILURE",
            "sanitized_output": {"comparison": "NOT_VERIFIED"},
            "error_details": "Manifest table response did not include inspectable columns.",
        }
    actual = {}
    type_aliases = {"long": "bigint", "integer": "int"}
    for column in columns:
        if isinstance(column, dict) and isinstance(column.get("name"), str):
            type_value = column.get("type_name") or column.get("type_text")
            if isinstance(type_value, str):
                normalized_type = type_value.strip().lower()
                actual[column["name"]] = type_aliases.get(normalized_type, normalized_type)
    missing = sorted(set(MANIFEST_SCHEMA) - set(actual))
    mismatched = {
        name: {"expected": expected, "actual": actual.get(name)}
        for name, expected in MANIFEST_SCHEMA.items()
        if name in actual and actual[name] != expected
    }
    compatible = not missing and not mismatched
    return {
        "check_name": "manifest_schema_compatibility",
        "status": "SUCCESS" if compatible else "FAILURE",
        "sanitized_output": {
            "comparison": "REQUIRED_COLUMNS_COMPATIBLE" if compatible else "INCOMPATIBLE",
            "missing_columns": missing,
            "mismatched_types": mismatched,
            "additional_columns": sorted(set(actual) - set(MANIFEST_SCHEMA)),
        },
        "error_details": None if compatible else "The existing manifest schema does not match the adapter's required columns/types.",
    }


def _auth_check() -> tuple[dict, bool]:
    try:
        result = _run(PROFILE_COMMAND)
    except (OSError, subprocess.TimeoutExpired, PermissionError) as error:
        return _record_failure("auth_profile_status", "CLI", str(error), "", 1), False
    profile_info = parse_profile_info(result.stdout)
    valid = profile_info["valid"] if profile_info else None
    if result.returncode != 0 or valid is not True:
        details = (
            "mobility-dev was not reported Valid: YES; workspace checks were not run."
            if valid is not True
            else sanitize_text(result.stderr)
        )
        return ({
            "check_name": "auth_profile_status",
            "status": "FAILURE",
        "sanitized_output": {"profile": PROFILE, "valid": valid},
            "error_details": details,
        }, False)
    return ({
        "check_name": "auth_profile_status",
        "status": "SUCCESS",
        "sanitized_output": {"profile": PROFILE, "valid": True, "configured_host": profile_info["host"]},
        "error_details": None,
    }, True)


def _write_report(root: Path, checks: list[dict], overall_status: str) -> Path:
    output_dir = root / "reports" / "databricks_preflight"
    output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc)
    report = {
        "generated_at_utc": timestamp.isoformat(timespec="microseconds").replace("+00:00", "Z"),
        "profile": PROFILE,
        "overall_status": overall_status,
        "checks": checks,
        "safety": {
            "workspace_writes_performed": False,
            "notebooks_or_jobs_executed": False,
            "raw_credentials_collected": False,
        },
    }
    path = output_dir / f"preflight_{timestamp.strftime('%Y%m%dT%H%M%S_%fZ')}.json"
    path.write_text(json.dumps(sanitize(report), indent=2, ensure_ascii=False), encoding="utf-8")
    return path


def run_preflight(root: Path | None = None) -> tuple[int, Path]:
    project_root = root or Path(__file__).resolve().parents[1]
    checks = []
    auth_result, authenticated = _auth_check()
    checks.append(auth_result)
    if not authenticated:
        path = _write_report(project_root, checks, "BLOCKED_AUTHENTICATION")
        return 2, path

    for check in fixed_read_checks():
        if check.name.startswith("grants_"):
            checks.append(_run_grants_paginated(check))
        elif check.name == "job_runtime_metadata":
            checks.append(_run_jobs_paginated(check))
        else:
            checks.append(_run_check(check))

    checks.append(_compare_manifest_schema(checks))

    overall = "SUCCESS" if all(check["status"] == "SUCCESS" for check in checks) else "COMPLETED_WITH_ERRORS"
    path = _write_report(project_root, checks, overall)
    return (0 if overall == "SUCCESS" else 1), path


def main() -> int:
    if len(sys.argv) != 1:
        print("This restricted bridge does not accept arguments.")
        return 64
    try:
        exit_code, path = run_preflight()
    except Exception:
        # Do not print exception details that could contain unreviewed output.
        print("Preflight bridge failed before producing a report.")
        return 1
    print(f"Sanitized read-only preflight report: {path}")
    if exit_code == 2:
        print("Authentication invalid; no workspace checks were attempted.")
    elif exit_code == 1:
        print("Preflight completed with one or more failed/inaccessible checks.")
    else:
        print("Read-only preflight completed successfully.")
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
