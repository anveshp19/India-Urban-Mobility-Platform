# Phase 0 — Read-Only Evidence Execution Guide

**Mode:** Evidence collection only. No notebooks, SQL, Databricks commands, or workspace operations were executed while preparing this guide. The current user must explicitly run any SQL below. Do not modify any Bronze, Silver, Gold, audit, monitoring, or quality table.

## 1. Completed checks and evidence to reuse

| Check | Evidence on hand | Status / limit |
|---|---|---|
| Check 1 baseline counts | `bronze_check1_results/counts_comparison.txt` and `counts_result.json`; all ten table counts matched and totalled 70,478. | **PASS as of the saved collection only.** It is historical, not a fresh pre-change count. |
| Check 1 Delta history | `bronze_check1_results/history_summary.csv`; latest saved versions: stops 32, routes 48, others 29; timestamps are 2026-11-24 UTC. | **Completed historically.** Does not establish current versions or that old files remain restorable. |
| Current workspace identity | Latest `bronze_check2_final_retry_results/run_7019_3237/current_user.json` identifies `anveshp222002@gmail.com` and lists direct `users` and `admins` groups. | **Verified for the collector identity.** Does not establish job `run_as`, Unity Catalog admin, or AWS identity. Do not rerun. |
| Active Bronze ownership | New live SQL result supplied by the user: ten rows, SUCCEEDED, untruncated; all ten tables including `bronze_stops` owned by `anveshp222002@gmail.com`. | **Verified.** The response itself is not in the local evidence folder; the saved `bronze_ownership_request.json` is only the request. Do not rerun solely to recollect ownership. |
| Catalog/default metadata and table snapshots | Existing Check 2 and metadata snapshot evidence; `anvesh` and `anvesh.default` exist, and prior metadata indicates managed Delta tables. | **Reuse.** Do not repeat general inventory. The saved default schema result exists in the latest retry folder. |
| Metastore/storage visibility | Latest retry contains AWS metastore metadata and a Databricks-managed S3 external-location record. | **Configuration visible, authorization unverified.** This does not prove access for any job identity or customer AWS policy. |
| Latest Check 2 collector | `bronze_check2_final_retry_results/run_7019_3237/overall_status.txt` is `COLLECTION_INCOMPLETE` with two recorded failures. The two staging/control schema GETs exited 1 with “does not exist”; their classification explicitly says not administrator-level proof. | **Incomplete.** Schemas are not found to the collector identity; no schema creation is authorized. |
| Latest visible job inventory | Retry pagination status is `COMPLETE: no next token`, but `jobs_list_page_0.json` is `{}` and `jobs_ids.txt` is empty. | **Not an inventory pass.** Complete pagination of an empty response is still only what this caller could see. |
| Grants responses | Latest catalog grants page shows `account users` → `BROWSE`; default schema and table grants pages contain `{}`. | **Insufficient evidence.** Empty responses do not establish absence or effective privileges for jobs. UC-admin check remains pending. |
| Check 2 current-user/default-schema gaps in older reports | Older `bronze_check2_review.md` says those result files were missing. Later `bronze_check2_final_results` and `run_7019_3237` contain `current_user.json`; latest retry also contains `schema_default.json`. | **Superseded by later results.** Do not repeat these checks based on the stale review text. |

## 2. Pending checks

1. **Fresh row counts:** required immediately before implementation. Collect with the SELECT below in the current user's normal SQL context.
2. **Fresh Delta versions/history:** required by the implementation plan but **blocked by the SELECT-only rule**. `DESCRIBE HISTORY` is not a SELECT statement. The Unity Catalog table GET endpoint exposes table metadata, not the latest Delta commit history. Do not run history SQL under this instruction. The last available versions remain the 2026-11-24 snapshot.
3. **Complete job/pipeline inventory, run-as identities, and workspace ACLs:** workspace administrator evidence required. Latest retry says jobs pagination is complete, but its response is `{}`; this only reflects what that request could see.
4. **Staging/control schemas and effective UC grants:** Unity Catalog administrator evidence required. The latest calls returned exit code 1 and “Schema ... does not exist” to the current caller; classify as **not found to caller**, not authoritative metastore-wide absence. Empty grants `{}` are not proof of no grants.
5. **Managed-storage authorization:** UC administrator must map the managed path to the actual execution identities. AWS administrator is conditional on customer-managed storage; existing artifacts identify a Databricks-managed location but do not establish all effective authorization.
6. **Actual runtime:** workspace administrator must provide the configured and recent execution runtime for relevant jobs/pipelines. `bronze_stop_times` `TIME(6)` / `timeType-preview` still needs a separately approved disposable compatibility test.
7. **Checkpoint, replacement, restore, and concurrency capability:** cannot be proven by read-only metadata. These tests require a separate explicit approval and disposable objects; never use active Bronze tables.

## 3. Local output handling and CLI conventions

Use normal Windows CMD and the existing `mobility-dev` profile. Authentication has already been verified, so do not run login or repeat profile checks. Administrators must use their own preconfigured profile if they do not have `mobility-dev`; never share credentials.

Create new local output directories under `%USERPROFILE%`; do not write into or overwrite any existing Check 1/Check 2 result folder or project file. Replace the example date with the collection date.

```cmd
set "PROFILE=mobility-dev"
set "OUT=%USERPROFILE%\phase0_user_20261125"
if not exist "%OUT%" md "%OUT%"
```

For individual API reads, retain JSON, stderr, and exit code separately:

```cmd
databricks api get "/api/..." -p "%PROFILE%" -o json > "%OUT%\name.json" 2> "%OUT%\name.stderr.txt"
set "RC=%ERRORLEVEL%"
> "%OUT%\name.exitcode.txt" echo %RC%
```

Run the command and exit-code lines separately, not inside a parenthesized block. For pagination, keep each page in a separate file and continue until `next_page_token` is absent. An empty page with a next token is not the end. Preserve raw responses and any error body. Never infer absence from `{}`, `[]`, a missing field, or a permission error.

The CLI command form matches the saved Check 1/2 collectors and the [Databricks CLI API command reference](https://docs.databricks.com/aws/en/dev-tools/cli/reference/api-commands). The REST paths below are read-only `GET`s except for the SQL Statement API POST, which is used only to submit the user's explicitly approved read-only SELECT.

## 4. Current workspace user — exact commands

### 4.1 Fresh row counts: user must execute this SELECT

Use the existing SQL warehouse `d0bf294c51f5c6f5` only if it remains available. Do not create/change a warehouse. The simplest method is Databricks SQL Editor: paste and execute the query below yourself, then save/export the result and statement metadata into the new local output folder.

```sql
SELECT 'bronze_stops' AS table_name, COUNT(*) AS row_count FROM anvesh.default.bronze_stops
UNION ALL SELECT 'bronze_routes', COUNT(*) FROM anvesh.default.bronze_routes
UNION ALL SELECT 'bronze_agency', COUNT(*) FROM anvesh.default.bronze_agency
UNION ALL SELECT 'bronze_calendar', COUNT(*) FROM anvesh.default.bronze_calendar
UNION ALL SELECT 'bronze_trips', COUNT(*) FROM anvesh.default.bronze_trips
UNION ALL SELECT 'bronze_stop_times', COUNT(*) FROM anvesh.default.bronze_stop_times
UNION ALL SELECT 'bronze_shapes', COUNT(*) FROM anvesh.default.bronze_shapes
UNION ALL SELECT 'bronze_fare_attributes', COUNT(*) FROM anvesh.default.bronze_fare_attributes
UNION ALL SELECT 'bronze_fare_rules', COUNT(*) FROM anvesh.default.bronze_fare_rules
UNION ALL SELECT 'bronze_feed_info', COUNT(*) FROM anvesh.default.bronze_feed_info
```

For a CMD/API submission instead, save the following JSON as `%OUT%\counts_request.json` using a local text editor. The `statement` is the same read-only SELECT with line breaks removed:

```json
{"warehouse_id":"d0bf294c51f5c6f5","statement":"SELECT 'bronze_stops' AS table_name, COUNT(*) AS row_count FROM anvesh.default.bronze_stops UNION ALL SELECT 'bronze_routes', COUNT(*) FROM anvesh.default.bronze_routes UNION ALL SELECT 'bronze_agency', COUNT(*) FROM anvesh.default.bronze_agency UNION ALL SELECT 'bronze_calendar', COUNT(*) FROM anvesh.default.bronze_calendar UNION ALL SELECT 'bronze_trips', COUNT(*) FROM anvesh.default.bronze_trips UNION ALL SELECT 'bronze_stop_times', COUNT(*) FROM anvesh.default.bronze_stop_times UNION ALL SELECT 'bronze_shapes', COUNT(*) FROM anvesh.default.bronze_shapes UNION ALL SELECT 'bronze_fare_attributes', COUNT(*) FROM anvesh.default.bronze_fare_attributes UNION ALL SELECT 'bronze_fare_rules', COUNT(*) FROM anvesh.default.bronze_fare_rules UNION ALL SELECT 'bronze_feed_info', COUNT(*) FROM anvesh.default.bronze_feed_info","wait_timeout":"50s","on_wait_timeout":"CONTINUE","disposition":"INLINE","format":"JSON_ARRAY"}
```

Then run these CMD commands yourself:

```cmd
databricks api post /api/2.0/sql/statements -p "%PROFILE%" -o json --json "@%OUT%\counts_request.json" > "%OUT%\counts_submit.json" 2> "%OUT%\counts_submit.stderr.txt"
set "RC=%ERRORLEVEL%"
> "%OUT%\counts_submit.exitcode.txt" echo %RC%
```

Read the returned `statement_id` from `counts_submit.json`. Poll only that ID until the state is `SUCCEEDED` or terminal failure:

```cmd
databricks api get "/api/2.0/sql/statements/STATEMENT_ID" -p "%PROFILE%" -o json > "%OUT%\counts_result.json" 2> "%OUT%\counts_result.stderr.txt"
set "RC=%ERRORLEVEL%"
> "%OUT%\counts_result.exitcode.txt" echo %RC%
```

Replace `STATEMENT_ID` with the returned ID. If state is `PENDING`/`RUNNING`, repeat the GET into a new poll file. Preserve the final response and result chunks if the SQL API does not return inline data. Do not report PASS for non-SUCCEEDED, truncated, missing, duplicate, or incomplete rows.

**Expected:** exactly ten table rows; compare each with the historical values in §1, total 70,478. Record the statement ID, status, execution time, warehouse ID, result completeness, and current counts. A mismatch is a new finding; do not alter the tables to force a match.

### 4.2 Delta versions: do not run under the current SQL restriction

The previous Check 1 versions are available in `bronze_check1_results/history_summary.csv`. The plan requires fresh versions, but obtaining them conventionally requires `DESCRIBE HISTORY`, which is not a SELECT. Do **not** run `DESCRIBE HISTORY`, `SHOW TBLPROPERTIES`, or any non-SELECT SQL under the current instruction. A read-only `GET /api/2.1/unity-catalog/tables/<full_name>?include_delta_metadata=true` can return table metadata, but it is not a substitute for a latest history version. Mark fresh versions/timestamps **PENDING — blocked by allowed-SQL scope**. Phase 0 cannot claim this evidence is complete until an allowed read-only version source is explicitly authorized/provided.

## 5. Workspace administrator — exact read-only commands

Use a new admin output folder and the administrator's own profile. The workspace administrator must confirm inventory visibility and include manually run notebooks and external orchestration; API results alone cannot enumerate external systems.

```cmd
set "PROFILE=ADMIN_PROFILE"
set "OUT=%USERPROFILE%\phase0_workspace_admin_20261125"
if not exist "%OUT%" md "%OUT%"
databricks api get "/api/2.2/jobs/list?limit=100" -p "%PROFILE%" -o json > "%OUT%\jobs_page_0.json" 2> "%OUT%\jobs_page_0.stderr.txt"
set "RC=%ERRORLEVEL%"
> "%OUT%\jobs_page_0.exitcode.txt" echo %RC%
databricks api get "/api/2.0/pipelines?max_results=100" -p "%PROFILE%" -o json > "%OUT%\pipelines_page_0.json" 2> "%OUT%\pipelines_page_0.stderr.txt"
set "RC=%ERRORLEVEL%"
> "%OUT%\pipelines_page_0.exitcode.txt" echo %RC%
```

Repeat each list GET with its `next_page_token` until absent. For every related job, save full detail (and all task pages):

```cmd
databricks api get "/api/2.2/jobs/get?job_id=JOB_ID" -p "%PROFILE%" -o json > "%OUT%\job_JOB_ID_page_0.json" 2> "%OUT%\job_JOB_ID_page_0.stderr.txt"
databricks api get "/api/2.0/permissions/jobs/JOB_ID" -p "%PROFILE%" -o json > "%OUT%\job_permissions_JOB_ID.json" 2> "%OUT%\job_permissions_JOB_ID.stderr.txt"
databricks api get "/api/2.2/jobs/runs/list?job_id=JOB_ID&limit=25" -p "%PROFILE%" -o json > "%OUT%\job_runs_JOB_ID.json" 2> "%OUT%\job_runs_JOB_ID.stderr.txt"
databricks api get "/api/2.2/jobs/runs/get?run_id=RUN_ID" -p "%PROFILE%" -o json > "%OUT%\job_run_RUN_ID.json" 2> "%OUT%\job_run_RUN_ID.stderr.txt"
```

For each relevant pipeline, save:

```cmd
databricks api get "/api/2.0/pipelines/PIPELINE_ID" -p "%PROFILE%" -o json > "%OUT%\pipeline_PIPELINE_ID.json" 2> "%OUT%\pipeline_PIPELINE_ID.stderr.txt"
databricks api get "/api/2.0/permissions/pipelines/PIPELINE_ID" -p "%PROFILE%" -o json > "%OUT%\pipeline_permissions_PIPELINE_ID.json" 2> "%OUT%\pipeline_permissions_PIPELINE_ID.stderr.txt"
```

For notebooks 00/04/08 and their containing directory, obtain workspace object IDs with `GET /api/2.0/workspace/get-status?path=<URL_ENCODED_PATH>`, then:

```cmd
databricks api get "/api/2.0/permissions/notebooks/NOTEBOOK_OBJECT_ID" -p "%PROFILE%" -o json > "%OUT%\notebook_permissions_NOTEBOOK_OBJECT_ID.json" 2> "%OUT%\notebook_permissions_NOTEBOOK_OBJECT_ID.stderr.txt"
databricks api get "/api/2.0/permissions/directories/DIRECTORY_OBJECT_ID" -p "%PROFILE%" -o json > "%OUT%\directory_permissions_DIRECTORY_OBJECT_ID.json" 2> "%OUT%\directory_permissions_DIRECTORY_OBJECT_ID.stderr.txt"
```

If job compute is an existing cluster, inspect its configuration with `GET /api/2.0/clusters/get?cluster_id=CLUSTER_ID`; for the known SQL warehouse, use `GET /api/2.0/sql/warehouses/d0bf294c51f5c6f5`. Return `creator_user_name`, ACL owner, configured `settings.run_as`, effective `run_as_user_name`, task paths, schedules/triggers, concurrency settings, recent run identity, runtime, access mode, timeout/cancellation behavior, and all manual/external writers. Do not infer job absence from the latest retry's `{}` jobs response.

## 6. Unity Catalog administrator — exact read-only commands

Use the UC/metastore administrator's own profile and a new output folder. Existing catalog/default schema metadata and the catalog's visible managed-storage location are already in the Check 2 artifacts; focus on authoritative staging/control status, effective grants, and mapping to the actual run identities.

```cmd
set "PROFILE=UC_ADMIN_PROFILE"
set "OUT=%USERPROFILE%\phase0_uc_admin_20261125"
if not exist "%OUT%" md "%OUT%"
databricks api get "/api/2.1/unity-catalog/schemas/anvesh.bronze_staging" -p "%PROFILE%" -o json > "%OUT%\staging_schema.json" 2> "%OUT%\staging_schema.stderr.txt"
set "RC=%ERRORLEVEL%"
> "%OUT%\staging_schema.exitcode.txt" echo %RC%
databricks api get "/api/2.1/unity-catalog/schemas/anvesh.bronze_control" -p "%PROFILE%" -o json > "%OUT%\control_schema.json" 2> "%OUT%\control_schema.stderr.txt"
set "RC=%ERRORLEVEL%"
> "%OUT%\control_schema.exitcode.txt" echo %RC%
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/catalog/anvesh?page_size=0" -p "%PROFILE%" -o json > "%OUT%\catalog_grants_page_0.json" 2> "%OUT%\catalog_grants_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/schema/anvesh.default?page_size=0" -p "%PROFILE%" -o json > "%OUT%\default_grants_page_0.json" 2> "%OUT%\default_grants_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/schema/anvesh.bronze_staging?page_size=0" -p "%PROFILE%" -o json > "%OUT%\staging_grants_page_0.json" 2> "%OUT%\staging_grants_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/schema/anvesh.bronze_control?page_size=0" -p "%PROFILE%" -o json > "%OUT%\control_grants_page_0.json" 2> "%OUT%\control_grants_page_0.stderr.txt"
```

Capture effective grants for every active Bronze table and audit/report tables (`bronze_ingestion_audit`, `bronze_quality_report`, `bronze_quality_history`) using this CMD batch-file loop; save and inspect every page token:

```cmd
setlocal EnableDelayedExpansion
for %%T in (bronze_stops bronze_routes bronze_agency bronze_calendar bronze_trips bronze_stop_times bronze_shapes bronze_fare_attributes bronze_fare_rules bronze_feed_info bronze_ingestion_audit bronze_quality_report bronze_quality_history) do (
  databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/table/anvesh.default.%%T?page_size=0" -p "%PROFILE%" -o json > "%OUT%\table_%%T_page_0.json" 2> "%OUT%\table_%%T_page_0.stderr.txt"
  set "RC=!ERRORLEVEL!"
  > "%OUT%\table_%%T_page_0.exitcode.txt" echo !RC!
)
endlocal
```

Also collect effective grants for source volume `anvesh.default.test` and the already visible managed location/credential; use returned tokens until pagination is complete:

```cmd
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/volume/anvesh.default.test?page_size=0" -p "%PROFILE%" -o json > "%OUT%\source_volume_grants_page_0.json" 2> "%OUT%\source_volume_grants_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/external_location/__databricks_managed_storage_location?page_size=0" -p "%PROFILE%" -o json > "%OUT%\managed_location_grants_page_0.json" 2> "%OUT%\managed_location_grants_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/storage_credential/__databricks_managed_storage_credential?page_size=0" -p "%PROFILE%" -o json > "%OUT%\managed_credential_grants_page_0.json" 2> "%OUT%\managed_credential_grants_page_0.stderr.txt"
```

For each actual job/service principal and manual writer returned by the workspace administrator, repeat the relevant effective-permissions GET with `&principal=<URL_ENCODED_PRINCIPAL>`. The UC administrator should return owner, managed/external storage type/location, effective grants including inheritance, and an operation-to-privilege matrix. Explicitly cover `USE CATALOG`, `USE SCHEMA`, `SELECT`, source `READ VOLUME`, staging/control `CREATE TABLE`/`MODIFY`, and active-table `MODIFY` only for the intended controlled promoter. Include required metadata-management privileges for the tested mechanism. Do not change any grants.

Reuse saved `metastore_storage.json`, `catalog_anvesh.json`, and `external_locations_visible_page_0.json`. If the existing metastore ID-to-workspace association is not established, collect `GET /api/2.1/unity-catalog/current-metastore-assignment`; if the UC administrator requires fresh metastore detail, collect `GET /api/2.1/unity-catalog/metastores/<METASTORE_ID>`. Ask the administrator to state whether the S3 path is Databricks-managed or customer-managed and identify the effective storage path/credential for the proposed schemas and each runtime identity.

## 7. AWS administrator — conditional commands

Do not run AWS checks until the UC administrator identifies the actual customer-managed role, bucket/prefix, and KMS key. Existing evidence names an auto-created Databricks-managed external location; it does not establish that customer-managed AWS storage applies.

Run in the owning AWS account with read-only IAM/S3/KMS inspection access:

```cmd
aws iam get-role --role-name ROLE_NAME
aws iam list-attached-role-policies --role-name ROLE_NAME
aws iam list-role-policies --role-name ROLE_NAME
aws iam get-role-policy --role-name ROLE_NAME --policy-name INLINE_POLICY_NAME
aws iam get-policy --policy-arn POLICY_ARN
aws iam get-policy-version --policy-arn POLICY_ARN --version-id DEFAULT_VERSION_ID
aws s3api get-bucket-policy --bucket BUCKET_NAME
aws s3api get-bucket-encryption --bucket BUCKET_NAME
aws s3api get-public-access-block --bucket BUCKET_NAME
aws kms get-key-policy --key-id KMS_KEY_ARN_OR_ID --policy-name default
```

Replace uppercase placeholders with the exact names discovered from UC configuration. Return sanitized trust/policy evidence showing Databricks role assumption, external-ID condition match, bucket/prefix permissions, KMS permissions if applicable, and relevant SCP/boundary conditions. Do not share credentials, tokens, or unrelated account data. The AWS administrator must attest that these policies apply to the exact Unity Catalog path and actual run-as identity. If the UC administrator confirms Databricks-managed storage, provide that attestation and mark customer AWS policy checks not applicable.

## 8. Expected results and failure interpretation

- **Counts SELECT:** `SUCCEEDED`, 10 unique table names, non-truncated results, all count values present. A mismatch is a current-data finding; do not modify data. `403`, SQL failure, missing rows, or truncation means incomplete, not a count of zero.
- **Jobs/pipeline inventory:** all pages complete and administrator attests scope. `{}`/`[]`, no IDs, or denied detail is not proof that no job/pipeline exists. `creator_user_name` is not the effective execution principal; capture `run_as_user_name`.
- **Workspace ACLs:** save object IDs and direct/inherited ACLs. Missing ACL output does not prove nobody can invoke the notebook; external/manual paths need administrator attestation.
- **Schemas:** successful GET proves returned metadata. A not-found result from the current caller is not authoritative absence. UC admin must state `EXISTS` or `CONFIRMED ABSENT` with the response and visibility scope. Do not create schemas during collection.
- **Effective grants:** save all pages for each securable and actual principal. `{}`/empty list or permission denial is inconclusive. No grant changes are allowed.
- **Storage:** S3 URI/credential name is configuration evidence, not proof of IAM/S3/KMS authorization. AWS checks are conditional and role/path-specific.
- **Delta versions/recovery:** old history is dated; fresh version evidence remains blocked by SELECT-only scope. A version or table property is not a verified checkpoint or restore proof. Disposable tests need future explicit approval.
- **CLI errors:** keep stderr and exit code. Do not report PASS on nonzero exit, malformed JSON, incomplete pagination, or missing result artifacts.

## 9. Files to return for evidence review

Share these new result folders (or their relevant files) with ChatGPT; do not share credentials or tokens:

1. `%USERPROFILE%\phase0_user_20261125\counts_request.json`, submit/final response JSON, stderr, exit codes, and the saved result export. Delta history remains the historical `bronze_check1_results/history_summary.csv`; annotate it as stale, not fresh.
2. Workspace administrator folder: all jobs/pipelines list pages, each relevant job/pipeline details and ACL, notebook/directory ACL results, recent run/compute details, stderr/exit codes, pagination-complete note, and administrator attestation on inventory coverage/manual/external paths.
3. UC administrator folder: schema GET results and errors, all effective-grant pages for catalog/schema/tables/source volume/storage objects and relevant principals, stderr/exit codes, storage mapping, and written privilege/ownership attestation.
4. AWS policy outputs only if customer-managed storage is confirmed; redact unrelated identities/account material and all secrets.

Keep each administrator's profile name and collection time in a short `collection_context.txt` inside that new results folder. Do not upload `.databrickscfg`, auth caches, tokens, cookies, or secret values.

## 10. Phase 0 acceptance criteria and decision

Phase 0 is ready to close only when:

- The current read-only SELECT returns all ten fresh counts and a complete result.
- Fresh Delta versions/timestamps are supplied through a method permitted by the active SQL restriction; the historical 2026-11-24 history is not represented as fresh.
- Workspace administrator identifies all relevant jobs, pipelines, manual/external invocation paths, effective `run_as_user_name` identities, ACLs, compute/runtime, and the means to prevent unapproved active-table writers.
- Unity Catalog administrator authoritatively resolves staging/control schema status and supplies complete effective grants, storage mapping, and metadata/ownership requirements for each actual identity.
- AWS administrator confirms required IAM/S3/KMS access if and only if customer-managed resources are involved; otherwise UC administrator documents Databricks-managed storage applicability.
- The exact runtime and `TIME(6)`/`timeType-preview` issue is resolved; clone/replacement/checkpoint/restore/concurrency capability is tested only on disposable objects after separate approval.
- No unresolved permission-denied response, incomplete pagination, empty ambiguous payload, or unverified identity is counted as a pass.

**Current decision: Phase 0 is not complete; Phase 1 is blocked.** Existing Check 1 passed historically and all ten table owners are confirmed, but fresh counts are pending, fresh Delta history cannot be collected under the current SELECT-only restriction, administrator evidence is outstanding, and controlled capability tests have not been approved or run. All ten active Bronze tables must remain untouched.
