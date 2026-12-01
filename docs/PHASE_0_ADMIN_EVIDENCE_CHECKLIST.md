# Phase 0 — Databricks Administrator Evidence Checklist

**Purpose:** Collect the remaining read-only evidence for the Bronze production-safety plan. This document was prepared without contacting the Databricks workspace or executing SQL. No project data or workspace resources were changed.

## 1. Collection rules and existing evidence to reuse

Use Windows CMD in the normal authenticated environment. The existing `mobility-dev` profile was previously verified; do not run login or change credential settings. In CLI commands below, `-p "%PROFILE%"` selects that existing profile. An administrator should use their own preconfigured profile name if different; do not share credentials.

Write responses to a **new local results directory** and retain JSON, stderr, and exit-code files separately. Do not redirect over the existing `bronze_check1_results`, `bronze_check2_results`, or `bronze_check2_final_retry_results` folders. The command form used by the existing collectors is:

```cmd
set "PROFILE=mobility-dev"
set "OUT=%USERPROFILE%\phase0_evidence_<role>_<date>"
if not exist "%OUT%" md "%OUT%"
databricks api get "/api/..." -p "%PROFILE%" -o json > "%OUT%\response.json" 2> "%OUT%\response.stderr.txt"
set "RC=%ERRORLEVEL%"
> "%OUT%\response.exitcode.txt" echo %RC%
```

Replace all uppercase placeholder tokens (including angle-bracketed IDs) before running commands. Run each command as separate CMD lines (not inside a parenthesized block) so the exit code is captured after that command. Keep raw responses. Do not treat an empty JSON object, empty array, absent field, or a single page as proof that no resource or grant exists. For paginated APIs, follow `next_page_token` until it is absent; an empty page can still have another page. URL-encode page tokens when adding them to a query string.

**Do not repeat:** the current-user identity and groups, ownership of all ten active Bronze tables, existing catalog/default schema metadata, Check 1 historical counts/history, table metadata snapshots, or the prior job/schema/grants/storage collectors. Their recorded results are useful historical evidence. The one fresh user-side collection below is explicitly required by the implementation plan before a change: current active row counts and Delta versions.

## 2. Execution packages

Keep the collection to three Databricks-side packages and one conditional AWS evidence request:

1. **Workspace administrator:** jobs, pipelines, effective run-as, and workspace object permissions.
2. **Unity Catalog administrator:** schema status/owners, effective grants, metastore/catalog/storage configuration.
3. **Current workspace user:** fresh read-only Bronze counts and Delta versions/timestamps.
4. **AWS administrator, only if customer-managed AWS storage is involved:** role, S3, and KMS policy evidence for the identity/location established by the UC administrator.

An API `403`, `404`, empty result, or incomplete pagination is **inaccessible/incomplete evidence**, not proof of absence. Record HTTP/API error body, CLI exit code, stderr, profile principal, timestamp, and pagination completion for each request.

## 3. Workspace administrator package

### 3.1 Workspace jobs and configured run-as identities

**CMD/API commands** (repeat list call for every returned page token):

```cmd
databricks api get "/api/2.2/jobs/list?limit=100" -p "%PROFILE%" -o json > "%OUT%\jobs_list_page_0.json" 2> "%OUT%\jobs_list_page_0.stderr.txt"
databricks api get "/api/2.2/jobs/get?job_id=<JOB_ID>" -p "%PROFILE%" -o json > "%OUT%\job_<JOB_ID>_page_0.json" 2> "%OUT%\job_<JOB_ID>_page_0.stderr.txt"
databricks api get "/api/2.2/jobs/get?job_id=<JOB_ID>&page_token=<URL_ENCODED_NEXT_PAGE_TOKEN>" -p "%PROFILE%" -o json > "%OUT%\job_<JOB_ID>_page_1.json" 2> "%OUT%\job_<JOB_ID>_page_1.stderr.txt"
```

The second/third request is required for each relevant job, and continue until no `next_page_token`. Inventory all jobs, not just those visible to the current user. Search task definitions for Notebook 00, 04, 08, and any promotion/recovery wrapper; include schedules, triggers, concurrency limits, task dependencies, timeout/cancellation behavior, compute settings, job owner, explicit `settings.run_as`, and effective `run_as_user_name`. The latter is required where `run_as` is omitted because it reflects the effective identity. Record job ID/name, task notebook path, `creator_user_name`, `run_as`, `run_as_user_name`, compute/runtime and job ACL.

**Required permission:** workspace administrator or another identity with visibility to the complete job inventory and job details. API token needs the Jobs API scope/access. The workspace administrator should confirm that the inventory covers all jobs visible in the workspace; external schedulers and personal/manual runs require separate inventory.

**Proves:** the returned jobs/tasks and their configured/effective identities and settings for the complete visible inventory.

**Does not prove:** no jobs exist if response is `{}`, `jobs` is omitted, or a page is empty; no manual/external path exists; no hidden/inaccessible jobs exist; a configured run-as has effective UC/storage privileges. A successful `jobs/list` is not a workspace-wide audit unless the administrator confirms its visibility scope.

**Official syntax:** [Jobs list/get API](https://docs.databricks.com/api/jobs/v2/job). Jobs API 2.2 paginates large job task arrays; retrieve all pages for each relevant job.

### 3.2 Lakeflow pipelines and identities

```cmd
databricks api get "/api/2.0/pipelines?max_results=100" -p "%PROFILE%" -o json > "%OUT%\pipelines_page_0.json" 2> "%OUT%\pipelines_page_0.stderr.txt"
databricks api get "/api/2.0/pipelines?max_results=100&page_token=<URL_ENCODED_NEXT_PAGE_TOKEN>" -p "%PROFILE%" -o json > "%OUT%\pipelines_page_1.json" 2> "%OUT%\pipelines_page_1.stderr.txt"
databricks api get "/api/2.0/pipelines/<PIPELINE_ID>" -p "%PROFILE%" -o json > "%OUT%\pipeline_<PIPELINE_ID>.json" 2> "%OUT%\pipeline_<PIPELINE_ID>.stderr.txt"
```

Continue listing until `next_page_token` is absent. For each relevant pipeline, return its creator, `run_as`, effective `run_as_user_name`, specification/source paths, and compute/runtime settings. The `GET` detail endpoint is necessary because list responses omit full pipeline spec.

**Required permission:** workspace administrator or authorized pipeline viewer with complete inventory visibility; Pipelines API access.

**Proves:** details and effective identity for returned pipelines.

**Does not prove:** absence of a pipeline from an empty/filtered/partial list; jobs that invoke notebooks are not necessarily Lakeflow pipelines. Creator is not a substitute for `run_as_user_name`.

**Official syntax:** [Pipelines list/get API](https://docs.databricks.com/api/pipelines/v2/pipeline).

### 3.3 Job, pipeline, and notebook permissions / manual execution paths

For each discovered job and pipeline:

```cmd
databricks api get "/api/2.0/permissions/jobs/<JOB_ID>" -p "%PROFILE%" -o json > "%OUT%\permissions_job_<JOB_ID>.json" 2> "%OUT%\permissions_job_<JOB_ID>.stderr.txt"
databricks api get "/api/2.0/permissions/pipelines/<PIPELINE_ID>" -p "%PROFILE%" -o json > "%OUT%\permissions_pipeline_<PIPELINE_ID>.json" 2> "%OUT%\permissions_pipeline_<PIPELINE_ID>.stderr.txt"
```

The administrator should also enumerate the workspace paths for Notebook 00, 04, 08, and the containing notebook directory, then obtain each object ID via `GET /api/2.0/workspace/get-status?path=<URL_ENCODED_WORKSPACE_PATH>` and inspect:

```cmd
databricks api get "/api/2.0/permissions/notebooks/<NOTEBOOK_OBJECT_ID>" -p "%PROFILE%" -o json > "%OUT%\permissions_notebook_<NOTEBOOK_OBJECT_ID>.json" 2> "%OUT%\permissions_notebook_<NOTEBOOK_OBJECT_ID>.stderr.txt"
databricks api get "/api/2.0/permissions/directories/<DIRECTORY_OBJECT_ID>" -p "%PROFILE%" -o json > "%OUT%\permissions_directory_<DIRECTORY_OBJECT_ID>.json" 2> "%OUT%\permissions_directory_<DIRECTORY_OBJECT_ID>.stderr.txt"
```

Include direct and inherited ACL entries and identify principals with run/edit/manage permissions. Workspace permissions API response contains direct/inherited permission levels for the object. **Required permission:** workspace administrator or object `CAN_MANAGE`/equivalent access; permission-level API scope. A user who can only list/run a notebook may not see all ACLs.

**Proves:** ACL entries returned for the specified object IDs and the visible inheritance recorded there.

**Does not prove:** that every notebook/job path was found; that a user cannot write through SQL, another job, an external orchestrator, or a different workspace; that workspace ACL grants UC data access. An empty/denied response is not proof of no ACL entries.

**Official syntax:** [Get object permissions API](https://docs.databricks.com/api/access-management/v1/get-object-permissions). Use read-only `GET` only; do not use the API’s `PUT` or `PATCH` operations.

### 3.4 Actual compute/runtime used by pipeline executions

For each relevant job, capture the latest completed run details and the compute definition. This is needed to assess the `bronze_stop_times` `TIME(6)` / `timeType-preview` concern; static `databricks.yml` does not specify a runtime.

```cmd
databricks api get "/api/2.2/jobs/runs/list?job_id=JOB_ID&limit=25" -p "%PROFILE%" -o json > "%OUT%\job_runs_JOB_ID_page_0.json" 2> "%OUT%\job_runs_JOB_ID_page_0.stderr.txt"
databricks api get "/api/2.2/jobs/runs/get?run_id=RUN_ID" -p "%PROFILE%" -o json > "%OUT%\job_run_RUN_ID.json" 2> "%OUT%\job_run_RUN_ID.stderr.txt"
databricks api get "/api/2.0/clusters/get?cluster_id=CLUSTER_ID" -p "%PROFILE%" -o json > "%OUT%\cluster_CLUSTER_ID.json" 2> "%OUT%\cluster_CLUSTER_ID.stderr.txt"
databricks api get "/api/2.0/sql/warehouses/WAREHOUSE_ID" -p "%PROFILE%" -o json > "%OUT%\warehouse_WAREHOUSE_ID.json" 2> "%OUT%\warehouse_WAREHOUSE_ID.stderr.txt"
```

Use `new_cluster.spark_version` or task compute settings in the job definition; for existing clusters, retrieve cluster details. For each pipeline, use its detailed `GET /api/2.0/pipelines/<PIPELINE_ID>` response and relevant latest update details. Record runtime/channel, access mode, libraries, cluster/warehouse ID and evidence timestamp. Do not assume the saved SQL warehouse version is the notebook job runtime.

**Required permission:** workspace administrator or authorized job/compute viewer; API scopes for Jobs, Clusters, SQL Warehouses, and Pipelines as applicable.

**Proves:** the returned configured compute and/or recorded run details at that point in time.

**Does not prove:** current runtime if the job uses a mutable existing cluster and the details are stale; successful support for `TIME(6)`; or `timeType-preview` behavior. A read-only configuration review cannot prove execution compatibility; the exact feature test remains a separately approved disposable-table test.

## 4. Unity Catalog administrator package

### 4.1 Catalog/schema existence and ownership

Prior evidence already confirms `anvesh` and `anvesh.default` and their recorded owners. Do not recollect those facts unless the UC administrator needs to attest freshness. Resolve only staging/control schema status and confirm the parent storage/ownership context:

```cmd
databricks api get "/api/2.1/unity-catalog/schemas/anvesh.bronze_staging" -p "%PROFILE%" -o json > "%OUT%\schema_bronze_staging.json" 2> "%OUT%\schema_bronze_staging.stderr.txt"
databricks api get "/api/2.1/unity-catalog/schemas/anvesh.bronze_control" -p "%PROFILE%" -o json > "%OUT%\schema_bronze_control.json" 2> "%OUT%\schema_bronze_control.stderr.txt"
```

For a complete administrative attestation, the UC administrator should include schema owner, managed/external status, storage root/location, comment/properties, and workspace/catalog binding if applicable. If `GET` returns not found, confirm through the UC admin catalog schema list and the administrator’s metastore view before calling it nonexistent. Do not create either schema as part of evidence collection.

**Required permission:** UC/metastore administrator, schema owner, or sufficient `USE SCHEMA` access for schema detail; complete existence determination requires an administrator with metastore/catalog visibility.

**Proves:** the schema metadata returned to that authorized principal.

**Does not prove:** nonexistence from a `404`, empty list, or permission denial returned to a non-admin; storage authorization from a schema path alone.

**Official syntax:** [Schema get/list API](https://docs.databricks.com/api/uc-schemas/v1/schema).

### 4.2 Effective catalog, schema, table, volume, and storage grants

Use the paginated **effective privilege assignments** endpoint, which includes inherited privileges. Query all principals for a full administrative view; optionally make separate principal-filtered requests for each actual job/service principal and manual writer identified in §3. Use `page_size=0` and follow every `next_page_token` until absent.

```cmd
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/catalog/anvesh?page_size=0" -p "%PROFILE%" -o json > "%OUT%\effective_catalog_anvesh_page_0.json" 2> "%OUT%\effective_catalog_anvesh_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/schema/anvesh.default?page_size=0" -p "%PROFILE%" -o json > "%OUT%\effective_schema_default_page_0.json" 2> "%OUT%\effective_schema_default_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/schema/anvesh.bronze_staging?page_size=0" -p "%PROFILE%" -o json > "%OUT%\effective_schema_staging_page_0.json" 2> "%OUT%\effective_schema_staging_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/schema/anvesh.bronze_control?page_size=0" -p "%PROFILE%" -o json > "%OUT%\effective_schema_control_page_0.json" 2> "%OUT%\effective_schema_control_page_0.stderr.txt"
```

For each selected principal, add `&principal=<URL_ENCODED_PRINCIPAL>` to the same endpoint. Repeat for each of the ten tables; this CMD `for` loop is compatible with a `.cmd` collector:

```cmd
setlocal EnableDelayedExpansion
for %%T in (bronze_stops bronze_routes bronze_agency bronze_calendar bronze_trips bronze_stop_times bronze_shapes bronze_fare_attributes bronze_fare_rules bronze_feed_info bronze_ingestion_audit bronze_quality_report bronze_quality_history) do (
  databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/table/anvesh.default.%%T?page_size=0" -p "%PROFILE%" -o json > "%OUT%\effective_table_%%T_page_0.json" 2> "%OUT%\effective_table_%%T_page_0.stderr.txt"
  set "RC=!ERRORLEVEL!"
  > "%OUT%\effective_table_%%T_page_0.exitcode.txt" echo !RC!
)
endlocal
```

In an interactive CMD prompt, use `%T` instead of `%%T`. For pages after the first, append `&page_token=<URL_ENCODED_NEXT_PAGE_TOKEN>` and use a new output filename. Repeat the same effective-permissions request for source volume `anvesh.default.test` and any external location or storage credential used by the actual managed-storage configuration.

**Required permission:** UC administrator or identity authorized to see effective privilege assignments on the securables. The administrator must evaluate all actual run-as principals, not only the CLI caller.

**Expected evidence:** direct and inherited privileges by principal for catalog `anvesh`, schema `anvesh.default`, proposed staging/control schemas, all ten tables, source volume, and applicable storage securables. Explicitly map the operation requirements: `USE CATALOG`, `USE SCHEMA`, `SELECT`, `READ VOLUME`; staging/control `CREATE TABLE`/`MODIFY` as required; active `MODIFY` only for the proposed controlled promotion identity; and metadata/ownership permissions required by the finally tested mechanism.

**Proves:** effective permissions returned for the named object(s) and included pages/principals.

**Does not prove:** absence of privileges from `{}`/empty arrays or an incomplete page; actual access to AWS data plane; a grant for an identity not queried; a safe concurrency boundary; or that a permission should be granted. This checklist never requests a grant change.

**Official syntax:** [Unity Catalog grants/effective permissions API](https://docs.databricks.com/api/uc-grants/v1/uc-grants). `GET /effective-privilege-assignments/...` is preferred to direct-only privilege assignment listings.

### 4.3 Managed-storage configuration and storage authorization path

Reuse the prior saved `metastore_storage.json`, `catalog_anvesh.json`, and `external_locations_visible_page_0.json` as evidence of the then-visible AWS managed-storage configuration. The new requirement is an administrator-confirmed mapping for the staging/control design and actual run identities. Call the current-metastore-assignment endpoint only if saved results do not establish which metastore is attached to this workspace. Use read-only calls only when fresh/admin evidence is needed:

```cmd
databricks api get "/api/2.1/unity-catalog/current-metastore-assignment" -p "%PROFILE%" -o json > "%OUT%\current_metastore_assignment.json" 2> "%OUT%\current_metastore_assignment.stderr.txt"
databricks api get "/api/2.1/unity-catalog/metastores/<METASTORE_ID>" -p "%PROFILE%" -o json > "%OUT%\metastore_<METASTORE_ID>.json" 2> "%OUT%\metastore_<METASTORE_ID>.stderr.txt"
```

For the already identified managed location and credential, collect effective grants using the exact names from the saved response:

```cmd
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/external_location/__databricks_managed_storage_location?page_size=0" -p "%PROFILE%" -o json > "%OUT%\effective_managed_location_page_0.json" 2> "%OUT%\effective_managed_location_page_0.stderr.txt"
databricks api get "/api/2.1/unity-catalog/effective-privilege-assignments/storage_credential/__databricks_managed_storage_credential?page_size=0" -p "%PROFILE%" -o json > "%OUT%\effective_managed_credential_page_0.json" 2> "%OUT%\effective_managed_credential_page_0.stderr.txt"
```

Follow any returned pagination token. If the UC administrator identifies a different actual location or credential for the managed path, substitute that exact returned name. Get credential detail using `GET /api/2.1/unity-catalog/storage-credentials/<URL_ENCODED_NAME>` only if needed; save no secrets and redact external IDs/account details not required in returned evidence. A managed external location or storage credential may not be visible to the current identity.

**Required permission:** metastore admin for metastore detail; catalog owner or `USE CATALOG` for catalog detail; external-location/credential owner, metastore admin, or sufficient permission for detail; UC admin for complete mapping and grants.

**Expected evidence:** metastore ID/region/cloud and configured storage root; catalog and schema managed storage roots; external location name/URL/credential association; whether the path is Databricks-managed or customer-managed; effective UC privileges for the actual run-as identities; any default/fallback access mode; and a clear statement of which AWS identity/policy governs the path.

**Proves:** the UC configuration returned by the privileged principal.

**Does not prove:** S3/KMS permissions solely from a URI, role ARN, empty visible-location list, or `external_access_enabled`; lack of a customer-managed role if the storage is Databricks-managed; or that a job identity can read/write the path. Do not call credential-vending or validation APIs: these are unnecessary for this read-only inventory and may perform an active access operation.

**Official syntax:** [Metastore API](https://docs.databricks.com/api/uc-metastores/v1/metastore), [external locations API](https://docs.databricks.com/api/uc-external-locations/v1/create-external-location), [storage credentials API](https://docs.databricks.com/api/uc-credentials/v1/metastore-data-access), [AWS Unity Catalog storage model](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage).

## 5. AWS administrator evidence — only if customer-managed AWS resources are involved

The UC administrator must first identify the exact customer IAM role, bucket/prefix, and KMS key involved. Do not assume the visible managed-storage location uses a customer role. The AWS administrator should inspect configuration with read-only AWS CLI commands in the owning AWS account, then return sanitized outputs/policy excerpts:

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

Run `get-role-policy` for each inline policy; also obtain the referenced managed policy documents using `aws iam get-policy` followed by `aws iam get-policy-version`. If the bucket policy is not configured, report that exact AWS response and account/region context. Include trust-policy principal, required external-ID condition match (redact unrelated values), allowed S3 actions and prefix scope, KMS encrypt/decrypt/data-key permissions, and any relevant organization/SCP or boundary restrictions. Ask the AWS administrator to attest that the *Databricks-assumed role* and actual UC path are the same ones authorized by those policies; `aws sts get-caller-identity` from a user shell would identify the human AWS caller and is not a substitute.

**Required permission:** AWS IAM policy-read access in the relevant account; S3 bucket policy/config read access; KMS key-policy read access. AWS account administrator may need to retrieve policy documents.

**Proves:** policy documents/configuration returned by AWS for the named role, bucket, and key at collection time.

**Does not prove:** successful access from a Databricks job, effective access after all SCP/session/boundary conditions, or authorization for a different role/path. If storage is confirmed Databricks-managed, AWS customer account policy evidence may be inapplicable; UC/Databricks administrators must state the managed path and authorization basis.

## 6. Current workspace user — fresh pre-change baseline

Previous Check 1 passed at its collection time, but the implementation plan explicitly requires a fresh baseline before changes. This is the only user-side data query to repeat. Use the known SQL warehouse `d0bf294c51f5c6f5` if it is still available; do not create or change a warehouse. Execute in Databricks SQL Editor or submit through the read-only SQL Statement Execution API. The existing CLI request pattern is `databricks api post /api/2.0/sql/statements -p "%PROFILE%" -o json --json "@%OUT%\counts_request.json"`; the API POST submits a statement, so use **only** the SELECT and DESCRIBE statements below. Save each request/response locally under the new results folder. Poll `GET /api/2.0/sql/statements/<statement_id>` until `SUCCEEDED` or terminal failure; retrieve result chunks if the response says results are not inline. Do not rerun the old collector into its existing output directory.

Fresh row-count SQL (one statement):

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

For a CLI submission, use `POST /api/2.0/sql/statements` with a request body containing the selected warehouse ID, one SQL statement, `wait_timeout`, and `disposition: "INLINE"`. Poll the returned statement ID with this read-only request:

```cmd
databricks api get "/api/2.0/sql/statements/STATEMENT_ID" -p "%PROFILE%" -o json > "%OUT%\statement_STATEMENT_ID.json" 2> "%OUT%\statement_STATEMENT_ID.stderr.txt"
```

Only submit one statement at a time. If the response remains `PENDING` or `RUNNING`, poll again; stop on terminal failure and do not report PASS. Preserve submit, poll, final response, result chunk, stderr, and exit code. Databricks SQL Editor is also acceptable and avoids local request-file handling.

Then run once per table to obtain its latest commit:

```sql
DESCRIBE HISTORY anvesh.default.bronze_stops LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_routes LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_agency LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_calendar LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_trips LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_stop_times LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_shapes LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_fare_attributes LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_fare_rules LIMIT 1;
DESCRIBE HISTORY anvesh.default.bronze_feed_info LIMIT 1;
```

**Required permission:** current user needs `USE CATALOG`, `USE SCHEMA`, `SELECT` on each table, and SQL warehouse use. Existing Check 1 proves the prior query context could read the tables; it does not establish current job identities.

**Expected evidence:** SQL statement ID, submission/result status, timestamp, warehouse ID, ten distinct counts, total count, and each table's latest Delta version/timestamp. Compare individually with the historical 70,478 profile and report differences without altering data. Preserve the raw output.

**Proves:** readable current row counts and latest retained Delta history entries for these tables in this SQL execution context.

**Does not prove:** that historical data files remain available for restore, that an old version is a verified checkpoint, that clone/replacement preserves metadata, or that any job identity has equivalent permissions. A failed/denied/empty/truncated result does not prove a table is empty or missing.

For recovery retention, reuse the existing table-property snapshots first. If they lack the values or the UC administrator requires fresh evidence, run this read-only command for each table:

```sql
SHOW TBLPROPERTIES anvesh.default.<TABLE_NAME> ('delta.deletedFileRetentionDuration');
SHOW TBLPROPERTIES anvesh.default.<TABLE_NAME> ('delta.logRetentionDuration');
```

The UC administrator must also report relevant retention/VACUUM automation and whether files needed by the recorded versions may already have been removed. Retention properties and a `DESCRIBE HISTORY` row do not establish that a specific version is restorable.

## 7. Recovery evidence boundary and future controlled tests

Read-only history and metadata evidence cannot prove that a checkpoint can be created, that a replacement is supported for the exact table features, that restore preserves grants/owner/properties/constraints/policies, or that a ten-table recovery completes correctly. Do not attempt those tests during Phase 0 evidence collection.

After explicit approval, use disposable UC Delta tables and a disposable schema to test the chosen clone/checkpoint, replacement, metadata capture/restore, partial-promotion recovery, cancellation/quiescence, and concurrency boundary. Capture before/after schema, rows, bidirectional content equivalence, Delta protocol/features, properties, constraints, partitions, owner/grants, comments/tags, filters/masks, and downstream access. These test results are a Phase 0 implementation gate per the production plan; no active Bronze table may be used as a test target.

## 8. Evidence submission and Phase 1 gate

Return one package with role, identity, collection timestamp, CLI version, workspace host, raw JSON, stderr and exit codes, and pagination-complete markers. Include:

1. **Workspace admin:** complete jobs/pipeline inventory; task paths; owner, explicit and effective run-as; compute/runtime; job/pipeline/notebook/directory ACLs; all manual and external paths; and a documented means to prevent unapproved active-table writers and concurrent promotions.
2. **UC admin:** authoritative existence/ownership/storage location for staging/control schemas; complete effective grants for every real runtime/manual principal on catalog/schema/all ten tables/source volume/control/staging and storage securables; active-table owner evidence; managed-storage path and authorization mapping; table retention/history assumptions; and metadata fields that must survive replacement/restore.
3. **AWS admin if applicable:** role trust, policies, S3 scope, KMS policy and confirmation these apply to the exact Databricks storage credential/path and runtime identity. If storage is Databricks-managed, UC admin must explicitly document that and why AWS customer policy evidence is not applicable.
4. **Current user:** fresh ten-table count and Delta history results, with complete status and timestamp.
5. **Controlled-test approval/results:** separately approved disposable clone/replacement/recovery/concurrency tests for the exact runtime/table features, before any promotion phase is implemented or enabled.

**Phase 1 cannot begin** until items 1–4 identify the supported identities, permissions, paths, and current baseline, and the workspace/UC administrators confirm that staging/control can be governed without giving ingestion identities active-table write access. Under the approved production plan, Phase 0 capability tests in item 5 are also required before implementing promotion/recovery (the report's Phase 1 run-context work may be designed, but no production deployment or promotion enablement is authorized before those tests and approvals). Any unresolved identity, incomplete pagination, permission-denied response, ambiguous schema status, missing storage authorization, or uncertain recovery capability remains a blocker; do not infer a pass.

## 9. Endpoint reference

- [Jobs API 2.2 list/get and run-as fields](https://docs.databricks.com/api/jobs/v2/job)
- [Pipelines list/get and run-as fields](https://docs.databricks.com/api/pipelines/v2/pipeline)
- [Workspace object permissions API](https://docs.databricks.com/api/access-management/v1/get-object-permissions)
- [Unity Catalog effective privilege assignments](https://docs.databricks.com/api/uc-grants/v1/uc-grants)
- [Unity Catalog schema API](https://docs.databricks.com/api/uc-schemas/v1/schema)
- [Unity Catalog metastore API](https://docs.databricks.com/api/uc-metastores/v1/metastore)
- [Unity Catalog table API](https://docs.databricks.com/api/uc-tables/v1/get-table)
- [Unity Catalog external locations](https://docs.databricks.com/api/uc-external-locations/v1/create-external-location)
- [Unity Catalog storage credentials](https://docs.databricks.com/api/uc-credentials/v1/metastore-data-access)
- [Unity Catalog on AWS storage authorization](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage)
- [Databricks CLI `api` command group](https://docs.databricks.com/aws/en/dev-tools/cli/reference/api-commands)
