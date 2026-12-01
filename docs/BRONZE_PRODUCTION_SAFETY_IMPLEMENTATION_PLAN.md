# Bronze Production Safety Implementation Plan

**Status:** Preparation only. No Databricks operation, notebook execution, SQL execution, table change, permission change, or deployment was performed for this plan.

## 1. Executive summary

The current Notebook 00 writes directly to the ten active tables using overwrite in three source locations, defines `ingest_gtfs_file()` twice, and executes the whole feed loop twice. A failed feed can be caught and represented as `FAILED` without making the notebook fail. Notebook 08 passes a pipeline run ID to child notebooks, but Notebook 00 generates its own IDs and does not reliably correlate its outcome to the parent run. Notebook 04 validates individual table run IDs but does not require one common run ID across all ten active tables. No implemented staging, checkpoint, promotion, rollback, or concurrency lock was found.

The proposed safe lifecycle is: **ingest each feed into isolated run-and-attempt-scoped staging; select one successful attempt per feed in a durable manifest; validate all ten staged tables as a single feed set; verify and record recovery checkpoints for all ten active tables; authorize promotion; serialize and promote one table at a time; verify the complete active set; then allow downstream Silver/Gold work.** A Delta transaction on one table does not make ten table replacements atomic. Any incomplete promotion or failed recovery enters `RECOVERY_REQUIRED`, holds the promotion lock, blocks downstream processing and cleanup, and requires controlled recovery.

The historical Check 1 baseline is 70,478 rows, with the per-table values in §5. It is a profile for the recorded feed version, not an unconditional production invariant. Administrator identity, grants, schema, storage, and runtime evidence remains a prerequisite. Replacement, clone, metadata preservation, and recovery capabilities must be proven with explicitly approved disposable-table tests before any active-table promotion is enabled.

## 2. Current architecture and risks

### Verified repository findings

| Area | Current source finding | Risk |
|---|---|---|
| Notebook 00 writers | Direct `bronze_stops` overwrite at [00_bronze_ingestion.py:62–69](../databricks/notebooks/00_bronze_ingestion.py). First feed function writes overwrite at lines 90–118; second definition writes overwrite at lines 228–265. | Running Notebook 00 can independently replace active Bronze tables before all feeds or validations complete. |
| Duplicate work | `ingest_gtfs_file()` is defined at lines 90 and 228. It is called for routes at lines 127, 301, and 318; the ten-feed map is at 436–447. `run_bronze_pipeline()` is called at lines 449 and 557. | Duplicate/repeated work can overwrite tables more than once and make audit interpretation ambiguous. |
| Failure propagation | The second `ingest_gtfs_file()` catches exceptions at lines 271–274 and returns its status at 277–297. `run_bronze_pipeline()` calls it at 395–399 and catches unexpected exceptions at 400–402 without raising. | A feed failure can be printed/audited while the enclosing notebook continues. |
| Run/audit identity | Notebook 00 generates its own run IDs at lines 189, 424, and 543 and writes audit rows in separate append blocks at 347–361, 520–531, and 590–599. | Audit rows may represent multiple attempts and IDs in one notebook invocation. The run ID supplied by Notebook 08 is not shown being consumed by Notebook 00. |
| Schema side effects | Notebook 00 has `ALTER TABLE ... ADD COLUMNS` for nine active tables at lines 453–470. | Reruns can mutate active schemas as part of ingestion; this is not a safe staging contract. |
| Notebook 04 | The versioned HMRL count profile is at [04_bronze_quality_validation.py:249–276](../databricks/notebooks/04_bronze_quality_validation.py). It checks for one distinct non-null run ID **per table** at lines 299–315; it does not require the same run ID across all ten. It joins audit rows by each table's own run ID at lines 360–445. | A set of individually valid tables can still come from different ingestion runs. It currently validates active tables, not a selected staged attempt manifest. |
| Notebook 04 response | It exits with JSON `{status, validation_run_id, total_checks}` at lines 923–928. | Notebook 08 depends on this response; retain this contract unless an explicitly coordinated versioned extension is approved. |
| Notebook 08 | It passes `pipeline_run_id` and `pipeline_name` to child runs at [08_advanced_pyspark_window_functions.py:415–442](../databricks/notebooks/08_advanced_pyspark_window_functions.py). The task list invokes Notebook 00 then 04 and downstream tasks at lines 521–527. It searches audit rows for the newest 10-row/70,478-record SUCCESS group at lines 554–583 rather than binding the selected run to the parent ID. | A stale or unrelated audit run can be selected. A direct manual Notebook 00 run bypasses Notebook 08 gates. |
| Notebook 08 entry flow | `validate_gold_quality()` executes at line 1631 before the wrapper is defined and invoked at lines 1636–1664. | Existing Gold state may fail before the refresh pipeline starts. The final gate and ordering need an explicit design decision in implementation. |
| Job/config evidence | [databricks.yml](../databricks.yml) declares a development target and host; it has no job/task/run-as configuration. Notebook 09 lists paths but does not execute tasks. | Repository configuration cannot establish workspace jobs, schedules, run-as identities, notebook ACLs, or manual execution paths. |
| Other repository writers | Static search found no other writer targeting the ten exact active tables. Notebook 04 writes quality report/history tables, not the ten active feeds. `ingestion/bronze/bronze_ingestion.py` replaces local CSV files under local Bronze storage, not Unity Catalog tables. | This is limited to checked-in source; external jobs, SQL, users, and workspace notebooks remain outside the search. |

### Evidence boundaries

The recorded ownership evidence says all ten active tables are owned by `anveshp222002@gmail.com`; ownership alone does not prove effective grants for job identities. Check 1 recorded 70,478 rows and Delta history versions, but those are historical observations, not a fresh baseline or verified recovery checkpoint. Repository source cannot prove current workspace permissions, schema existence, storage authorization, runtime support, or the existence of out-of-repository writers.

## 3. Target architecture

```text
Notebook 08 / controlled job
  ├─ create pipeline_run_id and immutable run context
  ├─ Notebook 00: ingest each feed attempt to isolated staging only
  ├─ select exactly one successful attempt per logical table
  ├─ Notebook 04: validate selected staging set and manifest
  ├─ freeze active writes; capture and verify 10 recovery checkpoints
  ├─ persist promotion authorization tied to run, manifest, validation, checkpoints
  ├─ acquire fail-closed exclusive promotion lock
  ├─ promote 10 tables in a deterministic order, verifying each
  ├─ verify all 10 active tables against selected manifest
  └─ only then run Silver/Gold and final quality gates
```

### Responsibilities

- **Notebook 00 — ingestion.** Accept the parent `pipeline_run_id` and `pipeline_name`; validate them; create attempt IDs; read each of the ten source files; write only to the run/attempt staging targets; record per-feed outcomes and schema fingerprints; raise/fail the notebook if any required feed fails. It must not write, alter, truncate, or replace any active Bronze table.
- **Notebook 04 — validation.** Consume the immutable selected-attempt manifest, not “latest” table state. Validate manifest uniqueness/completeness, shared `pipeline_run_id`, each selected staging table, per-feed count and schema contract, audit consistency, and relevant data-quality rules. Preserve the existing JSON response fields and `dbutils.notebook.exit` behavior required by Notebook 08. A staged-validation mode must be explicit and versioned if it cannot safely coexist with current active-table validation.
- **Notebook 08 — orchestration and gates.** Own the run ID, attempt selection, durable state transitions, checkpoint/promotion authorization, lock lifecycle, promotion coordination, and downstream release. Reject an ingestion or validation response that is missing, malformed, or mismatched. Select by exact `pipeline_run_id`, not by newest successful audit. A direct call to Notebook 00 should be harmless to active data because Notebook 00 writes staging only.

No proposed functionality above is currently implemented. Existing Silver/Gold table names and input contracts remain unchanged; downstream notebooks start only after verified promotion. Existing quality report and audit contracts should remain readable by current consumers while new status fields are introduced additively or in separate control records.

## 4. Staging and manifest design

### Isolated staging targets

Use the proposed schema `anvesh.bronze_staging` only after a Unity Catalog administrator confirms its existence or provisions it through a separately approved change. Do not fall back to `anvesh.default`.

Require a canonical UUID `pipeline_run_id` and a distinct UUID `attempt_id` for each feed attempt. Store the run ID as 32 lowercase hexadecimal characters in table identifiers. Use this deterministic name:

```text
anvesh.bronze_staging.r_<pipeline_run_id_hex>_a_<attempt_id_hex>_<logical_table>
```

Example: `anvesh.bronze_staging.r_0123456789abcdef0123456789abcdef_a_abcdef0123456789abcdef0123456789_bronze_stops`.

The table name is derived solely from validated IDs and the fixed logical table allowlist. Retries always receive a new `attempt_id` and therefore a new staging target; they never overwrite another attempt's table. Record the full three-part name in the manifest. No dynamic table name supplied by a feed file or user should be interpolated without allowlist validation.

### Durable per-feed manifest

Keep control records in an administrator-approved control schema, proposed as `anvesh.bronze_control`. A per-feed attempt record should include:

| Field | Purpose |
|---|---|
| `pipeline_run_id`, `pipeline_name` | Parent run identity and orchestration. |
| `logical_table`, `source_file`, `source_uri`, `source_checksum` | Stable feed identity and source evidence. |
| `attempt_id`, `staging_table` | Retry identity and isolated target. |
| `attempt_status`, `record_count`, `schema_fingerprint` | Ingestion outcome and actual staged content summary. |
| `ingestion_started_at`, `ingestion_timestamp`, `completed_at` | Attempt timeline; UTC timestamps. |
| `validation_status`, `validation_run_id`, `validation_errors` | Notebook 04 result for this selected attempt. |
| `error_details` | Bounded diagnostic detail for failed attempts. |
| `selected_at`, `selection_status` | Durable selected attempt marker; exactly one selected attempt per feed/run. |

Add a durable run-level state record with values such as `INGESTING`, `INGESTION_FAILED`, `VALIDATING`, `VALIDATION_FAILED`, `CHECKPOINTING`, `AUTHORIZED`, `PROMOTING`, `PROMOTED`, `RECOVERY_REQUIRED`, and `RECOVERED`. Promotion authorization must bind the exact `pipeline_run_id`, all ten selected attempt IDs and staging table names, `validation_run_id` and PASS state, plus all ten checkpoint IDs/versions and verified state. Reject missing, duplicate, ambiguous, or mismatched entries. Do not rely on Delta uniqueness constraints unless capability and enforcement are verified; enforce uniqueness by reading and validating all rows before selecting/authorizing and fail closed on duplicates.

Retain failed-attempt records as immutable evidence. A retry creates a new attempt row and target. A retry cannot silently turn a failed attempt into success or create a second selected attempt. Make audit writes idempotent by stable attempt key and verify write/read-back; do not blindly append duplicate final outcomes on notebook retry.

## 5. Validation rules

Notebook 04 must validate the selected staging set, with all failures fatal to the pipeline:

1. **Exact set:** exactly one selected manifest row for each of the ten logical tables, no extra table, no null identifiers, no duplicate selection, and all rows share the exact parent `pipeline_run_id` and expected `pipeline_name`.
2. **Attempt consistency:** selected attempt status is `SUCCESS`; each staging table exists; its recorded table name/run/attempt matches the manifest; the file is the expected GTFS source; and no selected feed has a failed or incomplete later attempt ambiguously substituted.
3. **Count consistency:** compare actual staged `COUNT(*)` with the attempt record and validation result. Use individually versioned feed profiles, never just a combined total. The existing profile `HMRL_GTFS_BASELINE_70478_V1` currently expects:

   | Table | Recorded profile count |
   |---|---:|
   | `bronze_stops` | 705 |
   | `bronze_routes` | 3 |
   | `bronze_agency` | 1 |
   | `bronze_calendar` | 3 |
   | `bronze_trips` | 2,820 |
   | `bronze_stop_times` | 61,236 |
   | `bronze_shapes` | 2,450 |
   | `bronze_fare_attributes` | 10 |
   | `bronze_fare_rules` | 3,249 |
   | `bronze_feed_info` | 1 |

   The profile sums to 70,478. Treat it as valid only for the explicitly selected feed version. A changed production feed requires a reviewed new version/profile or an explicitly approved count policy; unknown version or unexpected count blocks promotion. Do not silently relax the count check.
4. **Schema consistency:** define a versioned schema contract for each feed. Compare ordered column names, types, nullability, and any required metadata using a canonical serialization and hash. Do not depend on `inferSchema` as the contract. A schema fingerprint mismatch, missing required field, unexpected incompatible type, or unapproved added field blocks promotion.
5. **Quality rules:** retain existing domain, null, uniqueness, referential, and temporal checks where applicable, but apply them to selected staging data. Confirm intended rule behavior against feed-version changes before treating hard-coded counts/values as universal.
6. **Audit consistency:** the durable manifest and audit attempt must agree on run, table, attempt, count, status, schema fingerprint, timestamps, and validation IDs. The validation result must identify the exact selected manifest version/digest.
7. **Response contract:** retain Notebook 04 JSON keys `status`, `validation_run_id`, and `total_checks` for Notebook 08. Add a manifest digest or validation state only through an explicitly coordinated compatible contract; Notebook 08 must reject any result other than a parseable SUCCESS for the expected run and manifest.

The special `bronze_stop_times` `TIME(6)` / `timeType-preview` compatibility is not verified by repository source. The actual job runtime and SQL/Spark support must be confirmed by administrators and a separately approved disposable-table compatibility test before implementation depends on it.

## 6. Recovery and promotion strategy

### Checkpoints

Before any active-table write, capture a recovery checkpoint for **each of the ten** active Bronze tables, recording active table identity, current Delta version, schema fingerprint, row count, properties, partitioning, constraints, owner/grants, comments/tags, and any row filters or column masks. The copy mechanism (for example, a supported deep clone or another explicitly approved snapshot method) is not selected until the exact table types, Delta features, runtime, permissions, and metadata behavior are tested. A version number alone is not a checkpoint and does not prove historical files remain available.

Verify each checkpoint before promotion by comparing schema, count, and bidirectional content equivalence against the active table at the captured version. Inspect required table properties, constraints, partitioning, identity, grants/ownership, comments/tags, and policies for checkpoint and restoration. Any missing, unreadable, mismatched, or incomplete checkpoint blocks promotion. Retain checkpoints through post-promotion verification and the agreed recovery window; do not clean them while a run is failed, locked, or in recovery.

### Lock and promotion authorization

Use a durable exclusive lock record for the entire Bronze dataset, recording owner `pipeline_run_id`, lock state, fencing/authorization token, acquisition time, and transitions. Only the controlled promotion identity should have write privileges on active tables. Ingestion, validation, ordinary users, and other jobs must not be able to bypass the promotion path.

A database lock check followed by a separate Delta table write is **not a true fencing guarantee**: a worker can pause after checking the token, lose its lease, then resume and write. Do not automatically expire/release a lease or retry promotion after timeout. Use fail-closed serialization: lock remains held until the owning execution is confirmed terminal/quiescent and an authorized operator resolves the state. Restrict active-table modification to the controlled promotion path; disable manual runs and other writers for that identity. If the workspace cannot provide and prove this single-writer/quiescence boundary, do not automate promotion; keep active tables unchanged and require an explicitly controlled operator promotion procedure with verified job termination and lock release.

Before acquiring/using promotion authorization, require exact match between:

- pipeline run and all ten selected manifest entries;
- successful Notebook 04 validation run and manifest digest;
- ten verified checkpoints and recorded active versions;
- exclusive lock owner/state and promotion token.

### Promotion and verification

1. Record active versions and prohibit concurrent/alternate active writers.
2. Verify all ten checkpoints and the durable authorization before the first write.
3. Promote each table from its selected staged attempt in a deterministic order using a replacement mechanism proven on disposable UC Delta tables for this exact runtime and table features. Do not use DROP/RENAME, `CREATE OR REPLACE`, `INSERT OVERWRITE`, or another replacement method on active tables until table identity, grants, ownership, properties, constraints, schema, policies, and downstream compatibility are proven.
4. After each table write, verify the target's schema, count, fingerprint/content checks appropriate to the table, table metadata, and resulting Delta version. Record state durably. Stop immediately on mismatch.
5. After all ten writes, verify all ten active tables against the exact selected manifest and expected staged content; only then mark `PROMOTED`, release the lock under the proven policy, and allow downstream tasks.

Separate Delta table promotions are not presumed atomic as a set. If any promotion or verification fails after one or more tables changed, mark `RECOVERY_REQUIRED`, retain the lock and all checkpoints/staging, block Notebook 01/02/03 and all automatic promotion retries, and alert the operator. Restore each active table from its verified checkpoint using the same tested metadata-preserving method. Verify every restored table against checkpoint schema/count/content/metadata. If any rollback step fails, remain in `RECOVERY_REQUIRED`; do not release the lock or clean evidence. Only after all ten tables are restored and verified may an authorized operator mark `RECOVERED` and decide whether to re-run from a new pipeline run.

## 7. Failure-handling matrix

| Condition | Required behavior |
|---|---|
| Feed read/write fails or source missing | Record failed attempt, do not select it, mark run failed, raise from Notebook 00; do not checkpoint/promote. Other feeds may finish staging for evidence, but run cannot pass. |
| Invalid/incompatible schema or unexpected count | Preserve attempt evidence; validation fails; active Bronze remains unchanged. New feed contract requires review/versioning. |
| Duplicate run ID or ambiguous selected attempts | Reject run/manifest; do not select “latest” implicitly and do not promote. |
| Retry | New attempt ID and separate staging target; retain old attempt status; select exactly one successful attempt after all ten are complete and revalidated. |
| Concurrent pipeline or promotion | Reject a second promotion while lock held. Ingestion may stage in isolation only if run IDs and resources are separate; never share selections. |
| Notebook timeout | Mark attempt/run incomplete or failed only after determining execution state. Preserve staging/audit. Do not assume cancellation stopped a writer; do not release promotion lock until worker termination is verified. |
| Promotion failure | Stop; set `RECOVERY_REQUIRED`; block downstream, retry, and cleanup; restore all tables from verified checkpoints under operator-controlled recovery. |
| Recovery failure | Remain locked in `RECOVERY_REQUIRED`; preserve all evidence; require administrator/operator intervention. |
| Stale staging run | Mark abandoned only after confirming no worker, selection, authorization, lock, or recovery references it. Apply retention cleanup through a separately approved maintenance job; never clean recovery state. |

## 8. Administrator verification checklist

### Workspace administrator

- Inventory every job, pipeline, schedule, notebook task, external orchestrator, and manual invocation path for Notebooks 00/04/08 and proposed promotion/recovery code.
- For each, provide job/task ID, notebook path, owner, explicit `run_as`, effective run-as identity, job permissions, concurrency settings, timeout/cancellation semantics, and who can start, repair, or edit it.
- Identify user/group access that can manually execute Notebook 00 or write by alternate jobs. Confirm how all active-table writers can be restricted to the controlled path.
- Provide actual runtime/compute/SQL warehouse versions used by those runs, including cluster policies and library/runtime settings relevant to `TIME(6)`.

### Unity Catalog administrator

- Confirm existence, owner, managed/external type, location, and intended isolation for `anvesh.bronze_staging` and `anvesh.bronze_control`; provide approved object ownership and lifecycle policy.
- For every actual execution identity, provide effective `USE CATALOG`, `USE SCHEMA`, `SELECT`, `MODIFY`, table/schema creation, metadata/ownership/management privileges required by the finalized operations. Include active Bronze, audit/control, staging, and checkpoint locations. Do not infer grants from ownership or empty API responses.
- Provide actual table format/type, Delta features/protocols, properties, constraints, partitions, ownership/grants, comments/tags, filters/masks, and metadata inspection/restoration capability for all ten active tables.
- Confirm supported checkpoint/clone and replacement options for these exact tables/runtime, including identity, history, grants, properties, constraints, tags, policies, and restoration behavior. Approval must be backed by disposable tests, not documentation alone.
- Confirm effective managed-storage route/credential and authorization for each execution principal, and any retention/VACUUM settings affecting checkpoint recoverability.

### AWS administrator, if storage is customer-managed

- Identify the actual AWS role/credential path used by the Databricks managed/external storage configuration and the principals that assume it.
- Confirm IAM trust, required S3 bucket/prefix actions, bucket policy, and KMS key policy for staging, checkpoint, and restore operations.
- If storage is Databricks-managed, the UC administrator must state that and provide the corresponding Databricks-managed authorization evidence; do not invent or require a customer role without evidence.

## 9. Ordered implementation phases

No phase below is authorized by this preparation task. Active-table protection is a release gate: do not enable a phase that leaves an executable direct-overwrite path available. Phase 0 and controlled capability tests require the stated administrator evidence/approval first.

| Phase | Files and intended changes | Dependencies | Validation criteria | Principal risks | Rollback |
|---|---|---|---|---|---|
| **0. Evidence and capability gate** | No repository changes initially. Admins verify identities/grants/storage/runtime/schema. Later, a separately approved disposable-test harness/config may be added outside active-table paths. | None. | Complete identity/grant matrix; schema/location authorization; runtime compatibility; disposable clone/replacement/restore tests preserve data and required metadata; concurrency/failure tests demonstrate fail-closed behavior. | Assuming a feature or grant; tests accidentally target active objects. | Stop before implementation; leave all active tables untouched. Disposable objects removed only through approved test cleanup. |
| **1. Control contract and run context** | `databricks/notebooks/00_bronze_ingestion.py`, `databricks/notebooks/08_advanced_pyspark_window_functions.py`; approved control-table DDL/config location only after authorization. Define parent run ID, attempt IDs, manifest schema, states, idempotency keys, and error propagation. | Phase 0; control schema/permissions. | Contract/unit tests reject missing IDs, duplicate attempts/selections, unknown feeds, and mismatched parent run; no active table write reachable from Notebook 00. | Breaking existing audit consumers; partial deployment. | Keep pipeline disabled until coordinated notebook versions are deployed; revert code only to a version that cannot invoke active overwrite. |
| **2. Single staging-only ingestion path** | `databricks/notebooks/00_bronze_ingestion.py`. Remove duplicate function and loops/direct stops write/schema ALTERs; use one ten-feed map and run/attempt-scoped staging only; persist per-attempt manifest/audit; raise on any required failure. | Phase 1 control contract and staging privileges. | Static scan finds no active Bronze write; all ten feeds map exactly once; retry creates a new target; failed/partial run cannot be selected or promote; audit read-back agrees. | Source schema drift, duplicate target naming, untracked failures. | Disable ingestion task; staging-only failures do not affect active tables; preserve attempt evidence. |
| **3. Staging validation and manifest selection** | `databricks/notebooks/04_bronze_quality_validation.py`. Add explicit staged mode consuming exact manifest; validate counts, schema fingerprints, common run ID and selected attempts; preserve response JSON contract. | Phase 2 and feed schema/count profiles. | Negative tests for missing/extra/duplicate feeds, mismatched run/attempt/digest, failed status, unexpected count/schema; existing active-validation response consumers remain compatible. | Historical fixed counts may reject valid new feed version; response compatibility. | Disable staged validation path; leave active tables unchanged; keep prior validation contract until compatible release is ready. |
| **4. Checkpoint, authorization, lock, promotion and recovery** | `databricks/notebooks/08_advanced_pyspark_window_functions.py` plus a narrowly scoped promotion/recovery module if needed; approved control objects. Implement ten verified checkpoints, authorization record, exclusive fail-closed lock, per-table promotion/verification, `RECOVERY_REQUIRED`, manual recovery. | Phases 0–3; tested exact mechanism; admin-approved permissions and sole writer boundary. | Disposable tests for partial promotion, stale worker, concurrent job/manual invocation, lock retention, restore metadata/content, failed recovery, and downstream blocking. No promotion begins with any missing checkpoint/authorization mismatch. | Multi-table non-atomicity; stale writer; metadata/grant loss; lock release too early. | Disable promotion, retain lock/checkpoints and block downstream; restore from verified checkpoints; no code rollback that re-enables direct writes. |
| **5. Orchestration and downstream release** | `databricks/notebooks/08_advanced_pyspark_window_functions.py`, and only job config files if administrators identify them. Bind every child result to the same run/manifest/validation IDs; run downstream only after `PROMOTED`; correct final Gold gate ordering after deciding whether it is preflight or post-run validation. | Phase 4 proven; all identity/ACL restrictions in place. | End-to-end controlled test on disposable tables; child failures stop pipeline; audit and state transitions reconcile; Silver/Gold contracts unchanged; active state stays unchanged on all pre-promotion failures. | Old job/manual path bypass; stale audit selection; quality gate ordering. | Disable pipeline/job; retain new control evidence; do not fall back to old direct-overwrite Notebook 00. |
| **6. Operational readiness and enablement** | Runbook/monitoring documentation and identified job configuration; no unrelated repository files. | Phases 0–5 and owner/operator sign-off. | Alerts for failed/incomplete/RECOVERY_REQUIRED state; recovery rehearsal complete; baselines freshly captured; operator and rollback access verified. | Human response gaps, cleanup too early, stale lock mishandling. | Keep production schedule disabled; require controlled manual recovery under approved runbook. |

**Deployment constraint:** Phases 1–5 must be released as a compatible, gated set. Do not deploy staging-only Notebook 00 while Notebook 08 still interprets its output as active-table ingestion and proceeds downstream. Do not enable the new promotion code before the checkpoint and recovery mechanism has passed disposable tests. A code rollback must never restore the current direct-overwrite path as an active production route.

## 10. Acceptance criteria

Production enablement requires all of the following:

- No path in Notebook 00 or any identified writer can overwrite an active Bronze table outside the controlled promotion identity and approved promotion operation.
- Exactly ten supported GTFS feeds; each attempt is isolated by run and attempt IDs; all selected manifest entries match the same pipeline run.
- A failed, missing, timed-out, or invalid feed fails the run and cannot produce promotion authorization.
- Notebook 04 validates exact selected manifest identity, every per-table count and schema contract, and returns a response compatible with Notebook 08.
- All ten active checkpoints pass schema, row-count, bidirectional content-equivalence, and required metadata/permission verification before any active write.
- Authorization binds exact manifest, validation run/status, checkpoint verification, and lock owner/state. Missing or mismatched evidence blocks promotion.
- A second promotion and all bypass/manual writes are blocked or excluded by a verified single-writer boundary. A simple expiring lease plus check-then-write does not satisfy this criterion.
- Promotion and restoration are tested on disposable tables for the exact runtime/table features. The plan makes no claim that ten Delta writes are atomic.
- Partial promotion, rollback failure, or uncertain worker termination sets `RECOVERY_REQUIRED`, holds the lock, blocks downstream/retries/cleanup, and pages an operator.
- Post-promotion verification proves all ten active tables match the selected manifest; only then can Silver/Gold tasks run.
- A fresh pre-change row-count/version baseline is captured and reconciled with owners. Historical 70,478 remains a comparison point, not assumed current truth.

## 11. Outstanding decisions and assumptions

1. Confirm whether `anvesh.bronze_staging` and `anvesh.bronze_control` exist and their approved ownership/location; repository/API visibility alone is not enough.
2. Obtain actual job, notebook, external orchestrator, and manual execution identities and effective grants. Repository `databricks.yml` does not configure these.
3. Select checkpoint and replacement methods only after capability tests establish data and metadata behavior for the exact UC Delta features/runtime.
4. Confirm whether AWS storage is Databricks-managed or customer-managed. AWS policy evidence is conditional on customer-managed resources.
5. Resolve the `bronze_stop_times` `TIME(6)` / `timeType-preview` runtime compatibility with the actual job runtime and an approved disposable test.
6. Determine whether feed-version counts are exact invariants or require an approved update/reconciliation process when GTFS releases change. Do not treat the historical 70,478 as universally permanent.
7. Choose an enforceable single-writer/manual-execution boundary. If stale workers cannot be proven quiescent and no atomic fencing boundary exists, automated promotion remains disabled and the process stays fail-closed and operator-controlled.
8. Confirm metadata requirements for replacement/restoration: table identity, grants, ownership, properties, constraints, schema, partitions, comments/tags, row filters/masks, and downstream dependencies.
9. Determine the policy for retention and deletion of abandoned staging attempts. Never clean entries referenced by a selected manifest, lock, promotion authorization, or `RECOVERY_REQUIRED` state.

Until these decisions and acceptance criteria are met, the safe operational state is: **do not run the current Notebook 00 against active Bronze tables and do not enable promotion.**
