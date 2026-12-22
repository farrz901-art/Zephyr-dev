# P6K-PLAT2 Public Job / Run / Artifact View Contract

## Phase Summary

- phase: P6K-PLAT2
- baseline SHA: 030f6e0cfda78e3a201c43d61152ce75350a1206
- task type: zephyr-core pure public Job / Run / Artifact View contract
- latest completed phase: P6K-P6AUDIT-FIX0
- current route: P6K-PLAT2 -> P6K-PLAT3 / P6K-PLAT4 / P6K-PLAT-QA1

## Why PLAT2 Follows PLAT1 And P6AUDIT-FIX0

PLAT1 defined the public API envelope, request context, and opaque refs. PLAT1-FIX0 hardened recursive Machine Evidence metadata guards. P6AUDIT-FIX0 restored P6 handoff audit stability by excluding generated local temp artifacts without weakening audit rules.

PLAT2 defines public views for job, run, and artifact object kinds so shell layers can render public work status and public refs without reading Machine Evidence artifact trees directly.

## Files Created Or Modified

- packages/zephyr-core/src/zephyr_core/contracts/v2/platform_job_run_artifact_contracts.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/platform_job_run_artifact_fixtures.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py
- packages/zephyr-core/src/zephyr_core/tests/test_platform_job_run_artifact_contracts.py
- packages/zephyr-core/src/zephyr_core/tests/test_platform_job_run_artifact_fixtures.py
- docs/p6k/P6K_PLAT2_PUBLIC_JOB_RUN_ARTIFACT_VIEW_CONTRACT.md
- validation/p6k_plat2_report.json

## Contract Summary

- PlatPublicJobViewV1: public job identity, display status, submitted refs, and public run refs.
- PlatPublicRunViewV1: public run identity, status, public summary, artifact refs, warnings, and timestamps.
- PlatPublicArtifactViewV1: public artifact identity, kind, display fields, public refs, and safe metadata.
- PlatPublicArtifactRefV1: compact public artifact ref for run summaries.
- PlatPublicRunSummaryV1: public non-negative counts only.
- PlatPublicJobRunListViewV1: public list view over jobs, runs, and optional artifacts with duplicate-id guards.

## Boundary Assertions

- no job runner runtime
- no workflow runtime
- no artifact IO
- no artifact registry runtime
- no source/destination runtime
- no IT runtime
- no UNS runtime
- no Web routes
- no API server
- no auth/RBAC/session
- no user/account/workspace membership enforcement
- no tenant provisioning
- no subscription/billing/quota/license/HWID/commercial logic
- no secret resolution or credential storage
- no Cloud/K8s/Helm
- no OCR/VLM/MODEL/GPU runtime
- no provider/network calls
- no tools changed
- no P6 audit rules changed
- no dependency changed
- uv.lock unchanged

## Shell-Core Separation Notes

Shell layers consume public job/run/artifact views through object refs and public API envelopes. Shell layers must not read Machine Evidence trees directly. The kernel exposes public view payloads only and does not authorize, bill, resolve secrets, provision tenants, enforce memberships, or make commercial decisions.

## Explicit Future Route

- P6K-PLAT3: Shell policy reference boundary
- P6K-PLAT4: CredentialRef / SecretRef contract
- P6K-PLAT-QA1: Shell-Core separation audit
- P6K-IT-QA1: it-stream must-not-partition / must-not-hidden-embed audit
- P6K-SRC3 / P6K-DEST3 later

## Validation Commands Run

- git status --short: PASS with known unrelated local dirty files not staged
- git diff --stat: PASS
- global git diff --check: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped PLAT2 diff check: PASS
- focused PLAT2 contract/fixture tests: PASS
- make test-core: PASS
- make test-contracts: PASS
- make test-fixtures: PASS
- make check: PASS

## Known Local Validation Condition

Global git diff --check may fail due to known local dirty personal files. Scoped PLAT2 diff check must pass.
