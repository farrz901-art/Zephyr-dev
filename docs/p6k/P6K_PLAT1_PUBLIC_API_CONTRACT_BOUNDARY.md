# P6K-PLAT1 Public API Contract Boundary

## Phase summary

- phase: P6K-PLAT1
- baseline SHA: 2b5b4171392bc8423fe80d9e01e8121d2375f6b3
- task type: zephyr-core pure public API contract / validator / fixture / contract-test
- latest completed phase: P6K-IT2
- current route: P6K-PLAT1 -> P6K-PLAT2 / P6K-PLAT3 / P6K-IT-QA1

## Why PLAT1 follows IT1/IT2

ART1 and EL1 defined the Public Elements View and Public Chunk View boundaries. IT1 and IT2
defined structured sync and read contract surfaces. PLAT1 defines a kernel public API envelope and
request context boundary over those public surfaces without exposing Machine Evidence artifact
trees.

PLAT1 is a pure contract phase. It does not implement Web routes, an API server, auth, billing,
secret resolution, shell runtime, cloud deployment, or source/destination runtime.

## FIX0 note

P6K-PLAT1-FIX0 hardened recursive Machine Evidence rejection in public API metadata and error
metadata. PlatPublicApiEnvelopeV1.metadata, PlatPublicApiResultV1.metadata, and
PlatPublicApiErrorV1.metadata now reject Machine Evidence payload keys such as diagnostics,
pipeline_result, run_manifest, and backend_request even when nested under public metadata objects.

## Files created/modified

- packages/zephyr-core/src/zephyr_core/contracts/v2/platform_api_contracts.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/platform_api_fixtures.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py
- packages/zephyr-core/src/zephyr_core/tests/test_platform_api_contracts.py
- packages/zephyr-core/src/zephyr_core/tests/test_platform_api_fixtures.py
- docs/p6k/P6K_PLAT1_PUBLIC_API_CONTRACT_BOUNDARY.md
- validation/p6k_plat1_report.json

## Contract summary

- PlatOpaqueRefV1: reference-only object for actor, workspace, credential, policy context, external
  secret, and tenant refs.
- PlatRequestContextV1: request context carrying opaque refs, surface, idempotency key, trace id,
  and metadata without shell-owned user/account/auth/billing objects.
- PlatPaginationV1: public pagination shape with limit, cursor, next cursor, and has-more fields.
- PlatPublicApiErrorV1: public error object with error kind, message, optional code/field/public
  ref, and metadata.
- PlatPublicApiEnvelopeV1: public object envelope using object_kind and object_ref, not embedded
  Machine Evidence payloads.
- PlatPublicApiResultV1: public API result with success/partial/failed status invariants.

## Boundary assertions

- no Web routes
- no API server
- no auth/RBAC/session
- no user/account/workspace membership enforcement
- no tenant provisioning
- no subscription/billing/quota/license/HWID/commercial logic
- no secret resolution or credential storage
- no Cloud/K8s/Helm
- no source/destination runtime
- no IT runtime
- no UNS runtime
- no OCR/VLM/MODEL/GPU runtime
- no provider/network calls
- no tools changed
- no dependency changed
- uv.lock unchanged

## Shell-core separation notes

The kernel carries opaque refs only: actor_ref, workspace_ref, credential_ref, policy_context_ref,
external_secret_ref, and tenant_ref. Shell layers own auth, RBAC, accounts, tenancy, billing,
quotas, license, secret resolution, UI, Web routes, cloud deployment, and commercial decisions.

The kernel validates formats and propagates/audits refs only. It does not authorize, rate-limit,
bill, enforce subscription, resolve secrets, provision tenants, or make commercial decisions.

## Explicit future route

- P6K-PLAT2: Public Job / Run / Artifact View contract
- P6K-PLAT3: Shell policy reference boundary
- P6K-PLAT4: CredentialRef / SecretRef contract
- P6K-PLAT-QA1: Shell-Core separation audit
- P6K-IT-QA1: it-stream must-not-partition / must-not-hidden-embed audit
- P6K-SRC3 / P6K-DEST3 later

## Validation commands run

- git status --short: PASS
- git diff --stat: PASS
- global git diff --check: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped PLAT1 diff check: PASS
- scoped PLAT1-FIX0 diff check: PASS
- focused PLAT1 tests: PASS
- make test-core: FAIL_LOCAL_TEMP_ARTIFACT
- make test-contracts: PASS
- make test-fixtures: PASS
- make check: PASS

## Known local validation condition

Global git diff --check may fail due to known local dirty personal files. The scoped PLAT1 diff
check must pass and did pass.

In this local worktree, make test-core failed in
packages/zephyr-ingest/src/zephyr_ingest/tests/test_p6_m1_boundary_handoff.py because the P6
handoff scan read unrelated untracked root temp artifacts under .codex_tmp_* that contain historical
commercial-denylist fixture text. Focused PLAT1 tests, make test-contracts, make test-fixtures, and
make check passed.
