# P6K-PLAT-QA1 Shell-Core Separation Audit

## Phase Summary

- phase: P6K-PLAT-QA1
- baseline SHA: da955fab8bc8995cce1d207a09aa107c9d371ed6
- task type: audit-only / static shell-core separation tests / docs-report
- latest completed phase: P6K-PLAT4
- current route: P6K-PLAT-QA1 -> P6K-IT-QA1 / P6K-SRC3 / P6K-DEST3

## Audit Scope

PLAT-QA1 audits the public platform contract boundary created by PLAT1 through PLAT4:

- PLAT1 public API envelope, request context, and opaque refs.
- PLAT2 public Job / Run / Artifact Views.
- PLAT3 shell policy reference contracts.
- PLAT4 CredentialRef / SecretRef contracts.

The audit is static and contract-only. It does not add product contracts, runtime behavior, scanner rules, tool behavior, or package-boundary exceptions.

## Files Created

- packages/zephyr-core/src/zephyr_core/tests/test_platform_shell_core_separation_audit.py
- docs/p6k/P6K_PLAT_QA1_SHELL_CORE_SEPARATION_AUDIT.md
- validation/p6k_plat_qa1_report.json

## Static Checks Added

- PLAT contract modules import only narrow pure stdlib modules and zephyr_core pure contract modules.
- PLAT contract source has no non-string runtime import references to runtime packages, web frameworks, provider clients, secret managers, cloud packages, process/thread APIs, or network packages.
- PLAT contract source has no runtime behavior identifiers such as secret resolution, credential resolution, live credential validation, provider calls, network calls, route handlers, auth calls, policy enforcement, or quota enforcement.
- Public PLAT TypedDict fields do not expose Machine Evidence payload keys, shell runtime fields, policy payloads, resolver payloads, secret material, or credential material.
- Machine Evidence payload keys remain present only as rejection guard sets in PLAT contracts.
- PLAT contract modules define pure contract shapes only and do not introduce runtime classes.

## Boundary Assertions

- no new runtime behavior
- no new public product contract surface
- no policy engine
- no policy evaluation
- no allow/deny enforcement
- no secret resolution
- no credential storage
- no credential validation
- no env/file/vault/keychain/cloud/Kubernetes secret reads
- no secret manager integration
- no encryption/decryption/signing/token refresh/rotation runtime
- no provider calls
- no Web routes
- no API server
- no auth/RBAC/session/account/workspace membership logic
- no tenant provisioning
- no subscription/billing/quota/license/HWID/commercial logic
- no source/destination runtime
- no IT runtime
- no UNS runtime
- no job runtime
- no artifact IO
- no OCR/VLM/MODEL/GPU runtime
- no network calls
- no Cloud/K8s/Helm
- no tools changed
- no P6 audit rules changed
- no dependency changed
- uv.lock unchanged

## Findings

No P1/P2/P3 shell-core separation blockers were found. The PLAT1-PLAT4 contract modules remain refs-only and public-view-only, with Machine Evidence keys represented as rejection guards rather than public payload fields.

## Validation Commands Run

- git status --short: PASS with known unrelated local dirty files not staged
- git diff --stat: PASS
- global git diff --check: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped PLAT-QA1 diff check: PASS
- focused PLAT-QA1 audit tests: PASS
- make test-core: PASS
- make test-contracts: PASS
- make check: PASS

## Engineering Health Note

PLAT-QA1 strengthens future production shell-core separation by making the PLAT1-PLAT4 boundary anti-drift testable before IT-QA1, SRC3, DEST3, MODEL1, OCR1, and VLM1 work begins. Kernel route health remains healthy; no residual P-level issues are recorded for this audit.
