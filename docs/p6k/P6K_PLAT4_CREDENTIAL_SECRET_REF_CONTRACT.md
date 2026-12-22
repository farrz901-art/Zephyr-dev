# P6K-PLAT4 Credential Secret Ref Contract

## Phase Summary

- phase: P6K-PLAT4
- baseline SHA: dbbe02abe2bc8cbae978d6e37badd463d09abc11
- task type: zephyr-core pure CredentialRef / SecretRef boundary contract
- latest completed phase: P6K-PLAT3
- current route: P6K-PLAT4 -> P6K-PLAT-QA1 / P6K-IT-QA1

## Why PLAT4 Follows PLAT3

PLAT1 defined public API context refs. PLAT2 defined public Job / Run / Artifact Views. PLAT3 defined shell policy refs without policy engine or enforcement.

PLAT4 defines credential and secret refs without moving secret resolution, credential storage, credential validation, provider checks, or deployment-owned secret manager behavior into the kernel.

## Files Created Or Modified

- packages/zephyr-core/src/zephyr_core/contracts/v2/platform_credential_secret_contracts.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/platform_credential_secret_fixtures.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py
- packages/zephyr-core/src/zephyr_core/tests/test_platform_credential_secret_contracts.py
- packages/zephyr-core/src/zephyr_core/tests/test_platform_credential_secret_fixtures.py
- docs/p6k/P6K_PLAT4_CREDENTIAL_SECRET_REF_CONTRACT.md
- validation/p6k_plat4_report.json

## Contract Summary

- PlatSecretRefV1: public secret reference, kind, resolution boundary marker, owner/workspace refs, and safe metadata.
- PlatCredentialRefV1: public credential reference, kind, usage, status, linked secret refs, and safe metadata.
- PlatCredentialBindingRefV1: binding reference from a credential ref to a public target ref.
- PlatCredentialRequirementRefV1: declared credential or secret requirement reference without resolution or enforcement.
- PlatCredentialReferenceSetV1: aggregate credential, secret, binding, and requirement refs with duplicate-id and cross-ref guards.

## Boundary Assertions

- no secret resolution
- no credential storage
- no credential validation
- no env/file/vault/keychain/cloud/Kubernetes secret reads
- no secret manager integration
- no encryption/decryption/signing/token refresh/rotation runtime
- no provider calls
- no policy engine
- no policy evaluation
- no allow/deny enforcement
- no Web routes
- no API server
- no auth/RBAC/session
- no user/account/workspace membership enforcement
- no tenant provisioning
- no subscription/billing/quota/license/HWID/commercial logic
- no source/destination runtime
- no IT runtime
- no UNS runtime
- no job runtime
- no artifact IO
- no OCR/VLM/MODEL/GPU runtime
- no Cloud/K8s/Helm
- no tools changed
- no P6 audit rules changed
- no dependency changed
- uv.lock unchanged

## Shell-Core Separation Notes

Shell and deployment layers own actual credential storage, secret resolution, secret manager integration, credential validation, access enforcement, and provider-specific credential checks.

The kernel carries refs only. Secret refs do not contain secret material. Credential refs do not contain credential material. Future providers must consume refs through explicit resolver boundaries outside zephyr-core.

## Future Route

- P6K-PLAT-QA1: Shell-Core separation audit
- P6K-IT-QA1: it-stream must-not-partition / must-not-hidden-embed audit
- P6K-SRC3 / P6K-DEST3 later
- MODEL/OCR/VLM provider boundaries later

## Validation Commands Run

- git status --short: PASS with known unrelated local dirty files not staged
- git diff --stat: PASS
- global git diff --check: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped PLAT4 diff check: PASS
- focused PLAT4 contract/fixture tests: PASS
- make test-core: PASS
- make test-contracts: PASS
- make test-fixtures: PASS
- make check: PASS

## Engineering Health Note

PLAT4 strengthens future production shell-core and provider boundary work by giving later source, destination, MODEL, OCR, VLM, and provider adapters stable credential and secret refs without letting zephyr-core resolve, store, validate, or materialize secrets. No P1/P2/P3 kernel route issues were introduced or observed in this phase.
