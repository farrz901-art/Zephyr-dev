# P6K-PLAT3 Shell Policy Reference Boundary

## Phase Summary

- phase: P6K-PLAT3
- baseline SHA: 451a56f7210b91191f2fd1c07e749ed61143b6f4
- task type: zephyr-core pure shell policy reference boundary contract
- latest completed phase: P6K-PLAT2
- current route: P6K-PLAT3 -> P6K-PLAT4 / P6K-PLAT-QA1

## Why PLAT3 Follows PLAT2

PLAT1 defined public API envelope, request context, and opaque refs. PLAT2 defined public Job / Run / Artifact Views. PLAT3 defines policy references over those public surfaces without implementing shell policy logic in the kernel.

This keeps the kernel stable as a public reference carrier while shell layers remain responsible for actual policy evaluation, enforcement, accounts, sessions, memberships, tenancy, secret resolution, and commercial policy.

## Files Created Or Modified

- packages/zephyr-core/src/zephyr_core/contracts/v2/platform_policy_reference_contracts.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/platform_policy_reference_fixtures.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py
- packages/zephyr-core/src/zephyr_core/tests/test_platform_policy_reference_contracts.py
- packages/zephyr-core/src/zephyr_core/tests/test_platform_policy_reference_fixtures.py
- docs/p6k/P6K_PLAT3_SHELL_POLICY_REFERENCE_BOUNDARY.md
- validation/p6k_plat3_report.json

## Contract Summary

- PlatShellPolicyRefV1: stable shell-owned policy ref, kind, version/owner refs, surface, and safe metadata.
- PlatPolicyBoundObjectRefV1: public object kind plus object ref targeted by a policy requirement.
- PlatPolicyRequirementRefV1: requirement ref bound to a public object and policy ref, with opaque context refs only.
- PlatPolicyDecisionRefV1: decision reference/status marker only, not an allow/deny payload.
- PlatPolicyReferenceSetV1: aggregate policy/requirement/decision reference set with duplicate-id guards.

## Boundary Assertions

- no policy engine
- no policy evaluation
- no allow/deny enforcement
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
- no job runtime
- no artifact IO
- no OCR/VLM/MODEL/GPU runtime
- no provider/network calls
- no tools changed
- no P6 audit rules changed
- no dependency changed
- uv.lock unchanged

## Shell-Core Separation Notes

The shell owns actual policy evaluation and enforcement. The kernel carries refs only. Policy decision refs are reference/status markers, not enforcement decisions. Shell layers must not force the kernel to resolve secrets, enforce memberships, enforce commercial policy, provision tenants, or make allow/deny decisions.

## Future Route

- P6K-PLAT4: CredentialRef / SecretRef contract
- P6K-PLAT-QA1: Shell-Core separation audit
- P6K-IT-QA1: it-stream must-not-partition / must-not-hidden-embed audit
- P6K-SRC3 / P6K-DEST3 later

## Validation Commands Run

- git status --short: PASS with known unrelated local dirty files not staged
- git diff --stat: PASS
- global git diff --check: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped PLAT3 diff check: PASS
- focused PLAT3 contract/fixture tests: PASS
- make test-core: PASS
- make test-contracts: PASS
- make test-fixtures: PASS
- make check: PASS

## Engineering Health Note

PLAT3 strengthens future production shell-core separation by giving public objects stable policy refs without moving policy execution into zephyr-core. No P1/P2/P3 kernel route issues were introduced or observed in this phase.
