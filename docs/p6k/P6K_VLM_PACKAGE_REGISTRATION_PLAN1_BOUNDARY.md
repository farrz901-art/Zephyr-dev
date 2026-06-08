# P6K VLM Package Registration Plan Boundary

## Phase Summary

- phase: P6K-VLM-PACKAGE-REGISTRATION-PLAN1
- baseline SHA: 9b05aa61d28c226ee6668aad5374fa4ad30a1e21
- task type: zephyr-core VLM package registration/root wiring planning boundary
- latest completed phase: P6K-VLM-PACKAGE-SKELETON-QA1
- current route: P6K-VLM-PACKAGE-REGISTRATION-PLAN1 -> P6K-VLM-PACKAGE-REGISTRATION-PLAN-QA1

## Why Registration Planning Follows Skeleton QA

P6K-VLM-PACKAGE-SKELETON-QA1 verified that `packages/zephyr-vlm` exists only as an inert uv workspace skeleton, that `uv.lock` contains workspace metadata only, and that root `pyproject.toml` has no dependency wiring. This phase records future root registration and wiring as zephyr-core planning refs only.

## Files Changed

- `packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_registration_plan_contracts.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_registration_plan_fixtures.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_plan_contracts.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_plan_fixtures.py`
- `docs/p6k/P6K_VLM_PACKAGE_REGISTRATION_PLAN1_BOUNDARY.md`
- `validation/p6k_vlm_package_registration_plan1_report.json`

## Contract Summary

- `VlmPackageRegistrationPlanRefV1` records package registration planning refs with `package_registered=false`.
- `VlmRootWorkspaceWiringPlanRefV1` records root workspace/source wiring planning refs with `root_source_added=false` and `root_dependency_added=false`.
- `VlmRootDependencyGroupPlanRefV1` records dependency-group planning refs with `dependency_group_added=false` and `dependency_install_allowed=false`.
- `VlmPackageImportExposurePlanRefV1` records future import exposure planning refs with `import_exposure_approved=false`.
- `VlmPackageRegistrationGateV1` records false-only gates for registration, root wiring, dependency groups, import exposure, dependency install, and runtime import.
- `VlmPackageRegistrationBoundarySetV1` groups the refs and validates uniqueness, gate references, and false-only invariants.

## Boundary Assertions

- no root pyproject change
- no uv.lock change
- no root dependency wiring
- no tool.uv.sources wiring
- no dependency group wiring
- no package registration
- no dependencies
- no optional dependencies
- no scripts/entrypoints
- no runtime imports
- no VLM runtime
- no worker
- no provider adapter
- no model download
- no GPU runtime
- no provider calls
- no packages/zephyr-ocr

## Productionization Note

Registration planning does not register `zephyr-vlm`, create runtime readiness, or approve dependencies/imports. Actual package registration, dependency review, runtime implementation, model work, and GPU enablement remain separate future phases.

## Validation Commands Run

- git status --short
- git diff --stat
- git diff --check
- scoped VLM-PACKAGE-REGISTRATION-PLAN1 diff check
- focused VLM-PACKAGE-REGISTRATION-PLAN1 tests
- make test-core
- make test-contracts
- make test-fixtures
- make check

## Engineering Health Note

- task_realization: real/substantive
- downstream_impact: establishes a planning-only root wiring contract before actual package registration
- productionization_value: prevents premature root dependency/source wiring and runtime import exposure
- px_issues: none
- kernel_route_health: healthy
