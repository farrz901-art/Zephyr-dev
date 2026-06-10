# P6K VLM Package Provider Plan1 Boundary

## Phase Summary
- phase: P6K-VLM-PACKAGE-PROVIDER-PLAN1
- baseline SHA: d9faa29de664b6a96a15334f96912cebc2a3e51e
- task type: zephyr-core VLM package provider adapter planning boundary
- latest completed phase: P6K-VLM-PACKAGE-RUNTIME-SKELETON-QA1-FIX0
- current route: P6K-VLM-PACKAGE-PROVIDER-PLAN1 -> P6K-VLM-PACKAGE-PROVIDER-PLAN-QA1

## Why Provider Planning Follows Runtime Skeleton QA
The zephyr-vlm package now has a metadata-only API surface and an inert runtime.py skeleton. Provider planning follows that QA boundary so future provider adapter work must pass refs-only planning, prerequisite refs, and false-only gates before any implementation, dependency, model, GPU, or provider execution surface is introduced.

## Files Changed
- packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_provider_plan_contracts.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_provider_plan_fixtures.py
- packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py
- packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_provider_plan_contracts.py
- packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_provider_plan_fixtures.py
- docs/p6k/P6K_VLM_PACKAGE_PROVIDER_PLAN1_BOUNDARY.md
- validation/p6k_vlm_package_provider_plan1_report.json

## Contract Summary
- VlmPackageProviderPlanRefV1 records a future provider candidate as refs only.
- VlmPackageProviderPrerequisiteRefV1 records prerequisite review refs only.
- VlmPackageProviderGateV1 keeps all provider, model, GPU, dependency, and runtime gates false.
- VlmPackageProviderBoundarySetV1 validates unique refs and gate/prerequisite references.

## Provider Candidate Boundary
- DeepSeek-OCR and DeepSeek-OCR-2 may appear only as LocalDocumentVLM candidate refs.
- Candidate refs are planning strings, not imports, model IDs, endpoints, paths, or dependency specs.
- PaddleOCR remains OCR/Layout/OCR-agent path and is not a VLM provider candidate.

## Boundary Assertions
- no provider implementation
- no provider adapter
- no provider call
- no model connection
- no model weight download
- no GPU runtime
- no dependency change
- no packages/zephyr-vlm change
- no runtime.py change
- no root pyproject change
- no uv.lock change
- no packages/zephyr-ocr
- no PLAT shell/account/Web/billing/commercial logic

## Productionization Note
Provider planning does not create provider readiness. This phase does not connect models, download weights, enable GPU runtime, add dependencies, or introduce local/remote provider execution. Future dependency review remains separate, and any future model/download/GPU work must be explicitly announced before introduction.

## Validation Commands Run
- git status --short
- git diff --stat
- git diff --check
- git ls-files for *.egg-info
- focused P6K-VLM-PACKAGE-PROVIDER-PLAN1 tests
- make test-core
- make test-contracts
- make test-fixtures
- make check

## Engineering Health Note
- task_realization: real/substantive
- downstream_impact: future provider adapter work must pass refs-only and false-only planning gates first
- productionization_value: separates provider planning from dependency, model, GPU, and execution work
- px_issues: none
- kernel_route_health: healthy
