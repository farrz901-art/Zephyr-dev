# P6K-VLM1 Local Document VLM Boundary

## Phase Summary
- phase: P6K-VLM1
- baseline SHA: a5a6c98fe6fe5aaa5c342d5f40f24dd9fa30cdcc
- task type: zephyr-core LocalDocumentVLM / document-understanding VLM contract-planning boundary
- latest completed phase: P6K-OCR-QA1
- current route: P6K-VLM1 -> P6K-VLM-QA1

## Why VLM1 Follows OCR-QA1
MODEL-QA1 verified the model provider boundary. OCR-QA1 verified the OCR-agent/Layout boundary.
VLM1 now adds the LocalDocumentVLM planning boundary without runtime work. DeepSeek-OCR family
planning must stay in LocalDocumentVLM/VLMProvider scope, not OCRAgent.

## Files Changed
- `packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_provider_contracts.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_provider_fixtures.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_vlm_provider_contracts.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_vlm_provider_fixtures.py`
- `docs/p6k/P6K_VLM1_LOCAL_DOCUMENT_VLM_BOUNDARY.md`
- `validation/p6k_vlm1_report.json`

## Contract Summary
- `VlmProviderRefV1`
- `VlmRuntimeProfileRefV1`
- `VlmCapabilityRefV1`
- `VlmProviderGateV1`
- `VlmInvocationPolicyRefV1`
- `VlmArtifactRefV1`
- `VlmBoundarySetV1`

## VLM Route
- Preferred local document-understanding VLM planning target is DeepSeek-OCR family.
- DeepSeek-OCR family belongs to LocalDocumentVLM/VLMProvider path, not OCRAgent.
- Exact model ID verification is deferred to a later VLM model-card verification phase.
- VLM1 creates no runtime package and no VLM runtime.

## OCR Separation
- PaddleOCR belongs to OCR/Layout/OCR-agent path, not VLM.
- OCR runtime/package remains separate and future-only.
- VLM1 does not add PaddleOCR dependency or OCR runtime.

## Boundary Assertions
- no packages/zephyr-vlm
- no packages/zephyr-ocr
- no VLM runtime
- no DeepSeek dependency
- no model weights
- no model dependencies
- no GPU runtime
- no provider API calls
- no live provider calls
- no embedding/vector execution
- no destination write
- no OCR/Layout runtime
- no source/IT/UNS runtime changes
- no it-stream changes
- no uns-stream changes
- no zephyr-ingest changes
- no tools/dependency/uv.lock changes

## Productionization Note
Future packages/zephyr-vlm may be introduced in a later VLM runtime/worker phase, not VLM1. Future
VLM worker should remain local/domestic/self-hostable first. Future exact model ID verification must
happen before runtime/dependency work. Future VLM runtime must consume these contracts, and future
OCR runtime remains separate.

## Validation Commands Run
- `git status --short`
- `git diff --stat`
- `git diff --check`
- scoped VLM1 diff check
- focused VLM1 contract/fixture tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health Note
- task_realization: real/substantive
- downstream_impact: creates a stable pre-runtime LocalDocumentVLM boundary before VLM worker or model-card planning.
- productionization_value: prevents VLM outputs, document-understanding payloads, weights, endpoints, GPU configs, and live calls from entering kernel contracts.
- px_issues: none
- kernel_route_health: healthy
