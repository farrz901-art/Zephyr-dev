# P6K-OCR1 OCR Agent Layout Boundary

## Phase Summary
- phase: P6K-OCR1
- baseline SHA: c801569d42521fb7b2e4df4f2bcf9e3b5488385f
- task type: zephyr-core OCR agent / Layout contract-planning boundary
- latest completed phase: P6K-MODEL-QA1
- current route: P6K-OCR1 -> P6K-OCR-QA1 / P6K-VLM1

## Why OCR1 Follows MODEL-QA1
MODEL-QA1 verifies the model provider boundary remains local-first, disabled-by-default for remote
providers, live-gated, and no-runtime. OCR1 adds the OCR-agent/Layout planning boundary without
runtime work. PaddleOCR planning must stay in OCR/Layout/OCR-agent scope, not VLM.

## Files Changed
- `packages/zephyr-core/src/zephyr_core/contracts/v2/ocr_agent_contracts.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/ocr_agent_fixtures.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_ocr_agent_contracts.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_ocr_agent_fixtures.py`
- `docs/p6k/P6K_OCR1_OCR_AGENT_LAYOUT_BOUNDARY.md`
- `validation/p6k_ocr1_report.json`

## Contract Summary
- `OcrAgentRefV1`
- `OcrRuntimeProfileRefV1`
- `OcrCapabilityRefV1`
- `OcrProviderGateV1`
- `OcrExecutionPolicyRefV1`
- `OcrArtifactRefV1`
- `OcrBoundarySetV1`

## OCR Route
- Preferred OCR-agent planning target is PaddleOCR agent / PaddleOCR pipeline.
- PaddleOCR belongs to OCR/Layout/OCR-agent path, not VLM.
- Windows native PaddleOCR is not production main path.
- Docker/Linux worker remains future preferred planning target.
- OCR1 creates no runtime package and no OCR runtime.

## VLM Separation
- DeepSeek-OCR family belongs to LocalDocumentVLM/VLMProvider planning, not OCRAgent.
- Exact DeepSeek model ID verification is deferred to VLM planning.
- OCR1 does not verify model cards or repos.

## Boundary Assertions
- no packages/zephyr-ocr
- no OCR runtime
- no Layout runtime
- no PaddleOCR dependency
- no model weights
- no GPU runtime
- no provider API calls
- no live provider calls
- no embedding/vector execution
- no destination write
- no VLM runtime
- no source/IT/UNS runtime changes
- no it-stream changes
- no uns-stream changes
- no zephyr-ingest changes
- no tools/dependency/uv.lock changes

## Productionization Note
Future packages/zephyr-ocr may be introduced in a later OCR runtime/worker phase, not OCR1. Future
OCR worker should prefer Docker/Linux planning target. Future OCR runtime must consume these
contracts, and future VLM runtime remains separate.

## Validation Commands Run
- `git status --short`
- `git diff --stat`
- `git diff --check`
- scoped OCR1 diff check
- focused OCR1 contract/fixture tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health Note
- task_realization: real/substantive
- downstream_impact: creates a stable pre-runtime OCR/Layout boundary before OCR worker or VLM planning.
- productionization_value: prevents OCR outputs, layout payloads, engine configs, weights, endpoints, and live calls from entering kernel contracts.
- px_issues: none
- kernel_route_health: healthy
