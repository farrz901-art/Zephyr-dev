# P6K-VLM-LICENSE1 Review Gate

## Phase Summary
- phase: P6K-VLM-LICENSE1
- baseline SHA: 94c1ba9240135d23ed56183732810fa9e0e7d87c
- task type: zephyr-core VLM license reference / review-gate boundary
- latest completed phase: P6K-VLM-MODELCARD-QA1
- current route: P6K-VLM-LICENSE1 -> P6K-VLM-LICENSE-QA1 / P6K-VLM-SAFETY1

## Why VLM-LICENSE1 Follows VLM-MODELCARD-QA1
MODELCARD-QA1 verified identity refs do not replace license review. LICENSE1 records observed license refs and review gates without legal approval.

## External References Used
- DeepSeek-OCR observed repo license: MIT.
- DeepSeek-OCR-2 observed repo license: Apache-2.0.
- These are license references only, not legal approval.

## Files Changed
- `packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_license_contracts.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_license_fixtures.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_vlm_license_contracts.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_vlm_license_fixtures.py`
- `docs/p6k/P6K_VLM_LICENSE1_REVIEW_GATE.md`
- `validation/p6k_vlm_license1_report.json`

## Contract Summary
- `VlmLicenseReferenceRefV1`
- `VlmLicenseObligationRefV1`
- `VlmLicenseRiskNoteRefV1`
- `VlmLicenseReviewGateV1`
- `VlmLicenseBoundarySetV1`

## Boundary Assertions
- no legal approval
- no commercial-use approval
- no license conclusion
- no full license text embedded
- no GitHub/Hugging Face API response
- no repo clone
- no model download
- no model dependencies
- no VLM runtime
- no DeepSeek dependency
- no GPU runtime
- no provider API calls
- no live provider calls
- no endpoint/download/local path exposure
- no weights/tokenizer/config payload
- no embeddings/vectors/provider/model/VLM/OCR/Layout outputs
- no it-stream changes
- no uns-stream changes
- no zephyr-ingest changes
- no tools/dependency/uv.lock changes

## Productionization Note
License refs do not replace legal review. License refs do not replace safety review. Future license QA should audit these refs. Future legal/compliance review remains separate. Future runtime/package/dependency work remains separate.

## Validation Commands Run
- `git status --short`
- `git diff --stat`
- `git diff --check`
- scoped VLM-LICENSE1 diff check
- focused VLM-LICENSE1 contract/fixture tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health Note
- task_realization: real/substantive
- downstream_impact: gives future VLM license QA, legal review, safety review, and runtime planning a stable refs-only license gate.
- productionization_value: separates observed license IDs and review cues from legal approval, commercial approval, and runtime readiness.
- px_issues: none
- kernel_route_health: healthy
