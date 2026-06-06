# P6K-MODEL1 Provider Runtime Profile Gate Boundary

## Phase Summary
- phase: P6K-MODEL1
- baseline SHA: 8251d1e8cf71372af3e9c56b134b798fba8e584a
- task type: zephyr-core model provider boundary / runtime profile / live-provider gate contract
- latest completed phase: P6K-WEBHOOK-QA1 plus maintenance SHA 8251d1e
- current route: P6K-MODEL1 -> P6K-OCR1 / P6K-VLM1 / P6K-MODEL-QA1

## Why MODEL1 Follows WEBHOOK-QA1
WEBHOOK-QA1 protects public event surfaces from private payload leakage. IT6 already provides the
private vector handoff gate for future runtime consumers. MODEL1 adds the provider contract and
planning boundary needed before any model, OCR, VLM, GPU, provider, or vector runtime work.

## Files Changed
- `packages/zephyr-core/src/zephyr_core/contracts/v2/model_provider_contracts.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/model_provider_fixtures.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_model_provider_contracts.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_model_provider_fixtures.py`
- `docs/p6k/P6K_MODEL1_PROVIDER_RUNTIME_PROFILE_GATE_BOUNDARY.md`
- `validation/p6k_model1_report.json`

## Contract Summary
- `ModelProviderRefV1`
- `ModelRuntimeProfileRefV1`
- `ModelCapabilityRefV1`
- `ModelLiveProviderGateV1`
- `ModelInvocationPolicyRefV1`
- `ModelArtifactRefV1`
- `ModelProviderBoundarySetV1`

## Local-First Policy
- Local, domestic, and self-hostable planning comes first.
- Remote providers are optional future adapters only.
- Remote providers are disabled by default.
- Live provider calls require an explicit gate.
- No default path requires foreign SaaS model APIs.

## OCR / Layout / VLM / MODEL Separation
- PaddleOCR belongs to OCR/Layout/OCR-agent planning, not VLM.
- DeepSeek-OCR family belongs to LocalDocumentVLM/VLMProvider planning, not OCRAgent.
- MODEL1 does not verify exact model IDs.
- VLM planning must verify model cards or repos later before using exact model IDs.
- GPU is profile-only here; runtime remains later optional work.

## Boundary Assertions
- no model download
- no model dependencies
- no model runtime
- no GPU runtime
- no provider API calls
- no live provider calls
- no embedding/vector execution
- no destination write
- no OCR/VLM runtime
- no source/IT/UNS runtime changes
- no it-stream changes
- no uns-stream changes
- no zephyr-ingest changes
- no tools/dependency/uv.lock changes

## Productionization Note
Future MODEL runtime must consume these contracts rather than inventing provider payload shapes.
Future OCR and VLM tasks must remain separate. Future remote providers must be disabled by default
and protected by explicit live gates. Future GPU work must remain profile-based and optional.

## Validation Commands Run
- `git status --short`
- `git diff --stat`
- `git diff --check`
- scoped MODEL1 diff check
- focused MODEL1 contract/fixture tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health Note
- task_realization: real/substantive
- downstream_impact: creates a stable pre-runtime provider boundary for MODEL/OCR/VLM planning.
- productionization_value: prevents model runtime payloads, secrets, weights, endpoints, GPU runtime, and provider responses from entering kernel contracts.
- px_issues: none
- kernel_route_health: healthy
