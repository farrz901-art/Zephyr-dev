# P6K-WEBHOOK1 Event Schema Signature Boundary

## Phase Summary

- phase: P6K-WEBHOOK1
- baseline SHA: 71513fd7fe5a1b987f925ce5dc04f213d9aa3a06
- task type: zephyr-core public event / webhook schema / signature-ref boundary
- latest completed phase: P6K-IT-QA2
- current route: P6K-WEBHOOK1 -> P6K-MODEL1 / P6K-OCR1 / P6K-VLM1 / WEBHOOK2 later

## Why WEBHOOK1 Follows IT-QA2

IT-QA2 audited the end-to-end IT chain. WEBHOOK1 defines safe public event refs/summaries before any delivery runtime. Full text in IT6 handoff items must remain private runtime data, not public event payload.

## Files Changed

- `packages/zephyr-core/src/zephyr_core/contracts/v2/webhook_event_contracts.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/webhook_event_fixtures.py`
- `packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_webhook_event_contracts.py`
- `packages/zephyr-core/src/zephyr_core/tests/test_webhook_event_fixtures.py`
- `docs/p6k/P6K_WEBHOOK1_EVENT_SCHEMA_SIGNATURE_BOUNDARY.md`
- `validation/p6k_webhook1_report.json`

## Contract Summary

- `PublicEventSubjectRefV1`
- `PublicEventArtifactRefV1`
- `PublicEventPayloadSummaryV1`
- `PublicEventEnvelopeV1`
- `PublicEventSignatureRefV1`
- `PublicEventDeliveryRefV1`
- `PublicEventBatchV1`

## Boundary Assertions

- no webhook delivery runtime
- no HTTP calls
- no route handlers
- no event bus
- no signing or signature verification
- no secret/credential resolution
- no auth/RBAC/session/tenant/commercial logic
- no payload/full text/handoff text exposure
- no embeddings/vectors/provider response/Machine Evidence exposure
- no it-stream changes
- no uns-stream changes
- no zephyr-ingest changes
- no tools/dependency/uv.lock changes

## Productionization Note

Future webhook runtime must consume these contracts. Public events are refs/summaries only. Private handoff item text must not be exposed in public webhook/event surfaces. Signature refs are refs only; actual signing is future shell/deployment/runtime responsibility.

## Validation Commands Run

- `git status --short`
- `git diff --stat`
- `git diff --check`
- scoped WEBHOOK1 diff check
- focused WEBHOOK1 contract/fixture tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health Note

- task_realization: real/substantive
- downstream_impact: future webhook delivery and public-event consumers inherit a refs-only schema boundary before any runtime implementation.
- productionization_value: prevents private IT handoff text, provider payloads, Machine Evidence, endpoint URLs, and signature material from entering public event surfaces.
- px_issues: none
- kernel_route_health: healthy; public events are pure contracts and delivery/signing runtime remains future-only.
