# P6K DOC Runtime Runtime Implementation PLAN1 Boundary

## Phase summary

Phase: `P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION-PLAN1`

Baseline SHA: `f75bd4648b2da66376ea3c1812c7532edc529e49`

This phase adds pure `zephyr-core` planning contracts for a future document runtime runtime-implementation plan. It follows the static runtime implementation planning gate because that gate selected `requires_runtime_implementation_plan1`; the selection permits drafting a separate explicit plan only.

Known unrelated dirty workspace paths identified by `WORKSPACE-CLEANLINESS-CONFIRMATION-CLEANUP1` remain ignored as local workspace noise. They were not cleaned, staged, modified, deleted, or pushed by this phase.

## Boundary

This is runtime implementation plan-contract review only. Runtime implementation is not approved, runtime implementation has not started, and runtime enablement is not approved.

The actual implementation planning lock remains verified. Actual implementation remains plan-only, not approved, and not started.

The planning contracts cover refs-only review surfaces for:
- document runtime runtime implementation planning
- parser and partition runtime implementation planning
- OCR and PaddleOCR OCR/Layout/OCR-agent runtime implementation planning
- VLM, LocalDocumentVLM, and provider/model runtime implementation planning
- DeepSeek-OCR / DeepSeek-OCR-2 as future LocalDocumentVLM or VLM-provider planning candidates only, not OCRAgent implementations
- public output runtime implementation planning
- route, orchestration, job-worker, source-destination, and IT-stream handoff runtime planning
- API, shell, and product handoff runtime planning
- dependency and package review planning
- benchmark and scoring runtime planning gates

PublicElementV1 / elements.jsonl remain canonical public output concepts. Markdown remains a future derived export route, not a canonical intermediate.

## Lockouts

No document, parser, OCR, VLM, provider, model, or GPU runtime is added.

No job, worker, queue, scheduler, cache, or backpressure runtime is added.

No IT-stream, sync, event-bus, or message-queue runtime is added.

No source, destination, or connector runtime is added.

No API, Web, account, billing, commercial, auth, tenant, shell, or product logic is added.

No benchmark, dataset, scoring, or measurement execution is added.

No dependency, root project, lockfile, or package drift is added. `packages/zephyr-vlm` remains unchanged and `packages/zephyr-ocr` is not created.

No parsed document output, elements output object, or Markdown output is added.

Future runtime implementation still requires a later separate explicit implementation phase.

## Validation

Validation commands for this phase:
- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_runtime_implementation_plan_contracts.py packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_runtime_implementation_plan_fixtures.py`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_runtime_implementation_planning_gate.py`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_actual_implementation_lock_boundary.py packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_actual_implementation_lock_qa_boundary_audit.py`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_actual_implementation_boundary.py packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_actual_implementation_qa_boundary_audit.py`
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering health

The task realization is substantive: it adds typed planning contracts, fixtures, validators, canonical JSON, SHA-256 helpers, exports, and focused anti-drift tests without runtime activation.

Downstream impact is limited to planning-contract consumers in `zephyr-core`.

Productionization value is boundary hardening: future runtime implementation must pass through explicit plan review and remains separate from this phase.

Kernel route health: healthy.
