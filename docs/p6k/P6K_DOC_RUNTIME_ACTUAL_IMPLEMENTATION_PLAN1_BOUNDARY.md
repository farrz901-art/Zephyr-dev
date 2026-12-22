# P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN1

## Phase Summary

P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN1 adds pure `zephyr-core` planning contracts for a future document runtime actual implementation plan review boundary.

Baseline SHA: `0ba13f6b97300057105bd743cced2601c1951659`

Known unrelated dirty workspace paths identified by WORKSPACE-CLEANLINESS-CONFIRMATION-CLEANUP1 are ignored as local workspace noise. They are not cleaned, staged, committed, deleted, or pushed.

This follows P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLANNING-GATE because that gate selected `requires_actual_implementation_plan1`. The selection permits drafting a separate explicit plan phase only.

## Boundary

This is actual implementation plan only. Actual implementation is not approved. Actual implementation has not started. Runtime enablement is not approved.

The contracts describe review refs for document runtime actual implementation planning, parser and partition actual implementation planning, OCR and PaddleOCR OCR/Layout/OCR-agent actual implementation planning, VLM and LocalDocumentVLM provider-model actual implementation planning, public output actual implementation planning, benchmark/scoring planning gates, route/orchestration handoff planning, job-worker execution handoff planning, source-destination artifact handoff planning, IT-stream/sync handoff planning, API/shell/product handoff planning, and QA/CI/release planning gates.

PublicElementV1 and elements.jsonl remain canonical public output concepts. Markdown remains a future derived export route only, not a canonical intermediate. PaddleOCR remains in the OCR/Layout/OCR-agent path, not VLM. DeepSeek-OCR and DeepSeek-OCR-2 remain future LocalDocumentVLM/VLMProvider planning candidates, not OCRAgent implementations.

## Runtime Absence

No document, parser, OCR, VLM, provider, model, GPU, job, worker, queue, scheduler, cache, backpressure, IT-stream, sync, event-bus, message-queue, source, destination, connector, API, Web, account, billing, commercial, auth, tenant, benchmark, dataset, scoring, measurement, dependency, root, lock, package, parsed output, elements output object, or Markdown output behavior is added.

No dependencies, optional dependencies, root pyproject changes, lockfile changes, package changes, `packages/zephyr-vlm` changes, `runtime.py` changes, or `packages/zephyr-ocr` creation are part of this phase.

Future actual implementation still requires a later separate explicit implementation phase. This phase only creates plan-contract review surfaces and fixtures.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- focused P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN1 tests
- focused P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLANNING-GATE tests
- focused P6K-DOC-RUNTIME-IMPLEMENTATION-LOCK1/LOCK-QA1 tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

This is a substantive contract-first planning boundary. It gives future implementation-plan review a typed, deterministic, refs-only shape while preserving all runtime, provider/model, API/shell/product, output, benchmark, dependency, and package lockouts.
