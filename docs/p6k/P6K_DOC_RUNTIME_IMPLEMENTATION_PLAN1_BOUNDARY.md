# P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1 Boundary

Baseline SHA: `5c74abe101c0924890bc16fe93f851b057a51d42`

## Phase Summary

P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1 adds pure `zephyr-core` planning contracts for future document runtime implementation-plan review. The phase follows the post-lock planning gate, where `selected_next_route_decision` was `requires_implementation_planning_gate`.

Known unrelated dirty workspace paths identified by `WORKSPACE-CLEANLINESS-CONFIRMATION-CLEANUP1` are ignored as local workspace noise and were not cleaned, staged, deleted, or modified.

## Boundary

Implementation planning means implementation-plan review contracts only. Implementation is not approved, implementation has not started, and runtime enablement is not approved. Provider/model/API/output work and public API/shell/product work are not approved by this phase.

The contracts define refs-only planning surfaces for document runtime, parser adapter, partition pipeline, OCR adapter, PaddleOCR OCR/Layout/OCR-agent, VLM adapter, LocalDocumentVLM, DeepSeek-OCR / DeepSeek-OCR-2 VLM-provider candidate planning, provider/model integration, route/orchestration handoff, job/worker execution handoff, source/destination artifact handoff, IT-stream/sync handoff, public output planning, benchmark/scoring planning, QA/CI/release planning, and API/shell/product handoff planning.

Parser and partition planning are review contracts only. OCR/PaddleOCR planning remains on the OCR/Layout/OCR-agent path. VLM, LocalDocumentVLM, and provider-model planning remain review contracts only. DeepSeek-OCR / DeepSeek-OCR-2 remain future LocalDocumentVLM / VLMProvider planning candidates, not OCRAgent implementations.

PublicElementV1 / elements.jsonl remain canonical public output concepts. Markdown remains a future derived export planning route, not a canonical intermediate. No parsed output, elements output object, or Markdown output is produced.

Route/orchestration, job-worker, source-destination, and IT-stream references are handoff planning refs only. API/shell/product references are handoff planning refs only. Benchmark and scoring are planning gates only; no benchmark, dataset, scoring, or measurement execution is added.

## Runtime Lockouts

No document, parser, partition, Unstructured, OCR, PaddleOCR, VLM, LocalDocumentVLM, provider/model, GPU, or hybrid worker runtime is added. No job, worker, worker pool, queue, scheduler, cache, backpressure, IT-stream, sync, event-bus, message-queue, source, destination, connector, route, orchestration, production acceptance, public API, HTTP, GraphQL, Web, dashboard, account, tenant, billing, commercial, or auth runtime is added.

No dependency, root project, lockfile, package, `packages/zephyr-vlm`, `runtime.py`, or `packages/zephyr-ocr` change is made. Future actual implementation, parser runtime, OCR runtime, VLM/provider runtime, or output implementation requires a separate explicit phase.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- focused P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1 tests
- focused P6K-DOC-RUNTIME-READINESS-LOCK2-OR-IMPLEMENTATION-PLANNING-GATE tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

The task realization is substantive: it adds typed contracts, fixtures, export wiring, tests, and validation reporting for a future implementation-planning review path while preserving every runtime and output lockout.
