# P6K-DOC-RUNTIME-IMPLEMENTATION1 Boundary

## Phase Summary

P6K-DOC-RUNTIME-IMPLEMENTATION1 records the first static document runtime implementation planning decision matrix for Zephyr.

Baseline SHA: `6daa493ade5dec4126a0e9f3c6303da47858dd01`

Known unrelated dirty workspace paths identified by WORKSPACE-CLEANLINESS-CONFIRMATION-CLEANUP1 are ignored as local workspace noise for this phase. They are not cleaned, staged, committed, deleted, or pushed.

## Why This Follows PLAN-QA1

This phase follows the QA-frozen P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1 contracts and the post-lock implementation planning gate. The prior gate selected `requires_implementation_planning_gate`, which permits only a static implementation planning artifact.

## Static Matrix Scope

The matrix is a static implementation planning decision matrix. It is refs-only, prerequisite-ref only, and false-only gated.

Implementation planning remains implementation-plan review only. Implementation is not approved. Implementation has not started. Runtime enablement is not approved.

## Planning Rows

Parser and partition rows are implementation planning rows only. They do not add parser runtime, partition runtime, an Unstructured call, source document material, parsed output, or document runtime behavior.

OCR and PaddleOCR rows preserve the OCR/Layout/OCR-agent boundary. PaddleOCR is not classified as VLM, and no OCR runtime or PaddleOCR call is added.

VLM, LocalDocumentVLM, and provider/model rows remain planning-only. DeepSeek-OCR and DeepSeek-OCR-2 are only future LocalDocumentVLM or VLMProvider planning candidates, not OCRAgent implementations.

Public output rows preserve PublicElementV1 and elements.jsonl as canonical output concepts. Markdown remains a future derived export route only. No parsed output, elements output object, or Markdown output is added.

Benchmark and scoring rows are planning-gate rows only. No benchmark runner, dataset access, scoring output, or measurement output is added.

Runtime handoff, API, shell, and product rows are refs-only. No route/orchestration runtime, job-worker runtime, source/destination/connector runtime, public API runtime, shell/product/Web/account/billing/commercial/auth/tenant logic, or handoff execution is added.

## Prerequisite Refs

The matrix carries prerequisite refs only for the post-lock planning gate, readiness lock QA, readiness lock manifest, document runtime readiness QA, job-worker public status QA, IT-stream public sync QA, source-destination public view QA, route capability matrix, doc runtime orchestration QA, production acceptance QA, and PLAT public contract matrices.

## Lockouts

No document, parser, OCR, VLM, provider, model, GPU, API, shell, product, Web, benchmark, scoring, measurement, dependency, root, lock, package, or output behavior is added.

No dependency/root/lock/package drift is introduced. `packages/zephyr-vlm` remains unchanged and inert. `packages/zephyr-ocr` is not created.

Future actual implementation requires a separate explicit phase. Future parser runtime, OCR runtime, VLM/provider runtime, and output implementation also require separate explicit phases.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- focused P6K-DOC-RUNTIME-IMPLEMENTATION1 tests
- focused P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1/PLAN-QA1 tests
- focused P6K-DOC-RUNTIME-READINESS-LOCK2-OR-IMPLEMENTATION-PLANNING-GATE tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

This is a substantive static planning matrix realization. It adds reviewable downstream structure without starting implementation, runtime behavior, provider/model work, API/shell/product behavior, output emission, or dependency changes.
