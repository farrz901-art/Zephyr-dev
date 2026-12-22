# P6K-DOC-RUNTIME-READINESS-PLAN1 Boundary

## Phase Summary

Baseline SHA: `d97ba1ac1b7e8d13a45e6582afceb8e5046b66b9`

This phase adds pure `zephyr-core` planning contracts for future document runtime readiness review.
Readiness means readiness-review planning only. It does not mean approved, enabled, ready, safe,
runtime-ready, production-ready, provider-ready, model-ready, GPU-ready, API-ready, shell-ready, or
release-ready.

Known unrelated dirty workspace paths identified by
`WORKSPACE-CLEANLINESS-CONFIRMATION-CLEANUP1` remain ignored local workspace noise for this phase.
They were not cleaned, staged, committed, pushed, or deleted.

## Lineage

This phase follows `P6K-JOB-WORKER-PUBLIC-STATUS-QA1` and carries prerequisite references to:

- `P6K-DOC-RUNTIME-ORCHESTRATION-QA1`
- `P6K-PRODUCTION-ACCEPTANCE-QA1`
- `P6K-IT-STREAM-PUBLIC-SYNC-QA1`
- `P6K-JOB-WORKER-PUBLIC-STATUS-QA1`
- `P6K-SRC-DEST-PUBLIC-VIEW-QA1`

All lineage artifacts remain prerequisite refs only.

## Planning Scope

The contracts define refs-only readiness-review planning surfaces for:

- Document runtime readiness surface.
- Parser readiness review.
- Partition readiness review.
- OCR readiness review.
- VLM readiness review.
- Provider/model readiness review.
- Route capability readiness handoff.
- Document orchestration readiness handoff.
- Job/worker public status readiness handoff.
- Source/destination public view readiness handoff.
- IT-stream public sync readiness handoff.
- Public output contract readiness review.
- QA/CI/release gate review refs.
- Shell-core and out-of-core product shell boundary refs.

Every gate remains false-only. Prerequisites are not satisfied in this planning phase.

## Output Boundary

`PublicElementV1` / `elements.jsonl` remain the canonical public output concepts. This phase defines
only planning refs for reviewing that boundary later. It does not create an elements output object.

Markdown remains a future derived export route, not a canonical intermediate.

## OCR / VLM Boundary

PaddleOCR belongs to the OCR/Layout/OCR-agent path, not the VLM path.

DeepSeek-OCR and DeepSeek-OCR-2 may only be future `LocalDocumentVLM` / `VLMProvider` planning
candidates. They are not OCRAgent implementations in this phase.

`packages/zephyr-vlm` remains inert and unchanged. `packages/zephyr-ocr` is not created.

## Explicit Non-Goals

- No document runtime, parser runtime, partition runtime, Unstructured call, OCR runtime, PaddleOCR
  call, VLM runtime, provider/model connection, model download, GPU runtime, or hybrid worker
  runtime.
- No job/worker/worker-pool/queue/scheduler/cache/backpressure runtime.
- No IT-stream/sync/event-bus/message-queue/stream-processor runtime.
- No source/destination/connector runtime, connector execution, source ingestion, or destination
  write runtime.
- No PLAT shell, public API, HTTP/GraphQL route, Web UI, dashboard, account, tenant, billing,
  commercial, auth, session, or permission logic.
- No route runtime, orchestration runtime, or production acceptance runtime.
- No benchmark runner, dataset access, scoring output, measurement output, parser/OCR/VLM/provider
  execution file, dependency change, root project change, lockfile change, or package drift.
- No parsed document output, elements.jsonl output object, Markdown output, provider response,
  model output, credentials, URLs, endpoints, local paths, file paths, payloads, or Machine
  Evidence.

Future actual document runtime readiness evaluation or runtime enablement requires a separate
explicit phase.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- focused `P6K-DOC-RUNTIME-READINESS-PLAN1` tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

Task realization is substantive: it adds typed planning contracts, fixtures, focused validation
tests, documentation, and a validation report without runtime implementation. Downstream value is a
stable contract boundary for later QA and matrix phases. Kernel route health is healthy because the
phase stays in `zephyr-core` contracts and does not introduce runtime drift.
