# P6K-JOB-WORKER-PUBLIC-STATUS-PLAN1 Boundary

## Phase Summary

P6K-JOB-WORKER-PUBLIC-STATUS-PLAN1 adds pure `zephyr-core` planning contracts for future public job, worker, cache, and backpressure status views. The phase defines refs-only contract shapes, fixtures, validation helpers, deterministic canonical JSON helpers, and SHA-256 helpers. It does not implement runtime behavior.

Baseline SHA: `a4ae39516fa01e938578db139bf6a0aa78a9735f`

## Workspace Cleanliness Policy

This phase intentionally ignores the known unrelated local dirty workspace paths identified by WORKSPACE-CLEANLINESS-CONFIRMATION-CLEANUP1. Those paths are not cleaned, staged, committed, deleted, or modified by this task.

## Phase Lineage

Job/worker public status planning follows the audited IT-stream public sync matrix because public pipeline/job/worker status views must depend on the existing static public sync and source/destination public view handoffs before any future status runtime or product surface can be considered.

## Planning Surfaces

Pipeline public status planning is represented as opaque refs only. No pipeline runtime, queue state, scheduler state, or runtime status payload is introduced.

Job public status planning is represented as refs for future job status and job-attempt status views. No job runtime, job payload, retry executor, replay executor, or DLQ runtime is introduced.

Worker public status planning is represented as refs for future worker and worker-pool status views. No worker runtime, worker pool runtime, heartbeat payload, or execution state is introduced.

Cache and backpressure public status planning is represented as refs and review gates only. No cache runtime, backpressure runtime, visibility-timeout runtime, queue payload, or pressure control implementation is introduced.

Retry, DLQ, and visibility-timeout review planning is review-only. It records future review refs without implementing retry execution, replay execution, dead-letter queues, or visibility timeout behavior.

Status manifest and status projection planning is read-only and refs-only. It may name future manifest and projection refs, but it does not create runtime status collections, parsed document outputs, Markdown outputs, requests, responses, events, stream messages, source documents, or destination artifacts.

## Prerequisite Refs

The IT-stream public sync matrix and QA artifacts are prerequisite refs only.

The source/destination public view matrix and QA artifacts are prerequisite refs only.

PLAT Matrix1 and Matrix2 are prerequisite refs only.

Route/capability, document orchestration, and production acceptance matrices remain prerequisite refs only.

Shell-core and out-of-core product shell boundaries are represented only as future review refs.

## Explicit Non-Runtime Boundary

This phase adds no job runtime, worker runtime, worker-pool runtime, queue runtime, scheduler runtime, cache runtime, backpressure runtime, retry executor, replay executor, DLQ runtime, or visibility-timeout runtime.

This phase adds no IT-stream runtime, sync runtime, event bus, message queue, or stream processor.

This phase adds no source runtime, destination runtime, connector runtime, connector execution, source ingestion, or destination write behavior.

This phase adds no PLAT shell runtime, public API runtime, HTTP route, GraphQL route, Web UI, dashboard, product UX, account runtime, tenant runtime, billing runtime, commercial runtime, auth runtime, session runtime, or permission runtime.

This phase adds no route runtime, orchestration runtime, production acceptance runtime, benchmark runner, benchmark dataset, benchmark scoring, or measurement output.

This phase adds no Unstructured, PaddleOCR, VLM, provider, model, GPU, dependency, optional dependency, script, entrypoint, credential, URL, endpoint, file path, local path, or Machine Evidence material.

This phase adds no parsed document output and no Markdown output. Markdown remains a future derived export route, not a canonical intermediate.

`PublicElementV1` and `elements.jsonl` remain the canonical public output concepts.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- focused P6K-JOB-WORKER-PUBLIC-STATUS-PLAN1 tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

The task realization is substantive contract planning. It adds typed, validated, deterministic refs-only planning surfaces for future status views while preserving the non-runtime, false-only gate boundary. Downstream impact is limited to future QA and matrix phases that can reference these planning contracts. Productionization value is boundary clarity without expanding runtime support.
