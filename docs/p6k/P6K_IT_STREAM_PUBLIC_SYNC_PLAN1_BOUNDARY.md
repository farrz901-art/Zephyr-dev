# P6K-IT-STREAM-PUBLIC-SYNC-PLAN1 Boundary

## Phase Summary

P6K-IT-STREAM-PUBLIC-SYNC-PLAN1 adds pure `zephyr-core` planning contracts for
future IT-stream structured public sync views. The phase defines refs-only,
false-only gated planning shapes for future public sync identity, batch, item,
handoff, manifest, status, ordering, idempotency, retry/replay, visibility, and
release gate views.

Baseline SHA: `fbccdd37efa41f426cf7499a09c9a8aebb92ad91`

## Why This Follows Source/Destination Public View QA1

The source/destination public view matrix is now static, refs-only, false-only,
and QA-frozen. IT-stream public sync planning can therefore reference that
matrix as a prerequisite ref without reimplementing source/destination public
view behavior or introducing connector/runtime behavior.

## Planning Notes

The IT-stream public sync surface is a future public contract surface only.
Structured sync identity, sync batch, and sync item refs are opaque planning refs
and do not embed stream messages, runtime events, request payloads, response
payloads, or execution data.

Source/destination handoff refs point to the source/destination public view
matrix only as a prerequisite ref. Sync manifest refs and sync status projection
refs remain read-only planning concepts. Ordering, idempotency, retry, replay,
visibility, and release gates are review refs, not executable policy.

## Prerequisite Refs

The source/destination public view matrix is prerequisite ref-only. PLAT Matrix1
and Matrix2 are prerequisite refs only. Route/capability, document
orchestration, and production acceptance matrices are prerequisite refs only.
Shell-core and out-of-core product shell boundaries remain handoff refs only.

## Exclusions

No IT-stream runtime, sync runtime, event bus, message queue, stream processor,
scheduler, retry executor, or replay executor is introduced.

No source runtime, destination runtime, connector runtime, connector execution,
source ingestion, destination write, workflow runtime, job runtime, worker
runtime, cache runtime, or backpressure runtime is introduced.

No public API, HTTP route, GraphQL route, Web UI, dashboard, product UX,
account, tenant, billing, commercial, auth, session, or permission logic is
introduced.

No route runtime, orchestration runtime, production acceptance runtime,
benchmark runner, dataset, scoring, measurement, parser call, Unstructured call,
PaddleOCR call, VLM call, provider call, model connection, model download, GPU
runtime, dependency change, root package change, lock change, or package drift
is introduced.

No parsed document output or Markdown output is added. Markdown remains a future
derived export route, not a canonical intermediate. PublicElementV1 /
`elements.jsonl` remains the canonical public output concept.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_it_stream_public_sync_plan_contracts.py packages/zephyr-core/src/zephyr_core/tests/test_it_stream_public_sync_plan_fixtures.py`
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

This phase is a substantive contract boundary addition. It adds typed planning
contracts, fixtures, validators, deterministic canonical JSON and sha256 helpers,
and focused anti-drift tests without adding runtime files, dependencies,
provider calls, public API behavior, connector execution, parsed outputs, or
Markdown outputs.
