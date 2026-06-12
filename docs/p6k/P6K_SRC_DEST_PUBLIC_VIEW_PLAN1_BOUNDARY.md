# P6K-SRC-DEST-PUBLIC-VIEW-PLAN1 Boundary

## Phase Summary

P6K-SRC-DEST-PUBLIC-VIEW-PLAN1 adds pure `zephyr-core` planning contracts for
future source/destination public identity views. The phase is planning-only and
records how future public surfaces may reference source identity, destination
identity, source-destination joins, projections, status views, artifact links,
manifests, and release gates without implementing connector or platform runtime.

Baseline SHA: `d558d6defffe39f98a1f383dd659cb345c5bc7f0`

## Why This Follows PLAT Public Contract QA2

PLAT public contract Matrix1 and Matrix2 are already static, refs-only,
false-only, and QA-frozen. This phase builds on that boundary by defining
source/destination identity public view planning refs that can be handed to a
future PLAT public contract surface without creating an API, shell runtime, or
connector execution path.

## Planning Notes

- Source identity public views are refs-only planning surfaces for source system,
  collection, and document identity concepts.
- Destination identity public views are refs-only planning surfaces for
  destination system, collection, and artifact identity concepts.
- Source-destination identity joins are planning refs only and do not embed
  connector payloads, credentials, tenant/account context, or runtime state.
- Source/destination status projections are read-only planning refs with no
  workflow, job, worker, cache, backpressure, sync, or IT-stream runtime.
- Source/destination artifact links and manifest refs may reference
  `PublicElementV1` / `elements.jsonl` as canonical public output concepts only.
- Visibility and release gates remain review-only and do not assert readiness,
  public API availability, shell visibility, or production safety.
- PLAT Matrix1 and Matrix2 are prerequisite refs only.
- Route/capability, document orchestration, and production acceptance matrices
  remain prerequisite refs only.

## Explicit Non-Goals

- No source runtime, destination runtime, connector runtime, connector execution,
  source ingestion, destination writing, or sync runtime.
- No public API runtime, HTTP routes, GraphQL routes, Web UI, dashboard, product
  UX, account, tenant, billing, commercial, auth, session, or permission logic.
- No workflow, job, worker, cache, backpressure, or IT-stream runtime.
- No route, orchestration, production acceptance, benchmark runner, dataset,
  scoring, or measurement runtime.
- No Unstructured, PaddleOCR, VLM, provider, model, GPU, dependency, root
  pyproject, lockfile, or package changes.
- No parsed document output and no Markdown output. Markdown remains a future
  derived export route, not a canonical intermediate.

## Canonical Output Boundary

`PublicElementV1` / `elements.jsonl` remain the canonical public output concepts.
This phase defines source/destination artifact link refs only and does not embed
real source documents, destination artifacts, parsed artifacts, OCR output, VLM
output, provider responses, model output, or Machine Evidence.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- focused P6K-SRC-DEST-PUBLIC-VIEW-PLAN1 tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health Note

The phase adds substantive planning contracts, fixtures, tests, a boundary doc,
and a validation report while preserving zephyr-core as the owner of stable
cross-package contract shapes only. Runtime, connector, shell, API, billing,
auth, dependency, model, and output expansion remain blocked behind future
explicit phases.
