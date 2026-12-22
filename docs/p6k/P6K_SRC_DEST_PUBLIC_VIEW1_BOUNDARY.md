# P6K-SRC-DEST-PUBLIC-VIEW1 Boundary

## Phase Summary

P6K-SRC-DEST-PUBLIC-VIEW1 creates the first static source/destination public
view decision matrix for Zephyr. It realizes the QA-frozen
P6K-SRC-DEST-PUBLIC-VIEW-PLAN1 contracts as static review rows only.

Baseline SHA: `95035dabe5c5b8729f97b50220af5feab2ba2772`

## Why This Follows PLAN-QA1

P6K-SRC-DEST-PUBLIC-VIEW-PLAN-QA1 verified that the planning contracts remain
pure `zephyr-core`, refs-only, false-only gated, and planning-only. This phase
records the first matrix from those contracts without changing the contracts,
fixtures, exports, plan tests, plan QA audit, or any runtime package.

## Matrix Summary

- Source identity rows cover source system, collection, and document identity
  public view candidates as refs-only planning rows.
- Destination identity rows cover destination system, collection, and artifact
  identity public view candidates as refs-only planning rows.
- Source-destination join rows record identity-join planning only, with no live
  mapping runtime or connector execution.
- Projection and status rows record read-only planning only, with no API
  response, shell visibility claim, runtime status collection, or readiness
  assertion.
- Artifact link and manifest rows may reference `PublicElementV1` /
  `elements.jsonl` as canonical public output concepts only.
- Visibility and release rows remain review-only and do not assert public API,
  shell, product UX, release, runtime, or production readiness.

## Handoff Refs

- PLAT Matrix1 and Matrix2 are prerequisite refs only.
- Route/capability, document orchestration, and production acceptance matrices
  are prerequisite refs only.
- Shell-core boundary and out-of-core product shell boundary rows are handoff
  refs only and do not create shell/product implementation.

## Explicit Non-Goals

- No source runtime, destination runtime, connector runtime, connector
  execution, source ingestion, destination write, or sync runtime.
- No workflow, job, worker, cache, backpressure, or IT-stream runtime.
- No PLAT shell, public API, HTTP routes, GraphQL routes, Web UI, dashboard,
  product UX, account, tenant, billing, commercial, auth, session, or permission
  logic.
- No benchmark runner, dataset, scoring, measurement, parser, OCR, VLM,
  provider, model, GPU, dependency, root pyproject, lockfile, or package change.
- No parsed document output and no Markdown output. Markdown remains a future
  derived export route, not a canonical intermediate.

## Canonical Output Boundary

`PublicElementV1` / `elements.jsonl` remain canonical public output concepts.
The matrix does not embed real source documents, destination artifacts, parsed
artifacts, OCR output, VLM output, provider responses, model output, connector
material, credentials, URLs, endpoints, local paths, measurements, datasets, or
Machine Evidence.

## Future Work

Future source/destination public view runtime requires a separate explicit
phase. Future connector runtime requires a separate explicit phase. Future
public API, shell, or product work remains out-of-core unless explicitly
introduced by a later phase.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- focused P6K-SRC-DEST-PUBLIC-VIEW1 tests
- focused P6K-SRC-DEST-PUBLIC-VIEW-PLAN1/PLAN-QA1 tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health Note

The matrix is substantive and static. It adds a reviewable public-view handoff
surface for source/destination identity, projection, status, artifact link,
manifest, visibility, release, PLAT, route, orchestration, and production
acceptance refs without widening runtime ownership or product/API scope.
