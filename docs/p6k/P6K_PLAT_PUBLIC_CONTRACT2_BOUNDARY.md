# P6K PLAT Public Contract2 Boundary

## Phase Summary

P6K-PLAT-PUBLIC-CONTRACT2 records the second static PLAT public contract decision matrix for Zephyr. It extends the QA-frozen PLAT public contract1 matrix with explicit public surface versioning, compatibility, release, read-only view, projection, and out-of-core shell boundary rows without adding shell, API, Web, product, account, billing, auth, connector, worker, benchmark, parser, model, GPU, dependency, parsed output, or Markdown runtime behavior.

Baseline SHA: `a83467018699df30497033b7393bde052ea381df`

## Why This Follows QA1

P6K-PLAT-PUBLIC-CONTRACT-QA1 froze the first PLAT public contract matrix as static, refs-only, false-only gated, and shell-core boundary only. Matrix2 builds on that audited state by adding more explicit review rows for versioning and public-view shapes while continuing to reference Matrix1 only as `p6k_plat_public_contract1_matrix_ref`.

## Matrix Extension Summary

The matrix adds public surface versioning rows, compatibility and deprecation rows, release manifest rows, public job view shape rows, public artifact manifest rows, matrix reference rows, source/destination identity projection rows, pipeline/job/worker/cache/backpressure status projection rows, IT-stream structured sync projection rows, QA/CI/schema/release gates, shell-core handoff gates, and out-of-core shell/product boundary gates.

Public surface versioning rows and compatibility rows are static review rows only. They do not assert release readiness, public surface approval, product shell approval, API availability, runtime readiness, or production safety.

Public job view shape rows are read-only planning only. They do not add job runtime, workflow runtime, worker dispatch, account context, tenant context, or real job data.

Public artifact manifest rows are manifest planning only. They may reference `PublicElementV1` / `elements.jsonl` as canonical public output concepts, but they do not embed real artifacts, parsed document output, or Markdown output.

Matrix reference rows keep route/capability, document orchestration, production acceptance, and previous PLAT public contract matrices as refs only. They do not add route execution, orchestration execution, production acceptance execution, matrix evaluation runtime, scoring, or measurement.

Source/destination identity projection rows remain identity mapping planning only. They do not add source connector runtime, destination connector runtime, credentials, tenant context, account context, or connector execution.

Pipeline, job, worker, cache, and backpressure status projection rows remain status projection planning only. They do not add pipeline runtime, job runtime, worker runtime, cache runtime, backpressure runtime, or runtime status collection.

The IT-stream structured sync public projection row remains structured sync planning only. It does not add IT-stream runtime, source runtime, destination runtime, workflow runtime, job runtime, request handling, or response handling.

QA, CI, schema, release, shell-core, and out-of-core boundary rows are review gates only. Public API and shell product work remain out-of-core unless introduced by a separate explicit phase.

## Explicit Non-Runtime Boundary

This phase does not add PLAT shell runtime, public API runtime, HTTP routes, GraphQL routes, Web UI, dashboard, product UX, account runtime, tenant runtime, billing runtime, commercial runtime, auth/session/permission runtime, source runtime, destination runtime, workflow runtime, job runtime, worker runtime, cache runtime, backpressure runtime, IT-stream runtime, route runtime, orchestration runtime, production acceptance runtime, benchmark runner, benchmark dataset loader, benchmark scoring runtime, parser calls, Unstructured calls, PaddleOCR calls, VLM calls, provider calls, model connection, model download, GPU runtime, dependency changes, root pyproject changes, lockfile changes, `packages/zephyr-vlm` changes, `runtime.py` changes, or `packages/zephyr-ocr`.

No parsed document output or Markdown output is introduced. `PublicElementV1` / `elements.jsonl` remain canonical public output concepts, and Markdown remains a future derived export route.

Future actual PLAT public contract runtime requires a separate explicit phase. Future public API and shell product work remains out-of-core unless explicitly introduced.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract2_boundary.py`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_boundary.py packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_qa_boundary_audit.py`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_contracts.py packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_fixtures.py packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_boundary_audit.py`
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

This is a substantive static matrix extension because it turns public surface versioning, compatibility, release, read-only view, projection, and out-of-core shell boundary decisions into auditable rows while preserving the hard no-runtime boundary. The next safe step is QA over Matrix2 before any public API, shell, product, or runtime implementation is considered.
