# P6K PLAT Public Contract1 Boundary

## Phase Summary

P6K-PLAT-PUBLIC-CONTRACT1 records the first static PLAT public contract decision matrix for Zephyr. It follows PLAT public contract plan QA and turns the prior planning boundary into static review rows for shell-core public contract surfaces without adding shell, API, Web, product, connector, worker, benchmark, parser, model, GPU, dependency, parsed output, or Markdown runtime behavior.

Baseline SHA: `32dc3aceba31322060ae13c78921ba430304aa00`

## Matrix Summary

The matrix records a public contract surface row, a public job view row, a public artifact manifest view row, matrix reference view rows, source/destination identity view rows, pipeline/job/worker/cache/backpressure status rows, an IT-stream structured sync row, contract versioning rows, QA/CI/release gate rows, and a shell-core boundary release gate row.

Public contract and public job rows are static review rows only. They do not add a PLAT shell runtime, public API runtime, job runtime, workflow runtime, worker dispatch, account context, tenant context, or release readiness claim.

The public artifact row is artifact manifest view planning only. It may reference `PublicElementV1` / `elements.jsonl` as canonical public output concepts, but it does not add parsed document output, Markdown output, or a real parsed artifact.

Route/capability, document orchestration, and production acceptance matrix rows remain ref-only matrix reference views. They do not add route execution, orchestration execution, production acceptance execution, strategy selection, worker dispatch, benchmark execution, scoring, or measurement.

Source/destination identity rows are identity mapping planning only. Status rows for pipeline, job, worker, cache, and backpressure are status summary planning only. The IT-stream structured sync row is structured sync planning only. None of these rows add source runtime, destination runtime, workflow runtime, job runtime, worker runtime, cache runtime, backpressure runtime, IT-stream runtime, credentials, account context, or tenant context.

Contract versioning, QA, CI, release, and shell-core boundary rows are review-gate planning only. They do not assert public approval, release readiness, production safety, shell readiness, API readiness, or runtime readiness.

## Explicit Non-Runtime Boundary

This phase does not add PLAT shell runtime, public API runtime, HTTP routes, GraphQL routes, Web UI, dashboard, product UX, account runtime, tenant runtime, billing runtime, commercial runtime, auth/session/permission runtime, source runtime, destination runtime, workflow runtime, job runtime, worker runtime, cache runtime, backpressure runtime, IT-stream runtime, route runtime, orchestration runtime, production acceptance runtime, benchmark runner, benchmark dataset loader, benchmark scoring runtime, parser calls, Unstructured calls, PaddleOCR calls, VLM calls, provider calls, model connection, model download, GPU runtime, dependency changes, root pyproject changes, lockfile changes, `packages/zephyr-vlm` changes, `runtime.py` changes, `packages/zephyr-ocr`, parsed document output, or Markdown output.

No parsed document output or Markdown output is introduced. Future actual PLAT public contract runtime requires a separate explicit phase. Future public API and shell product work remains out-of-core unless explicitly introduced.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_boundary.py`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_contracts.py packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_fixtures.py packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_boundary_audit.py`
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

This is a substantive static matrix phase because it converts PLAT shell-core public contract planning into reviewable, testable rows while preserving the hard no-runtime boundary. The next safe step is QA over this matrix before any public API, shell, product, or runtime implementation is considered.
