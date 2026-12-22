# P6K PLAT Public Contract Plan1 Boundary

## Phase Summary

P6K-PLAT-PUBLIC-CONTRACT-PLAN1 adds pure `zephyr-core` planning contracts for a future PLAT public contract and shell-core boundary. The phase is planning-only and defines refs, views, status projections, structured-sync planning, and release gates without creating shell, API, Web, account, billing, commercial, auth, connector, worker, benchmark, parser, model, GPU, or output runtime behavior.

Baseline SHA: `a7b2f5a5028116bd37afb2689c9c3cc62a737e69`

This follows the QA-frozen route/capability, document orchestration, and production acceptance blocks. Those matrices are referenced only as prerequisite refs and are not reimplemented or evaluated.

## Shell-Core Boundary Summary

The new contracts define future read-only public planning surfaces for job views, artifact views, matrix reference views, source/destination identity views, pipeline/job/worker/cache/backpressure status views, IT-stream structured sync planning, contract versioning, QA/CI review gates, and release gates.

Public job and artifact views are planning refs only. Public artifact planning may reference `PublicElementV1` / `elements.jsonl` as canonical public output concepts, but it does not embed real parsed artifacts, parsed document output, or Markdown output. Markdown remains a future derived export route.

Route/capability, document orchestration, and production acceptance matrix views remain ref-only. No route eligibility evaluation, strategy selection, worker dispatch, artifact collection, scoring, measurement, benchmark execution, or production acceptance execution is introduced.

Source/destination identity and pipeline/job/worker/cache/backpressure status views are status projection planning only. IT-stream structured sync remains a planning ref with no IT-stream runtime, source runtime, destination runtime, workflow runtime, job runtime, worker runtime, cache runtime, or backpressure runtime.

Contract versioning, QA, CI, and release gates remain review planning refs. They do not mark the public contract as approved, ready, safe, enabled, or production-ready.

## Explicit Non-Runtime Boundary

This phase does not add a PLAT shell runtime, public API runtime, HTTP route, GraphQL route, Web UI, dashboard, account runtime, tenant runtime, billing runtime, commercial runtime, auth/session/permission runtime, or product UX.

It does not add document runtime engine behavior, orchestration runtime, route runtime, production acceptance runtime, benchmark runner, benchmark dataset, benchmark scoring, scoring outputs, measurements, parser calls, Unstructured calls, PaddleOCR calls, VLM calls, provider calls, model connections, model downloads, GPU runtime, dependency changes, root pyproject changes, lockfile changes, `packages/zephyr-vlm` changes, `runtime.py` changes, or `packages/zephyr-ocr`.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_contracts.py packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_fixtures.py`
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

This is a substantive boundary phase because it gives future PLAT work stable public-contract planning vocabulary while keeping product shell/API/account/billing/commercial logic outside `zephyr-core`. Future shell runtime, public API runtime, Web/product surfaces, auth, tenant/account, billing, connector runtime, worker runtime, benchmark execution, parser execution, parsed output, or Markdown output must enter through a separate explicit phase.
