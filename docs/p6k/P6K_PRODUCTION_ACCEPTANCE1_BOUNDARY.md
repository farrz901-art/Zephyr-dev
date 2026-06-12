# P6K Production Acceptance1 Boundary

## Phase Summary

`P6K-PRODUCTION-ACCEPTANCE1` records the first static production acceptance decision matrix for Zephyr document parsing.

Baseline SHA: `00c2f19dd4d3ee548ae3726b11c3468df9674b83`

This phase follows production acceptance planning QA. It records review rows only; it does not execute production acceptance, benchmarks, scoring, measurement, routing, orchestration, parser workers, model calls, provider calls, or output generation.

## Matrix Summary

The matrix covers static review rows for:

- file type x strategy x provider candidates
- OCR, VLM, parser, and hybrid quality benchmark planning
- canonical output validation planning
- latency, memory, GPU, CPU, worker concurrency, document length, page count, and artifact size budget planning
- long-document, many-pages, mixed-modal, table-heavy, and image-heavy stress planning
- timeout, partial failure, fallback, degradation, and output validation recovery planning
- output gate planning
- route/capability and document orchestration handoff prerequisites
- production readiness review gates

All row-level acceptance, benchmark, runtime, worker, provider, model, GPU, output, and dependency gates remain false.

## Boundary Notes

The route/capability matrix is referenced only as `p6k_route_capability1_matrix_ref`.

The document runtime orchestration matrix is referenced only as `p6k_doc_runtime_orchestration1_matrix_ref`.

Benchmark rows are refs-only. There is no benchmark runner, benchmark dataset, benchmark scoring output, quality score output, latency measurement, memory measurement, GPU measurement, stress result, recovery result, real document fixture, or Machine Evidence.

There is no production acceptance runtime, document runtime engine, orchestration runtime, route runtime, strategy selection runtime, worker dispatch runtime, artifact collection runtime, fallback executor, degradation executor, recovery executor, OCR worker, VLM worker, or hybrid worker.

There is no Unstructured, PaddleOCR, VLM, provider, model, GPU, dependency, root pyproject, lockfile, `packages/zephyr-vlm`, `runtime.py`, or `packages/zephyr-ocr` change.

There is no parsed document output and no Markdown output. `PublicElementV1` / `elements.jsonl` remain the canonical public output concepts, and Markdown remains a future derived export route.

There is no PLAT shell, account Web, billing, or commercial logic.

Future actual production acceptance runtime requires a separate explicit phase. Future benchmark execution requires a separate explicit phase.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_boundary.py`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_contracts.py packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_fixtures.py packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_boundary_audit.py`
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

This is a substantive static decision matrix. It turns the production acceptance planning contracts into an auditable review surface while keeping all execution, benchmark, scoring, measurement, dependency, model, GPU, provider, parsed output, and Markdown boundaries closed.
