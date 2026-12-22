# P6K Production Acceptance Plan1 Boundary

## Phase Summary

`P6K-PRODUCTION-ACCEPTANCE-PLAN1` adds pure `zephyr-core` planning contracts for future production acceptance and benchmark gates for Zephyr document parsing.

Baseline SHA: `76d383c80cd40a639364f000775de00e7c885506`

This phase follows the route/capability QA and document runtime orchestration QA phases. Those matrices remain static, refs-only, false-only, and QA-frozen; this phase references them only as prerequisite refs.

## Acceptance Planning Scope

The contracts define planning refs for:

- file type x strategy x provider matrix review
- OCR, VLM, parser, and hybrid quality benchmark planning
- canonical output validation planning
- latency, memory, and GPU budget planning
- long-document stress planning
- timeout, partial failure, and recovery planning
- fallback and degradation acceptance planning
- route/capability and orchestration handoff prerequisites
- production acceptance review gates

All acceptance, benchmark, quality, budget, stress, recovery, and output gates are false-only. No readiness or approval value is introduced.

## Ref-Only Handoffs

The route/capability matrix is referenced only as `p6k_route_capability1_matrix_ref`.

The document runtime orchestration matrix is referenced only as `p6k_doc_runtime_orchestration1_matrix_ref`.

No route eligibility is evaluated, no strategy is selected, no worker is dispatched, and no output artifact is scored in this phase.

## Runtime Boundary

No benchmark runner, benchmark dataset loader, benchmark scoring runtime, production acceptance execution, document runtime engine, orchestration runtime, route runtime, worker dispatch runtime, fallback executor, degradation executor, or recovery executor is added.

No Unstructured, PaddleOCR, VLM, provider, model, GPU, dependency, parsed document output, or Markdown output behavior is added.

No benchmark dataset, scoring output, latency measurement, memory measurement, GPU measurement, stress result, recovery result, Machine Evidence, URL, endpoint, local path, credential, runtime config, provider payload, OCR output, VLM output, or document payload is introduced.

## Canonical Output Boundary

`PublicElementV1` / `elements.jsonl` remain the canonical public output concepts.

This phase does not create parsed document outputs. Markdown remains a future derived export route, not a canonical intermediate.

## Validation Commands

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `uv run --locked --no-sync pytest -n 0 packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_contracts.py packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_fixtures.py`
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health

This is a substantive planning boundary. It strengthens future productionization by requiring explicit acceptance, benchmark, budget, stress, recovery, output, dependency, model, provider, GPU, and runtime reviews before production acceptance machinery can be introduced.
