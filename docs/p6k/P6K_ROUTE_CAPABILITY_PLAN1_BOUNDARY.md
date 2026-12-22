# P6K Route Capability Plan1 Boundary

## Phase Summary

- phase: P6K-ROUTE-CAPABILITY-PLAN1
- baseline SHA: 7c235fa1307d0d750f6704d8a0b7548522cdb70a
- task type: zephyr-core route/capability planning boundary
- latest completed phase: P6K-VLM-PACKAGE-DEPENDENCY-REVIEW-QA1
- current route: P6K-ROUTE-CAPABILITY-PLAN1 -> P6K-ROUTE-CAPABILITY-PLAN-QA1

## Why ROUTE Is Distinct

Parser strategy routing and capability routing must stay separate from document runtime
orchestration. This phase defines planning refs for fast, hi_res, OCR, VLM, and hybrid strategy
candidates before any route engine, parser selection runtime, worker, model, provider, dependency,
or GPU work is introduced.

## Strategy And Capability Routing Summary

- strategy candidates: fast, hi_res, ocr, vlm, hybrid, deferred, other
- capability candidates: text extraction, layout detection, OCR text extraction, VLM image
  understanding, table structure, image description, hybrid reconciliation, fallback policy
- file-level routing is planned as refs only.
- page-level and block-level routing remain future-only refs.
- eligibility, fallback, and degradation policy are planning refs only with execution disabled.

## Boundary Assertions

- No routing runtime, strategy selection runtime, capability evaluation runtime, fallback execution,
  degradation execution, OCR worker, VLM worker, hybrid worker, provider call, model connection,
  model download, GPU runtime, or dependency change is introduced.
- No Unstructured, PaddleOCR, VLM, provider, model, or GPU runtime call is introduced.
- No root pyproject, uv.lock, packages/zephyr-vlm, runtime.py, packages/zephyr-ocr, tools, streams,
  ingest, or CI change is introduced.
- No PLAT shell/account/Web/billing/commercial logic is introduced.
- PublicElementV1 and elements.jsonl remain the canonical public output concepts.
- This phase does not create parsed document output or Markdown output; Markdown remains a future
  derived export route, not canonical intermediate.

## Validation Commands Run

- git status --short
- git diff --stat
- git diff --check
- git ls-files for packages/zephyr-vlm egg-info
- focused P6K-ROUTE-CAPABILITY-PLAN1 tests
- make test-core
- make test-contracts
- make test-fixtures
- make check

## Engineering Health Note

- task_realization: real/substantive route planning contracts
- downstream_impact: makes strategy/capability/fallback routing explicit before runtime work
- productionization_value: prevents routing decisions from hiding inside parser orchestration
- px_issues: none
- kernel_route_health: healthy; route planning remains separate from execution
