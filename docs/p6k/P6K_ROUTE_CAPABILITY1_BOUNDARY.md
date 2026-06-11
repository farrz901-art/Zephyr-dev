# P6K Route Capability1 Boundary

## Phase Summary

- phase: P6K-ROUTE-CAPABILITY1
- baseline SHA: 8acc6a78aada4d0a178c51b81293ecb24d63ed93
- task type: static route/capability decision matrix
- latest completed phase: P6K-ROUTE-CAPABILITY-PLAN-QA1
- current route: P6K-ROUTE-CAPABILITY1 -> P6K-ROUTE-CAPABILITY-QA1

## Why This Follows Route Capability Plan QA

P6K-ROUTE-CAPABILITY-PLAN-QA1 froze the planning contracts as refs-only and false-only gated.
This phase records the first actual static review matrix for document parsing strategy candidates.
It does not select a strategy, run a parser, evaluate capabilities, execute fallback, or generate
parsed output.

## Matrix Summary

- fast: file-level text candidate, no parser execution and no output generation.
- hi_res: file-level layout candidate, no Unstructured call and no parser runtime.
- OCR: file-level OCR candidate, no PaddleOCR call, no OCR worker, and no OCR materialization.
- VLM: file-level VLM candidate, no VLM call, no model connection, no model download, and no GPU
  runtime.
- hybrid: file-level hybrid candidate, no reconciliation runtime and no merge behavior.
- page-level: future-only candidate with page-level routing disabled.

## Boundary Notes

- File-level routing is planned as static matrix refs only.
- Page-level routing remains future-only.
- Eligibility, fallback, and degradation policy are refs-only and non-executable.
- No routing runtime, strategy selector runtime, capability evaluator runtime, fallback executor,
  degradation executor, OCR/VLM/hybrid worker, provider call, model connection, model download, GPU
  runtime, dependency change, root lock change, packages/zephyr-vlm change, runtime.py change, or
  packages/zephyr-ocr creation is introduced.
- PublicElementV1 and elements.jsonl remain canonical public output concepts.
- No parsed document output or Markdown output is added. Markdown remains a future derived export
  route.
- Future actual routing runtime requires a separate explicit phase.

## Validation Commands Run

- git status --short
- git diff --stat
- git diff --check
- git ls-files for packages/zephyr-vlm egg-info
- focused P6K-ROUTE-CAPABILITY1 tests
- focused P6K-ROUTE-CAPABILITY-PLAN1/QA1 tests
- make test-core
- make test-contracts
- make test-fixtures
- make check

## Engineering Health Note

- task_realization: real/substantive static matrix
- downstream_impact: gives future routing runtime work an explicit review matrix to satisfy first
- productionization_value: keeps parser strategy routing decisions visible before runtime selection
- px_issues: none
- kernel_route_health: healthy; matrix remains static and non-executable
