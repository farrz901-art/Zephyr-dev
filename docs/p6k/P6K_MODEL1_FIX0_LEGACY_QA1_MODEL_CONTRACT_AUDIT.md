# P6K-MODEL1-FIX0 Legacy QA1 Model Contract Audit

## Phase Summary
- phase: P6K-MODEL1-FIX0
- baseline SHA: 9b1cc63d10961097fc1b90da7de07c2e7d151798
- task type: legacy QA1 audit precision fix
- latest attempted phase: P6K-MODEL1
- current route: P6K-MODEL1-FIX0 -> P6K-MODEL-QA1 / P6K-OCR1 / P6K-VLM1

## Problem
MODEL1 is contract/planning/gate only, but the legacy QA1 repository architecture audit reported
`qa1_remaining_p1 == 1`. The finding was `QA1-P1-core-contract-runtime-markers`, with evidence in
`model_provider_contracts.py` for model-profile vocabulary such as `docker`, `paddle`, and `torch`.
Those terms are safe in MODEL1 when they appear only as profile literals or deny-only guard
vocabulary, not as runtime imports, calls, or accepted material payloads.

## Fix Strategy
- Narrowed QA1 audit precision only for `model_provider_contracts.py`.
- Allowed contract-safe model vocabulary for selected profile/guard markers.
- Kept real runtime marker detection active for imports, calls, IO, network/client access, and
  accepted runtime-material fields.
- Did not add `model_provider_contracts.py` to a broad whole-file allowlist.

## Boundary Assertions
- no model weights downloaded
- no model dependencies
- no model runtime
- no GPU runtime
- no provider API calls
- no live provider calls
- no embedding/vector execution
- no destination write
- no OCR/VLM runtime
- no it-stream changes
- no uns-stream changes
- no zephyr-ingest runtime changes
- no dependency/uv.lock changes

## Validation Commands Run
- `git status --short`
- `git diff --stat`
- `git diff --check`
- scoped MODEL1-FIX0 diff check
- focused MODEL1-FIX0 regression tests
- failing QA1-FIX0/FIX1 tests
- focused MODEL1 tests
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- `make check`

## Engineering Health Note
- task_realization: real/substantive
- downstream_impact: restores QA1 audit compatibility for MODEL1 without changing MODEL1 contracts.
- productionization_value: preserves runtime marker detection while allowing contract-safe model profile vocabulary.
- px_issues: none
- kernel_route_health: healthy
