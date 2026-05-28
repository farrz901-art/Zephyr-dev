# P6K-ARCH3-MOVE0 Validation Local-only

## Purpose
MOVE0 follows ARCH3 by attempting the smallest possible quarantine step: validation local-only
artifacts only.

## Scope
- validation/local-only only, using `validation/local_only/` as the sole target
- no `tools/`, `docs/`, or `packages/` moves
- no report regeneration
- no runtime changes

## Exclusion Rules
- never move `validation/p6k_*_report.json`
- never move release or compatibility evidence
- never move anything referenced by Makefile, CI, docs, tools, or tests
- never move ambiguous current-phase artifact trees

## Candidate Scan Result
- candidate-like validation paths were scanned conservatively
- all discovered candidates remained blocked or manual-review because they were current phase
  artifact roots, nested under current phase artifact trees, or otherwise not safe enough for a
  low-risk move

## Outcome
- no files moved
- no files deleted
- no files renamed
- no-op is valid here because there were no eligible low-risk validation local-only candidates

## Recommended Next Phase
- `P6K-ARCH3-MOVE1 quarantine low-risk historical tools` or
- `P6K-PIPE4 workflow run manifest / resume / replay boundary`
