# P6K-ARCH3-MOVE1 Historical Tools

## Purpose
MOVE1 follows MOVE0 by attempting the smallest possible tools quarantine step: low-risk historical
tools only.

## Scope
- low-risk historical tools only, using `tools/archive/` as the sole target
- no validation/docs/package moves
- no report regeneration
- no runtime changes

## Exclusion Rules
- never move active gate, active audit, active maintenance, or local-only tools
- never move any tool referenced by Makefile, CI, docs, tests, packages, or other tools
- never move ambiguous historical tools or private support helpers
- never move anything outside `tools/`

## Candidate Scan Result
- historical and archive-like tool files were scanned conservatively
- all discovered candidates stayed blocked or manual-review because they are still referenced or
  remain too ambiguous for a low-risk archive move

## Outcome
- no files moved
- no files deleted
- no files renamed
- no-op is valid here because there were no eligible low-risk historical tool candidates

## Recommended Next Phase
- `P6K-ARCH3-MOVE2 quarantine low-risk scratch transcript docs` or
- `P6K-PIPE4 workflow run manifest / resume / replay boundary`
