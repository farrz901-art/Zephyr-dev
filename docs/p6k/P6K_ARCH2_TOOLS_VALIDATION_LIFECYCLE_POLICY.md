# P6K-ARCH2 Tools Validation Lifecycle Policy

## Purpose
ARCH2 follows ARCH1 and ARCH6 by defining how `tools/`, `validation/`, and related docs should be
classified and retained.

## Files Added
- `tools/p6k_arch2_tools_validation_lifecycle_audit.py`
- `validation/p6k_arch2_tools_validation_lifecycle_report.json`
- `docs/architecture/TOOLS_VALIDATION_LIFECYCLE_POLICY.md`

## Policy Defined
- tool lifecycle classes
- validation lifecycle classes
- doc interaction rules
- ARCH3 cleanup prerequisites
- compact sample-based audit instead of bulky inventories

## What ARCH2 Does Not Do
- no file moves
- no file renames
- no deletions
- no historical report regeneration
- no runtime changes

## Top Lifecycle Risks
- flat `tools/` mixes active gates, active audits, historical phase scripts, and local-only probes
- `validation/` still contains bulky artifact directories beside compact reports
- docs contain review-needed and transcript-style material that should not be treated as stable policy

## Next Recommended Phase
- `P6K-ARCH3 active-vs-historical phase artifact quarantine plan`
