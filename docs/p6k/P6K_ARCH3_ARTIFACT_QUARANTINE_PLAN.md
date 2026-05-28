# P6K-ARCH3 Artifact Quarantine Plan

## Purpose
ARCH3 follows ARCH2 by converting lifecycle classifications into an explicit future quarantine plan.

## Files Added
- `tools/p6k_arch3_artifact_quarantine_plan_audit.py`
- `validation/p6k_arch3_artifact_quarantine_plan_report.json`
- `docs/architecture/ARTIFACT_QUARANTINE_PLAN.md`

## What ARCH3 Defines
- quarantine target directories
- risk levels
- reference impact scan approach
- future move groups `ARCH3-MOVE0` through `ARCH3-MOVE4`
- blocked and manual-review categories

## What ARCH3 Does Not Do
- no files moved
- no files renamed
- no files deleted
- no historical reports regenerated

## Top Candidate Groups
- flat historical and local-only content inside `tools/`
- bulky validation artifact trees beside active compact reports
- scratch and transcript docs that should eventually move under archive paths

## Recommended Next Phase
- `P6K-ARCH3-MOVE0 quarantine low-risk validation local-only artifacts`
