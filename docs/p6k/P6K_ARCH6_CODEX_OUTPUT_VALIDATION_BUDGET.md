# P6K-ARCH6 Codex Output Validation Budget

## Purpose
ARCH6 follows ARCH1 by turning the package-map guidance into a concrete Codex output and validation
budget policy.

## What Changed
- added a formal tiered validation policy
- added a compact return-format policy
- added report and artifact commit rules
- added prompt and batching guidance for future P6K tasks

## Files Added
- `tools/p6k_arch6_codex_output_budget_audit.py`
- `validation/p6k_arch6_codex_output_budget_report.json`
- `docs/architecture/CODEX_TASK_OUTPUT_POLICY.md`

## Required Future Behavior
- use compact phase returns by default
- keep named phase evidence compact and deterministic
- avoid example artifacts unless explicitly requested
- avoid regenerating historical reports unless semantics changed
- use Tier 1 through Tier 4 validation cadence instead of defaulting every task to a full wall of
  outputs

## Next Recommended Phase
- `P6K-ARCH2 tools and validation lifecycle policy`
