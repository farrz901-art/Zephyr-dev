# ZEPHYR-KERNEL-DOCS-VALIDATION-INDEX1

Baseline SHA: `95e81afc64444bf73c47b582cf709f2f9d83b684`

## Phase Summary

This phase creates a docs/validation governance index and freeze policy. It does not delete,
rewrite, move, rename, or clean any existing docs or validation artifact.

The purpose is to stop mechanical governance expansion by making existing artifacts easier to cite.
Future prompts should reference indexed artifacts before creating new PLAN/QA/LOCK/MATRIX chains.

## Why This Exists

`ZEPHYR-KERNEL-TEST-SIGNAL-TAXONOMY1` separated behavior confidence from contract, fixture,
boundary, report, audit, and governance confidence. This index applies the same discipline to docs
and validation artifacts: governance evidence remains retained, but it is not treated as runtime
capability or production benchmark authority.

## Artifact Taxonomy

Primary categories used by the index:

- `active_kernel_index`: append-only index/freeze artifacts for current kernel planning.
- `historical_governance_anchor`: retained governance context.
- `p6k_plan_matrix`: P6K plan, gate, matrix, route, or boundary artifacts.
- `p6k_qa_lock_report`: P6K QA, lock, audit, report, and findings artifacts.
- `audit_reality_report`: kernel reality audit reports and inventories.
- `debt_cut_plan`: debt-cut plan artifacts.
- `code_repair_report`: real code repair reports.
- `contract_export_policy_report`: contract export policy fence reports and inventories.
- `test_signal_taxonomy_report`: test-signal taxonomy reports and inventories.
- `local_benchmark_or_acceptance`: local benchmark, acceptance, smoke, or authenticity artifacts.
- `workspace_residue_record`: current known dirty workspace noise recorded without cleanup.
- `validation_helper_or_tooling`: supporting validation artifacts, manifests, inventories, or reports.
- `unknown_needs_review`: artifacts that require manual review before modification or citation.

## Lifecycle Policy

- `active_reference`: cite for current repair sequencing or current kernel reality.
- `frozen_reference`: retain and cite historically; do not rewrite by default.
- `historical_archive`: keep as historical context.
- `append_only_index`: update only by explicit index/freeze phases.
- `dedicated_phase_only`: modify only in a dedicated maintenance or cleanup phase.
- `local_dev_only`: local evidence only, not production benchmark/scoring authority.
- `unknown_needs_review`: review before modifying, deleting, or citing as authority.

## Active References

Active references include the kernel reality audits, package deep-dive audit, debt-cut plan,
public UNS adapter repair reports, contract export policy fence artifacts, and test-signal taxonomy
artifacts.

These artifacts should be cited for future debt repair, export-policy, package-boundary, and test
signal work.

## Frozen References

P6K plan, QA, lock, gate, matrix, readiness, route-control, and boundary artifacts are retained as
frozen governance anchors unless a future task explicitly reactivates one for a concrete reason.

They should not be extended into new mechanical chains by default.

## Local Benchmark And Acceptance Treatment

Local benchmark, acceptance, smoke, P4.5 authenticity, and local-only artifacts remain local-dev
evidence. They are not production benchmark, scoring, release, or runtime-readiness authority unless
a future dedicated benchmark authority phase promotes them.

## Workspace Residue Treatment

Known unrelated dirty workspace paths are recorded as `workspace_residue_record` with
`dedicated_phase_only` lifecycle. This phase does not clean, stage, delete, or modify them.

## Future Prompt Rules

- Prefer referencing indexed artifacts over creating new governance chains.
- Do not create new PLAN/QA/LOCK/MATRIX chains unless a concrete high-risk runtime, dependency,
  API, provider/model, output, or release-readiness change requires it.
- Do not delete or clean governance artifacts without an explicit cleanup phase.
- Treat local benchmark and acceptance artifacts as local-dev evidence unless promoted by a
  dedicated benchmark authority phase.
- Treat workspace residue as cleanup-confirmation work only.

## Non-Modification Statement

This phase did not modify existing docs, existing validation artifacts, source code, tests,
contracts, dependencies, package manifests, Makefile, CI, runtime behavior, provider/model behavior,
API/Web behavior, output behavior, queue/worker/SQLite/delivery/fanout/scheduler behavior, OCR,
VLM, or benchmark behavior.
