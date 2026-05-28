# ARTIFACT Quarantine Plan

## Purpose
ARCH3 turns the ARCH2 lifecycle classifications into an explicit quarantine plan for future cleanup
tasks. It is a read-only planning phase that identifies candidate target locations, migration risk,
reference impact, and sequencing without moving or deleting anything.

## Relationship To ARCH1
ARCH1 remains the source of truth for package ownership, naming convention, and the distinction
between active architecture surfaces and historical residue.

## Relationship To ARCH2
ARCH2 defined the lifecycle classes for `tools/`, `validation/`, and `docs/`. ARCH3 uses those
classes to produce explicit draft source-to-target quarantine mappings and future move groups.

## Relationship To ARCH6
ARCH6 remains the source of truth for compact output, validation budget, and no-bulky-artifacts
default behavior. ARCH3 follows that policy by emitting only a compact plan and compact report.

## Plan Scope
- read-only
- no moves
- no deletes
- no renames
- no runtime changes
- future migration only

## Quarantine Targets
- `tools/archive/`: historical phase tools and archive candidates that are no longer active gates
- `tools/local_only/`: probes, benchmarks, live-service helpers, or local-only maintenance tools
- `validation/archive/`: superseded historical evidence retained for provenance
- `validation/local_only/`: bulky, optional, machine-local, or out-dir-only evidence
- `validation/releases/`: intentionally curated release and milestone evidence
- `docs/archive/`: transcript, scratch, and obsolete historical docs

ARCH3 defines these targets only. It does not create or populate them.

## Risk Levels
- `low_risk`: likely unreferenced local-only artifact or scratch file
- `medium_risk`: historical evidence or tool that may still be mentioned by docs or tests
- `high_risk`: referenced by docs, tests, tools, or other repository text and needs careful review
- `blocked`: active gate, active audit, active compact report, current architecture doc, current
  phase doc, or otherwise required evidence

## Reference Impact Scan
ARCH3 uses a compact heuristic reference scan across:
- `Makefile`
- `.github/workflows/*`
- `pyproject.toml`
- `docs/**`
- `packages/**/tests/**`
- `tools/**`

The scan is text-based and intentionally conservative. If a candidate is referenced by active
surfaces, it should not be treated as low-risk automatically.

## Future Move Groups
- `ARCH3-MOVE0`: low-risk validation bulky/local-only artifacts only
- `ARCH3-MOVE1`: low-risk historical tools not referenced by Makefile, CI, tests, or current docs
- `ARCH3-MOVE2`: docs transcript and scratch candidates
- `ARCH3-MOVE3`: selected validation archive candidates after traceability review
- `ARCH3-MOVE4`: remaining medium-risk historical tools after manual review

Every MOVE task must stay small, include before/after reference scan, update any affected docs, and
run focused validation plus required make gates.

## Blocked Categories
- `active_gate` tools
- `active_audit` tools
- `active_compact_report` validation files
- current architecture docs
- current P6K phase docs
- anything referenced by Makefile or CI
- compatibility evidence still needed by current gates or later phase semantics

## Manual Review Categories
- `active_maintenance` tools that may still be useful locally
- `release_evidence_candidate` validation groups
- `developer_doc` or `operator_doc` items with unclear ongoing policy value
- items with multiple references across docs, tests, tools, or workflows
- any low-signal historical script whose provenance is unclear

## Safety Rules
- never delete historical evidence without an explicit cleanup phase
- never move files in the same task that defines the plan
- never treat reference-free as automatically safe if the item is still part of active phase
  semantics
- never require live services or external repositories for quarantine planning

## What ARCH3 Does Not Do
- no file moves
- no file renames
- no file deletes
- no historical report regeneration
- no runtime/package-boundary fixes
