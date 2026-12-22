---
goal_id: Kernel-P-Phase6-P6-T01-AGENT-CONSTITUTION-DECISION01
phase: Kernel-P-Phase6
name: Agent Constitution Refactor Decision
mode: Record_Only_Decision_Gate
status: implemented_pending_review
baseline_sha: 2ddedc19f6a8fee353873fa4d5a7c8575e49a332
accepted_sha: pending_review
record_only: true
---

# Scope

This gate freezes the decision boundary for a later refactor of the repository and package-level
`AGENTS.md` files. It does not modify agent instructions, code, tests, Make targets, pytest markers,
CI workflows, authority registries, accepted gate records, or supported capability claims.

The objective is to keep strict engineering and release evidence while preventing historical route
material, recursively applied gate templates, and full-suite validation from dominating ordinary
implementation work.

# Source Reality

The repository currently has five `AGENTS.md` files:

| File | Lines | Current role |
| --- | ---: | --- |
| `/AGENTS.md` | 801 | repository rules plus extensive Phase3-Phase5 history and connector planning |
| `packages/zephyr-core/AGENTS.md` | 130 | core ownership and historical Phase3 boundary |
| `packages/uns-stream/AGENTS.md` | 165 | UNS ownership, support boundary, and focused-test guidance |
| `packages/it-stream/AGENTS.md` | 143 | IT ownership, recovery boundary, and focused-test guidance |
| `packages/zephyr-ingest/AGENTS.md` | 358 | ingest ownership, destinations, and historical Phase3-Phase5 handoff |

The root file devotes most of lines 181-772 to completed Phase4/Phase5 expansion, connector batches,
and pressure maps. These facts may remain useful history, but loading them as repository
constitution creates stale-phase and control-plane bias during active Phase6 work.

The test surface is also only partially tiered. There are 513 `test_*.py` files; a static marker
inventory finds 132 files without a current tier or domain marker. `make test-core` runs the broad
ordinary non-live suite rather than a core/unit-only subset, and `make test` aliases that target.
The CI workflow is Ubuntu push/PR only and does not yet implement the scheduled, Windows, GPU,
release-candidate, or authorized live-service matrix required by P6-T01.

# Constitution Hierarchy Decision

The later refactor must enforce this hierarchy:

1. The root `AGENTS.md` is the stable repository constitution.
2. Package `AGENTS.md` files add subtree ownership, support boundaries, and focused validation rules.
3. `docs/Idel_kernel` owns phase routes, accepted gate status, historical handoffs, and gate records.
4. A task contract supplies task-specific baseline, scope, behavior, tests, and stop conditions.
5. Machine-enforceable policy belongs in code, tests, Make targets, registries, or CI rather than
   being duplicated as prose.

A lower layer may narrow a higher-layer rule for its subtree or task, but it must not silently
weaken security, ownership, public/internal visibility, accepted-history, or support boundaries.

# Mandatory Semantics To Preserve

The AGENTS refactor must preserve:

- the active `Kernel-P-Phase` namespace and `docs/Idel_kernel` phase-status authority;
- `master` as the active development branch and the existing promotion model;
- current-task instructions as the highest repository-level SSOT;
- `zephyr-core` ownership of stable cross-package contracts only;
- `uns-stream` document-native processing ownership;
- `it-stream` structured protocol/checkpoint/resume ownership;
- `zephyr-ingest` flow-agnostic orchestration, queue, delivery, replay, and operator ownership;
- typed contracts, strict type checking, narrow changes, and no opportunistic cleanup;
- secret, credential, path, public/operator/internal/evidence, and external-runtime boundaries;
- supported-subset discipline and rejection of module-existence or fixture-only overclaims;
- accepted SHA history and current-source revalidation requirements;
- focused package guidance that already discourages broad invalid-input and golden churn.

The refactor must not reinterpret any retained connector, provider, runtime, API, or production
capability as broader support.

# Content Disposition Decision

Every existing AGENTS section must receive one disposition before implementation:

| Disposition | Meaning |
| --- | --- |
| `KEEP_ROOT` | stable cross-repository constitution |
| `KEEP_PACKAGE` | current subtree ownership or support boundary |
| `MOVE_ROUTE_DOC` | phase history, completed handoff, gate plan, or connector batch rationale |
| `MACHINE_ENFORCE` | policy that should be represented by tests, tooling, registry, or CI |
| `REWRITE_CURRENT` | valid rule with stale phase names, paths, or validation commands |
| `REMOVE_DUPLICATE` | prose already governed by a canonical higher-signal source |

Accepted records must not be deleted or have their historical `accepted_sha` rewritten. Historical
records may be indexed as `active_authority`, `accepted_historical`, `superseded`, `duplicated`,
`orphaned`, or `invalidated_by_source_drift` by a later reconciliation gate.

# Gate Risk Levels

Task contracts and validation must be proportional to risk:

| Level | Typical work | Minimum validation and review |
| --- | --- | --- |
| `L0` | scan, planning, record-only decision | preflight, scope check, docs/diff validation |
| `L1` | narrow fix with no contract or authority change | focused tests and affected static checks |
| `L2` | ordinary behavior implementation | focused tests, affected package regression, one source review |
| `L3` | contract, security, external asset, benchmark authority | closed validation, negative/tamper proof, independent review |
| `L4` | runtime integration, quality qualification, release closure | real runtime, determinism/failure proof, broad regression and environment evidence |

The complete Phase6 implementation template applies to `L3` and `L4` gates. It must not be
recursively imposed on every repair inside a parent gate.

# Hotfix And Review Cadence

- A hotfix normally remains repair history under its parent gate.
- A separate hotfix record is required only when it changes a stable contract, accepted claim,
  external authorization, security boundary, architecture boundary, or independently releasable
  evidence asset.
- One independent source review is required after the parent implementation reaches a clean review
  candidate. Each small repair does not automatically require a new full review lifecycle.
- Three consecutive findings in the same boundary require a root-cause or boundary-refactor
  decision before another local patch.
- Record acceptance occurs once for the accepted parent state and lists the repair chain.
- Review findings remain severity ordered and cannot be hidden by documentation wording.

# Test Cadence Decision

The later P6-T01 implementation must provide distinct machine-enforced tiers:

| Tier | Intended use |
| --- | --- |
| focused | changed behavior and direct dependencies during implementation/hotfix |
| package | affected package regression before parent-gate review |
| work-group | related capability/authority family before acceptance |
| ordinary-full | repository non-live suite at major gate and merge boundaries |
| scheduled/external | slow corpus, live service, GPU, recovery, and cross-environment evidence |
| release | complete required Phase6 matrix and anti-skip/anti-drift checks |

`make test` must retain an unambiguous full ordinary-suite meaning. Narrow development commands must
use distinct target names. CI must fail on an uncollected mandatory tier rather than relying on
environment-driven silent skips.

# Q01 Control-Plane Boundary

Q01 currently has 29 gate records. Its accepted records remain valid historical evidence, but their
number does not establish OCR quality. Current canonical source authorizes only `receipt` and
`scan`; mandatory slice coverage, provider quality, frozen thresholds, and sealed-holdout evaluation
remain incomplete.

After the T01 governance implementation, Q01 must freeze its authority schema unless a new field
closes a named integrity or promotion vulnerability. Further work must prioritize:

- canonical remaining-slice authority reconciliation;
- real provider comparison on development roles;
- frozen threshold calibration before holdout access;
- one-time sealed-holdout evaluation;
- provider qualification and Q01 closeout.

No new Q01 registry or seal layer may be justified solely by another record needing a unique shape.

# Implementation Boundary

The next AGENTS implementation gate may change only the five `AGENTS.md` files and a narrow
governance record/test surface explicitly authorized by its task contract. It must provide a
before/after semantic matrix and prove that no mandatory semantic listed above was lost.

P6-T01 test cadence is a separate implementation concern and may change Makefile, pytest tooling,
markers, and CI only under its own explicitly scoped gate.

# Stop Conditions

The AGENTS refactor must stop if it would:

- rewrite or delete accepted historical records;
- weaken a current package ownership or supported-subset boundary;
- make phase documentation override current code for implementation truth;
- remove secret, visibility, external-runtime, or overclaim protection;
- silently change branch, release, public API, provider, connector, or production claims;
- combine the constitution rewrite with unrelated product/runtime implementation;
- use line-count reduction as a substitute for semantic preservation;
- leave two active SSOTs for the same support or acceptance fact.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| current AGENTS hierarchy inventoried | PASS |
| historical route content identified in default agent context | PASS |
| package ownership semantics identified for preservation | PASS |
| gate-template recursion risk classified | PASS |
| risk-proportional gate levels frozen | PASS |
| hotfix/review/acceptance cadence frozen | PASS |
| test cadence target model frozen | PASS |
| existing accepted SHA history preserved | PASS |
| Q01 control-plane boundary recorded | PASS |
| AGENTS files changed | NO |
| code, tests, Makefile, or CI changed | NO |
| Phase6 or Q01 completion claimed | NO |

# Nonclaims

- This decision does not complete P6-T01.
- It does not accept an AGENTS refactor that has not yet been implemented and reviewed.
- It does not complete Q01 mandatory slice authority or OCR quality qualification.
- It does not change connector, provider, API, runtime, security, or production support.
- It does not make historical records disposable.

# Next Boundary

After independent review and record acceptance, proceed to
`Kernel-P-Phase6-P6-T01-AGENT-CONSTITUTION-REFACTOR01`. Then implement
`Kernel-P-Phase6-P6-T01-QUALITY-GATE-CADENCE01` before further expansion of Q01 control-plane
schemas.
