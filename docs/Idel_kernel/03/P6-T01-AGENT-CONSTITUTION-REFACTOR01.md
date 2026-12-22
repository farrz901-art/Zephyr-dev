---
goal_id: Kernel-P-Phase6-P6-T01-AGENT-CONSTITUTION-REFACTOR01
phase: Kernel-P-Phase6
name: Agent Constitution Refactor
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: 2ddedc19f6a8fee353873fa4d5a7c8575e49a332
accepted_sha: pending_review
record_only: false
---

# Scope

This gate refactors the repository and package agent instructions into a stable constitution plus
package-local ownership and support boundaries. Phase history, gate plans, and completed connector
batch rationale no longer occupy the default instruction surface.

The implementation follows the decision in
`P6-T01-AGENT-CONSTITUTION-DECISION01.md`. The user directly authorized this implementation while
that decision record remained `implemented_pending_review`; this record does not silently mark the
decision accepted.

Changed instruction files:

- `/AGENTS.md`
- `packages/zephyr-core/AGENTS.md`
- `packages/uns-stream/AGENTS.md`
- `packages/it-stream/AGENTS.md`
- `packages/zephyr-ingest/AGENTS.md`

Historical migration artifact:

- `docs/Idel_kernel/04/01_PRE_PHASE6_ARCHITECTURE_HANDOFF_HISTORY.md`

No source code, tests, Make targets, pytest configuration, workflow, dependency, lockfile, accepted
gate record, runtime behavior, or support implementation changed.

# Source Reality Before Refactor

| File | Approximate old lines | Primary problem |
| --- | ---: | --- |
| `/AGENTS.md` | 801 | stable constitution mixed with Phase3-Phase5 plans and connector-batch history |
| `packages/zephyr-core/AGENTS.md` | 130 | valid ownership mixed with completed Phase3 guidance |
| `packages/uns-stream/AGENTS.md` | 165 | valid source matrix mixed with completed Phase3/Phase4 wording |
| `packages/it-stream/AGENTS.md` | 143 | valid recovery/source matrix with stale future-phase wording |
| `packages/zephyr-ingest/AGENTS.md` | 358 | valid destination/runtime boundaries mixed with completed handoff narrative |

The old root validation text also named `.tmp/pytest`, while `pyproject.toml` configures
`.pytest_tmp_artifacts`.

# Content Disposition

| Old instruction area | Disposition | Result |
| --- | --- | --- |
| Kernel-P namespace and current phase state | `KEEP_ROOT` | retained once in root |
| branch and promotion model | `KEEP_ROOT` | retained |
| SSOT and source-over-doc truth rules | `KEEP_ROOT` | retained and clarified |
| package ownership and dual-flow boundary | `KEEP_ROOT` / `KEEP_PACKAGE` | retained at both required levels without phase history |
| source and destination supported subsets | `KEEP_PACKAGE` | exact current names and bounded meanings retained |
| recovery and delivery semantics | `KEEP_PACKAGE` | retained in owning packages |
| secret, visibility, evidence, and external runtime rules | `KEEP_ROOT` | consolidated and retained |
| Phase3 direction and Phase4/Phase5 handoff prose | `MOVE_ROUTE_DOC` | moved to `docs/Idel_kernel/04/01_PRE_PHASE6_ARCHITECTURE_HANDOFF_HISTORY.md` as non-authoritative history |
| connector candidate batches and pressure-map rationale | `MOVE_ROUTE_DOC` | preserved in the same historical migration artifact; no support item was removed from package matrices |
| repeated route namespace paragraphs | `REMOVE_DUPLICATE` | package files now inherit root and point status to route docs |
| stale phase-qualified engineering rules | `REWRITE_CURRENT` | expressed as phase-neutral current architecture rules |
| test cadence prose | `REWRITE_CURRENT` | risk-proportional policy recorded; machine enforcement remains a separate T01 gate |
| pytest basetemp path | `REWRITE_CURRENT` | corrected to `.pytest_tmp_artifacts` |

`MOVE_ROUTE_DOC` means removal from the always-loaded constitution and preservation in
`docs/Idel_kernel/04/01_PRE_PHASE6_ARCHITECTURE_HANDOFF_HISTORY.md`. That artifact identifies the
source baseline and is explicitly non-authoritative for current support or acceptance. This gate
does not rewrite or delete accepted historical records.

# Before And After Semantic Matrix

| Mandatory semantic | Before location | After authority | Result |
| --- | --- | --- | --- |
| active `Kernel-P-Phase` namespace | root and every package | root route section | PRESERVED |
| no accepted `Kernel-P-Phase4.5` | root and every package | root route section | PRESERVED |
| Phase1-Phase5 accepted, Phase6 active | root and every package | root route section | PRESERVED |
| `master` development and `main` promotion | root | root branch section | PRESERVED |
| current task has highest instruction priority | root | root precedence section | PRESERVED |
| source/contracts outrank stale docs for behavior | root | root precedence section | PRESERVED |
| `zephyr-core` owns stable shared contracts only | root/core/ingest | root ownership plus core boundary | PRESERVED |
| `uns-stream` owns document-native behavior | root/UNS | root flow boundary plus UNS role | PRESERVED |
| `it-stream` owns structured protocol/checkpoint behavior | root/IT | root flow boundary plus IT role/recovery | PRESERVED |
| ingest owns orchestration/queue/delivery/replay | root/ingest | root ownership plus ingest role | PRESERVED |
| flow-local and shared source implementation directories | root | root flow/connector boundary | PRESERVED |
| `TaskV1 -> FlowProcessor -> Delivery` | root/ingest | root ownership plus ingest role | PRESERVED |
| five retained UNS sources | UNS and root history | UNS support matrix | PRESERVED |
| UNS bounded local file/folder representative input | Phase2 records/source | UNS preserved local input section | PRESERVED AND CLARIFIED |
| five retained IT sources | IT and root history | IT support matrix | PRESERVED |
| local JSON, `airbyte-message-json`, and SQLite-local paths | Phase3 records/root/IT | IT preserved input section | PRESERVED AND CLARIFIED |
| ten retained destinations | root history/ingest | ingest support matrix | PRESERVED |
| task/checkpoint identity and immediate-parent lineage | IT | IT recovery section | PRESERVED |
| cursor-only bounded resume semantics | IT | IT recovery/source sections | PRESERVED |
| concrete IT source-local progress detail fields | IT | IT authenticity/local semantics section | PRESERVED |
| shared retry/failure/receipt/replay semantics | ingest | ingest delivery section | PRESERVED |
| connector-local details remain local | root and packages | root flow plus package authenticity sections | PRESERVED |
| public/operator/internal/evidence separation | root/package history | root security plus UNS/ingest change rules | PRESERVED |
| secrets and absolute paths excluded from public/stable identity | root/package history | root security plus package identity rules | PRESERVED |
| external model/corpus/live runtime plane | root history | root runtime-assets section | PRESERVED |
| module existence and fixtures do not prove support | root history | root claim discipline | PRESERVED |
| no distributed/exactly-once/public/production overclaim | root/packages | root claim discipline and package deferred sections | PRESERVED |
| strict typing and versioned compatibility | root/core | root engineering plus core contract sections | PRESERVED |
| focused reading and narrow changes | root/packages | root read/change plus package reading sections | PRESERVED |
| risk-proportional gates and convergent hotfixes | decision record | root gate/review section | ADDED AS DECIDED |
| L3 applies only to stable/high-impact contracts | review finding | root/core risk language | CLARIFIED |
| connector tests apply to affected dimensions | review finding | root connector boundary | CLARIFIED |
| context recovery alone does not create a gate | review finding | root gate/review section | ADDED |
| configured pytest temp path | stale root text | root validation section | CORRECTED |

# Resulting Hierarchy

1. `/AGENTS.md` contains stable repository ownership, safety, claim, engineering, review, and
   validation rules.
2. Package `AGENTS.md` files contain only subtree ownership, exact retained support matrices,
   local/deferred semantics, and focused validation guidance.
3. `docs/Idel_kernel` remains the authority for route plans, gate state, accepted SHA history, and
   closeout records.
4. Current code/contracts and focused tests remain the implementation truth.
5. Task contracts supply gate-specific files, behavior, stop conditions, and required checks.

# Review Adjustment

The first implementation review identified three places where correct safety language could still
cause procedural overreach. They were corrected in the parent candidate rather than creating a
separate hotfix record:

- `L3` now means stable cross-package/public/versioned contracts, persisted artifact schemas, or
  equivalent security/authority boundaries; internal helper types remain `L1`/`L2` by blast radius.
- connector patches test the dimensions they affect; they do not recreate every connector test
  category when unrelated semantics are unchanged.
- scans and boundary records cannot be created solely to reconstruct context already clear in
  current source, tests, and accepted records.

`L0` and `L1` no longer imply standalone records, and an `L2` review may occur inside its parent
task. This keeps durable records for durable decisions without using records as workflow ceremony.

The independent source review then found three semantic migration defects. They were repaired in
the same parent candidate:

- unique Phase4/Phase5 handoff and connector pressure-map rationale was moved into a named,
  non-authoritative historical artifact instead of being left only in Git history;
- the three concrete source implementation directory rules were restored in the root constitution;
- the explicit IT source-local progress detail field list was restored.

# Risk And Validation Boundary

This constitution change is treated as `L3` governance work because weakening an instruction can
silently alter security, ownership, or accepted-claim behavior. Implementation validation therefore
requires:

- a closed semantic-preservation matrix;
- exact support-name checks for UNS, IT, preserved message JSON, and destinations;
- negative checks for stale `P4.5`, `.tmp/pytest`, and phase-specific future instructions;
- Markdown/diff hygiene;
- independent source review before acceptance.

No Python runtime suite is required for this implementation candidate because no executable source,
test configuration, dependency, or workflow changed. `P6-T01-QUALITY-GATE-CADENCE01` remains the
separate implementation gate for Make/pytest/CI enforcement.

# Nonclaims

- This record does not accept its own implementation.
- It does not accept the preceding decision record.
- It does not change any connector, runtime, API, provider, model, benchmark, or production support.
- It does not complete P6-T01 quality-gate cadence work.
- It does not complete Q01 authority, provider qualification, thresholds, holdout, or closeout.
- Reduced instruction line count is not used as proof; the semantic matrix is the proof target.

# Next Boundary

Perform an independent source review of all five instruction files against the pre-refactor source
and this matrix. If clean, record acceptance once for the refactor. Then enter
`Kernel-P-Phase6-P6-T01-QUALITY-GATE-CADENCE01` before another Q01 schema expansion.
