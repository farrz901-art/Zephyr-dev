# TOOLS Validation Lifecycle Policy

## Purpose
ARCH2 defines the lifecycle policy for `tools/`, `validation/`, and their interaction with
phase and architecture docs. It exists to reduce repository sprawl, clarify what future Codex
tasks should add or avoid, and make later cleanup phases safe instead of ad hoc.

## Relationship To ARCH1
ARCH1 remains the source of truth for package ownership, naming conventions, lifecycle vocabulary,
and the distinction between active architecture surfaces and historical residue. ARCH2 applies that
vocabulary specifically to `tools/` and `validation/`.

## Relationship To ARCH6
ARCH6 remains the source of truth for output budgets, validation tiers, compact return format, and
report/artifact limits. ARCH2 does not widen those rules; it explains how repository content should
be classified under them.

## Tools Lifecycle Policy
### Classification Table
- `active_gate`: required by `Makefile`, CI, release preflight, or ordinary quality gates
- `active_audit`: current named P6K audit tool used to produce compact phase reports
- `active_maintenance`: useful developer maintenance helper that is still intentional but not part
  of ordinary gates
- `historical_phase_tool`: retained for provenance or reproducibility from earlier phases
- `local_only_candidate`: machine-local, benchmark, probe, smoke, live-service, or environment
  helper that should be quarantined later
- `archive_candidate`: superseded or obsolete tool retained until an explicit cleanup phase
- `unknown_needs_review`: heuristic cannot confidently classify the file yet

### Naming Rules
- new phase audits: `tools/p6k_<phase>_<name>_audit.py`
- gate helpers: explicit descriptive names such as `pytest_target.py`
- local probes should avoid looking like ordinary gates or audits
- opaque milestone names should not be introduced for new work

### Retention Rules
- add a new tool only when logic is reused, phase evidence needs a deterministic entrypoint, or
  the behavior is not better expressed as a focused test
- do not add one-off generators or bulky local diagnostics to `tools/` unless they are clearly
  local-only candidates
- do not delete or move historical tools in the same task that classifies them

### When An Audit Belongs In tools/
- the phase needs a deterministic compact JSON report
- the audit is stdlib-friendly and read-only or narrowly bounded
- the audit does not need live services by default

### How To Avoid Tool Bloat
- prefer extending an existing audit only when scope and ownership already match
- prefer tests over standalone scripts for small assertions
- prefer `validation/local_only/` or CI artifacts over new generators that only exist to dump trees

## Validation Lifecycle Policy
### Classification Table
- `active_compact_report`: current compact JSON report such as `validation/p6k_<phase>_<name>_report.json`
- `release_evidence_candidate`: stable milestone or release evidence that may later move under
  `validation/releases/<milestone>/`
- `compatibility_report`: retained report whose semantics are still used by later compatibility work
- `local_only_candidate`: local-only evidence, machine-specific output, or explicitly local trees
- `archive_candidate`: superseded historical evidence that should move later, not now
- `bulky_artifact_candidate`: deep example tree or artifact directory that should not be a default committed output
- `unknown_needs_review`: heuristic cannot classify confidently

### Compact Report Policy
- new named P6K phases should prefer one deterministic compact report
- compact reports should contain booleans, counts, small sample lists, and top findings only
- compact reports should be machine-independent and secret-free

### local_only Policy
- `validation/local_only/` is the preferred future home for bulky, machine-local, or optional
  evidence
- local-only evidence should generally not be committed
- optional `--out-dir` support should target local-only paths unless a task explicitly says
  otherwise

### Release Evidence Policy
- stable milestone evidence may be retained deliberately
- future release evidence should prefer `validation/releases/<milestone>/`
- release evidence should not be regenerated automatically by small Tier 1 or Tier 2 tasks

### Archive Policy
- ARCH2 defines the classifications only
- ARCH3 or a later lifecycle task must provide an explicit mapping before anything is moved
- no delete, move, rename, or quarantine work happens in ARCH2

### What Not To Commit
- new bulky artifact trees by default
- regenerated historical reports without semantic need
- machine-local diagnostics unless clearly designated and explicitly requested

## Docs Interaction
- `docs/architecture/`: stable architecture and policy guidance
- `docs/p6k/`: concise phase docs and active P6K phase evidence narratives
- `docs/archive/`: retained historical docs
- `docs/review-needed/` and transcript-style docs: scratch or transcript candidates, not stable
  policy sources

Docs lifecycle classes:
- `architecture_doc`
- `phase_doc`
- `operator_doc`
- `developer_doc`
- `transcript_or_scratch_candidate`
- `archive_candidate`
- `unknown_needs_review`

Docs describe policy and phase meaning; `tools/` generate machine-readable checks; `validation/`
stores compact retained evidence.

## ARCH3 Migration Prerequisites
- no file moves in ARCH2
- any later quarantine or archive plan must include explicit source-to-target mapping
- any later move task must say which tests, docs, or prompts depend on the moved content
- any later lifecycle cleanup must preserve reproducibility and audit provenance

Suggested future targets:
- `tools/local_only/`
- `tools/archive/`
- `validation/local_only/`
- `validation/archive/`
- `validation/releases/`
- `docs/archive/`

These are draft targets only until ARCH3 formalizes the plan.

## Safety Rules
- never delete historical evidence without an explicit cleanup phase
- never move files in the same task that defines lifecycle policy
- never require live services or external repos for lifecycle audit
- never change runtime behavior in lifecycle policy tasks

## Future Task Guidance
Future prompts should say:
- whether the task adds a new audit tool
- whether the task writes a compact report
- whether any artifact output is forbidden by default
- whether any local-only evidence is optional only
- whether any historical report must be regenerated, and why

Default rule:
- do not regenerate historical reports unless the changed semantics actually depend on them
- do not create new bulky artifact directories without explicit architecture approval
