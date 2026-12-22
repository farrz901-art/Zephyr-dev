# CODEX Task Output Policy

## Purpose
ARCH6 defines the default output, validation, and evidence budget for future P6K tasks.
It builds on ARCH1 package ownership and naming guidance and exists to reduce token waste,
validation noise, and committed artifact sprawl without weakening kernel safety.

## CI And Local Distinction
- Local validation proves the current patch passed the commands that were actually run.
- CI status must be reported separately; do not claim CI passed when only local commands passed.
- Bulky evidence should prefer CI artifacts or local-only evidence instead of committed trees.

## Validation Tiers
### Tier 0: Prompt-only / planning task
Use for boundary definition, prompt drafting, roadmap planning, or architecture discussion without
repo changes.

- No repo commit required
- No validation report required
- No tests required

### Tier 1: Small implementation task
Use for a focused contract, mapper, helper, compact audit, or a small localized boundary.

Required:
- changed-file `ruff`
- changed-file `pyright`
- focused `pytest` for changed or added tests
- compact phase audit with `--json`
- compact report only when the task is a named P6K phase

Usually required:
- `mypy packages` when typed contracts, signatures, or cross-module typing surfaces changed

Not required by default:
- regeneration of all historical reports
- example artifacts
- rerunning all historical audits
- committed output directories

### Tier 2: Cross-boundary integration task
Use for source-to-pipeline-to-destination work, workflow runner integration, package-boundary
changes, or multi-package runtime-sensitive changes.

Required:
- Tier 1 checks
- `mypy packages`
- `make check`
- `make test-core`
- `make test-contracts`
- `make test-fixtures`
- focused compatibility audits for directly affected prior phases only

Not required by default:
- every historical report regeneration
- bulky example artifacts
- live, network, OCR, or provider-backed tests

### Tier 3: Milestone / release gate
Use for release candidates, large EPIC completion, post-series architecture gates, or release-like
hardening.

Required:
- full make gates
- relevant architecture audit
- compatibility matrix
- selected report regeneration only where semantics changed
- release evidence

May include:
- small stable example artifacts
- `validation/releases/<release_or_milestone>/`
- CI artifact upload instead of committed bulky trees

### Tier 4: Live / environment-dependent validation
Use for live providers, live vector databases, Docker OCR workers, cloud source connectors, or
cloud runtime checks.

Rules:
- never part of ordinary `make check`
- always opt-in
- explicit markers only
- no secret serialization
- never required for a local kernel pass
- prefer CI artifacts over committed evidence
- document required env vars, setup, and cleanup

Current or future live markers:
- `auth_local_real`
- `auth_service_live`
- `auth_recovery_drill`
- `slow`
- `live_provider`
- `live_vector_db`
- `live_source_connector`
- `docker_ocr`
- `cloud_runtime`

## Compact Return Format
Small and medium P6K phases should default to:

```text
## <PHASE> 回传

- repository:
- branch:
- previous_head_sha:
- current_head_sha:
- pushed:
- commit_url:
- dependency_changed:
- uv_lock_changed:
- runtime_behavior_changed:
- Base changed:
- commercial logic added:

### Changed files
-

### Implemented
-

### Validation
- focused pytest:
- ruff:
- pyright:
- mypy:
- make check:
- make test-core:
- make test-contracts:
- make test-fixtures:

### Issues
-

### Final judgment
- <PHASE>: pass/conditional/fail
- severity:
```

Default rules:
- no long command-output dumps unless diagnosing failure
- no large S1-S9 walls by default
- no full JSON report paste by default
- summarize only top findings unless the user asks for more
- include exact failed command and a minimal failure excerpt when a command fails
- include manual push command only if push fails

## Validation Cadence
- Always run changed-file `ruff` and `pyright` for Python changes
- Run focused `pytest` for changed or added tests
- Run `mypy packages` when contracts, signatures, or typed runtime boundaries changed
- Run `make check` for Tier 2+ or any package-boundary-sensitive change
- Run `make test-core`, `make test-contracts`, and `make test-fixtures` for Tier 2+ or before
  push when feasible
- Live tests remain opt-in only and must stay outside ordinary local kernel pass criteria

## Report And Artifact Policy
- Compact JSON reports are preferred for named P6K phases
- Reports should contain booleans, counts, and top findings, not huge file inventories
- Reports must be deterministic and machine-independent
- Reports must not include absolute local paths unless clearly labeled diagnostic evidence
- Reports must never include secrets
- Example artifacts are optional, not default
- Large example artifacts belong in CI artifacts or `validation/local_only/`, not committed roots
- `validation/local_only/` should generally remain uncommitted
- `validation/releases/` is reserved for intentional release evidence
- Historical reports should not be regenerated unless their semantics changed

Preferred layout:
- `validation/p6k_<phase>_<name>_report.json`
- `validation/releases/<release_or_milestone>/`
- `validation/local_only/`
- `validation/archive/` only after an explicit lifecycle task

Do not create new bulky root-level validation trees without explicit ARCH approval.

## Tool Policy
- Audit tools use `tools/p6k_<phase>_<name>_audit.py`
- Audit tools must be deterministic
- Audit tools must support `--json`
- Audit tools must support `--out`
- Audit tools must not write unless `--out` is supplied
- Audit tools must not generate bulky artifacts unless `--out-dir` is explicitly supplied
- Audit tools must not require network or live services
- Audit tools must not require external reference repos unless the phase says so
- Audit tool tests should verify compact schema and key booleans, not huge brittle outputs

## Prompt Policy
Future P6K prompts should state:
- phase tier
- expected changed files
- forbidden broad refactors
- whether a compact report is required
- whether example artifacts are forbidden by default
- exact validation commands
- compact return format
- whether external reference repos are optional
- whether live dependencies, installs, Docker, or cloud runtime are forbidden

Boundary-defining phases should usually run as single tasks. Small follow-up tasks may be batched
only after the boundary already exists and ownership is stable.

## Boundary Task Batching Policy
Boundary-defining tasks should usually stay separate:
- model provider boundary
- source connector boundary
- live destination boundary
- OCR worker boundary
- `it-stream` vector bridge boundary
- artifact registry boundary
- workflow runner boundary

Once a boundary exists, small internal follow-ups may be batched if they do not change ownership,
runtime assumptions, install requirements, or live-service expectations.

Tasks requiring local installs, model downloads, live services, Docker, credentials, or cloud
runtime must remain separate opt-in phases.

## What Not To Commit
- bulky example artifact trees by default
- `validation/local_only/` evidence
- regenerated historical reports without semantic need
- absolute machine-local diagnostic dumps
- long transcript-style result files unless explicitly requested

## Relationship To ARCH1
ARCH1 defined package ownership, naming conventions, and lifecycle vocabulary.
ARCH6 applies a process budget on top of that map so future P6K tasks keep outputs compact and
avoid recreating the same architecture debt in `tools/`, `validation/`, and `docs/`.

## Tier Examples
- Tier 0: roadmap note, boundary discussion, prompt design
- Tier 1: one contract file, one mapper, one audit tool
- Tier 2: source-to-pipeline integration or workflow runner extension
- Tier 3: EPIC closeout or release gate
- Tier 4: live provider, live vector DB, Docker OCR, or cloud runtime validation
