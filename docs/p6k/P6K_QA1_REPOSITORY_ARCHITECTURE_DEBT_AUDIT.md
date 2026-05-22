## P6K-QA1 Repository Architecture Debt Audit

QA1 exists because S2.5 fixed one real boundary mistake and exposed a broader question: how much
historical architecture debt remains in the repository before WF3 or later UNS runtime phases add
more moving parts.

QA1 is audit-only. It does not move code, change runtime behavior, alter CI, or change
dependencies. It only scans the repository, classifies findings, and produces a deterministic
report.

Boundary rules used by the audit:

- `zephyr-core`: contracts, schemas, validators, receipts, manifests, diagnostics, registries
- `uns-stream`: UNS runtime implementation such as partitioning and chunking
- `it-stream`: structured record/state/log runtime
- `zephyr-ingest`: orchestration, CLI, runner, delivery glue

Priority meanings:

- `P0`: immediate boundary regression or incorrect runtime claim
- `P1`: should be fixed before the next major implementation phase
- `P2`: maintainability debt that should be scheduled
- `P3`: historical or archival cleanup with low urgency

QA1 positive controls verified:

- the rule-based chunker runtime now lives in `uns-stream`
- the core chunker module is wrapper-only
- `CompiledWorkflowPlanV1.executable` remains `False`
- ordinary CI excludes live P4.5 markers through the standard make targets

QA1 found no `P0` issues in the current codebase snapshot.

Top `P1` findings:

- ordinary CI still installs the root dev group, which pulls `uns-stream[all-docs]` into routine jobs
- `zephyr-ingest` still imports `it_stream.artifacts` directly for flow-local artifact dumping
- `tools/p5_nm_representative_smoke.py` imports helper code from `it_stream.tests` and `uns_stream.tests`
- `tools/_p6k_m0_common.py` still hardcodes workstation-local benchmark roots

Notable `P2` findings:

- duplicated hashing and artifact write helpers exist across `uns-stream`, `it-stream`, and `zephyr-ingest`
- top-level `docs/1.txt` and `docs/phase.txt` are transcript-style residue in the active docs surface
- repo-local pytest cache and basetemp settings increase local ACL residue risk

What QA1 does not change:

- no runtime behavior
- no workflow execution model
- no chunk/embed/stage readiness
- no destination compensation behavior
- no dependency or CI behavior

Recommended next actions:

- plan a `P6K-QA1-FIX0` boundary cleanup slice for the `P1` findings
- normalize active spec and tool examples away from machine-local paths
- inventory duplicated artifact/hash helpers before more runtime phases expand them
- quarantine or archive transcript-style docs and historical validation residue

QA1 should shape the next phases by forcing boundary cleanup before broader runtime-readiness work.
If `P1` items remain open, they should be addressed before WF3 or the next major UNS runtime phase.
