# AGENTS.md

This repository is a strict contract-first Python monorepo for Zephyr, a data logistics and
preprocessing platform.

## Kernel-P route and current state

The active roadmap is the `Kernel-P-Phase` route under `docs/Idel_kernel`:

- `Kernel-P-Phase1` is accepted complete for the local runtime spine.
- `Kernel-P-Phase2` is accepted complete for the bounded UNS representative flow.
- `Kernel-P-Phase3` is accepted complete for the bounded IT representative flow.
- `Kernel-P-Phase4` is accepted complete for the bounded local/operator ingest runtime.
- `Kernel-P-Phase5` is accepted complete for the bounded document-intelligence
  candidate/evidence runtime.
- `Kernel-P-Phase6` is active. Its master plan is under `docs/Idel_kernel/04`; only checked-in gate
  records establish acceptance. Phase6 completion and production readiness are not claimed.

Short forms such as `P4-G06` are gate identifiers inside the Kernel-P route. They do not create a
separate plain `P1` / `P2` / `P3` / `P4` route. There is no accepted `Kernel-P-Phase4.5`; do not
invent or resume one unless a future checked-in Kernel-P gate explicitly creates it.

Phase routes, accepted gate status, closeout history, and gate-specific rationale belong in
`docs/Idel_kernel`, not in this repository constitution. Accepted history does not override current
source behavior: accepted claims remain subject to current-source revalidation and anti-drift
tests.

## Instruction and truth precedence

Use this precedence when instructions or evidence conflict:

1. Current task instructions from the user.
2. This file and the applicable package-level `AGENTS.md`.
3. Existing code and typed contracts.
4. Focused tests that exercise the behavior.
5. `docs/Idel_kernel` for Kernel-P route, gate, review, closeout, or phase-boundary status.
6. Other documentation for intent and context.

A package file may narrow these rules for its subtree, but it must not silently weaken security,
ownership, visibility, supported-subset, or accepted-history requirements. Never treat stale docs
as implementation truth over code and contracts, and never use stale agent wording to override an
accepted Kernel-P record.

## Branch and delivery model

- Active development happens on `master`.
- Promotion to `main` happens only after the applicable phase is complete.
- Do not assume `main` contains the latest development state.
- Do not rewrite history, rename branches, or change release flow unless explicitly asked.

## Repository ownership

Main packages:

- `packages/zephyr-core`: stable cross-package contracts, versioning, run context, and error
  vocabulary.
- `packages/uns-stream`: document-native acquisition, partitioning, normalization, document
  intelligence, and UNS-local evidence.
- `packages/it-stream`: structured record transport, source protocol handling, cursor/checkpoint,
  resume, and IT-local evidence.
- `packages/zephyr-ingest`: flow-agnostic orchestration, task/runtime ownership, queue/lock,
  delivery, replay/DLQ, and operator/observability surfaces.
- `packages/zephyr-api`: service layer; it is not a public-support claim unless a task explicitly
  establishes one.

Other important paths:

- `docs/Idel_kernel`: Kernel-P roadmap and checked-in gate records.
- `tests` and package-local test directories: anti-drift and acceptance evidence.
- `uv.lock`: generated dependency state; change it only when dependency work is explicitly in
  scope.

`zephyr-core` owns only contracts proven stable across packages. Runtime mechanics remain in their
owning package. The primary shared execution chain is `TaskV1 -> FlowProcessor -> Delivery`.
`uns-stream` and `it-stream` are independent real flow implementations behind that shared ingest
spine; do not create a third orchestration path to avoid an existing boundary.

## Flow and connector boundaries

Place document/file/content acquisition that immediately enters partitioning or document
normalization in `uns-stream`. Place structured record transport with protocol, cursor, checkpoint,
resume, or source-state semantics in `it-stream`. Do not classify connectors by vendor similarity
or force them into both flows for symmetry.

Both flows must:

- enter shared orchestration through `zephyr-ingest`;
- expose Zephyr-owned typed artifacts at cross-package boundaries;
- preserve task/run/source/provenance facts needed for replay and inspection;
- keep source-native response objects, debug payloads, and flow-local state local unless a stable
  contract explicitly promotes them.

For connector changes, test and review only the dimensions affected by the patch. Across the life
of a supported connector, the following dimensions must remain covered:

- config must enter through Zephyr-owned typed/spec surfaces rather than loose cross-package dicts;
- task identity may use only stable work-defining inputs, never transient auth/session values;
- provenance must preserve selection and progress facts needed to explain and replay the read;
- retryable and non-retryable failures must remain explicit;
- metrics and inspection must use existing ingest operator surfaces rather than a parallel path;
- focused tests cover each changed dimension among config validation, identity stability, artifact
  ownership, provenance, failure classification, and flow-local selection/progress rules. A patch
  that does not affect a dimension need not recreate its complete test matrix.

Source-specific protocol handling, partition rules, cursor encoding, checkpoint continuation, and
provider adaptation stay in the owning flow until more than one real flow proves a wider contract.

Flow-local source connectors live in their owning package:

- `packages/uns-stream/src/uns_stream/sources/`
- `packages/it-stream/src/it_stream/sources/`

Keep only genuinely shared source-entry and orchestration-facing source logic in
`packages/zephyr-ingest/src/zephyr_ingest/sources/`.

## Supported-subset and claim discipline

Current supported connector/destination subsets and preserved local representative inputs are
listed in the package-level `AGENTS.md` files. Those matrices define governance scope; code and
focused tests define actual behavior. Update the applicable package matrix and its anti-drift
evidence in the same change when support changes.

The prose matrices are concise governance summaries, not an independent implementation registry.
Where a machine-readable registry exists, tests should reconcile the summary against it. Do not add
another prose matrix or gate record when an existing registry/test can enforce the same fact.

Do not infer support from module existence, importability, one fixture, implementation similarity,
vendor-family overlap, or an accepted historical record alone. A connector or capability is either
explicitly supported in a bounded subset or outside current support. Baseline and later-added
connectors must meet the same authenticity standard when a gate covers them.

Unless an explicit gate establishes otherwise, current support does not include:

- CDC/changefeed/oplog or other unproven progress families;
- consumer-group, multi-partition, distributed lease, or worker-fleet ownership;
- long-lived sync, webhook-owned delta state, workspace mirroring, or app-owned replication;
- destination-owned async jobs, bulk manifests, transaction/partial-commit coordination, or replay
  that bypasses Zephyr DLQ/replay ownership;
- broad connector-family, parser-quality, OCR/VLM/provider, vector-platform, public API, or
  production-readiness claims.

Enterprise-managed capability layers remain outside current support unless an explicit Kernel-P
gate adds architecture, implementation, tests, and a bounded support statement.

## Security, visibility, and runtime assets

- Secrets, credentials, authorization data, cookies, private keys, and transient sessions must not
  enter stable identity, public metadata, committed fixtures, logs, manifests, or evidence.
- Preserve explicit `public`, `operator`, `internal`, and `evidence` visibility boundaries. Raw
  backend/provider/parser details and absolute local paths are not public data.
- Public projections must be deliberately constructed; internal or evidence payloads do not become
  public schemas by reuse.
- Hashes, source refs, artifact refs, run refs, and workflow refs must bind to the actual emitted
  assets they claim to describe.
- Failure paths must not report false success. Tampered, malformed, incompatible, unsupported, and
  blocked states remain distinguishable where the owning contract defines them.

The repository is the control plane for code, tests, bounded fixtures, scripts, registries, truth
matrices, and example templates. Real models, corpora, secrets, live-service state, compose
overrides, logs, and large runtime data belong in a task-authorized external runtime plane. Do not
default them to the repository root. Templates in the repository are bootstrap inputs, not proof of
a real runtime.

## Engineering invariants

- Python >= 3.12.
- The uv workspace is authoritative.
- Pyright strict, mypy, and Ruff must remain green for their applicable surfaces.
- Avoid `Any`, broad `type: ignore`, silent coercion, or weakened validation.
- Prefer narrow typed helpers, `Protocol`, `TypedDict`, frozen dataclasses where appropriate,
  explicit field names, narrow unions, and explicit error semantics.
- Preserve backward-compatible stable shapes unless schema/version work is authorized.
- Keep dependencies light and ownership-local; do not move runtime mechanics into
  `zephyr-core` for convenience.

Before changing a stable contract, identify all importers and shape-sensitive tests. Prefer
additive/versioned migration. A breaking change requires an explicit versioning and compatibility
story plus anti-drift evidence.

## Read and change discipline

Use the minimum high-signal read set:

1. this file and the applicable package `AGENTS.md`;
2. `pyproject.toml`, `Makefile`, and exact task files when relevant;
3. direct dependencies and focused tests;
4. broader docs/tests only when the task or an observed failure requires them.

Use targeted search before broad scanning. Do not read `uv.lock`, all docs, or all tests by default.

Before editing, state the intended files and invariants. During editing, keep diffs local, avoid
opportunistic cleanup and formatting churn, and do not silently move ownership across packages.
After editing, state what changed, what intentionally did not change, validation performed, and any
real remaining boundary.

## Gate proportionality and review cadence

Kernel-P-Phase6 tasks whose gate id starts with `Kernel-P-Phase6-P6-Q` also follow
`docs/Idel_kernel/04/03_PHASE6_Q_WORKSTREAM_EXECUTION_POLICY.md`. That policy is scoped only to
the Phase6 Q quality workstream; it does not govern `P6-G*`, `P6-R*`, `P6-OPS*`, security,
external-authorization, or release-closure work except where a task explicitly opts in.

Use risk-proportional gates:

- `L0`: scan, planning, or record-only decision; targeted preflight, scope, and document/diff
  validation. A standalone record is optional unless the task establishes a durable roadmap or
  architecture decision.
- `L1`: narrow fix with no stable contract, security, or authority change; focused tests and
  affected static checks. It does not require a separate review or acceptance record by default.
- `L2`: ordinary behavior implementation; focused tests, affected package regression, and one
  source review within the parent task. The review need not be a separate gate.
- `L3`: stable cross-package/public/versioned contract, persisted artifact schema, security
  boundary, external asset authorization, or benchmark authority; closed validation,
  negative/tamper evidence, and independent review. Package-internal helpers and non-public local
  types remain `L1` or `L2` unless their actual blast radius meets this definition.
- `L4`: runtime integration, quality qualification, or release closure; real runtime,
  determinism/failure evidence, broad regression, and environment evidence.

The complete Phase6 implementation template is for `L3` and `L4`, not every repair. A hotfix is
normally repair history under its parent. Create a separate hotfix record only when it changes a
stable contract, accepted claim, external authorization, security or architecture boundary, or an
independently releasable evidence asset.

Do not create a scan, planning, revalidation, or boundary gate solely to reconstruct context that is
already unambiguous in current code, tests, and accepted records. Perform that targeted read inside
the parent task. A new gate must correspond to a new durable decision, implementation boundary,
external authorization, quality promotion, or release claim.

Perform one independent source review after the parent reaches a clean review candidate. It may be
performed within the parent gate and does not require its own record unless the risk definition
above requires durable evidence. Do not restart a full review lifecycle for every small repair.
Three consecutive findings at the same boundary require root-cause analysis or a boundary-refactor
decision before another local patch. Accept the parent once, with its repair chain recorded;
documentation cannot hide review findings.

## Validation expectations

Validation must match the task risk and changed surface:

- during implementation: focused behavior tests and direct static checks;
- before parent review: affected package regression;
- before acceptance: related work-group regression;
- at major gate, merge, revalidation, or release boundaries: full ordinary suite and any explicitly
  required external/environment matrix.

`make test` retains full ordinary non-live suite meaning. Use distinct focused/package targets or
explicit `uv run --locked --no-sync pytest ...` commands during development; do not relabel a narrow
run as full validation. Live, GPU, corpus, recovery-drill, and cross-platform evidence require their
authorized environment and must not be silently converted to skips.

`pyproject.toml` is the SSOT for pytest runtime options. The configured repository basetemp is
`.pytest_tmp_artifacts`; do not invent ad-hoc repository-root temp paths when it applies.

Expected quality tools include `make tidy`, `make check`, `make test`, and relevant locked `uv`
commands, but run the subset required by the current risk level rather than repeatedly running the
entire suite for every hotfix. Report commands not run and the reason.

## Communication

For non-trivial implementation work, communicate the minimal read set, intended patch, preserved
invariants, implementation result, and validation. Keep findings severity ordered in reviews. Do
not replace source evidence with roadmap narrative or claim completion from records alone.
