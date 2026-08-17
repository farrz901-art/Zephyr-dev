# Kernel-P-Phase6 P6-Q01 CC-OCR-V2 Quarantine Acquisition 01

---
goal_id: Kernel-P-Phase6-P6-Q01-CCOCRV2-QUARANTINE-ACQUISITION01
phase: Kernel-P-Phase6
name: CC-OCR-V2 Full Pinned Snapshot Internal Quarantine Acquisition
mode: Dataset_Acquisition_Implementation_Gate
status: implemented_pending_review
baseline_sha: a11177ef99057fad6f4315b15311fe345271ef62
accepted_sha: pending_review
latest_refactor: Kernel-P-Phase6-P6-Q01-CCOCRV2-RECOVERY-TRANSACTION-REFACTOR01
latest_refactor_baseline_sha: fb90ca9bdc8489699eede7ee5d3ed1ded4b9efee
latest_refactor_implementation_sha: 5041d79de03008f6322e2cdcc31401ac651cd70d
latest_refactor_hotfix: Kernel-P-Phase6-P6-Q01-CCOCRV2-RECOVERY-TRANSACTION-REFACTOR01-HF01
latest_refactor_hotfix_baseline_sha: e791859a373ef78644ea99fa60c6fa938bfd9a7e
latest_refactor_hotfix_implementation_sha: ce57b29afbf28bec4b9329bc0d4cb3f270d284f9
record_only: false
---

## Scope

This gate acquires the complete immutable Hugging Face snapshot pinned by the accepted CC-OCR-V2
terms selector. Acquisition is limited to internal quality evaluation in an external quarantine
plane. It does not resolve per-asset rights, authorize redistribution, assign evaluation roles,
grant benchmark or release authority, execute a provider, or promote provider quality.

The historical generic acquisition assertion remains fail-closed for public, redistributable, and
authority-bearing acquisition. HF01 adds a sealed, repository-controlled amendment for only the
complete pinned revision in the internal external-drive quarantine plane. Callers cannot create
that authorization from acknowledgement booleans.

```yaml
authorization_amendment:
  path: benchmarks/registry/kernel_p_phase6_ccocrv2_quarantine_policy.json
  evidence_sha256: 9e486f5cb0a6bb423cc3efe91f11760a63f52cf22165f6fdd6b9e7acf3834b69
  internal_quarantine_acquisition_authorized: true
  public_or_redistributable_acquisition_authorized: false
  benchmark_authority_authorized: false
  release_authority_authorized: false
```

## Pinned Source And Full-Snapshot Boundary

```yaml
repository_id: Eioss/CC-OCR-V2
repository_type: dataset
revision_sha: f80226d958d748daa0bf805ed6f69c2d41823e80
download_scope: complete_revision
allow_patterns: absent
ignore_patterns: absent
file_count: 21307
size_bytes: 5189952242
canonical_inventory_sha256: debc65e57ca9f6d06092f74c380f1627ffb8e9ce8767b520b8f7f654acdc9a16
```

The canonical inventory binds sorted path, size, Git blob identity, and LFS SHA256 identity for
every file. Non-LFS files are verified using the Git blob object hash; LFS files are verified by
hashing the materialized bytes against the pinned LFS SHA256.

## Storage And Evidence Boundary

```yaml
runtime_plane: external_D_drive_quarantine
corpus_directory: corpus
evidence_directory: evidence
repository_data_files: none
repository_receipt_contains_absolute_path: false
huggingface_cache_drive: D
huggingface_cache_root: D:/Zephyr_Runtime-P/cache/huggingface/ccocrv2/f80226d958d748daa0bf805ed6f69c2d41823e80
```

The external evidence plane contains the canonical source inventory and acquisition receipt. The
checked-in receipt contains only the pinned repository/revision, aggregate counts, inventory hash,
and explicit non-authority facts. It contains no corpus bytes, filenames, ground truth, local
absolute path, signed URL, token, credential, or provider output.

HF01 removes arbitrary layouts from the production acquisition and verification entrypoints. The
production path must equal the sealed D-drive quarantine root. The default downloader also requires
`HF_HOME` and `HF_XET_CACHE` to resolve to the sealed external cache plane and performs a combined
corpus/cache free-space preflight. Temporary layouts remain available only through an explicitly
named test seam in `zephyr_ingest.testing`.

## Fail-Closed Runtime Observation

The first complete transfer reached `21307/21307`, but local tree reconciliation found one missing
recognition answer and zero unexpected files. The acquisition stopped before promotion and retained
the resumable staging corpus. A second full-snapshot reconciliation repaired the missing object,
then repeated complete tree and file-identity verification before promoting corpus and evidence
directories through the HF01 recovery protocol.

```yaml
first_attempt:
  remote_files_fetched: 21307
  local_files_observed: 21306
  missing_files: 1
  extra_files: 0
  promoted: false
repair_attempt:
  mode: resumable_full_snapshot_reconciliation
  verified_files: 21307
  verified_bytes: 5189952242
  huggingface_local_dir_metadata_files_removed: 42615
  huggingface_local_dir_metadata_size_removed: approximately_2.27_MiB
  promoted: true
```

HF01 writes a promotion-state marker before switching either directory. An evidence promotion
failure rolls the corpus back and removes invocation-owned staging evidence so a resumable retry can
re-enter cleanly. If both promotion and rollback fail, both exceptions are retained as the cause,
the marker remains inspectable, and subsequent acquisition is blocked pending operator recovery.

## Acceptance Boundary

```yaml
full_pinned_snapshot_acquired: true
complete_path_set_verified: true
git_blob_and_lfs_identity_verified: true
offline_revalidation_available: true
dataset_asset_rights_status: unresolved_internal_evaluation_only
artifact_redistribution_authorized: false
benchmark_authority_authorized: false
release_authority_authorized: false
source_grouping_status: unresolved
provider_executed: false
provider_quality_promotion_authorized: false
sealed_internal_quarantine_amendment_required: true
arbitrary_runtime_root_allowed: false
external_huggingface_cache_required: true
promotion_failure_recovery_tested: true
```

## Nonclaims

- per-asset rights resolved;
- redistribution authorized;
- source-document grouping resolved;
- evaluation roles assigned;
- sealed holdout established;
- Chinese, English, numeric-dense, or mixed-language slice authority granted;
- benchmark or release authority granted;
- provider quality proven or promoted;
- Kernel-P-Phase6 complete;
- production readiness.

## HF01 Validation

- selector and quarantine acquisition focused tests: `28 passed, 1 skipped`;
- authorization seal tamper and production-root escape tests: PASS;
- D-drive Hugging Face cache-plane rejection test: PASS;
- evidence-promotion rollback, clean re-entry, rollback-failure preservation, and interrupted-state
  rejection tests: PASS;
- focused Ruff and Ruff format: PASS;
- focused Pyright strict: PASS;
- focused mypy: PASS;
- `zephyr-ingest[ccocrv2-acquisition]` explicitly owns `huggingface-hub>=1.6.0,<2` and the locked
  workspace metadata is updated;
- actual D-drive offline verification: PASS for `21,307` files, `5,189,952,242` bytes, revision
  `f80226d958d748daa0bf805ed6f69c2d41823e80`, and inventory
  `debc65e57ca9f6d06092f74c380f1627ffb8e9ce8767b520b8f7f654acdc9a16`;
- canonical OCR slice authority: `65 passed, 1 skipped`; reconciliation: `11 passed`;
- clean-HEAD benchmark authority: `76 passed`;
- repository `make check`: Ruff, formatting, Pyright, mypy over 947 source files, and tool
  compilation PASS; only the pre-existing MIG01 reference-count debt remains, expected 742 versus
  actual 743;
- clean-HEAD `make test`: `8,843 passed, 37 skipped, 4 failed`; all four failures are pre-existing
  repository debts: three MIG01 assertions at expected 742 versus actual 743, and one CI lean-install
  assertion at expected 5 versus actual 6;
- implementation commit hooks: PASS.

## HF02 Cache And Promotion Recovery Hardening

HF02 closes the independent HF01 review findings without changing the quarantine authority scope.
The downloader now validates both the authorized `HF_HOME`/`HF_XET_CACHE` environment and the
effective `huggingface_hub.constants` values after import. It passes the sealed D-drive hub cache
path explicitly to `snapshot_download`. A process that loaded `huggingface_hub` against another
cache plane before authorization fails closed instead of silently retaining that cache.

Promotion recovery is now an explicit operation. It accepts only three exact, link-checked
topologies under the sealed production root:

- untouched promoted roots plus complete staging roots: discard invocation-owned staging evidence
  and retain corpus staging for retry;
- promoted corpus plus staging evidence: atomically roll the corpus back to staging, discard
  invocation-owned staging evidence, and retain retryable corpus bytes;
- promoted corpus and evidence with no staging roots: revalidate the complete inventory, every
  corpus object, and the local acquisition receipt before removing a stale state marker.

Any other topology remains blocked for manual inspection. The production recovery entrypoint has no
layout parameter and therefore cannot recover an arbitrary runtime root.

## HF02 Validation

- implementation commit: `50dd5da189d5f8b9d5cad4296e38545fdc8c6bc9`;
- selector and quarantine acquisition focused tests: `31 passed, 1 skipped`;
- preloaded wrong effective Hugging Face cache rejection and explicit D-drive `cache_dir`: PASS;
- corpus-promotion failure recovery, failed rollback recovery, retry re-entry, and validated
  completed-promotion marker cleanup: PASS;
- canonical OCR slice/scan/reconciliation regression: `83 passed, 2 skipped`;
- focused Ruff and Ruff format: PASS;
- focused Pyright strict: PASS;
- focused mypy: PASS;
- actual D-drive offline verification: PASS for `21,307` files, `5,189,952,242` bytes, revision
  `f80226d958d748daa0bf805ed6f69c2d41823e80`, and inventory
  `debc65e57ca9f6d06092f74c380f1627ffb8e9ce8767b520b8f7f654acdc9a16`;
- benchmark-authority rerun: NOT COMPLETED; the isolated-worktree run could not use the clean
  editable source under `python -I`, and the main-worktree host-temp rerun exceeded 300 seconds
  without an assertion result. No HF02 benchmark-authority PASS is claimed;
- implementation commit hooks: PASS.

## HF03 Closed Production Entry And Recovery State Contract

HF03 closes the independent HF02 review blockers. The production acquisition entrypoint is now
parameterless and binds the accepted inventory loader and downloader internally. The downloader is
no longer exported, and its production path rejects every target except the sealed quarantine
staging corpus root. Dependency injection and arbitrary temporary targets remain available only
through explicitly named, non-exported test seams.

Promotion recovery now parses bounded marker JSON with duplicate-key rejection and requires the
exact gate, revision, key set, and one of the two protocol states. A partial marker is accepted only
for the initial `prepared` write or as the valid `prepared` to `corpus_promoted` transition pair.
Before mutation, every corpus/evidence/staging path must be absent or a plain non-link directory,
and every marker must be a single-link regular file. State/topology mismatches, malformed or linked
markers, regular-file directory substitutions, and ambiguous transitions fail without deleting or
moving recovery evidence.

## HF03 Validation

- implementation commit: `a571573ab1f4dfd508ce417c37523985e6b069c8`;
- selector, acquisition, and canonical OCR slice/scan/reconciliation tests:
  `126 passed, 4 skipped`;
- malformed, duplicate-key, wrong-gate, wrong-revision, unknown-state, and extra-key marker
  rejection: PASS;
- regular-file staging substitution, linked/hard-linked marker, state/topology mismatch, valid
  initial partial marker, retry re-entry, and completed-promotion verification: PASS;
- production acquire signature closure, removed downloader export, and arbitrary target rejection:
  PASS;
- focused Ruff, Ruff format, Pyright strict, and mypy: PASS;
- clean-runtime-HEAD `make test`: `8,858 passed, 38 skipped, 4 failed`; the four failures are the
  already recorded three MIG01 assertions at expected `742` versus actual `743` and the CI lean
  install assertion at expected `5` versus actual `6`;
- `make check`: all formatting, Ruff, Pyright, mypy, and tool compilation stages PASS before the
  same recorded MIG01 `742` versus `743` inventory debt;
- implementation commit hooks: PASS.

## HF04 Marker-Origin And Topology Matrix

HF04 closes the independent HF03 review blocker by preserving marker provenance through recovery.
Recovery evidence now distinguishes a completed main marker, an initial partial marker, and the
valid `prepared` main plus `corpus_promoted` partial transition pair. The recovery state machine
uses the following closed matrix before any filesystem mutation:

- `partial_only/prepared` is valid only while both corpus and evidence remain in staging;
- `main_only/prepared` is valid before corpus promotion or immediately after corpus promotion;
- `transition_pair/corpus_promoted` is valid only after corpus promotion and before evidence
  promotion;
- `main_only/corpus_promoted` is valid after corpus promotion or after both promoted artifacts are
  present and fully revalidated.

All other marker-origin/state/topology combinations are rejected without moving corpus, deleting
staging evidence, or clearing markers. In particular, partial-only `prepared` evidence can no
longer authorize rollback of an already promoted corpus, and an incomplete transition pair cannot
be treated as a completed promotion.

## HF04 Validation

- implementation commit: `579939441c76081fdff7a2f31a4e3768aa3f88c0`;
- selector, acquisition, and canonical OCR slice/scan/reconciliation tests:
  `133 passed, 4 skipped`;
- every allowed marker-origin/topology family has focused behavior proof, including the valid
  initial partial, main prepared, transition-pair, and completed main-marker paths;
- impossible partial-only/promoted, partial-only/complete, transition-pair/initial,
  transition-pair/complete, main-corpus-promoted/initial, and state/topology mismatch paths reject
  before mutation: PASS;
- focused Ruff, Ruff format, Pyright strict, and mypy: PASS;
- clean-runtime-HEAD `make test`: `8,865 passed, 38 skipped, 4 failed`; the four failures remain the
  recorded three MIG01 assertions at expected `742` versus actual `743` and the CI lean-install
  assertion at expected `5` versus actual `6`;
- `make check`: all formatting, Ruff, Pyright, mypy, and tool compilation stages PASS before the
  same recorded MIG01 `742` versus `743` inventory debt;
- implementation commit hooks: PASS.

## HF05 Lexical Marker Entry Hardening

HF05 closes the independent HF04 review finding that `Path.exists()` follows links and therefore
reports a dangling symlink as absent. A single `lstat()`-based lexical-entry helper now governs
promotion-marker existence checks. Acquisition preflight, atomic marker partial creation,
recovery-state detection, marker cleanup, and plain-directory inspection therefore recognize a
directory entry independently of whether its link target exists.

Dangling main or partial markers now block acquisition before inventory loading or download.
Atomic writes reject a dangling partial with the acquisition domain error rather than reaching a
late raw `FileExistsError`. Recovery rejects dangling markers before mutating staging artifacts,
and cleanup refuses to unlink any marker that is not a single-link regular file. The accepted
marker-origin/state/topology matrix and production acquisition API remain unchanged.

## HF05 Validation

- implementation commit: `250118348e3bbeee85799da0ca01c1c9cf500a51`;
- focused quarantine acquisition tests: `36 passed, 8 skipped`;
- selector, acquisition, and canonical OCR slice/scan/reconciliation tests:
  `133 passed, 10 skipped`;
- dangling main/partial acquisition preflight, dangling atomic partial, dangling recovery marker,
  and dangling main/partial cleanup cases are present; all six are skipped on this Windows host
  because unprivileged symlink creation is unavailable and remain executable on a symlink-capable
  CI host;
- focused Ruff, Ruff format, Pyright strict, mypy, and HF05-only diff check: PASS;
- clean-runtime-HEAD `make test`: `8,865 passed, 44 skipped, 4 failed`; the four failures remain
  the recorded three MIG01 assertions at expected `742` versus actual `743` and the CI lean-install
  assertion at expected `5` versus actual `6`;
- `make check`: all formatting, Ruff, Pyright, mypy, and tool compilation stages PASS before the
  same recorded MIG01 `742` versus `743` inventory debt;
- implementation commit hooks: PASS.

## HF06 Closed Marker Cleanup Lifecycle

HF06 closes the independent HF05 review findings by removing both direct `state_path.unlink()`
calls from normal promotion. Successful promotion, evidence-promotion rollback, and operator
recovery now use the same marker cleanup discipline and bind cleanup to the exact expected marker
origin and state. A hard-linked, linked, missing, extra, or state-drifted marker therefore blocks
cleanup instead of allowing the acquisition or rollback path to report a clean result.

Cleanup is now explicitly two-phase. It first validates every existing main and partial marker as
a single-link regular file and only then starts unlinking. An invalid second marker can no longer
cause the valid first marker to be deleted before the error is reported. The rollback path also
validates the expected `main_only/corpus_promoted` evidence before moving the promoted corpus back
or deleting staging evidence, and revalidates it immediately before cleanup.

## HF06 Validation

- implementation commit: `6ea822f77067825300ee5923f7768f27af0102eb`;
- focused quarantine acquisition tests: `39 passed, 8 skipped`;
- selector, acquisition, and canonical OCR slice/scan/reconciliation tests:
  `136 passed, 10 skipped`;
- normal-success hard-link injection rejects without deleting either marker link: PASS;
- evidence-promotion rollback hard-link injection rejects before moving corpus or deleting staging
  evidence: PASS;
- valid main plus invalid partial cleanup rejects while preserving both entries: PASS;
- focused Ruff, Ruff format, Pyright strict, mypy, and HF06-only diff check: PASS;
- clean-runtime-HEAD `make test`: `8,868 passed, 44 skipped, 4 failed`; the four failures remain
  the recorded three MIG01 assertions at expected `742` versus actual `743` and the CI lean-install
  assertion at expected `5` versus actual `6`;
- `make check`: all formatting, Ruff, Pyright, mypy, and tool compilation stages PASS before the
  same recorded MIG01 `742` versus `743` inventory debt;
- implementation commit hooks: PASS.

## HF07 Recovery Move Compensation

HF07 closes the independent HF06 review finding in the `corpus_promoted` recovery path. After the
corpus is moved back to staging, recovery now immediately revalidates the exact marker origin and
state before deleting staging evidence. If marker evidence changed during the move, recovery
compensates by moving the corpus back to its original promoted location and leaves staging evidence
untouched. The rejected attempt therefore preserves the original recoverable topology.

If compensating corpus restoration also fails, the domain error retains both the marker-validation
failure and filesystem restore failure in an `ExceptionGroup`. This path still preserves staging
evidence and reports operator recovery rather than false success. Once an injected extra hard-link
is removed after a successful compensation, the same recovery entrypoint can run again and reach
`retry_ready` without manual topology reconstruction.

## HF07 Validation

- implementation commit: `9c9472a9fa884cdbf7b0e1a3183c6ccffb2cea70`;
- focused quarantine acquisition tests: `41 passed, 8 skipped`;
- selector, acquisition, and canonical OCR slice/scan/reconciliation tests:
  `138 passed, 10 skipped`;
- post-move hard-link injection restores corpus, preserves staging evidence, and retains marker
  evidence: PASS;
- removing the injected hard-link permits a second recovery to return `retry_ready`: PASS;
- compensating restore failure preserves both root causes and staging evidence: PASS;
- focused Ruff, Ruff format, Pyright strict, mypy, and HF07-only diff check: PASS;
- clean-runtime-HEAD `make test`: `8,870 passed, 44 skipped, 4 failed`; the four failures remain
  the recorded three MIG01 assertions at expected `742` versus actual `743` and the CI lean-install
  assertion at expected `5` versus actual `6`;
- `make check`: all formatting, Ruff, Pyright, mypy, and tool compilation stages PASS before the
  same recorded MIG01 `742` versus `743` inventory debt;
- implementation commit hooks: PASS.

## Recovery Transaction Refactor 01

The recovery protocol is no longer a sequence of marker checks around destructive operations. It
is a versioned transaction contract with a single-writer operating-system lock, fsynced operation
intent before atomic journal replacement, a closed state-transition graph, and a closed filesystem-
topology matrix. Production writes use `kernel_p_phase6_ccocrv2_recovery_transaction_v2`; the
legacy `prepared` and `corpus_promoted` markers remain accepted only as validated migration inputs
and are atomically converted before recovery mutates acquisition data.

Only four stable topologies are accepted: `staging_ready`, `corpus_promoted`,
`promotion_complete`, and `retry_ready`. Corpus promotion, evidence promotion, corpus restoration,
staging-evidence cleanup, journal normalization, and journal cleanup reconcile the observed state
after an operation reports failure. An operation that completed and then raised therefore cannot
be mistaken for an operation that did not run. Invalid state/topology pairs and every other one of
the sixteen directory-presence combinations fail closed before additional mutation.

Rollback records `rollback_pending`, `corpus_restore_pending`, and
`evidence_cleanup_pending` before the corresponding destructive operations. If journal evidence is
changed after corpus restoration, recovery stops with the corpus in staging and evidence still
present; once the external evidence violation is removed, the persisted intent resumes cleanup to
`retry_ready`. It no longer performs HF07's unjournaled compensating move back to the promoted
location.

## Recovery Transaction Refactor 01 Validation

- implementation commit: `5041d79de03008f6322e2cdcc31401ac651cd70d`;
- focused transaction and quarantine acquisition tests: `49 passed, 8 skipped`;
- selector, transaction, acquisition, canonical OCR slice, scan authority, and reconciliation
  tests: `146 passed, 10 skipped`;
- all sixteen directory-presence combinations are classified, with exactly four accepted stable
  topologies: PASS;
- same-root second-writer rejection and lock release/re-entry: PASS;
- corpus promotion, evidence promotion, corpus restore, evidence cleanup, journal normalization,
  and journal cleanup operation-completed-then-raised cases: PASS;
- malformed, linked, hard-linked, mixed legacy/v2, invalid-transition, and incompatible-topology
  evidence remains fail-closed: PASS;
- focused Ruff, Ruff format, Pyright strict, mypy, and gate-only diff check: PASS;
- clean-runtime-HEAD `make test`: `8,878 passed, 44 skipped, 4 failed`; the four failures remain
  the recorded three MIG01 assertions at expected `742` versus actual `743` and the CI lean-install
  assertion at expected `5` versus actual `6`;
- `make check`: formatting over 948 files, Ruff, Pyright, mypy over 949 source files, and tool
  compilation PASS before the same recorded MIG01 `742` versus `743` inventory debt;
- implementation commit hooks: PASS.

## Recovery Transaction Refactor 01 HF01

HF01 closes the independent source-review blocker in the v2 completed-transaction path. A stale
`complete` journal is no longer sufficient evidence for cleanup by itself. Recovery revalidates the
promoted corpus inventory, every selected corpus object identity, the source inventory evidence,
and the acquisition receipt before removing the journal. Corpus or evidence drift therefore leaves
the journal inspectable and fails recovery instead of returning `promoted_complete`.

The exact transition graph and complete state/topology compatibility matrix are frozen by focused
tests. The single-writer contract now includes a real second-process test: the child process is
rejected while the parent holds the lock and can acquire it after release. On POSIX, atomic journal
replacement is followed by parent-directory `fsync`; the file payload is fsynced on every platform.
Windows process-interruption recovery remains proven, but host power-loss transactional durability
is explicitly not claimed.

## Recovery Transaction Refactor 01 HF01 Validation

- baseline: `e791859a373ef78644ea99fa60c6fa938bfd9a7e`;
- implementation commit: `ce57b29afbf28bec4b9329bc0d4cb3f270d284f9`;
- focused transaction and quarantine acquisition tests: `55 passed, 9 skipped`;
- selector, transaction, acquisition, canonical OCR slice, scan authority, and reconciliation
  tests: `152 passed, 11 skipped`;
- valid stale v2 `complete` journal revalidation and cleanup: PASS;
- stale v2 `complete` journal with corpus drift: rejected before cleanup;
- stale v2 `complete` journal with acquisition-receipt drift: rejected before cleanup;
- exact transition graph and complete state/topology matrix anti-drift: PASS;
- cross-process lock exclusion and release/re-entry: PASS on Windows;
- focused Ruff, Ruff format, Pyright strict, mypy, and implementation diff check: PASS;
- clean-runtime-source `make test`: `8,884 passed, 45 skipped, 4 failed`; the four failures remain
  the recorded three MIG01 assertions at expected `742` versus actual `743` and the CI lean-install
  assertion at expected `5` versus actual `6`;
- `make check`: formatting over 948 files, Ruff, Pyright, mypy over 949 source files, and tool
  compilation PASS before the same recorded MIG01 `742` versus `743` inventory debt;
- implementation commit hooks: PASS.

## Next Boundary

An independent Recovery Transaction Refactor 01 HF01 source review must verify that stale v2
`complete` journals cannot clear after corpus or evidence drift, the exact transition/topology
matrices remain closed, cross-process lock exclusion remains effective, and the platform durability
claim stays within the tested process-interruption and POSIX parent-directory-sync boundary. It must
also confirm that the production API, pinned inventory, receipt, authorization, acquisition-only
scope, and nonclaim trust chain remain unchanged.
Only later role-authority and holdout gates may convert eligible CC-OCR-V2 examples into benchmark
authority; this acquisition alone cannot do so.
