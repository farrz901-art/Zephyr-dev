# Kernel-P-Phase6 P6-Q01 CC-OCR-V2 Quarantine Acquisition 01

---
goal_id: Kernel-P-Phase6-P6-Q01-CCOCRV2-QUARANTINE-ACQUISITION01
phase: Kernel-P-Phase6
name: CC-OCR-V2 Full Pinned Snapshot Internal Quarantine Acquisition
mode: Dataset_Acquisition_Implementation_Gate
status: implemented_pending_review
baseline_sha: a11177ef99057fad6f4315b15311fe345271ef62
accepted_sha: pending_review
latest_hotfix: Kernel-P-Phase6-P6-Q01-CCOCRV2-QUARANTINE-ACQUISITION01-HF02
latest_hotfix_baseline_sha: b7e2310350f504f6b97af6c9d2f5c802c27a7ada
latest_hotfix_implementation_sha: 50dd5da189d5f8b9d5cad4296e38545fdc8c6bc9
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

## Next Boundary

An independent HF02 source review must verify effective Hugging Face cache binding, the explicit
hub cache argument, the promotion topology recovery protocol, complete-state revalidation, and the
unchanged inventory/receipt/nonclaim trust chain.
Only later role-authority and holdout gates may convert eligible CC-OCR-V2 examples into benchmark
authority; this acquisition alone cannot do so.
