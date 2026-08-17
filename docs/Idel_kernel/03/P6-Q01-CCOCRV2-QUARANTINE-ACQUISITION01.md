# Kernel-P-Phase6 P6-Q01 CC-OCR-V2 Quarantine Acquisition 01

---
goal_id: Kernel-P-Phase6-P6-Q01-CCOCRV2-QUARANTINE-ACQUISITION01
phase: Kernel-P-Phase6
name: CC-OCR-V2 Full Pinned Snapshot Internal Quarantine Acquisition
mode: Dataset_Acquisition_Implementation_Gate
status: implemented_pending_review
baseline_sha: a11177ef99057fad6f4315b15311fe345271ef62
accepted_sha: pending_review
record_only: false
---

## Scope

This gate acquires the complete immutable Hugging Face snapshot pinned by the accepted CC-OCR-V2
terms selector. Acquisition is limited to internal quality evaluation in an external quarantine
plane. It does not resolve per-asset rights, authorize redistribution, assign evaluation roles,
grant benchmark or release authority, execute a provider, or promote provider quality.

The historical generic acquisition assertion remains fail-closed. This gate requires an exact,
explicit acknowledgement that asset rights and source-document grouping are unresolved and that
redistribution is prohibited.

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
```

The external evidence plane contains the canonical source inventory and acquisition receipt. The
checked-in receipt contains only the pinned repository/revision, aggregate counts, inventory hash,
and explicit non-authority facts. It contains no corpus bytes, filenames, ground truth, local
absolute path, signed URL, token, credential, or provider output.

## Fail-Closed Runtime Observation

The first complete transfer reached `21307/21307`, but local tree reconciliation found one missing
recognition answer and zero unexpected files. The acquisition stopped before promotion and retained
the resumable staging corpus. A second full-snapshot reconciliation repaired the missing object,
then repeated complete tree and file-identity verification before atomically promoting corpus and
evidence directories.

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

## Next Boundary

An independent source review must verify the downloader's complete-snapshot semantics, inventory
and receipt trust chain, external path/link boundaries, fail-closed recovery, and offline verifier.
Only later role-authority and holdout gates may convert eligible CC-OCR-V2 examples into benchmark
authority; this acquisition alone cannot do so.
