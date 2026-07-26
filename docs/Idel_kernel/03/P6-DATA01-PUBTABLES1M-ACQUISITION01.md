# Kernel-P-Phase6 DATA01 PubTables-1M Validation/Test Acquisition

---
goal_id: Kernel-P-Phase6-DATA01-PUBTABLES1M-ACQUISITION01
phase: Kernel-P-Phase6
name: PubTables-1M Validation/Test Acquisition
mode: Dataset_Acquisition_Implementation_Gate
status: implemented_pending_review
baseline_sha: 0cfdbd2cf474c83c14e3c15c4eabe781127b24ee
accepted_sha: pending_review
record_only: false
---

## Scope

This gate performs a controlled external-runtime acquisition of the pinned PubTables-1M validation
and test archives. It establishes exact selection, license, size, checksum, archive-safety,
failure, explicit-resume, atomic-promotion, and offline-verification evidence.

The train archives are excluded. The acquired archives remain unextracted and outside the
repository. This gate does not establish benchmark authority, table detection or structure
quality, parser quality, DATA01 completion, Phase6 completion, or production readiness.

## Source Authority

```yaml
dataset_id: pubtables1m
repository_id: bsmock/pubtables-1m
revision: 35b1c097807e0b07ec5313879b85956b7b3890db
license_id: CDLA-Permissive-2.0
license_decision: allowed
commercial_use_allowed: true
redistribution_allowed: true
public_artifact_allowed: false
quality_authority_claimed: false
```

The pinned Hugging Face revision metadata was re-read before acquisition. Its selected file set
matched the repository registry exactly:

```yaml
selection:
  - PubTables-1M-Detection_Annotations_Test.tar.gz
  - PubTables-1M-Detection_Annotations_Val.tar.gz
  - PubTables-1M-Detection_Images_Test.tar.gz
  - PubTables-1M-Detection_Images_Val.tar.gz
  - PubTables-1M-Structure_Annotations_Test.tar.gz
  - PubTables-1M-Structure_Annotations_Val.tar.gz
  - PubTables-1M-Structure_Images_Test.tar.gz
  - PubTables-1M-Structure_Images_Val.tar.gz
excluded:
  - all train archives
expected_file_count: 8
expected_size_bytes: 20450970386
file_manifest_sha256: c63da66e283840c210353da0c735e6cb032f6b90dc343ee34d2af3a931a6bdef
```

## Implementation Summary

The DATA01 Hugging Face acquisition path was hardened for large external-runtime assets:

- a capacity preflight requires the declared corpus bytes plus bounded free-space headroom before
  metadata fetch or download;
- an interrupted acquisition remains in one hidden staging directory and is never promoted;
- a normal retry fails closed when stale staging exists;
- resume requires the explicit `--resume-acquisition` flag and exactly one validated staging tree;
- the staging validator rejects links, junctions, case collisions, unexpected paths, non-regular
  files, manifest-derived node-bound violations, and oversized partial files;
- completed staged files are hash-validated without network transfer;
- partial files resume through a strict HTTPS `Range` request;
- resumed responses must be `206` and expose the exact expected `Content-Range` and remaining
  `Content-Length`;
- transient failures preserve verified partial bytes, while invalid complete or oversized files
  are removed and rejected;
- the full final file hash and size are verified before archive inspection;
- all files and control manifests validate before atomic directory promotion.

Generic resume remains unavailable for non-Hugging-Face acquisition adapters. It does not silently
change the DocLayNet or direct-archive acquisition behavior.

## Archive Safety

Every selected TAR archive is inspected while still in staging. Extraction is not performed.
Archive traversal, links, unsafe member types, member count, member size, total uncompressed size,
and compression ratio are bounded.

The pinned limit for this corpus was corrected from `20` to `32` after the official structure test
annotation archive was measured at a compression ratio of approximately `25.4141`. That archive
contains `93,834` regular members, no links, a maximum member size of `33,647` bytes, and
`760,535,258` total uncompressed bytes. Other controls remain unchanged:

```yaml
max_compression_ratio: 32
max_member_bytes: 268435456
max_member_count: 1100000
max_total_uncompressed_bytes: 42949672960
```

This is a narrow source-reality correction. It does not weaken path, link, member-size,
member-count, or total-size protections.

## Controlled Acquisition

```yaml
runtime_root: E:\Zephyr_Runtime\benchmarks
destination: E:\Zephyr_Runtime\benchmarks\pubtables1m\35b1c097807e0b07ec5313879b85956b7b3890db
retrieved_at: 2026-07-26T04:47:29.645533Z
source_files:
  count: 8
  bytes: 20450970386
control_files:
  file_manifest.json:
    sha256: 79b31668022fa8ba7d6c705d8cfa048ff5af375b966aeb01ca93be2b700a3cca
  acquisition_manifest.json:
    sha256: e4886b8e4c10541648496ce67e56edfecd00cbfef1f0b8db2755b0f74779636d
registry_control:
  repository_sha256: fb7a0f6fca0514d758e126e76bc8b141e336bb0609b9012a000a82bef07cf56c
  runtime_sha256: fb7a0f6fca0514d758e126e76bc8b141e336bb0609b9012a000a82bef07cf56c
staging_directories_after_promotion: 0
```

No source archive, image, annotation, extracted member, signed URL, credential, or corpus payload
was written into the repository.

## Failure And Resume Evidence

The first transfer was interrupted after a multi-gigabyte partial download. It created no final
destination. The partial file was retained only in hidden staging.

After explicit-resume hardening, the resumed request continued from the exact verified byte offset
instead of restarting the large object. The first resumed validation then rejected the official
structure annotation archive because the old compression-ratio limit was below source reality. It
again created no final destination and retained inspectable staging.

After the bounded archive-policy correction, a second explicit resume:

- validated the one staging tree before network access;
- re-used and revalidated complete files;
- completed the remaining selected archive;
- validated all eight files and all archives;
- wrote the two control manifests;
- atomically promoted the directory;
- left no hidden staging directory.

Focused tests also prove capacity rejection before network, default stale-staging rejection,
strict range response validation, retry preservation, truncated-transfer continuation, invalid-file
removal, no partial promotion, and explicit final promotion.

## Offline Verification

A separate no-network verification command re-read and hashed the promoted corpus:

```yaml
schema_version: kernel_p_phase6_data01_acquired_verification_v2
dataset_id: pubtables1m
revision_or_release: 35b1c097807e0b07ec5313879b85956b7b3890db
file_count: 8
size_bytes: 20450970386
file_manifest_sha256: c63da66e283840c210353da0c735e6cb032f6b90dc343ee34d2af3a931a6bdef
file_manifest_control_sha256: 79b31668022fa8ba7d6c705d8cfa048ff5af375b966aeb01ca93be2b700a3cca
acquisition_manifest_sha256: e4886b8e4c10541648496ce67e56edfecd00cbfef1f0b8db2755b0f74779636d
control_snapshot_consistent: true
public_artifact_allowed: false
quality_authority_claimed: false
```

The verification recomputed the selected file aggregate from the promoted external runtime
directory. It did not rely on the acquisition command's return value and did not contact the
network.

## Test And Check Evidence

```yaml
focused_DATA01_pytest: 96_passed_2_skipped
focused_DATA01_DocLayNet_regression: 136_passed_4_skipped
upstream_pinned_manifest_verification: PASS
real_external_runtime_acquisition: PASS
offline_full_corpus_revalidation: PASS
ruff_check: PASS
ruff_format_check: PASS
pyright_repository: PASS
mypy_focused: PASS
make_tidy: PASS_NO_ADDITIONAL_CHANGES
check_tools: PASS
make_check:
  status: FAIL_BASELINE_MIG01_TRUST_INVENTORY_DRIFT_ONLY
  passing_components:
    - ruff_format
    - ruff_check
    - pyright
    - mypy_899_source_files
    - check_tools
  failing_component:
    expected_legacy_reference_path_count: 742
    observed_legacy_reference_path_count: 743
make_test:
  passed: 8191
  skipped: 23
  failed: 3
  failure_root: same_MIG01_742_to_743_trust_inventory_drift
baseline_detached_worktree_reproduction:
  sha: 0cfdbd2cf474c83c14e3c15c4eabe781127b24ee
  result: same_MIG01_742_to_743_failure_before_this_gate
```

The three repository-test failures are the MIG01 inventory unit check, its CLI check, and its
report check. A clean detached worktree at the exact baseline reproduced the same count failure
before this gate. The temporary worktree was then removed. The unrelated existing edit in
`docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md` was preserved and is not part of this gate.
Updating the MIG01 trust inventory is a separate reconciliation gate; the acquisition gate does
not silently rewrite that authority.

## Acceptance Matrix

```yaml
baseline_matches: PASS
pinned_revision_verified: PASS
pinned_license_recorded: PASS
validation_and_test_only_selection: PASS
train_archives_excluded: PASS
upstream_file_count_matches: PASS
upstream_size_matches: PASS
upstream_manifest_hash_matches: PASS
capacity_preflight: PASS
external_runtime_plane_only: PASS
archive_extraction_absent: PASS
archive_safety_inspection: PASS
stale_staging_fails_closed_by_default: PASS
explicit_resume_required: PASS
resumable_staging_validated: PASS
strict_range_resume: PASS
partial_promotion_forbidden: PASS
atomic_final_promotion: PASS
offline_revalidation: PASS
repository_runtime_registry_alignment: PASS
corpus_payload_absent_from_repository: PASS
public_artifact_claim: NOT_CLAIMED
benchmark_quality_authority: NOT_CLAIMED
table_detection_quality: NOT_CLAIMED
table_structure_quality: NOT_CLAIMED
DATA01_complete: NOT_CLAIMED
Phase6_complete: NOT_CLAIMED
production_readiness: NOT_CLAIMED
```

## Nonclaims

- PubTables-1M train acquisition
- extracted or transformed PubTables corpus
- public or CI corpus artifact
- benchmark authority or accepted quality thresholds
- table detection, table structure, HTML topology, OCR, or parser quality
- DATA01 completion
- Kernel-P-Phase6 completion
- production readiness

## Next Boundary

This record remains `implemented_pending_review`. The next step is an independent source review of
the acquisition, resume, archive-safety, registry, and offline-verification boundaries. Record
acceptance may follow only after that review. CORD-v2 acquisition and DATA01 final closeout remain
separate gates before later Phase6 benchmark execution gates.
