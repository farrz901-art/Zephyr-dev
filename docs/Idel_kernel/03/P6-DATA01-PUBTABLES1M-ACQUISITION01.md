# Kernel-P-Phase6 DATA01 PubTables-1M Single-Writer And Retry Capacity Hotfix

---
goal_id: Kernel-P-Phase6-DATA01-PUBTABLES1M-ACQUISITION01-HF04
phase: Kernel-P-Phase6
name: PubTables-1M Single-Writer And Retry Capacity Hotfix
mode: Dataset_Acquisition_Single_Writer_And_Retry_Capacity_Hotfix
status: implemented_pending_review
baseline_sha: 19aa9d5041ce68ac2b45040bb76ea73203c2877b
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
  metadata fetch, then reserves the remaining declared bytes, one largest expected-file
  copy-on-write retry envelope, and the same headroom before download;
- a per-dataset exclusive acquisition lock serializes cooperative Zephyr writers from the final
  destination check through staging validation, transfer, control writes, and final promotion;
- an existing or stale acquisition lock fails closed and requires explicit operator recovery;
- an interrupted acquisition remains in one hidden staging directory and is never promoted;
- a normal retry fails closed when stale staging exists;
- resume requires the explicit `--resume-acquisition` flag and exactly one validated staging tree;
- before any upstream metadata request, the staging validator uses the pinned exact PubTables
  selection to reject links, junctions, case collisions, unexpected paths, non-regular files,
  manifest-derived node-bound violations, and corpus-total size violations;
- after the pinned upstream manifest is fetched, a second validation applies exact per-file size
  bounds before any archive transfer;
- resume capacity is calculated from the declared corpus bytes still missing after locally
  validated staged bytes, the maximum copy-on-write duplication required for one partial file,
  and the same bounded free-space headroom;
- completed staged files are hash-validated without network transfer;
- partial files resume through a strict HTTPS `Range` request;
- resumed responses must be `206` and expose the exact expected `Content-Range`; a
  `Content-Length`, when present, must equal the exact remaining bytes;
- an existing partial target is opened read-only and copied into a new same-directory mutation
  inode; network bytes are appended only to that mutation inode, which is flushed, revalidated,
  and atomically promoted after the original target path is rechecked;
- a hardlink created to the original target during transfer remains bound to the unchanged old
  partial bytes and is detached from the promoted target by atomic replacement;
- transient failures preserve bounded staged partial bytes; the whole file is accepted only after
  final full-file SHA256 and size validation, while invalid complete or oversized files are removed
  and rejected;
- interrupted `file_manifest.json` and `acquisition_manifest.json` writes are accepted only as
  bounded, single-link regular control files and are regenerated through same-directory
  copy-on-write mutation files before promotion;
- the full final file hash and size are verified before archive inspection;
- all files and control manifests validate before atomic directory promotion.

Persistent partial retention and explicit resume are authorized only for `pubtables1m`. CORD v2
and OmniDocBench retain their accepted pre-resume behavior: retry attempts discard partial files,
and failed acquisitions remove the unpromoted staging directory. DocLayNet and direct-archive
behavior also remain unchanged.

## HF01 Safety Closure

The independent source review of the original acquisition implementation blocked acceptance on
five implementation gaps:

1. a partial file was hashed through one path open and later appended through a second path open;
2. exact staging validation happened after the upstream metadata request;
3. an interruption after writing either control manifest could not be resumed;
4. resume capacity was calculated as if no valid partial bytes existed;
5. generic Hugging Face retry behavior had silently changed the accepted CORD/OmniDocBench cleanup
   contract.

HF01 closes those gaps without reacquiring or mutating the promoted external PubTables corpus. The
repository remains the control plane; corpus archives remain in the external runtime plane.

## HF02 Safety Closure

The independent HF01 source review found three additional authority and containment gaps:

1. Windows hardlinks were regular files and therefore could pass the link/junction-only staging
   checks, allowing a staging control or data path to alias an external file;
2. exported acquisition helpers revalidated legal policy but did not always revalidate Hugging Face
   source binding, while resumable PubTables authorization relied on `dataset_id` alone;
3. the pre-network exact resumable selection did not apply the same exclude rules as upstream
   manifest selection.

HF02 closes these gaps as follows:

- every staged, acquired, control, and partial-download file is checked through an open handle;
  pre-existing hardlinked data, control, and partial-download targets are rejected before network
  access or mutation;
- PubTables resumable acquisition is authorized only when the complete immutable `DatasetEntry`
  equals the trusted `pubtables1m` entry loaded from the checked-in DATA01 registry;
- exported acquisition authorization revalidates pinned Hugging Face repository, commit, API, source,
  and download URL binding;
- exact resumable paths are normalized and evaluated through the same include-and-exclude matcher as
  the upstream manifest.

Focused tests prove that hardlinked data, control, and download targets fail closed without changing
the external alias target, forged PubTables acquisition facts fail before network access, and an
include path excluded by policy cannot enter resumable staging authority. These checks do not mutate
or reacquire the promoted PubTables corpus.

## HF03 Safety Closure

The independent HF02 source review reproduced two mutation-lifecycle gaps:

1. a hardlink created to an already validated partial target during network transfer caused the old
   in-place append implementation to mutate the external alias before its final hardlink check
   rejected the operation;
2. resumable staging inspected a file through an open handle but continued applying declared-size
   and capacity checks to an earlier `DirEntry.stat()` snapshot.

HF03 removes in-place mutation from partial downloads and control-manifest writes. Existing targets
are treated as immutable source inodes. New bytes are written to a private same-directory mutation
file, validated through its open handle, flushed to disk, and promoted with `os.replace()` only
after the target path still names the expected source inode with the expected size and modification
time. A concurrently added hardlink to that source inode is safe: the external alias keeps the old
bytes, while promotion replaces only the controlled staging path. A target replacement observed
before promotion is rejected. This helper-level check is not an atomic compare-and-swap guarantee
against an arbitrary external process changing the path between the check and `os.replace()`.

The resumable scanner now uses the stat returned from the opened, identity-validated file for all
file-size, corpus-total, and copy-on-write capacity calculations. Required free space is:

```text
remaining declared corpus bytes
+ largest partial-file copy-on-write duplication
+ bounded acquisition headroom
```

Before pinned per-file metadata is available, every staged data file is conservatively treated as
potentially partial. After metadata validation, already complete files do not contribute mutation
overhead.

Focused behavior tests create a target hardlink during transfer and a control-file hardlink during
flush. In both cases the controlled path receives the new bytes and the external alias retains the
exact old bytes. Additional tests reject concurrent target replacement, prove current opened stat
use after an injected stale directory snapshot, and reject insufficient copy-on-write capacity
before network access.

This hotfix does not claim protection against a hostile same-user process discovering and linking a
random mutation-file name while that private file is being written, nor automatic recovery of a
mutation file left by abrupt process termination. Such a leftover is an unexpected staging entry
and fails closed on explicit resume. The accepted boundary is containment of pre-existing and
mid-operation hardlinks to controlled target paths under the bounded local acquisition operator
model.

## HF04 Single-Writer And Capacity Closure

The independent HF03 source review reproduced two remaining public-acquisition gaps:

1. target validation and `os.replace()` are separate filesystem operations, so another cooperative
   acquisition could replace the controlled target between them;
2. capacity was checked before transfer attempts, but a truncated attempt could grow a partial and
   leave insufficient space for the next copy-on-write retry.

HF04 closes the cooperative writer race at the public Hugging Face acquisition boundary. A
same-dataset lock is created with exclusive file creation before the destination check and held
through staging discovery, upstream metadata validation, every transfer attempt, control-manifest
writes, and final directory promotion. A concurrent Zephyr acquisition for the same dataset is
rejected before metadata or download access. The lock is outside staging, is never promoted or
registered as corpus evidence, is removed after normal success or handled failure, and an existing
or stale lock fails closed for explicit operator recovery.

This is deliberately a cooperative single-writer contract, not a filesystem transaction or an
atomic compare-and-swap claim against arbitrary noncooperative same-user mutation. Direct archive
acquisition is also outside this PubTables/Hugging Face lock scope.

After exact pinned metadata is available, HF04 requires free capacity for:

```text
remaining declared corpus bytes
+ largest expected file copy-on-write retry envelope
+ bounded acquisition headroom
```

The reserve applies to initial and resumed acquisition. It remains sufficient when a truncated
attempt grows a partial because the next attempt can retain that complete partial as immutable
input while creating one full-size mutation file. Focused tests prove concurrent same-dataset
acquisition rejection, stale-lock fail-closed behavior, lock cleanup, initial-acquisition retry
reservation, and resumed retry reservation after partial growth.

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

After explicit-resume hardening, the resumed request continued from the exact locally observed byte
offset instead of restarting the large object; the completed file was accepted only after its final
full-file SHA256 matched source truth. The first resumed validation then rejected the official
structure annotation archive because the old compression-ratio limit was below source reality. It
again created no final destination and retained inspectable staging.

After the bounded archive-policy correction, a second explicit resume:

- structurally validated the one staging tree before network access and exactly revalidated it
  against pinned upstream metadata before transfer;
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
focused_DATA01_pytest: 128_passed_4_skipped
focused_DATA01_DocLayNet_regression: 168_passed_6_skipped
upstream_pinned_manifest_verification: PASS
real_external_runtime_acquisition: PASS_INHERITED_UNCHANGED
offline_full_corpus_revalidation: PASS
ruff_check: PASS
ruff_format_check: PASS
pyright_repository: PASS
mypy_focused: PASS
make_tidy: PASS_NO_ADDITIONAL_CHANGES
check_tools: PASS
pre_commit_changed_files: PASS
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
  passed: 8223
  skipped: 25
  failed: 3
  failure_root: same_MIG01_742_to_743_trust_inventory_drift
inherited_original_gate_baseline_reproduction:
  sha: 0cfdbd2cf474c83c14e3c15c4eabe781127b24ee
  result: same_MIG01_742_to_743_failure_before_this_gate
```

The three repository-test failures are the MIG01 inventory unit check, its CLI check, and its
report check. A clean detached worktree at the original acquisition baseline reproduced the same
count failure before the original PubTables acquisition gate; it remains inherited evidence and
was not reclassified by HF04. The temporary worktree was then removed. The unrelated
existing edit in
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
resume_capacity_includes_copy_on_write_overhead: PASS
initial_capacity_includes_retry_copy_on_write_reserve: PASS
progressive_partial_retry_capacity_reserved: PASS
external_runtime_plane_only: PASS
archive_extraction_absent: PASS
archive_safety_inspection: PASS
stale_staging_fails_closed_by_default: PASS
explicit_resume_required: PASS
resume_scoped_to_pubtables1m: PASS
pre_network_staging_envelope_validation: PASS
post_metadata_exact_staging_validation: PASS
resumable_staging_validated: PASS
hardlinked_data_rejected_before_network: PASS
hardlinked_control_rejected_before_write: PASS
hardlinked_download_target_rejected_before_network: PASS
trusted_pubtables_registry_authority_bound: PASS
huggingface_source_binding_revalidated: PASS
include_exclude_selection_consistent: PASS
strict_range_resume: PASS
partial_target_is_read_only: PASS
copy_on_write_partial_mutation: PASS
mid_transfer_target_hardlink_contained: PASS
mid_write_control_hardlink_contained: PASS
target_replacement_observed_before_promotion_rejected: PASS
same_dataset_concurrent_acquisition_rejected: PASS
stale_acquisition_lock_fails_closed: PASS
acquisition_lock_cleanup_on_success_and_handled_failure: PASS
arbitrary_external_path_atomic_compare_and_swap: NOT_CLAIMED
current_opened_stat_used_for_staging_bounds: PASS
download_path_identity_validation: PASS
interrupted_control_manifest_recovery: PASS
cord_omnidocbench_cleanup_contract_preserved: PASS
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

This record remains `implemented_pending_review`. The next step is an independent HF04 source review
of cooperative acquisition-lock ownership and cleanup, stale-lock behavior, retry capacity under
partial growth, copy-on-write mutation containment, acquisition authority, exact selection, resume,
archive safety, and offline-verification boundaries. Record
acceptance may follow only after that review. CORD-v2 acquisition and DATA01 final closeout remain
separate gates before later Phase6 benchmark execution gates.
