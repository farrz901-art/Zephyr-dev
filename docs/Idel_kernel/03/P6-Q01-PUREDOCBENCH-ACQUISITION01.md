# Kernel-P-Phase6 P6-Q01 PureDocBench Acquisition 01

---
goal_id: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ACQUISITION01
phase: Kernel-P-Phase6
name: PureDocBench Controlled Split-Archive Acquisition
mode: Dataset_Acquisition_Implementation_Gate
status: implemented_pending_review
baseline_sha: f4e0a3704a4ffdaae570bbda279eef023a433238
accepted_sha: pending_review
record_only: false
latest_hotfix: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ACQUISITION01-HF06
latest_hotfix_status: implemented_pending_review
---

## Scope

This gate acquires the immutable PureDocBench v1.0 full release selected by the accepted
`Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-TERMS-SELECTOR01` gate. It establishes a locally verified
corpus and source-group evidence plane only. It does not assign evaluation roles or grant clean,
degraded, language, numeric-dense, holdout, provider-quality, or release authority.

## Pinned Source

```yaml
dataset_id: puredocbench-v1.0
huggingface_revision: dbc6d20b49c7feba5aa43ba7a191dd56374943b6
archive_part_count: 10
archive_part_bytes: 37607116800
reconstructed_archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
archive_root: puredocbench-v1.0
release_manifest_in_archive: manifests/release_manifest_1475.csv
release_manifest_bytes: 941208
release_manifest_sha256: ab1f61b6a1b23eb310f53f4555f8ab0bcbacc53df9ec7a6f276ec611718faaf7
release_manifest_normalized_sha256: 1b99b3bb37deeefca8b53c72871448cee6fe4a35aa3ad361108d2ce349abd195
```

The archive-internal manifest name differs from the Hugging Face root metadata receipt name
`release_manifest_candidate_1475.csv`. Its exact raw and normalized content hashes match the
accepted selector evidence.

## Storage And Streaming Discipline

```yaml
parts_plane: D:\Zephyr_Runtime-P\benchmarks\quarantine\puredocbench\1.0\parts
corpus_plane: E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\corpus
evidence_plane: E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\evidence
combined_tar_materialized: false
download_mode: sequential_resumable_parts
inspection_mode: logical_split_stream
extraction_mode: second_pass_manual_regular_file_only
promotion_mode: individually_atomic_directory_promotion_with_rollback_and_reentrant_recovery
cleanup_mode: after_corpus_and_evidence_promotion_only
```

Every part is first downloaded to a `.partial` file, bound to exact Range response semantics,
checked against its pinned size and SHA256, and atomically promoted to `.verified`. The full tar is
never reconstructed on disk. Tar inspection rejects absolute paths, traversal, backslashes,
duplicate members, links, devices, special files, unexpected roots, unexpected top-level names,
and excessive members before extraction begins.

## Archive And Corpus Evidence

The official archive contains exactly:

```yaml
tar_member_count: 7772
regular_file_count: 7384
directory_count: 388
extracted_regular_file_bytes: 37597189853
source_group_count: 1475
source_file_count: 7375
track_file_count_per_group: 5
tracks:
  - gt
  - html
  - clean
  - digital_degraded
  - real_degraded
root_metadata_file_count: 8
```

The eight root metadata names are individually allowlisted and hash-accounted:
`DATASET_CARD.md`, `LICENSE`, `README.md`, `croissant.json`, `dataset-metadata.json`,
`dataset-metadata.template.json`, `datasets-metadata.json`, and
`release_file_manifest_sha256.txt`.

For every manifest row, acquisition validates unique page and track paths, regular-file identity,
content size/SHA256, GT JSON shape, `layout_dets`, `page_info`, and contiguous integer `anno_id`
values. The extracted regular-file set must equal the five-track source files, the bound release
manifest, and the eight root metadata files exactly.

## Fail-Closed Runtime Observations

The first real execution downloaded and verified all ten parts, then rejected the unexpected
root-level `DATASET_CARD.md`. No staging corpus was created, no evidence was promoted, and no part
was deleted. A full read-only inventory established the exact eight-file metadata allowlist.

The second execution inspected and temporarily extracted the archive, then rejected the assumed
manifest filename. Staging was removed automatically, no result was promoted, and all parts were
retained. A separate read-only stream proved the actual archive path and both manifest hashes.

The third execution passed the complete archive, manifest, source-group, promotion, and cleanup
sequence. These observations demonstrate that validation failures preserve resumable source parts
and cannot create a promoted corpus.

## Runtime Result

```yaml
result: PASS_IMPLEMENTED_PENDING_INDEPENDENT_REVIEW
archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
corpus_file_count: 7384
corpus_size_bytes: 37597189853
source_group_count: 1475
source_file_count: 7375
deleted_part_count: 10
deleted_archive_bytes: 37607116800
parts_remaining: 0
combined_archive_materialized: false
provider_executed: false
authority_granted: false
```

The repository trust anchor is
`benchmarks/registry/kernel_p_phase6_puredocbench_acquisition_receipt.json`. It contains only
revision, archive/corpus counts, evidence hashes, and nonclaim facts. It contains no corpus page,
GT payload, path list, signed URL, credential, or external absolute path.

## Offline Revalidation

The independent no-network verifier re-read the checked-in receipt, all five external evidence
files, the exact promoted corpus tree, and all 7,384 corpus files. It recomputed each source and
metadata file hash rather than trusting extraction-time hashes.

```yaml
offline_verifier: PASS
corpus_file_count: 7384
corpus_size_bytes: 37597189853
source_group_count: 1475
archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
cleanup_complete: true
```

The PASS above records the acquisition implementation's original full-corpus run. HF01 strengthens
the verifier so each control JSON value and SHA comes from one bounded stable file-handle snapshot,
the same evidence snapshot drives receipt construction and corpus verification, and all control
files are re-read after corpus hashing to reject mid-verification drift. The first HF01 run against
the 37.6 GB external corpus was terminated after an extended no-output hashing interval and is not
recorded as a PASS. A subsequent uninterrupted run completed in 440.2 seconds and revalidated all
7,384 files, 37,597,189,853 bytes, and 1,475 source groups with cleanup complete.

## HF01 Crash And Trust-Boundary Hardening

HF01 closes the independent source-review findings without changing the pinned dataset, archive,
manifest, external paths, or authority boundary:

- canonical control JSON is bounded, parsed, and hashed from one stable single-link file handle;
- repository evidence hashes and semantic fields cannot come from separate path reads;
- the offline verifier consumes one evidence snapshot and revalidates it after corpus hashing;
- a failed evidence-directory promotion rolls the corpus directory back before reporting failure;
- an interrupted part deletion or cleanup-receipt write resumes from promoted, fully revalidated
  corpus and evidence without downloading already-deleted parts again;
- a complete checksum-invalid `.partial` is removed so the next invocation can download cleanly;
- corpus and evidence are described as individually atomic and transactionally recoverable, not as
  one cross-directory atomic rename.

## HF02 Recovery Authority And Trust-Receipt Hardening

HF02 closes the independent HF01 source-review findings:

- the acquisition receipt now has an exact validated shape and its archive inventory, archive
  metadata, and source-group SHA fields must match the same loaded evidence snapshot;
- cleanup writes a temporary canonical intent before deleting any verified part; the intent binds
  the fixed part descriptors, archive SHA, and all four base evidence SHA values;
- missing parts without a valid cleanup intent stop recovery instead of being treated as previously
  deleted parts;
- recovery revalidates the original evidence snapshot after corpus hashing and compares it with the
  final complete snapshot before returning success;
- repository receipt construction now validates every promoted corpus file against its evidence
  descriptor, requires an empty parts plane, and revalidates all five evidence files after hashing;
- the temporary cleanup intent is removed before final evidence validation and is never part of the
  repository trust receipt or accepted five-file evidence set;
- record claims now distinguish pre-promotion part preservation from recoverable deletion after a
  durable cleanup intent.

## HF03 Evidence Semantics And Parts-Plane TOCTOU Hardening

HF03 closes the independent HF02 source-review findings:

- archive inventory validation now fixes the accepted member, regular-file, directory, and
  extracted-byte counts instead of accepting SHA-rebound false count semantics;
- archive metadata validation now requires the exact eight root metadata names and matching
  `file_count`, while source-group evidence requires its declared and actual list counts to agree;
- repository trust-receipt construction rechecks the authorized parts plane after corpus hashing
  and complete evidence revalidation, closing the observed long-hash late-part window;
- focused red-team tests rebuild acquisition-receipt SHA bindings around false inventory and
  metadata counts and require rejection;
- a focused race test injects a late archive part after corpus hashing and requires the builder to
  reject receipt construction.

## HF04 Pinned Evidence Commitment Authority

HF04 closes the independent HF03 source-review finding:

- the pinned PureDocBench revision now owns fixed SHA256 commitments for archive inventory, root
  metadata descriptors, and all source-group descriptors;
- acquisition receipt validation requires both the current evidence bytes and the receipt's
  embedded hashes to match those pinned commitments;
- repository trust-receipt construction can no longer bootstrap a new trust root from coordinated
  corpus, descriptor, and acquisition-receipt mutation;
- focused red-team tests modify a source document and a root metadata file, rewrite their
  descriptors, and rebind the acquisition receipt SHA; both coordinated mutations are rejected by
  the pinned commitment boundary;
- synthetic tests retain separate proof for pinned commitments, receipt-to-evidence hash binding,
  and exact evidence semantics rather than allowing the earliest guard to hide downstream checks.

## HF05 Raw Manifest And Corpus Byte Identity

HF05 closes the independent HF04 source-review finding:

- the pinned PureDocBench revision now fixes the raw release-manifest SHA256 in addition to its
  newline-normalized semantic SHA;
- every promoted-corpus verification requires the recomputed total corpus bytes to equal the pinned
  extracted-byte count, including repository trust-receipt construction;
- normalized manifest hashing remains a CSV semantic check but is no longer accepted as raw archive
  identity;
- a focused same-size test changes manifest LF bytes to CR and requires raw-SHA rejection;
- a focused size-drift test changes LF to CRLF, deliberately updates the synthetic raw commitment,
  and still requires rejection by the pinned corpus byte count.

## HF06 Atomic Manifest Snapshot And Revalidation

HF06 closes the independent HF05 source-review finding:

- raw SHA256, newline-normalized SHA256, byte count, and CSV parsing text are derived from one
  bounded binary manifest snapshot rather than separate file generations;
- the snapshot requires a regular single-link file and stable open/close/path identity;
- promoted-corpus verification reloads and compares the complete manifest snapshot after the
  corpus file-set scan, rejecting drift during verification;
- release-manifest CSV validation parses the already-validated in-memory snapshot instead of
  reopening the path after its semantic hash check;
- a focused race regression changes the manifest during corpus scanning and requires the receipt
  builder to reject the changed generation.

## Validation

```yaml
focused_acquisition_tests_after_HF01: 21_passed
focused_acquisition_tests_after_HF02: 26_passed
focused_acquisition_tests_after_HF03: 29_passed
focused_acquisition_tests_after_HF04: 31_passed
focused_acquisition_tests_after_HF05: 33_passed
focused_acquisition_tests_after_HF06: 34_passed
selector_acquisition_DATA01_scan_regression_after_HF01: 264_passed_8_skipped
selector_acquisition_DATA01_scan_regression_after_HF02: 276_passed_9_skipped
selector_acquisition_DATA01_scan_regression_after_HF03: 279_passed_9_skipped
selector_acquisition_DATA01_scan_regression_after_HF04: 281_passed_9_skipped
selector_acquisition_DATA01_scan_regression_after_HF05: 283_passed_9_skipped
expanded_selector_acquisition_DATA01_scan_regression_after_HF06: 360_passed_10_skipped
strengthened_external_full_corpus_verifier_after_HF01:
  status: PASS
  duration_seconds: 440.2
  corpus_file_count: 7384
  corpus_size_bytes: 37597189853
  source_group_count: 1475
  cleanup_complete: true
strengthened_external_full_corpus_verifier_after_HF02:
  status: PASS
  duration_seconds: 228.1
  archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
  corpus_file_count: 7384
  corpus_size_bytes: 37597189853
  source_group_count: 1475
  cleanup_complete: true
strengthened_external_full_corpus_verifier_after_HF03:
  status: PASS
  duration_seconds: 420.9
  archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
  corpus_file_count: 7384
  corpus_size_bytes: 37597189853
  source_group_count: 1475
  cleanup_complete: true
strengthened_external_full_corpus_verifier_after_HF04:
  status: PASS
  duration_seconds: 455.0
  archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
  corpus_file_count: 7384
  corpus_size_bytes: 37597189853
  source_group_count: 1475
  cleanup_complete: true
strengthened_external_full_corpus_verifier_after_HF05:
  status: PASS
  duration_seconds: 422.0
  archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
  manifest_raw_sha256: ab1f61b6a1b23eb310f53f4555f8ab0bcbacc53df9ec7a6f276ec611718faaf7
  corpus_file_count: 7384
  corpus_size_bytes: 37597189853
  source_group_count: 1475
  cleanup_complete: true
strengthened_external_full_corpus_verifier_after_HF06:
  status: PASS
  duration_seconds: 415.8
  archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
  corpus_file_count: 7384
  corpus_size_bytes: 37597189853
  source_group_count: 1475
  cleanup_complete: true
ruff_check: PASS
ruff_format_check: PASS
pyright_focused: PASS
mypy_focused: PASS
make_tidy_after_HF02: PASS_942_FILES_UNCHANGED
make_check_after_HF02:
  ruff_format_packages: PASS
  ruff_check_packages: PASS
  pyright_repository: PASS
  mypy_943_source_files: PASS
  tools_compile: PASS
  final_status: STOPPED_AT_PREEXISTING_MIG01_742_743_DRIFT
make_tidy_after_HF03: PASS_942_FILES_UNCHANGED
make_check_after_HF03:
  ruff_format_packages: PASS
  ruff_check_packages: PASS
  pyright_repository: PASS
  mypy_943_source_files: PASS
  tools_compile: PASS
  final_status: STOPPED_AT_PREEXISTING_MIG01_742_743_DRIFT
make_tidy_after_HF04: PASS_942_FILES_UNCHANGED
make_check_after_HF04:
  ruff_format_packages: PASS
  ruff_check_packages: PASS
  pyright_repository: PASS
  mypy_943_source_files: PASS
  tools_compile: PASS
  final_status: STOPPED_AT_PREEXISTING_MIG01_742_743_DRIFT
make_tidy_after_HF05: PASS_942_FILES_UNCHANGED
make_check_after_HF05:
  ruff_format_packages: PASS
  ruff_check_packages: PASS
  pyright_repository: PASS
  mypy_943_source_files: PASS
  tools_compile: PASS
  final_status: STOPPED_AT_PREEXISTING_MIG01_742_743_DRIFT
make_tidy_after_HF06: PASS_942_FILES_UNCHANGED
make_check_after_HF06:
  ruff_format_packages: PASS
  ruff_check_packages: PASS
  pyright_repository: PASS
  mypy_943_source_files: PASS
  tools_compile: PASS
  final_status: STOPPED_AT_PREEXISTING_MIG01_742_743_DRIFT
make_test_after_HF02_clean_runtime_source:
  passed: 8807
  skipped: 36
  failed: 4
  failures:
    - three pre-existing MIG01 expected_742_observed_743 inventory failures
    - one pre-existing CI install-ci expected_5_observed_6 boundary failure
  puredocbench_acquisition_regressions: 0
make_test_after_HF03_clean_runtime_source:
  passed: 8810
  skipped: 36
  failed: 4
  failures:
    - three pre-existing MIG01 expected_742_observed_743 inventory failures
    - one pre-existing CI install-ci expected_5_observed_6 boundary failure
  puredocbench_acquisition_regressions: 0
make_test_after_HF04_clean_runtime_source:
  passed: 8812
  skipped: 36
  failed: 4
  failures:
    - three pre-existing MIG01 expected_742_observed_743 inventory failures
    - one pre-existing CI install-ci expected_5_observed_6 boundary failure
  puredocbench_acquisition_regressions: 0
make_test_after_HF05_clean_runtime_source:
  passed: 8814
  skipped: 36
  failed: 4
  failures:
    - three pre-existing MIG01 expected_742_observed_743 inventory failures
    - one pre-existing CI install-ci expected_5_observed_6 boundary failure
  puredocbench_acquisition_regressions: 0
make_test_after_HF06_clean_runtime_source:
  passed: 8815
  skipped: 36
  failed: 4
  failures:
    - three pre-existing MIG01 expected_742_observed_743 inventory failures
    - one pre-existing CI install-ci expected_5_observed_6 boundary failure
  puredocbench_acquisition_regressions: 0
make_tidy_after_HF01: PASS_942_FILES_UNCHANGED
make_check_after_HF01:
  ruff_format_packages: PASS
  ruff_check_packages: PASS
  pyright_repository: PASS
  mypy_943_source_files: PASS
  tools_compile: PASS
  final_status: STOPPED_AT_PREEXISTING_MIG01_742_743_DRIFT
make_test_after_HF01_clean_runtime_source:
  passed: 8802
  skipped: 36
  failed: 4
  failures:
    - three pre-existing MIG01 expected_742_observed_743 inventory failures
    - one pre-existing CI install-ci expected_5_observed_6 boundary failure
  puredocbench_acquisition_regressions: 0
pre_commit_implementation_commits: PASS
make_check:
  ruff_format_packages: PASS
  ruff_check_packages: PASS
  pyright_repository: PASS
  mypy_943_source_files: PASS
  tools_compile: PASS
  final_status: STOPPED_AT_PREEXISTING_MIG01_742_743_DRIFT
make_test_before_implementation_commit:
  passed: 8776
  skipped: 36
  failed: 25
  classification:
    - benchmark-authority tests correctly rejected the three uncommitted runtime files
    - pre-existing MIG01 inventory and CI install-count debts remained present
make_test_after_clean_implementation_commit:
  passed: 8797
  skipped: 36
  failed: 4
  failures:
    - three pre-existing MIG01 expected_742_observed_743 inventory failures
    - one pre-existing CI install-ci expected_5_observed_6 boundary failure
  puredocbench_acquisition_regressions: 0
  benchmark_authority_dirty_source_failures_from_precommit_run: 0
```

## Acceptance Matrix

```yaml
pinned_revision_downloaded: PASS
all_part_sizes_and_hashes_verified: PASS
reconstructed_archive_sha256_verified: PASS
combined_tar_not_materialized: PASS
unsafe_tar_members_rejected: PASS
exact_archive_file_set_accounted: PASS
release_manifest_content_bound: PASS
source_groups_1475_validated: PASS
five_tracks_per_source_group_validated: PASS
GT_shape_and_anno_sequence_validated: PASS
corpus_and_evidence_individually_atomic_and_recoverable: PASS
pre_promotion_validation_failures_promoted_nothing: PASS
post_promotion_cleanup_failures_reentrant: PASS
pre_promotion_failures_preserved_verified_parts: PASS
cleanup_intent_required_before_part_deletion: PASS
missing_parts_without_cleanup_intent_rejected: PASS
post_intent_partial_or_complete_part_deletion_recoverable: PASS
repository_trust_receipt_written: PASS
repository_trust_receipt_builder_validates_full_corpus: PASS
archive_inventory_semantics_exact: PASS
archive_metadata_count_and_file_set_exact: PASS
source_group_declared_and_actual_counts_aligned: PASS
repository_receipt_builder_rechecks_parts_plane_after_hashing: PASS
pinned_inventory_metadata_source_group_commitments: PASS
coordinated_source_descriptor_receipt_rebinding_rejected: PASS
coordinated_metadata_descriptor_receipt_rebinding_rejected: PASS
raw_release_manifest_sha256_pinned: PASS
same_size_manifest_byte_drift_rejected: PASS
pinned_corpus_byte_count_required: PASS
manifest_raw_and_normalized_hashes_share_one_snapshot: PASS
manifest_snapshot_identity_revalidated: PASS
manifest_drift_during_verification_rejected: PASS
offline_full_corpus_revalidation_original_implementation: PASS
offline_full_corpus_revalidation_after_HF01: PASS
archive_parts_remaining_zero: PASS
provider_not_executed: PASS
authority_not_granted: PASS
no_production_readiness_claim: PASS
```

## Nonclaims

- Clean slice authority is not claimed.
- Degraded slice authority is not claimed.
- Digital degradation is not treated as real degradation.
- Evaluation role membership and sealed holdout are not claimed.
- OCR provider execution and OCR provider quality are not claimed.
- Threshold calibration and mandatory slice coverage completion are not claimed.
- Production readiness and Kernel-P-Phase6 completion are not claimed.

## Next Boundary

Independent source review must validate this implementation and external receipt before record
acceptance. Subsequent classifier and role-authority gates may consume the acquired source groups;
they must not infer authority from acquisition alone.
