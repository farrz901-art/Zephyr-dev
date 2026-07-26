# Kernel-P-Phase6 DATA01 CORD v2 Acquisition

---
goal_id: Kernel-P-Phase6-DATA01-CORDV2-ACQUISITION01
phase: Kernel-P-Phase6
name: CORD v2 Controlled Acquisition
mode: Dataset_Acquisition_And_Offline_Verification_Gate
status: implemented_pending_review
baseline_sha: ac9f46a5481c340d79d7ac0cda60cd09fcc648b9
accepted_sha: pending_review
record_only: false
---

## Scope

This gate acquires the pinned CORD v2 train, validation, and test Parquet files into the external
DATA01 runtime plane. It proves trusted registry binding, exact upstream selection, bounded
capacity, single-writer acquisition, failure cleanup, atomic directory promotion, control-manifest
generation, and independent offline revalidation.

This gate does not establish receipt OCR quality, semantic field quality, benchmark thresholds,
benchmark authority, DATA01 completion, Kernel-P-Phase6 completion, or production readiness.

## Source Authority

```yaml
dataset_id: cord-v2
repository_id: naver-clova-ix/cord-v2
revision: 7f0115a4b758a71d6473b8d085751692da2fef98
source_kind: huggingface_revision
license_id: CC-BY-4.0
license_decision: allowed
commercial_use_allowed: true
redistribution_allowed: true
public_artifact_allowed: false
external_relative_path: cord/v2/7f0115a4b758a71d6473b8d085751692da2fef98
```

Acquisition and offline verification now require the complete supplied `DatasetEntry` to equal the
checked-in trusted CORD v2 registry entry. A self-consistent forged revision, source URL, selection,
size, manifest hash, or destination is rejected before network or external filesystem access.

## Pinned Selection

The pinned Hugging Face metadata was re-read before acquisition:

```yaml
expected_file_count: 6
expected_size_bytes: 2307284272
file_manifest_sha256: fbe3786f627248993ee4e8de3a283bfcbd8620a917406bb7e3b279957dbc0f78
files:
  - path: data/test-00000-of-00001-9c204eb3f4e11791.parquet
    size: 234202795
    sha256: 51c65f1788faff392abe2a0b55b023eb23e9be551c509138eaa3a832514224e7
  - path: data/train-00000-of-00004-b4aaeceff1d90ecb.parquet
    size: 490224630
    sha256: da3994eee1bf9bd3c57f0d53a72c3a6812c8696c5ba26245987949ddf73483cc
  - path: data/train-00001-of-00004-7dbbe248962764c5.parquet
    size: 441418432
    sha256: cce4def16a0d6a6c75f80be712f7494c56c318a8829b712f5c62650155c9e58e
  - path: data/train-00002-of-00004-688fe1305a55e5cc.parquet
    size: 443802181
    sha256: 591e2db8fe8b1d364b054f46e8c375b7f00e72578914ba46a573b6858162cab2
  - path: data/train-00003-of-00004-2d0cd200555ed7fd.parquet
    size: 455555434
    sha256: 1ffd9de8d6fbcee7630fd4cdfedff05b9b7fabc0fae4fc17557c5fe7cf178748
  - path: data/validation-00000-of-00001-cc3c5779fe22e8ca.parquet
    size: 242080800
    sha256: 0d0f6dac11fdcc549de2746aa9f53136a3bc22a2a1aff2b0b847f7622ad60c15
```

## Implementation Summary

The existing DATA01 Hugging Face acquisition path supplies the runtime mechanics:

- capacity is checked before metadata and download;
- a per-dataset exclusive lock serializes cooperative Zephyr acquisition writers;
- files are downloaded into one hidden staging directory;
- every selected file must match its pinned size and SHA256;
- `file_manifest.json` and `acquisition_manifest.json` are written through bounded copy-on-write
  control-file writers;
- the staging directory is promoted only after all data and control files validate;
- CORD remains non-resumable: failed download attempts remove partial targets and failed
  acquisitions remove the unpromoted staging directory;
- offline verification re-reads the promoted directory, validates both control snapshots, and
  recomputes all file hashes.

This gate adds the missing CORD-specific trusted registry binding to both acquisition and offline
verification. PubTables resumable authority and retry behavior are unchanged.

## Controlled Acquisition

```yaml
runtime_root: E:\Zephyr_Runtime\benchmarks
destination: E:\Zephyr_Runtime\benchmarks\cord\v2\7f0115a4b758a71d6473b8d085751692da2fef98
retrieved_at: 2026-07-26T10:55:12.688533Z
source_file_count: 6
source_size_bytes: 2307284272
staging_directories_after_promotion: 0
acquisition_lock_after_promotion: absent
```

No receipt image, OCR annotation row, Parquet payload, temporary URL, credential, or source text was
written into the repository.

## Failure Evidence

The first controlled command failed during the pinned metadata request before archive transfer.
It created no destination, staging directory, partial file, or acquisition lock residue. A retry
used the same registry entry, revision, and upstream endpoint and completed successfully. No mirror,
floating revision, relaxed hash, or resumable override was introduced.

Focused tests separately prove that a later file failure cannot promote a partial CORD directory,
removes non-resumable staging, and releases the acquisition lock.

## Offline Verification

A separate no-network verification re-read and hashed the promoted external runtime directory:

```yaml
schema_version: kernel_p_phase6_data01_acquired_verification_v2
dataset_id: cord-v2
revision_or_release: 7f0115a4b758a71d6473b8d085751692da2fef98
file_count: 6
size_bytes: 2307284272
file_manifest_sha256: fbe3786f627248993ee4e8de3a283bfcbd8620a917406bb7e3b279957dbc0f78
file_manifest_control_sha256: de4a59edd887c41f0088fc63455573024c043d01f40f6e4df5157d805cde5137
acquisition_manifest_sha256: b0a844eb4b70c02fb5725e55550a14c50d4d429303377a6117bb0167cc9afef0
control_snapshot_consistent: true
public_artifact_allowed: false
quality_authority_claimed: false
```

## License And Data Boundary

CORD v2 remains CC-BY-4.0 data. Attribution and pinned source/revision references must remain
attached to reports and derived metadata. Receipt images and OCR text are treated as sensitive
external-runtime inputs; only aggregate metrics and non-sensitive evidence may become repository or
public artifacts.

The Indonesian receipt domain is not a general receipt-quality authority, and possible public
benchmark overlap with model pretraining data remains recorded contamination.

## Test And Check Evidence

```yaml
focused_DATA01_pytest: 130_passed_4_skipped
focused_DATA01_DocLayNet_regression: 170_passed_6_skipped
pinned_upstream_manifest_verification: PASS
real_external_runtime_acquisition: PASS
offline_full_corpus_revalidation: PASS
ruff_check: PASS
ruff_format_check: PASS
pyright_focused: PASS
mypy_focused: PASS
make_tidy: PASS_NO_ADDITIONAL_CHANGES
git_diff_check_gate_files: PASS
repository_git_diff_check:
  status: FAIL_PREEXISTING_USER_MASTER_PLAN_WHITESPACE_ONLY
  path: docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md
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
  passed: 8225
  skipped: 25
  failed: 3
  failure_root: same_MIG01_742_to_743_trust_inventory_drift
```

The three full-suite failures are the existing MIG01 inventory unit, CLI, and report checks. This
gate does not alter MIG01 authority or classify that drift as accepted.

## Acceptance Matrix

```yaml
baseline_matches: PASS
trusted_registry_entry_bound: PASS
pinned_revision_verified: PASS
CC_BY_4_attribution_recorded: PASS
train_validation_test_selected: PASS
upstream_file_count_matches: PASS
upstream_size_matches: PASS
upstream_manifest_hash_matches: PASS
capacity_preflight: PASS
external_runtime_plane_only: PASS
single_writer_acquisition: PASS
non_resumable_behavior_preserved: PASS
failure_staging_cleanup: PASS
partial_promotion_forbidden: PASS
atomic_final_promotion: PASS
file_manifest_written_and_validated: PASS
acquisition_manifest_written_and_validated: PASS
offline_revalidation: PASS
control_snapshot_consistent: PASS
sensitive_receipt_payload_absent_from_repository: PASS
public_artifact_claim: NOT_CLAIMED
receipt_OCR_quality: NOT_CLAIMED
receipt_field_quality: NOT_CLAIMED
benchmark_quality_authority: NOT_CLAIMED
DATA01_complete: NOT_CLAIMED
Phase6_complete: NOT_CLAIMED
production_readiness: NOT_CLAIMED
```

## Nonclaims

- receipt OCR, numeric extraction, or semantic field accuracy;
- general receipt parser quality;
- public or CI redistribution of receipt images or text;
- benchmark thresholds or release authority;
- DATA01 completion;
- Kernel-P-Phase6 completion;
- production readiness.

## Next Boundary

This record remains `implemented_pending_review`. The next step is an independent source review of
CORD trusted authority binding, exact selection, failure cleanup, control-manifest integrity,
offline verification, attribution, sensitive-data handling, and nonclaim boundaries. Record
acceptance may follow only after that review. DATA01 final closeout additionally requires the
separate MIG01 trust-inventory reconciliation.
