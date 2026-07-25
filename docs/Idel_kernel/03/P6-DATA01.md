# Kernel-P-Phase6 DATA01 DocLayNet Acquisition HF01

---
goal_id: Kernel-P-Phase6-DATA01-DOCLAYNET-ACQUISITION01-HF01
phase: Kernel-P-Phase6
name: DocLayNet Archive Binding And CLI Mode Hotfix
mode: Hotfix_Implementation_Gate
status: accepted
baseline_sha: b6fd0871057bd441d970a9ffd9ba1b4d10aa861c
accepted_sha: b22b46b65393fb035c0618480a551c37cbfeb068
record_only: false
---

## Scope

This hotfix closes two blockers found by the independent ACQUISITION01 source review. It binds
archive identity validation, ZIP safety inspection, and selected extraction to one stable open file
object, and makes every DATA01 CLI network/write action mutually exclusive with read-only
`--check`.

This gate does not close acquisition for every initial DATA01 corpus and is not benchmark-quality
authority.

## Preflight

```yaml
head: b6fd0871057bd441d970a9ffd9ba1b4d10aa861c
branch: master
reviewed_implementation:
  gate: Kernel-P-Phase6-DATA01-DOCLAYNET-ACQUISITION01
  sha: b6fd0871057bd441d970a9ffd9ba1b4d10aa861c
  result: blocked_pending_hotfix
  blockers:
    - verified archive path could change between initial hash and selected extraction
    - --check did not reject network/write action flags
accepted_predecessor:
  gate: Kernel-P-Phase6-DATA01-DOCLAYNET-SELECTOR01-HF01
  accepted_sha: 00bb8ec39ee4beb7b09d8a5b4c09d07c0237d7e5
tracked_dirty_before_gate:
  - docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md
dirty_file_treatment: unrelated user change preserved and excluded
external_runtime_root: E:\Zephyr_Runtime\benchmarks
repository_corpus_write: forbidden
```

## Source Authority

The first-party `1.0.0` object publishes no SHA256 or checksum sidecar. Acquisition therefore does
not claim an upstream-published SHA256. The accepted registry already pinned the first-party HTTPS
object URL, byte size, release, and multipart ETag. ACQUISITION01 additionally pins these facts in
code so an alternate registry cannot substitute another object:

```yaml
archive: DocLayNet_core.zip
archive_url: https://codait-cos-dax.s3.us.cloud-object-storage.appdomain.cloud/dax-doclaynet/1.0.0/DocLayNet_core.zip
content_length: 30012083650
last_modified: Tue, 02 Aug 2022 16:12:13 GMT
multipart_part_count: 448
multipart_part_size_bytes: 67043328
final_part_size_bytes: 43716034
source_etag: 52242220284e12538949c5b06eb2777c-448
archive_sha256: af4cd16150209ee1df353c1b619489668408257e72f5e6bfbb906f1059506d2a
file_manifest_sha256: b233d68d857e62ebce58d1b7189d930d0cae9b6473a9baabe1b3f1d9651b7b96
sha256_authority: locally computed twice and bound to the pre-existing first-party multipart identity
upstream_published_sha256: false
```

The SHA is source-bound acquisition evidence, not an independently published checksum. Presenting
it as independent upstream checksum authority remains prohibited.

## Implementation

- `kernel_p_phase6_doclaynet_acquisition` observes the exact first-party object and requires HTTP
  `200` for the object HEAD and `206` for first/final part HEAD requests.
- Ranged downloads require exact URL/query binding, `If-Match`, HTTP `206`, ETag, content length,
  and content range. Parts are resumable, including zero-byte interrupted files, and use bounded
  retry only for transfer failure or short reads.
- The 448 parts are assembled in order. The implementation recomputes the official multipart ETag,
  computes SHA256, performs a second independent full-file SHA256 pass, fsyncs, and atomically
  promotes a checksum candidate.
- Existing candidates are fully revalidated. Unknown part entries, links, oversized parts, stale
  assembly files, source drift, hash drift, or non-canonical candidate evidence fail closed.
- The promoted `.verified` archive is opened once for selected extraction. The same file object is
  bound to the verified path, hashed against the pinned SHA/multipart ETag, inspected for ZIP
  safety, used for extraction, hashed again, and rebound to the path before evidence promotion.
- Archive content drift or path replacement during extraction fails before the selected destination
  is promoted, and the staging directory is removed.
- Every runtime path component is checked for symlink/junction escape. Runtime writes are allowed
  only under the exact Windows `E:` benchmark plane.
- `acquire_dataset()` routes DocLayNet through the specialized selected-acquisition closure.
- The complete ZIP is inspected before extraction. Only `COCO/val.json`, `COCO/test.json`, and PNG
  files referenced by those annotations are extracted.
- Selection manifests are rebuilt from extracted truth and validated before atomic destination
  promotion.
- The DATA01 CLI exposes one mutually exclusive action mode. Read-only `--check` cannot be combined
  with upstream verification, registry writes/rotation, acquisition, observation, or checksum
  bootstrap. Normal `--acquire doclaynet` remains available only after the checksum and file
  manifest are pinned in the repository registry.
- External registry drift requires an explicit expected-old-SHA rotation. The prior bytes are
  retained under `registry/history`; the new snapshot is fsynced, atomically replaced, and
  round-trip validated.

## Archive Audit

The first real extraction attempt correctly failed closed because the prior compression-ratio limit
of `4.0` was not calibrated to the official archive. A read-only ZIP central-directory audit
established:

```yaml
member_count: 81478
directory_count: 2
encrypted_member_count: 0
total_uncompressed_bytes: 32328768017
max_member_bytes: 565443929
observed_max_compression_ratio: 34.539326
observed_max_ratio_member: COCO/.DS_Store
```

The DocLayNet-specific ratio limit is now `40.0`, while member count, per-member size, total
uncompressed size, path safety, entry type, encryption, and collision checks remain enforced. All
archive limits are part of the code source binding. The generic DATA01 archive policy was not
weakened.

## Real Acquisition Evidence

```yaml
verified_archive:
  path: E:\Zephyr_Runtime\benchmarks\quarantine\doclaynet\1.0.0\DocLayNet_core.zip.verified
  size: 30012083650
  sha256: af4cd16150209ee1df353c1b619489668408257e72f5e6bfbb906f1059506d2a
selected_destination:
  path: E:\Zephyr_Runtime\benchmarks\doclaynet\1.0.0
  total_file_count: 11494
  total_bytes: 4411848748
selected_truth:
  annotation_file_count: 2
  selected_image_count: 11488
  selected_file_count: 11490
  selected_total_bytes: 4406449595
  canonical_selection_sha256: 17e82e68cdea922e3aa1687d683dbd1444adcc1383ceaf2825ba4b9ee40e0022
  splits:
    - validation
    - test
  train_extracted: false
```

Persisted evidence:

- `acquisition_manifest.json`
- `evidence/doclaynet_selection.json`
- `evidence/source_archive_manifest.json`
- `evidence/selected_file_manifest.json`
- 2 selected COCO annotation files
- 11,488 selected PNG truth files

An independent post-promotion load revalidated the canonical selection manifest against all current
selected files and found no train path.

## Runtime Registry Rotation

```yaml
old_snapshot_sha256: 367509c5f5b3fa3f62b3d8ffff325385d8599b1aeddc3b53b153734cf853c8d0
old_snapshot_history_preserved: true
new_repository_registry_sha256: 233371900ac8621f9c786d971b67b8480676689b2eb6b35b79e81d2c8d7a03e0
new_runtime_registry_sha256: 233371900ac8621f9c786d971b67b8480676689b2eb6b35b79e81d2c8d7a03e0
round_trip_validation: PASS
```

## Focused Proof

```yaml
focused_pytest:
  result: PASS
  passed: 98
  skipped: 4
ruff_check: PASS
pyright_strict: PASS
mypy: PASS
changed_files_diff_check: PASS
repository_make_check:
  source_format_lint_pyright_mypy_tools: PASS
  mig01_inventory: BLOCKED_BY_PRESERVED_UNRELATED_MASTER_PLAN_DIRTY_LINE
repository_make_test:
  passed: 8152
  skipped: 23
  failed: 3
  failure_scope: MIG01 inventory fingerprint sees the preserved unrelated master-plan dirty line
real_upstream_observation: PASS
real_multipart_download: PASS
double_sha256_reproduction: PASS
multipart_etag_reproduction: PASS
complete_zip_inspection: PASS
real_selected_extraction: PASS
post_promotion_selection_revalidation: PASS
runtime_registry_rotation: PASS
```

The skipped tests are environment-dependent symlink cases; equivalent link/junction rejection is
implemented and covered where the environment permits link creation.

## Acceptance Matrix

```yaml
official_source_binding_pinned_in_code: PASS
unknown_registry_source_substitution_rejected: PASS
exact_HEAD_and_range_response_identity: PASS
bounded_resumable_multipart_download: PASS
zero_byte_interruption_resume: PASS
transient_transfer_retry_bounded: PASS
multipart_topology_reproduced: PASS
archive_sha256_reproduced_twice: PASS
archive_hash_inspection_extraction_same_open_file: PASS
archive_content_drift_before_promotion_rejected: PASS
archive_path_drift_before_promotion_rejected: PASS
candidate_manifest_canonical_and_atomic: PASS
complete_archive_safety_inspection: PASS
archive_limits_real_source_calibrated_and_pinned: PASS
validation_test_selector_integrated: PASS
train_and_unreferenced_images_excluded: PASS
selected_truth_hash_accounting: PASS
selected_destination_atomic_promotion: PASS
runtime_registry_expected_SHA_rotation: PASS
CLI_check_zero_network_and_external_write: PASS
CLI_action_modes_mutually_exclusive: PASS
external_runtime_plane_only: PASS
doclaynet_selected_corpus_acquired: PASS
all_initial_DATA01_corpora_acquired: NOT_CLAIMED
benchmark_quality_authority: NOT_CLAIMED
model_quality: NOT_CLAIMED
Phase6_complete: NOT_CLAIMED
production_readiness: NOT_CLAIMED
```

## Nonclaims

- No upstream-published or independently published DocLayNet SHA256 claim.
- No training use of validation/test truth.
- No public corpus/page/annotation artifact claim.
- No complete initial-corpus acquisition claim.
- No OmniDocBench terms acknowledgement or acquisition claim.
- No PubTables-1M or CORD acquisition claim.
- No benchmark threshold, parser/model quality, or release-authority claim.
- No model download, provider change, OCR/VLM runtime, public API, Phase6 completion, or production
  readiness claim.

## Next Boundary

ACQUISITION01-HF01 requires an independent source review before record acceptance. DATA01 still
needs an explicit decision and governed execution for OmniDocBench's research-only terms, and the
remaining ready corpora must be acquired if required by the Phase6 benchmark plan. Benchmark
authority belongs to the later quality gate and must consume immutable corpus manifests rather than
infer quality from acquisition success.
