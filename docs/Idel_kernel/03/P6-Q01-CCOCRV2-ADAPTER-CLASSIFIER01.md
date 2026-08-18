---
goal_id: Kernel-P-Phase6-P6-Q01-CCOCRV2-ADAPTER-CLASSIFIER01
phase: Kernel-P-Phase6
name: CC-OCR-V2 Recognition Adapter And Classifier
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: 2db71b99106357eea6b7f6cd56779b61076847f2
accepted_sha: pending_review
record_only: false
latest_hotfix: Kernel-P-Phase6-P6-Q01-CCOCRV2-ADAPTER-CLASSIFIER01-HF01
hotfix_status: implemented_pending_review
hotfix_baseline_sha: 7caf48f9601778210e0aa0925915aab8c1cb3074
hotfix_implementation_sha: d4d54249238f7d1242a58165c10dd0aebafd09a0
---

# Scope

This gate implements the recognition-only CC-OCR-V2 adapter and provider-independent candidate
classifier frozen by the accepted `CCOCRV2-ADAPTER-CLASSIFIER-SCAN01-HF02` policy. It consumes only
the complete pinned revision in the accepted external internal-quarantine plane. It does not assign
evaluation roles, grant benchmark or release authority, execute an OCR provider, or persist source
bytes or ground-truth text in repository evidence.

# Source Binding

```yaml
repository_id: Eioss/CC-OCR-V2
revision_sha: f80226d958d748daa0bf805ed6f69c2d41823e80
corpus_file_count: 21307
corpus_size_bytes: 5189952242
canonical_inventory_sha256: debc65e57ca9f6d06092f74c380f1627ffb8e9ce8767b520b8f7f654acdc9a16
eligible_task_root: recognition
recognition_case_count: 1790
scenario_count: 41
scenario_inventory_sha256: 9b62adf2e5bd38ec36b7abd2d5d6313c73b14e713622994aa10831800bab34b4
```

Production entrypoints first run the accepted acquisition verifier and accept no caller-supplied
corpus root, policy, or verification result. Test-only seams remain explicit and do not widen the
production boundary.

# Implementation

The adapter requires exact answer/image/question triplets, closed task/subtask/scenario topology,
12-character lowercase hexadecimal stems, safe relative paths, strict UTF-8 text, bounded regular
files, and full bounded Pillow image decoding. It rejects symlinks/reparse points, missing or
ambiguous triplets, unknown scenarios, malformed text/images, topology drift, acquisition drift,
policy drift, and noncanonical manifests.

Source filename extensions remain case-sensitive provenance facts. Actual image encoding is
detected independently because the accepted corpus contains extension/encoding mismatches:

```yaml
source_extension_counts:
  .JPG: 186
  .jpeg: 34
  .jpg: 1370
  .png: 200
detected_encoding_counts:
  JPEG: 1770
  PNG: 20
source_extension_detected_encoding_counts:
  .JPG|JPEG: 186
  .jpeg|JPEG: 34
  .jpg|JPEG: 1350
  .jpg|PNG: 20
  .png|JPEG: 200
```

The hash-pinned policy freezes CPython 3.12 / Unicode 15.0.0, NFKC-for-selection-only behavior,
Han and Latin rules, numeric and mixed-language thresholds, exact Chinese and English scenario
allowlists, source topology, prompt hashes, extension/encoding inventories, expected classifier
counts, and nonclaims. Original answer bytes remain the future scoring input; normalized text is
used only in memory for classification and is never persisted by this gate.

# Evidence Shape

The deterministic manifest contains source-relative triplet paths, content hashes, source/case
references, detected image format, selection statistics, raw rules, guarded candidate labels,
policy/source/scenario seals, and aggregate counts. It contains no source bytes, question or answer
text, absolute runtime path, provider output, credential, or assigned evaluation role.

Every case has `evaluation_role: null`, `role_eligible: false`, and
`internal_evaluation_only: true`. The manifest is therefore internal quarantine evidence, not a
canonical authority registry or release benchmark.

# Real Runtime Proof

The authorized local-real test verified the complete accepted acquisition, decoded and classified
all 1,790 recognition triplets, wrote a hash-only manifest, reloaded it through the strict
validator, and rebuilt the source evidence to prove deterministic equality. The observed extension
and detected-encoding matrix above is sealed as anti-drift evidence rather than forcing incorrect
extension-derived image semantics.

# Checks

```yaml
focused_unit_tests: 15_passed_1_platform_symlink_skip
ccocrv2_regression_tests: 84_passed_10_skipped_1_local_real_deselected
authorized_real_corpus_test: 1_passed_1790_cases
ruff_check: passed
ruff_format_check: passed
pyright_strict: 0_errors
mypy_focused: passed
gate_files_git_diff_check: passed
repository_make_check:
  format_ruff_pyright_mypy_tools: passed
  blocking_preexisting_debt: MIG01_legacy_content_reference_count_743_observed_742_expected
repository_make_test_after_clean_runtime_commit:
  passed: 8899
  skipped: 46
  failed_preexisting: 4
  failure_breakdown:
    MIG01_legacy_content_reference_count_743_observed_742_expected: 3
    CI_install_ci_count_6_observed_5_expected: 1
pre_commit_on_gate_files: passed
independent_source_review: required_before_acceptance
```

# Acceptance Matrix

```yaml
pinned_acquisition_verified_before_source_evidence: PASS
recognition_only_topology_enforced: PASS
all_1790_triplets_accounted: PASS
exact_scenario_and_prompt_inventory_enforced: PASS
image_bytes_fully_decoded: PASS
source_extension_not_treated_as_encoding_truth: PASS
provider_independent_classifier: PASS
original_ground_truth_not_persisted: PASS
hash_only_repository_safe_evidence: PASS
deterministic_manifest_rebuild: PASS
roles_unassigned_and_ineligible: PASS
public_or_release_authority_not_granted: PASS
```

# Nonclaims

- per-asset rights resolved;
- source-document grouping resolved;
- Chinese, English, numeric-dense, or mixed-language authority granted;
- calibration, candidate, or holdout roles assigned;
- benchmark or release authority granted;
- provider execution or OCR quality measured;
- mandatory slice coverage complete;
- production readiness;
- Kernel-P-Phase6 complete.

# Next Boundary

An independent source review must verify the fail-closed topology, policy pin, content/path safety,
classifier rules, real-corpus aggregate facts, role isolation, and manifest reconstruction before a
separate record-acceptance gate may mark this implementation accepted.

# HF01 Policy Binding And Safe Publication

HF01 closes the three blockers identified by the independent source review without granting role,
benchmark, or release authority:

- every case now binds the classifier policy id and exact policy SHA256 into both the persisted case
  and `case_rank_sha256` identity;
- publication rejects the acquisition quarantine tree, acquisition receipt, classifier policy, and
  unrelated existing targets before source reconstruction, then validates staged evidence before
  atomic replacement;
- focused negative tests now cover missing triplet planes, ambiguous image stems, unsupported image
  extensions, Unicode database drift, protected or unrelated outputs, reconstruction drift, staged
  validation failure, and temporary-file cleanup.

The writer performs two independent source reconstructions before publication and requires exact
equality. This closes the verify-to-publish drift window for the bounded local writer without
turning the source corpus or control-plane assets into replaceable output targets.

## HF01 Checks

```yaml
focused_unit_tests: 25_passed_1_platform_symlink_skip_1_local_real_deselected
ccocrv2_control_chain_regression: 94_passed_10_skipped_1_local_real_deselected
authorized_real_corpus_test:
  result: 1_passed_26_deselected
  recognition_cases: 1790
  repeated_source_reconstruction: passed
ruff_check: passed
ruff_format_check: passed
pyright_strict: 0_errors
mypy_focused: passed
repository_make_check:
  format_ruff_pyright_mypy_tools: passed
  blocking_preexisting_debt: MIG01_legacy_content_reference_count_743_observed_742_expected
repository_make_test_after_clean_HF01_implementation_commit:
  passed: 8909
  skipped: 46
  failed_preexisting: 4
  failure_breakdown:
    MIG01_legacy_content_reference_count_743_observed_742_expected: 3
    CI_install_ci_count_6_observed_5_expected: 1
independent_HF01_source_review: required_before_acceptance
```

## HF01 Acceptance Matrix

```yaml
case_rank_identity_binds_classifier_policy_id: PASS
case_rank_identity_binds_classifier_policy_sha256: PASS
protected_quarantine_and_control_plane_outputs_rejected: PASS
unrelated_existing_output_rejected: PASS
source_reconstruction_drift_rejected_before_publish: PASS
staged_manifest_validated_before_atomic_replace: PASS
publication_failure_leaves_no_partial_or_temporary_output: PASS
missing_ambiguous_and_unsupported_triplet_inputs_fail_closed: PASS
unicode_runtime_drift_fails_closed: PASS
real_1790_case_reconstruction: PASS
roles_and_release_authority_remain_unassigned: PASS
```
