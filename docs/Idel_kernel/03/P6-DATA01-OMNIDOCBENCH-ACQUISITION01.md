# Kernel-P-Phase6 DATA01 OmniDocBench Acquisition Verification HF02

---
goal_id: Kernel-P-Phase6-DATA01-OMNIDOCBENCH-ACQUISITION01-HF02
phase: Kernel-P-Phase6
name: OmniDocBench Strict Receipt And Bounded Tree Verification Hotfix
mode: Dataset_Acquisition_Strict_Receipt_And_Bounded_Tree_Hotfix
status: accepted
baseline_sha: 7b839302f10de839559adc238ed5e16d6d81a385
accepted_sha: d174783b3c47b821161fce02cbd7d76c99ff5d4c
record_only: false
---

## Scope

This gate performs the controlled external-runtime acquisition authorized by the accepted
`Kernel-P-Phase6-DATA01-OMNIDOCBENCH-TERMS01` decision. It downloads one immutable
OmniDocBench revision into the Windows E: runtime plane, validates every selected file against the
pinned upstream manifest, persists non-public acquisition evidence, and adds an offline verifier
for later independent revalidation.

This gate establishes corpus acquisition evidence only. It does not establish benchmark quality
authority, thresholds, parser/model quality, release authority, Phase6 completion, or production
readiness.

HF02 closes the independent HF01 source-review findings. It makes the repository receipt a strict
typed and canonical JSON contract and makes external dataset tree inspection stream-bounded and
manifest-directed instead of recursively enumerating arbitrary unexpected subtrees.

## Pinned Source And Terms

```yaml
dataset_id: omnidocbench
repository_id: opendatalab/OmniDocBench
revision: aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec
selection:
  - OmniDocBench.json
  - images/*
terms_decision_sha256: 82824f2cc4782d56bc953e8bcd5defdec7a1d3933b06a00f09f92ad56f8c341e
terms_source_sha256: 9ac999a6615ae74009c997c4ddc8a72c52423c2b0384235b4126bdc213576e81
license_decision: restricted_internal_research
commercial_use_allowed: false
redistribution_allowed: false
public_artifact_allowed: false
```

Before download, the pinned official terms bytes and revision metadata were revalidated against the
accepted decision. The selected upstream file manifest also matched all repository-pinned facts:

```yaml
expected_file_count: 1652
expected_size_bytes: 1488530162
file_manifest_sha256: 4231d09d30226f7669cf1ea3e6a4eed5416f19bfdf0952e41eb84c1ffa105b00
```

An authorized operator explicitly acknowledged the pinned research-only, non-commercial,
non-public, and non-redistributable boundary before acquisition.

## Implementation Summary

The DATA01 acquisition helper now supports bounded transient download retries:

- connection, transport, and truncated-transfer failures are retried;
- HTTP `408`, `425`, `429`, and `5xx` responses are retried;
- retry delays are deterministic and bounded to `1`, `2`, and `4` seconds;
- each partial file is removed before retry;
- retry exhaustion fails closed after four attempts;
- non-retryable HTTP responses, Content-Length drift, file size drift, SHA256 drift, registry drift,
  and legal-policy drift still fail immediately.

The new offline verifier:

- reads no network resource;
- rejects symlink/junction or non-regular control manifests;
- reads manifests through a bounded stream;
- rejects duplicate or unknown JSON keys;
- binds `file_manifest.json` to the repository registry;
- binds `acquisition_manifest.json` to the exact terms decision and legal policy;
- rejects missing, additional, case-colliding, linked, or mutated corpus files;
- recomputes SHA256 for every selected file;
- reports control-manifest hashes without claiming benchmark quality authority.

HF01 hardens the verifier against self-consistent control-plane tampering and unstable reads:

- a repository-owned acquisition receipt binds the original acquisition timestamp, immutable
  revision, selected corpus aggregate hash, both exact control-manifest byte hashes, terms-decision
  SHA256, and non-public legal policy;
- the production verifier always uses the fixed repository receipt path; callers cannot inject an
  alternate trust anchor;
- control manifests are parsed and hashed from the same bounded byte snapshot;
- both control manifests and the receipt are re-read after corpus validation and must remain
  byte-identical for the duration of verification;
- every corpus file is opened with path/handle identity checks and its declared size is checked
  before bulk hashing;
- hashing reads no more than the declared size plus one byte and rejects size, identity, or file
  metadata drift.

The receipt contains hashes and acquisition policy only. It contains no corpus page, annotation,
selected-file path list, secret, signed URL, or restricted source payload.

HF02 adds the following fail-closed invariants:

- every receipt string, integer, boolean, timestamp, and SHA256 field is validated with exact JSON
  type semantics before semantic comparison;
- Python-equivalent but JSON-invalid substitutions such as `false` to `0` and integer counts to
  equal-valued floats are rejected;
- receipt bytes must equal the repository canonical JSON encoding, including stable key order,
  indentation, and LF termination;
- acquired tree inspection uses streaming `os.scandir` rather than recursive `rglob`;
- only parent directories derived from registered data and allowed control paths may be entered;
- an unexpected file or directory fails immediately without descending into that subtree;
- observed nodes cannot exceed the exact manifest-derived file, control, and directory bound;
- inaccessible directories and non-regular nodes fail through `Data01ValidationError`.

The CLI exposes this verifier through:

```text
--verify-acquired omnidocbench
--acknowledge-restricted-research <terms-decision-sha256>
```

## Runtime Acquisition

```yaml
runtime_root: E:\Zephyr_Runtime\benchmarks
destination: E:\Zephyr_Runtime\benchmarks\omnidocbench\aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec
retrieved_at: 2026-07-25T14:49:36.189178Z
source_files:
  count: 1652
  bytes: 1488530162
control_files:
  file_manifest.json:
    bytes: 334139
    sha256: d3445674f994e0bd15fd0e65d843e0224724bc1e2729ff59b4325c55b2ee56ef
  acquisition_manifest.json:
    bytes: 2351
    sha256: c6c4a9ca02743eef2bda35cf0d9a2a36edc0322e556772116f688bb2de821a89
repository_control_plane:
  acquisition_receipt:
    path: benchmarks/registry/kernel_p_phase6_omnidocbench_acquisition_receipt.json
    sha256: 5774b4b2f68da50aaaef64a61b13a05605588014944bc8488edafcdd688147d8
```

The first network run encountered a transient image download failure. It promoted no destination
and left no staging directory. After adding bounded retry behavior and focused tests, the second
run downloaded and validated the complete selection before atomically promoting the destination.

No corpus page, annotation, file list, credential, signed URL, or restricted source payload was
written into the repository.

## Offline Revalidation

The promoted destination was revalidated in a separate no-network command after acquisition:

```yaml
schema_version: kernel_p_phase6_data01_acquired_verification_v2
dataset_id: omnidocbench
revision_or_release: aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec
file_count: 1652
size_bytes: 1488530162
file_manifest_sha256: 4231d09d30226f7669cf1ea3e6a4eed5416f19bfdf0952e41eb84c1ffa105b00
file_manifest_control_sha256: d3445674f994e0bd15fd0e65d843e0224724bc1e2729ff59b4325c55b2ee56ef
acquisition_manifest_sha256: c6c4a9ca02743eef2bda35cf0d9a2a36edc0322e556772116f688bb2de821a89
acquisition_receipt_sha256: 5774b4b2f68da50aaaef64a61b13a05605588014944bc8488edafcdd688147d8
control_snapshot_consistent: true
restricted_terms_decision_sha256: 82824f2cc4782d56bc953e8bcd5defdec7a1d3933b06a00f09f92ad56f8c341e
public_artifact_allowed: false
quality_authority_claimed: false
```

The verifier recomputed all selected file hashes from the promoted destination rather than relying
on the acquisition process return value. The run was offline and read the fixed repository receipt
as its acquisition trust anchor.

## Test And Check Evidence

```yaml
focused_pytest:
  path: packages/zephyr-ingest/src/zephyr_ingest/tests/test_kernel_p_phase6_data01.py
  result: 92_passed_2_skipped
focused_DATA01_and_DocLayNet_regression: 132_passed_4_skipped
ruff_check: PASS
ruff_format_check: PASS
pyright_focused: PASS
mypy_focused: PASS
upstream_terms_verification: PASS
upstream_file_manifest_verification: PASS
real_external_runtime_acquisition: PASS
offline_promoted_dataset_revalidation: PASS
```

Focused tests cover restricted-terms propagation, acquisition manifest policy, atomic no-promotion
on failure, bounded transient retry, retry exhaustion cleanup, offline full-manifest verification,
truth-file tamper rejection, legal-policy tamper rejection, acquisition timestamp tamper rejection,
control-manifest mutation during verification, declared-size rejection before bulk hashing,
wrong-but-Python-equal receipt type rejection, noncanonical receipt rejection, fail-fast unexpected
directory rejection without descent, CLI action isolation, and read-only verification dispatch.

Repository-wide gates were also executed:

```yaml
make_check:
  ruff_format_packages: PASS
  ruff_check_packages: PASS
  pyright_repository: PASS
  mypy_899_source_files: PASS
  check_tools: PASS
  mig01_inventory: FAIL_PREEXISTING_TRUST_HASH_DRIFT
  mig01_expected_sha256: 8b42400f9289f8a4ade19dfbc46b4643c2a10eab3cebd0ef8569337c701dbaf2
  mig01_observed_worktree_sha256: 0598ac0a34e29df3b5117b58e921ccdaca0f93262e089023eea6f2ce5cb1e9bd
make_test:
  passed: 8175
  skipped: 23
  failed: 4
  failures:
    - three MIG01 tests inherit the same pre-existing stale inventory trust hash
    - one parallel Windows MinerU interrupt-cleanup timing failure
  isolated_MinerU_reruns: 3_of_3_PASS
```

The MIG01 expected hash was last accepted before later checked-in Phase6 entry/DATA01 records
changed legacy-governance document content. The ACQUISITION01 implementation and record introduce
no deprecated route-namespace reference. The unrelated pre-existing local edit in
`00_KERNEL_P_PHASE6_MASTER_PLAN.md` was preserved and not staged. Updating the MIG01 trust root is a
separate reconciliation gate, not part of this acquisition.

## Acceptance Matrix

```yaml
baseline_matches_TERMS01_acceptance: PASS
operator_research_only_acknowledgement_recorded: PASS
pinned_revision_verified: PASS
pinned_terms_bytes_verified: PASS
pinned_upstream_file_manifest_verified: PASS
external_runtime_plane_only: PASS
complete_selected_corpus_downloaded: PASS
file_count_matches: PASS
size_matches: PASS
all_selected_file_hashes_match: PASS
file_manifest_persisted: PASS
acquisition_manifest_persisted: PASS
terms_decision_SHA_persisted: PASS
atomic_no_partial_promotion: PASS
transient_download_retry_bounded: PASS
retry_exhaustion_fails_closed: PASS
offline_revalidation_available: PASS
offline_promoted_dataset_revalidation_passed: PASS
repository_acquisition_receipt_bound: PASS
caller_supplied_trust_anchor_forbidden: PASS
retrieved_at_tamper_rejected: PASS
control_manifest_snapshot_consistent: PASS
oversized_file_rejected_before_bulk_hash: PASS
receipt_JSON_types_strict: PASS
receipt_canonical_bytes_required: PASS
unexpected_directory_fail_fast: PASS
unexpected_subtree_not_traversed: PASS
manifest_derived_tree_node_bound: PASS
restricted_source_artifacts_not_in_repository: PASS
commercial_use_not_claimed: PASS
redistribution_not_claimed: PASS
benchmark_quality_authority_not_claimed: PASS
Phase6_complete_not_claimed: PASS
production_readiness_not_claimed: PASS
```

## Nonclaims

- No commercial use or corpus redistribution.
- No public CI artifact containing OmniDocBench pages or annotations.
- No parser, OCR, layout, table, formula, or reading-order quality conclusion.
- No benchmark threshold or release-blocking authority.
- No model/provider quality authority.
- No DATA01 completion claim; required initial corpora remain governed separately.
- No Kernel-P-Phase6 completion or production-readiness claim.

## Next Boundary

An independent HF02 source review must verify strict receipt field types, canonical receipt bytes,
the manifest-derived directory allowlist and node bound, fail-fast unexpected-subtree handling,
same-snapshot control parsing and hashing, real external-runtime verification, terms-decision
binding, and non-public policy before record acceptance.

After acceptance, DATA01 should continue with the remaining required initial corpora and immutable
adapter/corpus evidence. Benchmark quality authority remains a later
`Kernel-P-Phase6-P6-G04A` boundary that must consume these manifests rather than infer quality from
successful acquisition.
