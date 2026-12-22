# Kernel-P-Phase6 DATA01 OmniDocBench Terms Decision

---
goal_id: Kernel-P-Phase6-DATA01-OMNIDOCBENCH-TERMS01-HF02
phase: Kernel-P-Phase6
name: OmniDocBench Terms Dispatch And Snapshot Consistency Hotfix
mode: Hotfix_Implementation_Gate
status: accepted
baseline_sha: dbb7b12769f40329d82bdb594e0b2caf2375bae7
accepted_sha: 6ba657a5f57cf3e5259045cd7708920837273b3a
record_only: false
---

## Scope

This gate binds the OmniDocBench legal decision to one immutable dataset revision and one exact
upstream terms document. It establishes the policy that may govern a later controlled acquisition.
It does not acknowledge the terms on behalf of an operator and does not download the corpus.

The implementation stays in the DATA01 repository control plane:

- `benchmarks/registry/kernel_p_phase6_omnidocbench_terms.json`
- `zephyr_ingest.testing.kernel_p_phase6_data01`
- `tools/kernel_p_phase6_data01.py`
- focused DATA01 tests

No model, parser, provider, dependency, lockfile, public API, or runtime benchmark behavior changes
are part of this gate.

## Source Review

```yaml
repository_id: opendatalab/OmniDocBench
revision: aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec
terms_source:
  url: https://huggingface.co/datasets/opendatalab/OmniDocBench/resolve/aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec/README.md
  sha256: 9ac999a6615ae74009c997c4ddc8a72c52423c2b0384235b4126bdc213576e81
  observed_size_bytes: 13441
metadata_api:
  url: https://huggingface.co/api/datasets/opendatalab/OmniDocBench/revision/aa1ee96d106dbe53d0ae59474d75c6e6d9b53fec
  repository_match: true
  revision_match: true
  cardData_status: absent_at_pinned_revision
  machine_readable_license_id: null
selected_manifest:
  file_count: 1652
  expected_size_bytes: 1488530162
  file_manifest_sha256: 4231d09d30226f7669cf1ea3e6a4eed5416f19bfdf0952e41eb84c1ffa105b00
```

The pinned README states that the dataset is for research purposes only and not for commercial
use. The pinned revision does not expose a machine-readable license identifier through the
official dataset API. Zephyr therefore does not infer a broader grant from a mutable website badge,
a historical discussion, or a license used by a different revision.

## Decision

```yaml
effective_license_id: LicenseRef-OmniDocBench-Research-Only-2026
decision: restricted_internal_research
internal_research_use_allowed: true
commercial_use_allowed: false
redistribution_allowed: false
public_source_artifacts_allowed: false
operator_acknowledgement_required: true
operator_acknowledgement_recorded_by_this_gate: false
```

The decision is intentionally conservative because the source documents retain upstream copyright
and the pinned dataset source provides a use restriction rather than a complete machine-readable
license grant.

## Implementation

- The terms decision is a strict JSON contract with exact keys and an immutable code trust root.
- The contract pins repository, revision, terms URL, terms SHA256, metadata API URL, effective
  license decision, prohibited publication boundaries, and nonclaims.
- Restricted acquisition authorization now validates that OmniDocBench registry facts still match
  the checked-in terms decision before an explicit operator acknowledgement of that decision's
  exact SHA256 can authorize network acquisition.
- Every exported acquisition, authorization, planning, and manifest API carries the exact decision
  SHA256. A bare boolean cannot authorize restricted acquisition or create acknowledgement
  evidence.
- The generic acquisition dispatcher validates the restricted-terms argument before selecting any
  dataset-specific acquisition implementation. Non-Omni terms input cannot be silently discarded
  by the DocLayNet branch.
- The acquisition manifest persists the validated SHA supplied by the caller; it does not infer an
  acknowledgement and populate a hash after receiving a boolean.
- Decision parsing, trust-root validation, upstream verification, and the reported decision SHA256
  operate on one file-byte snapshot.
- Future restricted acquisition manifests use
  `kernel_p_phase6_data01_acquisition_v3` and include
  `restricted_terms_decision_sha256`.
- `--verify-omnidocbench-terms` performs a read-only network verification of the pinned README
  bytes, required restriction phrases, repository ID, revision, and machine-readable license
  absence.
- The metadata verifier binds `cardData` presence to the pinned revision. The official response
  currently omits `cardData`, and the exact README has no dataset-card front matter; that absence is
  recorded explicitly rather than silently converted into a license value. A future presence-state
  change requires renewed legal review.
- The verification action is mutually exclusive with every other DATA01 action. It records neither
  an acknowledgement nor an acquisition.

## Runtime Verification

The real read-only verification returned:

```yaml
terms_source_sha256: 9ac999a6615ae74009c997c4ddc8a72c52423c2b0384235b4126bdc213576e81
terms_decision_sha256: 82824f2cc4782d56bc953e8bcd5defdec7a1d3933b06a00f09f92ad56f8c341e
metadata_api_card_data_status: absent_at_pinned_revision
machine_readable_license_id: null
decision: restricted_internal_research
operator_acknowledgement_recorded: false
dataset_acquisition_claimed: false
benchmark_quality_authority_claimed: false
external_runtime_write: false
```

The existing DATA01 upstream verifier also reconfirmed the selected 1,652-file manifest, expected
size, and manifest SHA at the pinned revision.

## Acceptance Matrix

```yaml
official_repository_and_revision_pinned: PASS
official_terms_bytes_SHA256_pinned: PASS
research_only_notice_verified: PASS
noncommercial_notice_verified: PASS
machine_readable_license_absence_recorded: PASS
conservative_effective_license_decision: PASS
commercial_use_blocked: PASS
redistribution_blocked: PASS
public_source_artifacts_blocked: PASS
operator_acknowledgement_still_required: PASS
operator_acknowledgement_bound_to_current_decision_SHA: PASS
bare_boolean_authorization_removed_from_exported_APIs: PASS
generic_dispatch_validates_terms_before_specialized_dispatch: PASS
non_Omni_terms_argument_not_silently_ignored: PASS
manifest_records_caller_supplied_validated_decision_SHA: PASS
full_upstream_verifier_uses_one_decision_file_snapshot: PASS
metadata_cardData_presence_bound_to_pinned_revision: PASS
missing_cardData_not_silently_conflated_with_license_value: PASS
operator_acknowledgement_not_falsely_recorded: PASS
restricted_acquisition_binds_terms_decision_SHA: PASS
CLI_terms_verification_read_only: PASS
CLI_action_exclusivity_preserved: PASS
selected_manifest_revision_reverified: PASS
corpus_downloaded_by_this_gate: false
external_runtime_written_by_this_gate: false
benchmark_quality_authority: NOT_CLAIMED
DATA01_complete: NOT_CLAIMED
Phase6_complete: NOT_CLAIMED
production_readiness: NOT_CLAIMED
```

## Nonclaims

- No operator or organization legal acceptance is recorded by this gate.
- No OmniDocBench corpus acquisition or external runtime materialization is claimed.
- No public redistribution, commercial use, source-page publication, or public CI corpus artifact
  is permitted.
- No parser, OCR, layout, table, formula, reading-order, model, or end-to-end quality is proven.
- No benchmark threshold, release authority, DATA01 completion, Phase6 completion, or production
  readiness is claimed.

## Next Boundary

An independent source review must verify the TERMS01-HF02 implementation, generic dispatch
short-circuit behavior, complete-verifier snapshot consistency, and the conservative legal boundary
before record acceptance.

After acceptance, `Kernel-P-Phase6-DATA01-OMNIDOCBENCH-ACQUISITION01` may perform controlled
external-runtime acquisition only when an authorized operator explicitly acknowledges the pinned
research-only terms. That acquisition must preserve the terms decision SHA in its acquisition
manifest and must not publish source pages or annotations.
