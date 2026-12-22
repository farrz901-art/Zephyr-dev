---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION02-HF01
phase: Kernel-P-Phase6
name: OCR Dataset/Slice Authority Consumer Reconciliation
mode: Benchmark_Authority_Contract_Hotfix
status: implemented_pending_review
baseline_sha: d546e6849bcc14a8123abd681e1b13bfb93abe7c
accepted_sha: pending_review
record_only: false
---

# Scope

This hotfix closes the typed-consumer gap found after RECONCILIATION02. It makes the current OCR
corpus registry resolve exact dataset-to-slice authority bindings for CORD v2, OCR-D GT VD/SBB,
and PureDocBench without rewriting accepted historical evidence artifacts.

# Root Cause

The corpus authority contract was originally CORD-specific. OCR-D was later attached through one
supplemental dataset/slice binding, while PureDocBench clean/degraded authority was promoted only
in the slice registry and reconciliation payload. A canonical consumer could therefore observe
PureDocBench in current slice coverage but could not resolve it through the typed corpus authority
API. Extending the old parallel dataset/slice arrays would also have created an ambiguous
cross-product authorization.

The generic label-manifest validator remains intentionally CORD-specific. PureDocBench has a
different evidence chain, including separate development manifests and sealed holdout
commitments, so coercing it into the CORD payload would weaken rather than unify the contract.

# Implementation

- Corpus authority registry revision 7 replaces the singular supplemental binding with exact,
  ordered per-dataset bindings.
- Each supplemental binding records `dataset_id`, exact `authorized_slices`,
  `evidence_contract_id`, authority path, file hash, and semantic hash.
- `load_ocr_dataset_authority_binding_v2` resolves only bounded authority datasets.
- `resolve_ocr_dataset_slice_authority_v2` is the current typed slice consumer. It returns exact
  dataset/slice authority plus source-specific evidence contract and current corpus/slice policy
  seals.
- The slice registry independently reconciles its dataset assignments against the corpus
  registry in both directions.
- PureDocBench receipt validation now verifies both immutable file bytes and its original
  newline-canonical semantic receipt seal.
- Unknown, excluded, and cross-authorized datasets fail closed.

# Exact Authority Map

```yaml
cord-v2:
  slices: [receipt]
  evidence_contract_id: cord_case_membership_authority_v1
ocr-d-gt-vd-sbb:
  slices: [scan]
  evidence_contract_id: ocrd_scan_authority_v1
puredocbench-v1.0:
  slices: [clean, degraded]
  evidence_contract_id: puredocbench_slice_authority_receipt_v1
```

# Historical Evidence

The accepted PureDocBench authority receipt and its pre-RECONCILIATION02 corpus, slice, and policy
hashes remain unchanged. This hotfix upgrades only current authority discovery and validation; it
does not regenerate evidence or retroactively change historical claims.

# Validation

- Exact dataset-to-slice resolution is tested for CORD, OCR-D, and PureDocBench.
- Cross-authorization, unknown authority datasets, registry drift, and stale PureDocBench semantic
  seals are rejected.
- Existing CORD label-manifest and OCR-D scan consumers retain their source-specific behavior.
- Related PureDocBench, corpus, slice, and reconciliation regressions are required before review.

# Nonclaims

- mandatory slice coverage complete
- Chinese, English, numeric-dense, or mixed-language release authority
- one universal raw label-manifest schema for all datasets
- holdout ground-truth access or holdout evaluation
- OCR provider execution or quality promotion
- frozen thresholds
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Perform an independent source review of the revision-7 authority model. RECONCILIATION02 remains
pending acceptance until this hotfix is reviewed; Q01 threshold qualification remains blocked on
the still-unauthorized mandatory slices.
