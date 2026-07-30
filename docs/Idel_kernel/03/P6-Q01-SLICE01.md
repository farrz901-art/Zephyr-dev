---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE01-CONTRACT01-HF01
phase: Kernel-P-Phase6
name: OCR Mandatory Slice Authority Contract
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: 16c3d6022ebfb92c337846a8716b9d3e97caaccf
accepted_sha: pending_review
record_only: false
---

# Scope

This gate freezes the authority contract for the eight mandatory P6-Q01 OCR slices:
`clean`, `degraded`, `scan`, `receipt`, `chinese`, `english`, `numeric_dense`, and
`mixed_language`.

It defines slice dimensions, admissible label evidence, forbidden provider-derived evidence,
coverage blocking, role-count evidence, holdout isolation, and public manifest safety. It does not
acquire a new corpus, implement a dataset classifier, run an OCR provider, define quality metrics
or thresholds, or access sealed holdout ground truth.

# Source Reality

The accepted P6-Q01 corpus authority currently authorizes only the bounded CORD v2 `receipt`
candidate. The CORD adapter emits only `receipt`; possible English or numeric content inside CORD
does not establish separate `english` or `numeric_dense` authority.

The benchmark framework can block promotion when mandatory slices are absent, but the checked-in
OCR quality metric and provider-promotion threshold authority is not complete. Current provider
evidence is bounded development evidence and still records execution completeness and cross-run
stability failures.

# Implementation

`benchmarks/registry/kernel_p_phase6_ocr_slice_authority.json` defines a fail-closed slice authority
registry. It is byte-bound to the accepted OCR corpus authority registry and records:

- the exact eight-slice inventory and canonical order;
- independent axes for acquisition quality, acquisition mode, document domain, language, and
  content risk;
- `receipt` as the sole `authorized_bounded_candidate`;
- seven slices as `blocked_pending_authority_data`;
- evidence kinds that may establish each slice;
- provider output, provider failure, and provider-derived language/numeric output as forbidden
  label evidence;
- multi-label classification and pre-provider label freezing;
- hash-only public label evidence and required per-role count evidence;
- fail-closed aggregate, missing-slice, holdout, synthetic-degradation, and inferred-clean rules.

`zephyr_ingest.testing.kernel_p_phase6_ocr_slice_authority` provides a strict typed loader,
closed-policy validator, slice-assignment validator, and authority-bound label-manifest
builder/validator. The label manifest revalidates the accepted selection manifest and binds the
slice registry bytes, corpus authority bytes, frozen slice policy, selection seal, selection case
set, labeled case set, and canonical label-manifest seal. Per-case evidence must use the exact
authorized evidence kind and classifier policy for its dataset and slice.

The implementation rejects unknown or duplicate keys, invalid JSON containers, malformed
identifiers and hashes, links, non-regular or multi-link files, oversized registries, path-identity
drift, corpus-registry binding drift, taxonomy reorder, definition drift, evidence-policy drift,
coverage elevation, label-policy relaxation, manifest-field drift, nonclaim removal, direct
registry-construction bypass, stale selection manifests, provider-derived evidence, blocked slice
elevation, contradictory same-axis labels, and forged authority or content seals.

# Taxonomy And Overlap

The slices are multi-dimensional labels, not one globally mutually exclusive class:

| Slice | Axis | Current authority |
| --- | --- | --- |
| `clean` | acquisition quality | blocked pending authority data |
| `degraded` | acquisition quality | blocked pending authority data |
| `scan` | acquisition mode | blocked pending authority data |
| `receipt` | document domain | bounded CORD v2 candidate |
| `chinese` | language | blocked pending authority data |
| `english` | language | blocked pending authority data |
| `numeric_dense` | content risk | blocked pending authority data |
| `mixed_language` | language | blocked pending authority data |

Cross-axis combinations are allowed, but `clean` and `degraded` are mutually exclusive.
`chinese`, `english`, and `mixed_language` are also mutually exclusive authority labels:
`mixed_language` is the explicit multi-language class rather than an alias for assigning both
single-language labels. Future dataset gates must still freeze the quantitative classifier
thresholds before provider evaluation. Absence of a `degraded` label is not evidence for `clean`.
Synthetic-only degradation cannot satisfy real degraded authority.

# Label And Holdout Policy

Development labels may be derived from ground-truth script or numeric statistics under a separately
accepted frozen classifier policy. Provider output, provider errors, provider language detection,
and provider numeric output cannot influence slice labels.

Sealed holdout ground truth remains inaccessible in this gate. Future holdout labels must be
precomputed and sealed by an authorized adapter. Before release authorization, holdout evidence is
limited to counts and hashes; no ground-truth text, provider output, absolute path, or secret-like
field may enter the public manifest.

# Coverage Contract

Every mandatory slice must eventually provide positive counts for `calibration`, `candidate`, and
`holdout`, bound to selection-manifest and label-manifest hashes. Exact minimum counts remain
`pending_dataset_authority_gates`; CONTRACT01 does not invent counts without corpus evidence.

Any missing mandatory slice blocks promotion. Aggregate results cannot mask a slice failure.
Current coverage remains incomplete by construction.

# Tests

Focused tests prove:

- exact taxonomy, axis, order, and multi-label policy;
- one authorized and seven blocked slices;
- corpus authority byte binding;
- provider-derived label and inferred-clean rejection;
- synthetic-only degraded rejection;
- sealed holdout and hash-only public evidence policy;
- role-count evidence field requirements;
- authority-bound label-manifest construction and strict round-trip validation;
- exact selection case, source, input hash, ground-truth hash, and slice assignment binding;
- label-manifest case bounds aligned with the corpus selection contract beyond registry item limits;
- same-axis conflict rejection with valid cross-axis multi-label behavior;
- provider evidence, wrong classifier, blocked slice, and stale selection rejection;
- slice-registry, corpus-registry, policy, selection, case-set, and manifest seal tamper rejection;
- nested unknown-field and direct registry-construction bypass rejection;
- coverage elevation, aggregate masking, and missing-slice relaxation rejection;
- definition, evidence, taxonomy, nonclaim, and unknown-key drift rejection;
- duplicate-key, multi-link, and oversized registry rejection.

# Acceptance Boundary

The maximum claim after independent review is:

```yaml
P6_Q01_SLICE01_CONTRACT01_HF01:
  status: mandatory_slice_taxonomy_and_authority_bound_label_manifest_contract_source_defined_and_focused_test_proven
  authorized_slice_authority:
    - receipt
  blocked_pending_authority_data:
    - clean
    - degraded
    - scan
    - chinese
    - english
    - numeric_dense
    - mixed_language
  OCR_release_readiness: blocked
```

# Nonclaims

- complete mandatory slice authority
- OCR provider quality
- OCR provider promotion
- provider runtime stability
- OCR metric registry completion
- frozen provider-promotion thresholds
- sealed holdout evaluation
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Independent source review must verify that the taxonomy and executable label-manifest path are
non-circular, provider-independent, fail-closed, corpus-bound, holdout-safe, resistant to coverage
elevation, and unable to accept stale or contradictory labels.

After review, a separate slice-data scan and legal/acquisition sequence must identify
release-authority corpora for the seven missing slices. Dataset-specific adapter gates must then
freeze classifier rules, selection evidence, label manifests, and per-role counts before provider
quality thresholds or sealed holdout evaluation.
