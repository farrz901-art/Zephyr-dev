---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE01-CONTRACT01-HF03
phase: Kernel-P-Phase6
name: OCR Mandatory Slice Authority Contract
mode: Implementation_Gate
status: accepted
baseline_sha: 8432abd544cb8cf5866d325363617ab34087556c
accepted_sha: 42309fffd73449e4eb45444360c52a9544e3724c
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
closed-policy validator, canonical slice-assignment validator, authority-bound label-manifest
builder/validator, private evidence resolver, and role-count manifest builder/validator. The label
manifest revalidates the accepted selection manifest and binds the slice registry bytes, corpus
authority bytes, frozen slice policy, checked-in case-membership authority, selection seal,
selection case set, labeled case set, and canonical label-manifest seal.

Every public `evidence_ref_sha256` is derived from an exact private evidence record rather than
accepted from an opaque caller assertion. The private record binds case, dataset, revision, role,
split, source ref, input hash, ground-truth hash, slice, evidence kind, classifier policy, evidence
source kind, and evidence source hash. Private records are supplied to validation but are not
persisted in the public label manifest.

HF03 adds
`benchmarks/registry/kernel_p_phase6_ocr_slice_case_membership.json`, a hash-only membership
authority derived from the locked CORD parquet adapter. Its source evidence was generated from the
authorized external runtime plane with adapter manifest seal
`22422945e127f45661e4a9d05093ea0ac1af9cf47d6823f5b57aa09a776ad672`, candidate-set seal
`83f0409308abedc02a574777e4fef8a44706802df6c467b4813c57d4e3aadda1`, 900 observed CORD rows,
and one selected calibration plus one selected candidate membership case. The checked-in
authority contains no input bytes, ground-truth text, absolute path, provider output, or holdout
membership.

The resolver now requires exact membership across case id, role, split, source row ref, input hash,
ground-truth hash, slice assignment, selector rank, and selection-manifest seal. Binding only a
corpus file-manifest hash is no longer sufficient. A separate reconstruction validator checks the
external evidence bytes, invokes the locked adapter runtime, and compares the rebuilt adapter,
candidate, file, profile, and selection seals to the checked-in membership authority. Independent
annotation and future classifier evidence remain fail-closed until separately implemented.

The role-count manifest is derived only after label-manifest revalidation. It emits canonical rows
for all eight mandatory slices, binds the same authority/policy/selection/label seals, and reports
zero for currently uncovered slices instead of omitting them.

The implementation rejects unknown or duplicate keys, invalid JSON containers, malformed
identifiers and hashes, links, non-regular or multi-link files, oversized registries, path-identity
drift, corpus-registry binding drift, taxonomy reorder, definition drift, evidence-policy drift,
coverage elevation, label-policy relaxation, manifest-field drift, nonclaim removal, direct
registry-construction bypass, stale selection manifests, provider-derived evidence, blocked slice
elevation, contradictory same-axis labels, fabricated or absent corpus rows, input or ground-truth
hashes not present in checked membership, unresolved or all-zero evidence refs, missing,
duplicate, or unreferenced private evidence, unauthorized evidence resolvers, forged role counts,
and forged authority or content seals.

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
`chinese`, `english`, and `mixed_language` are also mutually exclusive authority labels.
`chinese` and `english` now explicitly mean predominantly single-language inputs that do not
satisfy mixed-language criteria; `mixed_language` is the explicit multiple-language/script class.
Future dataset gates must still freeze the quantitative classifier thresholds before provider
evaluation. Absence of a `degraded` label is not evidence for `clean`. Synthetic-only degradation
cannot satisfy real degraded authority.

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
- private evidence identity/source resolution and derived public evidence refs;
- real-adapter membership binding for case/source/input/ground-truth/selection identity;
- fabricated row, input hash, and ground-truth hash rejection;
- checked-in membership authority source/adaptor/candidate/file/profile seal binding;
- unapproved external source-evidence byte rejection;
- opt-in `auth_local_real` reconstruction of checked-in membership from the authorized external
  CORD corpus, locked adapter runtime, and sealed source-evidence file;
- all-zero, missing, duplicate, unreferenced, and unauthorized-resolver evidence rejection;
- exact selection case, source, input hash, ground-truth hash, and slice assignment binding;
- canonical order normalization independent of selection input order;
- calibration and candidate membership remain bounded to the checked-in adapter-derived case set;
- same-axis conflict rejection with valid cross-axis multi-label behavior;
- provider evidence, wrong classifier, blocked slice, and stale selection rejection;
- slice-registry, corpus-registry, policy, selection, case-set, and manifest seal tamper rejection;
- nested unknown-field and direct registry-construction bypass rejection;
- eight-slice role-count derivation, zero-count visibility, seal binding, and tamper rejection;
- coverage elevation, aggregate masking, and missing-slice relaxation rejection;
- definition, evidence, taxonomy, nonclaim, and unknown-key drift rejection;
- duplicate-key, multi-link, and oversized registry rejection.

# Acceptance Boundary

The maximum claim after independent review is:

```yaml
P6_Q01_SLICE01_CONTRACT01_HF03:
  status: mandatory_slice_taxonomy_real_adapter_case_membership_resolution_and_role_count_contract_source_defined_and_focused_test_proven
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
- holdout case membership authority
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Independent source review must verify that the taxonomy, checked-in case-membership authority,
private evidence resolver, executable label-manifest path, source reconstruction validator, and
role-count derivation are non-circular, provider-independent, fail-closed, corpus-bound,
holdout-safe, resistant to coverage elevation, and unable to accept stale, contradictory,
unresolved, or fabricated evidence.

After review, a separate slice-data scan and legal/acquisition sequence must identify
release-authority corpora for the seven missing slices. Dataset-specific adapter gates must then
freeze classifier rules, selection evidence, label manifests, and per-role counts before provider
quality thresholds or sealed holdout evaluation.
