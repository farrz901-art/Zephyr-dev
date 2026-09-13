---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION02
phase: Kernel-P-Phase6
name: OCR Slice Authority Reconciliation 02
mode: Benchmark_Authority_Implementation_Gate
status: accepted_after_HF02
baseline_sha: 2c85bd5d8950e1df77d24f7c3fabf52d1d47eebe
latest_hotfix_sha: a59981426df8c791b98c6ff4acb5058c1613cbeb
accepted_sha: a59981426df8c791b98c6ff4acb5058c1613cbeb
record_only: false
---

# Scope

This gate reconciles the accepted PureDocBench clean/degraded authority with the canonical OCR
corpus and slice registries. It also revalidates the existing OCR-D scan and CORD receipt
authorities against current source. It does not promote unproven language or numeric slices.

# Authority Decision

```yaml
authorized_bounded_candidate:
  clean:
    dataset: puredocbench-v1.0
    classifier_policy: puredocbench-publisher-track-and-real-chain-v1
  degraded:
    dataset: puredocbench-v1.0
    classifier_policy: puredocbench-publisher-track-and-real-chain-v1
  scan:
    dataset: ocr-d-gt-vd-sbb
  receipt:
    dataset: cord-v2

blocked_pending_authority_data:
  - chinese
  - english
  - numeric_dense
  - mixed_language

mandatory_slice_coverage_complete: false
```

# Evidence Bindings

The canonical reconciliation binds the checked-in PureDocBench authority receipt, accepted role
authority and custody seals, per-role clean/degraded counts, the OCR-D scan source/adapter/role
chain, and current blocked evidence. The PureDocBench receipt is a hash-only repository evidence
projection of the accepted external bundle; it contains no case membership or ground-truth text.

```yaml
puredocbench_authority_receipt_sha256: 6ba64bbc4be2f47457907d2d36c04646f5870769f2c21e15a8b867bbc9cb6532
puredocbench_receipt_file_sha256: 07564f3dbd1a36849fcedc5cbd58986ec59efc4c9626e7332b96b3180abab385
reconciliation_file_sha256: 6bafb0ffd227ef6478d37085dc2d19bbfccb77d236a0f3474ecf1932954f8bc1
corpus_authority_file_sha256: 9fef013227704cc084bda03a4a244a5f4873ab7511b34c779289b64b5f8dd0ba
slice_authority_file_sha256: 8a3b2c92b913b9c696cb75c36f56c307924701bc6e5103220a7377f8139e8c86
```

The pre-reconciliation slice/corpus/policy hashes remain frozen in the accepted PureDocBench
bundle. RECONCILIATION02 does not rewrite those historical evidence seals. The role-count manifest
contract keeps its existing authority gate identifier while the current canonical registry has a
separate RECONCILIATION02 gate identifier.

The accepted revision-7 corpus registry uses exact per-dataset supplemental bindings rather than
parallel dataset/slice arrays. The canonical typed resolver maps OCR-D only to scan and
PureDocBench only to clean/degraded, while CORD remains bound only to receipt. Each mapping carries
its source-specific evidence contract and file/semantic hashes; no Cartesian authorization is
inferred.

# Review And Repair Chain

```yaml
implementation:
  sha: d546e6849bcc14a8123abd681e1b13bfb93abe7c
  result: source_review_findings
HF01:
  sha: 6a5c7e9f0973106de288651bbe914cb7444f9b1d
  result: typed_consumer_and_exact_binding_implemented
  review: blocked_by_two_stale_direct_consumer_tests
HF02:
  sha: a59981426df8c791b98c6ff4acb5058c1613cbeb
  result: PASS_REVIEW
  focused_review_validation: 145_passed_4_skipped
  complete_authority_work_group: 377_passed_17_skipped
```

HF02 changes only direct-consumer tests and its implementation record. It confirms that global
coverage is clean/degraded/scan/receipt while OCR-D's dataset-specific authority remains scan-only.

# Remaining Blockers

- CC-OCR-V2 remains internal quarantine evidence: benchmark authority is false, release authority
  is false, and source grouping is unresolved.
- The CORD numeric classifier remains development inventory only.
- The Chinese synthetic corpus remains controlled regression evidence only.
- Historical Newspapers remains blocked for its rejected work-identity chain and is not used to
  weaken the accepted OCR-D scan authority.

# Validation

- Canonical registry loaders bind exact files, schemas, revisions, decisions, evidence hashes, and
  fail-closed nonclaims.
- Tests reject PureDocBench receipt drift, scan authority drift, blocker elevation, threshold or
  mandatory-coverage elevation, and supplemental corpus/slice binding drift.
- Existing CORD selection cannot borrow supplemental scan or PureDocBench authority.
- Existing PureDocBench and scan authority builders remain compatible with their accepted evidence
  contracts.
- Direct CORD adapter and OCR-D terms consumers are reconciled to revision 7 without weakening
  runtime-profile, terms, blocked-slice, or dataset-specific authority assertions.

# Nonclaims

- mandatory slice coverage complete
- Chinese, English, numeric-dense, or mixed-language release authority
- holdout membership publication or holdout ground-truth access
- holdout evaluation
- OCR provider execution, quality, or promotion
- frozen quality thresholds
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Complete bounded authorities for Chinese, English, numeric-dense, and mixed-language slices before
`P6-Q01-THRESHOLD01`. Q01 release qualification remains blocked until all mandatory slices are
authorized and provider/candidate evidence is evaluated under the sealed protocol.
