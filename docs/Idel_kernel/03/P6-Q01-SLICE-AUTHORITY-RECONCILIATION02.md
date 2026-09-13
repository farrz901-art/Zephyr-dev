---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION02
phase: Kernel-P-Phase6
name: OCR Slice Authority Reconciliation 02
mode: Benchmark_Authority_Implementation_Gate
status: implemented_pending_review
baseline_sha: 2c85bd5d8950e1df77d24f7c3fabf52d1d47eebe
accepted_sha: pending_review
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
corpus_authority_file_sha256: ee513dfde0da4d6bcdac24fe07218628873d477dd2b6bca309b2955cd029354e
```

The pre-reconciliation slice/corpus/policy hashes remain frozen in the accepted PureDocBench
bundle. RECONCILIATION02 does not rewrite those historical evidence seals. The role-count manifest
contract keeps its existing authority gate identifier while the current canonical registry has a
separate RECONCILIATION02 gate identifier.

The legacy `supplemental_authority` lookup remains limited to the exact OCR-D/scan pair. It is not
expanded into parallel dataset/slice arrays that could imply a Cartesian authorization. Exact
PureDocBench clean/degraded authority is carried by the reconciliation block and each slice
definition's dataset binding.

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
