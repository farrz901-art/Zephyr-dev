---
goal_id: Kernel-P-Phase6-P6-Q01-CORD-NUMERIC-CLASSIFIER01
phase: Kernel-P-Phase6
name: CORD v2 Ground-Truth Numeric-Dense Classifier
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: 78c79c060fdfc3db07c156e7e4543800d46a9459
accepted_sha: pending_review
record_only: false
---

# Scope

This gate freezes a reference-side `numeric_dense` classifier for the already accepted CORD v2
development inventory. It proves usable numeric-dense positive counts for the CORD calibration
and candidate roles without downloading data, invoking an OCR provider, reading test holdout
ground truth, or changing the mandatory OCR slice authority.

This is a dataset-specific classifier and membership-evidence gate under
`Kernel-P-Phase6-P6-Q01-SLICE01`. It is not the later slice-authority reconciliation gate.

# Baseline

Implementation started from `master` at
`78c79c060fdfc3db07c156e7e4543800d46a9459`.

The pre-existing dirty
`docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md` is user-owned workspace state. This gate
does not modify, stage, or use that dirty byte state as acceptance evidence.

# Source Reality

The accepted CORD adapter provides 900 development candidates:

- 800 `train` cases bound to `calibration`;
- 100 `validation` cases bound to `candidate`;
- `test` remains a sealed holdout and is rejected by the accepted adapter path.

The existing adapter output contains input and ground-truth hashes but intentionally does not
persist ground-truth text or numeric statistics. Modifying its accepted worker would reopen its
runtime-profile and evidence hashes. This gate therefore adds a separate pinned classifier worker
that imports the accepted adapter worker only after verifying its source hash, reuses the accepted
fixed PyArrow runtime, and runs under both worker read leases.

# Frozen Classifier Policy

The checked-in policy is
`benchmarks/registry/kernel_p_phase6_cord_numeric_dense_classifier_policy.json`.

The policy uses only canonical CORD ground-truth text:

- Unicode NFKC normalization;
- non-empty Unicode whitespace tokens;
- Unicode decimal characters;
- integer basis-point ratios with floor rounding;
- all predicates must pass.

The frozen positive predicates are:

- at least 32 alphanumeric characters;
- at least 12 tokens;
- at least 12 numeric tokens;
- at least 24 numeric characters;
- numeric-token ratio at least 3,000 basis points;
- numeric-character ratio at least 2,000 basis points.

Ground-truth content determines the positive label, as required for a reference-side content-risk
slice. It does not participate in rank ordering. Positive cases are ranked by a fixed SHA256 seed
plus dataset, revision, split, source case ref, and input hash. At most 25 cases per development
role are included in the checked-in exact membership evidence.

Provider output, provider numeric output, provider errors, and holdout data are forbidden inputs.

# Implementation

The control module:

`packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_cord_numeric_classifier.py`

The isolated worker:

`tools/_kernel_p_phase6_cord_numeric_classifier_worker.py`

The implementation:

- rebuilds and validates the accepted CORD adapter development inventory;
- validates the accepted runtime and complete runtime bundle closure;
- leases the classifier worker, accepted adapter worker, and runtime files during execution;
- rejects network/device paths, links, source drift, schema drift, and holdout files;
- cross-checks every classifier case against the accepted adapter input/GT hashes;
- recomputes ratio arithmetic and the frozen classifier decision in the control process;
- selects exact positive development members without GT-based ranking;
- persists no image bytes or ground-truth text;
- emits no provider result or public artifact.

# Development Evidence

The checked-in evidence is:

`benchmarks/registry/kernel_p_phase6_cord_numeric_dense_development_evidence.json`

Observed accepted-source counts:

| Role | Split | Total | Numeric-dense positives | Selected evidence members |
| --- | --- | ---: | ---: | ---: |
| calibration | train | 800 | 298 | 25 |
| candidate | validation | 100 | 31 | 25 |

Evidence seals:

```yaml
classification_case_set_sha256: b68833a34cd4f547367141c6db82e0c507012d7c2d7fac410541981589dc1b04
evidence_sha256: 382e191aa489999b79e74fbe9de681fdc6dad2c27e33f06cb07c85ec7a2f84b7
policy_sha256: 5a951145041e3f38171d06bda02b9aaf066ec2447dc87d325a869c2f51fc918e
worker_source_sha256: 9e6c89094dfd809135a635f48031810de353db38f0239ee46835457995a14ee0
```

An initial local development scan showed that a lower proposed threshold classified nearly the
entire receipt domain. That proposal was not accepted or persisted as authority evidence. The
final policy above was frozen only after increasing the absolute count and density predicates; it
retains positive cases in both development roles without equating `receipt` with `numeric_dense`.
No provider output or holdout data informed this decision.

# Validation And Negative Proof

Focused tests prove:

- exact policy byte/hash closure;
- all classifier predicates are mandatory;
- Unicode full-width decimal normalization is deterministic;
- checked-in counts and membership hashes validate;
- selected members contain hashes and numeric statistics, not GT text;
- `train/validation` are the only accessed source splits;
- forged policy positives are rejected even after resealing;
- unexpected provider fields are rejected even after resealing;
- policy-byte drift is rejected;
- the main OCR slice authority remains blocked for `numeric_dense`;
- a real external run repeated twice equals the checked-in evidence byte-for-byte.

The explicit local-real run passed `10` tests. A pre-existing Windows ACL warning prevented pytest
from writing its repository cache directory, so the authorized test basetemp used
`E:\Zephyr_Runtime\work`. The test result itself passed.

# Acceptance Matrix

| Check | Result |
| --- | --- |
| accepted CORD adapter boundary reused | PASS |
| accepted adapter worker/profile unchanged | PASS |
| frozen reference-side numeric policy | PASS |
| provider-derived classification forbidden | PASS |
| calibration positive count proven | PASS |
| candidate positive count proven | PASS |
| exact selected development membership sealed | PASS |
| input and GT hashes bound to adapter candidates | PASS |
| GT text not persisted | PASS |
| provider not executed | PASS |
| test holdout not accessed | PASS |
| repeated local-real result deterministic | PASS |
| main slice authority unchanged | PASS |
| no dependency or lockfile change | PASS |

# Nonclaims

- complete mandatory OCR slice coverage
- accepted `numeric_dense` release authority
- holdout membership
- sealed holdout evaluation
- OCR provider execution or quality
- provider threshold freeze
- OCR-D or Chinese corpus authority
- OCR release readiness
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Independent source review must verify the classifier semantics, threshold distinction from the
receipt domain, worker isolation, accepted-adapter binding, exact arithmetic, evidence seals,
development-role counts, GT non-persistence, provider independence, and holdout non-access.

After acceptance, the planned next gate remains
`Kernel-P-Phase6-P6-Q01-OCRD-TERMS-SELECTOR01`. The main mandatory-slice authority must remain
unchanged until `Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION01`.
