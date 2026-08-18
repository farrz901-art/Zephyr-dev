---
goal_id: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ADAPTER-CLASSIFIER01
phase: Kernel-P-Phase6
name: PureDocBench Clean And Real-Degraded Adapter Classifier
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: 7eadee9407ed149d769932819beba1aa7000d0a7
accepted_sha: pending_review
record_only: false
---

# Scope

This gate converts the accepted PureDocBench v1.0 acquisition into deterministic, hash-only
`clean` and real-`degraded` candidate evidence. It binds the pinned release manifest, source-group
evidence, acquisition receipt, input hashes, ground-truth artifact hashes, publisher track facts,
and category/subcategory role-group boundary without assigning evaluation roles.

The gate does not grant slice authority. It does not create or inspect holdout membership, execute
an OCR provider, measure OCR quality, freeze thresholds, or change the canonical eight-slice
authority registry.

# Source Reality

The accepted external corpus is retained at:

```text
E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\corpus
```

Its accepted acquisition contains 1,475 source groups and 7,384 files totalling 37,597,189,853
bytes. Each source group binds one GT JSON plus clean, digital-degraded, real-degraded, and HTML
siblings. The pinned publisher release manifest contains 1,475 clean rows, 1,475 digital-degraded
rows, and 1,475 real-degraded rows.

The publisher's `screenshot_compressed` chain covers 200 source groups. It is excluded from the
real-degraded candidate set. The remaining 1,275 real-degraded cases carry publisher physical or
capture-chain evidence. Digital degradation is recorded as excluded and cannot satisfy real
degraded authority.

# Implementation

The implementation:

- loads a SHA-pinned adapter/classifier policy;
- snapshots the pinned release manifest, source-group evidence, and repository acquisition receipt;
- re-runs the accepted full-corpus acquisition verifier before adaptation;
- closes every release-manifest row over the matching acquisition source group;
- derives opaque source-case, source-group, role-group, and case references;
- emits input SHA/size and GT artifact SHA/size without paths, bytes, or GT text;
- forces clean and real-degraded siblings to share source-group, role-group, and GT identity;
- emits no calibration, candidate, or holdout role;
- validates exact classification counts, case ordering, seals, source coverage, and nonclaims;
- persists by atomic no-overwrite publication when explicitly requested.

# Real Evidence

The full accepted corpus was revalidated and the adapter/classifier evidence was written to:

```text
E:\Zephyr_Runtime\benchmarks\authority\puredocbench\1.0\adapter-classifier\manifest.json
```

```yaml
source_group_count: 1475
case_count: 2750
classification_counts:
  clean_candidate: 1475
  real_degraded_candidate: 1275
  digital_degraded_excluded: 1475
  screenshot_compressed_excluded: 200
role_group_count: 66
case_set_sha256: 023b9299181010bf6cb95eff402cb0d25d74e0c4ece651a28bc4e94e8825795a
manifest_sha256: d90919e94ff4ff8cb9ffae445cb2167d651fe0289cf25b210fdd43f7f144910f
provider_executed: false
authority_granted: false
```

# Safety And Boundary Proof

- The manifest contains no raw page id, relative or absolute source path, GT text, input bytes,
  provider output, provider error, or quality metric.
- Unknown or malformed tracks fail closed.
- Release/source-group path drift and page-info alignment drift fail closed.
- Case roles remain `null` and role eligibility remains false.
- Manifest validation rejects provider, role, or authority overclaims.
- Digital degradation and screenshot-compressed evidence cannot satisfy real degradation.
- The canonical OCR slice authority and reconciliation registries remain unchanged.

# Validation

```yaml
focused_unit_tests: 10_passed_1_deselected
local_real_full_corpus_test: 1_passed_8_deselected
local_real_full_corpus_duration: 347.38_seconds
real_evidence_write_duration: 208.9_seconds
terms_acquisition_slice_authority_regression: 132_passed_1_deselected
ruff: passed
pyright_strict: passed
mypy: passed
targeted_pre_commit: passed
git_diff_check: blocked_only_by_preexisting_user_owned_master_plan_trailing_whitespace
```

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted acquisition revalidated | PASS |
| all release rows close over source groups | PASS |
| clean candidates deterministic | PASS, 1,475 |
| real-degraded candidates deterministic | PASS, 1,275 |
| digital degradation excluded from real authority | PASS, 1,475 excluded |
| screenshot-compressed excluded | PASS, 200 excluded |
| source/input/GT hashes retained | PASS |
| track siblings share source and role grouping | PASS |
| hash-only manifest public-safety boundary | PASS |
| roles assigned | NOT_CLAIMED |
| sealed holdout created | NOT_CLAIMED |
| clean or degraded slice authority | NOT_CLAIMED |
| OCR provider executed | NOT_CLAIMED |
| OCR quality accepted | NOT_CLAIMED |

# Nonclaims

- Clean slice authority is not claimed.
- Degraded slice authority is not claimed.
- Digital degradation is not treated as real degradation.
- Calibration, candidate, and holdout roles are not assigned.
- A sealed holdout is not created or evaluated.
- OCR provider execution and OCR quality are not claimed.
- Mandatory slice coverage, threshold calibration, production readiness, P6-Q01 completion, and
  Kernel-P-Phase6 completion are not claimed.

# Next Boundary

An independent source review must validate source-control snapshot handling, publisher-evidence
classification, sibling grouping, hash-only output, manifest reconstruction, and no-overwrite
publication. After acceptance, a separate PureDocBench role-authority gate may assign disjoint
calibration, candidate, and sealed-holdout groups. That later gate must keep category/subcategory
groups atomic and all track siblings in the same role before `clean` or `degraded` authority can be
considered.
