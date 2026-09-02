---
goal_id: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ADAPTER-CLASSIFIER01-HF03
phase: Kernel-P-Phase6
name: PureDocBench Adapter Classifier Windows Path And Cleanup Hotfix
mode: Hotfix_Implementation_Gate
status: implemented_pending_review
baseline_sha: b467b23489befadb1530d42f9b1db18f07ad34ab
accepted_sha: pending_review
record_only: false
parent_gate: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ADAPTER-CLASSIFIER01-HF02
---

# Scope

This gate converts the accepted PureDocBench v1.0 acquisition into deterministic, hash-only
`clean` and real-`degraded` candidate evidence. It binds the pinned release manifest, source-group
evidence, acquisition receipt, input hashes, ground-truth artifact hashes, publisher track facts,
and category/subcategory role-group boundary without assigning evaluation roles.

HF01 closed independent-review findings around self-resealed manifests, degradation-label
default-allow behavior, and output contamination of accepted source/control roots. HF02 closes the
remaining review findings: source-case/source-group contract drift and the output-parent
replacement window during the full corpus scan. HF03 closes the independent HF02 review findings:
Windows extended-path aliases now share the protected-root boundary with their drive/UNC forms,
and publication cleanup no longer short-circuits after one failed cleanup operation.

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

- loads a SHA-pinned adapter/classifier policy with an explicit 30-label physical/capture
  allowlist;
- snapshots the pinned release manifest, source-group evidence, and repository acquisition receipt;
- re-runs the accepted full-corpus acquisition verifier before adaptation;
- closes every release-manifest row over the matching acquisition source group;
- derives distinct, domain-separated source-case, source-group, role-group, and case references;
- validates the complete adapter and role-isolation policy shapes rather than trusting unused JSON;
- emits input SHA/size and GT artifact SHA/size without paths, bytes, or GT text;
- forces clean and real-degraded siblings to share source-group, role-group, and GT identity;
- emits no calibration, candidate, or holdout role;
- validates exact classification counts, case ordering, seals, source coverage, the authoritative
  case-set commitment, and nonclaims;
- persists by anchored atomic no-overwrite publication when explicitly requested;
- rejects persistence inside the accepted corpus, acquisition evidence, or repository control
  plane;
- holds a Windows publication guard that prevents output-parent rename and uses a directory FD on
  platforms that support anchored relative operations;
- binds temporary and published paths to the opened inode and revalidates parent identity before
  and after the long scan, temporary write, hard-link publication, and persisted readback;
- canonicalizes recognized Win32 extended drive and UNC paths before protected-root comparison and
  rejects device or unrecognized extended namespaces before filesystem mutation;
- attempts temporary cleanup, failed-publication rollback, and publication-anchor closure
  independently, retaining the primary publication failure as the cleanup error cause.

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
policy_sha256: b9b45ea1273818604ec01ec38bd2bd33bebd98a0367c5742120c9599c6b7c5b9
case_set_sha256: 5442cad29b20afe220dd8dbc17d20928d07682d8a6298e08db0cf1d986f40840
manifest_sha256: ee61043058df8a578ab4eeadbbdf33af51c5ef0e884e2fb1bddca138f976e7c2
manifest_file_sha256: fecf1b3227f98bda444d0b2d01dd63f3134e58182e49de80f472a805982dcd51
provider_executed: false
authority_granted: false
```

# Safety And Boundary Proof

- The manifest contains no raw page id, relative or absolute source path, GT text, input bytes,
  provider output, provider error, or quality metric.
- Unknown or malformed tracks fail closed.
- Unknown real-degraded chain labels fail closed; only the pinned 30-label physical/capture
  allowlist is eligible.
- Release/source-group path drift and page-info alignment drift fail closed.
- Case roles remain `null` and role eligibility remains false.
- Manifest validation rejects provider, role, or authority overclaims.
- Public manifest validation rejects source/input/evidence drift even when an altered caller
  recomputes both self-described seals.
- Source-case and source-group references have distinct domains; siblings share both references,
  while a source group cannot silently aggregate more than one source case.
- The SHA-pinned policy loader rejects any adapter or role-isolation semantic drift.
- Digital degradation and screenshot-compressed evidence cannot satisfy real degradation.
- The writer rejects corpus, acquisition-evidence, and repository-control-plane output paths before
  scanning real source data.
- Win32 `\\?\` drive and UNC aliases cannot bypass protected-root checks, while device namespaces
  fail closed.
- A concurrent output-parent replacement is prevented on Windows and detected through anchored
  parent identity on platforms where directory rename remains possible.
- A persistent temporary-file unlink error cannot suppress published-output rollback or guard
  closure; the original publication error remains inspectable as the raised error cause.
- The canonical OCR slice authority and reconciliation registries remain unchanged.

# Validation

```yaml
focused_unit_tests: 16_passed_1_deselected
hf03_real_source_reconstruction: 1_passed_16_deselected_in_378.10_seconds
hf03_real_writer_duration: 201.93_seconds
hf03_real_writer_file_sha256_matches_hf02: true
terms_acquisition_adapter_slice_authority_regression: 285_passed_4_skipped_3_deselected
ruff: passed
pyright_strict: passed
mypy: passed
targeted_pre_commit: passed
make_tidy: passed_952_files_unchanged
make_check: static_checks_passed_blocked_only_by_existing_MIG01_742_743_inventory_debt
make_test_before_commit: 8904_passed_46_skipped_21_expected_dirty_source_failures_plus_4_existing_debt_failures
make_test_after_runtime_commit: 8925_passed_46_skipped_blocked_only_by_3_existing_MIG01_742_743_failures_and_1_existing_CI_install_6_5_failure
hf03_git_diff_check: passed
global_git_diff_check: blocked_only_by_preexisting_user_owned_master_plan_trailing_whitespace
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
| source-case and source-group domains remain distinct | PASS |
| adapter and role-isolation policy semantics enforced | PASS |
| hash-only manifest public-safety boundary | PASS |
| authoritative case-set commitment enforced | PASS |
| unknown degradation labels fail closed | PASS |
| accepted source/control roots protected from writer output | PASS |
| Win32 extended drive/UNC aliases protected | PASS |
| Windows device namespaces rejected | PASS |
| output-parent replacement prevented or detected | PASS |
| temporary and published inode identity anchored | PASS |
| cleanup attempts are independent and primary failure retained | PASS |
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

An independent HF03 source review must validate source-control snapshot handling, explicit-label
classification, authoritative case-set binding, distinct source-case/source-group semantics,
sibling grouping, complete policy validation, hash-only output, manifest reconstruction,
protected-root isolation including Win32 namespace aliases, anchored parent identity, no-overwrite
publication, and failure-safe cleanup. After acceptance, a separate PureDocBench role-authority
gate may assign disjoint
calibration, candidate, and sealed-holdout groups. That later gate must keep category/subcategory
groups atomic and all track siblings in the same role before `clean` or `degraded` authority can be
considered.
