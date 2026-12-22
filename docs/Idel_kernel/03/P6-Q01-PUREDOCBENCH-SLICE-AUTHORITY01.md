---
goal_id: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-SLICE-AUTHORITY01
phase: Kernel-P-Phase6
name: PureDocBench Clean And Real-Degraded Slice Authority
mode: Implementation_Gate
status: accepted
baseline_sha: a7ce60e9e4e70c2c174f7bab8990f8d24ac6b2fd
accepted_sha: 3c0da90fb7d59ba0d28d2ce84d9d138202429248
record_only: false
---

# Scope

This gate converts the accepted PureDocBench adapter/classifier, role assignment, and holdout
custody evidence into dataset-scoped `clean` and real-acquisition `degraded` OCR slice authority
artifacts. It creates canonical role-count envelopes for calibration, candidate, and holdout while
keeping holdout membership sealed. It does not promote the global slice registry or run an OCR
provider.

# Source Chain

The implementation reconstructs and validates the accepted PureDocBench role-authority manifest
from its pinned source evidence and binds the accepted public custody receipt. The accepted source
chain provides 2,750 cases grouped by source document:

| Role | Clean | Real degraded | Total |
| --- | ---: | ---: | ---: |
| calibration | 225 | 193 | 418 |
| candidate | 1,026 | 889 | 1,915 |
| holdout | 224 | 193 | 417 |

The `degraded` cases are the accepted publisher real capture/physical degradation subset. The 200
digital-only screenshot-compressed cases remain excluded and do not satisfy degraded authority.

# Implementation

`kernel_p_phase6_puredocbench_slice_authority.py` produces:

- development selection manifests for calibration and candidate membership;
- development label manifests whose evidence refs bind the accepted classifier policy and source
  hashes without persisting ground-truth content;
- separate holdout selection and label commitments bound to the accepted custody receipt;
- three role-count manifests using the canonical
  `kernel_p_phase6_ocr_slice_role_count_manifest_v1` envelope;
- a hash-only authority receipt that records source seals, role counts, nonclaims, and the pending
  global reconciliation boundary.

The production entrypoint is pinned to the accepted role-authority and custody receipt paths. A
separate test seam supports small synthetic contract fixtures without weakening those production
pins. The writer accepts only the authorized external authority directory, uses a staging
directory followed by atomic directory replacement, and verifies the complete persisted file
inventory and canonical bytes.

# External Evidence

```yaml
authority_root: D:/Zephyr_Runtime-P/benchmarks/authority/puredocbench/1.0/slice-authority01
artifact_count: 10
authority_receipt_sha256: 6ba64bbc4be2f47457907d2d36c04646f5870769f2c21e15a8b867bbc9cb6532
development_selection_manifest_sha256:
  calibration: 61d1208363ddbb0a005e41df142849561427a400f3d5f6528589914de2e9f6d9
  candidate: 615c39ef0eba3bb2fcab7bc4f0be2fd922b592b18e45d236730ceb1dbbe71e37
development_label_manifest_sha256:
  calibration: 48dec8af144103370d248be67fd2cceca3739c985666fa849245cbef3a72e96d
  candidate: 9bc16532af3a7bacb59c4b60b76c893a68e01f7e2275910892e88f9b4fe0b1e5
holdout_selection_manifest_sha256: c877ae76a16f559f983d693c80d2003f403b25d5ebfa5c06a5c211c88e4911fe
holdout_label_manifest_sha256: 005ff3942127cf7cf56503b074e09500e70b8bd1ad25ee747161c805b633a620
role_count_manifest_sha256:
  calibration: 391c345d761b9805d938910d50943fab13d9d4cc7cbcd2e29e23c8a073d24ea5
  candidate: c0f5369c9a4c210832ff9ca832f8d114c06ea71a484bf775aee2148153ff5c14
  holdout: 9e80fd8a2f37226eae2e4e58343458e5b30ad50c82e1b954b9cf003a8d5c583b
provider_executed: false
holdout_membership_persisted: false
canonical_slice_registry_promoted: false
```

# Independent Source Review

The parent-level independent review checked canonical role-count consumability, development and
holdout source bindings, separate holdout selection/label seals, public-field safety, production
versus test-seam isolation, deterministic construction, and publication behavior. The initial
candidate lacked a persisted-bundle verifier and allowed the writer to target arbitrary absolute
paths. The reviewed candidate now pins the authorized external root, checks the exact ten-file
inventory, and compares every persisted artifact with canonical source reconstruction. No
remaining blocking finding was found in the bounded gate scope.

# Validation

- portable focused contract tests: `7 passed, 1 deselected`;
- PureDocBench and canonical slice-authority regression: `129 passed, 5 deselected`;
- explicit `--auth-tier=local-real` reconstruction: `1 passed, 6 deselected`;
- persisted ten-file bundle reconstruction and byte verification: PASS;
- Ruff check and format: PASS;
- focused Pyright and mypy: PASS;
- `git diff --check` and focused pre-commit hooks: PASS.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted adapter/classifier chain bound | PASS |
| accepted source-group role authority bound | PASS |
| accepted custody receipt bound | PASS |
| clean positive in calibration/candidate/holdout | PASS |
| real degraded positive in calibration/candidate/holdout | PASS |
| digital-only degradation excluded from authority | PASS |
| development selection and labels deterministic | PASS |
| holdout selection and label commitments separate | PASS |
| holdout membership remains sealed | PASS |
| canonical role-count envelope consumable | PASS |
| unrelated slice counts remain zero | PASS |
| persisted artifact inventory verified | PASS |
| provider executed | NO |
| canonical registry promoted | NO |
| mandatory slice coverage complete | NOT CLAIMED |
| OCR quality or threshold promotion | NOT CLAIMED |

# Nonclaims

- This gate does not authorize global `clean` or `degraded` coverage by itself.
- It does not expose holdout membership or ground-truth content and does not evaluate holdout.
- It does not execute or compare OCR providers, freeze thresholds, or prove OCR quality.
- It does not authorize Chinese, English, numeric-dense, mixed-language, scan, or receipt evidence
  from PureDocBench.
- It does not claim production readiness or Kernel-P-Phase6 completion.

# Next Boundary

Independent review acceptance of this parent record may be followed by
`Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION02`. That gate must reconcile all required
slice authorities and update canonical registries only when every promoted slice has valid
calibration, candidate, and sealed-holdout evidence. Provider comparison, threshold freeze, and
holdout evaluation remain separate later gates.
