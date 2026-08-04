---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION01
phase: Kernel-P-Phase6
name: OCR Mandatory Slice Authority Reconciliation
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: b94fe17c2977a9651b1ef8ea609f376a690f7041
accepted_sha: pending_review
record_only: false
---

# Scope

This gate reconciles accepted, dataset-scoped OCR slice evidence into the canonical P6-Q01 corpus
and mandatory-slice authority registries. It authorizes `scan` only for the accepted
`ocr-d-gt-vd-sbb` replacement corpus and preserves the existing bounded `receipt` authority for
CORD v2.

This gate does not run an OCR provider, inspect holdout ground truth, evaluate a holdout, freeze a
quality threshold, authorize all mandatory slices, or claim OCR quality or Phase6 completion.

# Source Reality

The accepted scan replacement chain supplies 348 cases in 67 publisher work groups. Role assignment
is group-atomic: 75 calibration cases in 10 groups, 188 candidate cases in 47 groups, and 85 holdout
cases in 10 groups. Holdout evidence remains commitment-only and exposes neither case membership nor
ground-truth content.

The following evidence remains insufficient for release-slice authority:

- CORD numeric-dense evidence is development inventory only;
- the Chinese synthetic corpus is controlled regression only;
- Historical Newspapers remains blocked for missing authoritative document-work identity;
- OCR-D terms/selector records do not independently grant scan authority.

# Implementation

`kernel_p_phase6_ocr_slice_authority_reconciliation.py` defines a strict, canonical, hash-bound
reconciliation contract. It directly validates the accepted selector, adapter/classifier, and role
authority chain, including all case/group counts and seals. It also binds the three blocker records
by exact file hashes and verifies their non-authoritative statuses.

The corpus and slice authority registries advance to revision 5. Both bind the reconciliation file
as supplemental authority rather than rewriting the historical DATA01 corpus inventory. CORD
selection remains receipt-only; it cannot borrow the scan authority of another dataset.

Historical v4 CORD selection and case-membership artifacts remain readable only through exact
legacy hashes and seals. Newly built label manifests bind the current v5 corpus authority, so legacy
input compatibility does not create new v4 output.

# Reconciled Authority

| Slice | Status | Dataset scope |
| --- | --- | --- |
| receipt | authorized bounded candidate | `cord-v2` |
| scan | authorized bounded candidate | `ocr-d-gt-vd-sbb` |
| clean | blocked pending authority data | none |
| degraded | blocked pending authority data | none |
| chinese | blocked pending authority data | none |
| english | blocked pending authority data | none |
| numeric_dense | blocked pending authority data | none |
| mixed_language | blocked pending authority data | none |

# Evidence Seals

```yaml
reconciliation_file_sha256: 2de417e194ebba76e3641d5f1cf5dd1e71edad085e19f6d626a68446b17afc35
reconciliation_sha256: 9044683f1b165976cca4e37f0151af16a58162a43ef938a0644a15757abbb47c
scan_selector_registry_sha256: 18b94b685b5e8bd35f70e57c8965240cc6d48637755605879310cd66d170c28b
scan_adapter_policy_sha256: e002bc31b43e394a70b85adac9fb47dac530282f924022ba3a5c2bea3b14e3e3
scan_role_policy_sha256: 5d99846da492de25d32b4cda699d3a24d7ceaa9bc861e23d119006d5be4d47aa
scan_assignment_set_sha256: fd6f652eac14a0768de64c9b597e67cb21d301259c36d45c472393a92f063871
scan_development_case_set_sha256: 7db52df715c00e791b5feeabe79bcc70ec80c11213c9f193afb93f1d491c70b8
scan_holdout_case_set_sha256: 6392448c5f8068aec75236f8e7d521a39db37cda268f7c3e824468a2ebaffac5
scan_holdout_group_set_sha256: d02926e07a9bbba2378cb04ceef54b769e9b08a48538bba0132ea2b26535a66c
corpus_authority_registry_sha256: 265212fbde2732305aa8e27184864c17f3f66dee053e1ef8064c4285943362fe
slice_authority_registry_sha256: ff7bd848f4b584106dc4861532d74067474c852780c32e501bc8ce3c82751b56
```

# Validation

Focused tests cover canonical reconciliation loading, upstream count/seal binding, holdout and
provider fail-closed behavior, blocker non-elevation, mandatory-coverage/threshold nonclaims,
dataset-scoped scan authority, CORD isolation, historical artifact compatibility, and current-v5
output binding.

The implementation result before independent source review is:

- final corpus/slice/reconciliation focused run: `108 passed, 1 skipped`;
- corpus, scan selector, and CORD adapter: `66 passed, 2 skipped`;
- OCR-D, Historical Newspapers, and Chinese boundary regressions: `113 passed, 5 skipped`.
- broad hermetic Q01 authority regression: `428 passed, 11 skipped, 10 deselected`;
- focused Ruff, Ruff format, Pyright strict, mypy, and pre-commit: PASS;
- `make tidy`: PASS, with 936 package files unchanged;
- `make check`: Ruff, Pyright, mypy over 937 source files, and tool compilation passed before the
  pre-existing MIG01 legacy-reference debt stopped the target at expected 742 versus actual 743;
- dirty-worktree `make test`: `8731 passed, 36 skipped, 25 failed`. Twenty-one failures were the
  expected release-authority rejection of this gate's uncommitted runtime-relevant source. The
  remaining four were the pre-existing MIG01 `743/742` three-test debt and CI lean-install `6/5`
  debt. No reconciliation or Q01 authority behavior failed.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted scan selector/adapter/role chain bound | PASS |
| scan case and work-group counts sealed | PASS |
| scan authorized only for replacement dataset | PASS |
| CORD receipt-only selection preserved | PASS |
| holdout commitment remains sealed | PASS |
| provider execution remains forbidden | PASS |
| CORD numeric evidence remains development-only | PASS |
| Chinese synthetic evidence remains regression-only | PASS |
| Historical Newspapers remains dataset-scoped blocked | PASS |
| mandatory slice coverage complete | NOT CLAIMED |
| thresholds frozen | NOT CLAIMED |
| OCR quality proven | NOT CLAIMED |
| Phase6 complete | NOT CLAIMED |

# Nonclaims

- clean, degraded, Chinese, English, numeric-dense, and mixed-language release authority is not
  claimed;
- holdout ground-truth access and holdout evaluation are not claimed;
- OCR provider execution, OCR quality, and frozen promotion thresholds are not claimed;
- production readiness and Kernel-P-Phase6 completion are not claimed.

# Next Boundary

The next gate must supply authoritative evidence for the remaining mandatory slices before
`P6-Q01-SLICE01` coverage can close. Provider comparison, threshold calibration, and sealed-holdout
evaluation remain later independent gates.
