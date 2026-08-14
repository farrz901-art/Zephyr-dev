---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION01-HF02
phase: Kernel-P-Phase6
name: OCR Scan Canonical Role Count And Holdout Seal Hotfix
mode: Hotfix_Implementation_Gate
status: accepted
baseline_sha: 5d3a2d84b55a6fc56ae20529ab5c974709ec4a81
accepted_sha: bd7e66ceb9803b9ff6a5eea81ff3e9af5b31ed05
record_only: false
parent_gate: Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION01-HF01
parent_implementation_sha: 5d3a2d84b55a6fc56ae20529ab5c974709ec4a81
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
reconciliation contract. It validates the accepted selector, adapter/classifier, and fixed role
authority commitments, including all case/group counts and seals. It also binds the three blocker
records by exact file hashes and verifies their non-authoritative statuses.

The corpus and slice authority registries advance to revision 5. Both bind the reconciliation file
as supplemental authority rather than rewriting the historical DATA01 corpus inventory. CORD
selection remains receipt-only; it cannot borrow the scan authority of another dataset.

Historical v4 CORD selection and case-membership artifacts remain readable only through exact
legacy hashes and seals. Newly built label manifests bind the current v5 corpus authority, so legacy
input compatibility does not create new v4 output.

HF01 added `kernel_p_phase6_ocr_scan_slice_authority.py`, the missing supplemental consumer, but
independent source review blocked acceptance because its aggregate role-count payload did not use
the canonical role-count envelope and reused one generic holdout commitment as both the selection
and label evidence seal.

HF02 keeps scan dataset-specific and leaves the generic CORD semantic validator unchanged. It:

- exposes the replacement dataset through an explicit supplemental corpus-authority lookup;
- requires an actual role-authority manifest that passes the fixed upstream validator;
- projects calibration and candidate membership into deterministic selection manifests;
- derives public-safe scan label evidence without source refs, work-group refs, ground-truth text,
  provider output, or backend payloads;
- extracts the existing canonical role-count envelope validation so dataset-specific consumers can
  share the frozen field contract without inheriting CORD-only evidence reconstruction;
- emits one canonical-shaped role-count manifest for each of calibration, candidate, and holdout,
  with the exact registry-declared manifest and row fields;
- derives a private holdout selection commitment from the sealed case/group sets and a separate
  public-safe holdout label commitment bound to the accepted scan classifier policy and evidence
  kind;
- binds the holdout role-count manifest to those two distinct seals while keeping membership and
  ground-truth content inaccessible;
- rejects holdout membership projection, role-manifest failure, case tampering, missing development
  roles, duplicate roles, count drift, policy substitution, and selection/label seal substitution.

The generic CORD selector and receipt label APIs remain unchanged. Scan remains a supplemental
dataset-specific authority path rather than silently broadening DATA01 or CORD semantics.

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
dataset-scoped scan authority, actual role-manifest consumption, deterministic development
selection and label projection, canonical role-count field compatibility, independently sealed
holdout selection and label commitments, CORD isolation, historical artifact compatibility, tamper
rejection, and current-v5 output binding.

The HF02 implementation result before independent source review is:

- scan plus canonical slice-authority focused run: `72 passed, 2 skipped`;
- corpus/slice/reconciliation/role-authority expanded run: `134 passed, 3 skipped`;
- focused Ruff and Ruff format: PASS;
- focused Pyright strict: PASS;
- focused mypy: PASS;
- `make tidy`: PASS with 938 package files unchanged;
- `make check`: repository Ruff, Pyright, mypy, and tool compilation PASS before the pre-existing
  MIG01 inventory debt stopped the target at expected 742 versus actual 743;
- HF02-scoped `git diff --check`: PASS; the unrelated pre-existing Phase6 master-plan trailing
  whitespace remains outside this gate and outside the commit;
- the optional `auth_local_real` consumer proof remains environment-gated and reconstructs the
  accepted 75/188/85 role counts when the authorized external acquisition root is configured.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted scan selector/adapter/role chain bound | PASS |
| scan case and work-group counts sealed | PASS |
| scan authorized only for replacement dataset | PASS |
| supplemental scan dataset has explicit lookup | PASS |
| actual role-authority manifest required before evidence production | PASS |
| calibration/candidate selection and label evidence consumable | PASS |
| shared canonical role-count envelope reused | PASS |
| scan per-role count manifests match frozen canonical fields | PASS |
| holdout selection and label seals are distinct | PASS |
| holdout label seal binds classifier policy and evidence kind | PASS |
| scan per-role count manifests consumable | PASS |
| holdout remains commitment-only with no membership projection | PASS |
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

Independent HF02 source review must first verify the canonical envelope reuse, supplemental
semantic validation, independent holdout selection/label seals, and sealed holdout boundary. After
acceptance, the next gate must supply authoritative evidence for the remaining mandatory slices
before `P6-Q01-SLICE01` coverage can close. Provider comparison, threshold calibration, and
sealed-holdout evaluation remain later independent gates.
