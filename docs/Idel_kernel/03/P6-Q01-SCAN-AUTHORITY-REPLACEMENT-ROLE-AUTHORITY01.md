---
goal_id: Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ROLE-AUTHORITY01
phase: Kernel-P-Phase6
name: Scan Authority Replacement Work-Group Role Authority
mode: Implementation_Gate
status: accepted
baseline_sha: 3976c137d5df9d8b4a4ec0958f03f2c20330c79f
accepted_sha: eb1008c634394f1c66cbe06abb3df1064154ee16
record_only: false
latest_hotfix: Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ROLE-AUTHORITY01-HF05
hotfix_status: accepted
hotfix_baseline_sha: bc885ea75208a3bfdf427031bb053872d8d511e6
hotfix_implementation_sha: eb1008c634394f1c66cbe06abb3df1064154ee16
---

# Scope

This gate assigns calibration, candidate, and holdout roles to the accepted OCR-D-GT-VD-SBB
scan-authority replacement inventory. The assignment unit is the accepted publisher
`work_group_ref`; a work group cannot cross evaluation roles and page-level random splitting is
forbidden.

This gate does not reconcile the assigned scan inventory into the mandatory OCR slice authority,
open holdout ground truth, execute an OCR provider, calibrate a threshold, prove OCR quality, or
complete Kernel-P-Phase6.

# Source Binding

The role authority consumes the accepted scan adapter/classifier at implementation SHA
`654aa9da3c21fa03e340924545f091294b62948c`. The fixed upstream controls are:

| Control | SHA256 |
| --- | --- |
| adapter policy | `e002bc31b43e394a70b85adac9fb47dac530282f924022ba3a5c2bea3b14e3e3` |
| adapter manifest | `dab98ecb98c39b7e65a48a79977f50bfb099b2e91d6993591fda849b0db6ed2d` |
| adapter case set | `4d9b42783bf0ccd2efdcb106c045e7a95514e64c7e68eca74a24ead4087cff99` |
| adapter cases | 348 |
| accepted work groups | 67 |

Runtime derivation calls the strict adapter validator and requires its role state to remain
`deferred_to_role_authority_gate`. Any adapter identity, case seal, count, work-group closure,
source-verification, provider, or persistence drift fails closed.

# Assignment Policy

The checked-in policy is
`benchmarks/registry/kernel_p_phase6_scan_authority_replacement_role_authority_policy.json`. Its
SHA256 is `5d99846da492de25d32b4cda699d3a24d7ceaa9bc861e23d119006d5be4d47aa`.

The policy id is `p6-q01-scan-work-group-sha256-rank-v1`. Each accepted work group is ranked by
SHA256 over canonical JSON containing only `dataset_id`, `policy_id`, and `work_group_ref`.
Ground-truth content, provider output, local paths, and volatile runtime facts do not participate.
The sorted work groups are assigned contiguously in fixed role order.

| Role | Work groups | Cases |
| --- | ---: | ---: |
| calibration | 10 | 75 |
| candidate | 47 | 188 |
| holdout | 10 | 85 |

The fixed assignment-set SHA256 is
`fd6f652eac14a0768de64c9b597e67cb21d301259c36d45c472393a92f063871`.

# Development Membership

Calibration and candidate membership is persisted as hash-only case identity evidence. The
development evidence contains 263 cases in 57 work groups and is sealed by
`7db52df715c00e791b5feeabe79bcc70ec80c11213c9f193afb93f1d491c70b8`.
Each case preserves source, input, PAGE-XML, reference-truth, case-rank, work-group, and role hashes
or stable references; it contains no input bytes, GT text, source path, provider response, or
public artifact.

# Holdout Commitment

The manifest persists only the holdout counts and aggregate commitments:

| Commitment | Value |
| --- | --- |
| cases | 85 |
| work groups | 10 |
| case-set SHA256 | `6392448c5f8068aec75236f8e7d521a39db37cda268f7c3e824468a2ebaffac5` |
| group-set SHA256 | `d02926e07a9bbba2378cb04ceef54b769e9b08a48538bba0132ea2b26535a66c` |

No holdout case id, work-group reference, per-case input hash, per-case GT hash, GT text, or
provider evaluation is persisted. Holdout access remains release-authorized only. Independent
custody is explicitly not claimed.

# Implementation

The control module is
`packages/zephyr-ingest/src/zephyr_ingest/testing/kernel_p_phase6_scan_authority_replacement_role_authority.py`.
It provides closed policy load, source derivation, strict validation, source reconstruction, and
atomic no-overwrite persistence APIs. The writer refuses output inside the acquired dataset and
rejects linked output boundaries.

Validation closes exact top-level and nested shapes, group-atomic development roles, deterministic
case ordering, all fixed counts and seals, holdout commitment shape, provider/public/GT boundaries,
duplicate JSON keys, bounded regular files, manifest resealing, and persisted-vs-source equality.

## HF01 Persistence And Path-Boundary Hardening

HF01 closes two independent-review findings without changing the role policy or evidence seals.
The writer now validates source reconstruction against its bounded temporary manifest before the
no-overwrite hard-link promotion. A reconstruction failure removes the temporary file and leaves no
target artifact, so an unverified file cannot block a corrected retry.

The writer also inspects the lexical acquisition and output path chains before any `resolve()` call
and repeats the output-chain check immediately before promotion. Directory symlinks and Windows
junctions can no longer be hidden by canonicalization. Focused tests prove failed verification
leaves no target or temporary artifact and prove linked source roots and linked output parents fail
closed.

## HF02 Transient Cleanup And Rollback Hardening

HF02 introduced bounded `PermissionError` retry delays for post-promotion temporary-link cleanup.
It also attempted to roll back the promoted output after comparing temporary and output identity.
Independent review subsequently proved that the identity check and path-based output deletion were
not atomic, so the rollback could delete a concurrent replacement. HF03 supersedes that unsafe
rollback behavior.

Focused fault-injection tests prove transient cleanup succeeds without a `.tmp` residue,
and reconstruction failure before promotion still leaves neither target nor temporary evidence.

## HF03 Post-Publication Deletion Elimination

HF03 removes all path-based deletion of the published output. After no-overwrite hard-link
publication, the writer retries only temporary-link removal. A persistent cleanup denial now fails
closed with an explicit post-target-creation cleanup error while retaining both the published name
and inspectable temporary residue; it never tries to infer safe deletion from a non-atomic identity
check. A temporary name already removed by another actor is accepted as completed cleanup.

Focused adversarial tests prove persistent cleanup failure never invokes output deletion and prove
that a replacement installed after publication survives unchanged. This trades automatic rollback
for filesystem safety: a failed call may leave an output and temporary hard link requiring operator
inspection, but cannot delete a concurrently replaced output through the writer's cleanup path.

## HF04 Final Persisted-Output Verification

Independent HF03 review proved that accepting an already-removed temporary name could still return
success if the published output was replaced during cleanup. HF04 makes strict verification of the
persisted output the final success gate. The writer now reopens the final path through the bounded
regular-file snapshot reader, validates the closed manifest contract, rebuilds the accepted source
authority, and returns only the persisted result that matches that reconstruction.

The adversarial cleanup test removes the temporary name and replaces the published output in the
same cleanup operation. The writer must reject the replacement without deleting it and cannot
return the previously verified temporary manifest as successful persisted evidence. This final
verification does not add a lock or claim protection against mutations after the verification
linearization point.

## HF05 Canonical Persisted-Byte Binding

Independent HF04 review proved that object equality alone could accept a concurrently substituted
JSON file with equivalent fields but different whitespace, ordering, and file hash. HF05 retains
the bounded snapshot bytes used for validation and requires them to equal the canonical JSON bytes
of the source-reconstructed authority before verification succeeds.

The adversarial regression replaces the output during temporary cleanup with a semantically equal
pretty-printed manifest. Closed-shape and source-reconstruction checks still pass, but canonical
byte validation rejects the replacement and preserves it for inspection. Successful writer output
is therefore bound to both the accepted authority object and its deterministic persisted bytes.

# Real Evidence

The authorized local-real OCR-D root was read without writing corpus data into the repository. The
test rebuilt the accepted adapter and role authority from the 348 PAGE-XML/TIF pairs, proved the
67-group assignment and 75/188/85 role counts, and independently checked that all 85 holdout case
ids, their per-case GT hashes, and their 10 group refs are absent from serialized role evidence.

Fixed aggregate evidence seals are:

```yaml
all_projected_case_set_sha256: 34970f5f9c6ed729b3b3416e268bf5257e3929dc86bf6f4f10774841e2a2a4b5
assignment_set_sha256: fd6f652eac14a0768de64c9b597e67cb21d301259c36d45c472393a92f063871
development_case_set_sha256: 7db52df715c00e791b5feeabe79bcc70ec80c11213c9f193afb93f1d491c70b8
holdout_case_set_sha256: 6392448c5f8068aec75236f8e7d521a39db37cda268f7c3e824468a2ebaffac5
holdout_group_set_sha256: d02926e07a9bbba2378cb04ceef54b769e9b08a48538bba0132ea2b26535a66c
```

# Validation

Hermetic focused tests pass `19` tests and cover the checked-in policy hash, closed public API,
independently derived assignment seals, input-order determinism, group atomicity, holdout
non-persistence, resealed role/holdout/authority/provider attacks, atomic writer reconstruction,
pre-promotion verification cleanup, transient cleanup retry, persistent cleanup residue reporting,
post-publication replacement preservation, final persisted-output source reconstruction, canonical
persisted-byte binding,
lexical source/output link rejection, overwrite refusal, source contamination refusal, and
duplicate-key rejection.

The explicit `auth_local_real` tier passes `1` test against the accepted 348-case external corpus.
Focused Ruff, Ruff format, Pyright strict, and mypy checks pass. Broader regression and repository
quality checks are recorded in the implementation result before commit.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted 348-case adapter rebound | PASS |
| 67 work groups assigned atomically | PASS |
| fixed calibration/candidate/holdout group counts | PASS |
| fixed 75/188/85 role case counts | PASS |
| page-level cross-role split forbidden | PASS |
| development membership hash-only and deterministic | PASS |
| holdout membership commitment-only | PASS |
| holdout GT and provider access forbidden | PASS |
| source reconstruction and tamper rejection | PASS |
| real external corpus proof | PASS |
| scan slice authority reconciliation | NOT CLAIMED |
| mandatory slice coverage complete | NOT CLAIMED |
| provider execution or OCR quality | NOT CLAIMED |

# Nonclaims

- scan slice authority reconciliation and mandatory slice completion are not claimed;
- holdout GT access, sealed-holdout evaluation, and independent holdout custody are not claimed;
- OCR provider execution, OCR quality, and threshold calibration are not claimed;
- production readiness and Kernel-P-Phase6 completion are not claimed.

# Next Boundary

After independent source review and record acceptance, the next gate is scan mandatory
slice-authority reconciliation. That gate may consume the fixed role commitments, but it must not
open holdout membership or infer OCR quality from role assignment.
