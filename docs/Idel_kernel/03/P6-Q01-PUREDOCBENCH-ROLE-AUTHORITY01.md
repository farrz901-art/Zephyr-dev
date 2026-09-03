---
goal_id: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ROLE-AUTHORITY01
phase: Kernel-P-Phase6
name: PureDocBench Clean/Degraded Role Authority
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: 63717ba822822ca8ec1f485e92bcdab4da5925cd
accepted_sha: pending_review
record_only: false
---

# Scope

This gate assigns the accepted PureDocBench clean and real-degraded candidates to bounded
calibration, candidate, and holdout roles. Assignment is atomic at the accepted
`category/subcategory` role-group boundary and keeps every clean/real-degraded source sibling in
the same role.

This gate does not authorize the `clean` or `degraded` mandatory OCR slices. It does not execute an
OCR provider, evaluate a holdout, calibrate a threshold, or change the canonical slice authority
registries.

# Source Reality

The accepted PureDocBench adapter manifest contains 2,750 candidate cases over 1,475 source groups
and 66 role groups:

- 1,475 publisher clean-track candidates;
- 1,275 publisher physical/capture-chain real-degraded candidates;
- 200 screenshot-compressed groups remain excluded from real-degraded authority;
- every role group contains positive clean and real-degraded candidates.

The gate binds adapter manifest SHA
`ee61043058df8a578ab4eeadbbdf33af51c5ef0e884e2fb1bddca138f976e7c2`, adapter case-set SHA
`5442cad29b20afe220dd8dbc17d20928d07682d8a6298e08db0cf1d986f40840`, and adapter policy SHA
`b9b45ea1273818604ec01ec38bd2bd33bebd98a0367c5742120c9599c6b7c5b9`.

# Implementation

`kernel_p_phase6_puredocbench_role_authority.py` provides:

- a hash-pinned, closed role-authority policy loader;
- deterministic group-atomic allocation using only clean/degraded case counts and opaque role-group
  identity;
- a deterministic one-swap minimum that balances clean and real-degraded counts independently;
- full adapter/source/group/sibling validation before role derivation;
- hash-only calibration/candidate development membership;
- holdout case/group, selection, and label commitments without holdout membership rows;
- separate domain binding for holdout selection and label evidence;
- canonical manifest validation, no-overwrite publication, source/control-plane contamination
  checks, link/junction checks, parent/file identity checks, and explicit committed-cleanup state.

Provider output, ground-truth content, OCR metrics, and evaluation outcomes are forbidden assignment
inputs.

# Frozen Assignment

| Role | Role groups | Clean cases | Real-degraded cases | Total cases |
| --- | ---: | ---: | ---: | ---: |
| calibration | 10 | 225 | 193 | 418 |
| candidate | 46 | 1026 | 889 | 1915 |
| holdout | 10 | 224 | 193 | 417 |

All 66 groups and all 2,750 cases are assigned exactly once. No page-level random split is allowed.

# Holdout Boundary

The persisted role-authority manifest includes holdout counts and distinct commitments only. It
does not include holdout case IDs, source refs, group refs, GT hashes, input hashes, or label rows.
The selection commitment binds source/input membership facts; the separate label commitment binds
classifier policy and label/GT-hash facts to that selection commitment.

Independent holdout custody is not claimed. In this single-owner repository, sealing means that
holdout rows are absent from ordinary development/provider artifacts and require a later explicit
release-authority gate; it does not claim blindness from the repository owner.

# Real Evidence

```yaml
external_manifest: E:/Zephyr_Runtime/benchmarks/authority/puredocbench/1.0/role-authority/manifest.json
file_size_bytes: 1785803
file_sha256: dd677adead1df08c3697fd42ee9bb5a3834c048b76b805db433eaed56b91b632
manifest_sha256: 94f5ae5294d4c5ed7bb36be3d8b4c1c9b0ec008e651614808ac442ed708b5c5c
policy_sha256: 3a1b3b946f332364c4f2bb563166bb6b43cd9fbfa1c0d1d246b60862311a9bd4
development_case_count: 2333
holdout_case_count: 417
holdout_membership_persisted: false
provider_executed: false
```

The persisted manifest was read from disk and independently reconstructed from the accepted
PureDocBench corpus. Its canonical bytes and semantic manifest were equal to the reconstruction.

# Validation

Focused tests cover policy hash/binding drift, duplicate JSON keys, deterministic input-order
independent group selection, role and sibling integrity, recomputed development counts, holdout
commitment separation, provider/slice/public overclaims, forbidden content, no runtime injection
surface, no-overwrite publication, and corpus contamination prevention.

The explicit `auth_local_real` test reconstructed all 2,750 cases from the existing external corpus
and matched the frozen commitments.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted adapter/source evidence bound | PASS |
| all 66 role groups assigned exactly once | PASS |
| calibration/candidate/holdout non-empty | PASS |
| clean positive in all roles | PASS |
| real-degraded positive in all roles | PASS |
| category/subcategory group atomicity | PASS |
| clean/degraded source siblings share role | PASS |
| page-level random split forbidden | PASS |
| provider/GT content excluded from assignment | PASS |
| holdout membership omitted from persisted manifest | PASS |
| holdout selection and label commitments distinct | PASS |
| external manifest source reconstruction | PASS |
| clean/degraded slice authority | NOT_CLAIMED |
| OCR provider quality | NOT_CLAIMED |
| threshold or holdout evaluation | NOT_CLAIMED |

# Nonclaims

- Clean and degraded canonical slice authority is not granted.
- Mandatory slice coverage is not complete.
- Holdout ground-truth access and provider evaluation are not authorized.
- Independent holdout custody is not claimed.
- OCR provider execution and quality are not claimed.
- Threshold calibration and default-provider promotion are not claimed.
- Production readiness and Kernel-P-Phase6 completion are not claimed.

# Next Boundary

After independent source review and record acceptance, a separate PureDocBench clean/degraded slice
evidence gate must convert the accepted role evidence into selection, label, and canonical
role-count manifests. Canonical slice authority may advance only through a later reconciliation
that validates those manifests against the shared OCR slice contract.
