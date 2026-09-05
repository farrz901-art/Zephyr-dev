---
goal_id: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ROLE-AUTHORITY01-HF01
phase: Kernel-P-Phase6
name: PureDocBench Clean/Degraded Role Authority
mode: Implementation_Gate
status: accepted
baseline_sha: 16d05eee8cb242c41ab1bfe8d9f04e5d760c0a64
accepted_sha: 45047cf6cdbc022c98fcda009a65eb732ed9e34a
record_only: false
---

# Scope

This hotfix preserves the accepted PureDocBench clean and real-degraded role allocation while
correcting its authority claim and hardening its evidence publication boundary. The allocation
assigns candidates to bounded
calibration, candidate, and holdout roles. Assignment is atomic at the accepted
`category/subcategory` role-group boundary and keeps every clean/real-degraded source sibling in
the same role.

This gate does not establish sealed holdout authority and does not authorize the `clean` or
`degraded` mandatory OCR slices. It does not execute an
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
- an explicit commitment-candidate status that does not claim sealed holdout authority;
- bounded descriptor reads that reject linked, replaced, oversized, truncated, or changing files;
- canonical manifest validation and no-overwrite publication anchored to the output directory;
- corpus, parts, acquisition evidence, repository, and registry contamination prevention;
- explicit prepared, published-unverified, validated-committed, and indeterminate publication
  states with best-effort cleanup of every publication resource.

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

Independent holdout custody and sealed holdout authority are not claimed. Omitting holdout rows is
not sufficient sealing because the current deterministic assignment, complete adapter case set,
and development membership can reveal the complementary holdout membership. The artifact is
therefore bounded to development role allocation plus a holdout commitment candidate. A separate
external custody gate must establish provider-inaccessible holdout membership before canonical
slice authority or release evaluation.

# Real Evidence

```yaml
external_manifest: E:/Zephyr_Runtime/benchmarks/authority/puredocbench/1.0/role-authority-hf01/manifest.json
file_size_bytes: 1785859
file_sha256: f27cc4ba7952b3d47279f3a2878a1268bdf7c65d862727568381d8851e2f6f8c
manifest_sha256: 3b0ad6f0c0d2720743019c4b51c87d231992def9df57ba42e5ba4ef3a2d2ef8f
policy_sha256: d204e89675c4a6de0e641377de09511cb6452bb69bb10076b9556ba501e59407
role_authority_status: development_roles_assigned_holdout_commitment_candidate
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
surface, no-overwrite publication, every protected source/control root, bounded input reads,
hard-link rejection, rollback after failed publication validation, explicit indeterminate rollback,
and committed-cleanup reporting.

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
| sealed holdout authority | NOT_CLAIMED |
| corpus/parts/evidence/repository/registry roots protected | PASS |
| policy and manifest reads bounded before allocation | PASS |
| unverified publication rollback is explicit | PASS |
| rollback failure reports indeterminate state | PASS |
| external manifest source reconstruction | PASS |
| clean/degraded slice authority | NOT_CLAIMED |
| OCR provider quality | NOT_CLAIMED |
| threshold or holdout evaluation | NOT_CLAIMED |

# Nonclaims

- Clean and degraded canonical slice authority is not granted.
- Mandatory slice coverage is not complete.
- Holdout ground-truth access and provider evaluation are not authorized.
- Independent holdout custody is not claimed.
- Sealed holdout authority is not claimed.
- OCR provider execution and quality are not claimed.
- Threshold calibration and default-provider promotion are not claimed.
- Production readiness and Kernel-P-Phase6 completion are not claimed.

# Next Boundary

After independent source review, the next required boundary is
`Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-HOLDOUT-CUSTODY01`. It must place private role membership in an
authorized external runtime plane, keep provider/calibration execution restricted to a development
view, and require explicit release authorization for holdout access. Only after that gate may a
PureDocBench clean/degraded slice evidence gate produce selection, label, and canonical role-count
manifests for reconciliation against the shared OCR slice contract.
