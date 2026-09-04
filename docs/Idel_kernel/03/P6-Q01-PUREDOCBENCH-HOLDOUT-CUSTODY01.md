---
goal_id: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-HOLDOUT-CUSTODY01
phase: Kernel-P-Phase6
name: PureDocBench Holdout Custody
mode: Implementation_Gate
status: accepted
baseline_sha: 45047cf6cdbc022c98fcda009a65eb732ed9e34a
accepted_sha: c074c71a7403382bffcf84b33113be438bd76004
record_only: false
latest_hotfix: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-HOLDOUT-CUSTODY01-HF02
---

# Scope

This gate establishes technical custody for the accepted PureDocBench role assignment. It moves
the inferred 417-case holdout membership and label descriptors into a private external runtime
plane, creates a separate development access manifest, and emits a public receipt containing only
counts, commitments, and artifact hashes. It does not execute, evaluate, or score the holdout.

# Source Reality

The accepted role-authority manifest deliberately omitted holdout rows, but deterministic role
assignment plus the complete adapter universe and development membership exposed the complement.
That record correctly classified itself as a holdout commitment candidate rather than sealed
custody. This gate reconstructs the complement only inside the trusted custody process and verifies
it against the accepted case-set, selection, and label commitments.

# Implementation

The checked-in custody policy pins the accepted acquisition, adapter, and role-authority chain. The
custody implementation produces three distinct planes:

- `private/holdout_custody_manifest.json` contains holdout membership, relative input/GT
  descriptors, source/group refs, and commitment bindings.
- `development/development_access_manifest.json` contains calibration/candidate input descriptors
  but no ground-truth descriptor.
- `public/custody_receipt.json` contains counts and cryptographic bindings but no case IDs, source
  refs, role-group refs, GT hashes, relative/absolute paths, or secret material.

The production provider materializer is pinned to the accepted development-access manifest SHA,
copies only requested development inputs into a new ephemeral session, validates source hashes,
rejects link/path escape, and does not expose GT. A separate typed test seam supports synthetic
contract tests without weakening the production binding.

# Release Authorization

The release-grant contract uses HMAC-SHA256 with a key that must remain in an external custody
secret plane. Each grant binds the custody manifest, provider, model revision, runtime, code,
metric policy, threshold policy, purpose, nonce, expiry, and maximum case count. Grant consumption
uses an atomic no-overwrite nonce marker. No key was provisioned and no real release grant was
issued by this gate.

# Provider Isolation Proof

A local Docker probe used the already-present pinned image
`sha256:e1054bc5a9f2ddbdd6d0247997c45f2201a4e9b4c6f824b247064a558e877070` with network mode
`none`, a read-only root filesystem, a private tmpfs, and exactly one read-only `/session` mount.
The session contained one development input and no GT. The container observed only loopback,
could read the session, and could not reach the corpus, private custody, role authority, release
key, or Docker Desktop host custody/corpus paths. The provider itself was not executed.

The final private directory disables inherited ACLs and grants access only to the local owner,
SYSTEM, and Administrators. A read attempt from the provider-like sandbox principal was denied.

```yaml
isolation_evidence_path: D:/Zephyr_Runtime-P/benchmarks/custody/puredocbench/1.0/isolation-probe01.json
isolation_evidence_sha256: 658c79044b29119868325a52b1a13fc4faafb84b9867cd54e7f754c856e418b3
container_network_mode: none
container_rootfs_read_only: true
container_mounts:
  - /session: read_only
provider_executed: false
private_acl_inheritance: disabled
provider_like_sandbox_private_read: denied
```

# External Custody Evidence

```yaml
bundle_root: D:/Zephyr_Runtime-P/benchmarks/custody/puredocbench/1.0/custody01-proven
private_manifest_sha256: a8fa639e03082feafea1eb06ca92e38383e0ff31367e230cb04b9e326e93d9fa
development_access_manifest_sha256: dfba8c3b1abdd02c6eec22e5f0bc9ef1d6f69cfa07afdd74fbb6e540c374e661
public_receipt_sha256: 77502b904652d2bbef6e6d0904f9b1219ef16d9811bc4a80368833625f4dc97c
holdout_case_count: 417
development_case_count: 2333
isolation_status: provider_os_isolation_proven
holdout_provider_access_authorized: false
release_grant_issued: false
```

The earlier immutable `custody01` bundle records the pre-probe pending state and is not the final
authority artifact. The `custody01-proven` bundle is the pinned output of this gate.

# Independent Source Review And Hotfixes

The independent source review found three fail-closed gaps in the initial implementation:

- the public receipt validator accepted resealed extension fields, including an absolute-path
  value under an otherwise unknown key;
- release-grant verification authenticated `max_case_count` but did not independently enforce its
  bounded integer policy;
- the direct artifact builder promoted any structurally valid self-sealed isolation probe to
  `provider_os_isolation_proven`, while only the production `run` entrypoint pinned the accepted
  probe.

HF01 closes those gaps without changing the generated authority artifacts or their accepted hashes.
Private, development, and public top-level shapes and identities are closed; public absolute-path
values are rejected; grant issue and verification both enforce key and case-count policy; and only
the pinned isolation evidence SHA may produce the proven status. Focused negative tests reproduce
and then reject each initial bypass.

HF02 adds direct anti-drift coverage for absolute paths placed in an otherwise valid public field
and for Python boolean values attempting to satisfy the integer case-limit contract. The independent
post-HF02 source review found no remaining blocking findings in the accepted custody scope.

# Validation

- custody contract and negative tests: `7 passed, 1 deselected`;
- external `local-real` custody reconstruction: `1 passed, 7 deselected`;
- PureDocBench terms/acquisition/adapter/role/custody regression: `103 passed, 3 deselected`;
- touched-file Ruff, Ruff format, Pyright, and mypy: pass;
- focused and commit-time pre-commit: pass;
- post-commit repository test run: `8956 passed, 46 skipped, 4 failed`;
- all four repository failures are pre-existing reconciliation debt: three MIG01 assertions report
  the same legacy-reference drift (`expected 742, got 743`), and one repository boundary assertion
  reports CI `install-ci` count drift (`expected 5, got 6`); no custody or benchmark-authority test
  failed.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted adapter and role-authority chain bound | PASS |
| holdout complement reconstructs to frozen case-set commitment | PASS |
| selection and label commitments independently match | PASS |
| private holdout membership outside repository | PASS |
| development provider view excludes GT | PASS |
| public receipt excludes membership/path/GT/secret fields | PASS |
| provider materializer restricted to accepted development SHA | PASS |
| provider session input-only and hash-validated | PASS |
| path/link escape rejected | PASS |
| release grant fully bound and authenticated | PASS |
| expired/tampered/replayed grants rejected | PASS |
| single-use nonce ledger atomic | PASS |
| provider OS isolation probe | PASS |
| private custody ACL inheritance removed | PASS |
| provider-like sandbox principal cannot read private manifest | PASS |
| holdout provider evaluation | NOT_RUN |
| independent organizational custody | NOT_CLAIMED |
| clean/degraded quality authority | NOT_CLAIMED |

# Nonclaims

- Independent organizational or multi-person holdout custody is not claimed.
- Remote attestation or hardware-backed provider isolation is not claimed; the accepted probe is
  local operator-attested Docker evidence pinned by hash.
- Portable automatic ACL provisioning by the generic bundle writer is not claimed; the accepted
  external bundle's private directory was separately ACL-hardened and access-tested.
- Holdout provider execution, scoring, quality, or release promotion is not claimed.
- Clean/degraded canonical slice authority and mandatory slice coverage are not claimed.
- Threshold calibration or frozen provider thresholds are not claimed.
- Production readiness and Kernel-P-Phase6 completion are not claimed.

# Next Boundary

After independent source review, PureDocBench clean/degraded selection and label evidence may be
generated from the development roles and reconciled with the shared OCR slice authority contract.
A separately authorized release-evaluation gate must freeze provider/runtime/code/metric/threshold
bindings before it may issue and consume a one-time holdout grant.
