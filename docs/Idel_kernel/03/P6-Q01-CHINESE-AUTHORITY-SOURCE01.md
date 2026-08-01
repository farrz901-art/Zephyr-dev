---
goal_id: Kernel-P-Phase6-P6-Q01-CHINESE-AUTHORITY-SOURCE01
phase: Kernel-P-Phase6
name: Chinese OCR Authority Source Policy
mode: Implementation_Gate
status: accepted
baseline_sha: bef2fb8652250b4d941e3dbd92ed36af6a4a81de
accepted_sha: b115ef841d16df8e3494675bf48365e40ea2a1d5
record_only: false
---

# Scope

This gate defines the fail-closed source, rights, privacy, annotation, grouping,
storage, and holdout policy for a future Zephyr private Chinese OCR authority
corpus. It does not acquire or construct that corpus and does not authorize the
Chinese OCR slice.

# Source Reality

The accepted mandatory-slice data scan did not identify a permissively licensed
public Chinese document OCR corpus that simultaneously provides stable image
and transcription truth, commercial benchmark compatibility, document-grouped
role isolation, and a sealed holdout.

XFUND remains a non-commercial research reference and cannot satisfy this
release-authority boundary. Unknown, research-only, non-commercial-only,
confidential-without-authorization, or receipt-free personal collections are
forbidden source classes.

# Policy Implementation

The checked-in policy registry defines a private corpus source plane limited to:

- Zephyr-owned original documents;
- explicit commercial reuse licenses;
- public-domain or CC0 material;
- CC-BY-4.0 material with attribution evidence.

Every future source document requires a hash-only receipt binding stable source
and document-group identifiers, source bytes, a hash-only locator, rights basis,
license evidence, commercial benchmark use, derivative annotation rights,
attribution obligations, retention rights, an independent license-scope review,
confidentiality review, personal-data review, document-group evidence, and
active revocation status. Personal-data and confidentiality conclusions are
bound to an independent privacy-review evidence hash.

Each receipt also binds the exact authority policy id, policy SHA, source gate,
and future external evidence-manifest hash. Receipt validation in this gate is
limited to structure, policy binding, review chronology, and digest integrity.
It always records
`pending_corpus_gate_external_evidence_verification`; it cannot self-promote to
authority. `CHINESE-CORPUS01` must reconstruct and verify the external evidence
before any receipt contributes authority.

Receipts cannot contain raw paths, source URLs, secrets, document content,
ground-truth text, or provider output. Rights basis and license identifiers must
match a frozen mapping. The receipt digest detects unresealed integrity drift
but is explicitly not a signature or authenticity claim.

# HF01 Source-Review Remediation

HF01 closes the independent-review findings by:

- binding every receipt to the exact checked-in policy seal;
- requiring callers to supply all positive rights, privacy, retention, and
  revocation review facts rather than manufacturing them in the builder;
- binding a future external evidence manifest while keeping verification
  pending until the corpus gate;
- freezing second-precision UTC review chronology and a maximum 90-day
  validity window;
- explicitly denying that a self-hash proves receipt authenticity.

HF02 closes the review-freshness interval finding by applying the 90-day upper
bound to the complete interval from `rights_reviewed_at_utc` through
`review_valid_until_utc`, rather than only the interval after the revocation
check. Exact 90-day validity remains accepted; 90 days plus one second and a
stale historical rights review are rejected even when the revocation check is
recent. The corpus gate must still evaluate the receipt against its authority
as-of time.

# Annotation And Role Policy

Ground truth must come from independent human transcription. The corpus gate
must provide at least two independent transcribers, complete adjudication, a
frozen normalization profile and guideline hash, and coverage evidence for
simplified and traditional Chinese.

Role assignment is deferred to `Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01`.
Calibration, candidate, and holdout roles must be split by stable document
group, page-level random splitting is forbidden, source-content overlap checks
are mandatory, and holdout membership and truth remain sealed from provider and
threshold tuning.

# Storage Boundary

Private images, ground truth, license evidence, and raw locators belong only in
the explicit external runtime root named by
`ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT`. Encryption at rest is required. The
repository may retain only the policy registry, hash-only receipt manifests,
and aggregate role counts.

# Tests

Focused tests prove:

- policy and file hash binding;
- exact receipt-to-policy binding;
- exact allowed and forbidden rights categories;
- rights/license consistency;
- attribution and independent compliance-review binding;
- independent privacy-review binding;
- mandatory commercial, annotation and retention rights;
- privacy, confidentiality and revocation checks;
- rejection of raw locators, URLs, secrets, content and provider output;
- rejection of unresealed receipt integrity drift;
- rejection of self-promoted evidence authority;
- rejection of invalid or overlong review windows;
- exact 90-day boundary acceptance and stale rights-review rejection;
- document-group role and sealed-holdout discipline;
- per-document group-evidence binding;
- independent transcription and QA requirements;
- policy overclaim, duplicate-key and link rejection;
- the checked-in Chinese slice remains blocked and unassigned.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| rights-cleared private source policy defined | PASS |
| per-document hash-only receipt contract defined | PASS |
| receipt bound to exact policy id/SHA/gate | PASS |
| builder does not manufacture positive review facts | PASS |
| receipt authority remains pending external evidence verification | PASS |
| receipt digest authenticity explicitly not claimed | PASS |
| review chronology and 90-day validity bound | PASS |
| full rights-review freshness interval bounded | PASS |
| non-commercial and unknown rights rejected | PASS |
| commercial benchmark and derivative rights required | PASS |
| attribution obligations and independent rights review required | PASS |
| confidentiality and personal-data review required | PASS |
| privacy-review evidence hash required | PASS |
| raw locator, secret and content fields rejected | PASS |
| provider-independent transcription required | PASS |
| two-transcriber adjudicated QA required | PASS |
| document-group role isolation required | PASS |
| document-group evidence hash required per receipt | PASS |
| page-level random split prohibited | PASS |
| sealed holdout policy defined | PASS |
| external encrypted storage boundary defined | PASS |
| private corpus content absent from repository | PASS |
| Chinese corpus constructed | NOT_CLAIMED |
| Chinese role membership assigned | NOT_CLAIMED |
| Chinese slice authority | NOT_CLAIMED |
| OCR provider execution or quality | NOT_CLAIMED |

# Nonclaims

- No Chinese source document or ground-truth content is acquired or persisted.
- No source receipt is claimed to exist.
- No structurally valid receipt is treated as evidence-authority verified.
- No calibration, candidate, or holdout membership is assigned.
- No Chinese OCR slice authority or mandatory-slice completion is claimed.
- No OCR provider is executed and no OCR quality is measured.
- No production readiness or Kernel-P-Phase6 completion is claimed.

# Next Boundary

After independent source review and record acceptance, proceed to
`Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01`. That gate must construct the external
corpus under this policy, validate every source receipt, freeze transcription
guidelines and source/document groups, assign disjoint roles, keep holdout truth
sealed, and produce positive Chinese slice counts before any authority
reconciliation.
