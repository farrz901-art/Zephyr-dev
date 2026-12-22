---
goal_id: Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01-CONTRACT-AMENDMENT01
phase: Kernel-P-Phase6
name: Chinese Corpus Evidence Lane Contract Amendment
mode: Implementation_Gate
status: accepted
baseline_sha: 56f98db1b1f51ce97169b266e36ab212929b6387
accepted_sha: d0e407a933ddff62d466b94255fd4afeb2d911c2
record_only: false
---

# Scope

This gate adapts Chinese corpus construction to a single-human project without
weakening or rewriting the accepted real-world authority policy. It defines
three separate evidence lanes and keeps their claims non-interchangeable.

No corpus is constructed by this gate. The operator-authorized external root is
provided through `ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT`; its absolute path and all
private corpus content remain outside the repository.

# Source Reality

The accepted source policy requires at least two independent human
transcribers and adjudication. One reviewer performing multiple passes is not
independent transcription. Existing OmniDocBench assets are restricted to
internal research and CORD v2 is not Chinese document OCR authority data.

The original source policy, policy SHA, receipt contract, and strict human
annotation requirements remain unchanged and are bound into the new lane
contract.

# Evidence Lanes

`independent_human_real_world_authority` remains the only lane capable of
becoming a real-world Chinese release-authority candidate. It is deferred until
qualified independent annotation resources or a qualifying pre-annotated
dataset exists.

`synthetic_controlled_regression` permits deterministic construction from
rights-cleared source text and fonts. Ground truth must exist before rendering;
render and degradation seeds, input/ground-truth hashes, document grouping,
simplified/traditional coverage, numeric-dense coverage, and mixed-language
coverage are mandatory. It proves controlled synthetic regression only.

`single_reviewer_pilot` permits one reviewer to perform at least two blind,
time-separated passes for internal error discovery. The contract records zero
independent transcribers, one reviewer, a minimum 24-hour separation, and
requires timestamp and pass-content hash evidence. It cannot claim independent
transcription, independent holdout custody, mandatory Chinese slice completion,
or real-world release authority.

# Authority Boundary

Provider/model output is forbidden from ground truth in every lane. Synthetic
and pilot evidence cannot authorize the checked-in Chinese mandatory slice.
That slice remains `blocked_pending_authority_data` with no authorized dataset.

Document groups, not pages, remain the role-isolation unit. Synthetic and
single-reviewer holdouts may be hidden from provider and threshold tuning, but
independent custody is explicitly not claimed in a single-human project.

# Storage Boundary

The lane contract records only the environment-variable name. It contains no
absolute runtime path, document content, ground-truth text, provider output, or
secret. Private content remains in the operator-authorized external runtime
plane and is not checked into the repository.

# HF01 Source-Review Remediation

HF01 baseline: `b0c71eb9f16f997927e5d62509fc83ef2bbc2a08`.

HF01 closes the independent source-review findings by:

- freezing the complete status, allowed-claim, blocked-claim, annotation, and
  reviewer payload for every lane;
- rejecting a re-signed lane that injects a positive authority claim or changes
  a lane status;
- representing the single-reviewer pilot as zero independent transcribers and
  one reviewer with two blind passes separated by at least 24 hours;
- requiring timestamp and per-pass content-hash evidence for that pilot;
- explicitly inheriting encryption-at-rest and the original repository
  artifact whitelist for the external runtime plane;
- rejecting `..`, parent symlink, parent junction, leaf link, and hardlink
  contract paths.

HF01 does not construct either corpus lane and does not authorize the Chinese
mandatory slice.

# HF02 Source-Review Remediation

HF02 baseline: `f61260be257a6fb4a6e4e7fd413acfbe8994c5e7`.

HF02 closes the remaining loader error-channel findings. All path inspection,
open, identity, read, close, and post-read filesystem failures are normalized
to a fixed `ChineseCorpusLaneValidationError` message. The displayed exception
contains neither the caller-supplied absolute path nor the underlying private
I/O diagnostic. Existing link, traversal, hardlink, contract-seal, and lane
semantics remain unchanged.

# HF03 Source-Review Remediation

HF03 baseline: `2c50084fb33e49bdee64d6164ece8274ca6994e3`.

HF03 closes the remaining content-controlled error reflection. Duplicate JSON
keys now produce a fixed validation message without echoing the key. Focused
red-team cases cover Windows and Unix absolute-path keys plus a secret-like key.
The underlying duplicate-key rejection remains fail-closed.

# Tests

Focused tests prove:

- the lane contract is contract-hash and file-hash bound;
- the accepted source policy and its SHA remain unchanged;
- the strict two-transcriber/adjudication rule cannot be weakened;
- synthetic evidence cannot become real-world authority;
- single-reviewer double-pass evidence remains pilot-only;
- complete lane status and claim payloads reject re-signed drift;
- pilot pass separation, timestamps, and content hashes are required;
- provider output is forbidden from all ground-truth lanes;
- absolute runtime paths remain absent from the control plane;
- external content remains encrypted and repository output stays whitelisted;
- the Chinese authority slice remains blocked;
- missing private paths and injected identity I/O failures produce sanitized
  domain errors without an underlying displayed exception chain;
- duplicate keys containing path or secret-like content are rejected without
  reflecting the key into the displayed error;
- duplicate-key, parent-link, junction, hardlink, traversal, and
  resealed-overclaim inputs fail closed.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| original independent-human authority policy preserved | PASS |
| synthetic controlled-regression lane defined | PASS |
| single-reviewer pilot lane defined | PASS |
| single reviewer is not represented as an independent transcriber | PASS |
| pilot two-pass timing and hash evidence frozen | PASS |
| provider output forbidden from ground truth | PASS |
| complete status and claim vocabulary frozen by lane | PASS |
| synthetic real-world authority overclaim blocked | PASS |
| single-reviewer independence overclaim blocked | PASS |
| document-group role isolation preserved | PASS |
| independent holdout custody not fabricated | PASS |
| external runtime root remains environment-bound | PASS |
| encryption-at-rest and repository whitelist inherited | PASS |
| authorized absolute path absent from repository | PASS |
| loader errors redact paths and private I/O diagnostics | PASS |
| duplicate-key errors do not reflect input content | PASS |
| parent link/junction and traversal rejected | PASS |
| Chinese corpus constructed | NOT_CLAIMED |
| Chinese mandatory slice complete | NOT_CLAIMED |
| real-world Chinese release authority | NOT_CLAIMED |

# Nonclaims

- No synthetic or real-world Chinese corpus is constructed.
- No single-reviewer transcription is performed.
- No Chinese mandatory slice is authorized.
- No real-world Chinese OCR quality or release authority is claimed.
- No independent holdout custody is claimed.
- No OCR provider is executed.
- No production readiness or Kernel-P-Phase6 completion is claimed.

# Next Boundary

After independent source review and record acceptance, proceed first to
`Kernel-P-Phase6-P6-Q01-CHINESE-SYNTHETIC-CORPUS01`. The single-reviewer pilot
is optional and remains non-authoritative. The independent-human real-world
authority lane stays deferred until its original resource requirements can be
met.
