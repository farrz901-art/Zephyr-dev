---
goal_id: Kernel-P-Phase6-P6-Q01-CHINESE-SYNTHETIC-CORPUS01
phase: Kernel-P-Phase6
name: Controlled Synthetic Chinese OCR Regression Corpus
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: bfb5d9ad781a2be8cb309330f43f7306bc0d3057
implementation_sha: 6722851668f53bb99f24d26ab4b2b20388491cb7
latest_hotfix: Kernel-P-Phase6-P6-Q01-CHINESE-SYNTHETIC-CORPUS01-HF03
hotfix_status: implemented_pending_review
hotfix_baseline_sha: 166ff7166331a962d07142cf5dca8465224df1c3
hotfix_implementation_sha: 38b6c6695ce8493651fbeb34b40717f96133e920
accepted_sha: pending_review
record_only: false
---

# Scope

This gate constructs the `synthetic_controlled_regression` lane authorized by the accepted
Chinese corpus lane contract. It supplies deterministic Simplified Chinese, Traditional Chinese,
numeric-dense, and mixed-language OCR regression inputs. It does not supply real-world Chinese
release authority.

# Source Reality

- The accepted lane contract requires pre-render programmatic ground truth, fixed render and
  degradation seeds, document-group role isolation, input/GT hashes, font/content rights evidence,
  external encrypted storage, and no provider-generated ground truth.
- No prior synthetic corpus constructor, checked-in hash-only receipt, or external corpus existed.
- The authorized external root is supplied only through
  `ZEPHYR_P6_Q01_CHINESE_CORPUS_ROOT`; its absolute value is not checked in.
- The external root is protected with NTFS EFS. Construction and verification reject a root or
  corpus artifact without the Windows encrypted-file attribute.

# Implementation

- `kernel_p_phase6_chinese_synthetic_corpus.py` defines the immutable case inventory, source text,
  role/group assignment, font pins, path/encryption boundaries, construction manifest, verifier,
  repeated-run comparison, and public receipt validation.
- The testing module owns the fixed canonical Pillow renderer. The public constructor no longer
  accepts renderer injection, and the manifest pins Pillow `12.1.1`, FreeType `2.14.1`, zlib
  `1.3.1`, and renderer id `pillow-noto-cjk-png-v2`.
- The tool is limited to construct/reconstruct/recover/verify orchestration. The degraded variant uses fixed
  contrast, blur, noise, and rotation parameters seeded per case.
- Ground-truth bytes are created and fsynced before the renderer is invoked. The verifier later
  reconstructs every expected case row from source-defined specs, fully decodes every PNG, requires
  the canonical dimensions/mode and non-empty rendered signal, and rechecks GT and image bytes.
- The checked-in receipt contains only aggregate counts, policy facts, rights pins, and hashes. It
  contains no image, GT text, runtime path, or private locator.
- HF03 closes the remaining copied-run proof boundary. Public receipt construction requires two
  fresh destinations and owns both constructor invocations. It verifies both manifests, compares
  every registered artifact byte-for-byte, and derives the private proof internally. Pre-existing,
  copied, single-manifest, or caller-supplied proof inputs cannot be promoted into two-run evidence
  through the public API.
- Canonical Pillow/FreeType/zlib pins remain mandatory for construction and rendering. Historical
  manifest/receipt verification compares persisted runtime facts to the source-defined pins but no
  longer requires the verification host to keep executing the original renderer build.
- Reconstruction is a journaled, crash-recoverable coordinated transaction across the external
  corpus and checked-in receipt; it is not described as a cross-volume atomic filesystem operation.
  The durable phase journal supports rollback to the prior validated pair before commit and forward
  finalization of a validated replacement pair after commit. Verification refuses every intermediate
  state until the explicit `recover` action completes. Failed replacement evidence and prior backups
  remain available when recovery encounters another I/O failure.

# Font And Content Rights

- Content is deterministic Zephyr-authored programmatic text; OCR/provider output is not used.
- Fonts are Noto Sans CJK `Sans2.004`, fixed to upstream commit
  `523d033d6cb47f4a80c58a35753646f5c3608a78`.
- License: SIL Open Font License 1.1.
- `NotoSansCJKsc-Regular.otf`: 16,437,364 bytes,
  SHA256 `2c76254f6fc379fddfce0a7e84fb5385bb135d3e399294f6eeb6680d0365b74b`.
- `NotoSansCJKtc-Regular.otf`: 16,435,884 bytes,
  SHA256 `dce08bd4fd91aa8aa76ed8fea4b694c2dfb8550f67871e326843212ddbeb88b4`.
- License file SHA256:
  `6a73f9541c2de74158c0e7cf6b0a58ef774f5a780bf191f2d7ec9cc53efe2bf2`.

# Corpus Shape

- 24 cases in 12 document groups.
- Roles: 8 calibration, 8 candidate, and 8 `synthetic_holdback` cases.
- Profiles: 6 Simplified Chinese, 6 Traditional Chinese, 6 numeric-dense, and 6
  mixed-language cases.
- Every role/profile pair has one clean and one deterministically degraded rendering in the same
  document group.
- `synthetic_holdback` is explicitly source-reconstructable regression content. It is not a release
  holdout, is not threshold-tuning eligible, and has no independent custody claim.

# Evidence And Determinism

- External manifest seal:
  `5985f0ee4a580fcca4964849ec7cc77f12423f7d30550c31efc343c60352724b`.
- Sealed two-run determinism proof:
  `e84f6c1bd9fa246175fc3fd9947b4d4babb88cf7a7aa795ac4f6307cb7ba77f5`.
- Both complete run-manifest hashes:
  `d031c1d21a980bede5f6e55a7cc588a70aacc37cc2b6f0ff6f73b8103754eebe`.
- Case-set SHA256:
  `d7addf3c848d012fd59d737d6d2dab2a3a3c74c7e8a26bad04d3f0fb8e055439`.
- Artifact-set SHA256:
  `61f62005283b4d1f08c0d33171f539a4553a66a8550cc6ae6bbacd4ff4eebcec`.
- Public receipt seal:
  `de281de9cd672eed84a4cbe97c59b22437232fc0dd585722fe8424813f17d077`.
- The external verifier rechecks EFS, font/license pins, all artifact sizes/hashes, every case's
  semantic binding, and the unregistered-output set. The checked-in receipt is then validated
  against the verified external manifest.

# Tests And Checks

- HF03 focused synthetic corpus tests: `19 passed`.
- HF03 clean-source Chinese/corpus/slice/authority regression: `200 passed, 4 skipped`.
- Focused Ruff and format checks: PASS.
- Focused Pyright and mypy across implementation, tests, and tool: PASS.
- `make tidy`: PASS; 926 package files unchanged.
- `make check`: Ruff, Pyright, mypy (927 source files), and tools bytecode compilation passed before
  the pre-existing MIG01 inventory drift (`expected 742, got 743`) stopped the target.
- HF03 committed-source `make test`: `8625 passed, 35 skipped, 4 failed` in 727.75 seconds. The four
  failures are the pre-existing CI install `6/5` debt and three MIG01 `743/742` inventory debts. No
  synthetic corpus, authority, transaction-recovery, or copied-run proof test failed.
- Real external re-read verification: PASS against the unchanged manifest seal
  `5985f0ee4a580fcca4964849ec7cc77f12423f7d30550c31efc343c60352724b` and existing checked-in
  receipt. No external corpus reconstruction was required.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| synthetic lane authorization enforced | PASS |
| content/font rights evidence pinned | PASS |
| Simplified and Traditional Chinese represented | PASS |
| numeric-dense and mixed-language represented | PASS |
| calibration/candidate/synthetic-holdback counts positive | PASS |
| document-group role isolation | PASS |
| ground truth preexists render | PASS |
| production constructor rejects renderer injection | PASS |
| PNG full decode, canonical shape, and rendered-signal validation | PASS |
| deterministic render/degradation seeds | PASS |
| receipt proof owns two fresh verified constructions | PASS |
| single-manifest/caller-supplied proof path rejected | PASS |
| copied/pre-existing run proof path rejected | PASS |
| construction runtime pinned; archival verification durable | PASS |
| pre-commit reconstruction rollback is journaled and recoverable | PASS |
| verified replacement finalization is journaled and recoverable | PASS |
| intermediate transaction state rejected by verification | PASS |
| cross-volume filesystem atomicity | NOT_CLAIMED |
| input and ground-truth hashes recorded | PASS |
| provider-generated ground truth prohibited | PASS |
| external encrypted runtime storage | PASS |
| public receipt contains no corpus content/path | PASS |
| tampered font/input/case semantics rejected | PASS |
| unregistered-output detector clean | PASS |
| controlled synthetic Chinese OCR regression | IMPLEMENTED_PENDING_REVIEW |
| release holdout present | NOT_CLAIMED |
| real-world Chinese release authority | NOT_CLAIMED |
| mandatory Chinese slice complete | NOT_CLAIMED |

# Nonclaims

- No real-world Chinese document distribution is represented.
- No real-world Chinese OCR quality or release authority is claimed.
- No mandatory Chinese slice completion is claimed.
- No independent holdout custody is claimed.
- No sealed release holdout or synthetic holdback secrecy is claimed.
- No OCR provider quality, threshold promotion, or holdout evaluation is claimed.
- No production readiness or Kernel-P-Phase6 completion is claimed.

# Next Boundary

Perform an independent source review of this gate. Acceptance, if granted, is limited to
`controlled_synthetic_chinese_ocr_regression` and
`deterministic_render_and_degradation_evidence`. Real-world Chinese authority remains a separate
future gate before mandatory Chinese slice reconciliation can pass.
