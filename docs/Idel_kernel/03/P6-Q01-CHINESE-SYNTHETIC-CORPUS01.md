---
goal_id: Kernel-P-Phase6-P6-Q01-CHINESE-SYNTHETIC-CORPUS01
phase: Kernel-P-Phase6
name: Controlled Synthetic Chinese OCR Regression Corpus
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: bfb5d9ad781a2be8cb309330f43f7306bc0d3057
implementation_sha: 6722851668f53bb99f24d26ab4b2b20388491cb7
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
- `kernel_p_phase6_chinese_synthetic_corpus.py` under `tools/` renders deterministic grayscale PNGs
  with Pillow and the pinned Noto CJK fonts. The degraded variant uses fixed contrast, blur, noise,
  and rotation parameters seeded per case.
- Ground-truth bytes are created and fsynced before the renderer is invoked. The verifier later
  reconstructs every expected case row from source-defined specs and rechecks GT and image bytes.
- The checked-in receipt contains only aggregate counts, policy facts, rights pins, and hashes. It
  contains no image, GT text, runtime path, or private locator.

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
- Roles: 8 calibration, 8 candidate, 8 holdout cases.
- Profiles: 6 Simplified Chinese, 6 Traditional Chinese, 6 numeric-dense, and 6
  mixed-language cases.
- Every role/profile pair has one clean and one deterministically degraded rendering in the same
  document group.
- Holdout GT is stored under the external `holdout_sealed` partition. Independent custody is not
  claimed.

# Evidence And Determinism

- External manifest seal:
  `14c06c32ca86bee326fa39dfb9fcce601bcea9e9aab40708f98efc9e4929f332`.
- Repeated-run complete-manifest SHA256:
  `23cfd1e94430ec63b4ea33bb3a54724949a49a41bfb7c0498ad5fdf4c3ce2cfc`.
- Case-set SHA256:
  `a8f7466a52bff25ed1ffb8359c1e427786c8c9ce30f10dfff4bd677179717288`.
- Artifact-set SHA256:
  `27f54d4d2bbf2a07bc1bd9a6beed9f3e7eb8c01053f0eedc5f5092ff8383aa02`.
- Public receipt seal:
  `b7ebfc664312716b3de028e9b27cb47b8da82bc9f7ebe06e5f54f915f4c551a1`.
- The external verifier rechecks EFS, font/license pins, all artifact sizes/hashes, every case's
  semantic binding, and the unregistered-output set. The checked-in receipt is then validated
  against the verified external manifest.

# Tests And Checks

- Focused synthetic/lane tests: `36 passed, 2 skipped`.
- Chinese/corpus/slice authority regression: `182 passed, 4 skipped`.
- `make tidy`: PASS; 926 existing package files unchanged.
- Full Ruff, Pyright, mypy (927 source files), and tools bytecode compilation: PASS.
- `make check` remains blocked only by the pre-existing MIG01 inventory drift
  (`expected 742, got 743`).
- Pre-commit `make test` on the intentionally dirty implementation tree: `8596 passed, 35
  skipped, 25 failed`; 21 failures are the release-authority clean-source guard rejecting these
  uncommitted runtime-relevant files, while the remaining four are the pre-existing CI install
  `6/5` and MIG01 `743/742` debts.
- Post-implementation-commit `make test` reached 99% before the 903-second command timeout and
  emitted exactly four failures. A focused rerun confirmed all four are the same pre-existing CI
  install `6/5` failure and three MIG01 `743/742` failures; the 21 dirty-source guard failures were
  eliminated on committed source.
- Real external construction: PASS, including two-run byte comparison.
- Independent external re-read verification: PASS.
- Visual inspection of Simplified, Traditional, and degraded numeric-dense PNGs: PASS; no missing
  glyph boxes or clipping, and the degraded sample remains readable.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| synthetic lane authorization enforced | PASS |
| content/font rights evidence pinned | PASS |
| Simplified and Traditional Chinese represented | PASS |
| numeric-dense and mixed-language represented | PASS |
| calibration/candidate/holdout counts positive | PASS |
| document-group role isolation | PASS |
| ground truth preexists render | PASS |
| deterministic render/degradation seeds | PASS |
| repeated run byte/hash determinism | PASS |
| input and ground-truth hashes recorded | PASS |
| provider-generated ground truth prohibited | PASS |
| external encrypted runtime storage | PASS |
| public receipt contains no corpus content/path | PASS |
| tampered font/input/case semantics rejected | PASS |
| unregistered-output detector clean | PASS |
| controlled synthetic Chinese OCR regression | IMPLEMENTED_PENDING_REVIEW |
| real-world Chinese release authority | NOT_CLAIMED |
| mandatory Chinese slice complete | NOT_CLAIMED |

# Nonclaims

- No real-world Chinese document distribution is represented.
- No real-world Chinese OCR quality or release authority is claimed.
- No mandatory Chinese slice completion is claimed.
- No independent holdout custody is claimed.
- No OCR provider quality, threshold promotion, or holdout evaluation is claimed.
- No production readiness or Kernel-P-Phase6 completion is claimed.

# Next Boundary

Perform an independent source review of this gate. Acceptance, if granted, is limited to
`controlled_synthetic_chinese_ocr_regression` and
`deterministic_render_and_degradation_evidence`. Real-world Chinese authority remains a separate
future gate before mandatory Chinese slice reconciliation can pass.
