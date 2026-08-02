---
goal_id: Kernel-P-Phase6-P6-Q01-CHINESE-SYNTHETIC-CORPUS01
phase: Kernel-P-Phase6
name: Controlled Synthetic Chinese OCR Regression Corpus
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: bfb5d9ad781a2be8cb309330f43f7306bc0d3057
implementation_sha: 6722851668f53bb99f24d26ab4b2b20388491cb7
latest_hotfix: Kernel-P-Phase6-P6-Q01-CHINESE-SYNTHETIC-CORPUS01-HF06
hotfix_status: implemented_pending_review
hotfix_baseline_sha: ccaf031197f46c099e1edd1f14ec081ac184614e
hotfix_implementation_sha: 4b80d059548a16ae2d10551308066d9c46420b45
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
- The tool is limited to construct/reconstruct/recover/verify orchestration. The degraded variant
  uses fixed contrast, blur, noise, and rotation parameters seeded per case.
- Ground-truth bytes are created and fsynced before the renderer is invoked. The verifier later
  reconstructs every expected case row from source-defined specs, fully decodes every PNG, requires
  the canonical dimensions/mode and non-empty rendered signal, and rechecks GT and image bytes.
- The checked-in receipt contains only aggregate counts, policy facts, rights pins, and hashes. It
  contains no image, GT text, runtime path, or private locator.
- HF04 closes the remaining copied-run proof ownership boundary. Public receipt construction requires two
  fresh destinations and owns both constructor invocations. It verifies both manifests, compares
  every registered artifact byte-for-byte, and derives the private proof internally. Pre-existing,
  copied, single-manifest, or caller-supplied proof inputs cannot be promoted into two-run evidence
  through the public API. Exception cleanup removes only runs whose constructor completed under the
  current call; an incomplete or concurrently appearing directory is retained for inspection.
- Canonical Pillow/FreeType/zlib pins remain mandatory for construction and rendering. Historical
  manifest/receipt verification compares persisted runtime facts to the source-defined pins but no
  longer requires the verification host to keep executing the original renderer build.
- Mutation operations now hold one non-blocking process-local and platform file lock for their full
  lifetime. The Windows path uses write-through replacement and final-file sync; the POSIX path syncs
  replacement files and affected parent directories. Corpus trees are synced before promotion.
- Reconstruction remains a journaled, crash-recoverable coordinated transaction across the external
  corpus and checked-in receipt; it is not described as a cross-volume atomic filesystem operation.
  The current pair is validated before backup. The phase journal supports rollback before commit and
  forward finalization after commit. If a `replacement_verified` pair is invalid after restart, the
  tool rolls back only when both validated prior-pair backups remain complete; otherwise it preserves
  the journal and available evidence for operator inspection. Verification refuses journaled
  intermediate state until explicit recovery completes.
- HF05 makes every mutation sidecar fail closed at the filesystem identity boundary. Lock, journal,
  and receipt-temporary files must be stable single-link regular files; symlink, junction, reparse,
  hard-link, stale-temp, and handle/path identity drift are rejected before mutation. Durable temp
  files are created exclusively and are never opened through a caller-controlled link.
- Initial construction now has its own durable journal rather than relying on reconstruction-only
  recovery. Its prepared, receipt-backed-up, corpus-published, receipt-published, and pair-verified
  phases restore the prior receipt and remove only transaction-owned completed output before commit,
  or forward-finalize a validated committed pair after restart. The existing reconstruction journal
  schema remains readable and unchanged.
- The CLI publish seam removes proof directories only after both constructor runs completed under the
  current call. An incomplete constructor directory remains available for operator inspection, so the
  outer tool no longer reverses the public builder's ownership fix.
- Cross-process lock behavior is now checked with independent Python processes. A live holder rejects
  a competing process, and an operating-system hard termination releases the file lock. Construction
  recovery is exercised after hard process exits during build, corpus publication, receipt
  publication, and verified-finalization boundaries.
- HF06 upgrades new construction journals to v2 and binds every prior checked-in receipt to its exact
  SHA-256 and byte size before any backup or corpus mutation. Rollback proves that the bound receipt
  is available either as the transaction backup or as the unchanged current receipt before deleting
  corpus output, receipt state, or the journal. Identity-unbound v1 construction journals remain
  parseable but fail closed when a prior receipt existed, even if an unbound backup is present.
- Construction `pair_verified` and reconstruction `replacement_verified` are now durable commit
  points with one decision rule. If journal replacement succeeds but its final sync reports an
  error, the live process invokes the same validation/finalization state machine used after restart;
  the same persisted state can no longer roll back live and commit after restart.
- Windows lock-path inspection may open an existing path handle solely to compare handle/path
  identity because Python exposes no `O_NOFOLLOW` flag on Windows. A linked or unstable lock is
  rejected before content mutation or platform lock acquisition. Exclusive journal/receipt temp
  creation continues to reject pre-existing linked paths without opening them.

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

- HF04 focused synthetic corpus tests: `24 passed`.
- HF04 clean-source Chinese/corpus/slice/authority regression: `204 passed, 4 skipped, 1 fixed-timeout
  failure`. The timed-out external supervisor test passed alone (`1 passed` in 64.73 seconds); no HF04
  corpus, lock, recovery, authority, or receipt assertion failed.
- Focused Ruff and format checks: PASS.
- Focused Pyright and mypy across implementation, tests, and tool: PASS.
- `make tidy`: PASS; 926 package files unchanged.
- `make check`: Ruff, Pyright, mypy (927 source files), and tools bytecode compilation passed before
  the pre-existing MIG01 inventory drift (`expected 742, got 743`) stopped the target.
- HF04 committed-source `make test`: NOT COMPLETE. The run reached 99 percent and emitted five
  failure markers before the 1500-second command limit terminated it without a final summary. Four
  pre-existing failures remain independently identified as the CI install `6/5` debt and three
  MIG01 `743/742` inventory debts. The supervisor fixed-timeout test passes alone but can exceed its
  internal 120-second limit under aggregate load. This run is not recorded as PASS.
- Real external re-read verification: PASS against the unchanged manifest seal
  `5985f0ee4a580fcca4964849ec7cc77f12423f7d30550c31efc343c60352724b` and existing checked-in
  receipt. No external corpus reconstruction was required.
- HF05 focused synthetic corpus tests: `31 passed`, including linked sidecar rejection, actual CLI
  incomplete-evidence retention, cross-process lock contention and release, and four hard-exit
  construction recovery phases.
- HF05 clean-source Chinese/corpus/slice/authority regression after implementation commit:
  `212 passed, 4 skipped`. All authority workers accepted the committed runtime source.
- HF05 focused Ruff and format checks, strict Pyright, mypy, and pre-commit hooks: PASS.
- HF05 real external EFS corpus re-read verification: PASS with unchanged manifest seal
  `5985f0ee4a580fcca4964849ec7cc77f12423f7d30550c31efc343c60352724b`.
- HF05 `make tidy`: PASS; 926 package files unchanged. `make check` passed Ruff, Pyright, mypy over
  927 source files, and tool compilation before the pre-existing MIG01 inventory drift
  (`expected 742, got 743`) stopped the target.
- HF05 `make test`: `8636 passed, 35 skipped, 5 failed`. The failures are the existing CI install
  `6/5` debt, three existing MIG01 `743/742` inventory assertions, and the existing MinerU supervisor
  fixed-timeout test under aggregate load. The supervisor test passed alone (`1 passed` in 32.49
  seconds). No HF05 corpus, transaction, sidecar, lock, or recovery test failed.
- HF06 focused synthetic corpus tests: `37 passed`. The suite now executes the real fake-asset CLI
  construction transaction and covers prior-receipt hash/size binding, invalid current receipt with
  missing backup, v1 identity-unbound recovery with and without backup, and post-replace commit-marker
  failures for construction and reconstruction.
- HF06 committed-source Chinese corpus/lane/authority/slice regression: `208 passed, 4 skipped`.
- HF06 focused Ruff and format checks, strict Pyright, mypy, and implementation pre-commit hooks:
  PASS.
- HF06 real external EFS corpus re-read verification: PASS against the unchanged 24-case corpus and
  manifest seal `5985f0ee4a580fcca4964849ec7cc77f12423f7d30550c31efc343c60352724b`;
  no external corpus reconstruction or write occurred.
- HF06 `make tidy`: PASS; 926 package files unchanged. `make check` passed Ruff, Pyright, mypy over
  927 source files, and tool compilation before the existing MIG01 inventory drift (`expected 742,
  got 743`) stopped the target.
- HF06 clean committed-source `make test`: `8643 passed, 35 skipped, 4 failed`. The remaining failures
  are the existing CI install `6/5` assertion and three existing MIG01 `743/742` inventory assertions.
  All 21 release-authority failures observed while the HF06 runtime files were intentionally dirty
  disappeared after the implementation commit; no HF06 test failed.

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
| incomplete/unowned run directory is not deleted by receipt cleanup | PASS |
| actual CLI path preserves incomplete/unowned constructor evidence | PASS |
| construction runtime pinned; archival verification durable | PASS |
| mutation ownership is process-local and platform-file-lock enforced | PASS |
| independent-process lock contention and hard-termination release | PASS |
| sidecar symlink/reparse/hard-link identity rejected | PASS |
| durable sidecar temp creation is exclusive and non-following | PASS |
| initial construction has journaled rollback/finalization | PASS |
| hard-exit construction phases recover deterministically | PASS |
| construction journal binds prior receipt SHA-256 and size | PASS |
| identity-unbound v1 prior-receipt recovery fails closed | PASS |
| rollback validates restorable receipt before destructive cleanup | PASS |
| live and restarted commit-marker decisions are identical | PASS |
| real CLI construction transaction is exercised end to end | PASS |
| Windows write-through and final-file sync path exercised | PASS |
| pre-commit reconstruction rollback is journaled and recoverable | PASS |
| verified replacement finalization is journaled and recoverable | PASS |
| invalid verified replacement rolls back only with complete prior backups | PASS |
| incomplete prior backup state preserves journal/evidence and stops | PASS |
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

Perform an independent HF06 source review of this gate. Acceptance, if granted, is limited to
`controlled_synthetic_chinese_ocr_regression` and
`deterministic_render_and_degradation_evidence`. Real-world Chinese authority remains a separate
future gate before mandatory Chinese slice reconciliation can pass.
