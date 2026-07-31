---
goal_id: Kernel-P-Phase6-P6-Q01-OCRD-TERMS-SELECTOR01-HF02
phase: Kernel-P-Phase6
name: OCR-D Terms Receipt And Guard Scope Repair
mode: Implementation_Gate
status: accepted
baseline_sha: 1431f24cb19f67c252b6bd2aa534fcc2415ceea8
accepted_sha: 5688c7180e50a0887a5f9a9a0f86ace359ba9210
record_only: false
---

# Scope

HF02 repairs the independent-review findings from HF01. It binds the critical
OCR-D image-rights caveat to immutable official website source bytes and records
that the acquisition guard is helper-level, not repository-wide enforcement. It
does not download the OCR-D corpus, assign benchmark roles, change the main OCR
slice authority, or execute an OCR provider.

# Official Source Binding

- OCR-D `gt_structure_text` release tag: `v1.5.0`
- Pinned tag commit: `839415462579c0f2fc049afbcdd3a87dcd699970`
- Release id: `168024534`
- Release assets: 70 total, including 68 corpus `.ocrd.zip` archives
- Corpus archive bytes recorded from release metadata: `1,636,163,418`
- Repository `LICENSE.md`, `METADATA.yml`, source-tree, and release metadata
  asset are bound by SHA256 values in the checked-in decision.
- The official OCR-D data notice is pinned through
  `OCR-D/ocrd-website@c1f6439c6f2e02f6388a2f46785bbaa2499191ba`,
  `site/en/data.md`, Git blob `d93c6f07198a896104b22d6569e8f5ae9739b604`,
  byte size `3463`, and SHA256
  `156d68c157d1213a7b974ab99c2a8a93b4961dcfbb6513e62dbf86204f686d9a`.
- That immutable source says ground truth is CC-BY-SA while image data may have
  different licenses and requires contact with the project or owning library.
- GitHub release metadata does not publish SHA256 digests for the 68 corpus
  archives.

# Metadata Inventory

The pinned metadata-only inventory contains 69 document groups and 217 pages.
There are 68 matching release archives. `kant_aufklaerung_1784` has no matching
release archive.

Per-document language metadata contains:

- `deu`: 57 document groups
- `ger`: 2 document groups
- `lat`: 10 document groups

The metadata does not establish positive document-level labels for clean,
degraded, English, or mixed-language authority. Corpus-level aggregate wording
is not promoted to document-level truth.

# Implementation

- `kernel_p_phase6_ocrd_terms_selector.json` records the exact release,
  immutable official-source receipts, complete document-group inventory,
  unresolved terms, blockers, nonclaims, slice candidate counts, helper-level
  enforcement scope, and sealed evidence hash.
- `kernel_p_phase6_ocrd_terms_selector.py` validates an exact closed schema,
  rejects duplicate JSON keys and unknown fields, verifies all pinned counts and
  hashes, and exposes a helper-level acquisition guard that always fails while
  blockers remain.
- Focused tests cover source/release binding, inventory completeness, release
  mismatch, slice evidence boundaries, anti-overclaim mutations, duplicate keys,
  immutable notice receipt tampering, enforcement-scope overclaim rejection,
  evidence seals, and unchanged main slice authority.

# Acquisition Enforcement Scope

The current guard has no repository acquisition callsite because no OCR-D
acquisition implementation exists. Its accepted scope is `helper_level`.
Repository-wide enforcement is not claimed.

`Kernel-P-Phase6-P6-Q01-OCRD-ACQUISITION01` must integrate the guard before any
download, add bypass tests, resolve per-asset image rights, and establish
independently verified selected-archive SHA256 values.

# Decision

`OCR-D terms/selector evidence`: `SOURCE_DEFINED_AND_FOCUSED_TEST_PROVEN`

`OCR-D acquisition`: `NOT_AUTHORIZED`

`OCR-D benchmark authority`: `NOT_CLAIMED`

The only positive candidate inventory is 68 scan document groups, but its
authority count remains zero because per-asset image rights and corpus archive
SHA256 values are unresolved. No calibration, candidate, or holdout role is
assigned.

# Acceptance Matrix

- official release and commit pinned: PASS
- official terms notice immutably source-bound: PASS
- metadata asset and repository files hash-bound: PASS
- complete metadata-only document inventory sealed: PASS
- 69 metadata groups versus 68 archives made explicit: PASS
- per-document language counts validated: PASS
- clean label not inferred from missing degradation: PASS
- aggregate labels not promoted to document labels: PASS
- helper-level acquisition guard fail-closed: PASS
- repository-wide acquisition enforcement: NOT_CLAIMED
- role assignment remains unauthorized: PASS
- provider execution absent: PASS
- main slice authority unchanged: PASS
- OCR-D archive SHA256 authority: FAIL_BLOCKED
- per-asset image rights clearance: FAIL_BLOCKED

# Nonclaims

- OCR-D corpus acquired
- OCR-D corpus commercially authorized
- OCR-D archive integrity proven
- repository-wide OCR-D acquisition enforcement
- OCR-D scan authority accepted
- clean slice covered
- degraded slice covered
- English slice covered
- mixed-language slice covered
- mandatory OCR slice coverage complete
- calibration, candidate, or holdout roles assigned
- OCR provider quality promoted

# Next Boundary

Do not enter OCR-D corpus acquisition from this record alone. A subsequent gate
must either:

1. establish per-asset image rights and independently verified SHA256 values for
   every selected archive, then authorize a bounded selector; or
2. select a replacement corpus whose terms, immutable artifacts, labels, and
   acquisition chain satisfy the mandatory slice authority contract.
