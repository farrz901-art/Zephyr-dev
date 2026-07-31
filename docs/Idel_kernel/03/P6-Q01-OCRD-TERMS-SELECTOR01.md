---
goal_id: Kernel-P-Phase6-P6-Q01-OCRD-TERMS-SELECTOR01-HF01
phase: Kernel-P-Phase6
name: OCR-D Terms And Selector Boundary Repair
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: a352bf24d44743998394729a88d00e35d7ff254e
accepted_sha: pending_review
record_only: false
---

# Scope

This hotfix replaces an unproven OCR-D acquisition assumption with a pinned,
machine-validated, fail-closed terms and selector decision. It does not download
the OCR-D corpus, assign benchmark roles, change the main OCR slice authority,
or execute an OCR provider.

# Official Source Binding

- OCR-D `gt_structure_text` release tag: `v1.5.0`
- Pinned tag commit: `839415462579c0f2fc049afbcdd3a87dcd699970`
- Release id: `168024534`
- Release assets: 70 total, including 68 corpus `.ocrd.zip` archives
- Corpus archive bytes recorded from release metadata: `1,636,163,418`
- Repository `LICENSE.md`, `METADATA.yml`, source-tree, and release metadata
  asset are bound by SHA256 values in the checked-in decision.
- The official OCR-D data notice says ground truth is CC-BY-SA while image data
  may have different licenses and requires separate clearance.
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
  official-source hashes, complete document-group inventory, unresolved terms,
  blockers, nonclaims, slice candidate counts, and sealed evidence hash.
- `kernel_p_phase6_ocrd_terms_selector.py` validates an exact closed schema,
  rejects duplicate JSON keys and unknown fields, verifies all pinned counts and
  hashes, and exposes an acquisition guard that always fails while blockers
  remain.
- Focused tests cover source/release binding, inventory completeness, release
  mismatch, slice evidence boundaries, anti-overclaim mutations, duplicate keys,
  evidence seals, and unchanged main slice authority.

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
- official terms notice pinned: PASS
- metadata asset and repository files hash-bound: PASS
- complete metadata-only document inventory sealed: PASS
- 69 metadata groups versus 68 archives made explicit: PASS
- per-document language counts validated: PASS
- clean label not inferred from missing degradation: PASS
- aggregate labels not promoted to document labels: PASS
- acquisition guard fail-closed: PASS
- role assignment remains unauthorized: PASS
- provider execution absent: PASS
- main slice authority unchanged: PASS
- OCR-D archive SHA256 authority: FAIL_BLOCKED
- per-asset image rights clearance: FAIL_BLOCKED

# Nonclaims

- OCR-D corpus acquired
- OCR-D corpus commercially authorized
- OCR-D archive integrity proven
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
