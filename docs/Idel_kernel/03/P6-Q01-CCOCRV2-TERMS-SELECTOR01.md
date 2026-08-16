---
goal_id: Kernel-P-Phase6-P6-Q01-CCOCRV2-TERMS-SELECTOR01
phase: Kernel-P-Phase6
name: CCOCRV2 Terms And Mandatory-Slice Selector
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: dd934154d1af29513bb98cf5f1b42dece8708acc
implementation_sha: c398c7fc67290cc872441df8b3a226415dccefda
accepted_sha: pending_review
record_only: false
---

# Scope

This gate audits CC-OCR V2 as a candidate source for the blocked Chinese, English,
numeric-dense, and mixed-language OCR authority slices. It pins official repository revisions,
the remote file inventory, recognition-only transcription candidates, provisional
ground-truth-derived selectors, role-isolation prerequisites, and fail-closed terms behavior.

This gate does not download corpus bytes, authorize acquisition, assign evaluation roles, disclose
holdout membership, modify the canonical OCR slice authority, execute an OCR provider, calibrate a
threshold, or report OCR quality.

# Official Source Binding

The Hugging Face dataset is pinned to revision
`f80226d958d748daa0bf805ed6f69c2d41823e80`, last modified
`2026-05-18T09:43:43.000Z`. Its 21,307-file path/blob/LFS inventory totals 5,189,952,242 bytes and
has Zephyr metadata digest
`5b744a2c0d77ee70befdba1389db3252fe4aacddee44e9b853175224b6ee2426`.

The companion GitHub repository is pinned to commit
`8611458f4880866d5ab9436c1f1f44d4d55c179c`, tree
`4ccec27504f385310ad1033c2723620f894c091f`, and commit timestamp
`2026-05-20T08:37:45Z`.

The Hugging Face README is pinned by Git blob id, byte size, and SHA256. The GitHub data README and
LICENSE are also pinned by byte SHA256. These are metadata receipts, not local corpus receipts.

# Terms Decision

The Hugging Face card declares `license: mit`, but the dataset root has no standalone LICENSE or
per-asset provenance manifest. The GitHub LICENSE is an MIT software licence whose operative text
refers to the software and associated documentation. Neither source establishes that every
upstream image asset is redistributable under MIT or records each asset's original licence.

Therefore:

```yaml
selector_decision: blocked_pending_asset_rights_and_source_grouping
dataset_asset_license_status: unresolved
per_asset_provenance_manifest_present: false
redistribution_authorized: false
acquisition_authorized: false
```

The aggregate MIT metadata label is retained as a publisher declaration but is not promoted to a
per-asset rights conclusion. The acquisition assertion always fails closed.

# Recognition Boundary

The official card reports 7,093 samples across extraction, grounding, parsing, QA, and recognition.
Only these two subtrees are canonical transcription candidates:

- `recognition/multi_lingual_recognition`
- `recognition/natural_scene_recognition`

The pinned recognition inventory contains 1,790 complete image/question/answer triples:

```yaml
multi_lingual_samples: 640
natural_scene_samples: 1150
answer_files: 1790
question_files: 1790
image_files: 1790
fully_paired_stems: 1790
unique_image_lfs_sha256: 1790
recognition_inventory_sha256: c7433668f654bcc80a111007a045f389640a0cade77a500e9c85d2a7d13b7c7d
```

All extraction answers are structured KIE targets, grounding answers are grounding targets,
parsing answers are structured parse targets, and QA answers answer questions. They are excluded
from canonical OCR transcription truth even when their content contains text or numbers.

# Selector Policy

The selector contract permits only the original recognition `answer` ground truth. Provider output,
model inference, QA answers, path labels alone, and parser output cannot determine slice membership.
NFKC is allowed only for selection; original ground truth remains unchanged for scoring.

The provisional deterministic selectors are:

- Chinese: at least 4 Han code points and Han share at least 0.60 of Han plus Latin letters;
- English: at least 12 Latin letters and Latin share at least 0.90 of Han plus Latin letters;
- mixed language: at least 4 Han and 4 Latin letters, each with at least 0.15 share;
- numeric dense: at least 8 Unicode decimal digits and digit share at least 0.25 of Unicode letters
  plus decimal digits.

Directory labels expose 190 Chinese hints and 20 English hints, but these are inventory hints only.
All four authority-positive counts remain zero until corpus acquisition and complete ground-truth
classification are separately authorized and performed.

# Role Isolation

The 1,790 recognition images have distinct LFS SHA256 values and no observed image-hash overlap with
other task roots at the pinned revision. Image uniqueness is insufficient to prove source-document
independence: several subsets are derived from named upstream datasets, and multiple images may
still originate from one document or template family.

Future role assignment must bind both image SHA256 and an audited upstream source-document id.
Calibration, candidate, and holdout roles remain unassigned, and holdout membership remains sealed.

# Implementation

The checked-in registry records official revisions, complete remote inventory summaries, terms,
recognition pairing facts, task exclusions, selector policies, blockers, role prerequisites, and
nonclaims. It is sealed by semantic SHA256
`c143ed14cd3b908cad6806b8248c11ad0ffd84c2ca4f76709d44fd6ff195707d` and file SHA256
`fb2cfd49923e916d9d9fd0d2ccdb0d5bff14ac443ac1ea7c2dc6d0bf86bb4ca3`.

The loader rejects duplicate keys, unknown fields, type drift, linked controls, read-time path
identity drift, revision or receipt substitution, non-recognition truth promotion, provider-based
selection, terms or acquisition overclaims, source-group overclaims, role assignment, authority
claims, and evidence-seal drift.

# Decision

```yaml
implementation_result: PASS
selector_contract: SOURCE_DEFINED_AND_FOCUSED_TEST_PROVEN
candidate_decision: BLOCKED_PENDING_ASSET_RIGHTS_AND_SOURCE_GROUPING
acquisition: NOT_AUTHORIZED
chinese_authority: NOT_CLAIMED
english_authority: NOT_CLAIMED
numeric_dense_authority: NOT_CLAIMED
mixed_language_authority: NOT_CLAIMED
main_slice_authority_changed: false
provider_executed: false
```

# Validation

- focused CCOCRV2 terms/selector tests: `14 passed`;
- CCOCRV2 plus PureDocBench, OCR-D, canonical OCR slice authority, and reconciliation regressions:
  `130 passed, 1 skipped`;
- focused Ruff and Ruff format: PASS;
- focused Pyright strict: PASS;
- focused mypy: PASS;
- `make tidy`: PASS, 944 package files unchanged;
- `make check`: Ruff, Pyright, mypy over 945 source files, and tool compilation PASS; the target
  stops only on the pre-existing MIG01 legacy-content count debt, expected 742 versus actual 743;
- `make test`: `8,829 passed, 36 skipped, 4 failed`; three failures are the same pre-existing MIG01
  742/743 inventory debt and one is the pre-existing CI lean-install count debt, expected 5 versus
  actual 6;
- implementation commit pre-commit hooks: PASS.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| immutable Hugging Face revision pinned | PASS |
| immutable GitHub commit and tree pinned | PASS |
| full remote path/blob/LFS inventory digest pinned | PASS |
| recognition image/question/answer pairing proven from metadata | PASS |
| recognition answers isolated from QA/parsing/extraction/grounding | PASS |
| provider-independent selector policies frozen | PASS |
| aggregate MIT label not promoted to per-asset rights | PASS |
| software LICENSE not promoted to data-asset licence | PASS |
| per-asset provenance manifest available | FAIL_BLOCKED |
| upstream source-document grouping resolved | FAIL_BLOCKED |
| corpus locally acquired and verified | NOT CLAIMED |
| acquisition authorized | NO |
| evaluation roles assigned | NO |
| holdout membership disclosed | NO |
| four blocked slice authorities changed | NO |
| provider executed or quality measured | NO |
| Phase6 complete | NOT CLAIMED |

# Nonclaims

- CC-OCR V2 corpus acquisition, redistribution, extraction, or local byte verification;
- dataset-wide or per-asset MIT rights;
- QA, parsing, extraction, or grounding answers as canonical OCR truth;
- Chinese, English, numeric-dense, or mixed-language authority;
- role membership, sealed-holdout access, OCR execution, quality, threshold, or promotion;
- production readiness or Kernel-P-Phase6 completion.

# Next Boundary

Independent source review must verify the pinned revisions, inventory digest method, software/data
licence distinction, recognition-only truth boundary, selector thresholds, image/source-document
grouping distinction, fail-closed acquisition behavior, and unchanged canonical authority.

Do not enter `Kernel-P-Phase6-P6-Q01-CCOCRV2-ACQUISITION01` from this record. Acquisition requires
an official data-asset licence or rights amendment covering the selected bytes, a per-asset source
and licence manifest, and a source-document grouping key sufficient to prevent role leakage. If
those facts cannot be obtained, CCOCRV2 remains a non-authoritative research candidate and the
remaining slices must use a replacement authority source.
