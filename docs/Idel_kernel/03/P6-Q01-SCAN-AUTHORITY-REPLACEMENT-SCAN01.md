---
goal_id: Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-SCAN01-HF02
phase: Kernel-P-Phase6
name: Scan Authority Replacement Selector Exact Integer Hotfix
mode: Hotfix_Implementation_Gate
status: accepted
baseline_sha: aa1a358b66247d45d5cee2157b00dded5b48f03c
accepted_sha: f2d51b2490748fbbfb8afa7c9036f678aba54531
record_only: false
parent_gate: Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-SCAN01-HF01
---

# Scope

This gate selects a replacement candidate for the blocked P6-Q01 `scan` authority path. It does
not acquire the corpus, implement an adapter, assign calibration/candidate/holdout roles, alter the
checked-in OCR slice authority, execute a provider, or report OCR quality.

The selected candidate must provide full-page scan bytes, independent transcription truth,
publisher-defined document/work grouping, commercially usable terms, and immutable release
receipts. Line-crop-only corpora and page sets without trustworthy grouping cannot satisfy this
gate.

# Source Reality

The selected candidate is the Staatsbibliothek zu Berlin publication
[`OCR-D-GT-VD-SBB v1`](https://zenodo.org/records/17395956), DOI
`10.5281/zenodo.17395956`. The immutable Zenodo record is the selected distribution source. The
publication declares CC BY 4.0, open access, 348 TIF facsimile pages, 348 PAGE-XML transcription
files, and 67 distinct works. The publisher's
[`Stabi Lab` catalog](https://lab.sbb.berlin/datadumps/?lang=en) independently describes the same
page, work, format, licence, and ground-truth facts.

The official datasheet states that the 67 works are organised as separate directories, that the
dataset has no pre-existing machine-learning split, and that the source works carry a Public Domain
Mark 1.0 rights statement. It also publishes the archive SHA256
`19490ee8b2f945d44bbbca053f931c0e18678513838f486184e4a325c3223975`.

This gate binds the Zenodo distribution licence. It does not rely on the separately maintained
GitHub repository copy or silently merge its repository-level licence metadata into the selected
archive terms.

# Candidate Review

| Candidate | Decision | Reason |
| --- | --- | --- |
| Historical Newspapers GT v1 | rejected for replacement authority | accepted page pair has no trusted document/work grouping |
| OCR-D `gt_structure_text` v1.5.0 | rejected for replacement authority | image rights and per-archive SHA256 remain unresolved |
| GT4HistOCR DTA19 | rejected for replacement authority | published truth is line-image pairs, not full-page scan artifacts |
| OCR-D-GT-VD-SBB v1 | selected pending acquisition | full-page image/truth pairs and publisher-defined work groups are present |

The prior Historical Newspapers decision remains valid and blocked. Selecting a different dataset
does not reinterpret its filenames, page order, or hashes as document identity.

# Metadata Scan

Only three small official metadata files were downloaded for this gate. The 796,742,989-byte
corpus ZIP was not downloaded. The release therefore has four published files: three metadata
files and one corpus archive.

| File | Bytes | Verified SHA256 |
| --- | ---: | --- |
| `MappingDirectoryName-PPN.csv` | 7,309 | `12aa8100c7d8ac59dfbd73ef37e5e885f3c69084a5cf23904dd002aa3909be73` |
| `OCR-D-GT-VD-SBB-filelisting.csv` | 38,947 | `4b507166903a056dea985e60a21b23ab55140e52bc3faaa35a9c932b3522831f` |
| `OCR-D-GT-VD-SBB.md` | 16,519 | `d4273e972766569a0701b719b08823f053eb111b1231525ebd2d84f2deb6be7c` |

Machine inspection found:

- 67 mapping rows and 67 file-listing work directories;
- 696 listed corpus files;
- 348 PAGE-XML files and 348 TIF files with matching per-work page identifiers;
- zero unbalanced image/truth pairs;
- 4 to 49 pages per work;
- one explicit directory alias mismatch: the mapping CSV uses
  `glauanno_66072944X_Erster Teil I`, while the file listing uses
  `glauanno_66072944X_Erster_Teil_I`.

The acquisition gate must reconcile that alias explicitly. It may not normalize arbitrary path
text or discard the PPN mapping silently.

# Implementation

The checked-in selector registry records the official release, exact file receipts, candidate
review, metadata counts, role readiness, blockers, and nonclaims. Its unsigned semantic content and
checked-in file bytes are independently SHA256-sealed.

The strict loader rejects duplicate JSON keys, unknown top-level fields, link-backed or multiply
linked controls, read-time path identity drift, malformed source facts, changed release or archive
receipts, invented local archive verification, hidden mapping anomalies, assigned roles, and any
authority or corpus-download overclaim. Re-sealing an altered payload does not bypass the frozen
semantic seal.

The selector exposes an acquisition guard that always fails. A separate acquisition gate must
replace this scan-only boundary with real external-runtime bytes and local SHA256 verification.

# HF01 Resolution

Independent source review found that the original registry called all four published files
`archive_file_count`, although only one file is the corpus archive. HF01 replaces that ambiguous
field with exact `published_file_count: 4`, `metadata_file_count: 3`, and
`corpus_archive_count: 1` facts. It also renames `source_work_license` to
`source_work_rights_statement`, keeping the selected Zenodo distribution licence separately bound
as `license_id: CC-BY-4.0`.

The validator now enforces the exact dataset and metadata-scan key sets, all three file counts, and
the source-work rights statement. Focused negative tests temporarily bind a mutated payload to its
own semantic seal and prove that field-level validation still rejects incorrect archive counts and
rights semantics; rejection no longer depends only on the frozen checked-in seal.

# HF02 Resolution

Independent HF01 review found that Python numeric equality allowed JSON floats and booleans to
match integer count literals. For example, `4.0 == 4` and `true == 1` after JSON decoding, so a
re-sealed payload could satisfy the value comparisons without carrying exact integer types.

HF02 adds one fail-closed exact-integer validator and applies it to every integer-valued selector
field: official release revision and record ids, all metadata and alias counts, every published
file size, and role-readiness group counts. Re-sealed adversarial tests now cover float and boolean
substitution across each integer-bearing object plane. The checked-in registry facts, semantic
seal, file seal, candidate decision, blockers, and nonclaims are unchanged.

# Decision

```yaml
result: PASS_IMPLEMENTED_PENDING_REVIEW
selected_dataset: ocr-d-gt-vd-sbb
selected_release: v1
selected_record_id: 17395956
selection_status: selected_pending_acquisition
full_page_pairs_verified_from_metadata: 348
publisher_work_groups_verified_from_metadata: 67
corpus_downloaded: false
published_file_count: 4
metadata_file_count: 3
corpus_archive_count: 1
evaluation_roles_assigned: false
scan_slice_authority: not_claimed
main_slice_authority_changed: false
```

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| official immutable release selected | PASS |
| commercially usable publisher terms recorded | PASS |
| full-page raster and PAGE-XML truth present | PASS |
| trustworthy work-level grouping source present | PASS |
| metadata files locally hashed | PASS |
| four published files classified as three metadata files and one corpus archive | PASS |
| archive and metadata count semantics directly validated | PASS |
| all selector integer fields reject JSON float and boolean substitution | PASS |
| source-work rights statement separated from distribution licence | PASS |
| 348 image/truth pairs reconciled | PASS |
| 67 work groups reconciled | PASS |
| mapping alias anomaly retained | PASS |
| corpus archive locally acquired and SHA256 verified | NOT_CLAIMED |
| PAGE-XML adapter implemented | NOT_CLAIMED |
| calibration/candidate/holdout roles assigned | NOT_CLAIMED |
| page-level random split prohibited | PASS |
| Historical blocker bypassed | NO |
| checked-in scan authority changed | NO |
| provider executed | NO |
| focused selector tests | PASS, 22 passed |
| authority regression tests | PASS, 126 passed and 3 skipped |
| Pyright focused | PASS |
| mypy focused | PASS |
| ruff check and format | PASS |

# Nonclaims

- scan slice authority;
- corpus acquisition or local archive verification;
- a Zephyr PAGE-XML adapter;
- calibration, candidate, or sealed-holdout membership;
- mandatory OCR slice coverage;
- provider execution, provider quality, or threshold calibration;
- production readiness;
- Kernel-P-Phase6 completion.

# Next Boundary

Independent source review must verify the official release binding, Zenodo archive terms, metadata
hashes, full-page pairing, work grouping, alias mismatch, rejected-candidate rationale, semantic
seal, authority isolation, and acquisition fail-closed behavior.

After review, the next implementation gate is
`Kernel-P-Phase6-P6-Q01-SCAN-AUTHORITY-REPLACEMENT-ACQUISITION01`. It must download the exact
Zenodo archive to the authorized external quarantine plane, verify the archive SHA256 from local
bytes, enforce bounded extraction, reconcile the one directory alias, and emit a complete file and
work-group manifest. Adapter, role assignment, holdout sealing, and slice-authority reconciliation
remain later gates.
