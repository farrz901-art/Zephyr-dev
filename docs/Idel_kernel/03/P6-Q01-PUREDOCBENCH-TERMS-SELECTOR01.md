---
goal_id: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-TERMS-SELECTOR01
phase: Kernel-P-Phase6
name: PureDocBench Terms And Clean/Degraded Selector
mode: Implementation_Gate
status: accepted
baseline_sha: e11503600c0b62a4105a15f65cd6dfa4d051de98
latest_hotfix: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-TERMS-SELECTOR01-HF01
hotfix_status: accepted
hotfix_baseline_sha: 6e3febea41d057daeabafbf6634647f5958be39e
hotfix_implementation_sha: 1568f70be06ce334af2a90f52ee8585e753b0dbe
accepted_sha: f44554ff24357da41261e75ad47e5f836877b33e
record_only: false
---

# Scope

This gate pins PureDocBench official revisions, dataset terms, distribution receipts, source
grouping, and clean/real-degraded candidate semantics. It implements a strict offline selector
contract for the next acquisition gate.

This gate does not download the full corpus, verify corpus bytes locally, extract the release,
implement the clean or degraded classifiers, assign evaluation roles, create a sealed holdout,
change the OCR slice authority, execute an OCR provider, or report OCR quality.

# Official Source Binding

The selected source is [PureDocBench](https://github.com/zhihengli-casia/puredocbench), pinned to:

```yaml
github_commit: 33aa1d98522da55e27af3d2c089a888a8aeba363
github_root_tree: 94102492fc669198cc3b1b0481d86a788bfb3b2d
huggingface_revision: dbc6d20b49c7feba5aa43ba7a191dd56374943b6
huggingface_last_modified: 2026-07-29T05:12:53.000Z
dataset_release: "1.0"
gt_version: 2026-07-28
```

The official [dataset licence](https://github.com/zhihengli-casia/puredocbench/blob/33aa1d98522da55e27af3d2c089a888a8aeba363/LICENSE_DATA)
declares all dataset assets under CC BY 4.0 with commercial sharing and adaptation allowed when
attribution, licence linkage, and change notice requirements are met. The pinned dataset card
states that source documents are synthetically generated rather than scraped. It also states that
the real-degraded track applies controlled physical or capture conditions to those synthetic
underlying documents.

# Metadata Receipts

Only 13 small official metadata files were inspected. No full archive part or GT archive was
downloaded. The selector binds the GitHub licence, README and release manifest plus the Hugging
Face licence, dataset card, checksum lists, dataset metadata, release manifest, and GT metadata.

The Hugging Face distribution inventory contains 26 files totalling 37,616,140,862 bytes. Its full
dataset archive is split into ten published parts totalling 37,607,116,800 bytes. Every part path,
size, and publisher SHA256 is pinned, as are:

```yaml
reconstructed_archive_sha256: 598815f9b93c63858dc7a435cd8c5cd52921196541070d4011f05164a931b524
gt_archive_size_bytes: 8042656
gt_archive_sha256: b598cb8daee6602d3254078d74a735c988a7ecbe26a9d2bfa5251a993f406bb8
```

These are publisher receipts pending local acquisition verification. They are not claims that the
archive bytes currently exist in the authorized Zephyr runtime plane.

# Manifest Scan

The pinned release manifests contain 1,475 unique page ids. Every row has unique GT, HTML, clean,
digital-degraded, and real-degraded paths, and all 1,475 page-info references report the expected
source match. The resulting official inventory is 1,475 pages and 4,425 images over 10 categories
and 66 subcategories.

The GitHub and Hugging Face CSV bytes differ only by line endings. Their exact file hashes are
retained independently, and both normalize to the same manifest SHA256:

```yaml
github_manifest_sha256: 1b99b3bb37deeefca8b53c72871448cee6fe4a35aa3ad361108d2ce349abd195
huggingface_manifest_sha256: ab1f61b6a1b23eb310f53f4555f8ab0bcbacc53df9ec7a6f276ec611718faaf7
normalized_manifest_sha256: 1b99b3bb37deeefca8b53c72871448cee6fe4a35aa3ad361108d2ce349abd195
```

# Clean And Degraded Boundary

The clean track supplies 1,475 metadata-level candidate source groups. It remains pending local
acquisition, byte validation, a frozen clean classifier, role assignment, and authority
reconciliation.

The real-degraded manifest exposes 31 chain labels. Thirty labels covering 1,275 pages describe
physical or capture conditions, including phone capture, screen photography, photocopy, paper
condition, lighting, flash, shadow, or low-light facts. The 200 `screenshot_compressed` rows are
excluded because digital-only compression cannot satisfy the current real-degraded authority
contract. The separate 1,475-image digital-degraded track is also prohibited from satisfying real
degraded authority by itself.

The underlying documents remain synthetic. This gate claims only that 1,275 candidates have
publisher-declared physical or capture degradation evidence. The acquisition and classifier gates
must verify local image bytes and evidence linkage before those candidates can enter role
assignment.

# Role Isolation

Each `page_id` is the source alignment group for its clean, digital-degraded, and real-degraded
siblings. Track siblings must never cross calibration, candidate, and holdout roles.

Because the dataset is generated from document-type templates, later role assignment must use the
66 subcategories as conservative atomic role groups rather than performing a page-level random
split. All 66 subcategories contain at least one physical/capture degraded candidate. This gate
assigns zero groups and discloses no holdout membership.

# Implementation

The new selector registry records immutable source revisions, terms, exact metadata receipts,
archive-part receipts, manifest counts, candidate boundaries, blockers, and nonclaims. It is bound
by semantic SHA256
`6a02ef64cabb0ee0692c2be2a5ef51059603130f6254d864956494d763885f84` and checked-in file SHA256
`f4d463bf157280d4af1a722ab9364893d0587a5a17453433edc47ed50eb3a3db`.

The loader rejects duplicate JSON keys, unknown fields, type-substituted integers and booleans,
linked controls, read-time path identity drift, revision or licence substitution, manifest receipt
drift, archive-part drift, acquisition or role overclaims, authority claims, provider execution,
and attempts to count screenshot compression or the digital-degraded track as real degradation.

HF01 closes the independent-review resealing gaps by validating all 13 metadata receipt paths,
sizes, and SHA256 values against immutable expected tuples, and by binding `observed_at` to the
official metadata observation date. Resealed path, hash, size, and observation-date substitutions
are now rejected independently of the checked-in file and semantic seals.

```yaml
hotfix_gate: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-TERMS-SELECTOR01-HF01
hotfix_baseline_sha: 6e3febea41d057daeabafbf6634647f5958be39e
hotfix_implementation_sha: 1568f70be06ce334af2a90f52ee8585e753b0dbe
hotfix_reviewed_sha: f44554ff24357da41261e75ad47e5f836877b33e
hotfix_status: accepted
```

The acquisition assertion always fails closed and points to the separate
`Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ACQUISITION01` gate.

# Decision

```yaml
result: PASS_ACCEPTED
decision: selected_pending_acquisition
metadata_files_inspected: 13
full_archive_parts_downloaded: 0
official_page_count: 1475
clean_candidate_source_groups: 1475
real_degraded_candidate_source_groups: 1275
digital_only_screenshot_cases_excluded: 200
source_alignment_groups: 1475
conservative_role_groups: 66
evaluation_roles_assigned: false
clean_slice_authority: not_claimed
degraded_slice_authority: not_claimed
main_slice_authority_changed: false
```

# Validation

- focused selector tests: `22 passed`;
- selector plus existing OCR slice, scan reconciliation, CORD numeric, and Chinese synthetic
  authority regressions: `158 passed, 5 skipped`;
- focused Ruff and Ruff format: PASS;
- focused Pyright strict: PASS;
- focused mypy: PASS;
- `make tidy`: PASS, 940 package files unchanged;
- `make check`: repository format, Ruff, Pyright, mypy, and tool compilation PASS; the target then
  stops on the pre-existing MIG01 legacy-content inventory drift, expected 742 versus actual 743;
- clean-runtime-HEAD `make test`: `8,781 passed, 36 skipped, 4 failed`; three failures are the same
  pre-existing MIG01 742/743 inventory debt and one is the pre-existing CI lean-install count debt,
  expected 5 versus actual 6. The initial dirty-source run was intentionally rejected by benchmark
  authority until the implementation files were committed, and that rejection disappeared on the
  clean-runtime-HEAD replay.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| immutable GitHub commit and tree pinned | PASS |
| immutable Hugging Face revision pinned | PASS |
| CC BY 4.0 dataset terms pinned | PASS |
| synthetic source-document status explicit | PASS |
| ten archive-part paths, sizes, and SHA256 receipts pinned | PASS |
| full and GT reconstructed-archive receipts pinned | PASS |
| GitHub/Hugging Face manifest line-ending difference reconciled | PASS |
| 1,475 source page groups and three aligned tracks proven from metadata | PASS |
| 66 conservative role groups recorded | PASS |
| clean candidate inventory recorded | PASS, pending acquisition and classifier |
| physical/capture degraded candidate inventory recorded | PASS, pending acquisition and classifier |
| 200 screenshot-compressed cases excluded from real degraded | PASS |
| digital-degraded track prevented from satisfying real degraded | PASS |
| corpus locally acquired and verified | NOT CLAIMED |
| roles assigned or holdout disclosed | NO |
| clean or degraded authority granted | NO |
| current slice authority registry changed | NO |
| provider executed | NO |
| OCR quality or threshold proven | NOT CLAIMED |
| Phase6 complete | NOT CLAIMED |

# Nonclaims

- PureDocBench corpus acquisition, extraction, or local archive verification;
- clean or degraded release authority;
- Chinese, English, mixed-language, or numeric-dense authority;
- evaluation role membership or sealed-holdout access;
- OCR provider execution, provider comparison, quality, threshold, or promotion;
- production readiness or Kernel-P-Phase6 completion.

# Next Boundary

Independent source review must verify the official revision and terms binding, metadata receipts,
archive size and checksum arithmetic, line-ending reconciliation, 1,275/200 degradation boundary,
conservative role grouping, fail-closed acquisition behavior, and authority isolation.

After acceptance, the next implementation gate is
`Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ACQUISITION01`. It must use an explicitly authorized external
runtime root, download the exact ten pinned parts without exceeding storage policy, verify every
part and reconstructed archive hash from local bytes, extract safely and boundedly, validate the
release manifest against actual files, and emit complete source-group evidence. Classifier, role
assignment, holdout sealing, and authority reconciliation remain later gates.
