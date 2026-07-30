---
goal_id: Kernel-P-Phase6-P6-Q01-SLICE01-DATA-SCAN01
phase: Kernel-P-Phase6
name: OCR Mandatory Slice Data Scan And Acquisition Planning
mode: Read_Only_Data_Scan_And_Acquisition_Planning_Gate
status: accepted
baseline_sha: c874d46fb2c62c0ec7a229c2988c166a080be238
accepted_sha: 688be87b3764bf93e4914a76a8d27f5ef2e69ca9
record_only: true
---

# Scope

This gate reconciles the accepted P6-Q01 corpus, adapter, provider, and mandatory-slice contracts
against the checked-in authority registries, the authorized external benchmark plane, official
dataset sources, and current local storage capacity.

It identifies candidate data for the seven uncovered mandatory OCR slices and freezes an
acquisition and implementation order. It does not download a corpus, inspect sealed holdout
ground truth, implement an adapter or classifier, change an authority registry, run a provider,
freeze a quality threshold, or authorize a new release claim.

# Baseline

The review ran on `master` at
`c874d46fb2c62c0ec7a229c2988c166a080be238`.

The following accepted P6-Q01 records form the input chain:

- `P6-Q01-AUTH01.md`
- `P6-Q01-DATA01.md`
- `P6-Q01-ADAPTER01.md`
- `P6-Q01-PROVIDER01.md`
- `P6-Q01-SLICE01.md`

The pre-existing dirty
`docs/Idel_kernel/04/00_KERNEL_P_PHASE6_MASTER_PLAN.md` is user-owned workspace state. This gate
does not modify, stage, or use that dirty byte state as new acceptance evidence.

# Current Authority Reality

`benchmarks/registry/kernel_p_phase6_ocr_corpus_authority.json` remains
`blocked_pending_slice_coverage_and_provider_evaluation`.

Only CORD v2 is a `bounded_release_authority_candidate`. Its sole allowed claim is
`receipt_ocr_on_pinned_cord_v2`, with native train, validation, and test splits bound to
calibration, candidate, and sealed holdout roles.

The current mandatory-slice state is:

| Slice | Current state | Current authority |
| --- | --- | --- |
| `receipt` | authorized bounded candidate | CORD v2 |
| `clean` | blocked | none |
| `degraded` | blocked | none |
| `scan` | blocked | none |
| `chinese` | blocked | none |
| `english` | blocked | none |
| `numeric_dense` | blocked | none |
| `mixed_language` | blocked | none |

The slice contract is multi-label across independent axes. A case may cover more than one axis,
but labels must be frozen before provider execution and must be supported by accepted
reference-side or independent evidence. Latin script is not automatically English, absence of a
degradation label is not clean evidence, and synthetic degradation cannot satisfy real
`degraded`.

# Existing External Data Plane

The authorized external runtime plane already contains:

- CORD v2 with train, validation, and test parquet data plus acquisition and file manifests;
- DocLayNet validation/test selected assets;
- OmniDocBench official evaluation assets;
- PubTables-1M validation/test detection and structure archives.

Those assets retain their accepted boundaries:

| Dataset | Q01 disposition |
| --- | --- |
| CORD v2 | bounded receipt OCR authority candidate |
| OmniDocBench | restricted research reference only |
| DocLayNet | OCR metric domain excluded |
| PubTables-1M | OCR metric domain excluded |

DocLayNet and PubTables-1M cannot be promoted into OCR transcription authority merely because
they contain document images or text-related annotations. OmniDocBench cannot be promoted from
research reference to release authority without a separate legal and authority gate.

# Storage Boundary

Observed free capacity during this scan was approximately:

| Drive | Free space |
| --- | ---: |
| `C:` | 27.57 GiB |
| `D:` | 79.92 GiB |
| `E:` | 44.48 GiB |

New benchmark acquisitions must not default to `C:`. The planned runtime-plane layout is:

```text
D:\Zephyr_Runtime-P\benchmarks\quarantine\<dataset>\<revision>\
E:\Zephyr_Runtime\benchmarks\<dataset>\<revision>\
```

`D:` is the quarantine/download plane. `E:` contains only verified, selected runtime material.
An acquisition gate must obtain remote size and checksum metadata before downloading, reject
archive expansion that exceeds the recorded budget, and avoid retaining duplicate full archives
after a selected corpus has been verified. Repository records must contain only manifests,
checksums, selectors, adapters, notices, and distributable samples.

# Official Candidate Scan

Official source and license statements were checked on 2026-07-30. This is engineering
classification, not legal advice; every acquisition still needs a dataset-specific terms record.

## OCR-D Ground Truth Text And Structure

The official
[OCR-D `gt_structure_text`](https://ocr-d.de/gt_structure_text/) record identifies a 217-page,
6,609-line PAGE-XML corpus with text and structure ground truth, languages including English, and
CC-BY-SA-4.0 licensing. Its metadata vocabulary includes scan/degradation evidence such as page
curl, perspective distortion, uneven illumination, low contrast, stains, and a mixed-language
label.

This is the preferred new release-authority candidate for:

- `scan`, subject to source acquisition provenance;
- `degraded`, subject to positive accepted condition labels or a frozen pre-provider image
  measurement profile;
- `english`, subject to exact page/document language evidence;
- `mixed_language`, subject to positive mixed-language metadata or frozen reference-side script
  statistics;
- `clean`, only if an independent quality annotation or frozen measurement profile positively
  establishes clean input.

The corpus has no native Zephyr calibration/candidate/holdout split. Any adapter must split by
document/work identity, not by page, so pages from the same work cannot leak across roles.
Candidate counts remain unknown until a selector-only metadata scan proves them.

## CORD v2 Reuse

CORD v2 already has accepted bytes, native split bindings, and a real adapter. It is the preferred
candidate for a `numeric_dense` classifier gate because numeric density can be computed from
ground-truth-side statistics without another data download.

This does not authorize `numeric_dense` now. A new classifier/evidence resolver must freeze the
numeric-token policy, derive labels before provider execution, bind exact existing case
membership, and prove positive counts in all required roles. CORD is not treated as English merely
because its text uses Latin characters.

## HierText And TextOCR

The official [HierText repository](https://github.com/google-research-datasets/hiertext) provides
word, line, and paragraph transcription annotations for 11,639 Open Images images, native
train/validation/test splits, and CC-BY-SA-4.0 licensing. The official
[TextOCR dataset page](https://textvqa.org/textocr/dataset/) records word annotations and a
CC-BY-4.0 dataset license over Open Images-derived images.

Both are useful secondary detection/recognition stress candidates. They are scene-text datasets,
not a bounded representative document corpus, so neither can by itself close the P6-Q01 document
runtime authority gap. Acquisition is deferred until the primary document authority path is
measured and only if a separate gate defines the exact stress claim.

## FUNSD And XFUND

The checked-in Phase6 route limits FUNSD to an internal research boundary. The official
[FUNSD download page](https://guillaumejaume.github.io/FUNSD/download/) requires reading its
dataset license before acquisition. It may support scanned/noisy-form research but is not a
release-authority candidate in this plan.

The official [XFUND repository](https://github.com/doc-analysis/XFUND) supplies Chinese and other
multilingual form annotations under CC-BY-NC-SA-4.0. XFUND may be used only as a separately
recorded non-commercial research reference. It cannot satisfy Zephyr commercial release
authority.

## ICDAR MLT

The official
[ICDAR 2019 MLT task page](https://rrc.cvc.uab.es/?ch=15&com=tasks) describes multilingual
scene-text tasks but does not provide public offline test ground truth. Registration, challenge
terms, scene-text domain, and holdout accessibility require a separate legal and technical
decision. It is not selected as release authority by this gate.

## Chinese Release Authority

This scan did not verify a permissively licensed public Chinese document OCR corpus that
simultaneously provides suitable image bytes, transcription ground truth, stable revision,
calibration/candidate/holdout isolation, and commercial release-authority compatibility.

The release path therefore requires a rights-cleared Zephyr private Chinese corpus. It must use
owned, licensed, or explicitly reusable source documents; independent transcription and QA;
source/license provenance; document-grouped role isolation; no overlap with development data; and
a sealed holdout inaccessible during provider or threshold tuning.

XFUND and other non-commercial corpora may remain research references, but their results cannot
substitute for this release-authority gap.

# Slice Closure Plan

| Slice | Preferred data path | Required proof before authority |
| --- | --- | --- |
| `receipt` | accepted CORD v2 path | preserve current bounded authority |
| `numeric_dense` | existing CORD v2 | frozen GT numeric policy, exact membership, positive role counts |
| `scan` | OCR-D `gt_structure_text` | pinned release, source scan provenance, document-group split |
| `degraded` | OCR-D `gt_structure_text` | positive condition evidence or frozen independent measurement |
| `clean` | OCR-D selected subset | positive clean evidence; never inferred from missing degradation |
| `english` | OCR-D selected subset | exact language evidence and positive role counts |
| `mixed_language` | OCR-D selected subset | positive mixed-language/reference script evidence |
| `chinese` | rights-cleared Zephyr private corpus | legal provenance, independent GT, role isolation, sealed holdout |

OCR-D is a candidate, not a guaranteed five-slice closure. If its selector scan reports zero or
insufficient document-group counts for any role, that slice remains blocked and a replacement
corpus must be authorized. Aggregate case counts cannot hide a missing slice.

# Role And Holdout Discipline

Every dataset-specific gate must:

- pin source URL, release/revision, license reference, file list, byte size, and SHA256;
- separate acquisition, selected, and rejected material;
- group by source document/work before assigning evaluation roles;
- freeze selection and slice labels before any provider execution;
- bind input and ground-truth hashes without publishing ground-truth text;
- record positive per-role counts for each claimed slice;
- reject provider-derived language, degradation, or numeric labels;
- keep holdout membership count/hash-only before release authorization;
- prevent calibration or candidate cases from overlapping holdout source documents;
- prove the adapter does not silently skip malformed, missing, or unsupported cases;
- retain explicit failure and exclusion counts.

Minimum count floors are not invented in this planning gate. The selector scan must report
available document-group counts and a later authority gate must freeze justified per-role floors
before provider quality evaluation.

# Accepted Execution Order

1. `Kernel-P-Phase6-P6-Q01-CORD-NUMERIC-CLASSIFIER01`
   freezes the reference-side numeric-density policy and tests whether the existing accepted CORD
   roles provide usable `numeric_dense` counts without downloading data.
2. `Kernel-P-Phase6-P6-Q01-OCRD-TERMS-SELECTOR01`
   pins the exact OCR-D release, verifies license/source metadata, inventories document groups and
   candidate slice counts, estimates bytes, and emits no provider result.
3. `Kernel-P-Phase6-P6-Q01-OCRD-ACQUISITION01`
   downloads to the external quarantine plane, verifies checksums and archive boundaries, selects
   only authorized material, and writes acquisition/file manifests.
4. `Kernel-P-Phase6-P6-Q01-OCRD-ADAPTER-CLASSIFIER01`
   converts PAGE-XML and image evidence into Zephyr-owned cases, freezes document-group role
   assignment and slice labels, and proves role-count authority.
5. `Kernel-P-Phase6-P6-Q01-CHINESE-AUTHORITY-SOURCE01`
   records the rights-cleared source policy and corpus construction/annotation plan. No private
   document enters the repository.
6. `Kernel-P-Phase6-P6-Q01-CHINESE-CORPUS01`
   acquires or constructs the external private corpus, performs independent transcription QA,
   seals role membership, and proves Chinese slice counts.
7. `Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION01`
   updates the corpus and slice authority only after each dataset gate is independently reviewed.
8. Provider threshold and sealed holdout gates may start only after the required authority,
   classifier, role-count, and provider-stability prerequisites are accepted.

If the CORD numeric scan or OCR-D selector scan cannot produce valid positive counts, the relevant
gate must stop. It must not lower classifier requirements or relabel unrelated layout/table data
to make coverage appear complete.

# Decision

```yaml
result: PASS_PLANNING
current_authorized_slices:
  - receipt
new_slice_authority_granted: false
preferred_existing_data_reuse:
  - CORD_v2_for_numeric_dense_classifier_evaluation
preferred_new_public_candidate:
  - OCR_D_gt_structure_text
private_authority_required:
  - chinese
OCR_release_readiness: blocked
provider_promotion: blocked
```

# Acceptance Matrix

| Check | Result |
| --- | --- |
| accepted Q01 baseline reconciled | PASS |
| checked-in corpus authority reconciled | PASS |
| external corpus inventory reviewed | PASS |
| disk boundary recorded | PASS |
| seven missing slices mapped | PASS |
| OCR transcription GT distinguished from layout/table GT | PASS |
| permissive, research-only, and unresolved candidates separated | PASS |
| dataset-specific gate ordering defined | PASS |
| holdout isolation preserved | PASS |
| no corpus downloaded | PASS |
| no provider executed | PASS |
| no code, test, or authority registry changed | PASS |
| no new release-authority claim | PASS |

# Nonclaims

- complete mandatory slice coverage
- OCR-D dataset authority
- Chinese dataset authority
- OCR provider quality
- OCR provider promotion
- frozen quality thresholds
- provider runtime stability
- sealed holdout evaluation
- parser or layout quality
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Independent review must verify the official-source classification, current-registry mapping,
scene-text versus document-runtime distinction, CORD reuse limits, OCR-D split and metadata risks,
Chinese legal gap, storage plan, holdout isolation, and gate ordering.

After review, the first implementation gate is
`Kernel-P-Phase6-P6-Q01-CORD-NUMERIC-CLASSIFIER01`. OCR-D acquisition must not begin before
`Kernel-P-Phase6-P6-Q01-OCRD-TERMS-SELECTOR01` is independently accepted.
