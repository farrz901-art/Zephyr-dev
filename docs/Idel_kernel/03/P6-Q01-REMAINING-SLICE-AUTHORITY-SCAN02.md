---
goal_id: Kernel-P-Phase6-P6-Q01-REMAINING-SLICE-AUTHORITY-SCAN02
phase: Kernel-P-Phase6
name: Remaining OCR Mandatory Slice Authority Scan 02
mode: Planning_Decision_Gate
status: implemented_pending_review
baseline_sha: 7e6f7975ad7913b73b4e2d1e8a0dc6d96e3d7d1c
accepted_sha: pending_review
record_only: true
latest_hotfix: Kernel-P-Phase6-P6-Q01-REMAINING-SLICE-AUTHORITY-SCAN02-HF01
latest_hotfix_status: implemented_pending_review
hotfix_baseline_sha: 093fcf3591c8c1b798b11737cca3aa834e826ea4
---

# Scope

This gate plans the authority work needed for the six mandatory OCR slices that remain blocked
after the accepted receipt and scan reconciliation. It evaluates current checked-in authority
facts and official candidate-source metadata. It does not acquire corpus bytes, assign evaluation
roles, inspect sealed holdout ground truth, change an authority registry, execute a provider,
calibrate a threshold, or claim OCR quality.

HF01 reconciles this planning record with accepted work completed after its original baseline. It
does not retroactively attribute those implementations to SCAN02 and does not change the authority
registry.

# Accepted Source Reality

The checked-in OCR slice authority revision authorizes only two bounded slices:

| Slice | Accepted dataset scope | Status |
| --- | --- | --- |
| receipt | `cord-v2` | authorized bounded candidate |
| scan | `ocr-d-gt-vd-sbb` | authorized bounded candidate |

PureDocBench terms/selector and controlled acquisition are now accepted. The acquired corpus and
source-group evidence remain pre-authority inputs: no clean/degraded classifier, evaluation-role
assignment, sealed-holdout evidence, or slice-authority reconciliation has been accepted for that
dataset.

The same authority contract blocks `clean`, `degraded`, `chinese`, `english`, `numeric_dense`, and
`mixed_language`. Every mandatory slice needs positive calibration, candidate, and sealed-holdout
counts, dataset-specific selection and label evidence, group-safe role assignment, and independent
selection and label commitments.

Existing development evidence cannot be promoted by reinterpretation:

- CORD numeric-density evidence remains development-only and receipt-scoped;
- the Chinese synthetic corpus remains regression-only;
- DDI-100-style generated distortions cannot alone satisfy real degraded authority;
- the accepted scan corpus cannot be relabeled as English, clean, degraded, numeric-dense, or
  mixed-language authority without new dataset-specific evidence;
- aggregate multilingual metadata cannot prove that an individual case is mixed-language.

# Official Candidate Scan

## PureDocBench

The official [PureDocBench repository](https://github.com/zhihengli-casia/puredocbench) describes a
source-traceable benchmark with 1,475 pages and 4,425 images across clean, digital-degraded, and
real-degraded tracks. It publishes source-linked ground truth, release manifests, archive checksum
verification, and source-validity tooling. Its
[dataset licence](https://github.com/zhihengli-casia/puredocbench/blob/main/LICENSE_DATA) states CC
BY 4.0, including commercial sharing and adaptation with attribution.

This is the preferred first audit candidate for `clean` and `degraded`. The source description is
not itself Zephyr authority. A terms/selector gate must pin an immutable dataset revision and exact
files, verify licence bytes and upstream source rights, distinguish digital transformations from
the real-degraded track, prove that the real-degraded cases are not synthetic-only evidence, and
establish source-document grouping suitable for three disjoint roles.

PureDocBench may contain useful English, Chinese, mixed-script, or numeric cases, but no language
or numeric slice may be inferred from examples or aggregate dataset descriptions. Only a
ground-truth-derived, provider-independent selector with positive role-capable counts may propose
such reuse.

## CC-OCR V2

The official [CC-OCR V2 dataset card](https://huggingface.co/datasets/Eioss/CC-OCR-V2) reports an
MIT-labelled, 7,093-sample English/Chinese benchmark. It includes multilingual and natural-scene
recognition plus parsing, extraction, dashboard-numeric, and financial-document tasks.

This is the preferred audit candidate for `chinese`, `english`, `numeric_dense`, and
`mixed_language`. The dataset card does not establish Zephyr role isolation, source-document
grouping, full-page OCR suitability for every subtask, or per-asset licence/provenance inheritance.
Its question/answer task records also cannot automatically be treated as canonical OCR
transcription truth. A terms/selector gate must resolve those facts before acquisition.

## OCR-D `gt_structure_text`

The official [OCR-D corpus page](https://ocr-d.de/gt_structure_text/) reports 217 PAGE-XML pages,
multiple languages, a mixed-language metadata label, and document-condition metadata. It remains a
fallback candidate only. The existing Zephyr scan established that image rights and per-archive
receipts were not sufficiently resolved, so repository or ground-truth licensing cannot be used to
infer image-asset authority.

# Six-Slice Decision Matrix

| Slice | Current status | Preferred candidate path | Required proof before authority |
| --- | --- | --- | --- |
| clean | blocked | PureDocBench clean track | immutable release, asset rights, source grouping, explicit clean labels, positive counts in all roles |
| degraded | blocked | PureDocBench real-degraded track | real acquisition degradation proven; synthetic-only digital degradation excluded from satisfying the slice; positive counts in all roles |
| chinese | blocked | CC-OCR V2 candidate subset | canonical transcription suitability, ground-truth-derived Chinese classifier, asset provenance, grouping, positive counts in all roles |
| english | blocked | CC-OCR V2 candidate subset; OCR-D fallback | canonical transcription suitability, ground-truth-derived English classifier, asset provenance, grouping, positive counts in all roles |
| numeric_dense | blocked | CC-OCR V2 candidate subset | provider-independent reference-text numeric-density policy, canonical OCR truth, grouping, positive counts in all roles |
| mixed_language | blocked | CC-OCR V2 candidate subset; OCR-D fallback | multiple languages/scripts inside each selected case, canonical truth, asset provenance, grouping, positive counts in all roles |

No candidate is accepted for more than the slices its later evidence actually proves. One corpus
may support multiple slices only when each slice has its own deterministic label policy, selection
manifest, per-role count manifest, and independently sealed holdout evidence.

# Candidate Boundaries

| Candidate or evidence | Decision | Boundary |
| --- | --- | --- |
| PureDocBench | terms/selector and controlled acquisition accepted | no clean/degraded classifier, role assignment, or slice authority yet |
| CC-OCR V2 | selected for terms/selector audit | no acquisition or slice authority yet |
| OCR-D `gt_structure_text` | deferred fallback | blocked on image rights and immutable asset receipts |
| CORD v2 numeric classifier | retained development evidence | cannot extend receipt authority or satisfy numeric-dense release coverage |
| Chinese synthetic corpus | retained regression evidence | cannot satisfy real Chinese release authority |
| DDI-100 synthetic distortions | rejected as sole degraded authority | synthetic-only evidence is insufficient |
| tw-OCR | rejected from first execution wave | public metadata presents inconsistent licence statements and unresolved per-asset provenance |

# Reconciled Execution State And Order

1. `Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-TERMS-SELECTOR01`
   is accepted and pins the release, terms, manifest, degradation semantics, and source grouping.
2. `Kernel-P-Phase6-P6-Q01-CCOCRV2-TERMS-SELECTOR01`
   is the next implementation gate. It must pin exact files and terms, audit per-asset provenance,
   separate OCR transcription from QA/parsing tasks, define provider-independent language/numeric
   selectors, and prove group-safe role feasibility.
3. `Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ACQUISITION01` is accepted. Its earlier completion before
   the CCOCRV2 selector does not grant slice authority or remove CCOCRV2's independent audit.
4. A CCOCRV2 candidate that passes its selector receives a separate controlled acquisition gate.
   Acquisition must verify local bytes, checksums, bounded extraction, and complete manifests.
5. Each acquired corpus receives dataset-specific adapter/classifier and role-authority gates.
   Classification must use source or ground-truth facts only, never provider output.
   PureDocBench therefore remains pending its adapter/classifier and role-authority chain.
6. `Kernel-P-Phase6-P6-Q01-SLICE-AUTHORITY-RECONCILIATION02` may update the canonical registries
   only after all six slices have valid calibration, candidate, and sealed-holdout evidence.
7. Provider comparison, threshold freeze, and sealed-holdout evaluation remain the later
   `P6-Q01-COMPARE01`, `P6-Q01-THRESHOLD01`, and `P6-Q01-HOLDOUT01` boundaries.

The PureDocBench terms/selector gate is first because it addresses the currently unfilled
acquisition-quality axis (`clean` and `degraded`) with an official source-traceable release and
explicit checksum discipline. CC-OCR V2 follows because its breadth is useful but its task mixture
and upstream asset authority require a stricter suitability audit.

# Stop Conditions

The candidate chain must stop rather than weaken the authority contract if any of the following is
true:

- an immutable revision, exact file inventory, checksum, or licence receipt cannot be pinned;
- dataset-level terms do not clearly cover the selected image and ground-truth assets;
- cases cannot be grouped by source document before role assignment;
- a required role has zero eligible cases for a mandatory slice;
- a degraded slice depends only on generated transformations;
- a language or numeric label requires provider output;
- a QA, parsing, or extraction answer cannot be shown to be canonical OCR transcription truth;
- holdout membership or ground truth would be exposed before release authorization;
- calibration, candidate, and holdout cases overlap by source document;
- a selector attempts to borrow authority from CORD, scan, or synthetic regression evidence.

# Decision

```yaml
result: PASS_PLANNING_RECONCILED_WITH_TWO_CANDIDATE_AUDITS
authority_registry_changed: false
scan02_downloaded_corpus: false
provider_executed: false
authorized_slices_preserved:
  - receipt
  - scan
blocked_slices_preserved:
  - clean
  - degraded
  - chinese
  - english
  - numeric_dense
  - mixed_language
puredocbench_terms_selector: accepted
puredocbench_controlled_acquisition: accepted
puredocbench_slice_authority: not_granted
first_next_gate: Kernel-P-Phase6-P6-Q01-CCOCRV2-TERMS-SELECTOR01
puredocbench_later_gate: Kernel-P-Phase6-P6-Q01-PUREDOCBENCH-ADAPTER-CLASSIFIER01
mandatory_slice_coverage_complete: false
```

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| current receipt and scan authority preserved | PASS |
| all six remaining slice gaps recorded | PASS |
| official candidate sources reviewed | PASS |
| clean and degraded candidate chain selected | PASS, terms/acquisition accepted; classifier and role authority pending |
| Chinese, English, numeric-dense, and mixed-language candidate chain selected | PASS, pending terms/selector proof |
| dataset-level licence distinguished from per-asset authority | PASS |
| canonical OCR truth distinguished from QA/parsing answers | PASS |
| provider-independent classifier requirement preserved | PASS |
| source-document role isolation required | PASS |
| sealed holdout boundary preserved | PASS |
| synthetic evidence prevented from satisfying real authority alone | PASS |
| authority registry changed | NO |
| corpus bytes acquired | PureDocBench only, by its later accepted acquisition gate; not by SCAN02 |
| mandatory slice coverage complete | NOT CLAIMED |
| thresholds frozen | NOT CLAIMED |
| OCR quality proven | NOT CLAIMED |
| Phase6 complete | NOT CLAIMED |

# Nonclaims

- PureDocBench clean/degraded classifier, role assignment, or slice authority;
- CC-OCR V2 terms acceptance, acquisition, or slice authority;
- clean, degraded, Chinese, English, numeric-dense, or mixed-language release authority;
- provider execution, provider comparison, threshold calibration, or provider promotion;
- sealed-holdout access or evaluation;
- OCR quality, production readiness, or Kernel-P-Phase6 completion.

# Next Boundary

Independent source review must verify that this reconciliation does not convert accepted
PureDocBench acquisition into slice authority, that both candidate chains preserve per-asset
rights and source-group isolation, and that every missing slice remains blocked. After review,
enter `Kernel-P-Phase6-P6-Q01-CCOCRV2-TERMS-SELECTOR01`.
