---
goal_id: Kernel-P-Phase6-P6-Q01-CCOCRV2-ADAPTER-CLASSIFIER-SCAN01
phase: Kernel-P-Phase6
name: CC-OCR-V2 Adapter And Classifier Scan 01
mode: Planning_Decision_Gate
status: accepted
baseline_sha: 7e17a730ccd75b2846a8cffda7ddf804d97f7697
accepted_sha: 7ac10d64fdba087fdbca699a42458bf3476e0cdf
record_only: true
latest_hotfix: Kernel-P-Phase6-P6-Q01-CCOCRV2-ADAPTER-CLASSIFIER-SCAN01-HF02
latest_hotfix_status: accepted
hotfix_baseline_sha: 35e8aaad50c316b6809d0a4ec3e7a346f2a33c79
hotfix_implementation_sha: 7ac10d64fdba087fdbca699a42458bf3476e0cdf
---

# Scope

This gate inspects the accepted complete CC-OCR-V2 pinned snapshot and defines the smallest safe
adapter/classifier implementation boundary. It does not implement an adapter, classify an
authority corpus, assign evaluation roles, inspect sealed holdout evidence, execute an OCR
provider, modify a canonical authority registry, or claim OCR quality.

The scan is limited to the immutable Hugging Face revision
`f80226d958d748daa0bf805ed6f69c2d41823e80` acquired by the accepted internal-quarantine gate.
The acquisition receipt remains authoritative: the corpus is available only for internal
evaluation, per-asset rights and upstream source-document grouping remain unresolved, and neither
benchmark nor release authority is granted.

# Accepted Inputs

```yaml
terms_selector:
  gate: Kernel-P-Phase6-P6-Q01-CCOCRV2-TERMS-SELECTOR01
  revision_sha: f80226d958d748daa0bf805ed6f69c2d41823e80
quarantine_acquisition:
  gate: Kernel-P-Phase6-P6-Q01-CCOCRV2-QUARANTINE-ACQUISITION01
  accepted_sha: ce57b29afbf28bec4b9329bc0d4cb3f270d284f9
  file_count: 21307
  size_bytes: 5189952242
  inventory_sha256: debc65e57ca9f6d06092f74c380f1627ffb8e9ce8767b520b8f7f654acdc9a16
  asset_rights_status: unresolved_internal_evaluation_only
  source_grouping_status: unresolved
```

No fact in this scan widens the accepted acquisition authorization.

# Snapshot Source Reality

The snapshot contains `7,093` samples under five task roots. Only the recognition root is eligible
for an OCR transcription adapter.

| Task root | Samples | Adapter decision | Reason |
| --- | ---: | --- | --- |
| `recognition` | 1,790 | eligible candidate | image/question/transcription triplets |
| `extraction` | 1,009 | excluded | structured key-information answers are not transcription truth |
| `grounding` | 1,468 | excluded | coordinate/object answers are not transcription truth |
| `parsing` | 826 | excluded | structured parse output is not transcription truth |
| `qa` | 2,000 | excluded | question answers are not transcription truth |

Recognition has two subtasks:

| Subtask | Scenarios | Cases | Image files | Question files | Answer files |
| --- | ---: | ---: | ---: | ---: | ---: |
| `multi_lingual_recognition` | 32 | 640 | 640 | 640 | 640 |
| `natural_scene_recognition` | 9 | 1,150 | 1,150 | 1,150 | 1,150 |

The scan found `1,790` complete image/question/answer stem matches, zero missing or ambiguous
matches, `1,790` unique stems, and no duplicate stem across scenarios. The questions reduce to
three byte-distinct prompt variants: two forms requesting text-only output and one requesting
circular seal text. These are compatible with a recognition-only candidate adapter, but prompt
compatibility does not establish source provenance or rights.

# Candidate Classifier Scan

The accepted selector freezes NFKC-for-selection and provider-independent Unicode rules. Applying
those rules to all `1,790` original answer files produces the following raw candidate counts:

| Raw rule | Candidate count |
| --- | ---: |
| Han-dominant rule | 1,009 |
| Latin-dominant rule | 742 |
| mixed Han/Latin rule | 27 |
| numeric-dense rule | 491 |

These are scan counts, not authority-positive counts. They are multi-label and may overlap.

The raw script rules are insufficient language classifiers by themselves:

- Latin-dominant matches include Cebuano, Czech, Danish, Dutch, Filipino, Finnish, French, German,
  Indonesian, Irish, Italian, Latin, Luxembourgish, Malagasy, Malay, Norwegian, Portuguese,
  Slovak, Slovenian, Somali, Spanish, Sundanese, Swahili, Swedish, Vietnamese, and other
  scenarios in addition to the explicit English scenario.
- Han-dominant matches include Japanese and some Korean scenarios in addition to Chinese content.
- Scenario directory names are publisher-provided hints, not independently verified language or
  source-document authority.
- Numeric density and mixed-script rules can be computed from ground truth without provider
  output, but still require an eligible case and authoritative source group before role assignment.

The implementation gate must therefore use a closed, reviewed scenario policy together with the
frozen ground-truth rules. It must not relabel every Latin-dominant case as English or every
Han-dominant case as Chinese.

# HF02 Exact Classifier Policy Freeze

HF01 closed the independent-review finding that the original planning record required an exact
scenario allowlist without freezing it. HF02 closes the subsequent cross-platform review finding
that the scenario inventory seal did not freeze a comparison key and could therefore inherit host
path ordering. The next implementation gate must reproduce this policy exactly or stop for a
separately reviewed policy migration.

## Runtime And Unicode Identity

```yaml
implementation: CPython
python_minor: "3.12"
unicode_database_version: "15.0.0"
selection_normalization: NFKC
original_ground_truth_bytes_preserved: true
han_codepoint_ranges_inclusive:
  - 3400-4DBF
  - 4E00-9FFF
  - F900-FAFF
  - 20000-2A6DF
  - 2A700-2B73F
  - 2B740-2B81F
  - 2B820-2CEAF
  - 2CEB0-2EBEF
  - 30000-3134F
  - 31350-323AF
latin_letter_rule: Unicode general category starts with L and Unicode name contains LATIN
all_letter_rule: Unicode general category starts with L
decimal_digit_rule: Unicode general category equals Nd
```

The implementation must fail closed if `unicodedata.unidata_version` is not `15.0.0`. A future
Unicode or Python-minor migration requires a new policy revision, full-count regeneration, and
independent review; silently accepting a new Unicode database is forbidden.

## Complete Scenario Inventory

The exact recognition scenario inventory is the following closed set. Counts are answer cases and
must equal the image and question counts for the same scenario.

```yaml
multi_lingual_recognition:
  multi_lan_ocr_Arabic_Arabic_20: 20
  multi_lan_ocr_Cebuano_Cebuano_20: 20
  multi_lan_ocr_Chinese_Chinese_20: 20
  multi_lan_ocr_Chinese_Traditional_Chinese_Traditional_20: 20
  multi_lan_ocr_Czech_Czech_20: 20
  multi_lan_ocr_Danish_Danish_20: 20
  multi_lan_ocr_Dutch_Dutch_20: 20
  multi_lan_ocr_English_English_20: 20
  multi_lan_ocr_Filipino_Filipino_20: 20
  multi_lan_ocr_Finnish_Finnish_20: 20
  multi_lan_ocr_French_French_20: 20
  multi_lan_ocr_German_German_20: 20
  multi_lan_ocr_Indonesian_Indonesian_20: 20
  multi_lan_ocr_Irish_Irish_20: 20
  multi_lan_ocr_Italian_Italian_20: 20
  multi_lan_ocr_Japanese_Japanese_20: 20
  multi_lan_ocr_Korean_Korean_20: 20
  multi_lan_ocr_Latin_Latin_20: 20
  multi_lan_ocr_Luxembourgish_Luxembourgish_20: 20
  multi_lan_ocr_Malagasy_Malagasy_20: 20
  multi_lan_ocr_Malay_Malay_20: 20
  multi_lan_ocr_Norwegian_Norwegian_20: 20
  multi_lan_ocr_Portuguese_Portuguese_20: 20
  multi_lan_ocr_Russian_Russian_20: 20
  multi_lan_ocr_Slovak_Slovak_20: 20
  multi_lan_ocr_Slovenian_Slovenian_20: 20
  multi_lan_ocr_Somali_Somali_20: 20
  multi_lan_ocr_Spanish_Spanish_20: 20
  multi_lan_ocr_Sundanese_Sundanese_20: 20
  multi_lan_ocr_Swahili_Swahili_20: 20
  multi_lan_ocr_Swedish_Swedish_20: 20
  multi_lan_ocr_Vietnamese_Vietnamese_20: 20
natural_scene_recognition:
  multi_scene_ocr_document_text_CORD_100: 100
  multi_scene_ocr_document_text_Contract_Signature_100: 100
  multi_scene_ocr_document_text_FUNSD_50: 50
  multi_scene_ocr_document_text_IAM_50: 50
  multi_scene_ocr_document_text_Receipt_Sign_350: 350
  multi_scene_ocr_document_text_seal_200: 200
  multi_scene_ocr_document_text_Utility_Bill_150: 150
  multi_scene_ocr_document_text_zh_doc_100: 100
  multi_scene_ocr_document_text_zh_handwriting_50: 50
scenario_count: 41
case_count: 1790
scenario_inventory_sha256: 9b62adf2e5bd38ec36b7abd2d5d6313c73b14e713622994aa10831800bab34b4
```

The scenario seal is SHA256 over UTF-8 canonical JSON for a list sorted by the tuple
`(subtask, scenario)`. Both tuple fields use ascending Unicode code-point ordinal comparison over
their unchanged strings; locale-aware, case-folded, filesystem, and host-path ordering are
forbidden. Each row has exactly `case_count`, `scenario`, and `subtask`; canonical JSON uses sorted
object keys, ASCII escaping, and separators `,` and `:` with no added whitespace. Unknown, missing,
renamed, or count-drifted scenarios are rejected.

## Guarded Language Allowlists And Oracles

Chinese and English internal candidate labels require both exact scenario membership and the
accepted ground-truth script rule. The closed allowlists are:

```yaml
chinese_scenarios:
  - multi_lan_ocr_Chinese_Chinese_20
  - multi_lan_ocr_Chinese_Traditional_Chinese_Traditional_20
  - multi_scene_ocr_document_text_zh_doc_100
  - multi_scene_ocr_document_text_zh_handwriting_50
chinese_scenario_hint_count: 190
chinese_hint_and_han_rule_count: 187
english_scenarios:
  - multi_lan_ocr_English_English_20
english_scenario_hint_count: 20
english_hint_and_latin_rule_count: 20
raw_rule_counts:
  han_dominant: 1009
  latin_dominant: 742
  mixed_han_latin: 27
  numeric_dense: 491
```

The three Chinese-hint cases that fail the Han rule remain unlabeled; the implementation must not
weaken the threshold to recover them. No other Han-dominant scenario becomes Chinese, and no other
Latin-dominant scenario becomes English. Mixed-language and numeric-dense remain provider-free,
ground-truth-only multi-label rules over all eligible recognition cases.

## Image Extension Inventory

Image extensions are case-sensitive source facts but are normalized only for adapter dispatch. The
adapter must account for this exact source inventory before dispatch:

```yaml
source_extension_counts:
  .jpg: 1370
  .JPG: 186
  .jpeg: 34
  .png: 200
total: 1790
dispatch_extensions_casefolded:
  - .jpg
  - .jpeg
  - .png
```

No other source extension is accepted. Case folding must not alter the relative source path used
for inventory and hash binding.

# Source Grouping And Rights Decision

The recognition tree exposes task, subtask, scenario, a hash-like file stem, image bytes, question
text, and answer text. It does not expose an upstream source-document or work identifier, an
original source locator, a page-to-document relation, or a per-asset licence/provenance manifest.

Scenario names such as `CORD`, `FUNSD`, `IAM`, `zh_doc`, and `Receipt_Sign` identify coarse source
families or scenarios only. They cannot safely serve as one source-document group, and treating
each unique image hash or stem as an independent work would silently bypass the accepted
`image_lfs_sha256_plus_upstream_source_document_id` requirement.

Consequently:

```yaml
adapter_case_inventory:
  decision: allowed_for_internal_quarantine_implementation
role_assignment:
  decision: blocked
benchmark_authority:
  decision: blocked
release_authority:
  decision: blocked
blockers:
  - per_asset_rights_unresolved
  - upstream_source_document_id_absent
  - source_document_grouping_unresolved
  - language_directory_hints_not_independent_authority
```

# Required Adapter Implementation Contract

The next implementation gate may create a CC-OCR-V2 adapter/classifier only under this closed
boundary:

1. Read only the accepted pinned quarantine root and verify the accepted acquisition receipt and
   inventory binding before emitting evidence.
2. Admit only complete triplets below the two recognition subtasks; exclude every other task root
   fail closed.
3. Preserve original answer bytes for scoring and use NFKC only for selection/classification.
4. Bind each case to dataset revision, subtask, scenario, relative image/question/answer paths,
   image hash, question hash, ground-truth hash, and selection-policy revision.
5. Emit repository-safe hash-only case and classifier evidence; do not copy corpus bytes or ground
   truth into the repository.
6. Use an exact scenario allowlist plus the frozen Unicode rules for Chinese/English candidates;
   use only ground-truth rules for mixed-language and numeric-dense candidates.
7. Reject missing pairs, duplicate stems, unsupported image types, decode failures, path escape,
   inventory drift, receipt drift, unknown scenarios, and policy drift.
8. Mark every emitted case `internal_evaluation_only` and `role_eligible: false` until a separate
   authority decision resolves rights and source-document grouping.
9. Keep calibration, candidate, and holdout membership absent. Do not disclose or synthesize a
   holdout.
10. Do not change the canonical OCR slice authority registry in the adapter implementation gate.

# Required Focused Proof

The implementation gate must test:

- exact `1,790` recognition triplets from the pinned snapshot under `auth_local_real`;
- deterministic ordering, case IDs, hashes, classifier labels, and evidence seals;
- complete exclusion of extraction, grounding, parsing, and QA roots;
- exact scenario allowlist behavior and rejection of unknown or renamed scenarios;
- exact guarded candidate counts, scenario inventory seal, Unicode 15.0.0 identity, and source
  extension counts frozen by HF02;
- Latin-dominant non-English and Han-dominant non-Chinese counterexamples;
- numeric-dense and mixed-language multi-label behavior;
- malformed UTF-8, missing plane, duplicate stem, path escape, symlink/reparse point, unsupported
  extension, and receipt/inventory drift rejection;
- no provider/model output or runtime dependency in classification;
- no corpus bytes, answer text, absolute runtime path, secret-like value, or holdout membership in
  checked-in evidence;
- unchanged canonical slice authority and unchanged accepted acquisition nonclaims.

# Stop Conditions

Stop rather than weaken the contract if implementation requires any of the following:

- treating a script rule as sufficient English or Chinese language authority;
- using provider output to select or classify a case;
- treating image hash, file stem, scenario directory, or case ID as an upstream source-document ID;
- assigning calibration/candidate/holdout roles without authoritative source grouping;
- promoting internal-quarantine acquisition to benchmark or release authority;
- copying CC-OCR-V2 corpus bytes or ground truth into the repository;
- changing thresholds after observing provider output;
- changing the canonical authority registry during adapter construction.

# Decision

```yaml
result: PASS_PLANNING_ADAPTER_ALLOWED_AUTHORITY_BLOCKED
next_implementation_gate: Kernel-P-Phase6-P6-Q01-CCOCRV2-ADAPTER-CLASSIFIER01
recognition_triplet_surface: complete_and_deterministically_pairable
provider_independent_candidate_rules: feasible_with_language_guardrails
exact_classifier_policy: frozen_by_SCAN01_HF02
internal_case_inventory: authorized_for_implementation
role_assignment: blocked_pending_source_grouping_and_rights
benchmark_authority: not_granted
release_authority: not_granted
provider_execution: not_run
canonical_slice_authority_changed: false
```

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted pinned acquisition inspected | PASS |
| recognition-only truth boundary preserved | PASS |
| all recognition triplets pair deterministically | PASS, 1,790 of 1,790 |
| excluded task roots identified | PASS |
| provider-independent raw rule counts measured | PASS |
| Latin rule prevented from becoming English authority | PASS |
| Han rule prevented from becoming Chinese authority | PASS |
| source-document grouping resolved | FAIL_BLOCKED |
| per-asset rights resolved | FAIL_BLOCKED |
| adapter implementation authorized | PASS, internal quarantine only |
| evaluation roles authorized | NO |
| sealed holdout established | NO |
| canonical authority registry changed | NO |
| provider executed | NO |
| OCR quality proven | NOT CLAIMED |

# Nonclaims

- CC-OCR-V2 per-asset rights or redistribution authority;
- source-document/work grouping;
- Chinese, English, numeric-dense, or mixed-language slice authority;
- calibration, candidate, or holdout role membership;
- sealed holdout access or evaluation;
- benchmark or release authority;
- OCR provider execution, comparison, threshold, quality, or promotion;
- mandatory slice coverage completion;
- production readiness or Kernel-P-Phase6 completion.

# Next Boundary

An independent HF02 source review must reconstruct the complete scenario inventory seal using the
frozen Unicode code-point ordinal tuple ordering. It must also reconstruct the exact source
extension counts, raw-rule counts, guarded Chinese/English counts, and Unicode 15.0.0 identity from
the pinned external snapshot. It must confirm that script-rule ambiguity and
source-grouping blockers are not understated and that the proposed adapter contract cannot grant
role, benchmark, release, or canonical slice authority.

After that review, enter
`Kernel-P-Phase6-P6-Q01-CCOCRV2-ADAPTER-CLASSIFIER01`. The implementation must remain an internal
quarantine case/classifier evidence gate. A later role-authority decision is allowed only if
independent source-document grouping and applicable asset-rights evidence are obtained; otherwise
CC-OCR-V2 remains an internal comparison candidate and another corpus must supply release
authority.
