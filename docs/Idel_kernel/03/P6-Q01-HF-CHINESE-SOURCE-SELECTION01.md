---
goal_id: Kernel-P-Phase6-P6-Q01-HF-CHINESE-SOURCE-SELECTION01
phase: Kernel-P-Phase6
name: Hugging Face Chinese OCR Source Selection
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: 158248b0b28024627bf6c34c4c845c9a7b3b1fd7
accepted_sha: pending_review
record_only: false
latest_hotfix: Kernel-P-Phase6-P6-Q01-HF-CHINESE-SOURCE-SELECTION01-HF01
latest_hotfix_status: implemented_pending_review
---

# Scope

This gate selects immutable Hugging Face source candidates for the blocked `chinese` OCR slice. It
does not acquire PDF/image bytes, assign evaluation roles, create or inspect a sealed holdout,
change the OCR slice authority registry, execute an OCR provider, or claim OCR quality.

# Source Decision

`ChatDOC/OCRFlux-bench-single` at revision
`2ef2080038c7ce9696e34d2b59a7e81c3eb0c600` is the primary controlled-acquisition and adapter-audit
candidate. Its pinned metadata contains 2,000 non-empty page-level Markdown references, including
1,000 rows labelled `zh` and 1,000 labelled `en`. The metadata and PDF archive remain distinct:
the 5,917,732-byte JSONL was inspected and SHA-256 bound, while the 655,152,927-byte PDF archive was
not downloaded by this gate and remains bound only to its upstream LFS SHA-256.

The dataset card declares Apache-2.0 but also states that the pages were sampled from private
document datasets. This is sufficient to select the public HF release for a controlled internal
acquisition audit; it is not treated as an independently enumerated per-asset provenance manifest
or as authority to redistribute the original source documents.

The 2,000 PDF names are unique and follow a document/page-shaped naming convention. A conservative
prefix grouping yields 853 candidate source groups, including 445 groups with Chinese-labelled
pages and 12 groups spanning both language labels. This proves grouping feasibility, not grouping
authority. Acquisition and adapter validation must verify archive membership and the grouping rule
before any role split.

`calfa-ai/chiknowpo` at revision `be857420a96e49b009ef0d3b74fbd6d1b28d5c87` is selected only as a
secondary historical-Chinese robustness candidate. Its line-level HTR rows, 325 source pages and
13 historical documents do not replace modern full-page document authority.

`SWHL/ChineseOCRBench` at revision `857e91af744e05b234c504caf900f932f236de71` is rejected as the
primary source because its QA answer labels are not complete page-transcription truth.

# Authority Boundary

The source selection is provider-independent. The observed OCRFlux `zh` label is not a Zephyr
`chinese` authority label. HF01 removes the earlier raw-Markdown mixed-script diagnostic because
HTML tags materially changed its result and no language normalization policy is frozen. A later
dataset-specific classifier must freeze mutually exclusive Chinese and mixed-language semantics
from normalized reference facts before provider execution.

The accepted private-source policy remains a valid alternative lane, but its earlier conclusion
that only a private corpus could proceed is no longer exclusive. This gate establishes a public HF
candidate lane without weakening source grouping, holdout isolation, evidence binding, or
authority reconciliation requirements. HF01 also makes this relationship executable: the next
gate is a terms/source-policy reconciliation, not acquisition. That gate must define how a public
Apache-2.0 HF release coexists with or amends the accepted private-source policy before any corpus
bytes are materialized.

# Implementation

`benchmarks/registry/kernel_p_phase6_q01_hf_chinese_source_selection.json` binds the candidate
repositories, immutable revisions, dataset-card hashes, primary file inventory, metadata audit,
grouping feasibility, explicit blockers, and nonclaims. The matching strict loader rejects file or
semantic seal drift, duplicate or unknown keys, linked control files, revision changes, role or
authority promotion, blocker removal, provider execution claims, asset-hash drift, rights drift,
and secondary/rejected candidate identity drift. HF01 validates every nested field recursively
rather than relying on the accepted whole-file hash as a substitute for schema semantics.

# Validation

Focused tests cover immutable source identity, schema and count facts, candidate source grouping,
secondary/rejected-source boundaries, unchanged canonical Chinese authority, tamper rejection,
and exact evidence/file seals.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| immutable primary HF revision pinned | PASS |
| metadata and file inventory hash-bound | PASS |
| 1,000 Chinese-labelled reference rows observed | PASS |
| candidate document grouping identified | PASS |
| cross-language groups force group-safe splitting | PASS |
| provider-derived selection excluded | PASS |
| upstream-document redistribution authority | NOT_CLAIMED |
| secondary historical source bounded | PASS |
| QA benchmark rejected as primary transcription truth | PASS |
| PDF archive acquired and verified | NOT_CLAIMED |
| Chinese classifier frozen | NOT_CLAIMED |
| public HF terms/source policy reconciled | NOT_CLAIMED |
| evaluation roles assigned | NOT_CLAIMED |
| sealed holdout created | NOT_CLAIMED |
| Chinese slice authority granted | NOT_CLAIMED |
| OCR provider quality | NOT_CLAIMED |

# Nonclaims

- Chinese OCR release authority or mandatory-slice completion;
- source-document grouping authorization before archive/adapter validation;
- OCRFlux per-page PDF asset verification;
- modern-document representativeness from CHI-KNOW-PO;
- evaluation-role membership or sealed-holdout custody;
- OCR provider execution, comparison, quality, threshold, or promotion;
- production readiness or Kernel-P-Phase6 completion.

# Next Boundary

Proceed to
`Kernel-P-Phase6-P6-Q01-HF-CHINESE-TERMS-SOURCE-POLICY-RECONCILIATION01`. It must reconcile the
public Apache-2.0 dataset declaration, the private-document source statement, permitted internal
benchmark use, original-document redistribution nonclaim, and the accepted private-source policy.
Only an accepted reconciliation may authorize the later controlled acquisition gate. Acquisition
must then verify the archive and selected PDF members before classifier, role, custody, or slice
authority work.
