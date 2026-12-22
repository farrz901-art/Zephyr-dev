---
goal_id: Kernel-P-Phase6-P6-Q01-HF-CHINESE-TERMS-SOURCE-POLICY-RECONCILIATION01
phase: Kernel-P-Phase6
name: Hugging Face Chinese Terms And Source Policy Reconciliation
mode: Implementation_Gate
status: accepted
baseline_sha: 4efd20a5e2cfc805572872221139fbe6cac4efef
accepted_sha: 29c4eb6323bbacba85dddeda8f85d50ea589e6ff
record_only: false
---

# Scope

This gate reconciles the accepted public Hugging Face Chinese source selection with the existing
private Chinese authority-source policy. It establishes a separate, bounded public-HF evaluation
lane that may enter a controlled acquisition gate. It does not download assets, modify the private
policy, grant redistribution or commercial-product rights, assign evaluation roles, access a
holdout, authorize the Chinese slice, execute an OCR provider, or claim OCR quality.

# Source Reality

The pinned `ChatDOC/OCRFlux-bench-single` dataset card at revision
`2ef2080038c7ce9696e34d2b59a7e81c3eb0c600` declares `apache-2.0`, describes 2,000 page-level
references, and states that the pages were sampled from private document datasets. The accepted
source-selection evidence binds that card, the JSONL receipt, the archive LFS receipt, and the
source statement. It does not contain independently enumerated per-asset rights or provenance.

Hugging Face's [repository licence documentation](https://huggingface.co/docs/hub/repositories-licenses)
defines `apache-2.0` as a supported dataset-card metadata identifier and tells users to respect the
project licence. Hugging Face's [Terms of Service](https://huggingface.co/terms-of-service) state
that public-repository content is made available to users through Hub services and functionality,
that accompanying licence notices remain applicable, and that downloaded content is used at the
user's risk. The terms are a live document rather than an immutable dataset asset, so they must be
rechecked before the acquisition gate performs network access.

These observations support a Zephyr operational decision for controlled internal benchmark
acquisition. They are not a legal opinion and do not convert an aggregate dataset-card declaration
into per-asset clearance or original-document redistribution authority.

# Reconciliation Decision

The existing `zephyr-private-chinese-ocr-authority-source-v1` policy remains unchanged as an
independent private-corpus lane. Its allowed licences, per-document receipt requirements, source
scope, annotation policy, storage boundary, and holdout policy are not amended by this gate.

The public-HF lane is limited to internal OCR benchmark evaluation under a separate controlled
acquisition gate. The acquisition gate may be entered, but no asset has been downloaded by this
gate. It must recheck the live terms, use the exact repository and immutable revision, verify the
dataset card and remote receipts, materialize only in the authorized external runtime plane,
verify archive/member hashes from local bytes, retain the private-document source statement, and
keep original document bytes out of repository and public evidence.

The source-selection blocker
`public_hf_terms_source_policy_reconciliation_not_completed` is resolved by this contract. All
archive, per-asset provenance, grouping, classifier, role, holdout, and slice-authority blockers
remain open.

# Implementation

`benchmarks/registry/kernel_p_phase6_q01_hf_chinese_terms_source_policy_reconciliation.json`
binds the accepted source-selection file/evidence hashes and accepted SHA, the private-policy
file/policy hashes and accepted SHA, the observed public terms semantics, the independent-lane
decision, acquisition-entry controls, remaining blockers, authority effects, and nonclaims.

The strict loader validates every nested key, type, value, list order, linked input binding,
semantic seal, and checked-in file seal. It also loads both bound upstream controls, so a local
dependency drift cannot be hidden by resealing this reconciliation record. Negative tests cover
redistribution, completed-download, commercial-use, private-policy amendment, terms-recheck,
upstream-hash, unknown-field, duplicate-key, and linked-file drift.

# Decision

```yaml
result: PASS_IMPLEMENTED_PENDING_REVIEW
private_source_policy: unchanged_parallel_lane
public_hf_evaluation_lane: eligible_for_separate_controlled_acquisition_gate
next_gate_entry: authorized
asset_download_completed: false
per_asset_rights_clearance: not_claimed
original_document_redistribution: not_authorized
commercial_product_use: not_authorized
chinese_slice_authority: not_claimed
provider_execution: false
```

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted public source selection hash-bound | PASS |
| accepted private source policy hash-bound | PASS |
| private policy remains unchanged | PASS |
| public and private lanes coexist without implicit supersession | PASS |
| dataset-card Apache declaration retained as publisher metadata | PASS |
| private-document source statement preserved | PASS |
| live Hugging Face terms require acquisition-time recheck | PASS |
| controlled acquisition gate entry | PASS |
| asset download or local verification | NOT CLAIMED |
| per-asset rights clearance | NOT CLAIMED |
| redistribution or commercial-product use | NOT AUTHORIZED |
| roles, holdout, Chinese authority, provider quality | NOT CLAIMED |

# Nonclaims

- legal advice or legal clearance;
- OCRFlux asset acquisition, archive verification, extraction, or selected-member verification;
- per-asset rights or source-document provenance completeness;
- original-document redistribution or commercial product use;
- evaluation-role membership, holdout custody, or Chinese slice authority;
- OCR provider execution, quality, threshold, or promotion;
- production readiness or Kernel-P-Phase6 completion.

# Next Boundary

After independent source review and acceptance, enter
`Kernel-P-Phase6-P6-Q01-HF-CHINESE-ACQUISITION01`. That gate must perform the terms recheck and
controlled external materialization, then validate exact archive/member bytes and emit a bounded
acquisition receipt before classifier, role, custody, or slice-authority work.
