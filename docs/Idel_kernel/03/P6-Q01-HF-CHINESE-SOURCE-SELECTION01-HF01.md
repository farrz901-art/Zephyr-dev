---
goal_id: Kernel-P-Phase6-P6-Q01-HF-CHINESE-SOURCE-SELECTION01-HF01
phase: Kernel-P-Phase6
name: Hugging Face Chinese Source Selection Contract Closure
mode: Hotfix_Implementation_Gate
status: accepted
baseline_sha: ba7e0cb076c9af747a44b263b48972214bfe7ddc
accepted_sha: 835e7c64b7e159c7fcccecbec42215394e9d748e
record_only: false
---

# Scope

HF01 repairs the independent-review findings in the Chinese Hugging Face source-selection gate. It
does not acquire corpus bytes, authorize a source for benchmark authority, assign roles, access a
holdout, run a provider, or change the canonical OCR slice authority registry.

# Repairs

- The selector validator now recursively enforces the complete primary, secondary, and rejected
  candidate structures, including terms, source statements, immutable revisions, dataset-card
  hashes, JSONL and archive hashes, schema observations, grouping facts, decisions and limitations.
- Resealed mutations cannot grant redistribution authority, change asset hashes or revisions, add
  nested fields, alter source statements, or weaken candidate boundaries.
- The unbound raw-Markdown mixed-script diagnostic is removed. Dataset language labels remain
  inventory facts only; no Chinese or mixed-language classifier is executed by this gate.
- The direct acquisition next step is replaced by a public-HF terms/source-policy reconciliation.
  The accepted private-source policy remains unchanged until that gate defines an explicit and
  tested coexistence or amendment path.

# Validation Boundary

Focused tests must cover complete checked-in identity, recursive unknown-field rejection,
rights/license/source-statement drift, data and archive hash drift, secondary revision drift,
authority and role overclaim, diagnostic absence, private-policy non-supersession, and exact file
and evidence seals.

# Nonclaims

- public HF source-policy reconciliation;
- OCRFlux acquisition or per-asset PDF verification;
- Chinese/mixed-language classification;
- role assignment or sealed holdout;
- Chinese slice authority, OCR quality, production readiness, or Phase6 completion.

# Next Boundary

After independent source review, keep the parent gate pending until its repair chain is accepted.
Then enter `Kernel-P-Phase6-P6-Q01-HF-CHINESE-TERMS-SOURCE-POLICY-RECONCILIATION01` before any
acquisition work.
