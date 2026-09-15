# Kernel-P-Phase6 Q Workstream Execution Policy

---
document_kind: workstream_execution_policy
route: Kernel-P-Phase
phase: Kernel-P-Phase6
scope_pattern: Kernel-P-Phase6-P6-Q*
status: active
source_baseline_sha: 2ddedc19f6a8fee353873fa4d5a7c8575e49a332
acceptance_authority: false
support_authority: false
---

## 1. Scope And Precedence

This policy governs execution cadence for Kernel-P-Phase6 quality tasks whose gate id starts with
`Kernel-P-Phase6-P6-Q`. It applies across packages when those tasks evaluate OCR, document parsing,
layout, tables, reading order, NER, embeddings, retrieval, provider comparison, or related quality
authority.

Current user instructions remain highest precedence. Repository and package `AGENTS.md` files still
govern ownership, contracts, security, and engineering invariants. Code, typed contracts, focused
tests, and real runtime evidence remain implementation truth. This policy controls how Q work is
organized; it does not create an accepted capability or quality claim.

This policy does not automatically apply to:

- `P6-G*` architecture or capability gates;
- `P6-R*` representative runtime integration;
- `P6-OPS*` production and operations work;
- security or public API work;
- external asset rights decisions;
- phase revalidation or release closure.

Those workstreams may cite this policy for a specific bounded activity, but they retain their own
risk and acceptance requirements.

## 2. Quality Work Is The Primary Product

Q work exists to measure and improve real behavior, not to maximize policy artifacts. Its primary
outputs are:

- correctly adapted and version-bound benchmark cases;
- trustworthy ground truth and role assignment;
- real provider or implementation outputs where the gate requires them;
- comparable metrics and error analysis;
- deterministic calibration, candidate, and holdout evaluation;
- explicit quality thresholds and promotion decisions;
- reproducible aggregate reports and bounded evidence;
- actionable defects in parsing, models, adapters, or runtime behavior.

Control-plane work is justified only when it is required to answer one of these questions:

1. Are the input asset, model, revision, and ground truth the intended ones?
2. Can the result and metric be reproduced from bound inputs?
3. Is calibration/candidate/holdout separation intact?
4. Does the evidence support the exact quality claim being proposed?

Once those questions are answered, the task must return to behavior, measurement, or improvement.
Do not add another policy, registry, manifest, validator, or record merely because one could be
added.

## 3. Parent-Task Lifecycle

A Q parent task normally contains the following lifecycle without creating separate gate records
for every stage:

1. perform the minimum source, dataset, model, and accepted-record read needed for the task;
2. state the quality question, dataset roles, provider/implementation under test, metric, and
   promotion boundary;
3. implement or repair the behavior and its direct evidence;
4. run focused behavior, negative, determinism, and static checks;
5. run the affected package regression when a clean review candidate exists;
6. perform one independent source review of that candidate;
7. repair findings inside the parent task unless they cross a durable boundary;
8. run the related Q work-group regression before acceptance;
9. update one parent record with the final repair chain, evidence, claim, and remaining boundary.

Scan and planning work should happen inside the parent task when current source and records make the
boundary unambiguous. A separate scan or decision gate is warranted only for a new durable dataset
selection, rights decision, benchmark authority model, architecture boundary, or comparable
decision that future work must independently cite.

## 4. Repair And Hotfix Discipline

Small repairs remain part of the parent task. A separate hotfix record is not required for ordinary
implementation defects, test corrections, stricter local validation, or review-driven cleanup.
Summarize those repairs in the parent record at acceptance.

A separate hotfix gate or durable record is required when a repair changes any of the following:

- stable or versioned contract;
- benchmark authority or threshold meaning;
- calibration/candidate/holdout role membership;
- sealed holdout custody or label access;
- dataset rights, authorization, or redistribution boundary;
- public, operator, internal, or evidence visibility;
- security or secret-handling boundary;
- external runtime trust root;
- cross-package architecture or ownership;
- an already accepted claim.

Three consecutive review findings at the same boundary require root-cause analysis and a boundary
refactor or explicit design decision before another local patch. Do not continue an unbounded HF
sequence around the same abstraction defect.

## 5. Documentation And History

Existing gate records, acquisition receipts, review history, and validation evidence must not be
deleted merely to simplify current work. Simplification means reducing active duplication:

- keep one active parent record for the current Q capability;
- append a concise repair chain rather than copying full task contracts into many records;
- classify older material as historical, superseded, or reference-only when applicable;
- keep machine-readable facts in the owning registry or policy, not repeated prose matrices;
- link to existing evidence rather than reproducing command logs;
- never use a record update to hide an unresolved source-review finding.

Historical tests and scripts may remain available for audit without belonging to every default
development run. Removal or archival is a separate, evidence-backed maintenance change.

## 6. Validation Cadence

Validation is cumulative and risk-proportional:

### During implementation

- run the directly affected test file or node ids;
- run direct Ruff/type checks for touched Python files;
- use bounded synthetic or small redistributable fixtures where they answer the behavior question;
- do not run the full ordinary suite after every edit.

### Before independent review

- run all focused tests for the parent Q task;
- run affected package regression;
- run required real provider/corpus evidence when the task's claim depends on it;
- verify deterministic outputs, negative cases, and evidence hashes relevant to the claim.

### Before parent acceptance

- run the related Q work-group regression;
- reconcile machine-readable registry, policy, receipt, threshold, and report artifacts;
- verify that skipped live/GPU/corpus tests are not being counted as executed evidence;
- run document/diff and applicable static checks.

### At Q closeout or major release boundary

- run the full ordinary non-live suite;
- run the explicitly authorized external corpus/provider/environment matrix;
- reconcile cross-platform and repeated-run evidence;
- report every unexecuted environment lane and its effect on the final claim.

`make test` retains its full ordinary-suite meaning. A focused command must never be relabeled as a
full validation result. Real corpus, model, GPU, live-service, custody, and holdout evidence cannot
be replaced by a portable mock or silent skip.

## 7. Authority And Security Exceptions

Faster Q execution does not weaken L3/L4 evidence. The following still require closed validation,
negative or tamper proof, and independent review when applicable:

- dataset licensing and external acquisition authorization;
- benchmark authority and canonical metric contracts;
- sealed holdout membership, custody, labels, and anti-contamination controls;
- provider/model/runtime identity and external asset integrity;
- secret handling and public-data projection;
- persisted evidence schemas used across packages or releases;
- quality qualification and release closure.

The review may occur inside the parent task, but the evidence cannot be omitted. External corpus or
model bytes remain outside the repository according to
`docs/Idel_kernel/04/02_EXTERNAL_RUNTIME_LAYOUT.md`.

### Hugging Face dataset sourcing

When a required Q-workstream corpus already exists as an upstream Hugging Face community Dataset,
prefer a direct reference to that original Dataset repository at an immutable revision. Do not
introduce an intermediate mirror, repack, archive download, or custom acquisition chain by default.
Bind the repository id, revision, selected files, and available upstream file hashes in the owning
registry or execution evidence.

An intermediate materialization is justified only by a concrete execution need such as offline
benchmarking, bounded-file extraction, custody separation, format adaptation, immutable local
verification, or platform storage limits. It must preserve the original Dataset identity,
revision, provenance, license/terms facts, and content hashes. Direct Dataset reuse is an
acquisition-efficiency rule; it does not promote dataset rights, benchmark authority, or release
use beyond the separately accepted gate.

## 8. Q Task Minimum Contract

Each Q parent task must state, directly or through a referenced accepted contract:

- quality question and bounded claim;
- implementation/provider being evaluated;
- dataset/corpus revision and allowed role;
- input adapter and ground-truth interpretation;
- metric and normalization policy;
- threshold or decision rule, if promotion is possible;
- real versus portable execution requirements;
- public/internal/evidence boundaries;
- required negative and determinism checks;
- nonclaims and the next unresolved quality boundary.

Do not expand this list into boilerplate sections when an existing typed contract or registry
already supplies the fact. Reference the authoritative object and test its binding instead.

## 9. Acceptance Standard

A Q task is accepted only when current source, tests, and required runtime evidence support its
bounded claim. Documentation status alone is insufficient. Acceptance records should contain:

- the accepted implementation SHA;
- the evaluated dataset/model/runtime identity;
- concise metric and threshold results;
- tests and real environment lanes actually executed;
- the independent review result and summarized repair chain;
- explicit skipped or unavailable lanes;
- remaining nonclaims and defects.

The workstream must optimize for convergence: fewer duplicated control artifacts, earlier real
measurement, faster defect feedback, and stronger final quality evidence.
