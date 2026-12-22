---
goal_id: Kernel-P-Phase6-P6-Q01-HISTORICAL-NEWSPAPERS-GT-ADAPTER-CLASSIFIER01-HF02
phase: Kernel-P-Phase6
name: Historical Newspapers Binding Snapshot And V2 Contract Hotfix
mode: Hotfix_Implementation_Gate
status: accepted
baseline_sha: c01a8e8ceb59db53ca2665a5fce046ee0cbdd84c
accepted_sha: 5951bf87d8d29f60024435840cd5198e64ea2e90
record_only: false
---

# Scope

This hotfix adapts the verified Historical Newspapers Ground Truth v1 TIF/PAGE-XML pairs into a
Zephyr-owned, deterministic, hash-only OCR case inventory. It preserves PAGE ordered and unordered
reading-order semantics, accounts for unreferenced auxiliary regions, and classifies the
acquisition-mode `scan` fact from accepted source provenance.

It does not update the OCR corpus authority or slice authority registries, assign
calibration/candidate/holdout membership, classify `degraded` or `clean`, run an OCR provider,
evaluate quality, access a sealed holdout, or authorize release promotion.

# Source Reality

The accepted acquisition input contains 50 full-resolution historical newspaper scan images and
50 paired PAGE-XML ground-truth files. The source is open and CC0-1.0, and the official record
explicitly describes the images as digitized historical newspaper scans.

The promoted source does not contain an accepted document/work identity or a native
train/validation/test split. PAGE-XML metadata contains page-local image identity and OCR/editing
metadata but no trustworthy publication, issue, work, or document grouping field. Page-level
random splitting would therefore risk putting related pages into different evaluation roles.

The source also does not contain an accepted independent clean/degraded condition annotation.
Provider OCR output, provider errors, and missing degraded labels are not valid condition
evidence.

# Policy

`benchmarks/registry/kernel_p_phase6_historical_newspapers_gt_adapter_classifier_policy.json`
freezes:

- the adapter, classifier, dataset, release, and gate identities;
- exact acquisition, file, pairing, receipt, and source-binding hashes;
- structured PAGE-XML region truth, reading-order, and hash-only persistence behavior;
- explicit inclusion of unreferenced regions without inventing a linear order;
- `scan` classification from source acquisition metadata;
- provider output and provider error exclusion;
- `degraded` as blocked pending independent condition evidence;
- role assignment as blocked pending trusted document-group identity;
- the prohibition on page-level random splitting;
- mandatory nonclaims.

The policy SHA256 is
`98d3c676f03be33d71d49e05dd9c2bf8dab2a47ab19c35e5d53797ee88cc2ceb`.

# Implementation

`zephyr_ingest.testing.kernel_p_phase6_historical_newspapers_gt_adapter_classifier`:

- revalidates the complete promoted acquisition before adaptation;
- loads the repository-pinned policy and source binding without public runtime injection;
- snapshots each control, TIF, and PAGE-XML file once and parses the same bytes that were hashed;
- binds all control snapshots to the frozen policy;
- verifies every selected TIF and PAGE-XML size and SHA256 from those snapshots;
- rejects unsafe pair ids, paths, XML DTD/entities, malformed XML, missing truth, image-reference
  drift, source mutation, and coordinated evidence resealing;
- recomputes the legacy Unicode serialization hash only as source-pairing evidence;
- builds benchmark ground-truth hashes from all TextRegions plus the structured PAGE ReadingOrder;
- sorts indexed ordered children by validated contiguous indexes and canonicalizes unordered
  children without inventing sequence;
- includes all 41 unreferenced auxiliary regions in structured truth and records only aggregate
  types/counts in evidence;
- persists no ground-truth text, image bytes, absolute paths, provider output, or provider errors;
- builds deterministic case ids and rank order from dataset/release/pair/input identity;
- emits `scan` as the only case slice;
- emits `degraded_classification=unclassified` and `evaluation_role=null` for every case;
- writes atomically outside the sealed acquisition root;
- reconstructs persisted evidence from source bytes during verification.

The CLI
`tools/kernel_p_phase6_historical_newspapers_gt_adapter_classifier.py` provides pinned `validate`,
`run`, `write`, and `verify` operations. It exposes no alternate policy path.

# HF01 Remediation

Independent review found that the initial adapter used PAGE XML serialization order as OCR truth,
accepted caller-supplied policy/binding objects, and reopened hashed files for parsing. That version
was blocked and was never accepted.

HF01 replaces serialization-order truth with a structured PAGE model, explicitly represents
ordered and unordered groups, preserves index semantics, retains every TextRegion including
unreferenced header/page-number/caption regions, closes public policy/binding injection, and uses
same-byte snapshots for adapter-controlled reads.

# HF02 Remediation

Independent HF01 source review confirmed the PAGE truth reconstruction but found that the parsed
source-binding object and the policy-bound source-binding hash still came from separate reads. It
also found that the new v2 wire schemas were exposed through v1-named adapter APIs, the single-read
test did not assert every control, and the real-data test did not freeze the reported evidence
hashes.

HF02:

- exposes the acquisition-owned strict source-binding bytes parser without changing the v1 source
  binding schema;
- snapshots the source binding once, binds that snapshot to policy, and parses those exact bytes;
- aligns the adapter policy type and load/run/write/verify API names with the v2 policy and manifest
  schemas;
- asserts the exact read set for the source binding, all four promoted controls, and every selected
  TIF/PAGE-XML case file;
- normalizes unavailable source paths into the adapter validation error contract; and
- freezes the real `case_set_sha256` and `manifest_sha256` in automated local-real proof.

# Real Runtime Evidence

The real verified source was read from:

`E:\Zephyr_Runtime\benchmarks\historical-newspapers-gt\1.0`

The real run produced:

| Fact | Result |
| --- | --- |
| verified source pairs | 50 |
| deterministic cases | 50 |
| `scan` positive cases | 50 |
| `degraded` positive cases | 0 |
| `degraded` unclassified cases | 50 |
| role-assigned cases | 0 |
| role-unassigned cases | 50 |
| ordered reading-order roots | 5 |
| unordered reading-order roots | 45 |
| TextRegions represented | 2458 |
| reading-order references | 2417 |
| unreferenced regions explicitly represented | 41 |
| unreferenced types | `caption=8`, `header=15`, `page-number=18` |
| case set SHA256 | `e5eace0986f9e85e62d4b8cf4e7f8071402ada0ebbb5078fb792876990e78150` |
| manifest SHA256 | `e1a730280bbdc7f60e9fcdec84ad89db0f82c6aac48e2844edf7518d9461f62b` |

Independent CLI write and source reconstruction produced identical hashes.

# Tests

Focused and adjacent tests prove:

- strict policy identity and policy-hash binding;
- provider-derived classification and page-random split rejection;
- deterministic structured-truth hash-only case construction;
- ordered-index normalization independent of XML serialization order;
- unordered child canonicalization without manufactured sequence;
- unreferenced-region inclusion and aggregate accounting;
- rejection of duplicate/invalid ordered indexes;
- absence of policy/binding injection in public runtime signatures;
- one-snapshot-per-control/case-file adapter reads;
- scan-only labels and absent evaluation roles;
- no ground-truth text, source-root path, provider output, or input bytes in evidence;
- atomic writer round-trip and acquisition-root contamination rejection;
- source mutation, manifest resealing, and coordinated control tamper rejection;
- real 50-page external source reconstruction;
- no regression in acquisition, OCR corpus authority, OCR slice authority, or CORD numeric
  classifier behavior.

Observed results:

- focused hermetic: `13 passed, 1 deselected`;
- real local runtime: `1 passed` under explicit `local-real` tier;
- independent CLI write/source reconstruction: pass with identical evidence hashes;
- adjacent acquisition/corpus/slice/CORD regression: `129 passed, 4 deselected`;
- Ruff check and format: pass;
- focused Pyright: zero errors;
- focused Mypy: pass;
- `make tidy`: pass (`918 files left unchanged`);
- `make check`: Ruff, Pyright, Mypy, and tool compilation pass; the pre-existing MIG01 inventory
  count drift remains (`expected 742, got 743`);
- `make test`: attempted with the uncommitted gate workspace and reached 78 percent before the
  seven-minute command timeout; full-suite completion is not claimed for HF02. The focused,
  adjacent, and real-data suites above completed independently;
- focused pre-commit hooks: pass.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| exact acquisition controls bound | PASS |
| all 50 TIF/PAGE-XML pairs adapted | PASS |
| deterministic hash-only case inventory | PASS |
| structured PAGE-XML truth hash reconstructed | PASS |
| ordered reading-order index semantics | PASS |
| unordered reading-order semantics preserved | PASS |
| all unreferenced TextRegions included | PASS |
| public policy/binding injection closed | PASS |
| adapter reads hash and parse the same snapshot | PASS |
| v2 wire contract and public API naming aligned | PASS |
| source-provenance `scan` classification | PASS |
| provider output excluded from classification | PASS |
| ground-truth text absent from persisted evidence | PASS |
| absolute source path absent from case evidence | PASS |
| source and evidence tamper rejected | PASS |
| acquisition root remains uncontaminated | PASS |
| `degraded` positive authority | BLOCKED |
| trusted document-group identity | BLOCKED |
| calibration/candidate/holdout role isolation | BLOCKED |
| scan release-slice authority | BLOCKED pending role isolation and reconciliation |
| corpus/slice authority registry unchanged | PASS |
| OCR provider quality claim | NOT_CLAIMED |
| mandatory slice coverage | NOT_CLAIMED |

# Maximum Claim

After independent source review, the maximum claim is:

```yaml
Historical_Newspapers_GT_adapter_classifier:
  status: source_defined_real_data_and_focused_test_proven
  scope:
    - 50 verified TIF/PAGE-XML pairs adapted to deterministic structured-truth hash-only cases
    - ordered/unordered PAGE reading-order semantics preserved
    - all TextRegions represented, including 41 unreferenced auxiliary regions
    - source-provenance scan classification for all verified pairs
    - provider-independent classification boundary
    - degraded and role assignment fail closed
  release_slice_authority:
    scan: blocked_pending_document_group_role_isolation_and_reconciliation
    degraded: blocked_pending_independent_condition_evidence
```

# Nonclaims

- `degraded` or `clean` authority
- English, Chinese, or mixed-language authority
- role membership authority
- scan release-slice authority
- mandatory slice coverage completion
- OCR provider quality or promotion
- sealed holdout evaluation
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Independent source review must verify the structured PAGE-XML truth reconstruction, ordered and
unordered semantics, auxiliary-region accounting, source-control snapshots, closed policy/binding
surface, case identity, public/evidence safety, provider independence, and the decision not to
manufacture page-level role splits.

After review, the route must obtain authoritative document/work grouping metadata or replace this
corpus for release-role authority. A separate independent image-condition annotation or frozen
pre-provider measurement gate is required before `degraded` can be classified. Only then may a
slice-authority reconciliation gate authorize `scan` or `degraded`.
