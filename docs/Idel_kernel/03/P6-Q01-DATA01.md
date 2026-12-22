---
goal_id: Kernel-P-Phase6-P6-Q01-DATA01
phase: Kernel-P-Phase6
name: OCR Release-Authority Corpus Surface And Split Isolation
mode: Implementation_Gate
status: accepted
baseline_sha: e708e8ee0c3096e30f61d7f54b150151ea83cf77
accepted_sha: 836749c6266ca986639e88dc304f2c768862c93d
record_only: false
---

# Scope

This gate defines the legal and technical corpus boundary that P6-Q01 must obey before a real OCR
provider is evaluated. It binds the accepted DATA01 identities, classifies which acquired corpora
can support OCR claims, freezes deterministic selection behavior, isolates calibration, candidate,
and holdout splits, and records the external Parquet adapter decision.

This gate does not read external corpus rows, run an OCR provider, expose holdout ground truth,
define provider-promotion thresholds, or establish OCR quality.

# Source Reality

DATA01 acquired four immutable corpus surfaces:

- CORD v2 contains receipt images and OCR/semantic truth in Parquet files and permits bounded
  attribution-preserving use under CC-BY-4.0.
- OmniDocBench is restricted to internal non-commercial research and its accepted DATA01 policy
  permits aggregate non-text metrics only.
- DocLayNet provides layout detection truth, not OCR transcription truth.
- PubTables-1M provides table detection and structure truth, not general OCR transcription truth.

The P6-Q01 route requires clean, degraded, scan, receipt, Chinese, English, numeric-dense, and
mixed-language slices. The accepted DATA01 inventory currently provides only a bounded CORD v2
receipt-domain candidate. CORD can carry a future numeric exact-match metric, but DATA01 does not
prove a separately classified `numeric_dense` release slice before the external adapter observes
and validates row-level evidence. It cannot support a complete OCR release-authority claim.

# Implementation

`benchmarks/registry/kernel_p_phase6_ocr_corpus_authority.json` freezes:

- all four DATA01 identities, revisions, file-manifest hashes, selections, licenses, and adapter
  versions;
- CORD v2 as the only bounded OCR release-authority candidate;
- OmniDocBench as restricted research reference only;
- DocLayNet and PubTables-1M as excluded from the OCR transcription metric domain;
- CORD `train -> calibration`, `validation -> candidate`, and `test -> holdout`;
- holdout ground-truth access as `sealed_release_only`;
- a ground-truth-independent SHA-256 ranking selector;
- the exact CORD receipt claim and intended receipt/numeric metric families;
- `receipt` as the only currently covered release-candidate slice;
- the missing clean, degraded, scan, Chinese, English, numeric-dense, and mixed-language release
  slices;
- an external PyArrow Parquet adapter decision with implementation still required.

`zephyr_ingest.testing.kernel_p_phase6_ocr_corpus_authority` provides a strict typed loader,
DATA01 identity reconciliation, deterministic case selection, and hash-only selection manifests.
Unknown keys, duplicate keys, links, oversized registries, corpus authority elevation, split-role
drift, selector drift, coverage elevation, unsafe case refs, duplicate cases, holdout use from a
development purpose, selector relabeling, and case reordering fail closed.

HF01 closes the independent source-review findings by revalidating supplied in-memory authority
objects against the checked-in closed policy, validating direct `OcrSelectedCaseV1` construction,
and recomputing every selected case's selector rank, case ID, split, revision, and allowed slices
before manifest construction. The manifest now binds the authority registry bytes, DATA01 registry,
CORD file manifest and revision, and canonical selector policy. A full payload validator rebuilds
the expected manifest and rejects header, case, hash, or seal tampering.

HF02 closes the remaining in-memory API boundaries found by the independent HF01 review. Candidate
inventories and selected cases are materialized exactly once into bounded immutable snapshots before
validation or serialization, so a lazy or changing sequence cannot replace values after validation.
JSON-facing validation accepts only plain builtin JSON containers and scalars, preventing Python
subclass equality behavior from overriding manifest comparison. Safe case refs now reject Windows
drive-relative paths, URI/colon forms, alternate data streams, and reserved Windows paths.

HF03 closes the item-level boundary findings from the independent HF02 review. Candidate and selected
case inputs must be exact authority dataclass instances with exact builtin tuple slice containers.
Each accepted item is reconstructed as a new validated base-dataclass snapshot before policy checks or
serialization. Manifest construction uses a module-owned canonical serializer rather than dispatching
the caller-visible `to_payload` method, so subclass hooks and changing tuple behavior cannot alter
payload fields after validation.

# Split And Holdout Policy

CORD v2 is partitioned by its immutable upstream splits:

| Source split | Evaluation role | Ground-truth access |
| --- | --- | --- |
| `train` | calibration | development visible |
| `validation` | candidate | evaluation visible |
| `test` | holdout | sealed release evaluation only |

The selector ranks immutable source case refs and input hashes. Ground-truth content and
ground-truth hashes do not influence selection rank. Selection manifests carry only references and
hashes, never ground-truth text or absolute external-runtime paths.

This API-level purpose boundary is not an operator authorization system. A later observed-runtime
gate must add the external adapter, runtime profile, and supervised holdout execution boundary
before holdout results can become release evidence.

# External Parquet Adapter Decision

CORD v2 remains in the external benchmark runtime plane. The frozen decision requires:

- adapter ID `p6-q01-cord-v2-parquet-ocr-v1`;
- Parquet reading through a separately locked external runtime profile using PyArrow;
- no dependency or lockfile change in this gate;
- no source-truth mutation;
- output limited to dataset/revision/split, safe source case ref, input and ground-truth hashes, and
  bounded slice IDs;
- runtime/library version binding when the adapter is implemented.

The adapter status is `required_not_implemented`. P6-Q01 provider execution remains blocked until a
separate gate implements and validates it against the promoted external CORD bytes.

# Tests

Focused tests prove:

- exact legal and metric-domain classification for all four DATA01 corpora;
- byte-level binding to the checked-in DATA01 registry and per-corpus identity binding;
- CORD split-role and holdout isolation;
- frozen external Parquet adapter decision;
- authority, claim, slice, selector, and DATA01 identity tamper rejection;
- order-independent deterministic selection without ground-truth-dependent ranking;
- unsafe refs, duplicate cases, role mixing, selector relabeling, and ordering tamper rejection;
- supplied in-memory authority elevation and direct selected-case forgery rejection;
- single-snapshot handling for lazy or changing candidate/selected-case sequences;
- exact authority dataclass and builtin tuple enforcement for candidate and selected-case items;
- canonical base-item reconstruction and non-dispatching manifest serialization;
- non-plain JSON container and scalar rejection at validation boundaries;
- drive-relative, URI, alternate-data-stream, and reserved-path case-ref rejection;
- self-bound hash-only manifests without ground-truth text or absolute runtime paths;
- full manifest validation and header/case/seal tamper rejection;
- explicit incomplete mandatory-slice coverage.

# Acceptance Boundary

The maximum claim after review is:

```yaml
P6_Q01_DATA01:
  status: corpus_authority_contract_and_split_isolation_source_defined_and_focused_test_proven
  bounded_authority_candidate:
    dataset: cord-v2
    domain: pinned_receipt_ocr_only
    intended_metric_family_without_slice_proof: numeric_exact_match
  release_readiness: blocked
```

This gate must not be accepted as P6-Q01 OCR quality completion.

# Nonclaims

- OCR provider quality
- OCR release authority ready
- general receipt OCR quality
- clean/degraded/scan/Chinese/English/numeric-dense/mixed-language coverage
- external Parquet adapter implementation
- PaddleOCR or MinerU observed runtime
- calibration completion
- holdout evaluation
- OCR metric registry completion
- frozen provider-promotion thresholds
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

The next gate is `Kernel-P-Phase6-P6-Q01-ADAPTER01`: implement the locked external CORD v2 Parquet
adapter, bind its runtime/dependency profile and source bytes, produce deterministic hash-only case
manifests, and prove that development execution cannot access the test holdout.

The missing clean, degraded, scan, Chinese, English, numeric-dense, and mixed-language authority
slices require adapter evidence or a separate legal corpus expansion gate before P6-Q01 can freeze
complete OCR promotion thresholds.
