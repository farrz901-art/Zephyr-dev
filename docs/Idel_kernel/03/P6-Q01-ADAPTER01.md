---
goal_id: Kernel-P-Phase6-P6-Q01-ADAPTER01
phase: Kernel-P-Phase6
name: Locked External CORD v2 Parquet OCR Adapter
mode: Implementation_Gate
status: accepted
baseline_sha: b1d9407356c15f3e467ae3801b6c3597f1ee56dd
accepted_sha: 1661d265297d65064e5df608766cc9da81368ceb
record_only: false
---

# Scope

This gate implements the external CORD v2 Parquet adapter frozen by accepted P6-Q01-DATA01. It
binds a dedicated CPython/PyArrow runtime profile, observes the pinned CORD schema, derives
deterministic hash-only OCR case candidates from the development splits, and feeds those candidates
through the accepted P6-Q01 selector and selection-manifest contracts.

This gate does not execute an OCR provider, evaluate the CORD test holdout, classify broader OCR
slices, define provider-promotion thresholds, or establish OCR quality.

# Source Reality

The accepted DATA01 CORD control plane resolves six pinned Parquet files at revision
`7f0115a4b758a71d6473b8d085751692da2fef98`. The real external schema is:

- `image: struct<bytes: binary, path: string>` with nullable `path`;
- `ground_truth: string`;
- OCR line truth under `valid_line[].words[].text`.

The development inventory contains four train files with 200 rows each and one validation file
with 100 rows. The test file remains outside the development worker request and was not opened by
the observed ADAPTER01 development runs.

# Locked Runtime Profile

`benchmarks/registry/kernel_p_phase6_cord_v2_adapter_runtime_profile.json` freezes:

- profile `p6-q01-cord-v2-pyarrow25-py312-v3`;
- CPython `3.12.6`, its executable, `pyvenv.cfg`, and a dedicated 50-file Python-home closure;
- a deterministic `python312.zip`, Python DLLs, and extension DLLs whose complete single-link
  inventory is sealed by SHA-256 and cannot fall back to the machine-wide standard library;
- PyArrow `25.0.0`, its Windows CPython 3.12 wheel SHA-256, and installed `RECORD` SHA-256;
- an exact one-distribution runtime inventory and full verification of every file listed by the
  wheel `RECORD`;
- isolated `python -I -S -B` invocation so ambient site customization and bytecode caches are not
  loaded or created;
- pre-import verification of the Python/pyvenv identities, the exact PyArrow `RECORD`, every
  registered distribution file, single-link ownership, and the complete site-packages file closure;
- worker source path and SHA-256, held under the same read-only execution lease as the runtime;
- fixed-local-volume-only input/runtime/work paths, including Windows drive-type classification,
  plus an installed and behaviorally self-tested Python audit hook that denies Python `socket.*`
  events before PyArrow import.

The environment lives in the external runtime plane. No workspace dependency declaration or
`uv.lock` entry changed. This gate does not claim an OS-level network namespace or firewall; its
network boundary is the locked Python worker and audit-hook surface.

# Implementation

The repository control plane:

- validates the profile and checked-in worker against code-approved identities;
- validates the DATA01 file and acquisition manifests without opening holdout Parquet data;
- builds an operation-specific worker request;
- passes only train and validation files for `development_inventory`;
- rejects every `release_holdout_inventory` request because no sealed holdout authorization root
  is accepted by ADAPTER01;
- launches the external worker with bounded stdin, stdout, stderr, timeout, and a sanitized
  offline environment;
- holds no-share-write/no-share-delete Windows handles for the worker and every runtime bundle file,
  validates the exact count/content closure under that lease, and rejects a changed file inventory
  before accepting worker output;
- validates exact runtime facts, source file observations, row counts, candidate shape, candidate
  ordering, and candidate-set SHA-256;
- routes train candidates to calibration and validation candidates to candidate selection;
- emits a deterministic hash-only adapter manifest;
- revalidates persisted manifests structurally and then reruns the current locked worker against the
  bound Parquet bytes; the complete reconstructed manifest must match before persisted evidence is
  accepted.

The external worker:

- revalidates Python, PyArrow, distribution, and source-file identities;
- reads each selected file through one bounded file handle;
- validates the exact Parquet schema;
- hashes image bytes without persisting them;
- canonicalizes OCR truth by preserving stored `valid_line` and `words` order, joining words with
  one space and lines with one newline;
- emits only dataset/revision/split, safe file-local row ref, input hash, truth hash, and the
  bounded `receipt` slice;
- never emits image bytes, image paths, OCR text, semantic ground truth, or absolute corpus paths.

# Authority Migration

The OCR corpus authority registry advances to revision `4` and binds the implemented external
profile and worker. Its status remains
`blocked_pending_slice_coverage_and_provider_evaluation`.

The stale `parquet_adapter_implemented_not_claimed` boundary is replaced by
`adapter_quality_not_claimed`. Holdout, mandatory slice coverage, OCR provider quality, frozen
thresholds, production readiness, and Phase6 completion remain explicit nonclaims.

# Observed Development Evidence

The real external adapter was run twice against the same pinned train and validation files. Both
runs produced identical in-memory manifests.

| Evidence | Observed value |
| --- | --- |
| Candidate count | `900` |
| Train rows | `800` |
| Validation rows | `100` |
| Candidate set SHA-256 | `83f0409308abedc02a574777e4fef8a44706802df6c467b4813c57d4e3aadda1` |
| Adapter manifest SHA-256 | `c92a7e4b0b40434c2fd4af967d8cdc2975f3d4e5a60e860da716d7ef5d099adf` |
| Runtime profile SHA-256 | `44ed9499337b8e8f23e7f71c34abe16c1b14cc56e3ca1c10430f2acf433cabcc` |
| Worker source SHA-256 | `7fa3585f1b7defeddab90561388a667fbab3af2e22b5e68699fa8c1452bfec0c` |
| Runtime bundle closure | `827` files, `cb262c0d94036465acd831cc7ccd2dde67913106978d8474676534ecba720007` |
| Python-home closure | `50` files, `4527db4e1a2f1b99857cedbb0c4b42fa0e64f1f01d2fbc53b4f4986a765b8ce7` |
| Calibration selection | `100` cases, `9094d4842be3915f882d1b7091845958cf20898e34b4688c64d3ae3747946fd8` |
| Candidate selection | `100` cases, `0686e5cb96d468bb68a0bca75091f14a632926b2ed0aee13fe473965b9ad2a20` |
| Test holdout accessed | `false` |
| Image bytes persisted | `false` |
| Ground-truth text persisted | `false` |

The hash-only manifest is retained in the external benchmark evidence plane. The repository does
not contain CORD images, OCR text, or external absolute paths.

# Tests

Focused tests prove:

- exact runtime profile and authority-registry migration binding;
- dependency, profile, worker, control-manifest, and worker-result tamper rejection;
- no network-client import surface in the isolated worker;
- development requests exclude the test split and reject holdout authorization;
- holdout operation is unconditionally unavailable in ADAPTER01;
- hash-only public-safe evidence and selection-manifest validation;
- a resealed, unselected candidate mutation is rejected by locked-worker reconstruction;
- external dependencies are unavailable until the standard-library runtime bootstrap succeeds;
- runtime-home and site-packages contamination are rejected before adapter import, and a clean
  runtime recovers after the injected files are removed;
- UNC/device, mapped-network, removable, unknown, and other non-fixed-volume input/runtime paths are
  rejected;
- the Windows read lease allows concurrent reads, rejects overwrite/delete/replace of every existing
  runtime or worker file, and detects a changed runtime file inventory;
- the socket-denial audit hook is installed and behaviorally self-tested on every worker start;
- deterministic repeated control-plane output;
- a real external train/validation double run with 900 candidates.

# HF01 Trust-Boundary Repair

Independent source review at `c101fc861271f16504eb8434de250363692df6e8` found that the external
PyArrow package was imported before its `RECORD` verification and that a persisted manifest could
be changed and self-resealed without returning to the Parquet source.

HF01 moves runtime verification ahead of `sys.path` injection and external imports, rejects
unregistered or multiply linked runtime files, disables bytecode caches, and makes persisted
validation reconstruct the complete evidence payload with the current locked worker. Historical
runtime cache files were moved to the external quarantine plane; source corpus bytes were not
modified.

# HF02 Base-Runtime And Network-Boundary Repair

Independent HF01 source review at `b9c7ac1706b3c25e77f6e881f09e106a4daf96be` found that the
PyArrow closure was sealed but CPython could still resolve its standard library and DLLs from the
machine-wide `E:\python` installation. It also found that the declared network policy rejected
network client imports but did not behaviorally deny socket creation, and that runtime
contamination coverage was primarily static.

HF02 moves the worker to a dedicated external Python home, seals and verifies its complete
single-link file inventory before and after worker execution, requires `pyvenv.cfg` and
`sys.base_prefix` to resolve to that home, and rejects UNC/device roots. The worker installs a
Python audit hook before external imports and proves the hook rejects socket creation on every
launch. Real local-runtime tests now inject an unregistered Python-home file and an unregistered
PyArrow file, prove rejection before adapter import, remove the probes, and prove recovery.

The new canonical evidence is retained at
`benchmarks/evidence/p6-q01-adapter01/hf02-development.json` in the external benchmark plane. It
was rebuilt with the locked worker and matched byte-derived evidence. The source corpus and CORD
test holdout were not modified or opened.

# HF03 Atomic Launch And Fixed-Volume Repair

Independent HF02 source review at `46d55211bd3d3c1588a93db9724004d27e902962` found that the
control process verified mutable worker/runtime paths before `Popen` without retaining a write
exclusion through worker startup. It also found that lexical UNC/device rejection did not classify
mapped network drives, while runtime facts asserted `local_filesystem_only`.

HF03 introduces runtime profile v3 and authority revision 4. The control process acquires Windows
read handles that deny write and delete sharing for the checked-in worker and every file in the
dedicated adapter runtime bundle. It validates the profile-pinned 827-file content closure after
acquiring those handles, repeats worker/profile/Python-home verification while they are held,
retains them through process completion, and rejects any persistent file-set change before
accepting output. The worker independently recomputes the same bundle closure and behaviorally
verifies that its own source, the interpreter closure, and every PyArrow distribution file cannot be
opened for writing before PyArrow import.

All corpus, runtime, worker, and work paths are now classified with Windows `GetDriveTypeW`; only
fixed local volumes are accepted. UNC/device paths, mapped network drives, removable media, and
unclassifiable volume types fail closed.

The real v3 worker completed two identical 900-candidate development runs. Controlled Python-home
and PyArrow contamination still failed closed and recovered after cleanup. Canonical HF03 evidence
is retained at `benchmarks/evidence/p6-q01-adapter01/hf03-development.json` in the external
benchmark plane and was rebuilt successfully from the pinned Parquet bytes.

HF03 does not claim filesystem ACL ownership, hostile same-user process isolation, an OS-level
network namespace/firewall, or operating-system immutability. The accepted boundary is a
fixed-local-volume worker/runtime identity with a behaviorally verified execution-time read lease,
post-run file-set validation, Python socket audit denial, and read-time evidence reconstruction.

# Acceptance Boundary

The maximum claim after independent review is:

```yaml
P6_Q01_ADAPTER01:
  status: locked_external_cord_v2_parquet_adapter_source_defined_and_real_development_run_proven
  development_inventory:
    train_rows: 800
    validation_rows: 100
    deterministic_hash_only_candidates: 900
  holdout:
    accessed: false
    operation_status: not_authorized_by_ADAPTER01
  OCR_quality: not_claimed
  release_readiness: blocked
```

# Nonclaims

- OCR provider quality
- general receipt OCR quality
- PaddleOCR or MinerU promotion
- CORD test holdout evaluation
- clean, degraded, scan, Chinese, English, numeric-dense, or mixed-language coverage
- complete mandatory OCR slice authority
- provider-promotion threshold completion
- hostile same-user process isolation or OS-level filesystem immutability
- production readiness
- Kernel-P-Phase6 completion

# Next Boundary

Independent source review must verify the runtime trust chain, Parquet canonicalization, holdout
isolation, hash-only evidence plane, authority migration, and real repeated-run result. After that,
P6-Q01 still requires provider execution, corpus/slice authority completion, metric/threshold
closure, and a separately authorized sealed holdout gate before OCR promotion can be considered.
