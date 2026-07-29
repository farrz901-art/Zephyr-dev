---
goal_id: Kernel-P-Phase6-P6-Q01-PROVIDER01
phase: Kernel-P-Phase6
name: PP-OCRv5 Development Provider Observed Baseline
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: 4f49e949e26e376e7ed54e79ccc8e016a7ab197b
accepted_sha: pending_review
record_only: false
---

# Scope

This gate executes the accepted local PaddleOCR PP-OCRv5 provider against bounded CORD v2
development selections produced by accepted P6-Q01-ADAPTER01. It establishes a source-bound,
metrics-only observed-runtime report for one calibration case from `train` and one candidate case
from `validation`, with three provider invocations per case.

This gate does not evaluate the CORD `test` holdout, freeze acceptance thresholds, promote an OCR
provider, establish receipt OCR quality, complete mandatory OCR slice authority, or complete
P6-Q01.

# Implementation

The repository control plane adds:

- a fixed-path CORD materializer that reuses the accepted locked PyArrow worker bootstrap without
  widening `sys.path`;
- bounded private materialization of selected image bytes and canonical ground truth under the
  external work plane;
- execution of the accepted P5 PP-OCRv5 candidate with approved server detection and recognition
  model identities;
- three observations per selected case with explicit `processed`, `empty`, `timeout`, and `failed`
  outcomes;
- CER, WER, numeric exact-token, and numeric sequence metrics over every evaluated repeat rather
  than an arbitrary first repeat;
- explicit failure, timeout, empty-output, and provider-execution rates so aggregate results cannot
  hide provider failures;
- a closed, sealed report containing hashes, counts, metrics, statuses, versions, and nonclaims,
  but no image bytes, OCR text, ground-truth text, or absolute runtime paths;
- removal of all private materializer output before the report is returned;
- cross-field revalidation that recomputes repeat determinism, aggregate metrics, and execution
  status even when a modified report is resealed.

The materializer and accepted adapter worker execute from source-bound files under the locked
external CPython/PyArrow runtime. The PP-OCRv5 provider executes offline with PaddleOCR `3.5.0`,
PaddlePaddle `3.3.1`, and the approved `PP-OCRv5_server_det` and
`PP-OCRv5_server_rec` model trees. No dependency or lockfile changed.

# Historical Pre-HF01 Real Observed Runtime

The following v1 report was generated before the HF01 trust-boundary repair. It remains useful as
a historical diagnostic, but HF01 intentionally invalidates it as current-source evidence because
the old schema did not reconstruct source, adapter, model, case, and metric facts.

The final development run used one calibration case and one candidate case, with three repeats per
case and a 120-second per-invocation timeout. The sealed report SHA-256 is
`80b463ac8e05f0f5b63f47bfb9861440daa27df54efec00fb2e50eb8dbe6e792`.

Observed aggregate:

| Fact | Value |
| --- | ---: |
| selected cases | 2 |
| provider invocations | 6 |
| evaluated cases | 1 |
| processed cases | 1 |
| successful provider invocations | 1 / 6 |
| timeout invocations | 5 / 6 |
| failed invocations | 0 / 6 |
| empty invocations | 0 / 6 |
| repeat-deterministic cases | 1 / 2 |
| CER over evaluated repeats | 0.373737373737 |
| WER over evaluated repeats | 0.666666666667 |
| numeric exact-token rate | 0.777777777778 |
| numeric sequence exact-case rate | 0.0 |

The calibration case produced one processed result and two timeouts. The candidate case timed out
on all three invocations. The report therefore correctly records
`execution_status: observed_runtime_failed`,
`quality_gate_status: metrics_only_no_acceptance_threshold`, and
`release_readiness: blocked`.

These results are not accepted OCR quality. They expose a material CPU-runtime/timeout and
repeatability problem that must be resolved before threshold or provider-promotion work.

# HF01 Reconstructive Evidence Repair

Independent source review at `c5896f3a2f716bd7568bed7c3bd9ce50a3e0dbdf` proved that the v1
structural validator accepted coherently modified source, adapter, model, case, and metric facts
after the caller recomputed the report seal. The seal established JSON self-consistency, not
current-source observed-runtime authenticity.

HF01 advances the report to
`kernel_p_phase6_q01_provider_observed_baseline_v2` and closes that gap:

- every direct provider, adapter, corpus-authority, metric, and worker source dependency is included
  in the source closure and compared with the current checkout during structural validation;
- the approved model manifest and tree identities are validated before provider execution and stay
  present even when every invocation fails or times out;
- the effective timeout is persisted;
- per-repeat wall-clock latency is removed because it cannot be reproduced exactly and is not
  authoritative in this development baseline;
- persisted-report revalidation reruns the complete locked adapter/materializer/provider protocol
  with the recorded case-role counts, repetition count, and timeout, then requires complete stable
  report equality;
- coherent adapter/model/case/metric changes that retain valid shapes and recompute the report seal
  are rejected by locked-protocol reconstruction;
- structural validation remains explicitly distinct from external supervisor attestation and
  provider quality authority.

# HF01 Real Observed Runtime

HF01 ran the v2 protocol twice against the same accepted external CORD v2, PyArrow runtime, and
approved PP-OCRv5 model assets. The first run persisted a metrics-only report in the external
benchmark evidence plane; the second run was the reconstructive validator. Both produced the same
report seal:

`6e43af914586e0e702b0052c724bca489843a3cecc862abb5415c434166036e0`.

The persisted pretty-printed evidence file SHA-256 is
`d78d3bcdbaedf695030e35610020ec12299367be7275d233179a9f8b8a730067`.

| Fact | HF01 observed value |
| --- | ---: |
| selected cases | 2 |
| provider invocations per run | 6 |
| reconstructive runs | 1 |
| evaluated cases | 0 |
| processed invocations | 0 / 6 |
| timeout invocations | 6 / 6 |
| failed invocations | 0 / 6 |
| empty invocations | 0 / 6 |
| reconstructed report equality | PASS |
| current-source closure | PASS |
| model manifest retained on all-timeout result | PASS |
| execution status | `observed_runtime_failed` |
| release readiness | `blocked` |

This is valid current-source failure evidence, not an OCR quality baseline. No CER, WER, or numeric
quality metric exists for the HF01 run because no invocation produced an evaluable output. The
existing provider CPU runtime/timeout problem is now a separate blocking repair and is not hidden by
HF01.

# Evidence Boundaries

- CORD `train` is calibration-only.
- CORD `validation` is candidate-development-only.
- CORD `test` was not requested, materialized, or evaluated.
- Public report fields contain only stable identifiers, hashes, metrics, counts, statuses, versions,
  and nonclaims.
- Image bytes, OCR text, and canonical ground-truth text exist only in the bounded temporary
  materializer plane and are removed after execution.
- Absolute corpus, model, runtime, work, and temporary paths are absent from the report.
- Provider errors and timeouts cannot be converted to success metrics.
- Empty predictions, when present, remain evaluated predictions for CER/WER and are also counted as
  explicit empty-output failures.

# Tests

Focused source tests prove:

- metrics-only, text-free, and path-free report behavior;
- empty output and provider failure do not become false success;
- resealed aggregate, status, determinism, metric, provider identity, and source-binding tampering
  fail closed;
- atomic report persistence refuses overwrite;
- the materializer is source-bound, has no network imports, and does not widen `sys.path`;
- the real external CORD and PP-OCRv5 integration executes the six-observation development protocol.
- all ten direct current-source bindings reject report-only resealing;
- persisted reconstruction rejects coherently resealed adapter, model, case-content, and metric
  changes, including metric changes that retain the original prediction hash;
- a deterministic persisted report is reproduced exactly by complete protocol re-execution;
- the model manifest remains bound even when no invocation succeeds.

The HF01 PROVIDER01 unit suite passed with `27 passed, 1 deselected`. The separately enabled real
integration executed all six invocations and correctly failed its minimum evaluated-case assertion
because all six timed out. A separate complete reconstructive invocation then reproduced the sealed
all-timeout report exactly. This preserves the distinction between evidence authenticity and
provider usability.

Focused HF01 authority, adapter, corpus, P5 OCR benchmark, ingest provider, and UNS PaddleOCR
regressions passed with `125 passed, 2 skipped, 2 deselected`. Ruff, focused Pyright, and focused
mypy passed.

# Check Outcomes

`make tidy` completed without modifying any tracked package file. `make check` passed package
formatting, Ruff, full Pyright, full mypy over 909 source files, and tool compilation. Its final
MIG01 inventory check remains blocked by the pre-existing dirty Phase6 master-plan record, whose
legacy-reference content hash differs from the accepted inventory; PROVIDER01 adds no `p6k` or
`P4.5` inventory entry.

A serial full core run reached approximately 78 percent under a 20-minute command limit before
timing out. Focused failure triage produced `4 failed, 332 passed, 2 skipped, 1 deselected`: one
pre-existing CI workflow-count guard expects five lean-install jobs while current CI contains six,
and three MIG01 failures have the same dirty master-plan hash cause. All PROVIDER01 tests in that
triage passed. These repository-state failures are not changed or hidden by this gate.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| accepted CORD adapter reused | PASS |
| real PP-OCRv5 runtime invoked | PASS |
| approved provider/model/runtime identity recorded | PASS |
| calibration and candidate development roles separated | PASS |
| three repeats per selected case | PASS |
| test holdout not accessed | PASS |
| input and ground-truth hashes bound | PASS |
| CER/WER/numeric metrics emitted for evaluated repeats | PASS |
| timeout/failure/empty outcomes exposed | PASS |
| aggregate-only masking rejected | PASS |
| every direct current-source binding checked | PASS |
| resealed cross-field tampering rejected by reconstruction | PASS |
| persisted report fully reconstructed with real runtime | PASS |
| private image/OCR/ground-truth material absent from report | PASS |
| private materializer output removed | PASS |
| current v2 run produced evaluable OCR metrics | FAIL |
| provider execution fully successful | FAIL |
| repeat determinism fully proven | FAIL |
| provider quality accepted | NOT_CLAIMED |
| promotion thresholds frozen | NOT_CLAIMED |
| release readiness | BLOCKED |

# Nonclaims

- complete mandatory OCR slice authority
- CORD test holdout evaluation
- PP-OCRv5 quality acceptance or default-provider promotion
- MinerU comparison
- clean, degraded, scan, Chinese, English, numeric-dense, or mixed-language quality
- exact-line, exact-page, detection, bbox, memory, or throughput authority
- frozen provider-promotion thresholds
- external supervisor attestation
- latency authority
- production readiness
- P6-Q01 completion
- Kernel-P-Phase6 completion

# Next Boundary

Independent HF01 source review must verify current-source closure, pre-execution model binding,
reconstructive equality, coherent reseal rejection, and the distinction between valid failure
evidence and accepted quality. After review, P6-Q01 still requires targeted provider
runtime/performance repair that produces evaluable deterministic outputs, complete mandatory slice
authority, threshold definition on development roles, and a separately authorized sealed holdout
evaluation before provider promotion can be considered.
