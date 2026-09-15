---
goal_id: Kernel-P-Phase6-P6-Q01-CLOUD-LINUX-RUNTIME01
phase: Kernel-P-Phase6
name: Q01 Cloud Linux Runtime
mode: Implementation_Gate
status: implemented_pending_external_execution
baseline_sha: 81f7690e763ab8d211fb79e32b50b3cc54ba3b7c
accepted_sha: pending_external_execution_and_review
record_only: false
---

# Scope

This gate implements the Linux execution and returned-evidence boundary required by the accepted
Q01 cloud runtime profile. It targets a bounded CORD v2 calibration/candidate PP-OCRv5 metrics lane
on Kaggle or Hugging Face Linux amd64 compute. It does not move repository truth, credentials,
holdout labels, acceptance decisions, or large assets into the source repository.

# Implementation

- The Linux runtime policy binds CPython 3.12, PyArrow 25.0.0, PaddleOCR 3.5.0, PaddlePaddle 3.3.1,
  the accepted CPU-only offline PP-OCRv5 profile, current source hashes, and fixed returned files.
- Runtime evidence seals an operator-supplied platform image digest and records that source
  explicitly. It directly observes the Python executable hash, exact distribution versions, and
  each distribution RECORD hash. The executing Python must live under the configured external
  adapter runtime root.
- Asset evidence revalidates the complete DATA01 CORD acquisition, the frozen calibration and
  candidate membership, selected source-file hashes, and the approved PP-OCRv5 model trees.
- A Linux-only isolated CORD worker installs a Python network audit hook before importing PyArrow,
  reads only the frozen train/validation rows, validates their input and ground-truth hashes, and
  never accesses the test holdout.
- The cloud runner executes the accepted P6-Q01 CER/WER/numeric metrics protocol with at least
  three observations per case, removes private image/ground-truth material, and writes only sealed,
  path-free evidence.
- Local verification rejects source drift, unexpected files, altered runtime/assets/provider
  evidence, output hash drift, holdout access, network access, and absolute-path leakage.
- The inherited `cloud_runtime_readiness.json` remains the accepted parent profile's pre-execution
  blocked snapshot. It is not rewritten into success; the Linux execution status is carried only
  by the separately sealed execution receipt after runtime and asset validation.

# Operator Configuration

`benchmarks/cloud/p6_q01_cloud_operator.env.example` defines Kaggle-oriented root examples,
platform/image identity fields, and preparation-plane secret names. Real tokens and account state
remain in the platform secret store. Preparation may use operator-authorized network access;
benchmark execution requires `ZEPHYR_CLOUD_BENCHMARK_NETWORK=disabled` and pre-mounted assets.

When an upstream corpus already exists as a Hugging Face community Dataset, the Q workstream now
prefers its original pinned Dataset repository rather than an unnecessary intermediate mirror.
Any required offline materialization must retain upstream identity, provenance, terms, and hashes.

# Current Execution Status

The repository implementation and portable negative/contract tests can be validated on Windows,
but this host has neither an available Linux container engine nor an authorized logged-in Kaggle or
Hugging Face execution session. Therefore no Linux provider observation or returned cloud report is
claimed by this implementation commit. The gate remains pending until an operator performs at
least one clean cloud run and returns the fixed output directory for local revalidation; independent
review must decide whether a second fresh cloud run is required for cross-run reproduction.

# Cloud Commands

After cloning a pushed clean `master` revision, provisioning a Python 3.12 environment under
`ZEPHYR_CLOUD_ADAPTER_RUNTIME_ROOT`, and mounting the pinned corpus/model assets:

```bash
python tools/kernel_p_phase6_q01_cloud_linux_runtime.py run \
  --repetitions 3 \
  --timeout-ms 120000
```

After returning the output directory to a clean checkout:

```bash
python tools/kernel_p_phase6_q01_cloud_linux_runtime.py verify \
  --output-root /absolute/path/to/returned/output
```

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| Original Hugging Face Dataset preferred when already available | IMPLEMENTED |
| Linux CPython/PyArrow/Paddle identity contract | IMPLEMENTED |
| CORD DATA01 acquisition and selected membership revalidated | IMPLEMENTED |
| Approved PP-OCRv5 model trees revalidated | IMPLEMENTED |
| Benchmark-time network disabled | IMPLEMENTED |
| Existing CER/WER/numeric metrics protocol reused | IMPLEMENTED |
| Returned evidence path-free, sealed, and locally revalidatable | IMPLEMENTED |
| Real Kaggle/Hugging Face Linux execution | PENDING |
| Returned cloud report locally revalidated | PENDING |
| Cross-run or cross-platform reproduction | NOT_CLAIMED |
| OCR provider quality or threshold promotion | NOT_CLAIMED |

# Nonclaims

- GPU execution is not claimed; the accepted PP-OCRv5 profile remains CPU-only.
- Test-holdout evaluation is not performed.
- Cross-platform metric equality is not claimed.
- OCR provider quality and thresholds are not accepted by this gate.
- Kernel-P-Phase6 completion and production readiness are not claimed.

# Next Boundary

Run this gate from a pushed clean commit in the authorized Kaggle or Hugging Face Linux environment,
return all five fixed evidence files, execute local revalidation, and perform one independent source
and evidence review before changing this record to `accepted`.
