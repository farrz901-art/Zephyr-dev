---
goal_id: Kernel-P-Phase6-P6-Q01-CLOUD-LINUX-RUNTIME01
phase: Kernel-P-Phase6
name: Q01 Cloud Linux Runtime
mode: Implementation_Gate
status: accepted
baseline_sha: 81f7690e763ab8d211fb79e32b50b3cc54ba3b7c
accepted_sha: 2145406d5c442f1cb3b454c552d41065f57c6fbd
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

The gate is accepted from two independent fresh Kaggle CPU sessions at repository revision
`2145406d5c442f1cb3b454c552d41065f57c6fbd`. Both sessions used CORD revision
`7f0115a4b758a71d6473b8d085751692da2fef98`, produced six successful observations from two frozen
cases and three repetitions, did not access the test holdout, and kept benchmark network access
disabled. Both returned five-file closures pass the repository cloud-output verifier.

The repository reproduction-comparison contract classifies the returned provider reports as
`controls_match_observations_drifted`: `control_plane_match` is `true` and `observation_match` is
`false`. The drift is bounded to the calibration case's raw provider-output hash. Its normalized
prediction hash, block count, CER/WER/numeric metrics, and all three in-session repetitions remain
stable; the candidate case is observation-identical. The cloud asset identity differs only in the
fresh-acquisition verification hash, while corpus revision, file manifest, selected-case identity,
input/ground-truth hashes, approved model trees, and Linux runtime identity remain aligned.

This supports bounded control-plane, normalized-semantic, and metric reproduction. It does not
support cross-session raw-output byte determinism, cross-platform equality, OCR quality promotion,
or production readiness. No third Kaggle run is required by the accepted contract.

# Returned Evidence And Reproduction

| Evidence | SHA-256 / result |
| --- | --- |
| Run 1 ZIP | `d1143bc9398495459ed5ee15d44930efe1efd99192a8df1c62960d887506a35e` |
| Run 1 execution receipt | `703c2b4a7bd0cc7b4a8746dbab06db70fe34bfcaebad6dfeab8aa57e85c37543` |
| Run 2 ZIP | `a3c0f8f50045dad27222c47e55031f78747bd1d8035edcd1e32fa87827315243` |
| Run 2 execution receipt | `2e86e62d1b67fa6982cde077b85a19eeceeca83a70baa00e029760dff3b35770` |
| Comparison artifact | `benchmarks/registry/kernel_p_phase6_q01_cloud_linux_reproduction_comparison.json` |
| Comparison artifact file SHA-256 | `2063ef8df611056e9acbc56140616117562f6dd03fbc9addfb95b1735b5df497` |
| Comparison closure SHA-256 | `caa1c05ee0164b931f5f8dbf574ad0136677787d176329cb1b43e1538493f995` |
| Comparison status | `controls_match_observations_drifted` |

The two returned ZIP files remain operator-returned runtime inputs and are not promoted to
repository control-plane artifacts. The checked-in comparison artifact contains the validated,
path-free provider reports required to reproduce the formal classification.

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
| Two fresh Kaggle Linux CPU executions | PASS |
| Both returned cloud reports locally revalidated | PASS |
| Control-plane reproduction | PASS |
| Normalized semantic and metric reproduction | PASS |
| Cross-session raw-output byte determinism | NOT_CLAIMED |
| Cross-platform reproduction | NOT_CLAIMED |
| OCR provider quality or threshold promotion | NOT_CLAIMED |

# Nonclaims

- GPU execution is not claimed; the accepted PP-OCRv5 profile remains CPU-only.
- Test-holdout evaluation is not performed.
- Cross-platform metric equality is not claimed.
- Cross-session raw provider-output byte determinism is not claimed.
- OCR provider quality and thresholds are not accepted by this gate.
- Kernel-P-Phase6 completion and production readiness are not claimed.

# Next Boundary

Continue the four remaining OCR slice Hugging Face source-selection gates for Chinese, English,
numeric-dense, and mixed-language authority. This accepted cloud runtime gate does not itself
promote any slice, threshold, OCR-quality, Phase6-completion, or production-readiness claim.
