---
goal_id: Kernel-P-Phase6-P6-Q01-CLOUD-RUNTIME-PROFILE01
phase: Kernel-P-Phase6
name: Q01 Cloud Runtime Profile
mode: Implementation_Gate
status: implemented_pending_review
baseline_sha: c43a25abdab5fbda160bdf6f1e257dd8ef7ecd89
accepted_sha: pending_review
record_only: false
---

# Scope

This gate establishes a closed execution profile for moving bounded Q01 work to externally mounted
Kaggle or Hugging Face Linux compute without moving the Zephyr source-of-truth repository or
embedding a cloud SDK/downloader in the benchmark runtime. It binds the current CORD v2 provider
baseline sources, requires a pinned clean `master` checkout, requires pre-staged corpus/model/runtime
mounts, disables network activity during benchmark execution, and emits path-free readiness evidence.

# Source Reality And Decision

The accepted CORD materializer runtime is not portable to the selected Linux cloud planes. Its
closed profile binds a Windows CPython executable, a `win_amd64` PyArrow wheel, and
`Scripts/python.exe`. The current PP-OCRv5 provider package has Linux wheels in the lock state, but
that does not establish the missing Linux CORD adapter runtime identity or cross-platform benchmark
reproduction.

The profile therefore reports
`blocked_pending_linux_adapter_runtime_identity`. It does not execute the provider or translate a
Windows-only evidence chain into a false Linux success claim.

# Implementation

- `kernel_p_phase6_q01_cloud_runtime_profile.json` freezes allowed Linux platforms, mounted-asset
  policy, fixed output names, source hashes, the `naver-clova-ix/cord-v2` repository and revision,
  and nonclaims.
- The typed validator rejects unknown fields, duplicate JSON keys, source drift, unsafe relative
  refs, missing/aliased/symlinked roots, unpinned revisions, unsupported platforms, and modified
  readiness seals.
- The CLI derives revision and branch from a clean checkout, rejects external runtime roots inside
  that checkout, and writes one immutable
  `cloud_runtime_readiness.json` artifact.
- Readiness evidence records only environment-variable names and mount-presence facts. It does not
  persist absolute paths, credentials, corpus bytes, model bytes, OCR text, or ground truth.
- The runtime has no Kaggle, Hugging Face, HTTP, or dataset-client import and performs no implicit
  download. Asset acquisition remains an external preparation concern.

# Acceptance Matrix

| Requirement | Result |
| --- | --- |
| Kaggle and Hugging Face Linux platform identifiers bounded | PASS |
| Git revision and `master` branch explicit | PASS |
| Existing provider/tool/CORD profile source hashes bound | PASS |
| Corpus/model/runtime roots pre-staged | PASS |
| No implicit downloader or cloud SDK dependency | PASS |
| Benchmark-time network disabled by profile | PASS |
| Readiness evidence contains no absolute paths or secrets | PASS |
| Linux adapter/provider execution proven | BLOCKED |
| Cross-platform provider result reproduced | NOT_CLAIMED |

# Next Boundary

`Kernel-P-Phase6-P6-Q01-CLOUD-LINUX-RUNTIME01` must establish a closed Linux CPython/PyArrow
adapter identity, bind a compatible PP-OCRv5 runtime image and model assets, execute the existing
metrics protocol, and locally revalidate the returned provider report before cloud observations can
participate in threshold calibration.

# Nonclaims

- Cloud provider execution is not complete.
- Cross-platform reproduction is not proven.
- OCR provider quality and thresholds are not accepted.
- Release holdout evaluation is not performed.
- Kernel-P-Phase6 completion and production readiness are not claimed.
