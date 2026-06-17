# ZEPHYR-KERNEL-REALITY-AUDIT1

Baseline SHA: 47465fe9807aa4241f91c467735498a512aeb0b9

## Phase Summary
This phase audits the real current Zephyr kernel state after the P6K control-boundary sequence. It is not another boundary expansion and does not implement runtime, add dependencies, create packages, add provider/model/API/output behavior, or modify existing code, contracts, tests, docs, validation reports, package manifests, `pyproject.toml`, or `uv.lock`.

## Why This Exists
The P6K chain created useful guardrails: refs-only boundaries, false-only gates, planning matrices, QA reports, lock artifacts, and explicit no-runtime safeguards. Those artifacts are governance controls, not kernel capability. This audit distinguishes control-boundary hardening from real kernel enhancement and identifies what should be fixed before more expansion.

## Package And Module Reality
Real kernel code exists primarily in `zephyr-ingest`, `uns-stream`, and `it-stream`. `zephyr-ingest` contains TaskV1, FlowProcessor, worker runtime, queue/lock backends, replay/DLQ, delivery, CLI, and governance helpers. `uns-stream` contains real document partitioning/chunking/source/vector-staging code. `it-stream` contains real structured normalization, source, sync, resume, projection, and vector handoff code.

`zephyr-core` remains the contract center, but it now mixes stable shared contracts with a large planning-only surface. `zephyr-api` is an empty shell with only `hello()` despite API dependencies. `zephyr-vlm` is intentionally inert with empty dependencies and false-only runtime skeleton flags.

## Capability Reality
- Core contracts and fixtures: real shared contract code exists, but planning-only contract families now dominate large portions of the export surface.
- Document parsing: real behavior exists in `uns-stream`; the P6K document-runtime chain does not add a new document runtime.
- Document runtime: planning/control artifacts only; no implementation module exists.
- Route capability, orchestration, production acceptance: mostly plan/contract/control artifacts outside the real ingest kernel path.
- Source/destination: real source/destination behavior exists in `it-stream`, `uns-stream`, and `zephyr-ingest`.
- IT-stream/sync and job/worker: real code exists.
- VLM, OCR/PaddleOCR, provider/model integration: VLM is inert; OCR/PaddleOCR capability is through existing `uns-stream` dependency paths, not a new runtime package; provider/model runtime is not implemented.
- Public output/elements and Markdown export: contracts and planning boundaries exist; no new output runtime behavior is added by P6K.
- Benchmark/scoring and API/shell/product handoff: planning/control artifacts only.

## Test Signal Summary
`zephyr-core` has 198 tests, including 124 boundary-like tests by name. `zephyr-ingest` has 160 tests, including 46 boundary-like tests. These tests are useful for anti-drift, but the dominant recent signal is artifact existence, report consistency, and boundary lock assertions. Real behavior tests still exist in ingest/uns/it paths, but future prompts should stop requiring repetitive focused P6K suites when `make test-core` already covers local pytest.

## Contract And Export Summary
`packages/zephyr-core/src/zephyr_core/contracts/v2` has 127 files, including 38 plan-family files and 34 fixture files. `contracts/v2/__init__.py` is 4133 lines with about 1938 `__all__` entries; 1265 lines match doc-runtime/VLM/readiness/implementation/plan patterns. This is now an export bloat risk and should be split between real stable public contracts and planning-only/internal governance surfaces.

## Docs And Validation Summary
`docs/p6k` contains 168 files, including 43 runtime-named files. `validation` contains 298 top-level files, including 198 P6K-named files and 40 doc-runtime files. The artifacts are useful governance anchors, but they need an index and freeze policy so real kernel work does not keep re-auditing repeated plan/QA/lock/matrix documents.

## Workspace Residue Summary
Known unrelated dirty workspace noise remains non-blocking: deleted legacy docs, modified local validation/notes, `.codex_tmp_*` directories, IDE/temp artifacts, untracked docs/tools/validation artifacts, and untracked `py.typed` marker noise. This audit does not clean, stage, commit, delete, or fix those files.

## Make Target And Local Validation Policy
Going forward, local Codex prompts should use:
- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `make check`
- `make test-core`

Do not require local focused pytest suites, `make test-contracts`, or `make test-fixtures` by default. CI remains unchanged; shard-specific contract and fixture checks can remain CI or targeted-debug tools.

## Findings Summary
- P1: P6K boundary artifacts now outweigh document-runtime capability.
- P1: Contract export surface is too large for the real kernel shape.
- P1: Test signal is diluted by boundary/report existence tests.
- P1: API package is a dependency-bearing empty shell.
- P2: VLM package is correctly inert but still creates perceived runtime surface.
- P2: Docs and validation artifacts need an index and freeze policy.
- P2: Local validation prompts are over-specified.
- P3: Known workspace residue remains noisy but non-blocking.

No P0 finding was identified. The route is degraded for real kernel enhancement, not because tests fail, but because the project should cut debt and consolidate control-plane surfaces before more expansion.

## Recommended Next Task Sequence
1. ZEPHYR-KERNEL-DEBT-CUT-PLAN1
2. ZEPHYR-KERNEL-CONTRACT-EXPORT-CLEANUP1
3. ZEPHYR-KERNEL-TEST-SIGNAL-CLEANUP1
4. ZEPHYR-KERNEL-DOCS-VALIDATION-INDEX1
5. ZEPHYR-KERNEL-MODULE-SKELETON-AUDIT1
6. ZEPHYR-KERNEL-MINIMAL-CAPABILITY-SLICE-PLAN1

Do not automatically return to P6K lock work unless a concrete risk requires it. The next priority is real kernel enhancement.

## Explicit Non-Modification Statement
This phase did not modify code, contracts, existing tests, existing docs, existing validation reports, dependencies, runtime, provider/model, output, API, package files, `packages/zephyr-vlm`, `pyproject.toml`, or `uv.lock`.
