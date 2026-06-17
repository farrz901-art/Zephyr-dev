# ZEPHYR-KERNEL-DEBT-CUT-PLAN1

## Phase Summary

This phase converts `ZEPHYR-KERNEL-REALITY-AUDIT1` and `ZEPHYR-KERNEL-REALITY-AUDIT2-PACKAGE-DEEPDIVE` into an evidence-driven engineering debt cut plan.

Baseline SHA: `efca3b498a4d7dfbf9daee963c3b28e04e5a05d5`

This is planning only. It did not modify code, tests, contracts, existing docs, existing validation artifacts, manifests, dependencies, runtime behavior, provider/model behavior, API/Web behavior, output behavior, packages/zephyr-vlm, or packages/zephyr-ocr.

## Source Audits Used

- `validation/zephyr_kernel_reality_audit1_report.json`
- `validation/zephyr_kernel_reality_audit1_findings.json`
- `validation/zephyr_kernel_reality_audit2_package_deepdive_report.json`
- `validation/zephyr_kernel_reality_audit2_package_deepdive_findings.json`
- `validation/zephyr_kernel_reality_audit2_ingest_findings.json`
- `validation/zephyr_kernel_reality_audit2_uns_stream_findings.json`
- `validation/zephyr_kernel_reality_audit2_it_stream_findings.json`
- `validation/zephyr_kernel_reality_audit2_core_findings.json`
- `validation/zephyr_kernel_reality_audit2_package_deepdive_inventory.json`

AUDIT2 was required after AUDIT1 because AUDIT1 identified the macro reality, while AUDIT2 supplied package-level evidence for every repair decision. This plan uses AUDIT2's 50 findings as the disposition source of truth.

## Disposition Method

Every AUDIT2 finding receives exactly one primary disposition:

- `fix_now`: immediate first repair wave.
- `batch_later`: concrete later batch with a named objective.
- `archive/freeze`: preserve/index as governance or historical artifact.
- `keep_as_compatibility`: keep deliberately, but fence and limit.
- `requires_separate_phase`: high-risk change needing explicit future phase.
- `defer_with_reason`: intentionally deferred with revisit condition.

High-risk items require separate phases when they touch scheduler/worker process model, queue durability/concurrency, SQLite production policy, delivery transaction/compensation, API/Web/product surface, provider/model/GPU behavior, output behavior, dependency/package manifests, benchmark/scoring authority, or connector/source protocol expansion.

## Disposition Count Summary

- `fix_now`: 3 findings.
- `batch_later`: 21 findings.
- `archive/freeze`: 3 findings.
- `keep_as_compatibility`: 2 findings.
- `requires_separate_phase`: 19 findings.
- `defer_with_reason`: 2 findings.

Total: 50 dispositions for 50 AUDIT2 findings.

## P1 Mapping Summary

All 32 P1 findings map to concrete repair batches:

- Ingest P1s map to local-runtime support boundary, ingest-to-UNS adapter cut, or delivery/fanout/idempotency semantics.
- uns-stream P1s map to ingest-to-UNS adapter cut or document-runtime substrate boundary.
- it-stream P1s map to structured-flow semantics.
- zephyr-core P1s map to contract/export policy.

No P1 is left as vague cleanup.

## Repair Batch Table

| Batch | Name | Risk | Separate phase | Purpose |
| --- | --- | --- | --- | --- |
| `DEBT-CUT-BATCH-001` | Ingest local-runtime support boundary | High | Yes | Classify runner, CLI, SQLite, queue/spool, worker, artifact storage, config/spec, observability, rate-limit, and public job view. |
| `DEBT-CUT-BATCH-002` | Ingest to UNS public adapter boundary | Medium | No | Remove or fence ingest imports of UNS internals through a narrow public adapter. |
| `DEBT-CUT-BATCH-003` | Ingest delivery, fanout, and idempotency semantics | High | Yes | Separate single-destination reliability from fanout, receipt diagnostics, retry, and compensation semantics. |
| `DEBT-CUT-BATCH-004` | uns-stream document-runtime substrate boundary | High | Yes | Classify dispatcher, Unstructured adapter, partition options, OCR seams, public element output, chunk/embed/vector staging. |
| `DEBT-CUT-BATCH-005` | it-stream structured-flow semantics | High | Yes | Preserve local V1 read/checkpoint/cursor/incremental semantics while separating Airbyte-like claims. |
| `DEBT-CUT-BATCH-006` | zephyr-core contract/export policy | High | Yes | Split stable runtime, internal/support, fixture/test, and planning/governance exports. |
| `DEBT-CUT-BATCH-007` | Test signal taxonomy | Low | No | Classify behavior, contract validator, fixture, boundary/report, and audit tests without deleting tests. |
| `DEBT-CUT-BATCH-008` | Docs and validation index/freeze | Low | No | Freeze/index P6K, local validation, and local bench artifacts. |
| `DEBT-CUT-BATCH-009` | Workspace residue cleanup confirmation | Low | No | Handle known unrelated dirty workspace noise only in a dedicated cleanup confirmation phase. |

## Safe-To-Batch Table

| Safe area | Examples |
| --- | --- |
| Naming, index, and freeze policy | P6K governance index, local bench freeze, local validation residue freeze. |
| Export taxonomy without moving code | Consumed-contract inventory, fixture/test support classification. |
| Test taxonomy without deleting tests | Test signal categories and local validation policy documentation. |
| Compatibility shim documentation | Legacy `partition_fn` adapter fence. |
| Local/operator/dev classification | CLI command classes, runner support level, observability support labels. |
| Non-behavioral ref fences | Marking private/internal APIs and public adapter boundaries before behavior changes. |

## Requires-Separate-Phase Table

| Area | Reason |
| --- | --- |
| SQLite policy | Migration, WAL, timeout, and concurrency semantics can change persistence behavior. |
| Queue/spool and worker runtime | Scheduler, worker process model, backpressure, duplicate prevention, and redrive behavior are runtime semantics. |
| Delivery/fanout/idempotency | Transaction, compensation, partial failure, and receipt shape can affect external behavior. |
| Unstructured/OCR/partition options | Dependency policy, backend execution, OCR seams, and caller-visible options are runtime behavior. |
| Public output contract | `PartitionResult`, `ZephyrElement`, `PublicElement`, and elements output alignment can change output behavior. |
| it-stream state/resume/incremental/source inputs | Durable state, resume correctness, connector protocol expansion, and cursor semantics affect structured-flow correctness. |
| zephyr-core export policy | Moving or pruning exports can break compatibility and must be fenced deliberately. |

## First Real Code Repair Slice

Recommended next phase: `ZEPHYR-KERNEL-INGEST-UNS-PUBLIC-ADAPTER-CUT1`

Objective: cut zephyr-ingest dependencies on `uns_stream._internal` and direct UNS implementation entrypoints by introducing a narrow public uns-stream adapter/facade while preserving current behavior.

Why first:

- AUDIT2 confirmed package-boundary leakage in `AUDIT2-INGEST-007`, `AUDIT2-INGEST-015`, and `AUDIT2-UNS-007`.
- It is real code work, not docs/validation-only.
- It is lower risk than changing queue durability, SQLite policy, worker process model, delivery compensation, public output format, provider/model runtime, dependency manifests, or API/product surfaces.
- It directly improves kernel package architecture before broader runtime enhancement.

Allowed future file areas:

- `packages/zephyr-ingest/src/zephyr_ingest/flow_processor.py`
- `packages/zephyr-ingest/src/zephyr_ingest/cli.py`
- `packages/zephyr-ingest/src/zephyr_ingest/tests`
- `packages/uns-stream/src/uns_stream/__init__.py`
- `packages/uns-stream/src/uns_stream/service.py`
- `packages/uns-stream/src/uns_stream/tests`

Forbidden in that future slice:

- No dependency changes.
- No public output behavior changes.
- No runtime/provider/model/API behavior creation.
- No queue, worker, SQLite, delivery, fanout, benchmark, or scheduler semantic changes.
- No packages/zephyr-vlm changes.
- No packages/zephyr-ocr creation.

## What Must Not Be Fixed Yet

- Do not change SQLite production policy, migrations, or concurrency behavior in the first adapter cut.
- Do not change queue/spool claim, redrive, duplicate prevention, or worker process model.
- Do not change delivery transaction, compensation, fanout, receipt payload, or idempotency behavior.
- Do not alter public output formats, elements output, Markdown output, provider/model behavior, OCR/VLM runtime, dependencies, or package manifests.
- Do not prune zephyr-core exports before a dedicated export policy fence.
- Do not delete tests opportunistically during test taxonomy work.
- Do not mix workspace residue cleanup into real code repair commits.

## Local Validation Policy

Local Codex phases should run only:

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `make check`
- `make test-core`

CI validation policy remains unchanged.

## Recommended Next Sequence

1. `ZEPHYR-KERNEL-INGEST-UNS-PUBLIC-ADAPTER-CUT1`
2. `ZEPHYR-KERNEL-CONTRACT-EXPORT-POLICY-FENCE1`
3. `ZEPHYR-KERNEL-TEST-SIGNAL-TAXONOMY1`
4. Ingest local-runtime support boundary phase.
5. Ingest delivery/fanout/idempotency semantics phase.
6. uns-stream document-runtime substrate boundary phase.
7. it-stream structured-flow semantics phase.
8. Docs/validation index/freeze phase.
9. Workspace residue cleanup confirmation phase, only if explicitly requested.

This plan stops mechanical boundary expansion and prioritizes real kernel enhancement work.
