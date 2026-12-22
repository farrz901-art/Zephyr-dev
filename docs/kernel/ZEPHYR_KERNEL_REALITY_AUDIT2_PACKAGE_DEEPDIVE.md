# ZEPHYR-KERNEL-REALITY-AUDIT2-PACKAGE-DEEPDIVE

Baseline SHA: `6034409c892074eef1a90c4e4f77631d511cef16`

## Phase Summary

This audit deepens `ZEPHYR-KERNEL-REALITY-AUDIT1` from macro repository reality into package-level engineering debt evidence for `zephyr-ingest`, `uns-stream`, `it-stream`, and `zephyr-core`.

This phase is audit-only. It did not modify code, contracts, existing tests, dependencies, runtime modules, provider/model integrations, output behavior, API/Web behavior, package manifests, `pyproject.toml`, or `uv.lock`.

## Why AUDIT2 Exists

AUDIT1 established that real kernel behavior is concentrated in `zephyr-ingest`, `uns-stream`, and `it-stream`, while `zephyr-core` mixes stable contracts with substantial planning-only surface. AUDIT2 checks package internals closely enough to provide specific input for `ZEPHYR-KERNEL-DEBT-CUT-PLAN1` instead of jumping from macro findings to a cleanup plan.

## Packages Audited

- `zephyr-ingest`: orchestration, runner/worker, queue/lock, delivery, config/spec, observability, artifact layout, CLI/operator tooling.
- `uns-stream`: document source dispatch, Unstructured backend, partition options, chunking, embedding, vector staging, OCR seams, public output assumptions.
- `it-stream`: structured local V1 record/state/log handling, read runtime, checkpoints, cursor/incremental behavior, source adapters, discover/catalog contracts, vector handoff.
- `zephyr-core`: top-level public primitives, v1/v2 contracts, flat exports, planning-only contract families, fixture/test support surface.

## zephyr-ingest Deep Dive

All 22 seed areas were checked.

- Runner: real local execution kernel around `TaskV1 -> FlowProcessor -> Delivery`, but not a production scheduler.
- CLI: broad dev/operator composition surface; commands and output should not be treated as final platform API yet.
- SQLite: useful local queue/lock/delivery backend; production profile needs explicit WAL/timeout/migration/concurrency policy if retained.
- Queue/spool: real local queue backends and lock wrapping exist; distributed/multi-worker guarantees need support-level definition.
- Worker runtime: single-process polling with drain/stop hooks; not a fleet/process supervisor.
- Source layer: local file and source-artifact support is real but not a complete lifecycle/discovery abstraction.
- FlowProcessor: real two-branch UNS/IT dispatch with `DEFAULT_FLOW_KIND="uns"` and direct package imports.
- Destination/delivery: substantial adapter set exists; fanout and transaction/compensation semantics remain loose.
- Config/spec: TOML/env/CLI/spec registry are real but mix platform config, connector spec, and validation environment residue.
- Observability: batch reports, Prometheus text, health endpoints, logs, and counters exist; tracing/telemetry is not a full production layer.
- Artifact storage: `out_root` local filesystem layout is concrete; retention/durability/storage policy is unresolved.
- Bench/acceptance: local benchmark tooling exists and should not be mistaken for production scoring.
- Legacy `partition_fn`: compatibility adapter remains and should be fenced or deprecated after FlowProcessor coverage is complete.
- Contract/schema version mixing: V1/V2 runtime/reporting contracts are mixed in real paths.
- UNS coupling: ingest imports UNS internals and concrete UNS entrypoints.
- P4.5 traces: validation/runtime-home env helpers are useful but should be marked validation/support tooling.
- Lock/idempotency: real lock/idempotency primitives exist, but support guarantees are backend-local.
- Fanout: best-effort multi-send, not atomic multi-destination delivery.
- DeliveryReceipt: typed summary fields exist, but `details` is `dict[str, Any]`.
- `max_inflight`/`rate_limit`: parsed broadly but enforcement is destination-local, not global scheduler policy.
- Public job view: public status and internal diagnostics remain mixed.
- Local bench risk: local benchmark output needs naming/indexing/gating.

## uns-stream Deep Dive

`uns-stream` contains real document processing behavior, especially partitioning, source acquisition, chunking, embedding helpers, and vector payload staging. Its dispatcher is still JSON-source-spec and suffix driven; it is not yet a generalized document runtime substrate.

The Unstructured adapter is real and encapsulated through `LocalUnstructuredBackend`, but backend dependency behavior, OCR fallback, and PaddleOCR/Tesseract handling remain internal runtime mechanics. Partition options are broad and need classification into stable public, backend-local, and experimental groups.

Public element output is not yet one unified runtime contract. The package returns Zephyr-owned partition elements/results, while P6K PublicElement/elements.jsonl assumptions live elsewhere as planning/contracts.

## it-stream Deep Dive

`it-stream` has meaningful local V1 structured-flow behavior: records, states, logs, read envelopes, checkpoints, cursor progression, incremental filtering, resume compatibility, and bounded source adapters.

It is not a full Airbyte-like connector platform. Discover/catalog exist as contracts, while source-backed discover/catalog runtime was not found. Catalog IDs can flow through read requests, but a catalog does not drive stream/schema/destination selection. State/checkpoint/resume are strong local artifact semantics, not backend-native CDC/changefeed/consumer-group recovery.

Vector handoff is a real artifact boundary and intentionally avoids vector DB/provider execution.

## zephyr-core Deep Dive

The top-level core surface is comparatively small and stable: partition/document types, error vocabulary, run context, and versioning. The debt is concentrated in `contracts/v2`.

`contracts/v2/__init__.py` is a flat 4128-line export surface with runtime contracts, planning-only contracts, fixtures, P6K doc-runtime chains, VLM planning/package contracts, and support helpers exported together. Real package code consumes a meaningful subset of v2 contracts, but many planning/fixture families are not runtime capability.

DEBT-CUT-PLAN1 should not remove v2 wholesale. It should separate stable runtime contracts, fixture/test support, and planning/governance contracts.

## Cross-Package Themes

- Ingest is the current orchestration kernel, but local runner/worker/queue/artifact assumptions remain embedded in the implementation.
- Ingest has direct UNS and IT coupling; UNS internal imports are the most concrete package-boundary issue.
- `it-stream` has real cursor/checkpoint semantics, but broader discover/catalog/Airbyte-like semantics are contract-only or partial.
- `uns-stream` is a real document execution substrate, but public output and OCR/VLM boundaries need sharper separation.
- `zephyr-core` contains stable contract value, but flat v2 exports hide which symbols are public, runtime, fixture-only, or planning-only.

## Test Signal Implications

The packages have substantial tests, but signal categories are mixed:

- `zephyr-ingest`: 106 non-test Python files and 160 test files. Real behavior tests coexist with P45, validation, boundary, and report checks.
- `uns-stream`: 75 non-test Python files and 37 test files. Tests are closer to behavior but include runtime optionality and source-live paths.
- `it-stream`: 20 non-test Python files and 22 test files. Tests align well with local V1 source/checkpoint/sync behavior.
- `zephyr-core`: 139 non-test Python files and 198 test files. Contract/fixture/boundary tests dominate many planning families.

The next cleanup plan should create a test taxonomy rather than deleting tests opportunistically.

## Contract/Export Implications

`zephyr-core/contracts/v2` needs export policy before more contract additions. Recommended tiers:

- Stable runtime contracts consumed by real packages.
- Package-local or internal support contracts.
- Fixture/test support.
- Planning/governance contracts.

This separation is prerequisite work for reducing accidental public API.

## Local Validation Policy

Local Codex validation for this audit and near-term debt work should use:

- `git status --short`
- `git diff --stat`
- `git diff --check`
- `git ls-files "packages/zephyr-vlm/**/*.egg-info/*"`
- `make check`
- `make test-core`

Focused pytest, `make test-contracts`, and `make test-fixtures` should remain CI or task-specific checks, not default local audit requirements.

CI policy is unchanged.

## Severity Summary

- P0: 0 findings.
- P1: 32 findings. These should be addressed before serious runtime/kernel enhancement.
- P2: 17 findings. These should be consolidated soon.
- P3: 1 finding. This is acceptable residue or a later cleanup item.

## Why DEBT-CUT-PLAN1 Should Follow

AUDIT2 provides package-level evidence for the plan:

- Ingest local-runtime and production-boundary debt is now concrete.
- UNS internal/API coupling and output/OCR boundaries are identified.
- IT local V1 semantics are separated from broader Airbyte-like claims.
- Core export bloat and planning-only contract exposure are quantified.
- Test-signal dilution is actionable without removing behavior tests blindly.

The next phase should be `ZEPHYR-KERNEL-DEBT-CUT-PLAN1`.

## Non-Modification Statement

This phase created only new audit artifacts:

- `docs/kernel/ZEPHYR_KERNEL_REALITY_AUDIT2_PACKAGE_DEEPDIVE.md`
- `validation/zephyr_kernel_reality_audit2_package_deepdive_report.json`
- `validation/zephyr_kernel_reality_audit2_package_deepdive_inventory.json`
- `validation/zephyr_kernel_reality_audit2_package_deepdive_findings.json`
- `validation/zephyr_kernel_reality_audit2_ingest_findings.json`
- `validation/zephyr_kernel_reality_audit2_uns_stream_findings.json`
- `validation/zephyr_kernel_reality_audit2_it_stream_findings.json`
- `validation/zephyr_kernel_reality_audit2_core_findings.json`

It did not modify existing code, tests, contracts, docs, validation reports, dependencies, package manifests, runtime modules, provider/model behavior, API/Web behavior, output behavior, or known unrelated dirty workspace paths.
