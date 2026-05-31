# Zephyr Kernel Current-State Handoff

## 1. Purpose

This document is a handoff brief for a new ChatGPT web conversation window inside the same Zephyr
project. It is intended to preserve the current repository state, completed P6K phase context,
package ownership boundaries, output artifact model, and recent Unstructured documentation
recalibration.

- Codex resume remains unchanged: `019d9029-03c8-72a1-b64f-f9413900516f`.
- This document is not a runtime design spec.
- This document is not a roadmap implementation.
- This document summarizes current repository state and planning context so the next GPT window can
  reason before generating narrow Codex prompts.

## 2. Current baseline

- repository: `Zephyr-dev`
- branch: `master`
- latest confirmed SHA: `303109d4b3e85ae002f5c53dea57e957d03a3704`
- latest completed phase: `P6K-CH1-FIX0`
- Codex resume: `019d9029-03c8-72a1-b64f-f9413900516f`
- current mainline pause point: before `P6K-CH2` / after `P6K-CH1-FIX0`

`P6K-CH1-FIX0` fixed the CH1 core test package-boundary regression. CH1 can now be treated as
passed: the core policy test no longer imports `uns_stream`, QA1 remaining P1 returned to `0`, and
the local gates reported for the fix were `make test-core`, `make test-contracts`,
`make test-fixtures`, and `make check`.

## 3. Current package ownership map

The repository remains a strict contract-first Python monorepo. The current ownership map is
verified from package `AGENTS.md` files and `docs/architecture/ZEPHYR_PACKAGE_MAP.md`.

- `packages/zephyr-core`: owns stable contracts, validators, canonical JSON/hash helpers, pure
  planning diagnostics, pure bridge/policy helpers, and pure registries. It must not own runtime IO,
  network clients, source execution, destination execution, OCR, model runtime, pipeline execution,
  or workflow runner runtime.
- `packages/uns-stream`: owns non-structured document processing runtime. Current focused runtime
  areas include partitioning, chunking, embedding, vector staging, sources, and adjacent UNS
  processing boundaries. It owns the concrete chunking strategy registry and the existing
  rule-based chunker runtime.
- `packages/it-stream`: owns structured-data flow execution boundaries, including record/state/log
  processing, explicit source progress, checkpoint/resume concepts, and structured source support.
  It must not become an external connector platform or bypass the shared orchestration path.
- `packages/zephyr-ingest`: owns orchestration and IO integration: source artifact runtime, local
  pipeline execution, destination runtime, controlled workflow runner, replay/resume integration,
  artifact registry IO, failure/retry classification IO, queue/lock/replay/DLQ/operator surfaces.
- `tools`: contains audit tools, gate scripts, and maintenance utilities. It is not product
  runtime. Named P6K audits follow the `tools/p6k_<phase>_<name>_audit.py` pattern.
- `validation`: contains compact reports and retained validation evidence. Bulky, optional, or
  machine-local evidence belongs under `validation/local_only/` only when explicitly requested.
- `docs/architecture`: contains stable architecture and policy guidance, including package map,
  output budget, tools/validation lifecycle policy, and artifact quarantine plan.
- `docs/p6k`: contains concise phase docs and phase evidence narratives for named P6K work.

Core boundary to preserve: `zephyr-core` owns contracts, validators, and pure policy only.
`zephyr-core` must not import `uns_stream` or `zephyr_ingest` runtime modules for ordinary contract
tests. Runtime IO belongs in flow or ingest packages.

## 4. Completed P6K phase summary

The following table is compact handoff context. Most entries are verified from phase docs and
compact reports; rows marked "summary-level verified" mean the current file/report existence and
phase narrative were checked, but not every historical assertion was re-audited for this Markdown
handoff.

| phase | current status | main result | important boundary note |
| --- | --- | --- | --- |
| `P6K-UNS2-S2.5` | pass, summary-level verified | Moved/locked core-vs-UNS runtime boundary for rule-based chunking | Core keeps contracts; UNS owns chunker runtime. |
| `P6K-QA1` | pass, summary-level verified | Repository architecture debt audit established package-boundary checks | QA1 findings are architecture gates, not optional style feedback. |
| `P6K-QA1-FIX0` | pass, summary-level verified | P1 boundary cleanup | Do not weaken QA1 allowlists to hide violations. |
| `P6K-QA1-FIX1` | pass, summary-level verified | P2 maintainability cleanup | Keep package-boundary fixes narrow. |
| `P6K-WF3` | pass, summary-level verified | Runtime-readiness integration | WF2 compiled workflow executable semantics remain non-runtime. |
| `P6K-UNS2-S3` | pass, summary-level verified | Deterministic local embedder boundary | Local deterministic embedding only; no live model provider. |
| `P6K-UNS2-S4` | pass, summary-level verified | Vector stager boundary | Staging prepares vector payloads; destinations must not secretly embed. |
| `P6K-VEC1` | pass, summary-level verified | Local vector destination runtime | Local destination only; no live vector DB. |
| `P6K-VEC1-FIX0` | pass, summary-level verified | Local vector destination follow-up fix | Compatibility fix, not a new destination model. |
| `P6K-EMB1` | pass, summary-level verified | Semantic provider adapter boundary | Adapter contracts exist; ordinary tests do not call live providers. |
| `P6K-VEC2` | pass, summary-level verified | Remote vector destination adapter boundary | Fake/controlled remote adapter only; no live vector DB calls. |
| `P6K-PIPE1` | pass, summary-level verified | Local pipeline execution boundary | Local pipeline execution, not full workflow runtime. |
| `P6K-PIPE2` | pass, summary-level verified | Plan-to-pipeline bridge | Bridge maps plans into controlled pipeline execution without widening runtime. |
| `P6K-SRC1` | pass, summary-level verified | Source artifact runtime boundary | Source artifact evidence exists; no broad source connector platform. |
| `P6K-SRC2` | pass, summary-level verified | Local file partition boundary | Local `.txt`/`.md`/`.markdown` partition path only. |
| `P6K-PIPE3` | pass, summary-level verified | Controlled workflow runner | Controlled local workflow runner around PIPE1/PIPE2/SRC1/SRC2. |
| `P6K-ARCH1` | pass, verified from architecture doc | Package ownership map and naming convention | `zephyr-core` is pure contracts/policy; runtime lives outside core. |
| `P6K-ARCH6` | pass, verified from architecture doc | Codex output and validation budget policy | Compact reports and no bulky default artifacts. |
| `P6K-ARCH2` | pass, verified from architecture doc | Tools/validation lifecycle policy | Classifies tools and validation evidence; does not move files by itself. |
| `P6K-ARCH3` | pass, verified from architecture doc | Artifact quarantine plan | Read-only plan for future quarantine targets. |
| `P6K-ARCH3-MOVE0` | pass/conditional no-op, summary-level verified | Validation local-only quarantine move attempt | No validation files moved when no safe candidates existed. |
| `P6K-ARCH3-MOVE1` | pass/conditional, summary-level verified | Historical tools quarantine move attempt | Conservative tools/archive move scope only. |
| `P6K-PIPE4` | pass, verified from report | Workflow run manifest, evidence bundle, replay, resume decision boundary | Replay is deterministic local-only; resume is decision-only. |
| `P6K-PIPE5` | pass, verified from report | Local artifact registry and run lineage boundary | JSON registry only; no DB/object storage/artifact payload copy system. |
| `P6K-PIPE6` | pass, verified from report | Failure classification and retry planning boundary | Classification/planning only; no retry executor or partial resume executor. |
| `P6K-CH1` | pass after FIX0, verified from doc/report | Chunking strategy registry, placement, and capability metadata | Metadata only; no new chunking algorithms or model/network runtime. |
| `P6K-CH1-FIX0` | pass, user-confirmed latest phase | Fixed core test import of `uns_stream` | Core tests now use core-local registry fixtures; QA1 P1 returned to `0`. |

## 5. Current runtime boundaries

- Source artifact boundary: contracts live in
  `packages/zephyr-core/src/zephyr_core/contracts/v2/source_artifact_runtime_contracts.py` and
  runtime integration lives under `packages/zephyr-ingest/src/zephyr_ingest/sources/`. It creates
  controlled local source artifacts for downstream pipeline stages. It does not create a broad live
  source connector platform.
- Local file partition boundary: contracts live in
  `packages/zephyr-core/src/zephyr_core/contracts/v2/file_artifact_partition_contracts.py` and the
  runtime is integrated through `zephyr-ingest` and `uns-stream` partition paths. It supports local
  safe text/markdown file partitioning. It does not add OCR, PDF/image/docx, or live document-suite
  runtime.
- Chunking runtime and strategy registry: runtime files are
  `packages/uns-stream/src/uns_stream/chunking/rule_based.py` and
  `packages/uns-stream/src/uns_stream/chunking/strategy_registry.py`; core contracts/policy are
  `chunking_strategy_registry_contracts.py` and `chunking_strategy_registry_policy.py`. It supports
  `by_title`, `by_character`, and `by_page`. It does not implement similarity, contextual,
  table-aware, table-merging, semantic-section, model-contextual, or description-aware chunking.
- Deterministic local embedder boundary: core embedding contracts are under
  `packages/zephyr-core/src/zephyr_core/contracts/v2/embedding_contracts.py`; UNS runtime is under
  `packages/uns-stream/src/uns_stream/embedding/`. It creates deterministic local embedded chunk
  artifacts. It does not call live model providers.
- Semantic provider adapter boundary: core provider contracts and registry files include
  `embedding_provider_contracts.py` and `embedding_provider_registry.py`. This boundary reserves
  provider semantics and adapters without ordinary live provider calls.
- Vector stager boundary: core vector payload contracts are in `vector_payload_contracts.py`; UNS
  runtime is under `packages/uns-stream/src/uns_stream/vector_staging/`. It creates vector payload
  artifacts from embedded chunks. It does not own destination delivery.
- Local vector destination: core destination contracts are in `vector_destination_contracts.py`;
  destination runtime is under `packages/zephyr-ingest/src/zephyr_ingest/destinations/`. It writes
  local vector index artifacts. It does not call external vector databases.
- Remote vector destination adapter: core contracts are in `remote_vector_destination_contracts.py`
  and `remote_vector_destination_registry.py`; destination integration is in `zephyr-ingest`. It
  supports controlled/fake remote request/result evidence. It does not make live vector DB calls in
  ordinary validation.
- Local pipeline execution: core contracts are in `pipeline_execution_contracts.py`; runtime is
  under `packages/zephyr-ingest/src/zephyr_ingest/pipeline/`. It executes bounded local pipeline
  stages and writes pipeline manifests/results. It is not an arbitrary DAG executor.
- Plan-to-pipeline bridge: core bridge contracts/policy are in `pipeline_bridge_contracts.py` and
  `pipeline_bridge.py`. It bridges controlled plans into the local pipeline path. It does not turn
  WF2 compiled workflows into executable workflows.
- Controlled workflow runner: contracts are in `controlled_workflow_runner_contracts.py`; runtime
  is `packages/zephyr-ingest/src/zephyr_ingest/workflow/controlled_runner.py`. It runs controlled
  local workflow specs and writes workflow run spec/manifest/result evidence. It is not a full
  workflow runtime.
- Workflow replay/resume boundary: contracts/policy are in
  `workflow_run_replay_contracts.py` and `workflow_run_replay_policy.py`; runtime is
  `run_manifest_store.py` and `replay_runner.py` in `zephyr-ingest`. Replay is deterministic
  local-only. Resume is eligibility/decision-only and does not execute partial recovery.
- Artifact registry / run lineage: contracts/policy are in `artifact_registry_contracts.py` and
  `artifact_lineage_policy.py`; runtime is `artifact_registry_store.py` and
  `run_lineage_indexer.py` in `zephyr-ingest`. It writes local JSON registry/lineage indexes only.
  It does not copy payloads or add DB/object-storage registry backends.
- Failure / retry classification: contracts/policy are in `failure_retry_contracts.py` and
  `failure_retry_policy.py`; runtime is `failure_retry_store.py` and
  `failure_retry_classifier.py` in `zephyr-ingest`. It writes classification, decision, and plan
  evidence. It does not execute retry, partial resume, destination compensation, or recovery.

## 6. Current output artifact model

The current repository has a strong Machine Evidence View. It does not yet have a formal
Elements-first public output boundary that clearly separates user/downstream-facing data from
internal run evidence.

### Public-ish data artifacts currently present

These artifacts are closer to user/data outputs, though their public contract still needs a formal
Public Elements View split:

- partition element payloads and partition manifests from the local file/source partition path
- chunk payloads such as `chunks.jsonl` plus `chunk_manifest.json`
- embedded chunk payloads such as `embedded_chunks.jsonl` plus `embedding_manifest.json`
- staged vector payloads such as `vector_payload.jsonl` plus `vector_payload_manifest.json`
- local vector destination artifacts such as `local_vector_index.jsonl` and
  `local_vector_destination_manifest.json`
- controlled remote vector adapter evidence such as `remote_vector_request.json`,
  `remote_vector_response.json`, and `remote_vector_destination_manifest.json`

### Machine evidence artifacts currently present

These are internal operational, replay, lineage, diagnostic, and audit artifacts:

- `controlled_workflow_run_spec.json`
- `controlled_workflow_manifest.json`
- `controlled_workflow_result.json`
- `pipeline/pipeline_manifest.json`
- `pipeline/pipeline_result.json`
- pipeline step result/output files under `pipeline/steps/`
- `artifact_registry.json`
- `run_lineage.json`
- `failure_classification.json`
- `retry_decision.json`
- `retry_plan.json`
- compact phase reports under `validation/p6k_*_report.json`

Handoff implication: do not present machine evidence as the user's primary output. The next
planning step should formalize a Public Elements View / Machine Evidence View split.

## 7. Current chunking state

CH1 added an explicit chunking strategy registry, placement metadata, capability metadata, readiness
metadata, dependency classification, and strategy resolution policy.

Runtime-ready strategies:

- `by_title`
- `by_character`
- `by_page`

Deferred metadata-only strategies:

- `similarity`
- `contextual`
- `table_aware`
- `table_merging`
- `semantic_section`
- `model_contextual`
- `image_or_table_description_aware`

CH1-FIX0 resolved the core test package-boundary violation introduced by CH1. The core policy test
now uses core-local registry fixtures instead of importing the concrete `uns_stream` registry.

CH2 should not implement similarity, contextual, table-aware, table-merging, semantic-section,
model-contextual, or image/table-description-aware chunking. CH2 should preserve current
`by_title`, `by_character`, and `by_page` output behavior while considering a split or tighter
registry integration for the existing rule-based runtime.

<!-- Required section label: ## Unstructured documentation recalibration -->
## 8. Unstructured documentation recalibration

### Concepts calibration

Unstructured's user-facing primary output is Document Elements, not a run/package ledger. Zephyr
must distinguish two views.

Public Elements View:

- user/downstream-facing output
- should align with Unstructured-style elements
- primary shape: `type`, `element_id`, `text`, `metadata`
- embeddings may be optional at top level

Machine Evidence View:

- Zephyr internal operational evidence
- run/replay/lineage/diagnostic artifacts
- includes `package_manifest.json`, `run_manifest.json`, `pipeline_result.json`,
  `step_receipts.json`, `artifact_registry.json`, `run_lineage.json`, `diagnostics.json`,
  `failure_classification.json`, `retry_decision.json`, and `retry_plan.json`

Do not present machine evidence as the user's primary output.

### Pipeline calibration

Unstructured Pipeline shape is:

```text
Connect -> Route -> Transform -> Chunk -> Enrich -> Embed -> Persist
```

Pipeline has DAG-style workflow, step-level JSON, jobs, webhooks, retries, destination idempotency
and write identity, source connector record processing, and destination connector delivery.

This supports Zephyr's machine evidence tree, but it reinforces that user-facing output should be
elements, chunks, embeddings, and extracted data rather than raw manifests.

### Open Source calibration

Unstructured OSS should be treated as:

- a quick prototyping backend
- useful for initial partition, basic element, basic chunking, and ingest reference
- insufficient as Zephyr's production foundation by itself

Zephyr must not simply wrap OSS and call it production. Zephyr should gradually treat Unstructured
OSS as one replaceable backend among others.

Production Zephyr needs its own:

- `PublicElementV1` / `PublicChunkV1` boundary
- `InternalElementArtifactV1` / Machine Evidence View
- source `record_id` / `record_version` / incremental state
- destination write identity / idempotency policy
- model provider kernel
- OCR worker boundary
- VLM provider boundary
- job/runtime/observability layer
- connector acceptance tests
- file type / strategy / model compatibility matrix
- worker/concurrency/cache/backpressure policy

### OCR / Layout / VLM calibration

Do not conflate OCR path, layout path, and VLM path.

OCR path:

- Tesseract
- PaddleOCR
- Google Vision OCR optional
- `OCRRegions -> CleanedElements`

Layout path:

- OSS `hi_res`
- YOLOX / `detectron2_onnx` / `unstructured-inference`
- coordinates / layout regions / `text_as_html` / `image_base64`

VLM path:

- GPT-4o / Claude / Gemini / Bedrock / local VLM
- `VLMPartitioner`
- `VLMTableToHTML`
- `VLMGenerativeOCR`
- Image/Table Description

Do not rename OCR-only or PaddleOCR as VLM.

### Enrich / Transform category calibration

Transform and Enrich are categories, not single mega-modules.

Do not create conceptual mega-files such as:

- `transform.py`
- `enrich.py`
- `all_strategies.py`

Use focused package/module boundaries.

Enrich-family capabilities include:

- chunker
- extract
- image description
- table description
- table to HTML
- NER
- generative OCR

Transform-family capabilities include:

- partition
- embedder

Chunker may appear under Enrich in Unstructured UI, but its runtime package should stay focused
under `chunking`.

### Chunking calibration

Current Zephyr CH1 only creates strategy registry metadata. Future chunking work must account for
Unstructured-style public chunk outputs and controls:

- `CompositeElement`
- `Table`
- `TableChunk`
- `metadata.orig_elements`
- `metadata.is_continuation`
- `include_original_elements`
- `max_characters`
- `new_after_n_chars`
- `overlap`
- `overlap_all`
- table standalone policy
- oversized table -> `TableChunk`
- `by_similarity` depends on embedding provider
- contextual chunking depends on LLM provider

Current `by_title`, `by_character`, and `by_page` are bootstrap runtime-ready strategies, not full
Unstructured chunking parity.

## 9. Immediate planning implications

The new GPT window should not immediately continue to CH2 without first confirming the refreshed
plan. The Unstructured documentation recalibration changes the planning priority: Zephyr should
first clarify public output surfaces before deepening chunker internals.

Recommended next planning tasks:

- `P6K-ART1`: Public Elements View / Machine Evidence View
- `P6K-OSS1`: Unstructured OSS Capability Boundary Audit
- `P6K-EL1`: `PublicElementV1` / `InternalElementArtifactV1` boundary
- then `P6K-CH2`: rule-based chunker strategy split / registry integration

Likely later lines:

- OCR Docker worker
- VLM provider planning gate
- Model Provider Kernel
- Destination write policy / idempotency
- Source record identity/version state
- Job / webhook / operator runtime
- worker/cache/backpressure planning

## 10. Suggested new GPT window opening context

Paste this block into the next ChatGPT web conversation window:

```text
You are continuing Zephyr planning in repo farrz901-art/Zephyr-dev.

Latest confirmed SHA: 303109d4b3e85ae002f5c53dea57e957d03a3704
Codex resume/session: 019d9029-03c8-72a1-b64f-f9413900516f
Latest completed phase: P6K-CH1-FIX0
Current pause point: before CH2 / after CH1-FIX0

Before generating any Codex prompt, read:
docs/architecture/ZEPHYR_KERNEL_CURRENT_STATE_HANDOFF.md

Do not immediately continue to CH2. First confirm the refreshed plan around:
Public Elements View vs Machine Evidence View, Unstructured OSS as replaceable backend,
OCR/Layout/VLM separation, and whether ART1/OSS1/EL1 should precede CH2.
```

## 11. Strict continuation rules

- Always include the baseline SHA in Codex prompts.
- Keep Codex tasks narrow.
- Distinguish planning tasks from implementation tasks.
- Do not conflate Public View with Machine Evidence.
- Do not conflate OCR, Layout, and VLM.
- Do not let destinations secretly chunk, embed, or stage.
- Do not let `it-stream` secretly call embedder or vector DB runtime.
- Do not add dependencies without explicit approval.
- Do not modify `uv.lock` unless explicitly approved.
- Do not weaken QA1 or architecture audits to hide violations.
- Do not implement runtime in docs/planning tasks.
