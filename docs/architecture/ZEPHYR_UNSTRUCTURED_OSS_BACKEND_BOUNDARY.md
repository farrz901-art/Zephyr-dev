# Zephyr Unstructured OSS Backend Boundary

## 1. Purpose

This document defines Unstructured OSS as a replaceable backend boundary for Zephyr. OSS1 follows
ART1 because ART1 established the Public Elements View vs Machine Evidence View split; OSS1 now
records how Unstructured OSS can inform backend behavior without becoming Zephyr's production
product boundary.

OSS1 precedes EL1 and CH2 because public element contracts should be designed with backend limits
understood, and chunker runtime work must not proceed until OSS-native outputs, limitations, and
adapter implications are clearly separated from Zephyr-owned public contracts.

This document is an architecture audit. It is not runtime implementation.

## 2. Non-goals

OSS1 does not:

- implement an OSS adapter
- add or change Unstructured dependencies
- add runtime code
- add public element contracts
- add validators or fixtures
- add chunker behavior
- add OCR, Layout, or VLM runtime
- add model provider runtime
- add destination runtime
- add job, worker, webhook, or observability runtime
- make network calls
- modify `uv.lock`
- implement EL1 or CH2

## 3. OSS boundary thesis

Unstructured OSS is useful for prototyping and early backend reference. It may inform partitioning,
basic element extraction, basic chunking, and ingest reference behavior.

Unstructured OSS is not Zephyr's production product boundary. Zephyr must own its public output
contracts, internal evidence contracts, provider gates, source identity, destination idempotency,
job/runtime/observability model, and worker/cache/backpressure model.

The correct posture is backend-adapter discipline: OSS can be one backend among others, but Zephyr
normalizes backend outputs into Zephyr-owned public and internal shapes.

## 4. Capability audit table

| capability area | OSS can help with | OSS limitation / risk | Zephyr-owned boundary | package implication |
| --- | --- | --- | --- | --- |
| local partitioning | Reference local document partition behavior and bootstrap element production. | Backend-native output and file-type behavior may not match Zephyr public contracts. | Public Elements View plus internal partition evidence. | `uns-stream` may host future adapter runtime; `zephyr-core` owns future contracts only. |
| element normalization | Provide initial element-like shapes and metadata examples. | OSS fields must not automatically become public top-level fields. | Zephyr normalization into `type`, `element_id`, `text`, `metadata`, optional `embeddings`. | Normalization remains a focused UNS boundary. |
| basic chunking | Inform by-title/basic character/table chunk concepts. | Current Zephyr `by_title`, `by_character`, `by_page` are bootstrap strategies, not full OSS parity. | Public Chunk View and CH strategy registry. | `uns-stream/chunking` owns runtime; core owns contracts/policy. |
| table extraction / table HTML | Inform `Table`, `TableChunk`, and `text_as_html` metadata needs. | Table semantics vary by backend and may depend on layout or model paths. | Public metadata and future table/enrich contracts. | Future table/extract runtime stays focused, not a mega-module. |
| image extraction / image description | Inform image-related metadata and description use cases. | Image description is not the same as OCR and may require VLM/model provider gates. | OCR/Layout/VLM-separated capability boundaries. | Future image/VLM runtime must be explicit and gated. |
| OCR | Inform OCR entry concepts and text recovery paths. | OCR-only paths such as PaddleOCR must not be renamed as VLM. | OCR boundary and internal OCR evidence. | Future OCR runtime belongs in focused UNS/OCR boundaries, not OSS1. |
| layout / hi_res | Inform layout-region and coordinate concepts. | `hi_res`/layout paths can depend on layout models and backend-specific behavior. | Layout boundary, coordinate metadata, internal layout evidence. | Layout remains separate from OCR and VLM. |
| embeddings | Inform embedding placement in the pipeline. | Embedding requires provider policy; backend embeddings cannot bypass Zephyr provider gates. | Optional public `embeddings` plus model/provider kernel. | Provider/runtime gates remain future work. |
| connectors / source records | Inform ingest reference behavior. | OSS connector shapes do not establish Zephyr source identity, record version, or checkpoint semantics. | Source identity, `record_id`, `record_version`, provenance, incremental state. | `zephyr-ingest` owns orchestration; flow packages own source-local semantics. |
| destination writes | Inform persist-stage concepts. | Destination writes need Zephyr idempotency and receipt semantics, not backend-native shortcuts. | Destination write identity, receipts, manifests/results. | Destinations stay in `zephyr-ingest`; they must not chunk/embed/stage. |
| job runtime / DAG | Inform pipeline vocabulary such as Connect -> Route -> Transform -> Chunk -> Enrich -> Embed -> Persist. | OSS job/DAG concepts do not authorize a Zephyr full workflow runtime. | Controlled local runtime and future job runtime boundary. | `zephyr-ingest` owns orchestration when explicitly implemented. |
| retry / failure handling | Inform error categories and backend failures. | Backend failure classes cannot replace Zephyr retry/failure policy. | Failure classification, retry decision, retry plan, replay/DLQ evidence. | PIPE6 evidence remains machine-only. |
| observability / diagnostics | Inform useful diagnostic facts. | Raw logs/diagnostics are not public output and may be machine-specific. | Machine Evidence View and operator diagnostics. | `zephyr-ingest` owns operator surfaces; validation keeps compact reports. |
| worker / cache / backpressure | Inform production concerns to plan for. | OSS does not provide Zephyr's worker/cache/backpressure policy. | Future worker/performance boundary. | Not introduced by OSS1. |
| provider management | Inform where providers may appear. | Model/OCR/VLM providers require explicit Zephyr gates and compatibility policy. | Model Provider Plane and OCR/Layout/VLM separation. | Future provider runtime outside `zephyr-core`. |
| compatibility matrix | Inform file type, strategy, backend, and provider combinations. | OSS support does not equal Zephyr support. | Zephyr compatibility gates and acceptance tests. | Future audits/tests, not runtime changes in OSS1. |

## 5. Public View implication

OSS/backend-native element outputs may feed Public Elements View only after Zephyr normalization.
Backend-native fields must not automatically become public top-level fields.

Public output should align with:

- `type`
- `element_id`
- `text`
- `metadata`
- optional top-level `embeddings`

Machine Evidence remains internal. Public View is the user/downstream-facing product surface.

## 6. Machine Evidence implication

OSS/backend logs, raw responses, request/response snapshots, intermediate payloads, diagnostic
fields, adapter receipts, and backend-specific errors belong in Machine Evidence unless explicitly
normalized into a public contract.

Machine Evidence is for replay, resume, lineage, audit, diagnostics, and operator analysis. It is
not the user's primary output.

## 7. OCR / Layout / VLM separation

OCR path is separate from Layout path. Layout path is separate from VLM path.

PaddleOCR or OCR-only paths must not be renamed as VLM. VLM paths require explicit model provider
gates and are not introduced by OSS1.

OSS1 does not add OCR, Layout, or VLM runtime.

## 8. Transform / Enrich category guidance

Transform and Enrich are categories, not single mega-modules. Do not create `transform.py`,
`enrich.py`, `all_strategies.py`, or similarly broad modules.

Focused boundaries should remain under partitioning, chunking, embedding, extraction, table, image,
OCR, layout, VLM, provider, source, and destination packages/modules as later phases define them.

## 9. Backend adapter implications

A future OSS backend adapter must be replaceable. Backend adapter output should be normalized
before becoming public output. Backend-specific failure and diagnostic details should be recorded
as Machine Evidence.

Backend selection should eventually participate in compatibility policy covering file type,
partition strategy, chunk strategy, model/provider requirements, and destination write support.

No adapter implementation is added in OSS1.

## 10. Package ownership implications

- `zephyr-core`: future contracts, validators, canonical JSON/hash helpers, pure policy, and pure
  registries only.
- `uns-stream`: future OSS-backed document runtime adapter boundary, if implemented later.
- `zephyr-ingest`: workflow/source/destination evidence IO and orchestration.
- `it-stream`: structured flow only; no embedder/vector DB shortcut.
- `tools`: audits and gates only.
- `validation`: compact reports only.

## 11. Original EPIC -> OSS boundary crosswalk

Refreshed capability planes remain crosswalk categories only. They do not rename, replace,
supersede, or reorder EPIC-A~K.

Official EPIC names remain:

- EPIC-A: Architecture Hygiene
- EPIC-B: Controlled Local Runtime
- EPIC-C: Source Artifact System
- EPIC-D: UNS Partition / OCR / Element Normalization
- EPIC-E: Chunking System
- EPIC-F: Embedding / Vector / Destination
- EPIC-G: Enrich: Extract / Table / Image / NER
- EPIC-H: IT-stream Sync Kernel
- EPIC-I: Local Release / Observability / Operator Runtime
- EPIC-J: Model Provider / AI Runtime Kernel
- EPIC-K: Cloud Native / Kubernetes Runtime Kernel

| original EPIC | official EPIC name | OSS relevance | Zephyr-owned boundary after OSS1 |
| --- | --- | --- | --- |
| EPIC-A | Architecture Hygiene | OSS informs architecture comparison only. | Package and evidence boundaries remain Zephyr-owned. |
| EPIC-B | Controlled Local Runtime | OSS pipeline concepts may inform vocabulary. | Controlled runtime evidence stays internal and Zephyr-owned. |
| EPIC-C | Source Artifact System | OSS ingest examples may inform source adapter planning. | Source identity, record version, and provenance stay Zephyr-owned. |
| EPIC-D | UNS Partition / OCR / Element Normalization | OSS is most relevant as partition/OCR/layout reference. | Public element normalization and OCR/Layout separation stay Zephyr-owned. |
| EPIC-E | Chunking System | OSS chunk concepts inform future chunk semantics. | CH registry and Public Chunk View stay Zephyr-owned. |
| EPIC-F | Embedding / Vector / Destination | OSS embed/persist concepts inform placement only. | Provider gates, vector staging, destination identity, and receipts stay Zephyr-owned. |
| EPIC-G | Enrich: Extract / Table / Image / NER | OSS enrich examples inform extraction/table/image planning. | Enrich outputs normalize into public metadata or internal evidence. |
| EPIC-H | IT-stream Sync Kernel | OSS does not define structured sync semantics. | `it-stream` remains structured flow only and cannot shortcut embed/vector runtime. |
| EPIC-I | Local Release / Observability / Operator Runtime | OSS diagnostics may inform operator evidence. | Observability, diagnostics, jobs, and workers remain Zephyr-owned future boundaries. |
| EPIC-J | Model Provider / AI Runtime Kernel | OSS may reference provider-backed behavior. | Model provider gates remain future Zephyr-owned runtime policy. |
| EPIC-K | Cloud Native / Kubernetes Runtime Kernel | OSS does not authorize cloud runtime. | Cloud/Kubernetes remains future Zephyr-owned scope. |

## 12. Near-term route

The near-term route is:

1. `P6K-OSS1`: Unstructured OSS capability boundary audit
2. `P6K-EL1`: `PublicElementV1` / `PublicChunkV1` / `InternalElementArtifactV1` contracts
3. `P6K-CH2`: rule-based chunker strategy split / registry integration

`OSS1-MATRIX` is not a default standalone Codex phase. The capability matrix is an OSS1
acceptance item or optional `OSS1-FIX0` follow-up if incomplete.

## 13. Explicit guardrails for EL1 and CH2

EL1 may later define contracts, validators, and fixtures. CH2 may later refactor existing
rule-based chunker strategy integration. OSS1 must not implement either.

CH2 must not implement:

- similarity chunking
- contextual chunking
- table-aware chunking
- table-merging chunking
- semantic-section chunking
- model-contextual chunking
- image-or-table-description-aware chunking

Provider-dependent strategies require future model/provider gates.
