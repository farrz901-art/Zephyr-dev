# Zephyr Public Output and Machine Evidence View

## 1. Purpose

This document formalizes Zephyr's Public Elements View vs Machine Evidence View split before any
further chunker runtime work. ART1 records this boundary because CH2 will touch rule-based chunker
structure and registry integration; those changes must not proceed until Zephyr clearly separates
user/downstream-facing element and chunk outputs from internal run evidence.

This is architecture guidance only. It does not implement contracts, validators, fixtures, runtime
code, adapters, chunking behavior, OCR/Layout/VLM runtime, model providers, destinations, jobs,
workers, webhooks, or observability.

## 2. Non-goals

ART1 does not:

- implement `PublicElementV1`, `PublicChunkV1`, or `InternalElementArtifactV1` contracts
- implement validators or fixtures for public/internal element contracts
- implement chunker runtime changes
- implement OSS adapter changes
- add OCR, Layout, or VLM runtime
- add model provider runtime
- add destination write runtime
- add job, worker, webhook, or observability runtime
- add dependencies or modify `uv.lock`
- implement CH2 or any later chunking algorithm phase

## 3. Definitions

- Public Elements View: the user/downstream-facing product surface for normalized document elements.
  It should align with Unstructured-style element concepts while using Zephyr-owned contracts.
- Public Chunk View: the user/downstream-facing surface for chunks derived from public elements. It
  must preserve chunk semantics without exposing Zephyr run ledgers as the primary output.
- Machine Evidence View: internal operational evidence used for replay, resume, lineage, audit,
  diagnostics, destination analysis, and operator inspection.
- Internal Element Artifact: a Zephyr-owned internal artifact that may preserve backend details,
  transformation evidence, provenance, hashes, or diagnostic fields that are not public top-level
  element fields.
- Public-ish artifact: a current artifact that contains user/data payloads, but whose final public
  contract is not yet formalized.
- Backend artifact: an artifact shaped by a backend or adapter implementation, such as OSS
  partition output or destination request/response evidence. Backend artifacts may inform public
  outputs but are not automatically public contracts.
- Destination write evidence: internal evidence that records destination write intent, request,
  response, idempotency identity, receipt, or write result. It is machine evidence, not the user's
  primary output.

## 4. Public Elements View target shape

The target Public Elements View should use an Elements-first shape:

- `type`
- `element_id`
- `text`
- `metadata`
- `embeddings` as an optional top-level field

Zephyr-only operational fields must not pollute the public top level. Run ids, pipeline ids,
lineage ids, artifact registry ids, retry decisions, internal hashes, and diagnostic-only facts
belong in Machine Evidence unless a future public contract explicitly promotes a field.

Enriched fields should prefer `metadata` unless a future contract explicitly promotes them. Public
View is the user-facing product surface; Machine Evidence remains internal support evidence.

## 5. Public metadata guidance

Public metadata should be stable, useful to downstream users, and separable from internal run
machinery. Candidate metadata includes:

- `page_number`
- `filename`
- `filetype`
- `languages`
- `coordinates`
- `parent_id`
- `data_source`
- `text_as_html`
- `image_base64`
- `entities`
- `extracted_data`
- `record_id`, as future source identity metadata
- `record_version`, as future source identity metadata
- permissions snapshot, as future source/access metadata

Metadata may carry backend-derived facts only after Zephyr normalizes them into a stable public
meaning. Backend-native debug payloads and operational ledgers should stay internal.

## 6. Public Chunk View guidance

Future chunk work must account for Unstructured-style chunk semantics and output shape, including:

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
- `by_similarity` dependency on an embedding provider
- contextual chunking dependency on an LLM provider

Current `by_title`, `by_character`, and `by_page` remain bootstrap runtime-ready strategies. They
are not full Unstructured chunking parity, and CH2 must not pretend that they are.

## 7. Machine Evidence View artifact taxonomy

Machine Evidence artifacts are internal operational, replay, lineage, diagnostic, and operator
artifacts. The current and planned evidence taxonomy includes:

- `controlled_workflow_run_spec.json`
- `controlled_workflow_manifest.json`
- `controlled_workflow_result.json`
- `pipeline_manifest.json`
- `pipeline_result.json`
- pipeline step result/output files under `pipeline/steps/`
- `artifact_registry.json`
- `run_lineage.json`
- `diagnostics.json`
- `failure_classification.json`
- `retry_decision.json`
- `retry_plan.json`
- `destination_write_manifest.json`
- `destination_write_result.json`

Machine Evidence is for replay, resume, lineage, audit, diagnostics, and operator analysis. It is
not the user-facing primary output.

## 8. Current artifact classification

| current artifact | current role | future category | ART1 guidance |
| --- | --- | --- | --- |
| partition element payloads and partition manifests | partition output and evidence | public-ish payload plus machine evidence | Element payloads should feed Public Elements View; manifests stay Machine Evidence. |
| `chunks.jsonl` / `chunk_manifest.json` | chunk payload plus chunk evidence | public-ish chunk payload plus machine evidence | Chunk payloads should feed Public Chunk View; manifests stay Machine Evidence. |
| `embedded_chunks.jsonl` / `embedding_manifest.json` | embedded payload plus embedding evidence | public-ish payload plus machine evidence | Embeddings may be public top-level when contract allows; manifests stay internal. |
| `vector_payload.jsonl` / `vector_payload_manifest.json` | staged vector payload and staging evidence | backend/destination input plus machine evidence | Staging is not a public output contract by itself. |
| `local_vector_index.jsonl` / `local_vector_destination_manifest.json` | local destination output and evidence | backend artifact plus machine evidence | Destination storage details are not primary public element output. |
| `remote_vector_request.json` / `remote_vector_response.json` / `remote_vector_destination_manifest.json` | controlled remote destination adapter evidence | machine evidence | Request/response/manifest artifacts remain internal destination write evidence. |
| controlled workflow manifests/results | controlled workflow run evidence | machine evidence | Used for replay/resume/audit, not public output. |
| pipeline manifests/results | local pipeline execution evidence | machine evidence | Used for operator and reproducibility analysis, not public output. |
| artifact registry / run lineage / retry artifacts | lineage and failure/retry evidence | machine evidence | Internal registry, lineage, classification, decision, and plan artifacts. |

## 9. Package ownership implications

- `zephyr-core`: contracts, validators, canonical JSON/hash helpers, pure policy, and pure
  registries only. It must not own IO runtime.
- `uns-stream`: partition, chunk, embed, vector staging, and adjacent non-structured processing
  runtime. It owns current concrete UNS chunking runtime and registry integration.
- `zephyr-ingest`: source runtime, destination runtime, local pipeline execution, workflow evidence
  IO, replay/resume integration, artifact registry IO, failure/retry IO, queue/lock/replay/DLQ, and
  operator surfaces.
- `it-stream`: structured flow boundaries only. It must not become an embedder runtime, vector DB
  runtime, or shortcut around the explicit bridge/staging path.
- `tools`: audits, gates, and maintenance scripts only; not product runtime.
- `validation`: compact phase reports and bounded evidence only; no bulky default artifacts.

Destinations must not secretly chunk, embed, or stage. Machine Evidence must not be presented as
the user's primary output.

## 10. Original EPIC -> refreshed capability planes crosswalk

Refreshed capability planes are crosswalk categories only. They do not rename, replace, supersede,
or reorder EPIC-A~K.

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

| original EPIC | official EPIC name | refreshed capability planes touched | ART1 implication |
| --- | --- | --- | --- |
| EPIC-A | Architecture Hygiene | QA/Compatibility Plane, Machine Evidence Plane | Keep the output/evidence split explicit in architecture docs and audits. |
| EPIC-B | Controlled Local Runtime | Machine Evidence Plane, Job Runtime Plane | Controlled run manifests remain internal evidence, not public output. |
| EPIC-C | Source Artifact System | Source Identity Plane, Backend Adapter Plane | Future source `record_id` and `record_version` should feed public metadata while source evidence stays internal. |
| EPIC-D | UNS Partition / OCR / Element Normalization | Public Output Plane, OCR/Layout/VLM Plane, Backend Adapter Plane | Partitioned elements should feed Public Elements View; OCR/Layout/VLM remain separate lines. |
| EPIC-E | Chunking System | Public Output Plane, Chunk Semantics Plane | CH2 must preserve bootstrap strategies while planning for public chunk semantics. |
| EPIC-F | Embedding / Vector / Destination | Public Output Plane, Destination Write Plane, Model Provider Plane | Public embeddings are optional top-level fields; vector/destination evidence stays internal. |
| EPIC-G | Enrich: Extract / Table / Image / NER | Public Output Plane, OCR/Layout/VLM Plane, Model Provider Plane | Enrichment fields usually belong in public metadata unless future contracts promote them. |
| EPIC-H | IT-stream Sync Kernel | Source Identity Plane, Backend Adapter Plane | IT source identity may feed metadata; IT must not call embedder/vector DB runtime directly. |
| EPIC-I | Local Release / Observability / Operator Runtime | Machine Evidence Plane, Job Runtime Plane, Worker/Performance Plane | Operator diagnostics remain Machine Evidence. |
| EPIC-J | Model Provider / AI Runtime Kernel | Model Provider Plane, OCR/Layout/VLM Plane, QA/Compatibility Plane | Provider-backed semantics remain gated and future-owned, not added by ART1. |
| EPIC-K | Cloud Native / Kubernetes Runtime Kernel | Worker/Performance Plane, Job Runtime Plane, QA/Compatibility Plane | Cloud/worker runtime remains future scope and does not affect ART1. |

## 11. Near-term migration route

The near-term route is exactly:

1. `P6K-ART1`: Public Elements View / Machine Evidence View boundary
2. `P6K-OSS1`: Unstructured OSS capability boundary audit
3. `P6K-EL1`: `PublicElementV1` / `PublicChunkV1` / `InternalElementArtifactV1` contracts
4. `P6K-CH2`: rule-based chunker strategy split / registry integration

`ART2`, `ART3`, `ART4`, `OSS1-MATRIX`, `EL1-VAL1`, and `EL1-AUDIT1` are not default standalone
Codex phases. They may be treated as acceptance criteria or optional FIX follow-ups if review finds
gaps.

## 12. Explicit CH2 guardrails

CH2 must not implement:

- similarity chunking
- contextual chunking
- table-aware chunking
- table-merging chunking
- semantic-section chunking
- model-contextual chunking
- image/table-description-aware chunking
- provider calls
- OCR, Layout, or VLM runtime
- Machine Evidence leakage into Public View
