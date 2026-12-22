## P6K-UNS2-S2 Rule-based Chunker

UNS2-S2 follows UNS2-S0/S1 by landing the first real standalone UNS module runtime while keeping
the rest of the UNS2 roadmap contract-first. `CompiledWorkflowPlanV1.executable` remains `False`.
This phase adds a deterministic local chunker only; it does not add workflow execution, embedder
runtime, vector staging runtime, enrichment runtime, or destination-side compensation.

The chunker is an explicit module boundary:

- input artifact kinds: `partition_elements`, `cleaned_elements`, `text_documents`
- output artifact kind: `chunks`
- persisted artifacts: `chunks.jsonl`, `chunk_manifest.json`
- runtime evidence: `ModuleRunReceiptV1`

Supported rule-based strategies in S2:

- `by_title`
- `by_character`
- `by_page`

Deferred strategies remain deferred:

- `similarity`
- `contextual_chunker`
- `table_merging`

The chunker is deterministic and local:

- no model
- no network
- no external service
- no credentials
- deterministic chunk IDs
- deterministic `chunks_sha256`
- deterministic `config_sha256`

`ChunkV1`, `ChunkManifestV1`, `ChunkingConfigV1`, and `ChunkingResultV1` define the stable
artifact boundary. `chunks.jsonl` stores one `ChunkV1` per line. `chunk_manifest.json` records the
strategy, chunk count, config hash, chunk file hash, source artifact identity, and workflow/run
context needed to audit or replay chunk generation.

Chunk placement rules from UNS2-S0/S1 still apply. Chunking is not allowed to happen implicitly in
partitioning, workflow compile, or destination delivery. Vector destinations still reject raw
`partition_elements`; vector paths still require later explicit `embedder` and `vector_stager`
phases before they can become runtime-ready.

UNS2-S2 does not implement:

- workflow runtime
- executable compiled workflows
- embedder runtime
- vector stager runtime
- similarity/contextual/table-merging chunkers
- extraction runtime
- NER/runtime enrichment
- Docker OCR worker
- Paddle OCR production path changes
- destination compensation

Next likely phases:

- `P6K-UNS2-S3` deterministic local embedder boundary
- `P6K-WF3` runtime-readiness integration
- `P6K-VEC1` vector destination runtime
- `P6K-ENRICH1` enrichment modules
