## P6K-UNS2-S2.5 Core/UNS Runtime Boundary

UNS2-S2 landed the correct first standalone chunker behavior, but it did so in a temporary location
inside `zephyr-core/contracts/v2`. S2.5 exists to put that runtime back on the intended long-term
package boundary without changing behavior.

Responsibility after S2.5:

- `zephyr-core`: contracts, schemas, validators, receipts, manifests, diagnostics, registries
- `uns-stream`: partition runtime, chunking runtime, and future UNS transform/enrich runtime
- `it-stream`: structured record/state/log sync runtime
- `zephyr-ingest`: CLI, runner, orchestration, and delivery glue

The rule-based chunker runtime now lives in:

- `packages/uns-stream/src/uns_stream/chunking/rule_based.py`

The stable contract surfaces remain in core:

- `ChunkV1`
- `ChunkSourceRefV1`
- `ChunkingConfigV1`
- `ChunkManifestV1`
- `ChunkingResultV1`
- `ModuleRunReceiptV1`
- `ModuleRuntimeContractV1`
- `ChunkingStrategyPolicyV1`

Core keeps a temporary compatibility wrapper at:

- `packages/zephyr-core/src/zephyr_core/contracts/v2/rule_based_chunker.py`

That wrapper is import/re-export only. New runtime code should import from
`uns_stream.chunking.rule_based`. Real UNS runtime implementation should not be added to
`zephyr-core/contracts/v2` again.

S2.5 changes package ownership only. It does not change chunker behavior:

- supported strategies remain `by_title`, `by_character`, `by_page`
- deferred strategies remain `similarity`, `contextual_chunker`, `table_merging`
- chunk IDs remain deterministic
- `chunks.jsonl` and `chunk_manifest.json` formats remain unchanged
- `ModuleRunReceiptV1` output remains unchanged

S2.5 does not add:

- embedder runtime
- vector stager runtime
- enrichment runtime
- workflow runtime
- executable compiled workflows
- destination compensation

Vector destinations still reject raw `partition_elements`. `CompiledWorkflowPlanV1.executable`
remains `False`. Destination-side hidden chunk/embed/stage compensation remains forbidden.

Next likely phases:

- `P6K-QA1` repository architecture debt audit
- `P6K-WF3` runtime-readiness integration
- `P6K-UNS2-S3` deterministic local embedder boundary
