# P6K-UNS2-S3 Deterministic Local Embedder

S3 follows WF3 because WF3 made runtime-readiness visible in planning and compile diagnostics, but
the vector path still had no concrete embedder runtime behind the declared boundary.

This phase adds the first standalone embedder module runtime as a bounded local implementation:

- `chunks -> embedded_chunks`
- provider: `deterministic_local`
- model: `deterministic-hash-v1`
- runtime implementation in `packages/uns-stream/src/uns_stream/embedding/deterministic.py`
- contracts in `packages/zephyr-core/src/zephyr_core/contracts/v2/embedding_contracts.py`

## Boundary

The deterministic local embedder is a contract and artifact boundary proof, not a semantic
production embedding provider.

It does not add:

- model download
- external API calls
- credentials
- network access
- `torch`
- `paddle`
- `openai`
- `transformers`
- `sentence-transformers`

## Artifacts

The runtime writes:

- `embedded_chunks.jsonl`
- `embedding_manifest.json`
- `ModuleRunReceiptV1`

All outputs are deterministic:

- embedding vectors
- embedded chunk IDs
- vector hashes
- config hashes
- artifact hashes

The vectors are local hash-derived vectors intended for local/dev/test pipeline validation only.
They are not suitable as a semantic retrieval quality claim.

## Runtime-readiness effect at S3 closeout

At S3 closeout:

- `chunker` remains runtime-ready
- `embedder` becomes runtime-ready for the deterministic local boundary
- `vector_stager` remains not runtime-ready
- vector destinations still reject raw `partition_elements`
- vector destinations still reject raw `chunks`
- the vector path is still not fully runtime-ready
- compiled workflows still remain `executable=false`

In practical WF3 terms:

- `file_artifact -> uns_partitioner -> weaviate`
  Result: still blocked.
- `file_artifact -> uns_partitioner -> chunker -> weaviate`
  Result: still blocked because `chunks` are not a vector-destination-ready artifact.
- `file_artifact -> uns_partitioner -> chunker -> embedder -> vector_stager -> weaviate`
  Result: contract path reachable, runtime still blocked only on `vector_stager`.

Planner and compile diagnostics remain static. They do not execute the embedder runtime.

## Later follow-on

`P6K-UNS2-S4` subsequently made `vector_stager` runtime-ready and introduced the
`embedded_chunks -> vector_payload` boundary. This S3 document remains accurate as the S3 closeout
state, but it is no longer the current full vector-path readiness truth.

## Next phase

- `P6K-UNS2-S4 vector stager boundary`
- then vector destination integration
