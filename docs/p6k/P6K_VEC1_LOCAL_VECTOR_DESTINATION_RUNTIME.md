# P6K-VEC1 Local Vector Destination Runtime

VEC1 follows S4 because the vector path already had runtime-ready `chunker`, `embedder`, and
`vector_stager` module boundaries, but it still lacked the first destination runtime boundary that
consumes `vector_payload`.

This phase adds the first deterministic local vector destination runtime:

- `vector_payload -> local_vector_destination_write_result`
- runtime implementation in `packages/zephyr-ingest/src/zephyr_ingest/destinations/local_vector.py`
- contracts in `packages/zephyr-core/src/zephyr_core/contracts/v2/vector_destination_contracts.py`

## Boundary

The VEC1 destination is a local deterministic write boundary only.

It does not add:

- Weaviate write runtime
- Qdrant write runtime
- Pinecone write runtime
- Milvus write runtime
- network access
- credentials
- hidden chunk/embed/stage compensation
- workflow execution

## Artifacts

The runtime writes:

- `local_vector_index.jsonl`
- `local_vector_destination_manifest.json`
- deterministic destination write result metadata

It preserves and validates:

- `point_id`
- `vector_payload_id`
- vector dimensions, values, and `vector_sha256`
- text and `text_sha256`
- source refs and allowed metadata
- deterministic artifact hashes

## Idempotent local upsert

The destination uses deterministic local upsert semantics keyed by `point_id`.

- `allow_overwrite=true`: an existing point is replaced
- `allow_overwrite=false`: an existing point is kept and counted in `skipped_count`
- reruns do not duplicate points
- stable merge order is by sorted `point_id`

## Secret guard

The runtime rejects secret-looking metadata rather than silently persisting it.

- keys such as `api_key`, `token`, `password`, and similar markers are rejected
- values such as `sk-...` are rejected
- no credential env var is required

## Runtime-readiness effect

After VEC1:

- `chunker` remains runtime-ready
- `embedder` remains runtime-ready
- `vector_stager` remains runtime-ready
- `local_vector` becomes runtime-ready
- remote vector destinations remain not runtime-ready
- compiled workflows still remain `executable=false`
- workflow runtime still remains absent

## Planning meaning

For the local path:

- `file_artifact -> uns_partitioner -> chunker -> embedder -> vector_stager -> local_vector`
  Result: static planning can report `ok=true` because the contract path is reachable, the module
  chain is runtime-ready, and the local destination runtime is implemented.

For remote paths such as `weaviate`:

- contract acceptance of `vector_payload` can still be true
- remote destination runtime is still not ready
- no live vector DB write readiness is claimed

`ok=true` in VEC1 means static local planning readiness only. It does not mean workflow execution,
distributed runtime ownership, or remote vector DB upload is available.

## Non-goals

VEC1 does not add:

- live vector DB integration
- vector similarity search
- semantic embedding providers
- hidden destination-side staging
- destination-side conversion from `partition_elements`, `chunks`, or `embedded_chunks`

## Next phases

- `P6K-EMB1 semantic embedding provider adapter`
- `P6K-VEC2 remote vector destination adapter`
