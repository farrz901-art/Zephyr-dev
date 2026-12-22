# P6K-UNS2-S4 Vector Stager Boundary

S4 follows S3 because the vector path already had a runtime-ready `chunker` and deterministic local
`embedder`, but it still lacked the standalone boundary that converts `embedded_chunks` into a
destination-neutral vector payload.

This phase adds the first standalone vector stager runtime:

- `embedded_chunks -> vector_payload`
- runtime implementation in `packages/uns-stream/src/uns_stream/vector_staging/payload.py`
- contracts in `packages/zephyr-core/src/zephyr_core/contracts/v2/vector_payload_contracts.py`

## Boundary

The S4 vector stager is a generic payload-preparation boundary only.

It does not add:

- Weaviate write runtime
- Qdrant write runtime
- Pinecone write runtime
- Milvus write runtime
- network access
- credentials
- hidden destination-side staging
- workflow execution

## Artifacts

The runtime writes:

- `vector_payload.jsonl`
- `vector_payload_manifest.json`
- `ModuleRunReceiptV1`

All outputs are deterministic:

- `vector_payload_id`
- `point_id`
- vector payload hashes
- config hashes
- artifact hashes

The payload format is destination-neutral:

- payload format: `generic_vector_payload_v1`
- no destination-specific collection/class/namespace fields
- no vector DB upload side effects

## Metadata and secret guard

The stager supports:

- `metadata_mode="preserve"`
- `metadata_mode="minimal"`
- `metadata_mode="none"`

Secret-looking metadata is rejected rather than silently passed through. S4 keeps the boundary
safe by failing on keys or values that resemble API keys, tokens, passwords, or similar secrets.

## Runtime-readiness effect at S4 closeout

At S4 closeout:

- `chunker` remains runtime-ready
- `embedder` remains runtime-ready
- `vector_stager` becomes runtime-ready
- vector destinations still reject raw `partition_elements`
- vector destinations still reject raw `chunks`
- vector destinations still reject raw `embedded_chunks`
- vector destination runtime remained a separate future boundary
- compiled workflows still remain `executable=false`

In practical dry-run terms:

- `file_artifact -> uns_partitioner -> weaviate`
  Result: still blocked because raw `partition_elements` are not accepted.
- `file_artifact -> uns_partitioner -> chunker -> weaviate`
  Result: still blocked because raw `chunks` are not accepted.
- `file_artifact -> uns_partitioner -> chunker -> embedder -> vector_stager -> weaviate`
  Result: statically planning-ready if the destination contract accepts `vector_payload`, but still
  not executable and still not a vector DB upload runtime.

`ok=true`, when shown at S4 closeout, means static planning readiness only. It does not mean
workflow execution, destination execution, or live vector DB integration exists.

## Later follow-on

`P6K-VEC1` subsequently added the deterministic local `local_vector` destination runtime for
`vector_payload -> local_vector_destination_write_result`. This S4 document remains accurate as the
S4 closeout state; remote vector DB runtime is still outside its scope.

## Next possible phases

- `P6K-VEC1 vector destination runtime boundary`
- `P6K-EMB1 semantic embedding provider adapter`
