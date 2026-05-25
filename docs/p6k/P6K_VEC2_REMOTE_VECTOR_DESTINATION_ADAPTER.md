# P6K-VEC2 Remote Vector Destination Adapter

## Summary

P6K-VEC2 follows VEC1 and EMB1 by adding the first remote vector destination adapter boundary without turning live remote writes on by default.

The accepted transform remains:

- `vector_payload -> remote_vector_destination_write_result`

VEC2 adds two destination adapters:

- `fake_remote_vector`
- `weaviate_compatible`

`local_vector` remains the stable local destination boundary from VEC1.

## What VEC2 Adds

- Remote vector destination contracts in `zephyr-core`
- Remote destination registry and readiness diagnostics
- A deterministic `fake_remote_vector` adapter for ordinary tests
- An opt-in `weaviate_compatible` adapter boundary in `zephyr-ingest`
- Request/response batching semantics
- Remote destination manifest and request/response artifacts
- Credential readiness checks and secret redaction rules

## What VEC2 Does Not Add

- No default network call
- No ordinary network tests
- No `weaviate-client`, `qdrant-client`, `pinecone-client`, or `pymilvus` dependency
- No hidden chunk/embed/stage compensation
- No workflow runtime
- No executable compiled workflows
- No live Qdrant, Pinecone, or Milvus adapter

## Destination Modes

### `local_vector`

- Remains `runtime_ready=true`
- Deterministic local file-backed destination boundary
- Still the main stable local destination path

### `fake_remote_vector`

- `runtime_ready=true`
- No network
- No credentials
- Deterministic accepted or partial-failure test path
- Used in ordinary CI and audits

### `weaviate_compatible`

- Contract and adapter boundary exist
- Disabled by default
- `runtime_ready=false` by default
- `runtime_ready=true` only with explicit `live_enabled=true`, valid endpoint, and credential readiness
- Uses Python stdlib HTTP only
- Ordinary tests use stubbed HTTP only

## Artifacts

VEC2 writes deterministic JSON artifacts:

- `remote_vector_destination_manifest.json`
- `remote_vector_request.json`
- `remote_vector_response.json`

The manifest records:

- destination id
- collection name
- readiness-related metadata
- attempted / accepted / skipped / failed counts
- request / response / config hashes

Secrets are never serialized into these artifacts.

## Readiness vs Live Write

VEC2 separates static destination knowledge from live-write readiness.

- `fake_remote_vector` is statically ready and execution-ready in ordinary tests
- `weaviate_compatible` is known to the planner and registry, but not live-ready by default
- Explicit config/env readiness can become true without making a network call

This is adapter-boundary readiness, not production hardening.

## Input Guardrails

Remote vector adapters accept only:

- `vector_payload`

They reject:

- `partition_elements`
- `chunks`
- `embedded_chunks`

No destination-side chunking, embedding, or vector staging is allowed.

## Partial Failure Mapping

VEC2 introduces remote response mapping for:

- full success
- partial failure
- full failure

The fake adapter can simulate partial failure deterministically for tests.
The Weaviate-compatible adapter parses stubbed response payloads into Zephyr-owned response records.

## Planning State After VEC2

- `local_vector` remains static-ready
- `fake_remote_vector` can be static-ready
- `weaviate_compatible` is known but default `runtime_ready=false`
- old remote vector destinations such as `weaviate` remain not live-ready by default
- compiled workflows remain `executable=false`

If planning shows `ok=true` for a local or fake path, that still does not mean workflow execution exists.

## Next Phases

- `P6K-PIPE1` pipeline execution boundary
- `P6K-VEC3` live Weaviate hardening
- `P6K-QDR1` Qdrant adapter boundary
