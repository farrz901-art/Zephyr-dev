## P6K-EMB1 Semantic Embedding Provider Adapter

EMB1 follows VEC1 because Zephyr now has a complete local vector chain:
`chunks -> embedded_chunks -> vector_payload -> local_vector`.
The next boundary is not execution. It is provider selection and provider-readiness evidence for the
embedder.

### Scope

EMB1 adds an embedding provider adapter boundary with three explicit provider modes:

- `deterministic_local`
- `fake_semantic`
- `openai_compatible`

The default remains `deterministic_local`.
It stays stable for local, dev, test, and contract validation.

EMB1 does not add:

- OpenAI SDK
- Ollama install
- model download
- torch
- paddle
- transformers
- sentence-transformers
- default network embedding
- workflow runtime
- remote vector destination runtime

### Provider modes

`deterministic_local` remains the default provider.
It is runtime-ready, deterministic, dependency-free, requires no credentials, and does not use the
network.

`fake_semantic` exists to prove semantic-provider-shaped batching, readiness, error handling, and
artifact behavior without any live service.
It is runtime-ready, deterministic, dependency-free, requires no credentials, and does not use the
network.

`openai_compatible` is an opt-in adapter boundary only.
It is disabled by default.
It uses Python stdlib HTTP only.
It is not the default provider.
It becomes provider-runtime-ready only when explicit config and credential-readiness checks pass.
Ordinary tests do not call the network.

### Provider readiness vs module readiness

Module readiness and provider readiness are different.

- Module readiness answers whether the embedder boundary exists in Zephyr.
- Provider readiness answers whether a selected provider configuration is runnable.

After EMB1:

- the `embedder` module remains runtime-ready at module level because `deterministic_local` and
  `fake_semantic` are runnable
- `deterministic_local` provider readiness is true
- `fake_semantic` provider readiness is true
- `openai_compatible` provider readiness is false by default

Planner and compile semantics must not assume live semantic-provider readiness unless the config
explicitly selects that provider and its readiness checks pass.

### Credentials and redaction

`openai_compatible` reads credentials only from an explicit env-var name when `live_enabled=true`.
Actual API-key values are not serialized into:

- `embedding_manifest.json`
- `embedded_chunks.jsonl`
- receipts
- audit reports
- error messages

Base URLs with embedded credentials are rejected.
Secret-looking metadata is rejected.
Authorization material is redacted from boundary-visible data.

### Batching and artifacts

The semantic provider adapter preserves the existing embedder artifact boundary:

- `embedded_chunks.jsonl`
- `embedding_manifest.json`
- `ModuleRunReceiptV1`

Provider batching is explicit through `batch_size`.
Output order remains aligned with input chunk order even when provider requests are split into
multiple batches.

Manifest metadata records provider-facing facts such as:

- `provider_id`
- `model`
- `semantic_provider`
- `live_enabled`
- `requires_network`
- `requires_credentials`
- `credentials_ready`
- `provider_runtime_ready`
- `provider_request_count`
- `provider_response_item_count`

### Downstream compatibility

Semantic-provider output is still `embedded_chunks`.
That output can feed:

- S4 `vector_stager`
- VEC1 `local_vector`

Remote vector destinations remain separate work.
EMB1 does not make remote vector destinations runtime-ready.

Compiled workflows still remain `executable=false`.
EMB1 does not add workflow execution.

### Next phases

- `P6K-VEC2 remote vector destination adapter`
- `P6K-PIPE1 pipeline execution boundary`
- optional `P6K-EMB2 live provider hardening`
