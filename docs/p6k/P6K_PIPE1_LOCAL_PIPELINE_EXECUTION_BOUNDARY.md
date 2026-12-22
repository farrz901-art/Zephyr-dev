# P6K-PIPE1 Local Pipeline Execution Boundary

PIPE1 follows VEC2 because the repository now has a complete local-safe runtime chain for chunks to vectors and for vectors to local or fake-remote destinations. PIPE1 adds a narrow executor for that already-landed surface. It is not a workflow runtime, not a DAG executor, and not a source execution layer.

Supported PIPE1 paths are explicit and linear:
- `chunks -> deterministic_local -> vector_stager -> local_vector`
- `chunks -> fake_semantic -> vector_stager -> fake_remote_vector`
- `partition_elements -> chunker -> deterministic_local -> vector_stager -> local_vector`

PIPE1 does not execute source connectors. It does not execute Unstructured partition or OCR. It does not call OpenAI live providers or Weaviate live destinations. Ordinary tests stay offline and credential-free.

The executor enforces strict step input/output artifact matching. It does not auto-insert chunker, embedder, or vector stager. Destinations still do not accept `partition_elements`, `chunks`, or `embedded_chunks` directly. Hidden compensation remains forbidden.

Artifacts are written under a deterministic step layout:
- `pipeline_manifest.json`
- `pipeline_result.json`
- `steps/001_<step_id>_<runtime_id>/...`

Each executed step also writes `step_output.json` and `step_result.json`, alongside the runtime-owned artifacts such as `embedded_chunks.jsonl`, `vector_payload.jsonl`, `local_vector_index.jsonl`, or fake-remote request/response artifacts.

Failure is localized by `step_id`. Preflight validation rejects invalid chains, unsupported runtimes, live provider/destination attempts, and secret-like config/metadata before runtime execution.

WF2 compiled workflows remain `executable=false`. PIPE1 is a separate local pipeline boundary and does not make compiled workflow plans executable.

Next phases:
- `P6K-PIPE2 plan-to-pipeline bridge`
- `P6K-VEC3 live Weaviate hardening`
- `P6K-SRC1 source artifact runtime boundary`
