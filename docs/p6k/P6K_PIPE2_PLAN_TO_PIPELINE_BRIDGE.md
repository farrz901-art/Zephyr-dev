# P6K-PIPE2 Plan-to-Pipeline Bridge

P6K-PIPE2 follows PIPE1 because PIPE1 already proved that Zephyr can execute a narrow local,
linear, test-safe pipeline when the `PipelineRunSpecV1` is explicit. PIPE2 adds the missing bridge
from static planning or workflow compile diagnostics into that same `PipelineRunSpecV1` shape.

PIPE2 does not execute a workflow directly. It does not add a DAG runner, source runtime,
Unstructured partition/OCR execution, or live provider/destination execution. WF2 compiled
workflows remain `executable=false`. PIPE2 only decides whether a static-ready lane is eligible for
PIPE1 and, if so, generates a deterministic `local_deterministic` pipeline spec.

## Eligible paths

PIPE2 only bridges local-safe linear vector paths:

- `chunks -> deterministic_local -> vector_stager -> local_vector`
- `chunks -> fake_semantic -> vector_stager -> fake_remote_vector`
- `partition_elements|cleaned_elements|text_documents -> chunker -> embedder -> vector_stager -> local_vector`

Rejected by design:

- source execution or `uns_partitioner`
- raw file / downloader style inputs
- live OpenAI-compatible embedding
- live Weaviate-compatible destination execution
- hidden destination-side compensation

## Generated mapping

Generated step IDs are deterministic:

- `chunk`
- `embed`
- `stage`
- `write`

Provider mode is limited to:

- `deterministic_local`
- `fake_semantic`

Destinations are limited to:

- `local_vector`
- `fake_remote_vector`

The bridge requires:

- `contract_path_reachable=true`
- `module_runtime_ready=true`
- `destination_runtime_ready=true`
- `final_output=vector_payload`
- `allow_network=false`
- `allow_credentials=false`
- `allow_live_remote=false`

If any of those gates fail, PIPE2 returns a rejected bridge decision and does not generate a spec.

## Execution relationship

PIPE2 generates `PipelineRunSpecV1`. PIPE1 may execute that generated spec explicitly in tests or
audits. PIPE2 itself does not import or call the PIPE1 executor.

Generated specs can produce:

- `pipeline_spec.json`
- `pipeline_manifest.json`
- `pipeline_result.json`
- step-local artifacts under `steps/`

Ordinary PIPE2 tests remain offline:

- no network
- no credentials
- no live provider or live remote destination execution

## Next phases

- `P6K-SRC1` source artifact runtime boundary
- `P6K-VEC3` live Weaviate hardening
- `P6K-PIPE3` controlled workflow runner boundary
