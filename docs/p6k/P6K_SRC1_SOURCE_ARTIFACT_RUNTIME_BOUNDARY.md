# P6K-SRC1 Source Artifact Runtime Boundary

SRC1 follows PIPE2 because PIPE1 and PIPE2 already define how safe local pipelines are specified and executed once a `PipelineInputArtifactV1` exists. SRC1 adds the missing safe source boundary that produces that input artifact without claiming a broader source connector runtime.

SRC1 is a source artifact boundary, not a source connector platform. It supports only local and inline test-safe inputs:

- `inline_text_documents`
- `inline_partition_elements`
- `inline_chunks`
- `local_text_file`
- `existing_chunk_records`
- `existing_vector_records`

Local `.txt`, `.md`, and `.markdown` files are read as `text_documents` only. SRC1 does not run Unstructured partitioning, OCR, PDF parsing, image parsing, DOCX parsing, directory crawling, network reads, or credential-based source access.

Inline payloads are normalized into Zephyr-owned artifacts. `existing_chunk_records` are normalized into `chunks` when they carry chunk text and metadata. `existing_vector_records` are preserved as `existing_vector` artifacts and are not misclassified as raw documents, partition elements, or chunks.

Pipeline mapping is explicit. SRC1 maps safe outputs into `PipelineInputArtifactV1` for `text_documents`, `partition_elements`, and `chunks`. `existing_vector_records` remain deferred for pipeline execution because vector-native source material needs a future vector-source bridge rather than implicit repartition, rechunk, or re-embed behavior.

Safe SRC1 outputs can feed PIPE2 and then PIPE1:

- `local_text_file -> text_documents -> chunker -> deterministic_local -> vector_stager -> local_vector`
- `inline_chunks -> chunks -> deterministic_local -> vector_stager -> local_vector`
- `existing_chunk_records -> chunks -> fake_semantic -> vector_stager -> fake_remote_vector`

SRC1 keeps pipeline execution separate. It does not execute workflow runtime, does not make compiled workflows executable, and does not insert hidden partition/chunk/embed/stage steps.

Next phases:

- `P6K-SRC2 local file artifact to partition boundary`
- `P6K-PIPE3 controlled workflow runner boundary`
- `P6K-VEC3 live Weaviate hardening`
