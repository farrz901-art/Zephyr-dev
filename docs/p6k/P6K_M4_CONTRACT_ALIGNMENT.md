# P6K-M4 Contract Alignment

## Why M4 Exists

M3.5 established four hard facts:

- Zephyr has UNS/IT flow family and two processing capability lines.
- Zephyr does not currently have workflow-level dual-flow orchestration runtime.
- Zephyr does not currently expose first-class `OCRRegions`, `CleanedElements`, `Chunks`,
  `EmbeddedChunks`, or `StagedPayload`.
- Zephyr destinations must not become hidden compensators for chunking, embedding, or staging.

M4 exists to turn those facts into explicit contracts and deterministic diagnostics.

M4 is contract/diagnostic only.

M4 does not add:

- workflow runtime
- workflow DAG execution
- planner auto-completion runtime
- chunker/embedder/stager runtime
- Docker OCR worker
- Paddle Chinese production runtime

## Current Architecture Fact

Current Zephyr has UNS/IT flow family and two processing capability lines.

- `uns-stream` is the document partition/OCR/profile/runtime path.
- `it-stream` is the structured record/state/log and checkpoint/resume path.

Current Zephyr does not have a confirmed workflow-level dual-flow orchestration model.

M4 therefore defines boundaries and mismatch reporting without claiming that workflow lanes,
workflow nodes, or planner runtime already exist.

## Artifact / Content Taxonomy

M4 adds a stable artifact/content taxonomy in
`packages/zephyr-core/src/zephyr_core/contracts/v2/artifact_contracts.py`.

The registry distinguishes:

- current landed contracts such as `partition_elements`, `structured_record`,
  `package_event`, `package_document`, `package_object`, and `destination_write_result`
- future boundary contracts such as `ocr_regions`, `cleaned_elements`, `chunks`,
  `embedded_chunks`, `vector_payload`, and `staged_payload`

Important rule:

- `partition_elements` is represented today by `PartitionResult / ZephyrElement`
- `ocr_regions`, `cleaned_elements`, `chunks`, `embedded_chunks`, and `staged_payload`
  are not overclaimed as current runtime contracts

## Source Artifact Boundary

M4 adds source artifact taxonomy in
`packages/zephyr-core/src/zephyr_core/contracts/v2/source_artifact_contracts.py`.

This clarifies the difference between:

- current landed source families such as `raw_file`, `structured_record`, `database_row`,
  `api_record`, and `message_event`
- future source boundary concepts such as `downloaded_asset`, `existing_chunk`,
  and `existing_vector`

This is a taxonomy layer, not a source connector rewrite.

## Module IO Contracts

M4 adds module declarations in
`packages/zephyr-core/src/zephyr_core/contracts/v2/module_contracts.py`.

These declarations answer:

- what a module accepts
- what it produces
- whether it is currently implemented
- whether it is only a future auto-insertable planning concept

Examples:

- `uns_partitioner`: `file_artifact/downloaded_asset -> partition_elements`
- `chunker`: `partition_elements/cleaned_elements/text_documents -> chunks`
- `embedder`: `chunks -> embedded_chunks`
- `vector_stager`: `embedded_chunks -> vector_payload`

Important:

- `chunker`, `embedder`, and `vector_stager` are declared
- they are not implemented in M4

## Destination Required Input Contracts

M4 adds destination input contracts in
`packages/zephyr-core/src/zephyr_core/contracts/v2/destination_contracts.py`.

Examples:

- `kafka` prefers `package_event`
- `webhook` prefers `package_event`
- `opensearch` prefers `package_document`
- `weaviate` prefers `vector_payload` and accepts `embedded_chunks`

Critical invariant:

- `hidden_compensation_allowed = false`

That means a destination must not silently compensate for missing upstream work by internally
chunking, embedding, staging, or converting partition output into a vector-ready payload.

## Diagnostics

M4 adds pure diagnostics in
`packages/zephyr-core/src/zephyr_core/contracts/v2/contract_diagnostics.py`.

This makes Zephyr able to report boundary mismatches explicitly.

Example:

- current output: `partition_elements`
- destination: `weaviate`
- result: error
- missing modules: `chunker`, `embedder`, `vector_stager`

Other examples:

- `package_event -> kafka`: ok
- `package_document -> opensearch`: ok
- `partition_elements -> webhook`: not ok, requires package-event packaging step

## Planner Clarification

Planner auto-insertion is a future compile-time planning concept.

It does not mean destination runtime compensation.

Correct future shape:

`PDF -> partition -> chunker -> embedder -> vector_stager -> vector destination`

Incorrect shape:

`VectorDestination.write(PartitionResult)` and then silently chunk/embed/stage internally.

M4 only defines the contracts needed to explain that mismatch.

## What M4 Does Not Implement

M4 does not implement:

- `OCRRegions -> CleanedElements` runtime
- chunker runtime
- embedder runtime
- staging runtime
- vector DB delivery rewrite
- workflow runtime
- workflow DAG execution
- Docker OCR worker
- Paddle Chinese runtime integration

## Future Phases Implied By M4

- `P6K-WF1`: workflow contract and planner design
- `P6K-VEC1`: vector source/destination contract specialization
- `P6K-UNS2`: chunker/embedder/staging contracts to runtime landing
- `P6K-OCR2`: Docker OCR worker and OCR-region postprocess
- `P6K-ENRICH1`: table/image description and table-to-html modules

M4 is the alignment gate that makes those later phases diagnosable before they are executable.
