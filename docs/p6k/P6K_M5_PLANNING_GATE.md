# P6K-M5 Planning Gate

P6K-M5 exists because M4 added contract registries and mismatch diagnostics, but it did not yet answer whether a user-selected chain is both contractually reachable and currently runnable.

M5 is a dry-run planning gate only. It does not execute workflows, destinations, chunkers, embedders, stagers, OCR workers, or planner runtime.

## Core rule

`contract_path_reachable != runtime_ready`

- `contract_path_reachable=true` means the declared source, selected modules, optional dry-run auto-inserted modules, and destination contracts can form a valid artifact path.
- `runtime_ready=true` means every step on that path is currently implemented.
- `ok=true` requires both conditions above and a destination-accepted final output.

## Dry-run semantics

M5 distinguishes:

- selected modules: modules explicitly chosen by the user/operator
- auto-inserted dry-run modules: contract-only planner suggestions shown in the diagnostic result
- implemented modules: steps whose `currently_implemented=true`
- future modules: steps whose contracts exist but whose runtime is not implemented

Auto insertion in M5 is diagnostic only. It does not execute a planner and it does not modify runtime behavior.

## Hidden compensation remains forbidden

Destinations must not silently compensate for missing upstream work.

Correct dry-run message:

- `file_artifact -> uns_partitioner -> weaviate`
- current output: `partition_elements`
- required future modules: `chunker`, `embedder`, `vector_stager`

Incorrect runtime behavior:

- Weaviate destination silently chunks, embeds, stages, and uploads

## Scenario C guard

For:

- `source_artifact_kind=file_artifact`
- `selected_modules=["uns_partitioner"]`
- `destination_id="weaviate"`
- `allow_auto_insert=true`
- `allow_future_modules=true`

M5 must report:

- future contract path reachable
- runtime not ready
- `ok=false`

This is the most important distinction in M5. A future path can be contractually reachable while remaining non-runnable today.

## What M5 does not implement

M5 does not add:

- workflow runtime
- workflow DAG execution
- WorkflowNode or WorkflowLane runtime
- real planner execution
- chunker runtime
- embedder runtime
- vector stager runtime
- Docker OCR worker
- PaddleOCR Chinese production path
- OCR region postprocess runtime
- destination-side hidden compensation

## Downstream implications

- `P6K-WF1` should build a real workflow/planning model on top of these dry-run contracts.
- `P6K-UNS2` should implement chunk/embed/stage modules only when their runtime contracts are explicitly authorized.
- `P6K-VEC1` should add vector runtime behavior on top of explicit `embedded_chunks` / `vector_payload` contracts.
- `P6K-OCR2` should handle Docker OCR worker and OCR region postprocess separately from M5.
