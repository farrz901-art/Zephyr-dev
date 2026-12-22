# P6K-WF1 Workflow Planning Model

WF1 exists because M5 proved single-lane dry-run planning, but it did not yet provide a workflow-shaped planning model with lane-level diagnostics and workflow-level aggregation.

WF1 is workflow planning data model only. It does not add workflow runtime, DAG execution, node execution, UI workflow runtime, or planner runtime.

## Lane model scope

UNS and IT capability lines existed before WF1. WF1 adds a workflow-level lane model as contract planning only.

WF1 does not claim executable workflow-level dual-flow runtime exists.

## Core rule

`contract_path_reachable != runtime_ready`

At workflow level this becomes:

- `workflow_contract_path_reachable=true` does not imply `workflow_runtime_ready=true`
- `workflow_ok=true` requires all required lanes to be both contractually reachable and runtime-ready

## Optional lane behavior

WF1 distinguishes required and optional lanes.

- required lanes determine workflow `ok`
- optional lanes may produce warnings without blocking workflow `ok`

This is important for future vector lanes that are contractually reachable but still depend on unimplemented modules.

## Future auto insertion remains diagnostic only

WF1 may show auto-inserted planning steps inside a lane diagnostic.

That is still dry-run only. WF1 does not execute a planner and does not mutate runtime behavior.

## Hidden compensation remains forbidden

Destinations must not silently compensate for missing upstream work.

WF1 preserves M5's rule that vector-style destinations cannot accept `partition_elements` directly just because a destination could theoretically chunk, embed, or stage internally.

## Graph validation rules

WF1 only supports linear lane planning:

- exactly one source node per lane
- exactly one destination node per lane
- `source -> module* -> destination`
- no cycles
- no branches
- no disconnected nodes
- source has no incoming edge
- destination has no outgoing edge

If a lane violates these rules, WF1 returns graph diagnostics. It does not execute a workflow runtime.

## Scenario C at workflow level

For a vector lane that starts at `file_artifact`, selects `uns_partitioner`, targets `weaviate`, and allows future auto-inserted modules:

- future contract path is reachable
- runtime is not ready
- lane `ok=false`
- workflow `ok=false` when that lane is required

WF1 must not confuse future reachability with current runtime readiness.

## Contract surfaces

- `WorkflowPlanInputV1`: full planning input for a workflow
- `WorkflowLaneV1`: one planning lane with source/module/destination nodes and edges
- `WorkflowNodeV1`: source, module, or destination planning node
- `WorkflowEdgeV1`: directed edge inside one lane
- `WorkflowLaneDiagnosticV1`: lane-level dry-run result
- `WorkflowPlanDiagnosticV1`: workflow-level aggregate diagnostic

## What WF1 does not implement

WF1 does not add:

- workflow runtime
- DAG execution
- node execution
- planner runtime
- chunker runtime
- embedder runtime
- stager runtime
- Docker OCR worker
- PaddleOCR production runtime
- OCR region postprocess runtime

## Downstream implications

- `WF2` may persist or compile workflow plans
- `UNS2` may implement chunk/embed/stage runtime later
- `VEC1` may implement vector runtime behavior later
- `OCR2` should handle Docker OCR worker separately
- `ENRICH1` should handle table/image description and table-to-html separately
