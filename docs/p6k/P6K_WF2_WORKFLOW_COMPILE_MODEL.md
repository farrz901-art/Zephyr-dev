# P6K-WF2 Workflow Compile Model

WF2 exists because WF1 added in-memory workflow planning and lane-level dry-run diagnostics, but it did not yet make workflow plans persistable, canonical, hashable, and auditable as stable compile artifacts.

WF2 persists and compiles workflow plans statically.

Compiled workflow plans are not executable.

## Core rule

WF2 keeps the same planning distinction as M5 and WF1:

- `contract_path_reachable != runtime_ready`
- `ok=true` requires both reachability and runtime readiness
- `executable` is always `false`

## Identity model

WF2 adds:

- `workflow_plan_sha256`
- `workflow_plan_id`
- `compile_sha256`
- `compile_id`

Rules:

- workflow plan hash comes from canonical `WorkflowPlanInputV1` JSON
- workflow plan id is `wfplan_v1_<sha-prefix>`
- compile hash comes from a static compiled artifact with self-hash fields removed from hash material
- compile id is `wfcompile_v1_<sha-prefix>`
- `created_at_utc` does not affect workflow plan identity or compile identity

## Canonical JSON

WF2 uses sorted-key compact JSON for hashing.

This makes workflow plans:

- deterministic
- versioned
- stable across runs
- suitable for persistence and verification

WF2 preserves user-authored lane and node ordering through list order. It does not semantically reorder lanes, nodes, or edges during hashing.

## Static compile model

WF2 compile means:

- validate `WorkflowPlanInputV1`
- build plan identity
- persist a workflow plan artifact
- run WF1 dry-run diagnostics
- aggregate lane compile results
- build a compiled workflow artifact

WF2 compile does not execute:

- workflow runtime
- sources
- destinations
- chunkers
- embedders
- stagers

## Persistence and tamper detection

WF2 adds write/read helpers for:

- `workflow_plan.json`
- `compiled_workflow_plan.json`

Persistence behavior:

- UTF-8 JSON
- atomic write via temp file then replace
- deterministic key ordering
- read-time schema validation
- read-time hash validation
- tamper detection for workflow plan and compiled plan

## Scenario C at compile level

For a vector lane that reaches `weaviate` only through future chunk/embed/stage modules:

- future path is reachable
- runtime is not ready
- `ok=false`
- `executable=false`

WF2 must not confuse static compile reachability with runtime execution readiness.

## Optional lane behavior

WF2 preserves WF1 semantics:

- optional lanes remain visible in lane compile results
- optional future lanes do not block workflow `ok` when all required lanes are runtime-ready
- warnings are still preserved in severity and notes

## What WF2 does not implement

WF2 does not add:

- workflow runtime
- DAG execution
- node execution
- source execution
- destination execution
- planner runtime
- chunk/embed/stage runtime
- Docker OCR worker
- PaddleOCR production runtime

## Downstream implications

- `WF3` may add workflow registry, storage management, or handoff surfaces
- `UNS2` may add chunk/embed/stage runtime implementations
- `VEC1` may add vector runtime behavior
- `OCR2` should handle Docker OCR worker separately
- `ENRICH1` should handle table/image description and table-to-html separately
