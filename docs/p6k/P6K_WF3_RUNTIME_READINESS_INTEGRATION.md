# P6K-WF3 Runtime-readiness Integration

WF3 follows QA1-FIX1 because the repository boundary cleanup is complete enough to make
runtime-readiness signals trustworthy across the existing contract-first planning surface.

WF3 is still static planning and diagnostics only. It does not execute the chunker, does not
execute workflow lanes, and does not make compiled workflow plans executable.

## Semantic split

WF3 separates four related but different states:

- `contract_path_reachable`: the declared source, module, and destination contracts can be connected.
- `module_runtime_ready`: a required module is implemented and marked runtime-ready in the module
  runtime registry.
- `workflow_runtime_ready`: all required lanes are runtime-ready under existing WF1 optional-lane
  semantics.
- `executable`: whether a compiled workflow is a runnable runtime artifact.

`CompiledWorkflowPlanV1.executable` remains `false`.

## Current runtime truth

- `chunker` is implemented and runtime-ready after UNS2-S2/S2.5.
- `embedder` is now runtime-ready for the deterministic local boundary added in
  `P6K-UNS2-S3`.
- `vector_stager` is still not runtime-ready.
- enrichment modules remain not runtime-ready.
- planning and compile use registry truth only; they do not import or execute the UNS chunker or
  embedder runtimes.

## Vector path examples

- `file_artifact -> uns_partitioner -> weaviate`
  Result: rejected unless future auto-insert is allowed. Raw `partition_elements` are still not
  accepted by vector destinations.
- `file_artifact -> uns_partitioner -> chunker -> weaviate`
  Result: still not ready. `chunker` is runtime-ready, but the destination still needs
  `embedder` and `vector_stager` when the output is only `chunks`.
- `file_artifact -> uns_partitioner -> chunker -> embedder -> vector_stager -> weaviate`
  Result: contract path reachable, runtime still not ready until `vector_stager` lands, compiled
  plan still non-executable.

Destination-side hidden chunk/embed/stage compensation remains forbidden.

## Optional lanes

WF1 optional-lane behavior is preserved:

- required lanes determine workflow `ok` and workflow runtime-readiness
- optional future vector lanes can remain visible as warnings without blocking required-lane
  workflow readiness

## Non-goals

WF3 does not add:

- workflow runtime
- DAG execution
- chunker execution in planning
- vector stager runtime
- enrichment runtime
- vector destination runtime integration

## Post-S3 note

After `P6K-UNS2-S3`, the vector auto path still blocks, but it now blocks only on
`vector_stager`. That preserves the WF3 semantic split:

- contract path can be reachable
- required modules can still be not fully runtime-ready
- compiled workflows still remain `executable=false`

## Next phase

- `P6K-UNS2-S4 vector stager boundary`
- then vector destination integration
