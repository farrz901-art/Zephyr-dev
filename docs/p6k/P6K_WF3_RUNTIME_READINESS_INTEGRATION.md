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
- `vector_stager` is now runtime-ready for the generic vector payload boundary added in
  `P6K-UNS2-S4`.
- enrichment modules remain not runtime-ready.
- planning and compile use registry truth only; they do not import or execute the UNS chunker or
  embedder/vector stager runtimes.

## Vector path examples

- `file_artifact -> uns_partitioner -> weaviate`
  Result: rejected unless auto-insert is allowed. Raw `partition_elements` are still not accepted
  by vector destinations.
- `file_artifact -> uns_partitioner -> chunker -> weaviate`
  Result: still not accepted. `chunker` is runtime-ready, but the destination still requires the
  staged `vector_payload` contract rather than raw `chunks`.
- `file_artifact -> uns_partitioner -> chunker -> embedder -> vector_stager -> weaviate`
  Result: destination-contract-ready, but remote vector destination runtime still remains absent.
  After `P6K-VEC1`, local deterministic vector destination runtime exists for `local_vector`, while
  remote vector DB write runtime is still out of scope. Compiled plans remain non-executable.

Destination-side hidden chunk/embed/stage compensation remains forbidden.

## Optional lanes

WF1 optional-lane behavior is preserved:

- required lanes determine workflow `ok` and workflow runtime-readiness
- optional vector lanes remain visible without changing the rule that required lanes determine
  workflow readiness

## Non-goals

WF3 itself does not add:

- workflow runtime
- DAG execution
- chunker execution in planning
- enrichment runtime
- vector destination runtime integration

## Post-S4 / Post-VEC1 note

After `P6K-UNS2-S4`, the vector auto path became module-runtime-ready because `chunker`,
`embedder`, and `vector_stager` are all implemented. After `P6K-VEC1`, the same distinction still
holds:

- contract path can be reachable
- required modules can be runtime-ready while destination runtime remains a separate concern
- `local_vector` can now be destination-runtime-ready without implying that remote vector DB
  destinations are live-ready
- compiled workflows still remain `executable=false`
- `ok=true` still does not mean workflow execution or vector DB upload is available

## Next phase

- `P6K-EMB1 semantic embedding provider adapter`
- or `P6K-VEC2 remote vector destination adapter`
