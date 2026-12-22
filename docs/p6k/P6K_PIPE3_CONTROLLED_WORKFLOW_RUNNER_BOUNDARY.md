# P6K-PIPE3 Controlled Workflow Runner Boundary

PIPE3 follows SRC1, SRC2, PIPE2, and PIPE1 by adding one narrow orchestration boundary on top of the already-safe local pieces.

PIPE3 is a controlled local workflow runner boundary. It is not a full workflow runtime, not a DAG executor, and it does not make WF2 compiled workflows executable. `CompiledWorkflowPlanV1.executable` remains `false`.

Supported PIPE3 inputs are:
- direct `PipelineInputArtifactV1` for `chunks`, `partition_elements`, or `text_documents`
- SRC1 inline `text_documents`, `partition_elements`, `chunks`, and `existing_chunk_records`
- SRC2 local `.txt`, `.md`, and `.markdown` file partition paths

Supported PIPE3 destinations are:
- `local_vector`
- `fake_remote_vector`

PIPE3 keeps the same local-safe restrictions as the earlier phases:
- no network
- no credentials
- no live provider or live destination
- no OCR
- no PDF, image, or DOCX partition paths
- no source connector platform

The runner resolves the input through SRC1 or SRC2 when needed, builds a PIPE2 bridge input, generates a `PipelineRunSpecV1`, runs PIPE1, and writes compact workflow artifacts:
- `controlled_workflow_manifest.json`
- `controlled_workflow_result.json`

Validation for PIPE3 is compact by default:
- compact JSON report only
- no bulky artifact trees unless `--out-dir` is explicitly requested

Next phase:
- `P6K-ARCH1 repository package map / naming convention audit`
