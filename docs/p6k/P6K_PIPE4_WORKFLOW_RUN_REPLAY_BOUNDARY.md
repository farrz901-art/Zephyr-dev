# P6K-PIPE4 Workflow Run Replay Boundary

PIPE4 follows PIPE3 by adding durable workflow run evidence handling around the existing controlled local runner. It adds a manifest store, evidence bundle reader/writer, deterministic replay request/result handling, and resume eligibility decisions without expanding into a full workflow runtime.

The boundary stays narrow:
- replay is deterministic local-only and re-executes only eligible PIPE3 controlled runs
- resume is decision-only in PIPE4 and never executes partial recovery
- no DAG execution, multi-lane execution, retry engine, artifact registry, or cloud runner
- no live provider or live destination calls, no network/credentials, and no OCR/PDF/image/docx expansion

PIPE4 also persists `controlled_workflow_run_spec.json` for fresh PIPE3-compatible runs so replay has stable input/spec evidence. Validation stays compact under ARCH6: focused tests, compact audit JSON, and optional replay artifact trees only when `--out-dir` is explicitly supplied.

Next recommended phase: `P6K-PIPE5 artifact registry / run lineage boundary`.
