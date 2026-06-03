# P6K-IT-QA1 IT-stream Boundary Audit

## Phase Summary

- phase: P6K-IT-QA1
- baseline SHA: dc9d52eb5daf99cd60080c0ddbdc7df4a6cc278c
- task type: audit-only / static it-stream boundary tests / docs-report
- latest completed phase: P6K-PLAT-QA1
- current route: P6K-IT-QA1 -> P6K-IT-QA1-FIX0

## Why IT-QA1 Follows PLAT-QA1

PLAT-QA1 audited the shell-core public boundary. IT-QA1 audits the structured it-stream boundary before SRC3, DEST3, MODEL1, OCR1, and VLM1 planning so structured sync does not silently inherit UNS partitioning, hidden embedding, vector destination, OCR, document VLM, or provider behavior.

## Audit Scope

- it_stream.service
- it_stream.artifacts
- it_stream.artifact_adapter
- it_stream.identity
- it_stream.resume
- it_stream.sources
- IT1 structured sync contracts
- IT2 structured read contracts
- package imports and runtime markers under packages/it-stream/src/it_stream, excluding tests and generated temp directories

## Findings

- partition_boundary_findings: 12
- hidden_embed_findings: 0
- ocr_vlm_model_findings: 0
- destination_runtime_findings: 0
- contract_purity_findings: 0

P1 blocker: existing it-stream runtime paths still expose partition-shaped behavior. The audit found `PartitionResult` use in `artifact_adapter.py` and `artifacts.py`, `PartitionResult` / `PartitionStrategy` / `partition_input_document` use in `resume.py`, and `DocumentMetadata` / `EngineInfo` / `PartitionResult` / `PartitionStrategy` / `ZephyrElement` / `partition_input_document` / `process_file` returning `PartitionResult` in `service.py`.

No hidden embed, vector DB, OCR, document VLM, model provider, destination write, or IT contract purity blockers were found.

## Boundary Assertions

- IT-stream must not partition.
- IT-stream must not OCR.
- IT-stream must not document VLM.
- IT-stream must not hidden embed.
- IT-stream must not hidden vector write.
- IT-stream must not destination write.
- IT-stream must not route structured_record directly to vector destination.
- Future vector route must be explicit: structured_record -> text_documents / chunks projection -> optional chunker -> embedder -> vector_stager -> vector destination.

## Follow-Up Route

- P6K-IT-QA1-FIX0: remove the legacy `PartitionResult` / `ZephyrElement` path from it-stream or isolate it behind an explicit deprecated compatibility boundary.
- Then continue to P6K-SRC3 / P6K-DEST3 or IT3 depending on route sequencing.
- Keep IT5 projection and IT6 vector gate separate from this audit and from any FIX0 partition cleanup.

## Validation Commands Run

- git status --short: PASS with known unrelated local dirty files not staged
- git diff --stat: PASS
- git diff --check: FAIL_GLOBAL_KNOWN_LOCAL_DIRTY
- scoped IT-QA1 diff check: PASS
- focused IT-QA1 audit tests: PASS
- make test-it: PASS
- make test-core: PASS
- make test-contracts: PASS
- make test-fixtures: PASS
- make check: PASS

## Engineering Health Note

The task is real and substantive because it converts an architectural concern into a deterministic static audit. Downstream impact is high: future SRC3, DEST3, IT3, MODEL1, OCR1, and VLM1 work now has a clear blocker map for avoiding hidden partition, embedding, vector, OCR, and destination behavior in it-stream. Productionization value is conditional: the audit strengthens the boundary, but the existing P1 partition-shaped it-stream path must be removed or explicitly isolated before the route is healthy.
