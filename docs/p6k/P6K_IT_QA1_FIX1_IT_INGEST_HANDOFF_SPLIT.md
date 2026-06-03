# P6K-IT-QA1-FIX1 IT Ingest Handoff Split

## Phase Summary

- phase: P6K-IT-QA1-FIX1
- baseline SHA: f402f249f18ca2672d569036f4f43bbd02e83207
- task type: cross-package IT handoff boundary split
- latest completed phase: P6K-IT-QA1
- current route: P6K-IT-QA1-FIX1 -> P6K-SRC3 / P6K-DEST3 / P6K-IT3

## Why FIX1 Follows Failed FIX0

FIX0 proved the it-stream local cleanup was feasible, but global type checks failed because zephyr-ingest still expected `it_stream.process_file(...)` to return `PartitionResult`. FIX1 completes the boundary repair by splitting zephyr-ingest's IT handoff from the UNS partition result path.

## Files Changed

- packages/it-stream/src/it_stream/service.py
- packages/it-stream/src/it_stream/resume.py
- packages/it-stream/src/it_stream/artifacts.py
- packages/it-stream/src/it_stream/artifact_adapter.py
- packages/it-stream/src/it_stream/__init__.py
- packages/it-stream/src/it_stream/tests/test_it_stream_boundary_audit.py
- packages/it-stream/src/it_stream/tests/test_service.py
- packages/it-stream/src/it_stream/tests/test_http_source.py
- packages/it-stream/src/it_stream/tests/test_postgresql_source.py
- packages/it-stream/src/it_stream/tests/test_clickhouse_source.py
- packages/it-stream/src/it_stream/tests/test_kafka_source.py
- packages/it-stream/src/it_stream/tests/test_mongodb_source.py
- packages/it-stream/src/it_stream/tests/test_second_round_source_batch.py
- packages/it-stream/src/it_stream/tests/test_p45_source_wave1_recovery_drill.py
- packages/it-stream/src/it_stream/tests/test_p45_source_wave2_recovery_drill.py
- packages/it-stream/src/it_stream/tests/test_p45_source_wave1_service_live.py
- packages/it-stream/src/it_stream/tests/test_p45_source_wave2_service_live.py
- packages/it-stream/src/it_stream/tests/test_p45_source_wave2_local_real.py
- packages/zephyr-ingest/src/zephyr_ingest/flow_processor.py
- packages/zephyr-ingest/src/zephyr_ingest/runner.py
- packages/zephyr-ingest/src/zephyr_ingest/destinations/filesystem.py
- packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py
- packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_payload.py
- packages/zephyr-ingest/src/zephyr_ingest/_internal/flow_artifact_adapters.py
- packages/zephyr-ingest/src/zephyr_ingest/tests/test_delivery_payload.py
- packages/zephyr-ingest/src/zephyr_ingest/tests/test_flow_processor.py
- packages/zephyr-ingest/src/zephyr_ingest/tests/test_human_package_layout_runtime.py
- packages/zephyr-ingest/src/zephyr_ingest/tests/test_p45_m7_cross_cutting_drills.py
- packages/zephyr-ingest/src/zephyr_ingest/tests/test_p6k_qa1_fix0_p1_boundary_cleanup_audit.py
- packages/zephyr-ingest/src/zephyr_ingest/tests/test_package_manifest_runtime.py
- docs/p6k/P6K_IT_QA1_IT_STREAM_BOUNDARY_AUDIT.md
- docs/p6k/P6K_IT_QA1_FIX1_IT_INGEST_HANDOFF_SPLIT.md
- validation/p6k_it_qa1_report.json
- validation/p6k_it_qa1_findings.json
- validation/p6k_it_qa1_fix1_report.json

## Boundary Cleanup Summary

- it-stream returns `ItProcessResultV1`.
- zephyr-ingest flow result distinguishes UNS `PartitionResult` and IT `ItProcessResultV1`.
- filesystem destination writes UNS and IT artifacts through separate branches.
- IT-QA1 audit findings are all zero.

## Boundary Assertions

- no `PartitionResult` in it-stream runtime
- no `PartitionStrategy` in it-stream runtime output path
- no `ZephyrElement` in it-stream runtime
- no `partition_input_document`
- no IT `elements.json` / `normalized.txt`
- no projection/chunking/embed/vector/OCR/VLM/model/destination runtime
- no zephyr-core changes
- no uns-stream changes
- no tools changes
- no dependency/uv.lock changes

## Validation Commands Run

- git status --short
- git diff --stat
- git diff --check
- scoped IT-QA1-FIX1 diff check
- focused IT-QA1 audit tests
- targeted it-stream service/resume/artifact tests
- targeted zephyr-ingest flow/filesystem tests
- make test-it
- make test-core
- make test-contracts
- make test-fixtures
- make check

## Engineering Health Note

- task_realization: real/substantive
- downstream_impact: zephyr-ingest can now coordinate UNS and IT without requiring IT to expose partition-shaped output
- productionization_value: strengthens the future SRC3/DEST3/IT3 route by keeping structured sync artifacts native and explicit
- px_issues: none known after FIX1 validation
- kernel_route_health: healthy; IT boundary audit reports zero blockers
