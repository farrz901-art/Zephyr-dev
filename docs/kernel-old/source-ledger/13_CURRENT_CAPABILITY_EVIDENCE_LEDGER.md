# Current Capability Evidence Ledger

QA-corrected ledger. Capability claims are narrow and file/symbol based; IO regex noise was removed from status decisions.

## Status Clarification

| status | meaning |
| --- | --- |
| local_implementation_observed | concrete local code path observed in source |
| adapter_or_facade_observed | wrapper/import seam exists; not broad API readiness |
| backend_wrapper_observed | backend abstraction/delegation exists |
| wrapper_exists_but_quality_not_proven | callable wrapper exists but parser/service quality is not proven |
| contract_or_policy_only | shape/validator/policy exists without runtime proof |
| diagnostics_only | staging/report/diagnostic artifact behavior only |
| dependency_gated | optional dependency import required |
| external_service_gated | live service/client required |
| production_not_supported_from_source | production guarantees not proven by source |
| unknown_needs_verification | source review cannot resolve behavior |

## Capability Evidence

| capability claim | current status | source evidence | symbols | what is proven | what is not proven | forbidden overclaim |
| --- | --- | --- | --- | --- | --- | --- |
| UNS safe local text/Markdown partition | local_implementation_observed | `packages/uns-stream/src/uns_stream/partitioning/local_file_partition.py` | default_file_partition_config_v1; run_safe_local_file_partition_v1 | safe local UTF-8 text/Markdown-like partition path with payload/manifest artifacts | PDF/OCR/office parser quality or production artifact store | general document runtime platform |
| UNS generic Unstructured backend facade | backend_wrapper_observed, dependency_gated | `packages/uns-stream/src/uns_stream/service.py`<br>`packages/uns-stream/src/uns_stream/backends/local_unstructured.py` | partition_file; LocalUnstructuredBackend.partition | service delegates to backend and returns PartitionResult | optional dependency availability or parser quality | all partition types production-supported |
| UNS partition type wrappers | wrapper_exists_but_quality_not_proven | `packages/uns-stream/src/uns_stream/partition/*.py` | partition_pdf; partition_docx; partition_text | thin wrappers or explicit stubs exist | parser quality; stubs are not behavior | module existence equals parser support |
| UNS PublicElementV1 JSONL bridge | local_implementation_observed | `packages/uns-stream/src/uns_stream/local_partition_public_output.py` | public_elements_from_file_partition_result_v1; write_public_elements_jsonl_v1 | FilePartitionResultV1 payload elements can be mapped to validated PublicElementV1 JSONL when helper is called | all parsers produce public elements automatically | Markdown canonical output |
| UNS OCR seam | dependency_gated, OCR_quality_unknown | `packages/uns-stream/src/uns_stream/_internal/ocr_agents.py`<br>`packages/uns-stream/src/uns_stream/_internal/paddleocr_runtime.py` | normalize_ocr_agent_config_v1 | OCR configuration/runtime seam exists | VLM/DeepSeek/provider runtime or OCR quality | OCR seam is VLM runtime |
| IT local JSON processing | local_implementation_observed | `packages/it-stream/src/it_stream/service.py` | process_file; load_input_document | local JSON input to ItProcessResultV1 path | hosted connector platform | Airbyte platform |
| IT source readers | dependency_gated, external_service_gated | `packages/it-stream/src/it_stream/sources/*.py` | read_http_json_cursor_source_v1; read_postgresql_incremental_source_v1; read_clickhouse_incremental_source_v1; read_kafka_partition_offset_source_v1; read_mongodb_incremental_source_v1 | bounded reader modules with visible client dependencies | live service availability or distributed source-state platform | hosted connector marketplace |
| IT sync result/checkpoint | local_implementation_observed | `packages/it-stream/src/it_stream/sync_runtime.py` | run_it_sync_from_process_result_v1 | local ItReadResultV1, batches, cursor checkpoints, incremental filtering | distributed exactly-once sync | global idempotency |
| IT staging/projection/vector handoff | diagnostics_only | `packages/it-stream/src/it_stream/staging.py`<br>`packages/it-stream/src/it_stream/projection.py`<br>`packages/it-stream/src/it_stream/vector_handoff.py` | write_it_vector_staging_artifacts_v1; project_it_records_to_text_documents_v1; write_it_vector_handoff_payload_v1 | local staging/projection/handoff artifacts | vector runtime platform/public output authority | vector runtime platform |
| Ingest TaskV1/process_task | local_implementation_observed | `packages/zephyr-ingest/src/zephyr_ingest/task_v1.py`<br>`packages/zephyr-ingest/src/zephyr_ingest/runner.py` | TaskV1; process_task | local orchestration through flow processor, artifact dump, destination send, receipt/usage calls | production scheduler/fleet behavior | production orchestration platform |
| Ingest filesystem destination | local_implementation_observed | `packages/zephyr-ingest/src/zephyr_ingest/destinations/filesystem.py` | FilesystemDestination.send | local filesystem delivery receipt path | durable production store or public details schema | public receipt schema |
| Ingest external destinations | dependency_gated, external_service_gated | `packages/zephyr-ingest/src/zephyr_ingest/destinations/*.py` | WebhookDestination; KafkaDestination; S3Destination; MongoDBDestination; ClickHouseDestination | destination modules with external client dependencies | live service delivery, transaction/compensation/exactly-once | transactional delivery platform |
| Ingest queue/worker/lock | local_implementation_observed, production_not_supported_from_source | `packages/zephyr-ingest/src/zephyr_ingest/spool_queue.py`<br>`packages/zephyr-ingest/src/zephyr_ingest/sqlite_queue.py`<br>`packages/zephyr-ingest/src/zephyr_ingest/worker_runtime.py` | SpoolQueueBackend; SQLiteQueueBackend; WorkerRuntime | local queue/worker/lock source paths | distributed queue/scheduler/concurrency guarantees | production scheduler |
| Core v2 public element contract | contract_or_policy_only | `packages/zephyr-core/src/zephyr_core/contracts/v2/public_elements.py` | PublicElementV1; validate_public_element_v1 | contract/validator exists | all parsers or flows emit it | output support from contract alone |
| Core v2 planning/governance contracts | contract_or_policy_only | `packages/zephyr-core/src/zephyr_core/contracts/v2/*plan*.py` | validate_*_plan_v1 | planning/governance schemas exist | runtime implementation | plan contract equals capability |
| VLM runtime | VLM_not_current | `packages/zephyr-vlm/src/zephyr_vlm/__init__.py`<br>`packages/zephyr-vlm/src/zephyr_vlm/runtime.py` | VLM_RUNTIME_AVAILABLE; PROVIDER_MODEL_RUNTIME_AVAILABLE | inert flags/no runtime current state | provider/model/download/GPU behavior | current VLM runtime |
