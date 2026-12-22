# Zephyr Ingest General File Ledger

General ingest source files not classified as destination or runtime/workflow/config/spec/obs internals.

Ledgered files: 13

## `packages/zephyr-ingest/src/zephyr_ingest/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: hello
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: None observed from source.
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: hello
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
package_entrypoint, source_entry_exists_only

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/__init__.py`
- symbols: hello


## `packages/zephyr-ingest/src/zephyr_ingest/cli.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/cli.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: RunCmd; ReplayDeliveryCmd; ResolveConfigCmd; WorkerCmd; InitConfigCmd; SpecListCmd; SpecShowCmd; DlqPruneCmd; BenchCmd; MetricsExportPromCmd; QueueInspectCmd; QueueRequeueCmd
- functions: _add_runlike_args; _split_csv_flag_values; _build_parser; build_parser; _parse_run_cmd; _parse_cmd; _load_batch_report_metrics; _percentile_int; _field_type_to_jsonschema_type; spec_to_jsonschema; _make_kafka_producer_or_exit; _make_s3_writer_or_exit; _make_mongodb_collection_or_exit; _make_weaviate_collection_or_exit; _replay_delivery_dlq_typed; _build_config_snapshot; _build_destinations; _build_backend; _collect_documents; main
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=RunCmd; ReplayDeliveryCmd; ResolveConfigCmd; WorkerCmd; InitConfigCmd; SpecListCmd; SpecShowCmd; DlqPruneCmd; BenchCmd; MetricsExportPromCmd; QueueInspectCmd; QueueRequeueCmd; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; argparse; dataclasses import dataclass,replace; json; logging; pathlib import Path; sys; time; typing import TYPE_CHECKING,Any,Sequence,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream import accepted_partition_profiles_for_ingest,build_http_uns_api_backend_for_ingest; zephyr_core import RunContext; zephyr_core.contracts.v1.document_ref import DocumentRef; zephyr_core.contracts.v1.enums import PartitionStrategy; zephyr_core.versioning import PIPELINE_VERSION; zephyr_ingest import replay_delivery; zephyr_ingest._internal.kafka_producer import make_kafka_producer; zephyr_ingest._internal.weaviate_client import WeaviateClientProtocol,WeaviateConnectParams,connect_weaviate_and_get_collection; zephyr_ingest.config.argparse_extract import get_bool,get_float,get_int,get_opt_float,get_opt_int,get_opt_str,get_req_str,get_str_list; zephyr_ingest.config.cli_presence import any_flag_present,collect_present_flags; zephyr_ingest.config.env_overlay import first_env,overlay_weaviate_api_key; zephyr_ingest.config.errors import ConfigError; zephyr_ingest.config.file_toml_v1 import ConfigFileV1,load_config_file_v1; zephyr_ingest.config.models import ClickHouseConfigV1,KafkaConfigV1,LokiConfigV1,MongoDBConfigV1,OpenSearchConfigV1,S3ConfigV1,SqliteConfigV1,WeaviateConfigV1,WebhookConfigV1; zephyr_ingest.config.snapshot_v1 import CONFIG_SNAPSHOT_SCHEMA_VERSION,BackendSnapshotV1,ConfigSnapshotV1,ConfigSourcesV1,ConfigValueSource,DestinationsSnapshotV1,RunnerSnapshotV1; zephyr_ingest.destinations.base import Destination; zephyr_ingest.destinations.clickhouse import ClickHouseDestination; zephyr_ingest.destinations.fanout import FanoutDestination; zephyr_ingest.destinations.filesystem import FilesystemDestination; zephyr_ingest.destinations.kafka import KafkaDestination; zephyr_ingest.destinations.loki import LokiDestination; zephyr_ingest.destinations.mongodb import MongoClientProtocol,MongoCollectionProtocol; zephyr_ingest.destinations.mongodb import MongoDBDestination; zephyr_ingest.destinations.mongodb import make_mongodb_collection; zephyr_ingest.destinations.opensearch import OpenSearchDestination; zephyr_ingest.destinations.s3 import S3Destination; zephyr_ingest.destinations.s3 import make_s3_object_writer; zephyr_ingest.destinations.sqlite import SqliteDestination; zephyr_ingest.destinations.weaviate import WeaviateCollectionProtocol; zephyr_ingest.destinations.weaviate import WeaviateDestination; zephyr_ingest.destinations.webhook import WebhookDestination; zephyr_ingest.dlq_prune import prune_delivery_dlq; zephyr_ingest.obs.prom_export import build_prom_families,load_batch_report_v1,render_prometheus_text; zephyr_ingest.queue_backend_factory import LocalQueueBackendKind; zephyr_ingest.queue_inspect import SPOOL_BUCKETS,inspect_local_queue; zephyr_ingest.queue_recover import QueueRecoveryError,RecoverableSpoolBucket,requeue_local_task; zephyr_ingest.replay_delivery import ClickHouseReplaySink,FanoutReplaySink,KafkaReplaySink,LokiReplaySink,MongoDBReplaySink,OpenSearchReplaySink,S3ReplaySink,WeaviateReplaySink,WebhookReplaySink; zephyr_ingest.replay_delivery import SqliteReplaySink; zephyr_ingest.runner import RetryConfig,RunnerConfig,run_documents; zephyr_ingest.sources.local_file import LocalFileSource; +6 more
- private/internal imports: zephyr_ingest._internal.kafka_producer import make_kafka_producer; zephyr_ingest._internal.weaviate_client import WeaviateClientProtocol,WeaviateConnectParams,connect_weaviate_and_get_collection

### 5. Entry points
- public entrypoints: build_parser; spec_to_jsonschema; main
- internal entrypoints: _add_runlike_args; _split_csv_flag_values; _build_parser; _parse_run_cmd; _parse_cmd; _load_batch_report_metrics; _percentile_int; _field_type_to_jsonschema_type; _make_kafka_producer_or_exit; _make_s3_writer_or_exit; _make_mongodb_collection_or_exit; _make_weaviate_collection_or_exit; _replay_delivery_dlq_typed; _build_config_snapshot; _build_destinations; _build_backend; _collect_documents
- CLI/runtime entrypoints if any: _parse_run_cmd; _parse_cmd; main

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: confirmed_env_input
- artifacts observed: batch_report.json; cmd.sqlite; dest_file.sqlite; destination.sqlite; destinations.sqlite; zephyr_ingest.destinations.sqlite; zephyr_ingest.spec.toml
- false-positive patterns removed: .get(; lock substring; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import RunContext; zephyr_core.contracts.v1.document_ref import DocumentRef; zephyr_core.contracts.v1.enums import PartitionStrategy; zephyr_core.versioning import PIPELINE_VERSION
- contracts produced/returned: RunCmd; ReplayDeliveryCmd; ResolveConfigCmd; WorkerCmd; InitConfigCmd; SpecListCmd; SpecShowCmd; DlqPruneCmd; BenchCmd; MetricsExportPromCmd; QueueInspectCmd; QueueRequeueCmd
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=batch_report.json; cmd.sqlite; dest_file.sqlite; destination.sqlite; destinations.sqlite; zephyr_ingest.destinations.sqlite; zephyr_ingest.spec.toml

### 8. Error handling
- raises: SystemExit('Unsupported command'); SystemExit(main()); ConfigError('--infer-table-structure and --pdf-infer-table-structure conflict; provide only one value or keep them equal'); ConfigError(f'Invalid --backend: {backend}'); ConfigError('batch_report.json is not an object'); ConfigError('batch_report.json.metrics missing or not an object'); ConfigError('batch_report.json.metrics.run_wall_ms must be int'); ConfigError('batch_report.json.metrics.docs_per_min must be float|null'); RuntimeError(f'missing spec: {spec_id}'); RuntimeError(f'missing spec: {spec_id}'); ConfigError('--webhook-url must not be empty'); ConfigError('Both --kafka-topic and --kafka-brokers must be specified together'); ConfigError('--weaviate-collection must not be empty'); ConfigError('--s3-region, --s3-access-key, and --s3-secret-key are required when s3 is enabled'); ConfigError('--opensearch-username and --opensearch-password must be specified together'); ConfigError('--opensearch-index is required when opensearch is enabled'); ConfigError('--clickhouse-username and --clickhouse-password must be specified together'); ConfigError('--clickhouse-table is required when clickhouse is enabled'); ConfigError('--loki-stream is required when loki is enabled'); ConfigError('--mongodb-username and --mongodb-password must be specified together'); ConfigError('--mongodb-database and --mongodb-collection are required when mongodb is enabled'); ConfigError('--poll-interval-ms must be > 0'); ConfigError('--health-port must be between 0 and 65535'); ConfigError('--config is required for `config resolve`'); ConfigError('--iterations must be > 0'); ConfigError('--warmup must be >= 0'); ConfigError('--limit must be > 0'); ConfigError('--webhook-url is required when --dest includes webhook'); ConfigError('--kafka-topic and --kafka-brokers are required when --dest includes kafka'); ConfigError('--weaviate-collection is required when --dest includes weaviate'); +15 more
- except handlers: FileNotFoundError; Exception; ImportError; ImportError; ImportError; ImportError; Exception; ConfigError; ValueError; ValueError; Exception; QueueRecoveryError

### 9. Config/env inputs
- env vars: ZEPHYR_UNS_API_KEY; ZEPHYR_WEAVIATE_API_KEY
- config-like symbols/strings: ResolveConfigCmd; InitConfigCmd; _build_config_snapshot;
    Resolve/merge config without running ingest.
    ;
    Generate a starter TOML config file (schema_version=1).
    ;
    Return (run_wall_ms, docs_per_min) from batch_report.json.
    Raises ConfigError on malformed report.
    ; --config; --profile; config; config; profile; runner.profile; --profile; Optional TOML config file (CLI explicit > ENV secrets > FILE > DEFAULT); Partition strategy override. Heavy behavior stays opt-in through profiles.; Enhanced partition profile. Heavy profiles are opt-in.; Optional hi-res model name override for Unstructured.; Optional model name override for Unstructured.; Optional metadata filename override forwarded to partitioning.; Optional starting page number for partition metadata.; Config utilities; config_cmd; Resolve config file + overlays and print JSON; Fail if config file does not declare schema_version; Print a starter TOML config to stdout or file; Write generated config to this path (default: stdout); Optional bucket to list in detail; Optional maximum number of task records to include for --bucket; profile; config; +11 more

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone. Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/cli.py`
- symbols: RunCmd; ReplayDeliveryCmd; ResolveConfigCmd; WorkerCmd; InitConfigCmd; SpecListCmd; SpecShowCmd; DlqPruneCmd; BenchCmd; MetricsExportPromCmd; QueueInspectCmd; QueueRequeueCmd; _add_runlike_args; _split_csv_flag_values; _build_parser; build_parser; _parse_run_cmd; _parse_cmd; _load_batch_report_metrics; _percentile_int; _field_type_to_jsonschema_type; spec_to_jsonschema; _make_kafka_producer_or_exit; _make_s3_writer_or_exit; _make_mongodb_collection_or_exit; _make_weaviate_collection_or_exit; _replay_delivery_dlq_typed; _build_config_snapshot; _build_destinations; _build_backend; _collect_documents; main


## `packages/zephyr-ingest/src/zephyr_ingest/flow_processor.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/flow_processor.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: FlowProcessorSharedFieldSemantics; PartitionFn; FlowProcessor; CallableFlowProcessor; UnsFlowProcessor; ItFlowProcessor
- functions: _empty_partition_options; build_default_flow_processor; normalize_flow_input_identity_sha; _acknowledge_it_orchestration_context; describe_flow_processor_shared_field_semantics; build_processor_for_flow_kind
- constants: DEFAULT_FLOW_KIND
- protocols/dataclasses/models: protocols=PartitionFn; FlowProcessor; dataclasses=FlowProcessorSharedFieldSemantics; CallableFlowProcessor; UnsFlowProcessor; ItFlowProcessor; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; inspect import Parameter,signature; typing import Any,Literal,Mapping,Protocol,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream import ItProcessResultV1,normalize_it_input_identity_sha; it_stream.service import process_file; uns_stream import normalize_uns_input_identity_sha_for_ingest,process_uns_file_for_ingest; zephyr_core import DocumentRef,PartitionResult,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_default_flow_processor; normalize_flow_input_identity_sha; describe_flow_processor_shared_field_semantics; build_processor_for_flow_kind
- internal entrypoints: _empty_partition_options; _acknowledge_it_orchestration_context
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import DocumentRef,PartitionResult,PartitionStrategy
- contracts produced/returned: FlowProcessorSharedFieldSemantics; CallableFlowProcessor; UnsFlowProcessor; ItFlowProcessor
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'Unsupported flow kind: {flow_kind}'); ValueError(f'Unsupported flow kind: {flow_kind}'); ValueError('Legacy partition_fn does not accept enhanced partition kwargs: ' + ', '.join(sorted(missing)))
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _empty_partition_options

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/flow_processor.py`
- symbols: FlowProcessorSharedFieldSemantics; PartitionFn; FlowProcessor; CallableFlowProcessor; UnsFlowProcessor; ItFlowProcessor; _empty_partition_options; build_default_flow_processor; normalize_flow_input_identity_sha; _acknowledge_it_orchestration_context; describe_flow_processor_shared_field_semantics; build_processor_for_flow_kind; DEFAULT_FLOW_KIND


## `packages/zephyr-ingest/src/zephyr_ingest/governance_action.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/governance_action.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: GovernanceActionLinkageV1; GovernanceEvidenceRefV1; GovernanceActionReceiptDict; GovernanceBackfillEntryDict; GovernanceBackfillResultDict; GovernanceActionReceiptV1; GovernanceVerificationResultV1; GovernanceBackfillResultV1
- functions: governance_action_receipt_dir; now_utc_isoformat; build_governance_action_receipt_v1; write_governance_action_receipt_v1; verify_recovery_result; backfill_governance_history_from_evidence; _backfill_one_evidence; _read_json_object; _receipt_from_historical_evidence
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=GovernanceActionReceiptV1; GovernanceVerificationResultV1; GovernanceBackfillResultV1; TypedDict/models=GovernanceActionLinkageV1; GovernanceEvidenceRefV1; GovernanceActionReceiptDict; GovernanceBackfillEntryDict; GovernanceBackfillResultDict

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import UTC,datetime; json; logging; pathlib import Path; typing import Literal,TypedDict,cast; uuid import uuid4
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.obs.events import log_event
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: governance_action_receipt_dir; now_utc_isoformat; build_governance_action_receipt_v1; write_governance_action_receipt_v1; verify_recovery_result; backfill_governance_history_from_evidence
- internal entrypoints: _backfill_one_evidence; _read_json_object; _receipt_from_historical_evidence
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: .get(; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: GovernanceActionLinkageV1; GovernanceEvidenceRefV1; GovernanceActionReceiptDict; GovernanceBackfillEntryDict; GovernanceBackfillResultDict; GovernanceActionReceiptV1; GovernanceVerificationResultV1; GovernanceBackfillResultV1; GovernanceActionLinkageV1; GovernanceEvidenceRefV1; GovernanceActionReceiptV1; GovernanceVerificationResultV1; GovernanceBackfillResultV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=1; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/governance_action.py`
- symbols: GovernanceActionLinkageV1; GovernanceEvidenceRefV1; GovernanceActionReceiptDict; GovernanceBackfillEntryDict; GovernanceBackfillResultDict; GovernanceActionReceiptV1; GovernanceVerificationResultV1; GovernanceBackfillResultV1; governance_action_receipt_dir; now_utc_isoformat; build_governance_action_receipt_v1; write_governance_action_receipt_v1; verify_recovery_result; backfill_governance_history_from_evidence; _backfill_one_evidence; _read_json_object; _receipt_from_historical_evidence


## `packages/zephyr-ingest/src/zephyr_ingest/py.typed`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/py.typed`

### 2. Current factual role
PEP 561 type marker; no runtime symbols.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: None observed from source.
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
inert_sentinel

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/py.typed`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/source_contracts.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/source_contracts.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: retained_source_contract_ids; normalize_source_contract_id; source_spec_id_for_contract_id
- constants: UNS_SOURCE_CONTRACT_BY_ALIAS; IT_SOURCE_CONTRACT_BY_ALIAS; SOURCE_SPEC_ID_BY_CONTRACT_ID
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Final,Literal
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: retained_source_contract_ids; normalize_source_contract_id; source_spec_id_for_contract_id
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/source_contracts.py`
- symbols: retained_source_contract_ids; normalize_source_contract_id; source_spec_id_for_contract_id; UNS_SOURCE_CONTRACT_BY_ALIAS; IT_SOURCE_CONTRACT_BY_ALIAS; SOURCE_SPEC_ID_BY_CONTRACT_ID


## `packages/zephyr-ingest/src/zephyr_ingest/sources/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/sources/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: None observed from source.
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.sources.local_file_artifacts import build_local_file_artifact_v1; zephyr_ingest.sources.source_artifacts import default_source_artifact_config_v1,read_source_artifact_manifest_v1,read_source_artifact_payload_v1,read_source_artifact_v1,write_source_artifact_manifest_v1,write_source_artifact_payload_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: default_source_artifact_config_v1

### 10. Current support status
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/sources/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/sources/local_file.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/sources/local_file.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: LocalFileSource
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=LocalFileSource; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import datetime,timezone; pathlib import Path; re; typing import Iterator
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v1.document_ref import DocumentRef
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v1.document_ref import DocumentRef
- contracts produced/returned: LocalFileSource
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/sources/local_file.py`
- symbols: LocalFileSource


## `packages/zephyr-ingest/src/zephyr_ingest/sources/local_file_artifacts.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/sources/local_file_artifacts.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: None observed from source.
- functions: _contains_secret_like_data; _safe_metadata; _validate_path_string; _resolve_local_path; _validate_extension; _validate_size; _read_text_bytes; build_local_file_artifact_v1
- constants: _ALLOWED_EXTENSIONS; _REJECTED_EXTENSIONS; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; pathlib import Path; typing import Any,cast; urllib.parse import urlparse
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.file_artifact_partition_contracts import FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,LocalFileArtifactV1,canonical_file_partition_json_v1,sha256_file_partition_text_v1,validate_local_file_artifact_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_local_file_artifact_v1
- internal entrypoints: _contains_secret_like_data; _safe_metadata; _validate_path_string; _resolve_local_path; _validate_extension; _validate_size; _read_text_bytes
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.file_artifact_partition_contracts import FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,LocalFileArtifactV1,canonical_file_partition_json_v1,sha256_file_partition_text_v1,validate_local_file_artifact_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError('SRC2 local file artifact metadata must not contain secret-like data'); ValueError('SRC2 local file artifact path must not use a URL scheme'); ValueError('SRC2 local file artifact path traversal is not allowed'); ValueError('SRC2 local file artifact path traversal is not allowed'); ValueError('SRC2 local file artifact symlink inputs are not supported'); ValueError('SRC2 local file artifact directory paths are not supported'); ValueError('SRC2 local file artifact path does not exist'); ValueError(f"SRC2 local file artifact does not support '{lowered}'"); ValueError('SRC2 local file artifact supports only .txt, .md, and .markdown'); ValueError('SRC2 local file artifact input must not be empty'); ValueError(f'SRC2 local file artifact exceeds max_bytes={max_bytes}'); ValueError('SRC2 local file artifact binary-looking content is not supported'); ValueError('SRC2 local file artifact must be valid UTF-8 text')
- except handlers: UnicodeDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/sources/local_file_artifacts.py`
- symbols: _contains_secret_like_data; _safe_metadata; _validate_path_string; _resolve_local_path; _validate_extension; _validate_size; _read_text_bytes; build_local_file_artifact_v1; _ALLOWED_EXTENSIONS; _REJECTED_EXTENSIONS; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS


## `packages/zephyr-ingest/src/zephyr_ingest/sources/source_artifacts.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/sources/source_artifacts.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: None observed from source.
- functions: _contains_secret_like_data; _sha256_bytes; _atomic_write_text; _artifact_ref_for_path; _safe_metadata; _require_mapping_list; _coerce_optional_str; _coerce_text; _coerce_optional_int; _coerce_vector; _build_chunk_id; _output_artifact_id; _artifact_count; _payload_sha256; _config_sha256; _source_uri_for_config; _source_ref_for_inline; _local_path; _normalize_text_documents_payload; _normalize_partition_elements_payload; _normalize_chunks_payload; _normalize_existing_chunk_records_payload; _normalize_existing_vector_records_payload; _local_text_file_payload; default_source_artifact_config_v1; write_source_artifact_payload_v1; read_source_artifact_payload_v1; write_source_artifact_manifest_v1; read_source_artifact_manifest_v1; read_source_artifact_v1
- constants: _ALLOWED_TEXT_EXTENSIONS; _REJECTED_BINARY_EXTENSIONS; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; os import PathLike; pathlib import Path; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.chunk_contracts import CHUNK_CONTRACT_SCHEMA_VERSION,ChunkSourceRefV1,ChunkV1,validate_chunk_source_ref_v1,validate_chunk_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,validate_module_artifact_ref_v1; zephyr_core.contracts.v2.source_artifact_runtime_contracts import SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,SourceArtifactConfigV1,SourceArtifactManifestV1,SourceArtifactReadResultV1,SourceArtifactRefV1,canonical_source_artifact_json_v1,sha256_source_artifact_text_v1,validate_source_artifact_config_v1,validate_source_artifact_manifest_v1,validate_source_artifact_read_result_v1,validate_source_artifact_ref_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_source_artifact_config_v1; write_source_artifact_payload_v1; read_source_artifact_payload_v1; write_source_artifact_manifest_v1; read_source_artifact_manifest_v1; read_source_artifact_v1
- internal entrypoints: _contains_secret_like_data; _sha256_bytes; _atomic_write_text; _artifact_ref_for_path; _safe_metadata; _require_mapping_list; _coerce_optional_str; _coerce_text; _coerce_optional_int; _coerce_vector; _build_chunk_id; _output_artifact_id; _artifact_count; _payload_sha256; _config_sha256; _source_uri_for_config; _source_ref_for_inline; _local_path; _normalize_text_documents_payload; _normalize_partition_elements_payload; _normalize_chunks_payload; _normalize_existing_chunk_records_payload; _normalize_existing_vector_records_payload; _local_text_file_payload
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: source_artifact_manifest.json; source_artifact_payload.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.chunk_contracts import CHUNK_CONTRACT_SCHEMA_VERSION,ChunkSourceRefV1,ChunkV1,validate_chunk_source_ref_v1,validate_chunk_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,validate_module_artifact_ref_v1; zephyr_core.contracts.v2.source_artifact_runtime_contracts import SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,SourceArtifactConfigV1,SourceArtifactManifestV1,SourceArtifactReadResultV1,SourceArtifactRefV1,canonical_source_artifact_json_v1,sha256_source_artifact_text_v1,validate_source_artifact_config_v1,validate_source_artifact_manifest_v1,validate_source_artifact_read_result_v1,validate_source_artifact_ref_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=source_artifact_manifest.json; source_artifact_payload.json

### 8. Error handling
- raises: ValueError(f"Unsupported output_artifact_kind '{output_artifact_kind}'"); TypeError(f'{field_name} must be an object or null'); ValueError(f'{field_name} must not contain secret-like data'); TypeError(f'{field_name} must be a list'); TypeError(f'{field_name} must be a string or null'); TypeError(f'{field_name} must be a string or null'); TypeError(f'{field_name} must be an integer or null'); TypeError(f'{field_name} must be a list'); ValueError(f'{field_name} must be non-empty'); ValueError('local_text_file requires path'); ValueError('SRC1 local_text_file path traversal is not allowed'); ValueError('SRC1 local_text_file path traversal is not allowed'); ValueError('SRC1 local_text_file symlink inputs are not supported'); ValueError('SRC1 local_text_file directory paths are not supported'); ValueError('SRC1 local_text_file path does not exist'); ValueError(f"SRC1 local_text_file does not support '{extension}' files"); ValueError(f'SRC1 local_text_file only supports {sorted(_ALLOWED_TEXT_EXTENSIONS)}'); ValueError('SRC1 local_text_file exceeds max_bytes'); ValueError('SRC1 local_text_file detected binary-looking content'); ValueError('SRC1 local_text_file content must be non-empty'); TypeError('SRC1 source_artifact_payload.json must be an object or list'); TypeError('SRC1 source_artifact_manifest.json must be a JSON object'); TypeError(f'{field_name} entries must be objects'); TypeError(f'{field_name} entries must be numbers'); ValueError('local_text_file requires path'); ValueError('inline_text_documents entries must include non-empty text or content'); ValueError('inline_text_documents text_sha256 must match sha256(text)'); TypeError('text_documents source must be an object or null'); ValueError('text_documents source must not contain secret-like data'); ValueError('partition_elements entries must not contain secret-like data'); +12 more
- except handlers: UnicodeDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _coerce_optional_str; _coerce_optional_int; _config_sha256; _source_uri_for_config; default_source_artifact_config_v1; default_source_artifact_config_v1; config_sha256

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/sources/source_artifacts.py`
- symbols: _contains_secret_like_data; _sha256_bytes; _atomic_write_text; _artifact_ref_for_path; _safe_metadata; _require_mapping_list; _coerce_optional_str; _coerce_text; _coerce_optional_int; _coerce_vector; _build_chunk_id; _output_artifact_id; _artifact_count; _payload_sha256; _config_sha256; _source_uri_for_config; _source_ref_for_inline; _local_path; _normalize_text_documents_payload; _normalize_partition_elements_payload; _normalize_chunks_payload; _normalize_existing_chunk_records_payload; _normalize_existing_vector_records_payload; _local_text_file_payload; default_source_artifact_config_v1; write_source_artifact_payload_v1; read_source_artifact_payload_v1; write_source_artifact_manifest_v1; read_source_artifact_manifest_v1; read_source_artifact_v1; _ALLOWED_TEXT_EXTENSIONS; _REJECTED_BINARY_EXTENSIONS; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS


## `packages/zephyr-ingest/src/zephyr_ingest/task_idempotency.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/task_idempotency.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: normalize_uns_task_idempotency_key; normalize_it_task_idempotency_key; normalize_task_idempotency_key
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; json
- third-party imports: None observed from source.
- cross-package imports: it_stream.identity import ItTaskIdentityV1,normalize_it_task_identity_key; zephyr_ingest.task_v1 import TaskIdentityV1,TaskV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: normalize_uns_task_idempotency_key; normalize_it_task_idempotency_key; normalize_task_idempotency_key
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'Unsupported task kind: {task.kind}'); ValueError('UNS task identity is required for idempotency normalization'); ValueError('IT task identity is required for idempotency normalization')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/task_idempotency.py`
- symbols: normalize_uns_task_idempotency_key; normalize_it_task_idempotency_key; normalize_task_idempotency_key


## `packages/zephyr-ingest/src/zephyr_ingest/task_v1.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/task_v1.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: TaskDocumentInputV1Dict; TaskInputsV1Dict; TaskExecutionV1Dict; TaskIdentityV1Dict; TaskV1Dict; TaskDocumentInputV1; TaskInputsV1; TaskExecutionV1; TaskIdentityV1; TaskV1
- functions: _require_mapping; _require_str; _require_bool; _require_int; _parse_task_kind
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=TaskDocumentInputV1; TaskInputsV1; TaskExecutionV1; TaskIdentityV1; TaskV1; TypedDict/models=TaskDocumentInputV1Dict; TaskInputsV1Dict; TaskExecutionV1Dict; TaskIdentityV1Dict; TaskV1Dict

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; dataclasses import dataclass; typing import Literal,NotRequired,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import DocumentRef,PartitionStrategy
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: _require_mapping; _require_str; _require_bool; _require_int; _parse_task_kind
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import DocumentRef,PartitionStrategy
- contracts produced/returned: TaskDocumentInputV1Dict; TaskInputsV1Dict; TaskExecutionV1Dict; TaskIdentityV1Dict; TaskV1Dict; TaskDocumentInputV1; TaskInputsV1; TaskExecutionV1; TaskIdentityV1; TaskV1; TaskDocumentInputV1; TaskInputsV1; TaskExecutionV1; TaskIdentityV1; TaskV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'Unsupported task kind: {value!r}'); TypeError(f"TaskV1 field '{key}' must be a mapping"); TypeError(f"TaskV1 field '{key}' must be a string"); TypeError(f"TaskV1 field '{key}' must be a boolean"); TypeError(f"TaskV1 field '{key}' must be an integer"); TypeError("TaskV1 document field 'source_contract_id' must be a string"); ValueError(f'Unsupported task strategy: {data['strategy']!r}'); TypeError("TaskV1 field 'identity' must be a mapping")
- except handlers: ValueError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/task_v1.py`
- symbols: TaskDocumentInputV1Dict; TaskInputsV1Dict; TaskExecutionV1Dict; TaskIdentityV1Dict; TaskV1Dict; TaskDocumentInputV1; TaskInputsV1; TaskExecutionV1; TaskIdentityV1; TaskV1; _require_mapping; _require_str; _require_bool; _require_int; _parse_task_kind


## `packages/zephyr-ingest/src/zephyr_ingest/usage_record.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/usage_record.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: CapabilityDomainsUsedV1; RawUnitV1; UsageSourceLinkageV1; UsageResultV1; UsageRecoveryV1; UsageLinkageV1; UsageRecordV1; BatchUsageCountsV1; BatchUsageResultV1; BatchUsageRecordV1
- functions: _raw_unit; _capability_domains_used; _status_from_meta_and_receipt; _result; _recovery; _linkage; build_usage_record_v1; write_usage_record_v1; _batch_status; build_batch_usage_record_v1; write_batch_usage_record_v1
- constants: USAGE_RECORD_SCHEMA_VERSION; USAGE_RECORD_FILENAME
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=CapabilityDomainsUsedV1; RawUnitV1; UsageSourceLinkageV1; UsageResultV1; UsageRecoveryV1; UsageLinkageV1; UsageRecordV1; BatchUsageCountsV1; BatchUsageResultV1; BatchUsageRecordV1

### 4. Imports
- stdlib imports: __future__ import annotations; json; pathlib import Path; typing import Literal,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import RunMetaV1; zephyr_ingest.destinations.base import DeliveryReceipt; zephyr_ingest.source_contracts import normalize_source_contract_id; zephyr_ingest.task_v1 import TaskKind,TaskV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_usage_record_v1; write_usage_record_v1; build_batch_usage_record_v1; write_batch_usage_record_v1
- internal entrypoints: _raw_unit; _capability_domains_used; _status_from_meta_and_receipt; _result; _recovery; _linkage; _batch_status
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: usage_record.json
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import RunMetaV1; zephyr_ingest.source_contracts import normalize_source_contract_id
- contracts produced/returned: CapabilityDomainsUsedV1; RawUnitV1; UsageSourceLinkageV1; UsageResultV1; UsageRecoveryV1; UsageLinkageV1; UsageRecordV1; BatchUsageCountsV1; BatchUsageResultV1; BatchUsageRecordV1; CapabilityDomainsUsedV1; RawUnitV1; UsageSourceLinkageV1; UsageResultV1; UsageRecoveryV1; UsageLinkageV1; UsageRecordV1; BatchUsageCountsV1; BatchUsageResultV1; BatchUsageRecordV1
- JSON/artifact/schema shapes observed: schema_versions=USAGE_RECORD_SCHEMA_VERSION; literals=1; artifacts=usage_record.json

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/usage_record.py`
- symbols: CapabilityDomainsUsedV1; RawUnitV1; UsageSourceLinkageV1; UsageResultV1; UsageRecoveryV1; UsageLinkageV1; UsageRecordV1; BatchUsageCountsV1; BatchUsageResultV1; BatchUsageRecordV1; _raw_unit; _capability_domains_used; _status_from_meta_and_receipt; _result; _recovery; _linkage; build_usage_record_v1; write_usage_record_v1; _batch_status; build_batch_usage_record_v1; write_batch_usage_record_v1; USAGE_RECORD_SCHEMA_VERSION; USAGE_RECORD_FILENAME
