# Zephyr Ingest Destination Ledger

Every tracked destination module under `zephyr_ingest/destinations`. Destination class existence is not treated as transaction/exactly-once/public schema support.

Ledgered files: 16

## `packages/zephyr-ingest/src/zephyr_ingest/destinations/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/__init__.py`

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
package_entrypoint, source_entry_exists_only

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/base.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/base.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: DeliveryReceiptSummaryV1; DeliveryReceipt; Destination
- functions: None observed from source.
- constants: _SHARED_FAILURE_KINDS; _SHARED_ERROR_CODES; _SHARED_FAILURE_KIND_MAP; _SHARED_ERROR_CODE_MAP
- protocols/dataclasses/models: protocols=Destination; dataclasses=DeliveryReceipt; TypedDict/models=DeliveryReceiptSummaryV1

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; pathlib import Path; typing import Any,Literal,Protocol,TypedDict
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import PartitionResult,RunMetaV1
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
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import PartitionResult,RunMetaV1
- contracts produced/returned: DeliveryReceiptSummaryV1; DeliveryReceipt; DeliveryReceiptSummaryV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=1; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/base.py`
- symbols: DeliveryReceiptSummaryV1; DeliveryReceipt; Destination; _SHARED_FAILURE_KINDS; _SHARED_ERROR_CODES; _SHARED_FAILURE_KIND_MAP; _SHARED_ERROR_CODE_MAP


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/clickhouse.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/clickhouse.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: ClickHouseDestination
- functions: _validate_identifier; _qualified_table; _failure_kind_and_retryability; _http_error_failure_kind; _http_error_retryable; send_delivery_payload_v1_to_clickhouse
- constants: _IDENTIFIER_RE
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ClickHouseDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import datetime,timezone; json; pathlib import Path; re
- third-party imports: httpx
- cross-package imports: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1; zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1

### 5. Entry points
- public entrypoints: send_delivery_payload_v1_to_clickhouse
- internal entrypoints: _validate_identifier; _qualified_table; _failure_kind_and_retryability; _http_error_failure_kind; _http_error_retryable
- CLI/runtime entrypoints if any: send_delivery_payload_v1_to_clickhouse

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: confirmed_network_io: confirmed HTTP/client call
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1
- contracts produced/returned: ClickHouseDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'clickhouse destination {field_name} must be a non-empty SQL identifier')
- except handlers: httpx.HTTPError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone. Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/clickhouse.py`
- symbols: ClickHouseDestination; _validate_identifier; _qualified_table; _failure_kind_and_retryability; _http_error_failure_kind; _http_error_retryable; send_delivery_payload_v1_to_clickhouse; _IDENTIFIER_RE


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/fanout.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/fanout.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: FanoutDestination
- functions: _aggregate_failed_child_details
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=FanoutDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; pathlib import Path; typing import Any
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import PartitionResult,RunMetaV1; zephyr_ingest.destinations.base import DeliveryReceipt,Destination
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: _aggregate_failed_child_details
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
- contracts imported: zephyr_core import PartitionResult,RunMetaV1
- contracts produced/returned: FanoutDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/fanout.py`
- symbols: FanoutDestination; _aggregate_failed_child_details


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/filesystem.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/filesystem.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: FilesystemDestination
- functions: _filesystem_failure_kind; _filesystem_retryable
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; pathlib import Path
- third-party imports: None observed from source.
- cross-package imports: it_stream import ItProcessResultV1; zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_ingest._internal.artifacts import dump_partition_artifacts; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.artifacts import dump_partition_artifacts

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: _filesystem_failure_kind; _filesystem_retryable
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
- false-positive patterns removed: lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: OSError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, local_implementation_observed, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/filesystem.py`
- symbols: FilesystemDestination; _filesystem_failure_kind; _filesystem_retryable


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/kafka.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/kafka.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: ProducerProtocol; KafkaDestination
- functions: _failure_kind_for_unflushed; _failure_kind_for_exception; _is_retryable_kafka_exception; send_delivery_payload_v1_to_kafka
- constants: None observed from source.
- protocols/dataclasses/models: protocols=ProducerProtocol; dataclasses=KafkaDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; logging; pathlib import Path; typing import Any,Protocol
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,RunMetaV1; zephyr_core.contracts.v1.models import PartitionResult; zephyr_ingest._internal.delivery_payload import DeliveryPayloadV1,build_delivery_payload_v1; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.delivery_payload import DeliveryPayloadV1,build_delivery_payload_v1

### 5. Entry points
- public entrypoints: send_delivery_payload_v1_to_kafka
- internal entrypoints: _failure_kind_for_unflushed; _failure_kind_for_exception; _is_retryable_kafka_exception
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
- false-positive patterns removed: lock substring; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,RunMetaV1; zephyr_core.contracts.v1.models import PartitionResult
- contracts produced/returned: KafkaDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/kafka.py`
- symbols: ProducerProtocol; KafkaDestination; _failure_kind_for_unflushed; _failure_kind_for_exception; _is_retryable_kafka_exception; send_delivery_payload_v1_to_kafka


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/local_vector.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/local_vector.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: None observed from source.
- functions: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_records; _metadata_for_record; _index_record; default_local_vector_destination_config_v1; write_local_vector_index_jsonl_v1; read_local_vector_index_jsonl_v1; write_local_vector_destination_manifest_v1; read_local_vector_destination_manifest_v1; run_local_vector_destination_write_v1
- constants: _SUPPORTED_INPUT_ARTIFACT_KIND; _INDEX_FORMAT
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; json; pathlib import Path; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,validate_module_artifact_ref_v1,validate_module_run_context_v1; zephyr_core.contracts.v2.vector_destination_contracts import VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,LocalVectorDestinationConfigV1,LocalVectorDestinationManifestV1,LocalVectorDestinationWriteResultV1,LocalVectorIndexRecordV1,validate_local_vector_destination_config_v1,validate_local_vector_destination_manifest_v1,validate_local_vector_destination_write_result_v1,validate_local_vector_index_record_v1; zephyr_core.contracts.v2.vector_payload_contracts import VectorPayloadRecordV1,validate_vector_payload_record_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_local_vector_destination_config_v1; write_local_vector_index_jsonl_v1; read_local_vector_index_jsonl_v1; write_local_vector_destination_manifest_v1; read_local_vector_destination_manifest_v1; run_local_vector_destination_write_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_records; _metadata_for_record; _index_record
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
- artifacts observed: local_vector_destination_manifest.json; local_vector_index.jsonl
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,validate_module_artifact_ref_v1,validate_module_run_context_v1; zephyr_core.contracts.v2.vector_destination_contracts import VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,LocalVectorDestinationConfigV1,LocalVectorDestinationManifestV1,LocalVectorDestinationWriteResultV1,LocalVectorIndexRecordV1,validate_local_vector_destination_config_v1,validate_local_vector_destination_manifest_v1,validate_local_vector_destination_write_result_v1,validate_local_vector_index_record_v1; zephyr_core.contracts.v2.vector_payload_contracts import VectorPayloadRecordV1,validate_vector_payload_record_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=local_vector_destination_manifest.json; local_vector_index.jsonl

### 8. Error handling
- raises: ValueError(f'Secret-like data is not allowed in local vector destination {field_name}'); ValueError(f'Unsupported input_artifact_kind: {input_artifact_kind}'); TypeError('vector_payload input payload must resolve to a list'); ValueError('vector_payload input must contain at least one record'); ValueError('Local vector destination manifest JSON must be an object'); ValueError(f'Local vector destination manifest referenced local index file does not exist: {local_index_path}'); ValueError('Local vector destination manifest local_index_sha256 does not match local_vector_index.jsonl'); TypeError('vector_payload entries must be objects'); ValueError(f'Unable to read local_vector_index.jsonl: {target_path}'); ValueError(f'local_vector_index.jsonl line {line_index} must be an object'); ValueError('local_vector_index.jsonl write_count does not match manifest'); ValueError('local_vector_index.jsonl dimensions do not match manifest'); ValueError('local_vector_index.jsonl sha256 does not match manifest'); ValueError(f'Invalid JSON in local vector destination manifest: {target_path}'); ValueError(f'Unable to read local vector destination manifest: {target_path}'); ValueError(f'Invalid JSON in local_vector_index.jsonl line {line_index}'); TypeError('vector_payload_result must be an object when provided'); ValueError("vector_payload input payload must contain 'records', 'vector_payload_result', or 'vector_payload'")
- except handlers: OSError; json.JSONDecodeError; OSError; json.JSONDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _config_sha256; default_local_vector_destination_config_v1; default_local_vector_destination_config_v1; config_sha256; config metadata

### 10. Current support status
destination_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/local_vector.py`
- symbols: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_records; _metadata_for_record; _index_record; default_local_vector_destination_config_v1; write_local_vector_index_jsonl_v1; read_local_vector_index_jsonl_v1; write_local_vector_destination_manifest_v1; read_local_vector_destination_manifest_v1; run_local_vector_destination_write_v1; _SUPPORTED_INPUT_ARTIFACT_KIND; _INDEX_FORMAT


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/loki.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/loki.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: LokiDestination
- functions: _push_url; _timestamp_ns; _stream_labels; _status_retryable; _status_failure_kind; _http_error_failure_kind; _http_error_retryable; send_delivery_payload_v1_to_loki
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=LokiDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import datetime,timezone; json; pathlib import Path; urllib.parse import urlsplit,urlunsplit
- third-party imports: httpx
- cross-package imports: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1; zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1

### 5. Entry points
- public entrypoints: send_delivery_payload_v1_to_loki
- internal entrypoints: _push_url; _timestamp_ns; _stream_labels; _status_retryable; _status_failure_kind; _http_error_failure_kind; _http_error_retryable
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: confirmed_filesystem_write
- network IO: confirmed_network_io: confirmed HTTP/client call
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1
- contracts produced/returned: LokiDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: httpx.HTTPError; ValueError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/loki.py`
- symbols: LokiDestination; _push_url; _timestamp_ns; _stream_labels; _status_retryable; _status_failure_kind; _http_error_failure_kind; _http_error_retryable; send_delivery_payload_v1_to_loki


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/mongodb.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/mongodb.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: MongoReplaceResultProtocol; MongoCollectionProtocol; MongoDatabaseProtocol; MongoClientProtocol; MongoClientFactory; MongoDBDestination
- functions: make_mongodb_collection; _validate_name; _validate_write_mode; _exception_failure_kind; _exception_retryable; _build_document; send_delivery_payload_v1_to_mongodb
- constants: _SUPPORTED_WRITE_MODES
- protocols/dataclasses/models: protocols=MongoReplaceResultProtocol; MongoCollectionProtocol; MongoDatabaseProtocol; MongoClientProtocol; MongoClientFactory; dataclasses=MongoDBDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; importlib; pathlib import Path; typing import Mapping,Protocol,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1; zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1

### 5. Entry points
- public entrypoints: make_mongodb_collection; send_delivery_payload_v1_to_mongodb
- internal entrypoints: _validate_name; _validate_write_mode; _exception_failure_kind; _exception_retryable; _build_document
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
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1
- contracts produced/returned: MongoDBDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'mongodb destination {field_name} must be a non-empty string'); ValueError(f'mongodb destination write_mode must be one of: {allowed}')
- except handlers: Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Live network/service behavior is not proven by source alone. Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/mongodb.py`
- symbols: MongoReplaceResultProtocol; MongoCollectionProtocol; MongoDatabaseProtocol; MongoClientProtocol; MongoClientFactory; MongoDBDestination; make_mongodb_collection; _validate_name; _validate_write_mode; _exception_failure_kind; _exception_retryable; _build_document; send_delivery_payload_v1_to_mongodb; _SUPPORTED_WRITE_MODES


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/opensearch.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/opensearch.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: OpenSearchDestination
- functions: _should_retry_status; _status_failure_kind; _http_error_failure_kind; _http_error_retryable; _build_document; send_delivery_payload_v1_to_opensearch
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=OpenSearchDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; pathlib import Path; typing import cast
- third-party imports: httpx
- cross-package imports: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1; zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1

### 5. Entry points
- public entrypoints: send_delivery_payload_v1_to_opensearch
- internal entrypoints: _should_retry_status; _status_failure_kind; _http_error_failure_kind; _http_error_retryable; _build_document
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: confirmed_network_io: confirmed HTTP/client call
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: response.json
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1
- contracts produced/returned: OpenSearchDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=response.json

### 8. Error handling
- raises: None observed from source.
- except handlers: httpx.HTTPError; json.JSONDecodeError; json.JSONDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/opensearch.py`
- symbols: OpenSearchDestination; _should_retry_status; _status_failure_kind; _http_error_failure_kind; _http_error_retryable; _build_document; send_delivery_payload_v1_to_opensearch


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/remote_vector.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/remote_vector.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: None observed from source.
- functions: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_records; _metadata_payload; _source_payload; _request_record; _chunked_records; default_remote_vector_destination_config_v1; build_remote_vector_batch_request_v1; write_remote_vector_destination_manifest_v1; read_remote_vector_destination_manifest_v1; _write_json_artifact; _fake_remote_response_records; _weaviate_response_records; run_remote_vector_destination_write_v1
- constants: _SUPPORTED_INPUT_ARTIFACT_KIND
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; json; pathlib import Path; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,validate_module_artifact_ref_v1,validate_module_run_context_v1; zephyr_core.contracts.v2.remote_vector_destination_contracts import REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,RemoteVectorDestinationBatchRequestV1,RemoteVectorDestinationConfigV1,RemoteVectorDestinationManifestV1,RemoteVectorDestinationRequestRecordV1,RemoteVectorDestinationResponseRecordV1,RemoteVectorDestinationWriteResultV1,validate_remote_vector_destination_batch_request_v1,validate_remote_vector_destination_config_v1,validate_remote_vector_destination_manifest_v1,validate_remote_vector_destination_request_record_v1,validate_remote_vector_destination_response_record_v1,validate_remote_vector_destination_write_result_v1; zephyr_core.contracts.v2.remote_vector_destination_registry import resolve_remote_vector_destination_readiness_v1; zephyr_core.contracts.v2.vector_payload_contracts import VectorPayloadRecordV1,validate_vector_payload_record_v1; zephyr_ingest.destinations.weaviate_compatible import WeaviateCompatibleHttpClient,execute_weaviate_compatible_request_v1,parse_weaviate_compatible_response_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_remote_vector_destination_config_v1; build_remote_vector_batch_request_v1; write_remote_vector_destination_manifest_v1; read_remote_vector_destination_manifest_v1; run_remote_vector_destination_write_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_records; _metadata_payload; _source_payload; _request_record; _chunked_records; _write_json_artifact; _fake_remote_response_records; _weaviate_response_records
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
- artifacts observed: remote_vector_destination_manifest.json; remote_vector_request.json; remote_vector_response.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,validate_module_artifact_ref_v1,validate_module_run_context_v1; zephyr_core.contracts.v2.remote_vector_destination_contracts import REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,RemoteVectorDestinationBatchRequestV1,RemoteVectorDestinationConfigV1,RemoteVectorDestinationManifestV1,RemoteVectorDestinationRequestRecordV1,RemoteVectorDestinationResponseRecordV1,RemoteVectorDestinationWriteResultV1,validate_remote_vector_destination_batch_request_v1,validate_remote_vector_destination_config_v1,validate_remote_vector_destination_manifest_v1,validate_remote_vector_destination_request_record_v1,validate_remote_vector_destination_response_record_v1,validate_remote_vector_destination_write_result_v1; zephyr_core.contracts.v2.remote_vector_destination_registry import resolve_remote_vector_destination_readiness_v1; zephyr_core.contracts.v2.vector_payload_contracts import VectorPayloadRecordV1,validate_vector_payload_record_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=remote_vector_destination_manifest.json; remote_vector_request.json; remote_vector_response.json

### 8. Error handling
- raises: ValueError(f'Secret-like data is not allowed in remote vector destination {field_name}'); ValueError(f'Unsupported input_artifact_kind: {input_artifact_kind}'); TypeError('vector_payload input payload must resolve to a list'); ValueError('vector_payload input must contain at least one record'); ValueError('Remote vector destination manifest JSON must be an object'); ValueError('Remote vector destination manifest request_sha256 does not match remote_vector_request.json'); ValueError('Remote vector destination manifest response_sha256 does not match remote_vector_response.json'); ValueError('weaviate_compatible credential env var value is missing'); ValueError(f"Remote vector destination 'weaviate_compatible' is not runtime-ready: {readiness['missing_reason']}"); TypeError('vector_payload entries must be objects'); ValueError(f'Invalid JSON in remote vector destination manifest: {target_path}'); ValueError(f'Unable to read remote vector destination manifest: {target_path}'); TypeError('vector_payload_result must be an object when provided'); ValueError("vector_payload input payload must contain 'records', 'vector_payload_result', or 'vector_payload'")
- except handlers: json.JSONDecodeError; OSError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _config_sha256; default_remote_vector_destination_config_v1; default_remote_vector_destination_config_v1; config_sha256; config metadata

### 10. Current support status
destination_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/remote_vector.py`
- symbols: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_records; _metadata_payload; _source_payload; _request_record; _chunked_records; default_remote_vector_destination_config_v1; build_remote_vector_batch_request_v1; write_remote_vector_destination_manifest_v1; read_remote_vector_destination_manifest_v1; _write_json_artifact; _fake_remote_response_records; _weaviate_response_records; run_remote_vector_destination_write_v1; _SUPPORTED_INPUT_ARTIFACT_KIND


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/s3.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/s3.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: S3ObjectWriterProtocol; S3Destination
- functions: make_s3_object_writer; _normalize_prefix; build_s3_delivery_object_key; _status_failure_kind; _status_retryable; _exception_failure_kind; _exception_retryable; send_delivery_payload_v1_to_s3
- constants: None observed from source.
- protocols/dataclasses/models: protocols=S3ObjectWriterProtocol; dataclasses=S3Destination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; importlib; json; pathlib import Path; typing import Mapping,Protocol,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1; zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1

### 5. Entry points
- public entrypoints: make_s3_object_writer; build_s3_delivery_object_key; send_delivery_payload_v1_to_s3
- internal entrypoints: _normalize_prefix; _status_failure_kind; _status_retryable; _exception_failure_kind; _exception_retryable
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
- false-positive patterns removed: .get(; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1
- contracts produced/returned: S3Destination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/s3.py`
- symbols: S3ObjectWriterProtocol; S3Destination; make_s3_object_writer; _normalize_prefix; build_s3_delivery_object_key; _status_failure_kind; _status_retryable; _exception_failure_kind; _exception_retryable; send_delivery_payload_v1_to_s3


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/sqlite.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/sqlite.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: SqliteDestination
- functions: _validate_table_name; _failure_kind_for_sqlite_exception; _is_retryable_sqlite_exception; send_delivery_payload_v1_to_sqlite
- constants: _IDENTIFIER_RE
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=SqliteDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import datetime,timezone; json; pathlib import Path; re; sqlite3
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1; zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1

### 5. Entry points
- public entrypoints: send_delivery_payload_v1_to_sqlite
- internal entrypoints: _validate_table_name; _failure_kind_for_sqlite_exception; _is_retryable_sqlite_exception
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: confirmed_database_io
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: self.db
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1
- contracts produced/returned: SqliteDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=self.db

### 8. Error handling
- raises: ValueError('sqlite destination table_name must be a non-empty SQL identifier')
- except handlers: sqlite3.Error; OSError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Live network/service behavior is not proven by source alone. Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/sqlite.py`
- symbols: SqliteDestination; _validate_table_name; _failure_kind_for_sqlite_exception; _is_retryable_sqlite_exception; send_delivery_payload_v1_to_sqlite; _IDENTIFIER_RE


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: WeaviateBatchProtocol; WeaviateBatchManagerProtocol; WeaviateCollectionProtocol; WeaviateDestination
- functions: _status_failure_kind; _status_retryable; weaviate_failed_object_status; classify_weaviate_failed_objects; weaviate_exception_failure_kind; weaviate_exception_retryable
- constants: None observed from source.
- protocols/dataclasses/models: protocols=WeaviateBatchProtocol; WeaviateBatchManagerProtocol; WeaviateCollectionProtocol; dataclasses=WeaviateDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; contextlib import AbstractContextManager; dataclasses import dataclass; logging; pathlib import Path; typing import Any,Protocol,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_ingest.delivery_idempotency import normalize_weaviate_delivery_object_id; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: weaviate_failed_object_status; classify_weaviate_failed_objects; weaviate_exception_failure_kind; weaviate_exception_retryable
- internal entrypoints: _status_failure_kind; _status_retryable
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
- false-positive patterns removed: .get(; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1
- contracts produced/returned: WeaviateDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate.py`
- symbols: WeaviateBatchProtocol; WeaviateBatchManagerProtocol; WeaviateCollectionProtocol; WeaviateDestination; _status_failure_kind; _status_retryable; weaviate_failed_object_status; classify_weaviate_failed_objects; weaviate_exception_failure_kind; weaviate_exception_retryable


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate_compatible.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate_compatible.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: None observed from source.
- functions: _redact_error_message; _batch_endpoint_url; build_weaviate_compatible_request_v1; parse_weaviate_compatible_response_v1; execute_weaviate_compatible_request_v1; _coerce_client_response
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Callable,Mapping; json; typing import cast; urllib import error; urllib import request
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.remote_vector_destination_contracts import RemoteVectorDestinationBatchRequestV1,RemoteVectorDestinationConfigV1,RemoteVectorDestinationResponseRecordV1,validate_remote_vector_destination_batch_request_v1,validate_remote_vector_destination_config_v1,validate_remote_vector_destination_response_record_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_weaviate_compatible_request_v1; parse_weaviate_compatible_response_v1; execute_weaviate_compatible_request_v1
- internal entrypoints: _redact_error_message; _batch_endpoint_url; _coerce_client_response
- CLI/runtime entrypoints if any: _coerce_client_response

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
- contracts imported: zephyr_core.contracts.v2.remote_vector_destination_contracts import RemoteVectorDestinationBatchRequestV1,RemoteVectorDestinationConfigV1,RemoteVectorDestinationResponseRecordV1,validate_remote_vector_destination_batch_request_v1,validate_remote_vector_destination_config_v1,validate_remote_vector_destination_response_record_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError('weaviate_compatible endpoint_url is required'); ValueError('weaviate_compatible response JSON must be an object'); ValueError('weaviate_compatible remote error response'); ValueError('weaviate_compatible response objects must be a list when provided'); ValueError('weaviate_compatible HTTP error'); ValueError('weaviate_compatible network error'); ValueError('weaviate_compatible timeout'); ValueError('weaviate_compatible response was not valid JSON'); ValueError('weaviate_compatible response objects entries must be objects')
- except handlers: urllib_error.HTTPError; urllib_error.URLError; TimeoutError; json.JSONDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
destination_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/weaviate_compatible.py`
- symbols: _redact_error_message; _batch_endpoint_url; build_weaviate_compatible_request_v1; parse_weaviate_compatible_response_v1; execute_weaviate_compatible_request_v1; _coerce_client_response


## `packages/zephyr-ingest/src/zephyr_ingest/destinations/webhook.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/destinations/webhook.py`

### 2. Current factual role
Ingest destination connector module that can produce DeliveryReceipt-shaped results when called.

### 3. Defined symbols
- classes: DeliveryRetryConfig; WebhookDestination
- functions: _default_headers; _default_retry; _should_retry_status; _status_failure_kind; _parse_retry_after_ms; _rate_limit_delay_ms; _backoff_ms; _retry_delay_ms; _is_retryable_http_error; _http_error_failure_kind
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=DeliveryRetryConfig; WebhookDestination; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; json; math; pathlib import Path; time; typing import Any,Mapping
- third-party imports: httpx
- cross-package imports: zephyr_core import ErrorCode,PartitionResult,RunMetaV1; zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: zephyr_ingest._internal.delivery_payload import build_delivery_payload_v1

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: _default_headers; _default_retry; _should_retry_status; _status_failure_kind; _parse_retry_after_ms; _rate_limit_delay_ms; _backoff_ms; _retry_delay_ms; _is_retryable_http_error; _http_error_failure_kind
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: confirmed_network_io: confirmed HTTP/client call
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: elements.json; normalized.txt; run_meta.json
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,RunMetaV1
- contracts produced/returned: DeliveryRetryConfig; WebhookDestination
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=elements.json; normalized.txt; run_meta.json

### 8. Error handling
- raises: None observed from source.
- except handlers: ValueError; httpx.HTTPError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: DeliveryRetryConfig

### 10. Current support status
destination_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a destination connector class/function exists with the imports and side effects listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Destination module existence does not prove transaction/compensation/exactly-once delivery.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/destinations/webhook.py`
- symbols: DeliveryRetryConfig; WebhookDestination; _default_headers; _default_retry; _should_retry_status; _status_failure_kind; _parse_retry_after_ms; _rate_limit_delay_ms; _backoff_ms; _retry_delay_ms; _is_retryable_http_error; _http_error_failure_kind
