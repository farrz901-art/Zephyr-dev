# Zephyr Ingest Runtime Ledger

Runner, queue, worker, locks, replay, delivery boundary, config/spec/obs, `_internal`, pipeline, and workflow source files.

Ledgered files: 56

## `packages/zephyr-ingest/src/zephyr_ingest/_internal/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/__init__.py`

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
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _write_text; _write_json; dump_partition_artifacts
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import asdict; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream import ItProcessResultV1; zephyr_core import PartitionResult; zephyr_core.contracts.v1.run_meta import RunMetaV1; zephyr_ingest._internal.flow_artifact_adapters import dump_flow_specific_artifacts; zephyr_ingest._internal.package_manifest import write_package_manifest_for_run
- private/internal imports: zephyr_ingest._internal.flow_artifact_adapters import dump_flow_specific_artifacts; zephyr_ingest._internal.package_manifest import write_package_manifest_for_run

### 5. Entry points
- public entrypoints: dump_partition_artifacts
- internal entrypoints: _write_text; _write_json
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
- artifacts observed: elements.json; normalized.txt; run_meta.json
- false-positive patterns removed: .get(; run(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import PartitionResult; zephyr_core.contracts.v1.run_meta import RunMetaV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=elements.json; normalized.txt; run_meta.json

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
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/artifacts.py`
- symbols: _write_text; _write_json; dump_partition_artifacts


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_dlq.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_dlq.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _slug; write_delivery_dlq
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import asdict; datetime import datetime,timezone; json; pathlib import Path; re; typing import Any
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v1.run_meta import RunMetaV1; zephyr_ingest.destinations.base import DeliveryReceipt
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: write_delivery_dlq
- internal entrypoints: _slug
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
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v1.run_meta import RunMetaV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_dlq.py`
- symbols: _slug; write_delivery_dlq


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_payload.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_payload.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _is_it_stream_run_meta; build_artifacts_paths_v1; build_artifacts_paths_for_run_meta_v1; _truncate_text; _read_text_if_available; _elements_count; _records_preview; _normalized_text_evidence; _partition_result_records_preview; _it_result_records_preview; build_delivery_content_evidence_v1_from_result; build_delivery_content_evidence_v1; _manifest_primary_artifact_kinds; _manifest_primary_outputs; build_delivery_package_summary_v1; build_delivery_payload_v1; build_delivery_payload_v1_from_run_meta_dict
- constants: DELIVERY_NORMALIZED_TEXT_PREVIEW_MAX_CHARS; DELIVERY_RECORDS_PREVIEW_MAX_RECORDS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; hashlib; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream import ItProcessResultV1; zephyr_core import PartitionResult; zephyr_core.contracts.v1.run_meta import RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DELIVERY_PAYLOAD_SCHEMA_VERSION,ArtifactsPathsV1,DeliveryContentEvidenceV1,DeliveryPackageSummaryV1,DeliveryPayloadV1; zephyr_ingest._internal.artifacts import dump_partition_artifacts; zephyr_ingest._internal.package_manifest import PACKAGE_MANIFEST_FILENAME,load_package_manifest_if_available; zephyr_ingest._internal.run_index import load_package_summary_for_run
- private/internal imports: zephyr_ingest._internal.artifacts import dump_partition_artifacts; zephyr_ingest._internal.package_manifest import PACKAGE_MANIFEST_FILENAME,load_package_manifest_if_available; zephyr_ingest._internal.run_index import load_package_summary_for_run

### 5. Entry points
- public entrypoints: build_artifacts_paths_v1; build_artifacts_paths_for_run_meta_v1; build_delivery_content_evidence_v1_from_result; build_delivery_content_evidence_v1; build_delivery_package_summary_v1; build_delivery_payload_v1; build_delivery_payload_v1_from_run_meta_dict
- internal entrypoints: _is_it_stream_run_meta; _truncate_text; _read_text_if_available; _elements_count; _records_preview; _normalized_text_evidence; _partition_result_records_preview; _it_result_records_preview; _manifest_primary_artifact_kinds; _manifest_primary_outputs
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: checkpoint.json; elements.json; logs.jsonl; normalized.txt; records.jsonl; run_meta.json
- false-positive patterns removed: .get(; run(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import PartitionResult; zephyr_core.contracts.v1.run_meta import RunMetaV1; zephyr_core.contracts.v2.delivery_payload import DELIVERY_PAYLOAD_SCHEMA_VERSION,ArtifactsPathsV1,DeliveryContentEvidenceV1,DeliveryPackageSummaryV1,DeliveryPayloadV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=checkpoint.json; elements.json; logs.jsonl; normalized.txt; records.jsonl; run_meta.json

### 8. Error handling
- raises: None observed from source.
- except handlers: FileNotFoundError; OSError; json.JSONDecodeError; json.JSONDecodeError; json.JSONDecodeError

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
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/delivery_payload.py`
- symbols: _is_it_stream_run_meta; build_artifacts_paths_v1; build_artifacts_paths_for_run_meta_v1; _truncate_text; _read_text_if_available; _elements_count; _records_preview; _normalized_text_evidence; _partition_result_records_preview; _it_result_records_preview; build_delivery_content_evidence_v1_from_result; build_delivery_content_evidence_v1; _manifest_primary_artifact_kinds; _manifest_primary_outputs; build_delivery_package_summary_v1; build_delivery_payload_v1; build_delivery_payload_v1_from_run_meta_dict; DELIVERY_NORMALIZED_TEXT_PREVIEW_MAX_CHARS; DELIVERY_RECORDS_PREVIEW_MAX_RECORDS


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/flow_artifact_adapters.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/flow_artifact_adapters.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: _ItArtifactAdapter
- functions: dump_flow_specific_artifacts
- constants: None observed from source.
- protocols/dataclasses/models: protocols=_ItArtifactAdapter; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; importlib import import_module; pathlib import Path; typing import Protocol,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream import ItProcessResultV1; zephyr_core.contracts.v1.run_meta import RunProvenanceV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: dump_flow_specific_artifacts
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
- contracts imported: zephyr_core.contracts.v1.run_meta import RunProvenanceV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
adapter_or_facade_observed, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Adapter/facade existence does not prove broad public API or runtime support.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/flow_artifact_adapters.py`
- symbols: _ItArtifactAdapter; dump_flow_specific_artifacts


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/kafka_producer.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/kafka_producer.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: _ConfluentProducerAdapter
- functions: make_kafka_producer
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; logging; typing import TYPE_CHECKING,Any,cast
- third-party imports: confluent_kafka import Producer
- cross-package imports: zephyr_ingest.destinations.kafka import ProducerProtocol
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: make_kafka_producer
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: confirmed_network_io: external client dependency import/call path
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
- raises: ImportError('Kafka client not available. Install with: uv pip install zephyr-ingest[kafka]')
- except handlers: ImportError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: Real Kafka producer factory (requires kafka optional extra).

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/kafka_producer.py`
- symbols: _ConfluentProducerAdapter; make_kafka_producer


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/package_manifest.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/package_manifest.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _engine_name; _engine_strategy; _flow_kind; _manifest_metadata; _artifact_specs_for_run; write_package_manifest_for_run; load_package_manifest_if_available
- constants: PACKAGE_MANIFEST_FILENAME
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.package_manifest_builder import ArtifactBuildSpecV1,build_package_manifest_v1,write_package_manifest_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: write_package_manifest_for_run; load_package_manifest_if_available
- internal entrypoints: _engine_name; _engine_strategy; _flow_kind; _manifest_metadata; _artifact_specs_for_run
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: checkpoint.json; delivery_receipt.json; elements.json; logs.jsonl; normalized.txt; package_manifest.json; records.jsonl; run_meta.json; usage_record.json
- false-positive patterns removed: .get(; run(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.package_manifest_builder import ArtifactBuildSpecV1,build_package_manifest_v1,write_package_manifest_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=checkpoint.json; delivery_receipt.json; elements.json; logs.jsonl; normalized.txt; package_manifest.json; records.jsonl; run_meta.json; usage_record.json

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
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/package_manifest.py`
- symbols: _engine_name; _engine_strategy; _flow_kind; _manifest_metadata; _artifact_specs_for_run; write_package_manifest_for_run; load_package_manifest_if_available; PACKAGE_MANIFEST_FILENAME


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/retry_policy.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/retry_policy.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: is_retryable_exception
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; socket; typing import cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: is_retryable_exception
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
- contracts imported: zephyr_core import ErrorCode,ZephyrError
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
contract_or_policy_only, support_boundary_only, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/retry_policy.py`
- symbols: is_retryable_exception


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/run_index.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/run_index.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _write_json_atomic; _write_text_atomic; _load_json_dict; _load_manifest; _manifest_source_filename; _artifact_summary; _primary_artifact_kinds; _primary_outputs; _package_view_payload; _package_readme_text; _run_meta_counts_for_run; _manifest_paths_for_run; refresh_run_index_for_run; load_package_summary_for_run
- constants: _RUN_INDEX_WRITE_LOCK
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; json; os; pathlib import Path; shutil; threading; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,ZephyrError; zephyr_core.contracts.v1.enums import RunOutcome; zephyr_core.contracts.v2.package_display import build_display_name_v1,build_safe_package_name_v1; zephyr_core.contracts.v2.package_manifest import ArtifactDescriptorV1,PackageManifestV1,validate_package_manifest_v1; zephyr_core.contracts.v2.run_index import PACKAGE_INDEX_ENTRY_SCHEMA_VERSION,PACKAGE_VIEW_SCHEMA_VERSION,RUN_INDEX_SCHEMA_VERSION,PackageIndexEntryV1,PackageViewArtifactSummaryV1,PackageViewMachineIdentityV1,PackageViewV1,validate_package_index_entry_v1,validate_package_view_v1,validate_run_index_v1; zephyr_ingest._internal.package_manifest import PACKAGE_MANIFEST_FILENAME
- private/internal imports: zephyr_ingest._internal.package_manifest import PACKAGE_MANIFEST_FILENAME

### 5. Entry points
- public entrypoints: refresh_run_index_for_run; load_package_summary_for_run
- internal entrypoints: _write_json_atomic; _write_text_atomic; _load_json_dict; _load_manifest; _manifest_source_filename; _artifact_summary; _primary_artifact_kinds; _primary_outputs; _package_view_payload; _package_readme_text; _run_meta_counts_for_run; _manifest_paths_for_run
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
- artifacts observed: package_index.jsonl; package_view.json; run_index.json; run_meta.json
- false-positive patterns removed: .get(; lock substring; run(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,ZephyrError; zephyr_core.contracts.v1.enums import RunOutcome; zephyr_core.contracts.v2.package_display import build_display_name_v1,build_safe_package_name_v1; zephyr_core.contracts.v2.package_manifest import ArtifactDescriptorV1,PackageManifestV1,validate_package_manifest_v1; zephyr_core.contracts.v2.run_index import PACKAGE_INDEX_ENTRY_SCHEMA_VERSION,PACKAGE_VIEW_SCHEMA_VERSION,RUN_INDEX_SCHEMA_VERSION,PackageIndexEntryV1,PackageViewArtifactSummaryV1,PackageViewMachineIdentityV1,PackageViewV1,validate_package_index_entry_v1,validate_package_view_v1,validate_run_index_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=package_index.jsonl; package_view.json; run_index.json; run_meta.json

### 8. Error handling
- raises: ZephyrError(ErrorCode.DELIVERY_INVALID_PAYLOAD, 'Package manifest missing or invalid while building run index', details={'manifest_path': str(path)})
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: profile; profile

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/run_index.py`
- symbols: _write_json_atomic; _write_text_atomic; _load_json_dict; _load_manifest; _manifest_source_filename; _artifact_summary; _primary_artifact_kinds; _primary_outputs; _package_view_payload; _package_readme_text; _run_meta_counts_for_run; _manifest_paths_for_run; refresh_run_index_for_run; load_package_summary_for_run; _RUN_INDEX_WRITE_LOCK


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/utils.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/utils.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: sha256_file
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; hashlib import sha256; pathlib import Path
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: sha256_file
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/utils.py`
- symbols: sha256_file


## `packages/zephyr-ingest/src/zephyr_ingest/_internal/weaviate_client.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/_internal/weaviate_client.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: WeaviateClientProtocol; WeaviateConnectParams
- functions: connect_weaviate_and_get_collection
- constants: None observed from source.
- protocols/dataclasses/models: protocols=WeaviateClientProtocol; dataclasses=WeaviateConnectParams; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; importlib; typing import Any,Protocol,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.destinations.weaviate import WeaviateCollectionProtocol
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: connect_weaviate_and_get_collection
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
- contracts produced/returned: WeaviateConnectParams
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: RuntimeError('weaviate.connect_to_custom not found (unexpected weaviate-client install)'); RuntimeError('weaviate.classes.init.Auth not found (unexpected weaviate-client install)'); ImportError("weaviate-client is not installed. Install with: uv sync --extra weaviate or uv pip install 'zephyr-ingest[weaviate]'"); RuntimeError('Weaviate client has no .collections attribute'); RuntimeError('Weaviate client collections has neither .get nor .use')
- except handlers: ModuleNotFoundError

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
- file: `packages/zephyr-ingest/src/zephyr_ingest/_internal/weaviate_client.py`
- symbols: WeaviateClientProtocol; WeaviateConnectParams; connect_weaviate_and_get_collection


## `packages/zephyr-ingest/src/zephyr_ingest/config/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.config.errors import ConfigError; zephyr_ingest.config.models import KafkaConfigV1,WeaviateConfigV1,WebhookConfigV1; zephyr_ingest.config.snapshot_v1 import CONFIG_SNAPSHOT_SCHEMA_VERSION,ConfigSnapshotV1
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
- config-like symbols/strings: ConfigError; KafkaConfigV1; WebhookConfigV1; WeaviateConfigV1; CONFIG_SNAPSHOT_SCHEMA_VERSION; ConfigSnapshotV1

### 10. Current support status
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/config/argparse_extract.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/argparse_extract.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _is_str; _is_int; _is_float; get_opt_str; get_req_str; get_bool; get_int; get_opt_int; get_float; get_opt_float; get_str_list
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; argparse; typing import Any,Sequence,TypeGuard,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.config.errors import ConfigError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: get_opt_str; get_req_str; get_bool; get_int; get_opt_int; get_float; get_opt_float; get_str_list
- internal entrypoints: _is_str; _is_int; _is_float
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
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ConfigError(f'--{name.replace('_', '-')} must be a string'); ConfigError(f'--{name.replace('_', '-')} must be a bool'); ConfigError(f'--{name.replace('_', '-')} must be an int'); ConfigError(f'--{name.replace('_', '-')} must be an int'); ConfigError(f'--{name.replace('_', '-')} must be a float'); ConfigError(f'--{name.replace('_', '-')} must be a float'); ConfigError(f'--{name.replace('_', '-')} must be a list[str]'); ConfigError(f'--{name.replace('_', '-')} is required')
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
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/argparse_extract.py`
- symbols: _is_str; _is_int; _is_float; get_opt_str; get_req_str; get_bool; get_int; get_opt_int; get_float; get_opt_float; get_str_list


## `packages/zephyr-ingest/src/zephyr_ingest/config/cli_presence.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/cli_presence.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: collect_present_flags; any_flag_present
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Iterable
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: collect_present_flags; any_flag_present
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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/cli_presence.py`
- symbols: collect_present_flags; any_flag_present


## `packages/zephyr-ingest/src/zephyr_ingest/config/constants.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/constants.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: UNS_API_KEY_ENV_NAMES; WEAVIATE_API_KEY_ENV_NAMES
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Final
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
- environment variables: confirmed_env_input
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
- env vars: ZEPHYR_UNS_API_KEY; ZEPHYR_WEAVIATE_API_KEY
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
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/constants.py`
- symbols: UNS_API_KEY_ENV_NAMES; WEAVIATE_API_KEY_ENV_NAMES


## `packages/zephyr-ingest/src/zephyr_ingest/config/env_overlay.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/env_overlay.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _normalize_secret; first_env; overlay_uns_api_key; overlay_weaviate_api_key
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import replace; os
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.config.constants import UNS_API_KEY_ENV_NAMES,WEAVIATE_API_KEY_ENV_NAMES; zephyr_ingest.config.models import WeaviateConfigV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: first_env; overlay_uns_api_key; overlay_weaviate_api_key
- internal entrypoints: _normalize_secret
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: confirmed_env_input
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
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/env_overlay.py`
- symbols: _normalize_secret; first_env; overlay_uns_api_key; overlay_weaviate_api_key


## `packages/zephyr-ingest/src/zephyr_ingest/config/errors.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/errors.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ConfigError
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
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
- config-like symbols/strings: ConfigError; Raised when CLI/config inputs are invalid.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/errors.py`
- symbols: ConfigError


## `packages/zephyr-ingest/src/zephyr_ingest/config/file_toml_v1.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/file_toml_v1.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: RunFileV1; RetryFileV1; WebhookDestFileV1; KafkaDestFileV1; WeaviateDestFileV1; S3DestFileV1; OpenSearchDestFileV1; ClickHouseDestFileV1; MongoDBDestFileV1; LokiDestFileV1; SqliteDestFileV1; DestinationsFileV1; ConfigFileV1
- functions: _as_table; _unknown_keys; _opt_str; _opt_int; _opt_float; _opt_bool; load_config_file_v1
- constants: DEFAULT_FILE_SCHEMA_VERSION
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=RunFileV1; RetryFileV1; WebhookDestFileV1; KafkaDestFileV1; WeaviateDestFileV1; S3DestFileV1; OpenSearchDestFileV1; ClickHouseDestFileV1; MongoDBDestFileV1; LokiDestFileV1; SqliteDestFileV1; DestinationsFileV1; ConfigFileV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; pathlib import Path; tomllib; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.config.errors import ConfigError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: load_config_file_v1
- internal entrypoints: _as_table; _unknown_keys; _opt_str; _opt_int; _opt_float; _opt_bool
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: destinations.sqlite
- false-positive patterns removed: .get(; lock substring; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: RunFileV1; RetryFileV1; WebhookDestFileV1; KafkaDestFileV1; WeaviateDestFileV1; S3DestFileV1; OpenSearchDestFileV1; ClickHouseDestFileV1; MongoDBDestFileV1; LokiDestFileV1; SqliteDestFileV1; DestinationsFileV1; ConfigFileV1; RunFileV1; RetryFileV1; WebhookDestFileV1; KafkaDestFileV1; WeaviateDestFileV1; S3DestFileV1; OpenSearchDestFileV1; ClickHouseDestFileV1; MongoDBDestFileV1; LokiDestFileV1; SqliteDestFileV1; DestinationsFileV1; ConfigFileV1
- JSON/artifact/schema shapes observed: schema_versions=DEFAULT_FILE_SCHEMA_VERSION; literals=None observed from source.; artifacts=destinations.sqlite

### 8. Error handling
- raises: ConfigError(f'{path}.{key} must be a string'); ConfigError(f'{path}.{key} must be an int'); ConfigError(f'{path}.{key} must be a float'); ConfigError(f'{path}.{key} must be a bool'); ConfigError(f'{path} must be a TOML table'); ConfigError(f'{path} must be a TOML table'); ConfigError(f'Unknown keys at {path}: {', '.join(sorted(bad))}'); ConfigError(f'{path}.{key} must be an int (not bool)'); ConfigError(f'{path}.{key} must be a float (not bool)'); ConfigError(f'Unsupported config schema_version: {schema_version} (expected 1)'); ConfigError('root.schema_version must be an int'); ConfigError('destinations.webhook.url is required when [destinations.webhook] is present'); ConfigError('destinations.kafka.topic and destinations.kafka.brokers are required when [destinations.kafka] is present'); ConfigError('destinations.weaviate.collection is required when [destinations.weaviate] is present'); ConfigError('destinations.s3.bucket, destinations.s3.region, destinations.s3.access_key, and destinations.s3.secret_key are required when [destinations.s3] is present'); ConfigError('destinations.opensearch.url and destinations.opensearch.index are required when [destinations.opensearch] is present'); ConfigError('destinations.clickhouse.url and destinations.clickhouse.table are required when [destinations.clickhouse] is present'); ConfigError('destinations.mongodb.uri, destinations.mongodb.database, and destinations.mongodb.collection are required when [destinations.mongodb] is present'); ConfigError('destinations.loki.url and destinations.loki.stream are required when [destinations.loki] is present'); ConfigError('destinations.sqlite.file_path is required when [destinations.sqlite] is present')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: ConfigFileV1; load_config_file_v1; Unsupported config schema_version:

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/file_toml_v1.py`
- symbols: RunFileV1; RetryFileV1; WebhookDestFileV1; KafkaDestFileV1; WeaviateDestFileV1; S3DestFileV1; OpenSearchDestFileV1; ClickHouseDestFileV1; MongoDBDestFileV1; LokiDestFileV1; SqliteDestFileV1; DestinationsFileV1; ConfigFileV1; _as_table; _unknown_keys; _opt_str; _opt_int; _opt_float; _opt_bool; load_config_file_v1; DEFAULT_FILE_SCHEMA_VERSION


## `packages/zephyr-ingest/src/zephyr_ingest/config/models.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/models.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: WebhookConfigV1; KafkaConfigV1; WeaviateConfigV1; S3ConfigV1; OpenSearchConfigV1; ClickHouseConfigV1; MongoDBConfigV1; LokiConfigV1; SqliteConfigV1
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=WebhookConfigV1; KafkaConfigV1; WeaviateConfigV1; S3ConfigV1; OpenSearchConfigV1; ClickHouseConfigV1; MongoDBConfigV1; LokiConfigV1; SqliteConfigV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; argparse; dataclasses import dataclass
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.config.argparse_extract import get_bool,get_float,get_int,get_opt_float,get_opt_int,get_opt_str,get_req_str; zephyr_ingest.config.errors import ConfigError; zephyr_ingest.config.snapshot_v1 import ClickHouseDestinationSnapshotV1,KafkaDestinationSnapshotV1,LokiDestinationSnapshotV1,MongoDBDestinationSnapshotV1,OpenSearchDestinationSnapshotV1,S3DestinationSnapshotV1,SqliteDestinationSnapshotV1,WeaviateDestinationSnapshotV1,WebhookDestinationSnapshotV1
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
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: WebhookConfigV1; KafkaConfigV1; WeaviateConfigV1; S3ConfigV1; OpenSearchConfigV1; ClickHouseConfigV1; MongoDBConfigV1; LokiConfigV1; SqliteConfigV1; WebhookConfigV1; KafkaConfigV1; WeaviateConfigV1; S3ConfigV1; OpenSearchConfigV1; ClickHouseConfigV1; MongoDBConfigV1; LokiConfigV1; SqliteConfigV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ConfigError('Both --kafka-topic and --kafka-brokers must be specified together'); ConfigError('Both --opensearch-username and --opensearch-password must be specified together'); ConfigError('Both --clickhouse-username and --clickhouse-password must be specified together'); ConfigError('Both --mongodb-username and --mongodb-password must be specified together')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: WebhookConfigV1; KafkaConfigV1; WeaviateConfigV1; S3ConfigV1; OpenSearchConfigV1; ClickHouseConfigV1; MongoDBConfigV1; LokiConfigV1; SqliteConfigV1

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/models.py`
- symbols: WebhookConfigV1; KafkaConfigV1; WeaviateConfigV1; S3ConfigV1; OpenSearchConfigV1; ClickHouseConfigV1; MongoDBConfigV1; LokiConfigV1; SqliteConfigV1


## `packages/zephyr-ingest/src/zephyr_ingest/config/snapshot_v1.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/config/snapshot_v1.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.config_snapshot import CONFIG_SNAPSHOT_SCHEMA_VERSION,BackendSnapshotV1,ClickHouseDestinationSnapshotV1,ConfigSnapshotV1,ConfigSourcesV1,ConfigValueSource,DestinationsSnapshotV1,InputSnapshotV1,KafkaDestinationSnapshotV1,LocalBackendSnapshotV1,LokiDestinationSnapshotV1,MongoDBDestinationSnapshotV1,OpenSearchDestinationSnapshotV1,RetrySnapshotV1,RunnerSnapshotV1,S3DestinationSnapshotV1,SqliteDestinationSnapshotV1,UnsApiBackendSnapshotV1,WeaviateDestinationSnapshotV1,WebhookDestinationSnapshotV1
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
- contracts imported: zephyr_core.contracts.v2.config_snapshot import CONFIG_SNAPSHOT_SCHEMA_VERSION,BackendSnapshotV1,ClickHouseDestinationSnapshotV1,ConfigSnapshotV1,ConfigSourcesV1,ConfigValueSource,DestinationsSnapshotV1,InputSnapshotV1,KafkaDestinationSnapshotV1,LocalBackendSnapshotV1,LokiDestinationSnapshotV1,MongoDBDestinationSnapshotV1,OpenSearchDestinationSnapshotV1,RetrySnapshotV1,RunnerSnapshotV1,S3DestinationSnapshotV1,SqliteDestinationSnapshotV1,UnsApiBackendSnapshotV1,WeaviateDestinationSnapshotV1,WebhookDestinationSnapshotV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: CONFIG_SNAPSHOT_SCHEMA_VERSION; ConfigValueSource; ConfigSourcesV1; ConfigSnapshotV1

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/config/snapshot_v1.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/delivery_boundary.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/delivery_boundary.py`

### 2. Current factual role
Declarative boundary/support classification registry; not a behavior implementation.

### 3. Defined symbols
- classes: DeliveryBoundarySurface
- functions: list_delivery_boundary_surfaces; get_delivery_boundary_surface; require_delivery_boundary_surface; surfaces_requiring_delivery_semantics_phase; surfaces_best_effort_only; surfaces_diagnostics_only
- constants: _SURFACES; _SURFACE_BY_ID
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=DeliveryBoundarySurface; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; typing import Final,Literal
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: list_delivery_boundary_surfaces; get_delivery_boundary_surface; require_delivery_boundary_surface; surfaces_requiring_delivery_semantics_phase; surfaces_best_effort_only; surfaces_diagnostics_only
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
- contracts imported: None observed from source.
- contracts produced/returned: DeliveryBoundarySurface
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: KeyError(f'unknown zephyr-ingest delivery boundary surface: {surface_id}')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
contract_or_policy_only, support_boundary_only, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/delivery_boundary.py`
- symbols: DeliveryBoundarySurface; list_delivery_boundary_surfaces; get_delivery_boundary_surface; require_delivery_boundary_surface; surfaces_requiring_delivery_semantics_phase; surfaces_best_effort_only; surfaces_diagnostics_only; _SURFACES; _SURFACE_BY_ID


## `packages/zephyr-ingest/src/zephyr_ingest/delivery_idempotency.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/delivery_idempotency.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: DeliveryIdentityV1
- functions: normalize_delivery_idempotency_key; normalize_weaviate_delivery_object_id
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=DeliveryIdentityV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; uuid
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: normalize_delivery_idempotency_key; normalize_weaviate_delivery_object_id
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
- contracts produced/returned: DeliveryIdentityV1; DeliveryIdentityV1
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
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/delivery_idempotency.py`
- symbols: DeliveryIdentityV1; normalize_delivery_idempotency_key; normalize_weaviate_delivery_object_id


## `packages/zephyr-ingest/src/zephyr_ingest/dlq_prune.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/dlq_prune.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: DlqPruneStats; _DlqFile
- functions: _iter_dlq_files; _extract_destination_from_record; _destination_for_file; prune_delivery_dlq
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=DlqPruneStats; _DlqFile; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; pathlib import Path; shutil; time; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: prune_delivery_dlq
- internal entrypoints: _iter_dlq_files; _extract_destination_from_record; _destination_for_file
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
- contracts produced/returned: DlqPruneStats; _DlqFile
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError('older_than_days must be > 0'); ValueError('max_total_mb must be >= 0'); ValueError('keep_last must be >= 0')
- except handlers: Exception; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/dlq_prune.py`
- symbols: DlqPruneStats; _DlqFile; _iter_dlq_files; _extract_destination_from_record; _destination_for_file; prune_delivery_dlq


## `packages/zephyr-ingest/src/zephyr_ingest/health_server.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/health_server.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: LifecycleHealthProvider; HealthHttpServer
- functions: _make_handler
- constants: _PATH_TO_KIND
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=LifecycleHealthProvider; HealthHttpServer; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import asdict,dataclass; http.server import BaseHTTPRequestHandler,ThreadingHTTPServer; json; threading; typing import Callable,Final
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.healthz import HealthCheckKind,HealthCheckProvider,HealthCheckResult; zephyr_core.contracts.v2.lifecycle import Lifecycle,WorkerPhase
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: _make_handler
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
- contracts imported: zephyr_core.contracts.v2.healthz import HealthCheckKind,HealthCheckProvider,HealthCheckResult; zephyr_core.contracts.v2.lifecycle import Lifecycle,WorkerPhase
- contracts produced/returned: LifecycleHealthProvider; HealthHttpServer
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: RuntimeError('health server is not started')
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
- file: `packages/zephyr-ingest/src/zephyr_ingest/health_server.py`
- symbols: LifecycleHealthProvider; HealthHttpServer; _make_handler; _PATH_TO_KIND


## `packages/zephyr-ingest/src/zephyr_ingest/lock_provider.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/lock_provider.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: AcquiredLock; LockHolderFactsV1; LockAcquireResultV1; LockProvider; LockMetricsSnapshotV1; SupportsLockMetricsSnapshot; FileLockProvider
- functions: acquire_lock
- constants: None observed from source.
- protocols/dataclasses/models: protocols=LockProvider; SupportsLockMetricsSnapshot; dataclasses=AcquiredLock; LockHolderFactsV1; LockAcquireResultV1; LockMetricsSnapshotV1; FileLockProvider; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; dataclasses import dataclass,field; hashlib; json; pathlib import Path; time; typing import Literal,Protocol,runtime_checkable
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: acquire_lock
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: confirmed_lock_io
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: lock.lock; provider.lock
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: AcquiredLock; LockHolderFactsV1; LockAcquireResultV1; LockMetricsSnapshotV1; FileLockProvider; LockHolderFactsV1; LockAcquireResultV1; LockMetricsSnapshotV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=lock.lock; provider.lock

### 8. Error handling
- raises: ValueError('stale_after_s must be > 0')
- except handlers: FileExistsError; FileNotFoundError; FileExistsError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/lock_provider.py`
- symbols: AcquiredLock; LockHolderFactsV1; LockAcquireResultV1; LockProvider; LockMetricsSnapshotV1; SupportsLockMetricsSnapshot; FileLockProvider; acquire_lock


## `packages/zephyr-ingest/src/zephyr_ingest/lock_provider_factory.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/lock_provider_factory.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: build_local_lock_provider
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; pathlib import Path; typing import Literal
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.lock_provider import FileLockProvider,LockProvider; zephyr_ingest.sqlite_lock_provider import SqliteLockProvider
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_local_lock_provider
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: confirmed_lock_io
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: zephyr_ingest.lock; zephyr_ingest.sqlite
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=zephyr_ingest.lock; zephyr_ingest.sqlite

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/lock_provider_factory.py`
- symbols: build_local_lock_provider


## `packages/zephyr-ingest/src/zephyr_ingest/obs/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/obs/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.obs.events import EventName,log_event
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
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/obs/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/obs/batch_report_v1.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/obs/batch_report_v1.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.batch_report import BATCH_REPORT_SCHEMA_VERSION,BatchReportV1,CountsV1,DeliveryByDestinationV1,DeliveryCountersV1,DeliveryFailureKindsByDestinationV1,DeliveryFailureKindsV1,DeliveryV1,DurationStatsV1,MetricsV1,RetryV1,RuntimeBoundaryV1,StageDurationsV1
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
- contracts imported: zephyr_core.contracts.v2.batch_report import BATCH_REPORT_SCHEMA_VERSION,BatchReportV1,CountsV1,DeliveryByDestinationV1,DeliveryCountersV1,DeliveryFailureKindsByDestinationV1,DeliveryFailureKindsV1,DeliveryV1,DurationStatsV1,MetricsV1,RetryV1,RuntimeBoundaryV1,StageDurationsV1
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
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/obs/batch_report_v1.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/obs/events.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/obs/events.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _normalize_value; log_event
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; logging; pathlib import Path; typing import Any,Literal
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: log_event
- internal entrypoints: _normalize_value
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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/obs/events.py`
- symbols: _normalize_value; log_event


## `packages/zephyr-ingest/src/zephyr_ingest/obs/prom_export.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/obs/prom_export.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: PromSample; PromMetricFamily
- functions: _escape_label_value; _labels; _ms_to_seconds; load_batch_report_v1; build_prom_families; build_worker_prom_families; render_prometheus_text
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=PromSample; PromMetricFamily; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; pathlib import Path; typing import cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import RunContext; zephyr_core.contracts.v2.lifecycle import Lifecycle; zephyr_ingest.lock_provider import SupportsLockMetricsSnapshot; zephyr_ingest.obs.batch_report_v1 import BATCH_REPORT_SCHEMA_VERSION,BatchReportV1; zephyr_ingest.queue_backend import QueueBackendWorkSource; zephyr_ingest.spool_queue import SupportsQueueMetricsSnapshot
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: load_batch_report_v1; build_prom_families; build_worker_prom_families; render_prometheus_text
- internal entrypoints: _escape_label_value; _labels; _ms_to_seconds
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
- artifacts observed: batch_report.json; effective_work_source.lock; lock_provider.lock; source_snapshot.lock; zephyr_ingest.lock
- false-positive patterns removed: .get(; lock substring; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import RunContext; zephyr_core.contracts.v2.lifecycle import Lifecycle
- contracts produced/returned: PromSample; PromMetricFamily
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=batch_report.json; effective_work_source.lock; lock_provider.lock; source_snapshot.lock; zephyr_ingest.lock

### 8. Error handling
- raises: ValueError('batch_report.json is not an object'); ValueError('unsupported batch_report schema_version'); ValueError('batch_report.metrics missing')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: config_snapshot; Configured bounded local queue attempts before poison transition. This is not a distributed retry policy.; Configured bounded local queue orphan requeues before poison transition. This is not distributed lease recovery.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/obs/prom_export.py`
- symbols: PromSample; PromMetricFamily; _escape_label_value; _labels; _ms_to_seconds; load_batch_report_v1; build_prom_families; build_worker_prom_families; render_prometheus_text


## `packages/zephyr-ingest/src/zephyr_ingest/pipeline/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/pipeline/__init__.py`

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
- cross-package imports: zephyr_ingest.pipeline.local_executor import default_pipeline_run_spec_v1,run_local_pipeline_v1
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
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/pipeline/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/pipeline/local_executor.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/pipeline/local_executor.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: _DispatchEntry; _StepExecutionOutcome
- functions: _canonical_json_text; _sha256_text; _sha256_path; _atomic_write_text; _sanitize_segment; _normalize_for_identity; _artifact_ref_for_path; _input_artifact_sha256; _build_step_output_artifact_id; _build_pipeline_context; _default_chunker_config; _default_embedder_config; _default_vector_stager_config; _default_local_vector_config; _default_fake_remote_config; _validate_step_against_dispatch; _preflight_validate_spec; default_pipeline_run_spec_v1; _run_module_step; _run_destination_step; _step_result_for_skip; _write_step_json; _write_pipeline_files; _module_output_artifact_id; run_local_pipeline_v1
- constants: _IDENTITY_TIMESTAMP_FIELDS; _IDENTITY_PATH_FIELDS; _IDENTITY_NULL_FIELDS; _IDENTITY_ARTIFACT_FIELDS; _SUPPORTED_RUNTIME_IDS; _DISPATCH_TABLE
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=_DispatchEntry; _StepExecutionOutcome

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Callable,Mapping; hashlib; pathlib import Path; time; typing import Any,Literal,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream.embedding.provider_embedder import run_semantic_embedder_v1; uns_stream.embedding.providers import default_embedding_provider_config_v1; uns_stream.vector_staging.payload import default_vector_payload_config_v1,run_vector_stager_v1; zephyr_core.contracts.v2.chunk_contracts import ChunkingResultV1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1; zephyr_core.contracts.v2.pipeline_execution_contracts import PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,PipelineInputArtifactV1,PipelineRunManifestV1,PipelineRunResultV1,PipelineRunSpecV1,PipelineStepConfigV1,PipelineStepResultV1,canonical_pipeline_json_v1,sha256_pipeline_text_v1,validate_pipeline_run_manifest_v1,validate_pipeline_run_result_v1,validate_pipeline_run_spec_v1,validate_pipeline_step_result_v1; zephyr_core.contracts.v2.remote_vector_destination_contracts import validate_remote_vector_destination_write_result_v1; zephyr_core.contracts.v2.rule_based_chunker import default_chunking_config_v1,run_rule_based_chunker_v1; zephyr_core.contracts.v2.vector_destination_contracts import validate_local_vector_destination_write_result_v1; zephyr_ingest.destinations.local_vector import default_local_vector_destination_config_v1,run_local_vector_destination_write_v1; zephyr_ingest.destinations.remote_vector import default_remote_vector_destination_config_v1,run_remote_vector_destination_write_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_pipeline_run_spec_v1; run_local_pipeline_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _sha256_path; _atomic_write_text; _sanitize_segment; _normalize_for_identity; _artifact_ref_for_path; _input_artifact_sha256; _build_step_output_artifact_id; _build_pipeline_context; _default_chunker_config; _default_embedder_config; _default_vector_stager_config; _default_local_vector_config; _default_fake_remote_config; _validate_step_against_dispatch; _preflight_validate_spec; _run_module_step; _run_destination_step; _step_result_for_skip; _write_step_json; _write_pipeline_files; _module_output_artifact_id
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
- artifacts observed: pipeline_manifest.json; pipeline_result.json; step_output.json; step_result.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.chunk_contracts import ChunkingResultV1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1; zephyr_core.contracts.v2.pipeline_execution_contracts import PIPELINE_EXECUTION_CONTRACT_SCHEMA_VERSION,PipelineInputArtifactV1,PipelineRunManifestV1,PipelineRunResultV1,PipelineRunSpecV1,PipelineStepConfigV1,PipelineStepResultV1,canonical_pipeline_json_v1,sha256_pipeline_text_v1,validate_pipeline_run_manifest_v1,validate_pipeline_run_result_v1,validate_pipeline_run_spec_v1,validate_pipeline_step_result_v1; zephyr_core.contracts.v2.remote_vector_destination_contracts import validate_remote_vector_destination_write_result_v1; zephyr_core.contracts.v2.rule_based_chunker import default_chunking_config_v1,run_rule_based_chunker_v1; zephyr_core.contracts.v2.vector_destination_contracts import validate_local_vector_destination_write_result_v1
- contracts produced/returned: _DispatchEntry; _StepExecutionOutcome
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=pipeline_manifest.json; pipeline_result.json; step_output.json; step_result.json

### 8. Error handling
- raises: ValueError(f"PIPE1 does not execute live provider/destination runtime '{step['runtime_id']}'"); ValueError(f'Unsupported PIPE1 runtime_id: {step['runtime_id']}'); ValueError(f"PIPE1 step '{step['step_id']}' step_kind must be {dispatch['step_kind']}"); ValueError(f"PIPE1 step '{step['step_id']}' runtime '{step['runtime_id']}' does not accept {step['input_artifact_kind']}"); ValueError(f"PIPE1 step '{step['step_id']}' runtime '{step['runtime_id']}' must produce {dispatch['produces']}"); ValueError('PIPE1 embedder only supports deterministic_local or fake_semantic'); ValueError('PIPE1 embedder does not allow live semantic providers'); ValueError('PIPE1 chunker only supports by_title, by_character, or by_page'); ValueError('PIPE1 fake_remote_vector runtime requires destination_id=fake_remote_vector'); ValueError('PIPE1 fake_remote_vector must not enable live remote writes'); ValueError(f'PIPE1 step chain drifted before execution: expected {step['input_artifact_kind']} but current artifact is {current_artifact_kind}')
- except handlers: Exception; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _default_chunker_config; _default_embedder_config; _default_vector_stager_config; _default_local_vector_config; _default_fake_remote_config; config; config; config; config; config; config; config; config; config; config

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/pipeline/local_executor.py`
- symbols: _DispatchEntry; _StepExecutionOutcome; _canonical_json_text; _sha256_text; _sha256_path; _atomic_write_text; _sanitize_segment; _normalize_for_identity; _artifact_ref_for_path; _input_artifact_sha256; _build_step_output_artifact_id; _build_pipeline_context; _default_chunker_config; _default_embedder_config; _default_vector_stager_config; _default_local_vector_config; _default_fake_remote_config; _validate_step_against_dispatch; _preflight_validate_spec; default_pipeline_run_spec_v1; _run_module_step; _run_destination_step; _step_result_for_skip; _write_step_json; _write_pipeline_files; _module_output_artifact_id; run_local_pipeline_v1; _IDENTITY_TIMESTAMP_FIELDS; _IDENTITY_PATH_FIELDS; _IDENTITY_NULL_FIELDS; _IDENTITY_ARTIFACT_FIELDS; _SUPPORTED_RUNTIME_IDS; _DISPATCH_TABLE


## `packages/zephyr-ingest/src/zephyr_ingest/queue_backend.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/queue_backend.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ClaimedTask; QueueBackend; TaskHandler; QueueWorkSourceMetricsV1; QueueBackendWorkSource; QueueWorkItem
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=QueueBackend; TaskHandler; dataclasses=ClaimedTask; QueueWorkSourceMetricsV1; QueueBackendWorkSource; QueueWorkItem; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; pathlib import Path; typing import Protocol,runtime_checkable
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.lock_provider import AcquiredLock,LockProvider,acquire_lock; zephyr_ingest.task_idempotency import normalize_task_idempotency_key; zephyr_ingest.task_v1 import TaskV1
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
- queue IO: confirmed_queue_io
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: self.lock; zephyr_ingest.lock
- false-positive patterns removed: lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: ClaimedTask; QueueWorkSourceMetricsV1; QueueBackendWorkSource; QueueWorkItem; QueueWorkSourceMetricsV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=self.lock; zephyr_ingest.lock

### 8. Error handling
- raises: None observed from source.
- except handlers: Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/queue_backend.py`
- symbols: ClaimedTask; QueueBackend; TaskHandler; QueueWorkSourceMetricsV1; QueueBackendWorkSource; QueueWorkItem


## `packages/zephyr-ingest/src/zephyr_ingest/queue_backend_factory.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/queue_backend_factory.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: build_local_queue_backend
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; pathlib import Path; typing import Literal
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.queue_backend import QueueBackend; zephyr_ingest.spool_queue import DEFAULT_MAX_ORPHAN_REQUEUES,DEFAULT_MAX_TASK_ATTEMPTS,LocalSpoolQueue; zephyr_ingest.sqlite_queue import SqliteQueueBackend
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_local_queue_backend
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: confirmed_queue_io
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: zephyr_ingest.sqlite
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=zephyr_ingest.sqlite

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/queue_backend_factory.py`
- symbols: build_local_queue_backend


## `packages/zephyr-ingest/src/zephyr_ingest/queue_inspect.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/queue_inspect.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: QueueInspectSummaryDict; QueueInspectTaskDict; QueueInspectResultDict; QueueInspectSummaryV1; QueueInspectTaskV1; QueueInspectResultV1
- functions: inspect_local_queue; write_queue_inspect_receipt; inspect_local_spool_queue; _build_task_inspection; inspect_local_sqlite_queue; _list_sqlite_bucket_tasks; _build_sqlite_task_inspection; _queue_task_state; _queue_governance_labels; _queue_poison_kind; _queue_handling_expectation; _summary_with_task_view; _connect_sqlite_queue; _load_sqlite_task; _read_sqlite_str; _read_sqlite_int; _read_sqlite_float; _sqlite_queue_locator; _epoch_to_utc; _mtime_to_utc
- constants: SPOOL_BUCKETS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=QueueInspectSummaryV1; QueueInspectTaskV1; QueueInspectResultV1; TypedDict/models=QueueInspectSummaryDict; QueueInspectTaskDict; QueueInspectResultDict

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import UTC,datetime; json; pathlib import Path; sqlite3; typing import Literal,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.governance_action import GovernanceEvidenceRefV1,build_governance_action_receipt_v1,write_governance_action_receipt_v1; zephyr_ingest.queue_backend_factory import LocalQueueBackendKind; zephyr_ingest.queue_recover import QueueGovernanceActionAuditSupport,QueueGovernanceActionV1; zephyr_ingest.source_contracts import normalize_source_contract_id; zephyr_ingest.spool_queue import QueueRecoveryProvenanceV1Dict,SpoolBucket,list_spool_bucket_paths,load_spool_record; zephyr_ingest.task_v1 import TaskIdentityV1Dict,TaskV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: inspect_local_queue; write_queue_inspect_receipt; inspect_local_spool_queue; inspect_local_sqlite_queue
- internal entrypoints: _build_task_inspection; _list_sqlite_bucket_tasks; _build_sqlite_task_inspection; _queue_task_state; _queue_governance_labels; _queue_poison_kind; _queue_handling_expectation; _summary_with_task_view; _connect_sqlite_queue; _load_sqlite_task; _read_sqlite_str; _read_sqlite_int; _read_sqlite_float; _sqlite_queue_locator; _epoch_to_utc; _mtime_to_utc
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: confirmed_database_io
- queue IO: confirmed_queue_io
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: queue.sqlite
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_ingest.source_contracts import normalize_source_contract_id
- contracts produced/returned: QueueInspectSummaryDict; QueueInspectTaskDict; QueueInspectResultDict; QueueInspectSummaryV1; QueueInspectTaskV1; QueueInspectResultV1; QueueInspectSummaryV1; QueueInspectTaskV1; QueueInspectResultV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=queue.sqlite

### 8. Error handling
- raises: ValueError('limit must be > 0'); ValueError('limit must be > 0'); ValueError('sqlite queue task payload must be a JSON object'); TypeError(f"sqlite queue field '{key}' must be a string"); TypeError(f"sqlite queue field '{key}' must be an integer"); TypeError(f"sqlite queue field '{key}' must be numeric")
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone. Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/queue_inspect.py`
- symbols: QueueInspectSummaryDict; QueueInspectTaskDict; QueueInspectResultDict; QueueInspectSummaryV1; QueueInspectTaskV1; QueueInspectResultV1; inspect_local_queue; write_queue_inspect_receipt; inspect_local_spool_queue; _build_task_inspection; inspect_local_sqlite_queue; _list_sqlite_bucket_tasks; _build_sqlite_task_inspection; _queue_task_state; _queue_governance_labels; _queue_poison_kind; _queue_handling_expectation; _summary_with_task_view; _connect_sqlite_queue; _load_sqlite_task; _read_sqlite_str; _read_sqlite_int; _read_sqlite_float; _sqlite_queue_locator; _epoch_to_utc; _mtime_to_utc; SPOOL_BUCKETS


## `packages/zephyr-ingest/src/zephyr_ingest/queue_recover.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/queue_recover.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: QueueRecoveryResultDict; QueueRecoveryError; QueueGovernanceActionV1; QueueRecoveryResultV1
- functions: requeue_local_task; requeue_local_spool_task; requeue_local_sqlite_task; _connect_sqlite_queue; _load_sqlite_task; _read_sqlite_str; _read_sqlite_int; _sqlite_queue_locator; _recorded_epoch_s
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=QueueGovernanceActionV1; QueueRecoveryResultV1; TypedDict/models=QueueRecoveryResultDict

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; logging; pathlib import Path; sqlite3; time; typing import Literal,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v1.run_meta import RunProvenanceV1; zephyr_ingest.governance_action import build_governance_action_receipt_v1,write_governance_action_receipt_v1; zephyr_ingest.obs.events import log_event; zephyr_ingest.queue_backend_factory import LocalQueueBackendKind; zephyr_ingest.source_contracts import normalize_source_contract_id; zephyr_ingest.spool_queue import QueueRecoveryProvenanceV1,load_spool_record,now_utc_isoformat,spool_bucket_dir,write_spool_record; zephyr_ingest.task_idempotency import normalize_task_idempotency_key; zephyr_ingest.task_v1 import TaskV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: requeue_local_task; requeue_local_spool_task; requeue_local_sqlite_task
- internal entrypoints: _connect_sqlite_queue; _load_sqlite_task; _read_sqlite_str; _read_sqlite_int; _sqlite_queue_locator; _recorded_epoch_s
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: confirmed_database_io
- queue IO: confirmed_queue_io
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: queue.sqlite
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v1.run_meta import RunProvenanceV1; zephyr_ingest.source_contracts import normalize_source_contract_id
- contracts produced/returned: QueueRecoveryResultDict; QueueGovernanceActionV1; QueueRecoveryResultV1; QueueGovernanceActionV1; QueueRecoveryResultV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=queue.sqlite

### 8. Error handling
- raises: QueueRecoveryError(f'Task not found in {source_bucket}: {task_id}'); QueueRecoveryError(f'Task already exists in pending: {task_id}'); QueueRecoveryError(f'Task record id mismatch for {source_bucket}: expected {task_id}, got {record.task.task_id}'); QueueRecoveryError(f'Task not found in {source_bucket}: {task_id}'); ValueError('sqlite queue task payload must be a JSON object'); TypeError(f"sqlite queue field '{key}' must be a string"); TypeError(f"sqlite queue field '{key}' must be an integer"); QueueRecoveryError(f'Task not found in {source_bucket}: {task_id}'); QueueRecoveryError(f'Task not found in {source_bucket}: {task_id}')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/queue_recover.py`
- symbols: QueueRecoveryResultDict; QueueRecoveryError; QueueGovernanceActionV1; QueueRecoveryResultV1; requeue_local_task; requeue_local_spool_task; requeue_local_sqlite_task; _connect_sqlite_queue; _load_sqlite_task; _read_sqlite_str; _read_sqlite_int; _sqlite_queue_locator; _recorded_epoch_s


## `packages/zephyr-ingest/src/zephyr_ingest/replay_delivery.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/replay_delivery.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ReplaySink; WebhookReplaySink; KafkaReplaySink; SqliteReplaySink; FilesystemReplaySink; WeaviateReplaySink; S3ReplaySink; OpenSearchReplaySink; ClickHouseReplaySink; MongoDBReplaySink; LokiReplaySink; FanoutReplaySink; ReplayStats
- functions: _run_meta_with_replay_provenance; _load_replay_normalized_text_and_elements_count; _iter_dlq_files; _load_json; replay_delivery_dlq
- constants: None observed from source.
- protocols/dataclasses/models: protocols=ReplaySink; dataclasses=WebhookReplaySink; KafkaReplaySink; SqliteReplaySink; FilesystemReplaySink; WeaviateReplaySink; S3ReplaySink; OpenSearchReplaySink; ClickHouseReplaySink; MongoDBReplaySink; LokiReplaySink; FanoutReplaySink; ReplayStats; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; logging; pathlib import Path; shutil import copy2; typing import Any,Protocol,cast
- third-party imports: httpx
- cross-package imports: zephyr_core import ErrorCode; zephyr_core.contracts.v1.run_meta import DeliveryOriginV1,ExecutionModeV1,RunOriginV1,RunProvenanceV1; zephyr_ingest._internal.delivery_payload import DeliveryPayloadV1,build_delivery_payload_v1_from_run_meta_dict; zephyr_ingest.delivery_idempotency import DeliveryIdentityV1,normalize_delivery_idempotency_key,normalize_weaviate_delivery_object_id; zephyr_ingest.destinations.base import DeliveryReceipt; zephyr_ingest.destinations.clickhouse import send_delivery_payload_v1_to_clickhouse; zephyr_ingest.destinations.kafka import ProducerProtocol,send_delivery_payload_v1_to_kafka; zephyr_ingest.destinations.loki import send_delivery_payload_v1_to_loki; zephyr_ingest.destinations.mongodb import MongoCollectionProtocol,send_delivery_payload_v1_to_mongodb; zephyr_ingest.destinations.opensearch import send_delivery_payload_v1_to_opensearch; zephyr_ingest.destinations.s3 import S3ObjectWriterProtocol,send_delivery_payload_v1_to_s3; zephyr_ingest.destinations.sqlite import send_delivery_payload_v1_to_sqlite; zephyr_ingest.destinations.weaviate import WeaviateCollectionProtocol,classify_weaviate_failed_objects,weaviate_exception_failure_kind,weaviate_exception_retryable,weaviate_failed_object_status; zephyr_ingest.destinations.webhook import WebhookDestination; zephyr_ingest.governance_action import GovernanceActionStatus,build_governance_action_receipt_v1,write_governance_action_receipt_v1; zephyr_ingest.obs.events import log_event
- private/internal imports: zephyr_ingest._internal.delivery_payload import DeliveryPayloadV1,build_delivery_payload_v1_from_run_meta_dict

### 5. Entry points
- public entrypoints: replay_delivery_dlq
- internal entrypoints: _run_meta_with_replay_provenance; _load_replay_normalized_text_and_elements_count; _iter_dlq_files; _load_json
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: confirmed_network_io: confirmed HTTP/client call
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: elements.json; records.jsonl; run_meta.json; self.db; zephyr_ingest.destinations.sqlite
- false-positive patterns removed: queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode; zephyr_core.contracts.v1.run_meta import DeliveryOriginV1,ExecutionModeV1,RunOriginV1,RunProvenanceV1
- contracts produced/returned: WebhookReplaySink; KafkaReplaySink; SqliteReplaySink; FilesystemReplaySink; WeaviateReplaySink; S3ReplaySink; OpenSearchReplaySink; ClickHouseReplaySink; MongoDBReplaySink; LokiReplaySink; FanoutReplaySink; ReplayStats
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=elements.json; records.jsonl; run_meta.json; self.db; zephyr_ingest.destinations.sqlite

### 8. Error handling
- raises: ValueError('DLQ record is not a JSON object'); ValueError('elements.json is not a list'); ValueError('Either sink or webhook_url must be provided'); ValueError('records.jsonl row is not an object'); ValueError("records.jsonl row field 'data' is not an object")
- except handlers: FileNotFoundError; FileNotFoundError; Exception; FileNotFoundError; OSError; Exception; FileNotFoundError; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/replay_delivery.py`
- symbols: ReplaySink; WebhookReplaySink; KafkaReplaySink; SqliteReplaySink; FilesystemReplaySink; WeaviateReplaySink; S3ReplaySink; OpenSearchReplaySink; ClickHouseReplaySink; MongoDBReplaySink; LokiReplaySink; FanoutReplaySink; ReplayStats; _run_meta_with_replay_provenance; _load_replay_normalized_text_and_elements_count; _iter_dlq_files; _load_json; replay_delivery_dlq


## `packages/zephyr-ingest/src/zephyr_ingest/runner.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/runner.py`

### 2. Current factual role
Ingest task runner orchestration path.

### 3. Defined symbols
- classes: RetryConfig; RunnerConfig; DocProcessResult; RunStats; TaskExecutionHandler
- functions: _default_retry; _empty_partition_options; _resolve_flow_processor; _write_delivery_receipt; _refresh_package_manifest; _bump_delivery_counter; _bump_failure_kind_counter; _p95_int; _duration_stats; _new_processor_cache; _build_task_run_provenance; _build_task_for_document; _build_success_run_meta; process_task; build_task_execution_handler; _process_one; run_documents
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=RetryConfig; RunnerConfig; DocProcessResult; RunStats; TaskExecutionHandler; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; concurrent.futures import Future,ThreadPoolExecutor,as_completed; contextlib; dataclasses import dataclass,field; datetime import datetime,timezone; json; logging; pathlib import Path; time; typing import Any,Iterable,Mapping,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream import ItProcessResultV1; zephyr_core import DocumentMetadata,DocumentRef,ErrorCode,PartitionResult,PartitionStrategy,RunContext,RunMetaV1,ZephyrError; zephyr_core.contracts.v1.enums import RunOutcome; zephyr_core.contracts.v1.run_meta import EngineMetaV1,ErrorInfoV1,ExecutionModeV1,MetricsV1,RunProvenanceV1; zephyr_ingest._internal.artifacts import dump_partition_artifacts; zephyr_ingest._internal.delivery_dlq import write_delivery_dlq; zephyr_ingest._internal.package_manifest import write_package_manifest_for_run; zephyr_ingest._internal.retry_policy import is_retryable_exception; zephyr_ingest._internal.run_index import refresh_run_index_for_run; zephyr_ingest._internal.utils import sha256_file; zephyr_ingest.config.snapshot_v1 import ConfigSnapshotV1; zephyr_ingest.destinations.base import DeliveryReceipt,Destination; zephyr_ingest.destinations.filesystem import FilesystemDestination; zephyr_ingest.flow_processor import DEFAULT_FLOW_KIND,CallableFlowProcessor,FlowKind,FlowProcessor,FlowResult,PartitionFn,build_processor_for_flow_kind,normalize_flow_input_identity_sha; zephyr_ingest.obs.batch_report_v1 import BATCH_REPORT_SCHEMA_VERSION,BatchReportV1,DeliveryCountersV1,DurationStatsV1,RuntimeBoundaryV1,StageDurationsV1; zephyr_ingest.obs.batch_report_v1 import MetricsV1; zephyr_ingest.obs.events import log_event; zephyr_ingest.source_contracts import normalize_source_contract_id; zephyr_ingest.task_idempotency import normalize_task_idempotency_key; zephyr_ingest.task_v1 import TaskDocumentInputV1,TaskExecutionV1,TaskIdentityV1,TaskInputsV1,TaskKind,TaskV1; zephyr_ingest.usage_record import write_batch_usage_record_v1,write_usage_record_v1
- private/internal imports: zephyr_ingest._internal.artifacts import dump_partition_artifacts; zephyr_ingest._internal.delivery_dlq import write_delivery_dlq; zephyr_ingest._internal.package_manifest import write_package_manifest_for_run; zephyr_ingest._internal.retry_policy import is_retryable_exception; zephyr_ingest._internal.run_index import refresh_run_index_for_run; zephyr_ingest._internal.utils import sha256_file

### 5. Entry points
- public entrypoints: process_task; build_task_execution_handler; run_documents
- internal entrypoints: _default_retry; _empty_partition_options; _resolve_flow_processor; _write_delivery_receipt; _refresh_package_manifest; _bump_delivery_counter; _bump_failure_kind_counter; _p95_int; _duration_stats; _new_processor_cache; _build_task_run_provenance; _build_task_for_document; _build_success_run_meta; _process_one
- CLI/runtime entrypoints if any: process_task

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: .zephyr.lock; batch_report.json; delivery_receipt.json; run_meta.json
- false-positive patterns removed: .get(; lock substring; run(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import DocumentMetadata,DocumentRef,ErrorCode,PartitionResult,PartitionStrategy,RunContext,RunMetaV1,ZephyrError; zephyr_core.contracts.v1.enums import RunOutcome; zephyr_core.contracts.v1.run_meta import EngineMetaV1,ErrorInfoV1,ExecutionModeV1,MetricsV1,RunProvenanceV1; zephyr_ingest.source_contracts import normalize_source_contract_id
- contracts produced/returned: RetryConfig; RunnerConfig; DocProcessResult; RunStats; TaskExecutionHandler
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=.zephyr.lock; batch_report.json; delivery_receipt.json; run_meta.json

### 8. Error handling
- raises: ValueError(f'Unsupported task flow kind: {flow_kind!r}')
- except handlers: ZephyrError; FileExistsError; Exception; Exception; Exception; Exception; FileNotFoundError; Exception; Exception; FileExistsError; FileExistsError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: RetryConfig; RunnerConfig; _empty_partition_options; profile; config_snapshot

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves local TaskV1 processing through a flow processor, artifact dump, destination send, delivery receipt, usage record, and run index calls.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/runner.py`
- symbols: RetryConfig; RunnerConfig; DocProcessResult; RunStats; TaskExecutionHandler; _default_retry; _empty_partition_options; _resolve_flow_processor; _write_delivery_receipt; _refresh_package_manifest; _bump_delivery_counter; _bump_failure_kind_counter; _p95_int; _duration_stats; _new_processor_cache; _build_task_run_provenance; _build_task_for_document; _build_success_run_meta; process_task; build_task_execution_handler; _process_one; run_documents


## `packages/zephyr-ingest/src/zephyr_ingest/spec/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/spec/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.spec.registry import get_spec,list_spec_ids; zephyr_ingest.spec.toml_template import render_config_init_toml_v1; zephyr_ingest.spec.types import ConnectorSpecV1,SpecFieldTypeV1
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
- artifacts observed: zephyr_ingest.spec.toml
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=zephyr_ingest.spec.toml

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: render_config_init_toml_v1

### 10. Current support status
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/spec/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/spec/argparse_render.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/spec/argparse_render.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _field_default; _field_type_to_argparse_type; add_spec_to_parser; add_specs_to_parser
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; argparse
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.spec.types import ConnectorSpecV1,SpecFieldTypeV1,SpecFieldV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: add_spec_to_parser; add_specs_to_parser
- internal entrypoints: _field_default; _field_type_to_argparse_type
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
- raises: ValueError(f'Unsupported field type: {field['type']}'); ValueError(f'bool field default must be False/None: {field['name']}')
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
- file: `packages/zephyr-ingest/src/zephyr_ingest/spec/argparse_render.py`
- symbols: _field_default; _field_type_to_argparse_type; add_spec_to_parser; add_specs_to_parser


## `packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: list_spec_ids; get_spec
- constants: _P45_HTTP_FIXTURE_BASE_ENV; _P45_S3_ENV_NAMES; _P45_GOOGLE_DRIVE_ENV_NAMES; _P45_CONFLUENCE_ENV_NAMES; _P45_POSTGRES_ENV_NAMES; _P45_CLICKHOUSE_ENV_NAMES; _P45_KAFKA_ENV_NAMES; _P45_MONGODB_ENV_NAMES; _REGISTRY
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.config.constants import UNS_API_KEY_ENV_NAMES,WEAVIATE_API_KEY_ENV_NAMES; zephyr_ingest.spec.types import ConnectorSpecV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: list_spec_ids; get_spec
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
- environment variables: confirmed_env_input
- artifacts observed: destination.sqlite; destinations.sqlite; docs/quarterly/report.txt
- false-positive patterns removed: .get(; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=destination.sqlite; destinations.sqlite; docs/quarterly/report.txt

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: ZEPHYR_P45_CLICKHOUSE_DATABASE; ZEPHYR_P45_CLICKHOUSE_PASSWORD; ZEPHYR_P45_CLICKHOUSE_TABLE; ZEPHYR_P45_CLICKHOUSE_URL; ZEPHYR_P45_CLICKHOUSE_USERNAME; ZEPHYR_P45_CONFLUENCE_ACCESS_TOKEN; ZEPHYR_P45_CONFLUENCE_EMAIL; ZEPHYR_P45_CONFLUENCE_PAGE_ID; ZEPHYR_P45_CONFLUENCE_PAGE_VERSION; ZEPHYR_P45_CONFLUENCE_SITE_URL; ZEPHYR_P45_CONFLUENCE_SPACE_KEY; ZEPHYR_P45_GOOGLE_DRIVE_ACCESS_TOKEN; ZEPHYR_P45_GOOGLE_DRIVE_DRIVE_ID; ZEPHYR_P45_GOOGLE_DRIVE_EXPORT_MIME_TYPE; ZEPHYR_P45_GOOGLE_DRIVE_FILE_ID; ZEPHYR_P45_HTTP_FIXTURE_BASE; ZEPHYR_P45_KAFKA_BROKERS; ZEPHYR_P45_KAFKA_TOPIC; ZEPHYR_P45_MONGODB_COLLECTION; ZEPHYR_P45_MONGODB_DATABASE; ZEPHYR_P45_MONGODB_URI; ZEPHYR_P45_POSTGRES_DB; ZEPHYR_P45_POSTGRES_DSN; ZEPHYR_P45_POSTGRES_HOST; ZEPHYR_P45_POSTGRES_PASSWORD; ZEPHYR_P45_POSTGRES_PORT; ZEPHYR_P45_POSTGRES_SCHEMA; ZEPHYR_P45_POSTGRES_TABLE; ZEPHYR_P45_POSTGRES_USER; ZEPHYR_P45_S3_ACCESS_KEY; +7 more
- config-like symbols/strings: Optional custom S3-compatible endpoint URL.; Optional S3-compatible session token.; Optional OpenSearch username.; Optional OpenSearch password.; Optional ClickHouse database name.; Optional ClickHouse username.; Optional ClickHouse password.; Optional Loki tenant ID sent via X-Scope-OrgID.; Optional Accept header value for the document fetch request.; Optional custom S3-compatible endpoint URL.; Optional S3-compatible session token. Prefer ENV injection.; Optional object version ID when the bucket has versioning enabled.; Optional shared-drive identifier used with supportsAllDrives=true flows.; Optional Atlassian email used together with access_token for basic auth mode.; Optional space selector that must match the fetched page.; Optional positive page version that must match the fetched page version.; Optional last-confirmed cursor value. Use null/omit for the initial bounded read.; Optional last-confirmed cursor value. Use null/omit for the initial bounded read.; Optional ClickHouse username. Must be paired with source.password.; Optional ClickHouse password. Must be paired with source.username.; Optional starting offset. Omit/null to begin at offset 0 for this bounded subset.; Optional last-confirmed cursor value. Use null/omit for the initial bounded read.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/spec/registry.py`
- symbols: list_spec_ids; get_spec; _P45_HTTP_FIXTURE_BASE_ENV; _P45_S3_ENV_NAMES; _P45_GOOGLE_DRIVE_ENV_NAMES; _P45_CONFLUENCE_ENV_NAMES; _P45_POSTGRES_ENV_NAMES; _P45_CLICKHOUSE_ENV_NAMES; _P45_KAFKA_ENV_NAMES; _P45_MONGODB_ENV_NAMES; _REGISTRY


## `packages/zephyr-ingest/src/zephyr_ingest/spec/toml_template.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/spec/toml_template.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _format_value; _placeholder_for_type; _backend_field_to_run_key; _field_to_toml_key; render_spec_toml_snippet_v1; _render_field_line; _render_run_section; _render_retry_section; _render_destination_section; render_config_init_toml_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.spec.registry import get_spec; zephyr_ingest.spec.types import ConnectorSpecV1,SpecFieldV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: render_spec_toml_snippet_v1; render_config_init_toml_v1
- internal entrypoints: _format_value; _placeholder_for_type; _backend_field_to_run_key; _field_to_toml_key; _render_field_line; _render_run_section; _render_retry_section; _render_destination_section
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
- artifacts observed: destination.sqlite; destinations.sqlite
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=destination.sqlite; destinations.sqlite

### 8. Error handling
- raises: ValueError(f'unsupported backend spec for toml snippet: {spec['id']}'); ValueError(f'invalid spec id: {spec['id']}')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: render_config_init_toml_v1;
    Render a single field as TOML line(s) with optional help/env hint comments.
    ; # Zephyr Ingest Configuration (auto-generated from spec); # See: zephyr-ingest config resolve --config <this-file>; # When backend = "uns-api", configure the following:

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/spec/toml_template.py`
- symbols: _format_value; _placeholder_for_type; _backend_field_to_run_key; _field_to_toml_key; render_spec_toml_snippet_v1; _render_field_line; _render_run_section; _render_retry_section; _render_destination_section; render_config_init_toml_v1


## `packages/zephyr-ingest/src/zephyr_ingest/spec/types.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/spec/types.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.spec import ConnectorSpecV1,SpecFieldTypeV1,SpecFieldV1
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
- contracts imported: zephyr_core.contracts.v2.spec import ConnectorSpecV1,SpecFieldTypeV1,SpecFieldV1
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
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/spec/types.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/spool_queue.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/spool_queue.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: TaskGovernanceV1Dict; SpoolTaskRecordDict; QueueMetricsSnapshotV1; SupportsQueueMetricsSnapshot; QueueRecoveryProvenanceV1Dict; QueueRecoveryProvenanceV1; TaskGovernanceV1; SpoolTaskRecord; LocalSpoolQueue
- functions: _load_record; _load_task; load_spool_record; write_spool_record; spool_bucket_dir; list_spool_bucket_paths; sorted_spool_task_files; now_utc_isoformat; _read_non_bool_int; _write_json_atomic
- constants: DEFAULT_MAX_TASK_ATTEMPTS; DEFAULT_MAX_ORPHAN_REQUEUES
- protocols/dataclasses/models: protocols=SupportsQueueMetricsSnapshot; dataclasses=QueueMetricsSnapshotV1; QueueRecoveryProvenanceV1; TaskGovernanceV1; SpoolTaskRecord; LocalSpoolQueue; TypedDict/models=TaskGovernanceV1Dict; SpoolTaskRecordDict; QueueRecoveryProvenanceV1Dict

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; dataclasses import dataclass,field; datetime import UTC,datetime; json; os; pathlib import Path; time; typing import Literal,NotRequired,Protocol,TypedDict,cast,runtime_checkable; uuid
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.queue_backend import ClaimedTask,QueueBackendWorkSource,QueueWorkItem; zephyr_ingest.task_v1 import TaskV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: load_spool_record; write_spool_record; spool_bucket_dir; list_spool_bucket_paths; sorted_spool_task_files; now_utc_isoformat
- internal entrypoints: _load_record; _load_task; _read_non_bool_int; _write_json_atomic
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: confirmed_queue_io
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: TaskGovernanceV1Dict; SpoolTaskRecordDict; QueueRecoveryProvenanceV1Dict; QueueMetricsSnapshotV1; QueueRecoveryProvenanceV1; TaskGovernanceV1; SpoolTaskRecord; LocalSpoolQueue; QueueMetricsSnapshotV1; QueueRecoveryProvenanceV1; TaskGovernanceV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'Spool record must be a JSON object: {path}'); TypeError(f"Spool record field '{key}' must be an integer"); ValueError("spool provenance field 'action' must be 'requeue'"); ValueError("spool provenance field 'target_bucket' must be 'pending'"); ValueError("spool provenance field 'recorded_at_utc' must be a non-empty string"); ValueError('max_task_attempts must be > 0'); ValueError('max_orphan_requeues must be > 0'); FileExistsError(f'Task already exists in spool queue: {task.task_id}'); ValueError('max_age_s must be > 0'); ValueError("spool provenance field 'source_bucket' must be recoverable"); TypeError(f"Spool record field 'governance' must be a mapping: {path}"); TypeError(f"Spool record field 'provenance' must be a list: {path}")
- except handlers: FileNotFoundError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/spool_queue.py`
- symbols: TaskGovernanceV1Dict; SpoolTaskRecordDict; QueueMetricsSnapshotV1; SupportsQueueMetricsSnapshot; QueueRecoveryProvenanceV1Dict; QueueRecoveryProvenanceV1; TaskGovernanceV1; SpoolTaskRecord; LocalSpoolQueue; _load_record; _load_task; load_spool_record; write_spool_record; spool_bucket_dir; list_spool_bucket_paths; sorted_spool_task_files; now_utc_isoformat; _read_non_bool_int; _write_json_atomic; DEFAULT_MAX_TASK_ATTEMPTS; DEFAULT_MAX_ORPHAN_REQUEUES


## `packages/zephyr-ingest/src/zephyr_ingest/sqlite_lock_provider.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/sqlite_lock_provider.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: SqliteLockProvider
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=SqliteLockProvider; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; pathlib import Path; sqlite3; time
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.lock_provider import AcquiredLock,LockMetricsSnapshotV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: confirmed_database_io
- queue IO: None confirmed.
- lock IO: confirmed_lock_io
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: locks.sqlite; self.db; zephyr_ingest.lock
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: SqliteLockProvider
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=locks.sqlite; self.db; zephyr_ingest.lock

### 8. Error handling
- raises: ValueError('stale_after_s must be > 0')
- except handlers: sqlite3.IntegrityError; sqlite3.IntegrityError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/sqlite_lock_provider.py`
- symbols: SqliteLockProvider


## `packages/zephyr-ingest/src/zephyr_ingest/sqlite_queue.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/sqlite_queue.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: SqliteQueueBackend
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=SqliteQueueBackend; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; json; pathlib import Path; sqlite3; time; typing import Literal,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_ingest.queue_backend import ClaimedTask; zephyr_ingest.spool_queue import DEFAULT_MAX_ORPHAN_REQUEUES,DEFAULT_MAX_TASK_ATTEMPTS,QueueMetricsSnapshotV1; zephyr_ingest.task_v1 import TaskV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: confirmed_database_io
- queue IO: confirmed_queue_io
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: queue.sqlite; self.db
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: SqliteQueueBackend
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=queue.sqlite; self.db

### 8. Error handling
- raises: ValueError('max_task_attempts must be > 0'); ValueError('max_orphan_requeues must be > 0'); ValueError('max_age_s must be > 0'); FileNotFoundError(f'Task not found in {expected_bucket}: {task_id}'); FileNotFoundError(f'Task not found in {expected_bucket}: {task_id}'); TypeError('sqlite queue claim_ref must be a task id string'); ValueError('sqlite queue task payload must be a JSON object'); TypeError(f"sqlite queue field '{key}' must be a string"); TypeError(f"sqlite queue field '{key}' must be an integer"); FileExistsError(f'Task already exists in sqlite queue: {task.task_id}')
- except handlers: sqlite3.IntegrityError; FileNotFoundError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/sqlite_queue.py`
- symbols: SqliteQueueBackend


## `packages/zephyr-ingest/src/zephyr_ingest/support_boundary.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/support_boundary.py`

### 2. Current factual role
Declarative boundary/support classification registry; not a behavior implementation.

### 3. Defined symbols
- classes: IngestSupportSurface
- functions: list_ingest_support_surfaces; get_ingest_support_surface; require_ingest_support_surface; surfaces_requiring_separate_phase; surfaces_safe_for_local_operator_support
- constants: _SURFACES; _SURFACE_BY_ID
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=IngestSupportSurface; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; typing import Final,Literal
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: list_ingest_support_surfaces; get_ingest_support_surface; require_ingest_support_surface; surfaces_requiring_separate_phase; surfaces_safe_for_local_operator_support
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
- false-positive patterns removed: .get(; lock substring; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: IngestSupportSurface
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: KeyError(f'unknown zephyr-ingest support surface: {surface_id}')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: Argparse operator CLI for run, worker, queue, config, spec, metrics, replay, and local bench commands.; config_spec; Config/spec support is local operator-facing and must not imply product config API.; hosted_configuration_api; tenant_configuration_store; packages/zephyr-ingest/src/zephyr_ingest/config; packages/zephyr-ingest/src/zephyr_ingest/tests/test_config_file_overlay.py; packages/zephyr-ingest/src/zephyr_ingest/config/models.py; packages/zephyr-ingest/src/zephyr_ingest/config/file_toml_v1.py

### 10. Current support status
contract_or_policy_only, support_boundary_only, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/support_boundary.py`
- symbols: IngestSupportSurface; list_ingest_support_surfaces; get_ingest_support_surface; require_ingest_support_surface; surfaces_requiring_separate_phase; surfaces_safe_for_local_operator_support; _SURFACES; _SURFACE_BY_ID


## `packages/zephyr-ingest/src/zephyr_ingest/worker_runtime.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/worker_runtime.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: WorkItem; WorkSource; IdleWorkSource; DrainingOnIdleWorkSource; WorkerRuntime
- functions: run_worker
- constants: WORKER_RUNTIME_SCOPE; WORKER_DRAIN_ON_EMPTY_POLICY
- protocols/dataclasses/models: protocols=WorkItem; WorkSource; dataclasses=DrainingOnIdleWorkSource; WorkerRuntime; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; logging; time; typing import Callable,Literal,Protocol
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import RunContext; zephyr_core.contracts.v2.lifecycle import Lifecycle,WorkerPhase; zephyr_ingest.health_server import HealthHttpServer,LifecycleHealthProvider; zephyr_ingest.obs.events import log_event; zephyr_ingest.obs.prom_export import build_worker_prom_families,render_prometheus_text; zephyr_ingest.queue_backend import QueueBackend,QueueBackendWorkSource,TaskHandler
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: run_worker
- internal entrypoints: None observed from source.
- CLI/runtime entrypoints if any: run_worker

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: confirmed_queue_io
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: run(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import RunContext; zephyr_core.contracts.v2.lifecycle import Lifecycle,WorkerPhase
- contracts produced/returned: DrainingOnIdleWorkSource; WorkerRuntime
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError('work_source cannot be combined with queue_backend/task_handler'); ValueError('queue_backend and task_handler must be provided together')
- except handlers: Exception; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/worker_runtime.py`
- symbols: WorkItem; WorkSource; IdleWorkSource; DrainingOnIdleWorkSource; WorkerRuntime; run_worker; WORKER_RUNTIME_SCOPE; WORKER_DRAIN_ON_EMPTY_POLICY


## `packages/zephyr-ingest/src/zephyr_ingest/workflow/__init__.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/workflow/__init__.py`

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
- cross-package imports: zephyr_ingest.workflow.artifact_registry_store import read_artifact_registry_index_v1,read_run_lineage_index_v1,verify_artifact_registry_files_v1,write_artifact_registry_index_v1,write_run_lineage_index_v1; zephyr_ingest.workflow.controlled_runner import default_controlled_workflow_run_spec_v1,run_controlled_workflow_v1; zephyr_ingest.workflow.failure_retry_classifier import classify_failure_retry_from_run_dir_v1,default_failure_retry_classification_request_v1; zephyr_ingest.workflow.failure_retry_store import read_failure_classification_v1,read_retry_decision_v1,read_retry_plan_v1,verify_failure_retry_files_v1,write_failure_classification_v1,write_retry_decision_v1,write_retry_plan_v1; zephyr_ingest.workflow.replay_runner import decide_controlled_workflow_resume_v1,default_workflow_run_replay_request_v1,default_workflow_run_resume_request_v1,replay_controlled_workflow_run_v1; zephyr_ingest.workflow.run_lineage_indexer import build_artifact_registry_from_run_dirs_v1,default_artifact_registry_build_request_v1; zephyr_ingest.workflow.run_manifest_store import build_workflow_run_evidence_bundle_v1,read_controlled_workflow_manifest_v1,read_controlled_workflow_result_v1,verify_workflow_run_manifest_v1,write_workflow_run_evidence_bundle_v1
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
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/workflow/__init__.py`
- symbols: None observed from source.


## `packages/zephyr-ingest/src/zephyr_ingest/workflow/artifact_registry_store.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/workflow/artifact_registry_store.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path; write_artifact_registry_index_v1; read_artifact_registry_index_v1; write_run_lineage_index_v1; read_run_lineage_index_v1; verify_artifact_registry_files_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2 import ArtifactLineageVerificationV1,ArtifactRegistryIndexV1,WorkflowRunLineageV1,canonical_controlled_workflow_json_v1,validate_artifact_lineage_verification_v1,validate_artifact_registry_index_v1,validate_module_artifact_ref_v1,validate_workflow_run_lineage_v1,verify_artifact_registry_index_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: write_artifact_registry_index_v1; read_artifact_registry_index_v1; write_run_lineage_index_v1; read_run_lineage_index_v1; verify_artifact_registry_files_v1
- internal entrypoints: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path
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
- artifacts observed: artifact_registry.json; run_lineage.json
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2 import ArtifactLineageVerificationV1,ArtifactRegistryIndexV1,WorkflowRunLineageV1,canonical_controlled_workflow_json_v1,validate_artifact_lineage_verification_v1,validate_artifact_registry_index_v1,validate_module_artifact_ref_v1,validate_workflow_run_lineage_v1,verify_artifact_registry_index_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=artifact_registry.json; run_lineage.json

### 8. Error handling
- raises: TypeError('Run lineage index must be a list')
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
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/workflow/artifact_registry_store.py`
- symbols: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path; write_artifact_registry_index_v1; read_artifact_registry_index_v1; write_run_lineage_index_v1; read_run_lineage_index_v1; verify_artifact_registry_files_v1


## `packages/zephyr-ingest/src/zephyr_ingest/workflow/controlled_runner.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/workflow/controlled_runner.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _atomic_write_text; _write_json; _write_pipeline_spec; _write_controlled_run_spec; _sha256_path; _artifact_ref_for_path; _normalize_for_identity; _status_from_stage_results; _stage_result; _source_kind_for_bridge; _pipeline_input_from_direct_input; _src1_source_kind_for_input; _resolve_src1_pipeline_input; _resolve_src2_pipeline_input; _resolve_pipeline_input_artifact; _bridge_metadata; _build_bridge_input; _preflight_failure_result; _write_controlled_result; default_controlled_workflow_run_spec_v1; run_controlled_workflow_v1
- constants: _IDENTITY_PATH_FIELDS; _IDENTITY_ARTIFACT_FIELDS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; pathlib import Path; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream import default_local_file_partition_config_for_ingest,run_safe_local_file_partition_for_ingest; zephyr_core.contracts.v2.controlled_workflow_runner_contracts import CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,ControlledWorkflowInputV1,ControlledWorkflowLaneSpecV1,ControlledWorkflowRunResultV1,ControlledWorkflowRunSpecV1,ControlledWorkflowStageKindV1,ControlledWorkflowStageResultV1,canonical_controlled_workflow_json_v1,sha256_controlled_workflow_text_v1,validate_controlled_workflow_run_manifest_v1,validate_controlled_workflow_run_result_v1,validate_controlled_workflow_run_spec_v1,validate_controlled_workflow_stage_result_v1; zephyr_core.contracts.v2.controlled_workflow_runner_policy import ControlledWorkflowRunDecisionV1,evaluate_controlled_workflow_run_spec_v1; zephyr_core.contracts.v2.file_artifact_pipeline import file_partition_result_to_pipeline_input_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,validate_module_artifact_ref_v1; zephyr_core.contracts.v2.pipeline_bridge import bridge_static_plan_to_pipeline_spec_v1; zephyr_core.contracts.v2.pipeline_bridge_contracts import PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,PipelineBridgeInputV1,PipelineBridgeSourceKindV1,validate_pipeline_bridge_input_v1; zephyr_core.contracts.v2.pipeline_execution_contracts import PipelineInputArtifactV1,PipelineRunResultV1,canonical_pipeline_json_v1,validate_pipeline_input_artifact_v1; zephyr_core.contracts.v2.source_artifact_pipeline import source_artifact_read_result_to_pipeline_input_v1; zephyr_ingest.pipeline.local_executor import run_local_pipeline_v1; zephyr_ingest.sources.local_file_artifacts import build_local_file_artifact_v1; zephyr_ingest.sources.source_artifacts import default_source_artifact_config_v1,read_source_artifact_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_controlled_workflow_run_spec_v1; run_controlled_workflow_v1
- internal entrypoints: _atomic_write_text; _write_json; _write_pipeline_spec; _write_controlled_run_spec; _sha256_path; _artifact_ref_for_path; _normalize_for_identity; _status_from_stage_results; _stage_result; _source_kind_for_bridge; _pipeline_input_from_direct_input; _src1_source_kind_for_input; _resolve_src1_pipeline_input; _resolve_src2_pipeline_input; _resolve_pipeline_input_artifact; _bridge_metadata; _build_bridge_input; _preflight_failure_result; _write_controlled_result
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
- artifacts observed: controlled_workflow_manifest.json; controlled_workflow_result.json; controlled_workflow_run_spec.json; file_partition_manifest.json; pipeline_spec.json; source_artifact_manifest.json
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.controlled_workflow_runner_contracts import CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,ControlledWorkflowInputV1,ControlledWorkflowLaneSpecV1,ControlledWorkflowRunResultV1,ControlledWorkflowRunSpecV1,ControlledWorkflowStageKindV1,ControlledWorkflowStageResultV1,canonical_controlled_workflow_json_v1,sha256_controlled_workflow_text_v1,validate_controlled_workflow_run_manifest_v1,validate_controlled_workflow_run_result_v1,validate_controlled_workflow_run_spec_v1,validate_controlled_workflow_stage_result_v1; zephyr_core.contracts.v2.controlled_workflow_runner_policy import ControlledWorkflowRunDecisionV1,evaluate_controlled_workflow_run_spec_v1; zephyr_core.contracts.v2.file_artifact_pipeline import file_partition_result_to_pipeline_input_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,validate_module_artifact_ref_v1; zephyr_core.contracts.v2.pipeline_bridge import bridge_static_plan_to_pipeline_spec_v1; zephyr_core.contracts.v2.pipeline_bridge_contracts import PIPELINE_BRIDGE_CONTRACT_SCHEMA_VERSION,PipelineBridgeInputV1,PipelineBridgeSourceKindV1,validate_pipeline_bridge_input_v1; zephyr_core.contracts.v2.pipeline_execution_contracts import PipelineInputArtifactV1,PipelineRunResultV1,canonical_pipeline_json_v1,validate_pipeline_input_artifact_v1; zephyr_core.contracts.v2.source_artifact_pipeline import source_artifact_read_result_to_pipeline_input_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=controlled_workflow_manifest.json; controlled_workflow_result.json; controlled_workflow_run_spec.json; file_partition_manifest.json; pipeline_spec.json; source_artifact_manifest.json

### 8. Error handling
- raises: ValueError(f"Unsupported controlled workflow input_kind '{input_value['input_kind']}'"); TypeError('pipeline_input_artifact payload must be a PipelineInputArtifactV1 object'); ValueError(mapping['message']); ValueError('SRC2 local file input requires path'); ValueError(mapping['message']); ValueError(bridge_result['decision']['message'])
- except handlers: Exception; Exception; Exception; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/workflow/controlled_runner.py`
- symbols: _atomic_write_text; _write_json; _write_pipeline_spec; _write_controlled_run_spec; _sha256_path; _artifact_ref_for_path; _normalize_for_identity; _status_from_stage_results; _stage_result; _source_kind_for_bridge; _pipeline_input_from_direct_input; _src1_source_kind_for_input; _resolve_src1_pipeline_input; _resolve_src2_pipeline_input; _resolve_pipeline_input_artifact; _bridge_metadata; _build_bridge_input; _preflight_failure_result; _write_controlled_result; default_controlled_workflow_run_spec_v1; run_controlled_workflow_v1; _IDENTITY_PATH_FIELDS; _IDENTITY_ARTIFACT_FIELDS


## `packages/zephyr-ingest/src/zephyr_ingest/workflow/failure_retry_classifier.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/workflow/failure_retry_classifier.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _read_json; _sha256_path; _deterministic_id; _safe_read_controlled_manifest; _safe_read_controlled_result; _safe_read_replay_result; _safe_read_resume_decision; _evidence_ref; default_failure_retry_classification_request_v1; classify_failure_retry_from_run_dir_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2 import FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,FailureEvidenceRefV1,FailureRetryClassificationRequestV1,FailureRetryClassificationResultV1,RetryPolicyV1,build_retry_plan_v1,classify_failure_from_signals_v1,decide_retry_eligibility_v1,default_retry_policy_v1,validate_failure_classification_v1,validate_failure_evidence_ref_v1,validate_failure_retry_classification_request_v1,validate_failure_retry_classification_result_v1,validate_retry_eligibility_decision_v1,validate_retry_plan_v1,validate_retry_policy_v1; zephyr_ingest.workflow.artifact_registry_store import verify_artifact_registry_files_v1; zephyr_ingest.workflow.failure_retry_store import verify_failure_retry_files_v1,write_failure_classification_v1,write_retry_decision_v1,write_retry_plan_v1; zephyr_ingest.workflow.run_manifest_store import verify_workflow_run_manifest_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_failure_retry_classification_request_v1; classify_failure_retry_from_run_dir_v1
- internal entrypoints: _read_json; _sha256_path; _deterministic_id; _safe_read_controlled_manifest; _safe_read_controlled_result; _safe_read_replay_result; _safe_read_resume_decision; _evidence_ref
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: artifact_registry.json; controlled_workflow_manifest.json; controlled_workflow_result.json; failure_classification.json; retry_decision.json; retry_plan.json; run_lineage.json; workflow_run_replay_result.json; workflow_run_resume_decision.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2 import FAILURE_RETRY_CONTRACT_SCHEMA_VERSION,FailureEvidenceRefV1,FailureRetryClassificationRequestV1,FailureRetryClassificationResultV1,RetryPolicyV1,build_retry_plan_v1,classify_failure_from_signals_v1,decide_retry_eligibility_v1,default_retry_policy_v1,validate_failure_classification_v1,validate_failure_evidence_ref_v1,validate_failure_retry_classification_request_v1,validate_failure_retry_classification_result_v1,validate_retry_eligibility_decision_v1,validate_retry_plan_v1,validate_retry_policy_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=artifact_registry.json; controlled_workflow_manifest.json; controlled_workflow_result.json; failure_classification.json; retry_decision.json; retry_plan.json; run_lineage.json; workflow_run_replay_result.json; workflow_run_resume_decision.json

### 8. Error handling
- raises: None observed from source.
- except handlers: Exception; Exception; Exception; Exception; Exception; Exception; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: missing_optional_registry

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/workflow/failure_retry_classifier.py`
- symbols: _read_json; _sha256_path; _deterministic_id; _safe_read_controlled_manifest; _safe_read_controlled_result; _safe_read_replay_result; _safe_read_resume_decision; _evidence_ref; default_failure_retry_classification_request_v1; classify_failure_retry_from_run_dir_v1


## `packages/zephyr-ingest/src/zephyr_ingest/workflow/failure_retry_store.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/workflow/failure_retry_store.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path; write_failure_classification_v1; read_failure_classification_v1; write_retry_decision_v1; read_retry_decision_v1; write_retry_plan_v1; read_retry_plan_v1; verify_failure_retry_files_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2 import FailureClassificationV1,FailureRetryVerificationV1,RetryEligibilityDecisionV1,RetryPlanV1,default_retry_policy_v1,validate_failure_classification_v1,validate_failure_retry_verification_v1,validate_module_artifact_ref_v1,validate_retry_eligibility_decision_v1,validate_retry_plan_v1,verify_retry_plan_v1; zephyr_core.contracts.v2.controlled_workflow_runner_contracts import canonical_controlled_workflow_json_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: write_failure_classification_v1; read_failure_classification_v1; write_retry_decision_v1; read_retry_decision_v1; write_retry_plan_v1; read_retry_plan_v1; verify_failure_retry_files_v1
- internal entrypoints: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path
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
- artifacts observed: failure_classification.json; retry_decision.json; retry_plan.json
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2 import FailureClassificationV1,FailureRetryVerificationV1,RetryEligibilityDecisionV1,RetryPlanV1,default_retry_policy_v1,validate_failure_classification_v1,validate_failure_retry_verification_v1,validate_module_artifact_ref_v1,validate_retry_eligibility_decision_v1,validate_retry_plan_v1,verify_retry_plan_v1; zephyr_core.contracts.v2.controlled_workflow_runner_contracts import canonical_controlled_workflow_json_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=failure_classification.json; retry_decision.json; retry_plan.json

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
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/workflow/failure_retry_store.py`
- symbols: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path; write_failure_classification_v1; read_failure_classification_v1; write_retry_decision_v1; read_retry_decision_v1; write_retry_plan_v1; read_retry_plan_v1; verify_failure_retry_files_v1


## `packages/zephyr-ingest/src/zephyr_ingest/workflow/replay_runner.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/workflow/replay_runner.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _atomic_write_text; _write_json; _read_controlled_workflow_run_spec_v1; default_workflow_run_replay_request_v1; default_workflow_run_resume_request_v1; _replay_result; replay_controlled_workflow_run_v1; decide_controlled_workflow_resume_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; json; pathlib import Path; typing import Any
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2 import ControlledWorkflowRunSpecV1,WorkflowRunEvidenceBundleV1,WorkflowRunManifestVerificationV1,WorkflowRunReplayRequestV1,WorkflowRunReplayResultV1,WorkflowRunResumeDecisionV1,WorkflowRunResumeRequestV1,compare_workflow_run_hashes_v1,evaluate_workflow_replay_request_v1,evaluate_workflow_resume_request_v1,validate_controlled_workflow_run_spec_v1,validate_workflow_run_replay_request_v1,validate_workflow_run_replay_result_v1,validate_workflow_run_resume_decision_v1,validate_workflow_run_resume_request_v1; zephyr_core.contracts.v2.controlled_workflow_runner_contracts import canonical_controlled_workflow_json_v1; zephyr_core.contracts.v2.workflow_run_replay_contracts import WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION; zephyr_ingest.workflow.controlled_runner import run_controlled_workflow_v1; zephyr_ingest.workflow.run_manifest_store import build_workflow_run_evidence_bundle_v1,read_controlled_workflow_manifest_v1,read_controlled_workflow_result_v1,verify_workflow_run_manifest_v1,write_workflow_run_evidence_bundle_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_workflow_run_replay_request_v1; default_workflow_run_resume_request_v1; replay_controlled_workflow_run_v1; decide_controlled_workflow_resume_v1
- internal entrypoints: _atomic_write_text; _write_json; _read_controlled_workflow_run_spec_v1; _replay_result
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
- artifacts observed: controlled_workflow_run_spec.json; workflow_run_replay_request.json; workflow_run_replay_result.json
- false-positive patterns removed: lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2 import ControlledWorkflowRunSpecV1,WorkflowRunEvidenceBundleV1,WorkflowRunManifestVerificationV1,WorkflowRunReplayRequestV1,WorkflowRunReplayResultV1,WorkflowRunResumeDecisionV1,WorkflowRunResumeRequestV1,compare_workflow_run_hashes_v1,evaluate_workflow_replay_request_v1,evaluate_workflow_resume_request_v1,validate_controlled_workflow_run_spec_v1,validate_workflow_run_replay_request_v1,validate_workflow_run_replay_result_v1,validate_workflow_run_resume_decision_v1,validate_workflow_run_resume_request_v1; zephyr_core.contracts.v2.controlled_workflow_runner_contracts import canonical_controlled_workflow_json_v1; zephyr_core.contracts.v2.workflow_run_replay_contracts import WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=controlled_workflow_run_spec.json; workflow_run_replay_request.json; workflow_run_replay_result.json

### 8. Error handling
- raises: None observed from source.
- except handlers: Exception; FileNotFoundError; Exception; Exception; Exception; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/workflow/replay_runner.py`
- symbols: _atomic_write_text; _write_json; _read_controlled_workflow_run_spec_v1; default_workflow_run_replay_request_v1; default_workflow_run_resume_request_v1; _replay_result; replay_controlled_workflow_run_v1; decide_controlled_workflow_resume_v1


## `packages/zephyr-ingest/src/zephyr_ingest/workflow/run_lineage_indexer.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/workflow/run_lineage_indexer.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _read_json; _sha256_path; _artifact_id; _relative_path; _build_entry; _edge; _existing_optional_path; _logical_sha_for_known_file; _role_for_artifact; _load_optional_replay_metadata; _load_optional_bundle; default_artifact_registry_build_request_v1; build_artifact_registry_from_run_dirs_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; pathlib import Path; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2 import ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,ArtifactLineageEdgeV1,ArtifactRegistryBuildRequestV1,ArtifactRegistryBuildResultV1,ArtifactRegistryEntryV1,ArtifactRegistryIndexV1,WorkflowRunEvidenceBundleV1,WorkflowRunLineageV1,WorkflowRunReplayRequestV1,build_artifact_lineage_edge_id_v1,build_artifact_registry_sha256_v1,build_workflow_run_lineage_sha256_v1,validate_artifact_lineage_edge_v1,validate_artifact_registry_build_request_v1,validate_artifact_registry_build_result_v1,validate_artifact_registry_entry_v1,validate_artifact_registry_index_v1,validate_controlled_workflow_run_spec_v1,validate_workflow_run_evidence_bundle_v1,validate_workflow_run_lineage_v1,validate_workflow_run_replay_request_v1,validate_workflow_run_replay_result_v1; zephyr_core.contracts.v2.artifact_registry_contracts import ArtifactLineageVerificationV1; zephyr_ingest.workflow.artifact_registry_store import verify_artifact_registry_files_v1,write_artifact_registry_index_v1,write_run_lineage_index_v1; zephyr_ingest.workflow.run_manifest_store import build_workflow_run_evidence_bundle_v1,read_controlled_workflow_manifest_v1,read_controlled_workflow_result_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_artifact_registry_build_request_v1; build_artifact_registry_from_run_dirs_v1
- internal entrypoints: _read_json; _sha256_path; _artifact_id; _relative_path; _build_entry; _edge; _existing_optional_path; _logical_sha_for_known_file; _role_for_artifact; _load_optional_replay_metadata; _load_optional_bundle
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: None confirmed.
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: artifact_registry.json; controlled_workflow_manifest.json; controlled_workflow_result.json; controlled_workflow_run_spec.json; partition/file_partition_manifest.json; pipeline/pipeline_manifest.json; pipeline/pipeline_result.json; pipeline_manifest.json; pipeline_result.json; run_lineage.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2 import ARTIFACT_REGISTRY_CONTRACT_SCHEMA_VERSION,ArtifactLineageEdgeV1,ArtifactRegistryBuildRequestV1,ArtifactRegistryBuildResultV1,ArtifactRegistryEntryV1,ArtifactRegistryIndexV1,WorkflowRunEvidenceBundleV1,WorkflowRunLineageV1,WorkflowRunReplayRequestV1,build_artifact_lineage_edge_id_v1,build_artifact_registry_sha256_v1,build_workflow_run_lineage_sha256_v1,validate_artifact_lineage_edge_v1,validate_artifact_registry_build_request_v1,validate_artifact_registry_build_result_v1,validate_artifact_registry_entry_v1,validate_artifact_registry_index_v1,validate_controlled_workflow_run_spec_v1,validate_workflow_run_evidence_bundle_v1,validate_workflow_run_lineage_v1,validate_workflow_run_replay_request_v1,validate_workflow_run_replay_result_v1; zephyr_core.contracts.v2.artifact_registry_contracts import ArtifactLineageVerificationV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=artifact_registry.json; controlled_workflow_manifest.json; controlled_workflow_result.json; controlled_workflow_run_spec.json; partition/file_partition_manifest.json; pipeline/pipeline_manifest.json; pipeline/pipeline_result.json; pipeline_manifest.json; pipeline_result.json; run_lineage.json; source/source_artifact_manifest.json; workflow_run_evidence_bundle.json; workflow_run_replay_request.json; workflow_run_replay_result.json

### 8. Error handling
- raises: FileNotFoundError(f'Missing required controlled_workflow_run_spec.json in {run_dir}')
- except handlers: ValueError; Exception; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _existing_optional_path; _load_optional_replay_metadata; _load_optional_bundle; allow_missing_optional_evidence; allow_missing_optional_evidence; allow_missing_optional_evidence; :missing_optional_source_manifest; :missing_optional_partition_manifest

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/zephyr-ingest/src/zephyr_ingest/workflow/run_lineage_indexer.py`
- symbols: _read_json; _sha256_path; _artifact_id; _relative_path; _build_entry; _edge; _existing_optional_path; _logical_sha_for_known_file; _role_for_artifact; _load_optional_replay_metadata; _load_optional_bundle; default_artifact_registry_build_request_v1; build_artifact_registry_from_run_dirs_v1


## `packages/zephyr-ingest/src/zephyr_ingest/workflow/run_manifest_store.py`

### 1. Path
`packages/zephyr-ingest/src/zephyr_ingest/workflow/run_manifest_store.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path; _normalize_for_identity; _result_identity_hashes; _bundle_hash; _verification_payload; read_controlled_workflow_manifest_v1; read_controlled_workflow_result_v1; build_workflow_run_evidence_bundle_v1; write_workflow_run_evidence_bundle_v1; verify_workflow_run_manifest_v1
- constants: _IDENTITY_PATH_FIELDS; _IDENTITY_ARTIFACT_FIELDS; _EXPECTED_EVIDENCE
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.controlled_workflow_runner_contracts import CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,ControlledWorkflowRunManifestV1,ControlledWorkflowRunResultV1,canonical_controlled_workflow_json_v1,sha256_controlled_workflow_text_v1,validate_controlled_workflow_run_manifest_v1,validate_controlled_workflow_run_result_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,validate_module_artifact_ref_v1; zephyr_core.contracts.v2.workflow_run_replay_contracts import WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,WorkflowRunEvidenceBundleV1,WorkflowRunEvidenceKindV1,WorkflowRunEvidenceRefV1,WorkflowRunManifestVerificationV1,validate_workflow_run_evidence_bundle_v1,validate_workflow_run_evidence_ref_v1,validate_workflow_run_manifest_verification_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: read_controlled_workflow_manifest_v1; read_controlled_workflow_result_v1; build_workflow_run_evidence_bundle_v1; write_workflow_run_evidence_bundle_v1; verify_workflow_run_manifest_v1
- internal entrypoints: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path; _normalize_for_identity; _result_identity_hashes; _bundle_hash; _verification_payload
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
- artifacts observed: controlled_workflow_manifest.json; controlled_workflow_result.json; controlled_workflow_run_spec.json; partition/file_partition_manifest.json; pipeline/pipeline_manifest.json; pipeline/pipeline_result.json; source/source_artifact_manifest.json; workflow_run_evidence_bundle.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.controlled_workflow_runner_contracts import CONTROLLED_WORKFLOW_RUNNER_CONTRACT_SCHEMA_VERSION,ControlledWorkflowRunManifestV1,ControlledWorkflowRunResultV1,canonical_controlled_workflow_json_v1,sha256_controlled_workflow_text_v1,validate_controlled_workflow_run_manifest_v1,validate_controlled_workflow_run_result_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,validate_module_artifact_ref_v1; zephyr_core.contracts.v2.workflow_run_replay_contracts import WORKFLOW_RUN_REPLAY_CONTRACT_SCHEMA_VERSION,WorkflowRunEvidenceBundleV1,WorkflowRunEvidenceKindV1,WorkflowRunEvidenceRefV1,WorkflowRunManifestVerificationV1,validate_workflow_run_evidence_bundle_v1,validate_workflow_run_evidence_ref_v1,validate_workflow_run_manifest_verification_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=controlled_workflow_manifest.json; controlled_workflow_result.json; controlled_workflow_run_spec.json; partition/file_partition_manifest.json; pipeline/pipeline_manifest.json; pipeline/pipeline_result.json; source/source_artifact_manifest.json; workflow_run_evidence_bundle.json

### 8. Error handling
- raises: None observed from source.
- except handlers: Exception; Exception; Exception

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
- file: `packages/zephyr-ingest/src/zephyr_ingest/workflow/run_manifest_store.py`
- symbols: _atomic_write_text; _write_json; _read_json; _sha256_path; _artifact_ref_for_path; _normalize_for_identity; _result_identity_hashes; _bundle_hash; _verification_payload; read_controlled_workflow_manifest_v1; read_controlled_workflow_result_v1; build_workflow_run_evidence_bundle_v1; write_workflow_run_evidence_bundle_v1; verify_workflow_run_manifest_v1; _IDENTITY_PATH_FIELDS; _IDENTITY_ARTIFACT_FIELDS; _EXPECTED_EVIDENCE
