# IT Stream File Ledger

Every tracked non-test source file under `packages/it-stream/src/it_stream`, including `sources/`.

Ledgered files: 21

## `packages/it-stream/src/it_stream/__init__.py`

### 1. Path
`packages/it-stream/src/it_stream/__init__.py`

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
- cross-package imports: it_stream.artifacts import ItArtifactsV1,ItCheckpointCompatibilityError,ItCheckpointCompatibilityV1,ItCheckpointEntryV1,ItCheckpointProvenanceV1,ItCheckpointResumeCursorContinuationV1,ItCheckpointResumeProvenanceV1,ItCheckpointV1,build_it_artifacts,build_it_checkpoint_provenance,dump_it_artifacts,inspect_it_checkpoint_compatibility; it_stream.identity import ItCheckpointIdentityV1,ItTaskIdentityV1,normalize_it_checkpoint_identity_key,normalize_it_task_identity_key; it_stream.projection import IT_RECORD_PROJECTION_SCHEMA_VERSION,ItProjectedChunkV1,ItProjectedTextDocumentV1,ItProjectionArtifactKindV1,ItProjectionArtifactRefV1,ItProjectionArtifactResultV1,ItProjectionModeV1,ItProjectionPlanV1,ItProjectionResultV1,ItProjectionRuntimeError,ItProjectionSummaryV1,build_it_projection_plan_v1,build_it_projection_ref_v1,build_it_projection_result_v1,project_it_record_envelope_to_text_document_v1,project_it_text_document_to_chunk_v1,write_it_projection_artifacts_v1; it_stream.resume import ItResumeCheckpointSelectionV1,ItResumeCursorContinuationV1,ItResumeRecoveryError,ItResumeRecoveryIssueV1,ItResumeSelectionV1,load_it_resume_selection,resume_file; it_stream.service import ItInputDocumentV1,ItLogV1,ItProcessResultV1,ItRecordV1,ItStateV1,normalize_it_input_identity_sha,process_file; it_stream.staging import IT_STRUCTURED_STAGING_SCHEMA_VERSION,ItStagingArtifactKindV1,ItStagingArtifactRefV1,ItStagingManifestV1,ItStagingResultV1,ItStagingRuntimeError,ItStagingSummaryV1,build_it_staging_manifest_v1,build_it_staging_ref_v1,build_it_staging_summary_v1,write_it_read_result_staging_v1; it_stream.structured_read_contracts import IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,ItCheckpointKindV1,ItReadBatchKindV1,ItReadBatchV1,ItReadRequestV1,ItReadResultV1,ItReadStatusV1,ItRecordEnvelopeV1,ItRecordOperationV1,ItStateCheckpointV1,canonical_it_read_batch_json_v1,canonical_it_read_request_json_v1,canonical_it_read_result_json_v1,canonical_it_record_envelope_json_v1,canonical_it_state_checkpoint_json_v1,sha256_it_read_batch_v1,sha256_it_read_request_v1,sha256_it_read_result_v1,sha256_it_record_envelope_v1,sha256_it_state_checkpoint_v1,validate_it_read_batch_v1,validate_it_read_request_v1,validate_it_read_result_v1,validate_it_record_envelope_v1,validate_it_state_checkpoint_v1; it_stream.structured_read_fixtures import valid_it_read_batch_fixture_v1,valid_it_read_request_fixture_v1,valid_it_read_result_fixture_v1,valid_it_record_envelope_fixture_v1,valid_it_state_checkpoint_fixture_v1; it_stream.structured_sync_contracts import IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,ItCatalogV1,ItDiscoverRequestV1,ItDiscoverResultV1,ItDiscoverStatusV1,ItStreamCursorKindV1,ItStreamFieldTypeV1,ItStreamFieldV1,ItStreamPrimaryKeyKindV1,ItStreamSchemaV1,ItStreamSyncModeV1,ItStreamV1,canonical_it_catalog_json_v1,canonical_it_discover_result_json_v1,canonical_it_stream_json_v1,canonical_it_stream_schema_json_v1,sha256_it_catalog_v1,sha256_it_discover_result_v1,sha256_it_stream_schema_v1,validate_it_catalog_v1,validate_it_discover_request_v1,validate_it_discover_result_v1,validate_it_stream_field_v1,validate_it_stream_schema_v1,validate_it_stream_v1; it_stream.structured_sync_fixtures import valid_it_catalog_fixture_v1,valid_it_discover_request_fixture_v1,valid_it_discover_result_fixture_v1,valid_it_stream_fixture_v1,valid_it_stream_schema_fixture_v1; it_stream.sync_runtime import ItSyncRuntimeError,build_it_read_batch_v1,build_it_read_request_v1,build_it_read_result_v1,build_it_record_envelope_v1,build_it_state_checkpoint_v1,build_it_sync_batches_v1,run_it_sync_from_process_result_v1; it_stream.vector_handoff import IT_VECTOR_HANDOFF_SCHEMA_VERSION,ItVectorHandoffArtifactKindV1,ItVectorHandoffArtifactRefV1,ItVectorHandoffArtifactResultV1,ItVectorHandoffGateStatusV1,ItVectorHandoffItemV1,ItVectorHandoffPlanV1,ItVectorHandoffResultV1,ItVectorHandoffRuntimeError,ItVectorHandoffSummaryV1,build_it_vector_handoff_item_v1,build_it_vector_handoff_plan_v1,build_it_vector_handoff_ref_v1,build_it_vector_handoff_result_v1,write_it_vector_handoff_artifacts_v1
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
- contracts imported: it_stream.structured_read_contracts import IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,ItCheckpointKindV1,ItReadBatchKindV1,ItReadBatchV1,ItReadRequestV1,ItReadResultV1,ItReadStatusV1,ItRecordEnvelopeV1,ItRecordOperationV1,ItStateCheckpointV1,canonical_it_read_batch_json_v1,canonical_it_read_request_json_v1,canonical_it_read_result_json_v1,canonical_it_record_envelope_json_v1,canonical_it_state_checkpoint_json_v1,sha256_it_read_batch_v1,sha256_it_read_request_v1,sha256_it_read_result_v1,sha256_it_record_envelope_v1,sha256_it_state_checkpoint_v1,validate_it_read_batch_v1,validate_it_read_request_v1,validate_it_read_result_v1,validate_it_record_envelope_v1,validate_it_state_checkpoint_v1; it_stream.structured_sync_contracts import IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,ItCatalogV1,ItDiscoverRequestV1,ItDiscoverResultV1,ItDiscoverStatusV1,ItStreamCursorKindV1,ItStreamFieldTypeV1,ItStreamFieldV1,ItStreamPrimaryKeyKindV1,ItStreamSchemaV1,ItStreamSyncModeV1,ItStreamV1,canonical_it_catalog_json_v1,canonical_it_discover_result_json_v1,canonical_it_stream_json_v1,canonical_it_stream_schema_json_v1,sha256_it_catalog_v1,sha256_it_discover_result_v1,sha256_it_stream_schema_v1,validate_it_catalog_v1,validate_it_discover_request_v1,validate_it_discover_result_v1,validate_it_stream_field_v1,validate_it_stream_schema_v1,validate_it_stream_v1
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
- file: `packages/it-stream/src/it_stream/__init__.py`
- symbols: None observed from source.


## `packages/it-stream/src/it_stream/artifact_adapter.py`

### 1. Path
`packages/it-stream/src/it_stream/artifact_adapter.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: dump_it_stream_artifacts
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; pathlib import Path
- third-party imports: None observed from source.
- cross-package imports: it_stream.artifacts import dump_it_artifacts; it_stream.service import ItProcessResultV1; zephyr_core.contracts.v1.run_meta import RunProvenanceV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: dump_it_stream_artifacts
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
- file: `packages/it-stream/src/it_stream/artifact_adapter.py`
- symbols: dump_it_stream_artifacts


## `packages/it-stream/src/it_stream/artifacts.py`

### 1. Path
`packages/it-stream/src/it_stream/artifacts.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ItCheckpointResumeCursorContinuationV1; ItCheckpointResumeProvenanceV1; ItCheckpointCompatibilityV1; ItCheckpointCompatibilityError; ItCheckpointProvenanceV1; ItArtifactRecordV1; ItArtifactStateV1; ItArtifactLogV1; ItCheckpointEntryV1; ItCheckpointV1; ItArtifactsV1
- functions: infer_it_checkpoint_progress_kind; _default_checkpoint_provenance; build_it_checkpoint_provenance; inspect_it_checkpoint_compatibility; _write_jsonl; _write_json; _read_required_int; _read_required_object_dict; build_it_artifacts; dump_it_artifacts; load_it_checkpoint
- constants: IT_CHECKPOINT_SCHEMA_VERSION
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ItCheckpointResumeCursorContinuationV1; ItCheckpointResumeProvenanceV1; ItCheckpointCompatibilityV1; ItCheckpointProvenanceV1; ItArtifactRecordV1; ItArtifactStateV1; ItArtifactLogV1; ItCheckpointEntryV1; ItCheckpointV1; ItArtifactsV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; pathlib import Path; typing import Literal,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream.identity import ItCheckpointIdentityV1,ItTaskIdentityV1,normalize_it_checkpoint_identity_key,normalize_it_task_identity_key; it_stream.service import ItProcessResultV1; zephyr_core.contracts.v1.run_meta import DeliveryOriginV1,ExecutionModeV1,RunOriginV1,RunProvenanceV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: infer_it_checkpoint_progress_kind; build_it_checkpoint_provenance; inspect_it_checkpoint_compatibility; build_it_artifacts; dump_it_artifacts; load_it_checkpoint
- internal entrypoints: _default_checkpoint_provenance; _write_jsonl; _write_json; _read_required_int; _read_required_object_dict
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
- artifacts observed: checkpoint.json; logs.jsonl; records.jsonl
- false-positive patterns removed: .get(; queue bucket words
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v1.run_meta import DeliveryOriginV1,ExecutionModeV1,RunOriginV1,RunProvenanceV1
- contracts produced/returned: ItCheckpointResumeCursorContinuationV1; ItCheckpointResumeProvenanceV1; ItCheckpointCompatibilityV1; ItCheckpointProvenanceV1; ItArtifactRecordV1; ItArtifactStateV1; ItArtifactLogV1; ItCheckpointEntryV1; ItCheckpointV1; ItArtifactsV1; ItCheckpointResumeCursorContinuationV1; ItCheckpointResumeProvenanceV1; ItCheckpointCompatibilityV1; ItCheckpointProvenanceV1; ItArtifactRecordV1; ItArtifactStateV1; ItArtifactLogV1; ItCheckpointEntryV1; ItCheckpointV1; ItArtifactsV1
- JSON/artifact/schema shapes observed: schema_versions=IT_CHECKPOINT_SCHEMA_VERSION; literals=1; artifacts=checkpoint.json; logs.jsonl; records.jsonl

### 8. Error handling
- raises: ValueError(f"it-stream element metadata field '{key}' must be an integer"); ValueError(f"it-stream element metadata field '{key}' must be an object"); ItCheckpointCompatibilityError(compatibility=compatibility); ValueError("it-stream checkpoint resume continuation field 'exclusive_after_cursor' must be a non-empty string"); ValueError("it-stream checkpoint resume provenance field 'checkpoint_identity_key' must be a non-empty string"); ValueError("it-stream checkpoint provenance field 'task_identity_key' must be a non-empty string"); ValueError("it-stream checkpoint provenance field 'resumed_from_checkpoint_identity_key' must be a non-empty string or null"); ValueError("it-stream checkpoint field 'checkpoint_identity_key' must be a non-empty string"); ValueError("it-stream checkpoint field 'parent_checkpoint_identity_key' must be a non-empty string or null"); ValueError(f'Unsupported it-stream checkpoint schema version: {schema_version!r}'); ValueError(f'Unsupported it-stream checkpoint flow kind: {flow_kind!r}'); ValueError("it-stream checkpoint field 'stream' must be a string or null"); ValueError("it-stream checkpoint field 'task_identity_key' must be a non-empty string"); ValueError("it-stream checkpoint provenance task identity must match 'task_identity_key'"); ValueError("it-stream checkpoint field 'checkpoints' must be a list"); ValueError(f"it-stream element metadata field '{key}' must have string keys"); ItCheckpointCompatibilityError(compatibility=ItCheckpointCompatibilityV1(status='malformed', schema_version=None, flow_kind=None, reason='it-stream checkpoint artifact must be valid JSON')); ValueError("it-stream checkpoint resume provenance field 'continuation' must be an object or null"); ValueError("it-stream checkpoint provenance field 'delivery_origin' must be a supported origin"); ValueError("it-stream checkpoint provenance field 'execution_mode' must be a supported mode"); ValueError("it-stream checkpoint provenance field 'resume' must be an object or null"); ValueError("it-stream checkpoint field 'provenance' must be an object or null"); ValueError('it-stream checkpoint entry must be an object'); ValueError("it-stream checkpoint resume provenance field 'progress_kind' must be a supported progress kind"); ValueError("it-stream checkpoint provenance field 'run_origin' must be a supported origin"); ValueError("it-stream checkpoint field 'progress_kind' must be a supported progress kind")
- except handlers: ValueError; json.JSONDecodeError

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
- file: `packages/it-stream/src/it_stream/artifacts.py`
- symbols: ItCheckpointResumeCursorContinuationV1; ItCheckpointResumeProvenanceV1; ItCheckpointCompatibilityV1; ItCheckpointCompatibilityError; ItCheckpointProvenanceV1; ItArtifactRecordV1; ItArtifactStateV1; ItArtifactLogV1; ItCheckpointEntryV1; ItCheckpointV1; ItArtifactsV1; infer_it_checkpoint_progress_kind; _default_checkpoint_provenance; build_it_checkpoint_provenance; inspect_it_checkpoint_compatibility; _write_jsonl; _write_json; _read_required_int; _read_required_object_dict; build_it_artifacts; dump_it_artifacts; load_it_checkpoint; IT_CHECKPOINT_SCHEMA_VERSION


## `packages/it-stream/src/it_stream/identity.py`

### 1. Path
`packages/it-stream/src/it_stream/identity.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ItTaskIdentityV1; ItCheckpointIdentityV1
- functions: normalize_it_task_identity_key; normalize_it_checkpoint_identity_key
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ItTaskIdentityV1; ItCheckpointIdentityV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; typing import Literal
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: normalize_it_task_identity_key; normalize_it_checkpoint_identity_key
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
- contracts produced/returned: ItTaskIdentityV1; ItCheckpointIdentityV1; ItTaskIdentityV1; ItCheckpointIdentityV1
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
- file: `packages/it-stream/src/it_stream/identity.py`
- symbols: ItTaskIdentityV1; ItCheckpointIdentityV1; normalize_it_task_identity_key; normalize_it_checkpoint_identity_key


## `packages/it-stream/src/it_stream/projection.py`

### 1. Path
`packages/it-stream/src/it_stream/projection.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ItProjectionPlanV1; ItProjectedTextDocumentV1; ItProjectedChunkV1; ItProjectionSummaryV1; ItProjectionResultV1; ItProjectionArtifactRefV1; ItProjectionArtifactResultV1; ItProjectionRuntimeError
- functions: _join_key; _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _stable_ref; _validate_ref; _validate_non_empty_text; _contains_forbidden_metadata; _validate_metadata; _record_envelopes; _value_to_text; _selected_fields_text; build_it_projection_ref_v1; build_it_projection_plan_v1; project_it_record_envelope_to_text_document_v1; project_it_text_document_to_chunk_v1; build_it_projection_result_v1; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref; write_it_projection_artifacts_v1
- constants: IT_RECORD_PROJECTION_SCHEMA_VERSION; _ARTIFACT_FILENAMES; _SECRET_KEY_MARKERS; _FORBIDDEN_METADATA_KEYS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=ItProjectionPlanV1; ItProjectedTextDocumentV1; ItProjectedChunkV1; ItProjectionSummaryV1; ItProjectionResultV1; ItProjectionArtifactRefV1; ItProjectionArtifactResultV1

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; json; pathlib import Path; typing import Literal,NotRequired,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream.structured_read_contracts import ItReadResultV1,ItRecordEnvelopeV1,canonical_it_read_result_json_v1,validate_it_read_result_v1,validate_it_record_envelope_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_it_projection_ref_v1; build_it_projection_plan_v1; project_it_record_envelope_to_text_document_v1; project_it_text_document_to_chunk_v1; build_it_projection_result_v1; write_it_projection_artifacts_v1
- internal entrypoints: _join_key; _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _stable_ref; _validate_ref; _validate_non_empty_text; _contains_forbidden_metadata; _validate_metadata; _record_envelopes; _value_to_text; _selected_fields_text; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref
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
- artifacts observed: chunks.jsonl; projection_manifest.json; projection_summary.json; text_documents.jsonl
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: it_stream.structured_read_contracts import ItReadResultV1,ItRecordEnvelopeV1,canonical_it_read_result_json_v1,validate_it_read_result_v1,validate_it_record_envelope_v1
- contracts produced/returned: ItProjectionPlanV1; ItProjectedTextDocumentV1; ItProjectedChunkV1; ItProjectionSummaryV1; ItProjectionResultV1; ItProjectionArtifactRefV1; ItProjectionArtifactResultV1; ItProjectionPlanV1; ItProjectedTextDocumentV1; ItProjectedChunkV1; ItProjectionSummaryV1; ItProjectionResultV1; ItProjectionArtifactRefV1; ItProjectionArtifactResultV1
- JSON/artifact/schema shapes observed: schema_versions=IT_RECORD_PROJECTION_SCHEMA_VERSION; literals=1; artifacts=chunks.jsonl; projection_manifest.json; projection_summary.json; text_documents.jsonl

### 8. Error handling
- raises: ItProjectionRuntimeError('record value is not JSON-serializable'); ItProjectionRuntimeError(f'{field_name} must be non-empty'); ItProjectionRuntimeError(f'{field_name} must be non-empty'); ItProjectionRuntimeError('projection metadata contains forbidden boundary data'); ItProjectionRuntimeError('projection_mode must be supported'); ItProjectionRuntimeError('selected_fields_text requires selected_fields'); ItProjectionRuntimeError('selected_fields entries must be non-empty'); ItProjectionRuntimeError('chunk_index must be an int >= 0'); ItProjectionRuntimeError(f'projection output already exists: {output_dir}'); ItProjectionRuntimeError(f'projection output path is not a directory: {output_dir}'); ItProjectionRuntimeError('projection output escaped the requested directory'); ItProjectionRuntimeError(f'IT projection payload is not JSON-serializable: {exc}'); ItProjectionRuntimeError(f'IT projection payload is not JSON-serializable: {exc}'); ItProjectionRuntimeError(f'projection output path cannot be resolved: {exc}')
- except handlers: TypeError; TypeError; OSError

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
- file: `packages/it-stream/src/it_stream/projection.py`
- symbols: ItProjectionPlanV1; ItProjectedTextDocumentV1; ItProjectedChunkV1; ItProjectionSummaryV1; ItProjectionResultV1; ItProjectionArtifactRefV1; ItProjectionArtifactResultV1; ItProjectionRuntimeError; _join_key; _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _stable_ref; _validate_ref; _validate_non_empty_text; _contains_forbidden_metadata; _validate_metadata; _record_envelopes; _value_to_text; _selected_fields_text; build_it_projection_ref_v1; build_it_projection_plan_v1; project_it_record_envelope_to_text_document_v1; project_it_text_document_to_chunk_v1; build_it_projection_result_v1; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref; write_it_projection_artifacts_v1; IT_RECORD_PROJECTION_SCHEMA_VERSION; _ARTIFACT_FILENAMES; _SECRET_KEY_MARKERS; _FORBIDDEN_METADATA_KEYS


## `packages/it-stream/src/it_stream/resume.py`

### 1. Path
`packages/it-stream/src/it_stream/resume.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ItResumeRecoveryIssueV1; ItResumeRecoveryError; ItResumeCheckpointSelectionV1; ItResumeCursorContinuationV1; ItResumeSelectionV1
- functions: _raise_resume_recovery_error; _raise_resume_recovery_error_from_compatibility; _read_cursor; _read_checkpoint_cursor_or_raise; _read_state_cursor_or_raise; _build_resume_selection; load_it_resume_selection; _resume_input_document; resume_file
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ItResumeRecoveryIssueV1; ItResumeCheckpointSelectionV1; ItResumeCursorContinuationV1; ItResumeSelectionV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; pathlib import Path; typing import Literal,NoReturn
- third-party imports: None observed from source.
- cross-package imports: it_stream.artifacts import ItCheckpointCompatibilityError,ItCheckpointEntryV1,ItCheckpointProgressKind,ItCheckpointResumeCursorContinuationV1,ItCheckpointResumeProvenanceV1,ItCheckpointV1,load_it_checkpoint; it_stream.identity import ItTaskIdentityV1,normalize_it_task_identity_key; it_stream.service import ItNormalizedInputDocumentV1,ItProcessResultV1,ItRecordV1,ItStateV1,build_it_process_result,load_input_document; zephyr_core.contracts.v1.run_meta import ExecutionModeV1,RunProvenanceV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: load_it_resume_selection; resume_file
- internal entrypoints: _raise_resume_recovery_error; _raise_resume_recovery_error_from_compatibility; _read_cursor; _read_checkpoint_cursor_or_raise; _read_state_cursor_or_raise; _build_resume_selection; _resume_input_document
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
- contracts imported: zephyr_core.contracts.v1.run_meta import ExecutionModeV1,RunProvenanceV1
- contracts produced/returned: ItResumeRecoveryIssueV1; ItResumeCheckpointSelectionV1; ItResumeCursorContinuationV1; ItResumeSelectionV1; ItResumeRecoveryIssueV1; ItResumeCheckpointSelectionV1; ItResumeCursorContinuationV1; ItResumeSelectionV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ItResumeRecoveryError(issue=ItResumeRecoveryIssueV1(status=status, code=code, message=message, checkpoint_identity_key=checkpoint_identity_key, progress_kind=progress_kind)); ValueError(f"{context} must contain a non-empty string field 'cursor'")
- except handlers: ValueError; ValueError; ItCheckpointCompatibilityError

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
- file: `packages/it-stream/src/it_stream/resume.py`
- symbols: ItResumeRecoveryIssueV1; ItResumeRecoveryError; ItResumeCheckpointSelectionV1; ItResumeCursorContinuationV1; ItResumeSelectionV1; _raise_resume_recovery_error; _raise_resume_recovery_error_from_compatibility; _read_cursor; _read_checkpoint_cursor_or_raise; _read_state_cursor_or_raise; _build_resume_selection; load_it_resume_selection; _resume_input_document; resume_file


## `packages/it-stream/src/it_stream/service.py`

### 1. Path
`packages/it-stream/src/it_stream/service.py`

### 2. Current factual role
Primary service/runtime conversion module for the package.

### 3. Defined symbols
- classes: ItRecordV1; ItStateV1; ItLogV1; ItInputDocumentV1; ItNormalizedInputDocumentV1; ItProcessResultV1
- functions: _read_object_dict; _load_legacy_input_document; _load_message_input_document; _load_http_source_input_document; _load_kafka_source_input_document; _load_mongodb_source_input_document; _load_clickhouse_source_input_document; _load_postgresql_source_input_document; _load_input_document_and_backend; load_input_document; normalize_it_input_identity_sha; build_it_process_result; process_file
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ItRecordV1; ItStateV1; ItLogV1; ItInputDocumentV1; ItNormalizedInputDocumentV1; ItProcessResultV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; pathlib import Path; typing import cast
- third-party imports: None observed from source.
- cross-package imports: it_stream.sources.clickhouse_source import fetch_clickhouse_incremental_source,is_clickhouse_incremental_source_spec,load_clickhouse_incremental_source_config,normalize_clickhouse_incremental_source_identity_sha; it_stream.sources.http_source import fetch_http_json_cursor_source,is_http_json_cursor_source_spec,load_http_json_cursor_source_config,normalize_http_json_cursor_source_identity_sha; it_stream.sources.kafka_source import fetch_kafka_partition_source,is_kafka_partition_source_spec,load_kafka_partition_source_config,normalize_kafka_partition_source_identity_sha; it_stream.sources.mongodb_source import fetch_mongodb_incremental_source,is_mongodb_incremental_source_spec,load_mongodb_incremental_source_config,normalize_mongodb_incremental_source_identity_sha; it_stream.sources.postgresql_source import fetch_postgresql_incremental_source,is_postgresql_incremental_source_spec,load_postgresql_incremental_source_config,normalize_postgresql_incremental_source_identity_sha; zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: load_input_document; normalize_it_input_identity_sha; build_it_process_result; process_file
- internal entrypoints: _read_object_dict; _load_legacy_input_document; _load_message_input_document; _load_http_source_input_document; _load_kafka_source_input_document; _load_mongodb_source_input_document; _load_clickhouse_source_input_document; _load_postgresql_source_input_document; _load_input_document_and_backend
- CLI/runtime entrypoints if any: _load_clickhouse_source_input_document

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
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,ZephyrError
- contracts produced/returned: ItRecordV1; ItStateV1; ItLogV1; ItInputDocumentV1; ItNormalizedInputDocumentV1; ItProcessResultV1; ItRecordV1; ItStateV1; ItLogV1; ItInputDocumentV1; ItNormalizedInputDocumentV1; ItProcessResultV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(error_message); ValueError("it-stream input field 'stream' must be a non-empty string"); ValueError("it-stream input field 'records' must be a list"); ValueError("it-stream input field 'messages' must be a list"); ValueError(f'Unsupported it-stream message type: {msg_type!r}'); ValueError('it-stream input must be a JSON object'); ValueError("it-stream record field 'emitted_at' must be a string"); ZephyrError(code=ErrorCode.IO_READ_FAILED, message=str(err), details={'retryable': False, 'source_kind': 'http_json_cursor_v1'}); ZephyrError(code=ErrorCode.IO_READ_FAILED, message=str(err), details={'retryable': False, 'source_kind': 'kafka_partition_offset_v1'}); ZephyrError(code=ErrorCode.IO_READ_FAILED, message=str(err), details={'retryable': False, 'source_kind': 'mongodb_incremental_v1'}); ZephyrError(code=ErrorCode.IO_READ_FAILED, message=str(err), details={'retryable': False, 'source_kind': 'clickhouse_incremental_v1'}); ZephyrError(code=ErrorCode.IO_READ_FAILED, message=str(err), details={'retryable': False, 'source_kind': 'postgresql_incremental_v1'}); ValueError("it-stream RECORD message field 'record.stream' must be a non-empty string"); ValueError("it-stream RECORD message field 'record.emitted_at' must be a string"); ValueError("it-stream LOG message field 'log.level' must be a non-empty string"); ValueError("it-stream LOG message field 'log.message' must be a non-empty string"); ValueError('it-stream message subset currently requires a single record stream')
- except handlers: ValueError; ValueError; ValueError; ValueError; ValueError; Exception; ValueError; ValueError; ValueError; ValueError; ValueError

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
- file: `packages/it-stream/src/it_stream/service.py`
- symbols: ItRecordV1; ItStateV1; ItLogV1; ItInputDocumentV1; ItNormalizedInputDocumentV1; ItProcessResultV1; _read_object_dict; _load_legacy_input_document; _load_message_input_document; _load_http_source_input_document; _load_kafka_source_input_document; _load_mongodb_source_input_document; _load_clickhouse_source_input_document; _load_postgresql_source_input_document; _load_input_document_and_backend; load_input_document; normalize_it_input_identity_sha; build_it_process_result; process_file


## `packages/it-stream/src/it_stream/sources/__init__.py`

### 1. Path
`packages/it-stream/src/it_stream/sources/__init__.py`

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
- cross-package imports: it_stream.sources.clickhouse_source import CLICKHOUSE_INCREMENTAL_SOURCE_KIND,ClickHouseIncrementalSourceConfigV1,ClickHouseIncrementalSourceDocumentV1,ClickHouseIncrementalSourceRecordV1,fetch_clickhouse_incremental_source,is_clickhouse_incremental_source_spec,load_clickhouse_incremental_source_config,normalize_clickhouse_incremental_source_identity_sha; it_stream.sources.http_source import HTTP_JSON_CURSOR_SOURCE_KIND,HttpJsonCursorSourceConfigV1,HttpJsonCursorSourceDocumentV1,fetch_http_json_cursor_source,is_http_json_cursor_source_spec,load_http_json_cursor_source_config,normalize_http_json_cursor_source_identity_sha; it_stream.sources.kafka_source import KAFKA_PARTITION_SOURCE_KIND,KafkaPartitionSourceConfigV1,KafkaPartitionSourceDocumentV1,KafkaPartitionSourceOperationalContractV1,KafkaPartitionSourceRecordV1,fetch_kafka_partition_source,is_kafka_partition_source_spec,kafka_partition_source_group_id,kafka_partition_source_operational_contract,load_kafka_partition_source_config,normalize_kafka_partition_source_identity_sha; it_stream.sources.mongodb_source import MONGODB_INCREMENTAL_SOURCE_KIND,MongoDBIncrementalSourceConfigV1,MongoDBIncrementalSourceDocumentV1,MongoDBIncrementalSourceRecordV1,fetch_mongodb_incremental_source,is_mongodb_incremental_source_spec,load_mongodb_incremental_source_config,normalize_mongodb_incremental_source_identity_sha; it_stream.sources.postgresql_source import POSTGRESQL_INCREMENTAL_SOURCE_KIND,PostgresqlIncrementalSourceConfigV1,PostgresqlIncrementalSourceDocumentV1,PostgresqlIncrementalSourceRecordV1,fetch_postgresql_incremental_source,is_postgresql_incremental_source_spec,load_postgresql_incremental_source_config,normalize_postgresql_incremental_source_identity_sha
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
- config-like symbols/strings: ClickHouseIncrementalSourceConfigV1; HttpJsonCursorSourceConfigV1; KafkaPartitionSourceConfigV1; MongoDBIncrementalSourceConfigV1; PostgresqlIncrementalSourceConfigV1; load_clickhouse_incremental_source_config; load_http_json_cursor_source_config; load_kafka_partition_source_config; load_mongodb_incremental_source_config; load_postgresql_incremental_source_config

### 10. Current support status
package_entrypoint, intra_package_reexport

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/sources/__init__.py`
- symbols: None observed from source.


## `packages/it-stream/src/it_stream/sources/clickhouse_source.py`

### 1. Path
`packages/it-stream/src/it_stream/sources/clickhouse_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: ClickHouseIncrementalSourceConfigV1; ClickHouseIncrementalSourceRecordV1; ClickHouseIncrementalSourceDocumentV1; ClickHouseQueryResultProtocol; ClickHouseClientProtocol
- functions: is_clickhouse_incremental_source_spec; _read_required_non_empty_string; _is_simple_identifier; _normalize_endpoint; load_clickhouse_incremental_source_config; normalize_clickhouse_incremental_source_identity_sha; _source_error; _clickhouse_error_code; _iter_exception_chain; _is_retryable_transport_error; _is_retryable_clickhouse_error; _connect_clickhouse_source; _quote_identifier; _build_query; _close_resource; _normalize_row_value; _fetch_rows; fetch_clickhouse_incremental_source
- constants: CLICKHOUSE_INCREMENTAL_SOURCE_KIND; _MAX_CLICKHOUSE_SOURCE_BATCHES; _RETRYABLE_CLICKHOUSE_ERROR_CODES; _RETRYABLE_TRANSPORT_MESSAGE_FRAGMENTS
- protocols/dataclasses/models: protocols=ClickHouseQueryResultProtocol; ClickHouseClientProtocol; dataclasses=ClickHouseIncrementalSourceConfigV1; ClickHouseIncrementalSourceRecordV1; ClickHouseIncrementalSourceDocumentV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import date,datetime,time; decimal import Decimal; hashlib; importlib; json; typing import Protocol,Sequence,cast; urllib.parse import urlsplit
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: is_clickhouse_incremental_source_spec; load_clickhouse_incremental_source_config; normalize_clickhouse_incremental_source_identity_sha; fetch_clickhouse_incremental_source
- internal entrypoints: _read_required_non_empty_string; _is_simple_identifier; _normalize_endpoint; _source_error; _clickhouse_error_code; _iter_exception_chain; _is_retryable_transport_error; _is_retryable_clickhouse_error; _connect_clickhouse_source; _quote_identifier; _build_query; _close_resource; _normalize_row_value; _fetch_rows
- CLI/runtime entrypoints if any: is_clickhouse_incremental_source_spec; load_clickhouse_incremental_source_config; normalize_clickhouse_incremental_source_identity_sha; _clickhouse_error_code; _is_retryable_clickhouse_error; _connect_clickhouse_source; fetch_clickhouse_incremental_source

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
- contracts produced/returned: ClickHouseIncrementalSourceConfigV1; ClickHouseIncrementalSourceRecordV1; ClickHouseIncrementalSourceDocumentV1; ClickHouseIncrementalSourceConfigV1; ClickHouseIncrementalSourceRecordV1; ClickHouseIncrementalSourceDocumentV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: TypeError(f'Unsupported ClickHouse value type: {type(value).__name__}'); _source_error(message='it-stream ClickHouse source exceeded the maximum supported batch count', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table, 'max_batches': _MAX_CLICKHOUSE_SOURCE_BATCHES}); ValueError(error_message); ValueError("it-stream ClickHouse source field 'source.url' must use http:// or https://"); ValueError("it-stream ClickHouse source field 'source' must be an object"); ValueError("it-stream ClickHouse source field 'source.columns' must be a non-empty list"); ValueError("it-stream ClickHouse source field 'source.cursor_column' must be listed in 'source.columns'"); ValueError("it-stream ClickHouse source field 'source.batch_size' must be a positive integer"); _source_error(message='it-stream ClickHouse source URL must use http:// or https://', retryable=False, details={'connection_name': config.connection_name}); _source_error(message='it-stream ClickHouse source could not resolve clickhouse_connect.get_client', retryable=False, details={'connection_name': config.connection_name}); ValueError(f"it-stream ClickHouse source field 'source.{field_name}' must be a simple SQL identifier"); ValueError('it-stream ClickHouse source columns must be non-empty strings'); ValueError('it-stream ClickHouse source columns must be simple SQL identifiers'); ValueError('it-stream ClickHouse source columns must not repeat values'); ValueError("it-stream ClickHouse source field 'source.cursor_start' must be a non-empty string or null"); ValueError("it-stream ClickHouse source fields 'source.username' and 'source.password' must be specified together as non-empty strings"); _source_error(message="it-stream ClickHouse source requires the optional 'clickhouse-connect' dependency", retryable=False, details={'connection_name': config.connection_name}); _source_error(message='it-stream ClickHouse source connection failed', retryable=_is_retryable_clickhouse_error(err), details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table, 'error_code': error_code}); _source_error(message='it-stream ClickHouse source query failed', retryable=_is_retryable_clickhouse_error(err), details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table, 'cursor_column': config.cursor_column, 'after_cursor': after_cursor, 'error_code': error_code}); _source_error(message='it-stream ClickHouse source rows must be tuples or lists', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table}); _source_error(message='it-stream ClickHouse source row width must match configured columns', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table, 'expected_columns': len(config.columns), 'actual_columns': len(typed_row)}); _source_error(message='it-stream ClickHouse source batch must contain at least one cursor value', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table}); TypeError('ClickHouse JSON object keys must be strings'); _source_error(message='it-stream ClickHouse source cursor column must normalize to a non-empty string', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table, 'cursor_column': config.cursor_column}); _source_error(message='it-stream ClickHouse source cursor progression must advance strictly', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table, 'cursor_column': config.cursor_column, 'cursor': cursor_value, 'after_cursor': after_cursor}); _source_error(message='it-stream ClickHouse source cursor progression must advance strictly', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table, 'cursor_column': config.cursor_column, 'cursor': cursor_value, 'previous_cursor': batch_cursor}); _source_error(message='it-stream ClickHouse source row values must be JSON-compatible', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'table': config.table, 'column': column})
- except handlers: ModuleNotFoundError; Exception; Exception; TypeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: ClickHouseIncrementalSourceConfigV1; load_clickhouse_incremental_source_config; it-stream ClickHouse source requires the optional 'clickhouse-connect' dependency; it-stream ClickHouse source row width must match configured columns

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Live network/service behavior is not proven by source alone. Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/sources/clickhouse_source.py`
- symbols: ClickHouseIncrementalSourceConfigV1; ClickHouseIncrementalSourceRecordV1; ClickHouseIncrementalSourceDocumentV1; ClickHouseQueryResultProtocol; ClickHouseClientProtocol; is_clickhouse_incremental_source_spec; _read_required_non_empty_string; _is_simple_identifier; _normalize_endpoint; load_clickhouse_incremental_source_config; normalize_clickhouse_incremental_source_identity_sha; _source_error; _clickhouse_error_code; _iter_exception_chain; _is_retryable_transport_error; _is_retryable_clickhouse_error; _connect_clickhouse_source; _quote_identifier; _build_query; _close_resource; _normalize_row_value; _fetch_rows; fetch_clickhouse_incremental_source; CLICKHOUSE_INCREMENTAL_SOURCE_KIND; _MAX_CLICKHOUSE_SOURCE_BATCHES; _RETRYABLE_CLICKHOUSE_ERROR_CODES; _RETRYABLE_TRANSPORT_MESSAGE_FRAGMENTS


## `packages/it-stream/src/it_stream/sources/http_source.py`

### 1. Path
`packages/it-stream/src/it_stream/sources/http_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: _HttpResponseAdapter; HttpJsonCursorSourceConfigV1; HttpJsonCursorSourceDocumentV1
- functions: is_http_json_cursor_source_spec; load_http_json_cursor_source_config; normalize_http_json_cursor_source_identity_sha; _source_error; _build_page_url; _is_retryable_http_status; urlopen; _read_page_payload; fetch_http_json_cursor_source
- constants: HTTP_JSON_CURSOR_SOURCE_KIND; _MAX_HTTP_SOURCE_PAGES
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=_HttpResponseAdapter; HttpJsonCursorSourceConfigV1; HttpJsonCursorSourceDocumentV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; email.message import Message; hashlib; json; typing import cast; urllib.error import HTTPError,URLError; urllib.parse import parse_qsl,urlencode,urlsplit,urlunsplit; urllib.request import Request
- third-party imports: httpx
- cross-package imports: zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: is_http_json_cursor_source_spec; load_http_json_cursor_source_config; normalize_http_json_cursor_source_identity_sha; urlopen; fetch_http_json_cursor_source
- internal entrypoints: _source_error; _build_page_url; _is_retryable_http_status; _read_page_payload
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
- artifacts observed: None observed.
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,ZephyrError
- contracts produced/returned: _HttpResponseAdapter; HttpJsonCursorSourceConfigV1; HttpJsonCursorSourceDocumentV1; HttpJsonCursorSourceConfigV1; HttpJsonCursorSourceDocumentV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: _source_error(message='it-stream HTTP source exceeded the maximum supported page count', retryable=False, details={'url': config.url, 'max_pages': _MAX_HTTP_SOURCE_PAGES}); ValueError("it-stream HTTP source field 'source' must be an object"); ValueError("it-stream HTTP source field 'source.stream' must be a non-empty string"); ValueError("it-stream HTTP source field 'source.url' must be a non-empty string"); ValueError("it-stream HTTP source field 'source.url' must use http:// or https://"); ValueError("it-stream HTTP source field 'source.cursor_param' must be a non-empty string"); ValueError("it-stream HTTP source field 'source.query' must be an object when set"); URLError('missing request URL'); HTTPError(full_url, response.status_code, response.reason_phrase, hdrs=Message(), fp=None); _source_error(message='it-stream HTTP source response must be a JSON object', retryable=False, details={'url': page_url, 'payload_type': type(payload).__name__}); ValueError('it-stream HTTP source query keys must be non-empty strings'); ValueError('it-stream HTTP source query values must be strings'); TimeoutError('timed out'); URLError(str(err)); _source_error(message=f'it-stream HTTP source request failed with status {err.code}', retryable=_is_retryable_http_status(err.code), details={'status_code': err.code, 'url': page_url}); _source_error(message='it-stream HTTP source request failed', retryable=True, details={'url': page_url, 'reason': str(err.reason)}); _source_error(message='it-stream HTTP source request timed out', retryable=True, details={'url': page_url}); _source_error(message='it-stream HTTP source response must be valid JSON', retryable=False, details={'url': page_url}); _source_error(message="it-stream HTTP source response field 'records' must be a list", retryable=False, details={'url': config.url, 'page_number': page_number}); _source_error(message="it-stream HTTP source response field 'next_cursor' must be a string or null", retryable=False, details={'url': config.url, 'page_number': page_number}); _source_error(message='it-stream HTTP source cursor progression must advance', retryable=False, details={'url': config.url, 'page_number': page_number, 'cursor': next_cursor}); _source_error(message='it-stream HTTP source records must be JSON objects', retryable=False, details={'url': config.url, 'page_number': page_number})
- except handlers: httpx.TimeoutException; httpx.HTTPError; HTTPError; URLError; TimeoutError; json.JSONDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: HttpJsonCursorSourceConfigV1; load_http_json_cursor_source_config

### 10. Current support status
source_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/sources/http_source.py`
- symbols: _HttpResponseAdapter; HttpJsonCursorSourceConfigV1; HttpJsonCursorSourceDocumentV1; is_http_json_cursor_source_spec; load_http_json_cursor_source_config; normalize_http_json_cursor_source_identity_sha; _source_error; _build_page_url; _is_retryable_http_status; urlopen; _read_page_payload; fetch_http_json_cursor_source; HTTP_JSON_CURSOR_SOURCE_KIND; _MAX_HTTP_SOURCE_PAGES


## `packages/it-stream/src/it_stream/sources/kafka_source.py`

### 1. Path
`packages/it-stream/src/it_stream/sources/kafka_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: KafkaPartitionSourceOperationalContractV1; KafkaPartitionSourceConfigV1; KafkaPartitionSourceRecordV1; KafkaPartitionSourceDocumentV1; KafkaPartitionAssignmentV1; KafkaMessageProtocol; KafkaConsumerProtocol; _KafkaMetadataConsumerProtocol; _ConfluentKafkaConsumerAdapter
- functions: is_kafka_partition_source_spec; kafka_partition_source_operational_contract; kafka_partition_source_group_id; _operational_contract_metadata; _read_required_non_empty_string; _validate_broker; _normalize_brokers_for_identity; load_kafka_partition_source_config; normalize_kafka_partition_source_identity_sha; _source_error; _kafka_error_code; _is_retryable_kafka_error; _connect_kafka_partition_source; _encode_offset_cursor; _decode_message_dict; _consume_messages; fetch_kafka_partition_source
- constants: KAFKA_PARTITION_SOURCE_KIND; _MAX_KAFKA_SOURCE_BATCHES; _OFFSET_CURSOR_WIDTH; _DEFAULT_POLL_TIMEOUT_S; _CONSUMER_GROUP_ID_PREFIX; _CONSUMER_GROUP_ID_SHAPE; _BOUNDED_READ_MODEL; _BOUNDED_SUPPORT_SCOPE
- protocols/dataclasses/models: protocols=KafkaMessageProtocol; KafkaConsumerProtocol; _KafkaMetadataConsumerProtocol; dataclasses=KafkaPartitionSourceOperationalContractV1; KafkaPartitionSourceConfigV1; KafkaPartitionSourceRecordV1; KafkaPartitionSourceDocumentV1; KafkaPartitionAssignmentV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; hashlib; importlib; json; typing import Callable,Protocol,Sequence,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: is_kafka_partition_source_spec; kafka_partition_source_operational_contract; kafka_partition_source_group_id; load_kafka_partition_source_config; normalize_kafka_partition_source_identity_sha; fetch_kafka_partition_source
- internal entrypoints: _operational_contract_metadata; _read_required_non_empty_string; _validate_broker; _normalize_brokers_for_identity; _source_error; _kafka_error_code; _is_retryable_kafka_error; _connect_kafka_partition_source; _encode_offset_cursor; _decode_message_dict; _consume_messages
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
- contracts produced/returned: KafkaPartitionSourceOperationalContractV1; KafkaPartitionSourceConfigV1; KafkaPartitionSourceRecordV1; KafkaPartitionSourceDocumentV1; KafkaPartitionAssignmentV1; KafkaPartitionSourceOperationalContractV1; KafkaPartitionSourceConfigV1; KafkaPartitionSourceRecordV1; KafkaPartitionSourceDocumentV1; KafkaPartitionAssignmentV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: _source_error(message='it-stream Kafka source exceeded the maximum supported batch count', retryable=False, details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition, 'max_batches': _MAX_KAFKA_SOURCE_BATCHES}); ValueError(error_message); ValueError('it-stream Kafka source brokers must not contain leading/trailing spaces'); ValueError('it-stream Kafka source brokers must use host:port entries'); ValueError('it-stream Kafka source brokers must use host:port entries'); ValueError("it-stream Kafka source field 'source' must be an object"); ValueError("it-stream Kafka source field 'source.topic' must not contain spaces"); ValueError("it-stream Kafka source field 'source.brokers' must be a non-empty list"); ValueError("it-stream Kafka source field 'source.partition' must be a non-negative integer"); ValueError("it-stream Kafka source field 'source.batch_size' must be a positive integer"); _source_error(message='it-stream Kafka source could not resolve confluent_kafka consumer classes', retryable=False, details={'connection_name': config.connection_name}); ValueError('Kafka offsets must be non-negative'); _source_error(message='it-stream Kafka source message values must decode to JSON objects', retryable=False, details=details); ValueError('it-stream Kafka source brokers must be non-empty strings'); ValueError('it-stream Kafka source brokers must not repeat values'); ValueError("it-stream Kafka source field 'source.offset_start' must be a non-negative integer or null"); _source_error(message="it-stream Kafka source requires the optional 'confluent-kafka' dependency", retryable=False, details={'connection_name': config.connection_name}); _source_error(message='it-stream Kafka source connection failed', retryable=_is_retryable_kafka_error(err), details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition, 'error_code': _kafka_error_code(err)}); _source_error(message='it-stream Kafka source metadata probe failed', retryable=_is_retryable_kafka_error(err), details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition, 'error_code': _kafka_error_code(err)}); _source_error(message='it-stream Kafka source message values must be JSON object bytes or strings', retryable=False, details=details); _source_error(message='it-stream Kafka source message values must decode to JSON objects', retryable=False, details=details); _source_error(message='it-stream Kafka source consume failed', retryable=_is_retryable_kafka_error(err), details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition, 'after_offset': after_offset, 'error_code': _kafka_error_code(err)}); _source_error(message='it-stream Kafka source batch must contain at least one offset', retryable=False, details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition}); _source_error(message='it-stream Kafka source message objects must use string keys', retryable=False, details=details); _source_error(message='it-stream Kafka source message values must be valid UTF-8 JSON objects', retryable=False, details=details); _source_error(message='it-stream Kafka source returned a broker message error', retryable=_is_retryable_kafka_error(message_error), details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition, 'after_offset': after_offset, 'error_code': _kafka_error_code(message_error)}); _source_error(message='it-stream Kafka source offsets must be non-negative', retryable=False, details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition, 'offset': message_offset}); _source_error(message='it-stream Kafka source offset progression must advance strictly', retryable=False, details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition, 'offset': message_offset, 'after_offset': after_offset}); _source_error(message='it-stream Kafka source offset progression must advance strictly', retryable=False, details={'connection_name': config.connection_name, 'topic': config.topic, 'partition': config.partition, 'offset': message_offset, 'previous_offset': batch_offset})
- except handlers: ModuleNotFoundError; Exception; Exception; json.JSONDecodeError; Exception; Exception; Exception; UnicodeDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: KafkaPartitionSourceConfigV1; load_kafka_partition_source_config; it-stream Kafka source requires the optional 'confluent-kafka' dependency

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/sources/kafka_source.py`
- symbols: KafkaPartitionSourceOperationalContractV1; KafkaPartitionSourceConfigV1; KafkaPartitionSourceRecordV1; KafkaPartitionSourceDocumentV1; KafkaPartitionAssignmentV1; KafkaMessageProtocol; KafkaConsumerProtocol; _KafkaMetadataConsumerProtocol; _ConfluentKafkaConsumerAdapter; is_kafka_partition_source_spec; kafka_partition_source_operational_contract; kafka_partition_source_group_id; _operational_contract_metadata; _read_required_non_empty_string; _validate_broker; _normalize_brokers_for_identity; load_kafka_partition_source_config; normalize_kafka_partition_source_identity_sha; _source_error; _kafka_error_code; _is_retryable_kafka_error; _connect_kafka_partition_source; _encode_offset_cursor; _decode_message_dict; _consume_messages; fetch_kafka_partition_source; KAFKA_PARTITION_SOURCE_KIND; _MAX_KAFKA_SOURCE_BATCHES; _OFFSET_CURSOR_WIDTH; _DEFAULT_POLL_TIMEOUT_S; _CONSUMER_GROUP_ID_PREFIX; _CONSUMER_GROUP_ID_SHAPE; _BOUNDED_READ_MODEL; _BOUNDED_SUPPORT_SCOPE


## `packages/it-stream/src/it_stream/sources/mongodb_source.py`

### 1. Path
`packages/it-stream/src/it_stream/sources/mongodb_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: MongoDBIncrementalSourceConfigV1; MongoDBIncrementalSourceRecordV1; MongoDBIncrementalSourceDocumentV1; MongoDBCollectionHandleProtocol; MongoDBDatabaseProtocol; MongoDBClientProtocol; _MongoDBCollectionHandle
- functions: is_mongodb_incremental_source_spec; _read_required_non_empty_string; _is_simple_mongo_name; _normalize_mongodb_uri_for_identity; load_mongodb_incremental_source_config; normalize_mongodb_incremental_source_identity_sha; _source_error; _mongodb_error_code; _is_retryable_mongodb_error; _connect_mongodb_incremental_source; _normalize_document_value; _fetch_documents; fetch_mongodb_incremental_source
- constants: MONGODB_INCREMENTAL_SOURCE_KIND; _MAX_MONGODB_SOURCE_BATCHES
- protocols/dataclasses/models: protocols=MongoDBCollectionHandleProtocol; MongoDBDatabaseProtocol; MongoDBClientProtocol; dataclasses=MongoDBIncrementalSourceConfigV1; MongoDBIncrementalSourceRecordV1; MongoDBIncrementalSourceDocumentV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import date,datetime,time; decimal import Decimal; hashlib; importlib; json; typing import Iterable,Protocol,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: is_mongodb_incremental_source_spec; load_mongodb_incremental_source_config; normalize_mongodb_incremental_source_identity_sha; fetch_mongodb_incremental_source
- internal entrypoints: _read_required_non_empty_string; _is_simple_mongo_name; _normalize_mongodb_uri_for_identity; _source_error; _mongodb_error_code; _is_retryable_mongodb_error; _connect_mongodb_incremental_source; _normalize_document_value; _fetch_documents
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
- contracts produced/returned: MongoDBIncrementalSourceConfigV1; MongoDBIncrementalSourceRecordV1; MongoDBIncrementalSourceDocumentV1; MongoDBIncrementalSourceConfigV1; MongoDBIncrementalSourceRecordV1; MongoDBIncrementalSourceDocumentV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: TypeError(f'Unsupported MongoDB value type: {type(value).__name__}'); _source_error(message='it-stream MongoDB source exceeded the maximum supported batch count', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection, 'max_batches': _MAX_MONGODB_SOURCE_BATCHES}); ValueError(error_message); ValueError("it-stream MongoDB source field 'source.uri' must use mongodb:// or mongodb+srv://"); ValueError("it-stream MongoDB source field 'source' must be an object"); ValueError("it-stream MongoDB source field 'source.fields' must be a non-empty list"); ValueError("it-stream MongoDB source field 'source.cursor_field' must be listed in 'source.fields'"); ValueError("it-stream MongoDB source field 'source.batch_size' must be a positive integer"); _source_error(message='it-stream MongoDB source could not resolve pymongo.MongoClient', retryable=False, details={'connection_name': config.connection_name}); ValueError(f"it-stream MongoDB source field 'source.{field_name}' must be a simple document identifier"); ValueError('it-stream MongoDB source fields must be non-empty strings'); ValueError('it-stream MongoDB source fields must be simple document identifiers'); ValueError('it-stream MongoDB source fields must not repeat values'); ValueError("it-stream MongoDB source field 'source.cursor_start' must be a non-empty string or null"); _source_error(message="it-stream MongoDB source requires the optional 'pymongo' dependency", retryable=False, details={'connection_name': config.connection_name}); _source_error(message='it-stream MongoDB source connection failed', retryable=_is_retryable_mongodb_error(err), details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection, 'error_code': _mongodb_error_code(err)}); _source_error(message='it-stream MongoDB source query failed', retryable=_is_retryable_mongodb_error(err), details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection, 'cursor_field': config.cursor_field, 'after_cursor': after_cursor, 'error_code': _mongodb_error_code(err)}); _source_error(message='it-stream MongoDB source documents must be objects', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection}); _source_error(message='it-stream MongoDB source batch must contain at least one cursor value', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection}); TypeError('MongoDB document keys must be strings'); _source_error(message='it-stream MongoDB source cursor field must normalize to a non-empty string', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection, 'cursor_field': config.cursor_field}); _source_error(message='it-stream MongoDB source cursor progression must advance strictly', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection, 'cursor_field': config.cursor_field, 'cursor': cursor_value, 'after_cursor': after_cursor}); _source_error(message='it-stream MongoDB source cursor progression must advance strictly', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection, 'cursor_field': config.cursor_field, 'cursor': cursor_value, 'previous_cursor': batch_cursor}); _source_error(message='it-stream MongoDB source documents must include configured fields', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection, 'field': field}); _source_error(message='it-stream MongoDB source documents must be JSON-compatible', retryable=False, details={'connection_name': config.connection_name, 'database': config.database, 'collection': config.collection, 'field': field})
- except handlers: ModuleNotFoundError; Exception; Exception; TypeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: MongoDBIncrementalSourceConfigV1; load_mongodb_incremental_source_config; it-stream MongoDB source requires the optional 'pymongo' dependency; it-stream MongoDB source documents must include configured fields

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Live network/service behavior is not proven by source alone. Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/sources/mongodb_source.py`
- symbols: MongoDBIncrementalSourceConfigV1; MongoDBIncrementalSourceRecordV1; MongoDBIncrementalSourceDocumentV1; MongoDBCollectionHandleProtocol; MongoDBDatabaseProtocol; MongoDBClientProtocol; _MongoDBCollectionHandle; is_mongodb_incremental_source_spec; _read_required_non_empty_string; _is_simple_mongo_name; _normalize_mongodb_uri_for_identity; load_mongodb_incremental_source_config; normalize_mongodb_incremental_source_identity_sha; _source_error; _mongodb_error_code; _is_retryable_mongodb_error; _connect_mongodb_incremental_source; _normalize_document_value; _fetch_documents; fetch_mongodb_incremental_source; MONGODB_INCREMENTAL_SOURCE_KIND; _MAX_MONGODB_SOURCE_BATCHES


## `packages/it-stream/src/it_stream/sources/postgresql_source.py`

### 1. Path
`packages/it-stream/src/it_stream/sources/postgresql_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: PostgresqlIncrementalSourceConfigV1; PostgresqlIncrementalSourceRecordV1; PostgresqlIncrementalSourceDocumentV1; PostgresqlCursorProtocol; PostgresqlConnectionProtocol
- functions: is_postgresql_incremental_source_spec; _read_required_non_empty_string; _is_simple_identifier; load_postgresql_incremental_source_config; normalize_postgresql_incremental_source_identity_sha; _source_error; _sqlstate_from_error; _is_retryable_sqlstate; _iter_exception_chain; _is_retryable_transport_error; _connect_postgresql_source; _quote_identifier; _build_query; _close_resource; _normalize_row_value; _fetch_rows; fetch_postgresql_incremental_source
- constants: POSTGRESQL_INCREMENTAL_SOURCE_KIND; _MAX_POSTGRESQL_SOURCE_BATCHES; _RETRYABLE_TRANSPORT_MESSAGE_FRAGMENTS
- protocols/dataclasses/models: protocols=PostgresqlCursorProtocol; PostgresqlConnectionProtocol; dataclasses=PostgresqlIncrementalSourceConfigV1; PostgresqlIncrementalSourceRecordV1; PostgresqlIncrementalSourceDocumentV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; datetime import date,datetime,time; decimal import Decimal; hashlib; importlib; json; typing import Protocol,Sequence,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: is_postgresql_incremental_source_spec; load_postgresql_incremental_source_config; normalize_postgresql_incremental_source_identity_sha; fetch_postgresql_incremental_source
- internal entrypoints: _read_required_non_empty_string; _is_simple_identifier; _source_error; _sqlstate_from_error; _is_retryable_sqlstate; _iter_exception_chain; _is_retryable_transport_error; _connect_postgresql_source; _quote_identifier; _build_query; _close_resource; _normalize_row_value; _fetch_rows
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
- contracts produced/returned: PostgresqlIncrementalSourceConfigV1; PostgresqlIncrementalSourceRecordV1; PostgresqlIncrementalSourceDocumentV1; PostgresqlIncrementalSourceConfigV1; PostgresqlIncrementalSourceRecordV1; PostgresqlIncrementalSourceDocumentV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: TypeError(f'Unsupported PostgreSQL value type: {type(value).__name__}'); _source_error(message='it-stream PostgreSQL source exceeded the maximum supported batch count', retryable=False, details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table, 'max_batches': _MAX_POSTGRESQL_SOURCE_BATCHES}); ValueError(error_message); ValueError("it-stream PostgreSQL source field 'source' must be an object"); ValueError("it-stream PostgreSQL source field 'source.dsn' must use postgresql:// or postgres://"); ValueError("it-stream PostgreSQL source field 'source.columns' must be a non-empty list"); ValueError("it-stream PostgreSQL source field 'source.cursor_column' must be listed in 'source.columns'"); ValueError("it-stream PostgreSQL source field 'source.batch_size' must be a positive integer"); _source_error(message='it-stream PostgreSQL source could not resolve psycopg.connect', retryable=False, details={'connection_name': config.connection_name}); ValueError(f"it-stream PostgreSQL source field 'source.{field_name}' must be a simple SQL identifier"); ValueError('it-stream PostgreSQL source columns must be non-empty strings'); ValueError('it-stream PostgreSQL source columns must be simple SQL identifiers'); ValueError('it-stream PostgreSQL source columns must not repeat values'); ValueError("it-stream PostgreSQL source field 'source.cursor_start' must be a non-empty string or null"); _source_error(message="it-stream PostgreSQL source requires the optional 'psycopg' dependency", retryable=False, details={'connection_name': config.connection_name}); _source_error(message='it-stream PostgreSQL source connection failed', retryable=_is_retryable_transport_error(err) or _is_retryable_sqlstate(sqlstate), details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table, 'sqlstate': sqlstate}); _source_error(message='it-stream PostgreSQL source query failed', retryable=_is_retryable_transport_error(err) or _is_retryable_sqlstate(sqlstate), details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table, 'cursor_column': config.cursor_column, 'after_cursor': after_cursor, 'sqlstate': sqlstate}); _source_error(message='it-stream PostgreSQL source rows must be tuples or lists', retryable=False, details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table}); _source_error(message='it-stream PostgreSQL source row width must match configured columns', retryable=False, details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table, 'expected_columns': len(config.columns), 'actual_columns': len(typed_row)}); _source_error(message='it-stream PostgreSQL source batch must contain at least one cursor value', retryable=False, details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table}); TypeError('PostgreSQL JSON object keys must be strings'); _source_error(message='it-stream PostgreSQL source cursor column must normalize to a non-empty string', retryable=False, details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table, 'cursor_column': config.cursor_column}); _source_error(message='it-stream PostgreSQL source cursor progression must advance strictly', retryable=False, details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table, 'cursor_column': config.cursor_column, 'cursor': cursor_value, 'after_cursor': after_cursor}); _source_error(message='it-stream PostgreSQL source cursor progression must advance strictly', retryable=False, details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table, 'cursor_column': config.cursor_column, 'cursor': cursor_value, 'previous_cursor': batch_cursor}); _source_error(message='it-stream PostgreSQL source row values must be JSON-compatible', retryable=False, details={'connection_name': config.connection_name, 'schema': config.schema, 'table': config.table, 'column': column})
- except handlers: ModuleNotFoundError; Exception; Exception; TypeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: PostgresqlIncrementalSourceConfigV1; load_postgresql_incremental_source_config; it-stream PostgreSQL source requires the optional 'psycopg' dependency; it-stream PostgreSQL source row width must match configured columns

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Live network/service behavior is not proven by source alone. Database lifecycle/schema migration/concurrency behavior requires runtime validation.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/sources/postgresql_source.py`
- symbols: PostgresqlIncrementalSourceConfigV1; PostgresqlIncrementalSourceRecordV1; PostgresqlIncrementalSourceDocumentV1; PostgresqlCursorProtocol; PostgresqlConnectionProtocol; is_postgresql_incremental_source_spec; _read_required_non_empty_string; _is_simple_identifier; load_postgresql_incremental_source_config; normalize_postgresql_incremental_source_identity_sha; _source_error; _sqlstate_from_error; _is_retryable_sqlstate; _iter_exception_chain; _is_retryable_transport_error; _connect_postgresql_source; _quote_identifier; _build_query; _close_resource; _normalize_row_value; _fetch_rows; fetch_postgresql_incremental_source; POSTGRESQL_INCREMENTAL_SOURCE_KIND; _MAX_POSTGRESQL_SOURCE_BATCHES; _RETRYABLE_TRANSPORT_MESSAGE_FRAGMENTS


## `packages/it-stream/src/it_stream/staging.py`

### 1. Path
`packages/it-stream/src/it_stream/staging.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ItStagingArtifactRefV1; ItStagingManifestV1; ItStagingSummaryV1; ItStagingResultV1; ItStagingRuntimeError
- functions: _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _safe_mkdir; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref; _records_from_batches; _checkpoints_from_result; _final_cursor; build_it_staging_ref_v1; build_it_staging_summary_v1; build_it_staging_manifest_v1; write_it_read_result_staging_v1
- constants: IT_STRUCTURED_STAGING_SCHEMA_VERSION; _ARTIFACT_FILENAMES
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=ItStagingArtifactRefV1; ItStagingManifestV1; ItStagingSummaryV1; ItStagingResultV1

### 4. Imports
- stdlib imports: __future__ import annotations; hashlib; json; pathlib import Path; typing import Literal,NotRequired,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream.structured_read_contracts import ItReadResultV1,ItRecordEnvelopeV1,ItStateCheckpointV1,canonical_it_read_result_json_v1,validate_it_read_batch_v1,validate_it_read_result_v1,validate_it_record_envelope_v1,validate_it_state_checkpoint_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_it_staging_ref_v1; build_it_staging_summary_v1; build_it_staging_manifest_v1; write_it_read_result_staging_v1
- internal entrypoints: _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _safe_mkdir; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref; _records_from_batches; _checkpoints_from_result; _final_cursor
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
- artifacts observed: batches.jsonl; checkpoints.jsonl; final_checkpoint.json; manifest.json; records.jsonl; summary.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: it_stream.structured_read_contracts import ItReadResultV1,ItRecordEnvelopeV1,ItStateCheckpointV1,canonical_it_read_result_json_v1,validate_it_read_batch_v1,validate_it_read_result_v1,validate_it_record_envelope_v1,validate_it_state_checkpoint_v1
- contracts produced/returned: ItStagingArtifactRefV1; ItStagingManifestV1; ItStagingSummaryV1; ItStagingResultV1; ItStagingArtifactRefV1; ItStagingManifestV1; ItStagingSummaryV1; ItStagingResultV1
- JSON/artifact/schema shapes observed: schema_versions=IT_STRUCTURED_STAGING_SCHEMA_VERSION; literals=1; artifacts=batches.jsonl; checkpoints.jsonl; final_checkpoint.json; manifest.json; records.jsonl; summary.json

### 8. Error handling
- raises: ItStagingRuntimeError(f'staging output already exists: {output_dir}'); ItStagingRuntimeError(f'staging output path is not a directory: {output_dir}'); ItStagingRuntimeError('staging output escaped the requested staging directory'); ItStagingRuntimeError(f'IT staging payload is not JSON-serializable: {exc}'); ItStagingRuntimeError(f'IT staging payload is not JSON-serializable: {exc}'); ItStagingRuntimeError(f'staging output already exists: {path}'); ItStagingRuntimeError(f'staging output path cannot be resolved: {exc}')
- except handlers: TypeError; TypeError; FileExistsError; OSError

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
- file: `packages/it-stream/src/it_stream/staging.py`
- symbols: ItStagingArtifactRefV1; ItStagingManifestV1; ItStagingSummaryV1; ItStagingResultV1; ItStagingRuntimeError; _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _safe_mkdir; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref; _records_from_batches; _checkpoints_from_result; _final_cursor; build_it_staging_ref_v1; build_it_staging_summary_v1; build_it_staging_manifest_v1; write_it_read_result_staging_v1; IT_STRUCTURED_STAGING_SCHEMA_VERSION; _ARTIFACT_FILENAMES


## `packages/it-stream/src/it_stream/structured_flow_boundary.py`

### 1. Path
`packages/it-stream/src/it_stream/structured_flow_boundary.py`

### 2. Current factual role
Declarative boundary/support classification registry; not a behavior implementation.

### 3. Defined symbols
- classes: StructuredFlowBoundarySurface
- functions: list_structured_flow_boundary_surfaces; get_structured_flow_boundary_surface; require_structured_flow_boundary_surface; surfaces_requiring_structured_flow_phase; surfaces_local_operator_supported; surfaces_diagnostics_or_staging_only; surfaces_not_supported_without_phase
- constants: _SURFACES; _SURFACE_BY_ID
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=StructuredFlowBoundarySurface; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; typing import Final,Literal
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: list_structured_flow_boundary_surfaces; get_structured_flow_boundary_surface; require_structured_flow_boundary_surface; surfaces_requiring_structured_flow_phase; surfaces_local_operator_supported; surfaces_diagnostics_or_staging_only; surfaces_not_supported_without_phase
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
- contracts produced/returned: StructuredFlowBoundarySurface
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: KeyError(f'unknown it-stream structured flow boundary surface: {surface_id}')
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
- file: `packages/it-stream/src/it_stream/structured_flow_boundary.py`
- symbols: StructuredFlowBoundarySurface; list_structured_flow_boundary_surfaces; get_structured_flow_boundary_surface; require_structured_flow_boundary_surface; surfaces_requiring_structured_flow_phase; surfaces_local_operator_supported; surfaces_diagnostics_or_staging_only; surfaces_not_supported_without_phase; _SURFACES; _SURFACE_BY_ID


## `packages/it-stream/src/it_stream/structured_read_contracts.py`

### 1. Path
`packages/it-stream/src/it_stream/structured_read_contracts.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ItRecordEnvelopeV1; ItStateCheckpointV1; ItReadRequestV1; ItReadBatchV1; ItReadResultV1
- functions: _canonical_json_text; _sha256_text; _require_schema_version; _reject_unknown_keys; _require_str; _optional_str; _validate_path_safe_id; _validate_optional_path_safe_ref; _contains_secret_like_data; _optional_metadata; _require_mapping; _optional_clean_mapping; _require_int; _optional_int; _require_bool; _require_mapping_sequence; _validate_warning_list; _validate_error_list; validate_it_record_envelope_v1; validate_it_state_checkpoint_v1; validate_it_read_request_v1; validate_it_read_batch_v1; validate_it_read_result_v1; canonical_it_record_envelope_json_v1; canonical_it_state_checkpoint_json_v1; canonical_it_read_request_json_v1; canonical_it_read_batch_json_v1; canonical_it_read_result_json_v1; sha256_it_record_envelope_v1; sha256_it_state_checkpoint_v1; sha256_it_read_request_v1; sha256_it_read_batch_v1; sha256_it_read_result_v1
- constants: IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION; _OPERATIONS; _STATUSES; _CHECKPOINT_KINDS; _SYNC_MODES; _ID_RE; _SHA256_RE; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS; _CREDENTIAL_DATA_KEYS; _RECORD_KEYS; _CHECKPOINT_KEYS; _REQUEST_KEYS; _BATCH_KEYS; _RESULT_KEYS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=ItRecordEnvelopeV1; ItStateCheckpointV1; ItReadRequestV1; ItReadBatchV1; ItReadResultV1

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; re; typing import Any,Literal,NotRequired,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: validate_it_record_envelope_v1; validate_it_state_checkpoint_v1; validate_it_read_request_v1; validate_it_read_batch_v1; validate_it_read_result_v1; canonical_it_record_envelope_json_v1; canonical_it_state_checkpoint_json_v1; canonical_it_read_request_json_v1; canonical_it_read_batch_json_v1; canonical_it_read_result_json_v1; sha256_it_record_envelope_v1; sha256_it_state_checkpoint_v1; sha256_it_read_request_v1; sha256_it_read_batch_v1; sha256_it_read_result_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _require_schema_version; _reject_unknown_keys; _require_str; _optional_str; _validate_path_safe_id; _validate_optional_path_safe_ref; _contains_secret_like_data; _optional_metadata; _require_mapping; _optional_clean_mapping; _require_int; _optional_int; _require_bool; _require_mapping_sequence; _validate_warning_list; _validate_error_list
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
- contracts produced/returned: ItRecordEnvelopeV1; ItStateCheckpointV1; ItReadRequestV1; ItReadBatchV1; ItReadResultV1; ItRecordEnvelopeV1; ItStateCheckpointV1; ItReadRequestV1; ItReadBatchV1; ItReadResultV1; validate_it_record_envelope_v1; validate_it_state_checkpoint_v1; validate_it_read_request_v1; validate_it_read_batch_v1; validate_it_read_result_v1
- JSON/artifact/schema shapes observed: schema_versions=IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION; literals=1; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'{field_name} schema_version must be 1'); ValueError(f'{field_name} contains unknown keys: {sorted(unknown)}'); ValueError(f'{key} must be a non-empty string'); ValueError(f'{key} must be a non-empty string when present'); ValueError(f'{field_name} must be path-safe'); ValueError(f'{key} must be an object when present'); ValueError(f'{key} must not contain secret-like data'); ValueError(f'{key} must be an object'); ValueError(f'{key} must be an object when present'); ValueError(f'{key} must not contain secret-like data'); ValueError(f'{key} must be an integer'); ValueError(f'{key} must be an integer when present'); ValueError(f'{key} must be a boolean'); ValueError(f'{field_name} must be a list'); ValueError('warnings must be a list when present'); ValueError('errors must be a list when present'); ValueError(f'data contains credential-like top-level keys: {sorted(credential_keys)}'); ValueError('checkpoint_kind must be supported'); ValueError('state must not contain secret-like data'); ValueError('record_count must be >= 0'); ValueError('sync_mode must be full_refresh or incremental'); ValueError('request must be an object'); ValueError('request.stream_id must match batch stream_id'); ValueError('request must be an object'); ValueError('status must be supported'); ValueError('successful read result requires batches or final_checkpoint'); ValueError('failed read result requires errors'); TypeError(f'IT structured read payload is not JSON-serializable: {exc}'); ValueError(f'{field_name} entries must be objects'); ValueError('warnings entries must be strings'); +11 more
- except handlers: TypeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _optional_str; _validate_optional_path_safe_ref; _optional_metadata; _optional_clean_mapping; _optional_int

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/structured_read_contracts.py`
- symbols: ItRecordEnvelopeV1; ItStateCheckpointV1; ItReadRequestV1; ItReadBatchV1; ItReadResultV1; _canonical_json_text; _sha256_text; _require_schema_version; _reject_unknown_keys; _require_str; _optional_str; _validate_path_safe_id; _validate_optional_path_safe_ref; _contains_secret_like_data; _optional_metadata; _require_mapping; _optional_clean_mapping; _require_int; _optional_int; _require_bool; _require_mapping_sequence; _validate_warning_list; _validate_error_list; validate_it_record_envelope_v1; validate_it_state_checkpoint_v1; validate_it_read_request_v1; validate_it_read_batch_v1; validate_it_read_result_v1; canonical_it_record_envelope_json_v1; canonical_it_state_checkpoint_json_v1; canonical_it_read_request_json_v1; canonical_it_read_batch_json_v1; canonical_it_read_result_json_v1; sha256_it_record_envelope_v1; sha256_it_state_checkpoint_v1; sha256_it_read_request_v1; sha256_it_read_batch_v1; sha256_it_read_result_v1; IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION; _OPERATIONS; _STATUSES; _CHECKPOINT_KINDS; _SYNC_MODES; _ID_RE; _SHA256_RE; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS; _CREDENTIAL_DATA_KEYS; _RECORD_KEYS; _CHECKPOINT_KEYS; _REQUEST_KEYS; _BATCH_KEYS; _RESULT_KEYS


## `packages/it-stream/src/it_stream/structured_read_fixtures.py`

### 1. Path
`packages/it-stream/src/it_stream/structured_read_fixtures.py`

### 2. Current factual role
Fixture/support data helpers; not production runtime behavior by itself.

### 3. Defined symbols
- classes: None observed from source.
- functions: valid_it_record_envelope_fixture_v1; valid_it_state_checkpoint_fixture_v1; valid_it_read_request_fixture_v1; valid_it_read_batch_fixture_v1; valid_it_read_result_fixture_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: it_stream.structured_read_contracts import IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,ItReadBatchV1,ItReadRequestV1,ItReadResultV1,ItRecordEnvelopeV1,ItStateCheckpointV1,validate_it_read_batch_v1,validate_it_read_request_v1,validate_it_read_result_v1,validate_it_record_envelope_v1,validate_it_state_checkpoint_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: valid_it_record_envelope_fixture_v1; valid_it_state_checkpoint_fixture_v1; valid_it_read_request_fixture_v1; valid_it_read_batch_fixture_v1; valid_it_read_result_fixture_v1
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
- contracts imported: it_stream.structured_read_contracts import IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,ItReadBatchV1,ItReadRequestV1,ItReadResultV1,ItRecordEnvelopeV1,ItStateCheckpointV1,validate_it_read_batch_v1,validate_it_read_request_v1,validate_it_read_result_v1,validate_it_record_envelope_v1,validate_it_state_checkpoint_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: profile

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/structured_read_fixtures.py`
- symbols: valid_it_record_envelope_fixture_v1; valid_it_state_checkpoint_fixture_v1; valid_it_read_request_fixture_v1; valid_it_read_batch_fixture_v1; valid_it_read_result_fixture_v1


## `packages/it-stream/src/it_stream/structured_sync_contracts.py`

### 1. Path
`packages/it-stream/src/it_stream/structured_sync_contracts.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ItStreamFieldV1; ItStreamSchemaV1; ItStreamV1; ItCatalogV1; ItDiscoverRequestV1; ItDiscoverResultV1
- functions: _canonical_json_text; _sha256_text; _require_schema_version; _reject_unknown_keys; _require_str; _optional_str; _require_bool; _validate_path_safe_id; _contains_secret_like_data; _optional_metadata; _optional_object; _optional_str_list; _require_mapping_sequence; _require_str_sequence; _validate_unique; validate_it_stream_field_v1; validate_it_stream_schema_v1; _validate_field_refs; validate_it_stream_v1; validate_it_catalog_v1; validate_it_discover_request_v1; _validate_error_list; _validate_warning_list; validate_it_discover_result_v1; canonical_it_stream_schema_json_v1; canonical_it_stream_json_v1; canonical_it_catalog_json_v1; canonical_it_discover_result_json_v1; sha256_it_stream_schema_v1; sha256_it_catalog_v1; sha256_it_discover_result_v1
- constants: IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION; _FIELD_TYPES; _SYNC_MODES; _CURSOR_KINDS; _DISCOVER_STATUSES; _ID_RE; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS; _FIELD_KEYS; _SCHEMA_KEYS; _STREAM_KEYS; _CATALOG_KEYS; _REQUEST_KEYS; _RESULT_KEYS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=ItStreamFieldV1; ItStreamSchemaV1; ItStreamV1; ItCatalogV1; ItDiscoverRequestV1; ItDiscoverResultV1

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; json; re; typing import Any,Literal,NotRequired,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: validate_it_stream_field_v1; validate_it_stream_schema_v1; validate_it_stream_v1; validate_it_catalog_v1; validate_it_discover_request_v1; validate_it_discover_result_v1; canonical_it_stream_schema_json_v1; canonical_it_stream_json_v1; canonical_it_catalog_json_v1; canonical_it_discover_result_json_v1; sha256_it_stream_schema_v1; sha256_it_catalog_v1; sha256_it_discover_result_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _require_schema_version; _reject_unknown_keys; _require_str; _optional_str; _require_bool; _validate_path_safe_id; _contains_secret_like_data; _optional_metadata; _optional_object; _optional_str_list; _require_mapping_sequence; _require_str_sequence; _validate_unique; _validate_field_refs; _validate_error_list; _validate_warning_list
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
- contracts produced/returned: ItStreamFieldV1; ItStreamSchemaV1; ItStreamV1; ItCatalogV1; ItDiscoverRequestV1; ItDiscoverResultV1; ItStreamFieldV1; ItStreamSchemaV1; ItStreamV1; ItCatalogV1; ItDiscoverRequestV1; ItDiscoverResultV1; validate_it_stream_field_v1; validate_it_stream_schema_v1; validate_it_stream_v1; validate_it_catalog_v1; validate_it_discover_request_v1; validate_it_discover_result_v1
- JSON/artifact/schema shapes observed: schema_versions=IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION; literals=1; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'{field_name} schema_version must be 1'); ValueError(f'{field_name} contains unknown keys: {sorted(unknown)}'); ValueError(f'{key} must be a non-empty string'); ValueError(f'{key} must be a non-empty string when present'); ValueError(f'{key} must be a boolean'); ValueError(f'{field_name} must be path-safe'); ValueError(f'{key} must be an object when present'); ValueError(f'{key} must not contain secret-like data'); ValueError(f'{key} must be an object when present'); ValueError(f'{key} must not contain secret-like data'); ValueError(f'{key} must be a list when present'); ValueError(f'{field_name} must be a list'); ValueError(f'{field_name} must be a list'); ValueError(f'{field_name} must not be empty'); ValueError(f'{field_name} entries must be unique'); ValueError('field type must be supported'); ValueError('fields must not be empty'); ValueError('schema must be an object'); ValueError('cursor_kind must be supported'); ValueError('incremental streams with cursor_kind require cursor_field'); ValueError('errors must be a list when present'); ValueError('warnings must be a list when present'); ValueError('request must be an object'); ValueError('status must be supported'); ValueError('successful discover result requires catalog'); ValueError('failed discover result requires errors'); TypeError(f'IT structured sync payload is not JSON-serializable: {exc}'); ValueError(f'{key} entries must be non-empty strings'); ValueError(f'{field_name} entries must be objects'); ValueError(f'{field_name} entries must be non-empty strings'); +6 more
- except handlers: TypeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _optional_str; _optional_metadata; _optional_object; _optional_str_list

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/structured_sync_contracts.py`
- symbols: ItStreamFieldV1; ItStreamSchemaV1; ItStreamV1; ItCatalogV1; ItDiscoverRequestV1; ItDiscoverResultV1; _canonical_json_text; _sha256_text; _require_schema_version; _reject_unknown_keys; _require_str; _optional_str; _require_bool; _validate_path_safe_id; _contains_secret_like_data; _optional_metadata; _optional_object; _optional_str_list; _require_mapping_sequence; _require_str_sequence; _validate_unique; validate_it_stream_field_v1; validate_it_stream_schema_v1; _validate_field_refs; validate_it_stream_v1; validate_it_catalog_v1; validate_it_discover_request_v1; _validate_error_list; _validate_warning_list; validate_it_discover_result_v1; canonical_it_stream_schema_json_v1; canonical_it_stream_json_v1; canonical_it_catalog_json_v1; canonical_it_discover_result_json_v1; sha256_it_stream_schema_v1; sha256_it_catalog_v1; sha256_it_discover_result_v1; IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION; _FIELD_TYPES; _SYNC_MODES; _CURSOR_KINDS; _DISCOVER_STATUSES; _ID_RE; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS; _FIELD_KEYS; _SCHEMA_KEYS; _STREAM_KEYS; _CATALOG_KEYS; _REQUEST_KEYS; _RESULT_KEYS


## `packages/it-stream/src/it_stream/structured_sync_fixtures.py`

### 1. Path
`packages/it-stream/src/it_stream/structured_sync_fixtures.py`

### 2. Current factual role
Fixture/support data helpers; not production runtime behavior by itself.

### 3. Defined symbols
- classes: None observed from source.
- functions: valid_it_stream_schema_fixture_v1; valid_it_stream_fixture_v1; valid_it_catalog_fixture_v1; valid_it_discover_request_fixture_v1; valid_it_discover_result_fixture_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: it_stream.structured_sync_contracts import IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,ItCatalogV1,ItDiscoverRequestV1,ItDiscoverResultV1,ItStreamSchemaV1,ItStreamV1,validate_it_catalog_v1,validate_it_discover_request_v1,validate_it_discover_result_v1,validate_it_stream_schema_v1,validate_it_stream_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: valid_it_stream_schema_fixture_v1; valid_it_stream_fixture_v1; valid_it_catalog_fixture_v1; valid_it_discover_request_fixture_v1; valid_it_discover_result_fixture_v1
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
- contracts imported: it_stream.structured_sync_contracts import IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,ItCatalogV1,ItDiscoverRequestV1,ItDiscoverResultV1,ItStreamSchemaV1,ItStreamV1,validate_it_catalog_v1,validate_it_discover_request_v1,validate_it_discover_result_v1,validate_it_stream_schema_v1,validate_it_stream_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: profile

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/structured_sync_fixtures.py`
- symbols: valid_it_stream_schema_fixture_v1; valid_it_stream_fixture_v1; valid_it_catalog_fixture_v1; valid_it_discover_request_fixture_v1; valid_it_discover_result_fixture_v1


## `packages/it-stream/src/it_stream/sync_runtime.py`

### 1. Path
`packages/it-stream/src/it_stream/sync_runtime.py`

### 2. Current factual role
IT structured read/sync result builder and cursor/checkpoint runtime.

### 3. Defined symbols
- classes: ItSyncRuntimeError; ItSyncCursorV1; ItSyncPlanV1; ItSyncRuntimeSummaryV1
- functions: _canonical_json_text; _sha256_payload; _stable_ref; _validate_non_empty_ref; _validate_optional_ref; _validate_batch_size; _copy_record_data; _string_cursor; _cursor_for_record; _primary_key_values; _record_id_for_record; _operation_for_record; build_it_read_request_v1; build_it_record_envelope_v1; build_it_state_checkpoint_v1; build_it_read_batch_v1; build_it_read_result_v1; _filter_records_for_sync; build_it_sync_batches_v1; run_it_sync_from_process_result_v1
- constants: _SUPPORTED_OPERATIONS; _DEFAULT_BATCH_SIZE
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ItSyncCursorV1; ItSyncPlanV1; ItSyncRuntimeSummaryV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; dataclasses import dataclass; hashlib; json; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream.service import ItProcessResultV1,ItRecordV1; it_stream.structured_read_contracts import IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,ItReadBatchV1,ItReadRequestV1,ItReadResultV1,ItRecordEnvelopeV1,ItRecordOperationV1,ItStateCheckpointV1,validate_it_read_batch_v1,validate_it_read_request_v1,validate_it_read_result_v1,validate_it_record_envelope_v1,validate_it_state_checkpoint_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_it_read_request_v1; build_it_record_envelope_v1; build_it_state_checkpoint_v1; build_it_read_batch_v1; build_it_read_result_v1; build_it_sync_batches_v1; run_it_sync_from_process_result_v1
- internal entrypoints: _canonical_json_text; _sha256_payload; _stable_ref; _validate_non_empty_ref; _validate_optional_ref; _validate_batch_size; _copy_record_data; _string_cursor; _cursor_for_record; _primary_key_values; _record_id_for_record; _operation_for_record; _filter_records_for_sync
- CLI/runtime entrypoints if any: run_it_sync_from_process_result_v1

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
- contracts imported: it_stream.structured_read_contracts import IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,ItReadBatchV1,ItReadRequestV1,ItReadResultV1,ItRecordEnvelopeV1,ItRecordOperationV1,ItStateCheckpointV1,validate_it_read_batch_v1,validate_it_read_request_v1,validate_it_read_result_v1,validate_it_record_envelope_v1,validate_it_state_checkpoint_v1
- contracts produced/returned: ItSyncCursorV1; ItSyncPlanV1; ItSyncRuntimeSummaryV1; ItSyncCursorV1; ItSyncPlanV1; ItSyncRuntimeSummaryV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ItSyncRuntimeError('cursor value must be a string or number'); ItSyncRuntimeError(f'{field_name} must be non-empty'); ItSyncRuntimeError('batch_size must be an int > 0'); ItSyncRuntimeError('record_count must be an int >= 0'); ItSyncRuntimeError('batch_index must be an int >= 0'); ItSyncRuntimeError('sync_mode must be full_refresh or incremental'); ItSyncRuntimeError('previous_cursor must be non-empty when present'); ItSyncRuntimeError('cursor_field must be non-empty when present'); ItSyncRuntimeError(f'IT sync payload is not JSON-serializable: {exc}'); ItSyncRuntimeError('cursor value must be non-empty'); ItSyncRuntimeError('limit must be an int > 0 when present'); ItSyncRuntimeError('incremental sync with previous_cursor requires every included record to have a comparable cursor')
- except handlers: TypeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _validate_optional_ref

### 10. Current support status
runtime_component_observed, local_operator_supported, production_not_supported_from_source

### 11. What source proves
Source proves local IT read-result construction, cursor checkpointing, incremental filtering, and batch construction functions.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/sync_runtime.py`
- symbols: ItSyncRuntimeError; ItSyncCursorV1; ItSyncPlanV1; ItSyncRuntimeSummaryV1; _canonical_json_text; _sha256_payload; _stable_ref; _validate_non_empty_ref; _validate_optional_ref; _validate_batch_size; _copy_record_data; _string_cursor; _cursor_for_record; _primary_key_values; _record_id_for_record; _operation_for_record; build_it_read_request_v1; build_it_record_envelope_v1; build_it_state_checkpoint_v1; build_it_read_batch_v1; build_it_read_result_v1; _filter_records_for_sync; build_it_sync_batches_v1; run_it_sync_from_process_result_v1; _SUPPORTED_OPERATIONS; _DEFAULT_BATCH_SIZE


## `packages/it-stream/src/it_stream/vector_handoff.py`

### 1. Path
`packages/it-stream/src/it_stream/vector_handoff.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ItVectorHandoffPlanV1; ItVectorHandoffItemV1; ItVectorHandoffSummaryV1; ItVectorHandoffResultV1; ItVectorHandoffArtifactRefV1; ItVectorHandoffArtifactResultV1; ItVectorHandoffRuntimeError
- functions: _join_key; _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _stable_ref; _validate_ref; _contains_forbidden_metadata; _validate_metadata; _validate_chunk; _validate_projection_result; _chunks_from_projection; build_it_vector_handoff_ref_v1; build_it_vector_handoff_plan_v1; build_it_vector_handoff_item_v1; build_it_vector_handoff_result_v1; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref; write_it_vector_handoff_artifacts_v1
- constants: IT_VECTOR_HANDOFF_SCHEMA_VERSION; _ARTIFACT_FILENAMES; _SECRET_KEY_MARKERS; _FORBIDDEN_METADATA_KEYS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=ItVectorHandoffPlanV1; ItVectorHandoffItemV1; ItVectorHandoffSummaryV1; ItVectorHandoffResultV1; ItVectorHandoffArtifactRefV1; ItVectorHandoffArtifactResultV1

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; pathlib import Path; typing import Literal,NotRequired,TypedDict,cast
- third-party imports: None observed from source.
- cross-package imports: it_stream.projection import ItProjectedChunkV1,ItProjectionResultV1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_it_vector_handoff_ref_v1; build_it_vector_handoff_plan_v1; build_it_vector_handoff_item_v1; build_it_vector_handoff_result_v1; write_it_vector_handoff_artifacts_v1
- internal entrypoints: _join_key; _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _stable_ref; _validate_ref; _contains_forbidden_metadata; _validate_metadata; _validate_chunk; _validate_projection_result; _chunks_from_projection; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref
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
- artifacts observed: handoff_items.jsonl; handoff_manifest.json; handoff_summary.json
- false-positive patterns removed: lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: ItVectorHandoffPlanV1; ItVectorHandoffItemV1; ItVectorHandoffSummaryV1; ItVectorHandoffResultV1; ItVectorHandoffArtifactRefV1; ItVectorHandoffArtifactResultV1; ItVectorHandoffPlanV1; ItVectorHandoffItemV1; ItVectorHandoffSummaryV1; ItVectorHandoffResultV1; ItVectorHandoffArtifactRefV1; ItVectorHandoffArtifactResultV1
- JSON/artifact/schema shapes observed: schema_versions=IT_VECTOR_HANDOFF_SCHEMA_VERSION; literals=1; artifacts=handoff_items.jsonl; handoff_manifest.json; handoff_summary.json

### 8. Error handling
- raises: ItVectorHandoffRuntimeError(f'{field_name} must be non-empty'); ItVectorHandoffRuntimeError('handoff metadata contains forbidden boundary data'); ItVectorHandoffRuntimeError(f'projection chunk missing keys: {sorted(missing)}'); ItVectorHandoffRuntimeError('projection chunk text must be a string'); ItVectorHandoffRuntimeError('projection chunk text must be non-empty'); ItVectorHandoffRuntimeError('projection chunk index must be an int >= 0'); ItVectorHandoffRuntimeError('projection chunk metadata must be a mapping'); ItVectorHandoffRuntimeError('projection result must be a mapping'); ItVectorHandoffRuntimeError(f'projection result missing keys: {sorted(missing)}'); ItVectorHandoffRuntimeError('projection_ref must be non-empty'); ItVectorHandoffRuntimeError('projection chunks must be a list'); ItVectorHandoffRuntimeError('gate_status must be ready or blocked'); ItVectorHandoffRuntimeError('plan projection_ref must match projection result'); ItVectorHandoffRuntimeError(f'handoff output already exists: {output_dir}'); ItVectorHandoffRuntimeError(f'handoff output path is not a directory: {output_dir}'); ItVectorHandoffRuntimeError('handoff output escaped the requested directory'); ItVectorHandoffRuntimeError(f'IT handoff payload is not JSON-serializable: {exc}'); ItVectorHandoffRuntimeError(f'IT handoff payload is not JSON-serializable: {exc}'); ItVectorHandoffRuntimeError(f'projection chunk {key} must be non-empty'); ItVectorHandoffRuntimeError('projection chunk entries must be mappings'); ItVectorHandoffRuntimeError(f'handoff output path cannot be resolved: {exc}')
- except handlers: TypeError; TypeError; OSError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: handoff_profile_ref; handoff_profile_ref; handoff_profile_ref

### 10. Current support status
diagnostics_only, vector_runtime_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/it-stream/src/it_stream/vector_handoff.py`
- symbols: ItVectorHandoffPlanV1; ItVectorHandoffItemV1; ItVectorHandoffSummaryV1; ItVectorHandoffResultV1; ItVectorHandoffArtifactRefV1; ItVectorHandoffArtifactResultV1; ItVectorHandoffRuntimeError; _join_key; _canonical_json_text; _pretty_json_text; _sha256_text; _sha256_bytes; _stable_ref; _validate_ref; _contains_forbidden_metadata; _validate_metadata; _validate_chunk; _validate_projection_result; _chunks_from_projection; build_it_vector_handoff_ref_v1; build_it_vector_handoff_plan_v1; build_it_vector_handoff_item_v1; build_it_vector_handoff_result_v1; _ensure_output_dir; _write_text; _jsonl_text; _artifact_ref; write_it_vector_handoff_artifacts_v1; IT_VECTOR_HANDOFF_SCHEMA_VERSION; _ARTIFACT_FILENAMES; _SECRET_KEY_MARKERS; _FORBIDDEN_METADATA_KEYS
