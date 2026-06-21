# UNS Stream File Ledger

All tracked non-test source files under `packages/uns-stream/src/uns_stream` except `partition/`. Source files are treated as evidence; existing docs are not used as truth.

Ledgered files: 49

## `packages/uns-stream/src/uns_stream/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/__init__.py`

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
- cross-package imports: uns_stream.ingest_adapter import accepted_partition_profiles_for_ingest,build_http_uns_api_backend_for_ingest,default_local_file_partition_config_for_ingest,normalize_uns_input_identity_sha_for_ingest,process_uns_file_for_ingest,run_safe_local_file_partition_for_ingest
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
- config-like symbols/strings: accepted_partition_profiles_for_ingest; default_local_file_partition_config_for_ingest

### 10. Current support status
package_entrypoint, adapter_or_facade_observed

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/__init__.py`
- symbols: hello


## `packages/uns-stream/src/uns_stream/_internal/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/__init__.py`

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
- file: `packages/uns-stream/src/uns_stream/_internal/__init__.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/_internal/artifacts.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/artifacts.py`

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
- cross-package imports: zephyr_core import PartitionResult; zephyr_core.contracts.v1.run_meta import RunMetaV1
- private/internal imports: None observed from source.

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
- false-positive patterns removed: None.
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
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/_internal/artifacts.py`
- symbols: _write_text; _write_json; dump_partition_artifacts


## `packages/uns-stream/src/uns_stream/_internal/enhanced_partition.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/enhanced_partition.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: PartitionOptionKind; ResolvedPartitionOptions; PartitionOptionSpec
- functions: _new_object_dict; direct_known_partition_fields; supported_partition_profiles; accepted_partition_profiles; _coerce_profile; _normalize_str_list; _normalize_extra_partition_kwargs; _coerce_int_option; validate_unknown_partition_kwargs; build_explicit_partition_kwargs; resolve_partition_options
- constants: _UNSET; UNSET_PARTITION_OPTION; _DIRECT_KNOWN_FIELDS; _PROFILE_SPECS; _PROFILE_NAMES; _PROFILE_ALIASES
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ResolvedPartitionOptions; PartitionOptionSpec; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass,field; enum import Enum; typing import Any,Final,Literal,Mapping,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream._internal.ocr_agents import OCR_AGENT_PADDLE_QNAME,resolve_ocr_agent_alias; zephyr_core import ErrorCode,PartitionStrategy,ZephyrError
- private/internal imports: uns_stream._internal.ocr_agents import OCR_AGENT_PADDLE_QNAME,resolve_ocr_agent_alias

### 5. Entry points
- public entrypoints: direct_known_partition_fields; supported_partition_profiles; accepted_partition_profiles; validate_unknown_partition_kwargs; build_explicit_partition_kwargs; resolve_partition_options
- internal entrypoints: _new_object_dict; _coerce_profile; _normalize_str_list; _normalize_extra_partition_kwargs; _coerce_int_option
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
- contracts imported: zephyr_core import ErrorCode,PartitionStrategy,ZephyrError
- contracts produced/returned: ResolvedPartitionOptions; PartitionOptionSpec; validate_unknown_partition_kwargs
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f'Unsupported partition profile: {profile_name}', details={'retryable': False, 'profile': profile_name, 'supported_profiles': list(_PROFILE_SPECS.keys()) + sorted(_PROFILE_ALIASES)}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f'{field_name} must be an integer', details={'retryable': False, 'field': field_name}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message='Unknown partition kwargs are not accepted directly; use explicit fields or extra_partition_kwargs', details={'retryable': False, 'unknown_partition_kwargs': unknown_keys, 'direct_known_fields': sorted(_DIRECT_KNOWN_FIELDS)}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f'{field_name} must be list[str]', details={'retryable': False, 'field': field_name}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f'{field_name} must be an integer', details={'retryable': False, 'field': field_name}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f'{field_name} must be list[str]', details={'retryable': False, 'field': field_name}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f"extra_partition_kwargs cannot shadow known field '{key}'", details={'retryable': False, 'field': key, 'kind': PartitionOptionKind.EXTRA.value}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message='infer_table_structure and pdf_infer_table_structure conflict; provide only one value or keep them equal', details={'retryable': False, 'infer_table_structure': local_infer, 'pdf_infer_table_structure': pdf_infer}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message='ocr_agent must be a string alias or qualified name', details={'retryable': False, 'field': 'ocr_agent'}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message='table_ocr_agent must be a string alias or qualified name', details={'retryable': False, 'field': 'table_ocr_agent'}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f'{field_name} must be an integer', details={'retryable': False, 'field': field_name})
- except handlers: ValueError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: PartitionOptionKind; ResolvedPartitionOptions; PartitionOptionSpec; supported_partition_profiles; accepted_partition_profiles; _coerce_profile; _coerce_int_option; resolve_partition_options; profile; profile; Unsupported partition profile: ; profile; supported_profiles

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/_internal/enhanced_partition.py`
- symbols: PartitionOptionKind; ResolvedPartitionOptions; PartitionOptionSpec; _new_object_dict; direct_known_partition_fields; supported_partition_profiles; accepted_partition_profiles; _coerce_profile; _normalize_str_list; _normalize_extra_partition_kwargs; _coerce_int_option; validate_unknown_partition_kwargs; build_explicit_partition_kwargs; resolve_partition_options; _UNSET; UNSET_PARTITION_OPTION; _DIRECT_KNOWN_FIELDS; _PROFILE_SPECS; _PROFILE_NAMES; _PROFILE_ALIASES


## `packages/uns-stream/src/uns_stream/_internal/errors.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/errors.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: missing_extra
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: missing_extra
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
- contracts imported: zephyr_core import ErrorCode,ZephyrError
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: Missing optional dependency extra '

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/_internal/errors.py`
- symbols: missing_extra


## `packages/uns-stream/src/uns_stream/_internal/image_preflight.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/image_preflight.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: ImageProbe; PreparedImageInput
- functions: image_preflight_warning_kind; probe_image; image_extraction_enabled; needs_image_preflight; _build_preflight_warning; prepared_image_input
- constants: _PREFLIGHT_WARNING_KIND; _IMAGE_EXTRACTION_KEYS; _JPEG_UNSAFE_MODES
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=ImageProbe; PreparedImageInput; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; contextlib import contextmanager; dataclasses import dataclass; json; pathlib import Path; tempfile import TemporaryDirectory; typing import Iterator,Mapping
- third-party imports: PIL import Image,ImageOps
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: image_preflight_warning_kind; probe_image; image_extraction_enabled; needs_image_preflight; prepared_image_input
- internal entrypoints: _build_preflight_warning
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
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: ImageProbe; PreparedImageInput
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: Exception; Exception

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
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/_internal/image_preflight.py`
- symbols: ImageProbe; PreparedImageInput; image_preflight_warning_kind; probe_image; image_extraction_enabled; needs_image_preflight; _build_preflight_warning; prepared_image_input; _PREFLIGHT_WARNING_KIND; _IMAGE_EXTRACTION_KEYS; _JPEG_UNSAFE_MODES


## `packages/uns-stream/src/uns_stream/_internal/normalize.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/normalize.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: _MetadataCleaner; _UnstructuredCoords
- functions: normalize_unstructured_metadata
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any
- third-party imports: pydantic import BaseModel,ConfigDict,Field,ValidationError
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: normalize_unstructured_metadata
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
- except handlers: ValidationError; ValidationError; Exception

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
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/_internal/normalize.py`
- symbols: _MetadataCleaner; _UnstructuredCoords; normalize_unstructured_metadata


## `packages/uns-stream/src/uns_stream/_internal/ocr_agents.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/ocr_agents.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: resolve_ocr_agent_alias
- constants: OCR_AGENT_PADDLE_QNAME; OCR_AGENT_TESSERACT_QNAME; OCR_AGENT_ALIASES; _ACCEPTED_QNAME_PREFIX
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Final
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import ErrorCode,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: resolve_ocr_agent_alias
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
- raises: ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f'Unsupported OCR agent: {normalized}', details={'retryable': False, 'ocr_agent': normalized, 'supported_aliases': sorted(OCR_AGENT_ALIASES)}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message='OCR agent must be a non-empty alias or qualified name', details={'retryable': False, 'ocr_agent': value})
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
ocr_gated, vlm_not_current, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/_internal/ocr_agents.py`
- symbols: resolve_ocr_agent_alias; OCR_AGENT_PADDLE_QNAME; OCR_AGENT_TESSERACT_QNAME; OCR_AGENT_ALIASES; _ACCEPTED_QNAME_PREFIX


## `packages/uns-stream/src/uns_stream/_internal/paddleocr_languages.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/paddleocr_languages.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _language_tokens; normalize_languages_for_paddleocr
- constants: _SIMPLIFIED_CODES; _TRADITIONAL_CODES; _ENGLISH_CODES
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import cast
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: normalize_languages_for_paddleocr
- internal entrypoints: _language_tokens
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
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
ocr_gated, vlm_not_current, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/_internal/paddleocr_languages.py`
- symbols: _language_tokens; normalize_languages_for_paddleocr; _SIMPLIFIED_CODES; _TRADITIONAL_CODES; _ENGLISH_CODES


## `packages/uns-stream/src/uns_stream/_internal/paddleocr_runtime.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/paddleocr_runtime.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _languages_before_list; partition_call_uses_paddle_ocr; preload_torch_for_paddleocr; apply_paddle_language_normalization; format_traceback_tail; is_known_paddle_runtime_failure; build_tesseract_fallback_kwargs; ensure_paddleocr_base_dir
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; importlib import import_module; os; pathlib import Path; sys; traceback; typing import Mapping,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream._internal.ocr_agents import OCR_AGENT_PADDLE_QNAME,OCR_AGENT_TESSERACT_QNAME; uns_stream._internal.paddleocr_languages import normalize_languages_for_paddleocr
- private/internal imports: uns_stream._internal.ocr_agents import OCR_AGENT_PADDLE_QNAME,OCR_AGENT_TESSERACT_QNAME; uns_stream._internal.paddleocr_languages import normalize_languages_for_paddleocr

### 5. Entry points
- public entrypoints: partition_call_uses_paddle_ocr; preload_torch_for_paddleocr; apply_paddle_language_normalization; format_traceback_tail; is_known_paddle_runtime_failure; build_tesseract_fallback_kwargs; ensure_paddleocr_base_dir
- internal entrypoints: _languages_before_list
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: None confirmed.
- filesystem writes: confirmed_filesystem_write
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
- except handlers: Exception

### 9. Config/env inputs
- env vars: ZEPHYR_PADDLE_OCR_BASE_DIR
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
- file: `packages/uns-stream/src/uns_stream/_internal/paddleocr_runtime.py`
- symbols: _languages_before_list; partition_call_uses_paddle_ocr; preload_torch_for_paddleocr; apply_paddle_language_normalization; format_traceback_tail; is_known_paddle_runtime_failure; build_tesseract_fallback_kwargs; ensure_paddleocr_base_dir


## `packages/uns-stream/src/uns_stream/_internal/retry_policy.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/retry_policy.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: is_retryable_exception
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; socket; typing import Any,cast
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
- file: `packages/uns-stream/src/uns_stream/_internal/retry_policy.py`
- symbols: is_retryable_exception


## `packages/uns-stream/src/uns_stream/_internal/serde.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/serde.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: to_zephyr_elements
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any,Iterable
- third-party imports: None observed from source.
- cross-package imports: uns_stream._internal.normalize import normalize_unstructured_metadata; zephyr_core import ZephyrElement
- private/internal imports: uns_stream._internal.normalize import normalize_unstructured_metadata

### 5. Entry points
- public entrypoints: to_zephyr_elements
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
- contracts imported: zephyr_core import ZephyrElement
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
- file: `packages/uns-stream/src/uns_stream/_internal/serde.py`
- symbols: to_zephyr_elements


## `packages/uns-stream/src/uns_stream/_internal/utils.py`

### 1. Path
`packages/uns-stream/src/uns_stream/_internal/utils.py`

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
- file: `packages/uns-stream/src/uns_stream/_internal/utils.py`
- symbols: sha256_file


## `packages/uns-stream/src/uns_stream/backends/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/backends/__init__.py`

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
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/backends/__init__.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/backends/base.py`

### 1. Path
`packages/uns-stream/src/uns_stream/backends/base.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: PartitionBackend
- functions: None observed from source.
- constants: None observed from source.
- protocols/dataclasses/models: protocols=PartitionBackend; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; typing import Any,Protocol
- third-party imports: None observed from source.
- cross-package imports: zephyr_core import PartitionStrategy,ZephyrElement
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
- contracts imported: zephyr_core import PartitionStrategy,ZephyrElement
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
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/backends/base.py`
- symbols: PartitionBackend


## `packages/uns-stream/src/uns_stream/backends/http_uns_api.py`

### 1. Path
`packages/uns-stream/src/uns_stream/backends/http_uns_api.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: HttpUnsApiBackend
- functions: _bool_str; _should_retry_status; _strategy_for_kind; _append_form_field; _element_dict_to_zephyr
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=HttpUnsApiBackend; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; pathlib import Path; typing import Any,cast
- third-party imports: httpx
- cross-package imports: uns_stream._internal.normalize import normalize_unstructured_metadata; zephyr_core import ErrorCode,PartitionStrategy,ZephyrElement,ZephyrError
- private/internal imports: uns_stream._internal.normalize import normalize_unstructured_metadata

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: _bool_str; _should_retry_status; _strategy_for_kind; _append_form_field; _element_dict_to_zephyr
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: None confirmed.
- network IO: confirmed_network_io: confirmed HTTP/client call
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: None confirmed.
- environment variables: None confirmed.
- artifacts observed: resp.json
- false-positive patterns removed: None.
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionStrategy,ZephyrElement,ZephyrError
- contracts produced/returned: HttpUnsApiBackend
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=resp.json

### 8. Error handling
- raises: ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message='uns-api partition failed', details={'status_code': resp.status_code, 'retryable': retryable, 'response_text': resp.text[:800]}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message='uns-api returned non-list JSON payload', details={'retryable': False, 'payload_type': type(payload).__name__})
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
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/backends/http_uns_api.py`
- symbols: HttpUnsApiBackend; _bool_str; _should_retry_status; _strategy_for_kind; _append_form_field; _element_dict_to_zephyr


## `packages/uns-stream/src/uns_stream/backends/local_unstructured.py`

### 1. Path
`packages/uns-stream/src/uns_stream/backends/local_unstructured.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: LocalUnstructuredBackend
- functions: _load_partition_fn
- constants: _EXTRA_BY_KIND
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; importlib.metadata import version; inspect; typing import Any,Callable
- third-party imports: unstructured import __version__
- cross-package imports: uns_stream._internal.errors import missing_extra; uns_stream._internal.ocr_agents import OCR_AGENT_PADDLE_QNAME,OCR_AGENT_TESSERACT_QNAME; uns_stream._internal.paddleocr_runtime import apply_paddle_language_normalization,build_tesseract_fallback_kwargs,ensure_paddleocr_base_dir,format_traceback_tail,is_known_paddle_runtime_failure,partition_call_uses_paddle_ocr,preload_torch_for_paddleocr; uns_stream._internal.serde import to_zephyr_elements; zephyr_core import ErrorCode,PartitionStrategy,ZephyrElement,ZephyrError
- private/internal imports: uns_stream._internal.errors import missing_extra; uns_stream._internal.ocr_agents import OCR_AGENT_PADDLE_QNAME,OCR_AGENT_TESSERACT_QNAME; uns_stream._internal.paddleocr_runtime import apply_paddle_language_normalization,build_tesseract_fallback_kwargs,ensure_paddleocr_base_dir,format_traceback_tail,is_known_paddle_runtime_failure,partition_call_uses_paddle_ocr,preload_torch_for_paddleocr; uns_stream._internal.serde import to_zephyr_elements

### 5. Entry points
- public entrypoints: None observed from source.
- internal entrypoints: _load_partition_fn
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
- contracts imported: zephyr_core import ErrorCode,PartitionStrategy,ZephyrElement,ZephyrError
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: missing_extra(extra=extra, detail=str(e)); ZephyrError(code=ErrorCode.UNS_UNSUPPORTED_TYPE, message=f"Unsupported kind '{kind}': missing {fn_name} in unstructured.partition.{kind}", details={'kind': kind, 'fn_name': fn_name}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message=f"Partition parameters {unsupported_keys!r} are not supported for kind '{kind}' by installed unstructured {self.version}", details={'retryable': False, 'kind': kind, 'unsupported_partition_kwargs': unsupported_keys, 'engine_version': self.version}); ZephyrError(code=ErrorCode.UNS_PARTITION_FAILED, message='PaddleOCR partition failed and Tesseract fallback also failed', details={'retryable': False, 'kind': kind, 'engine_version': self.version, 'paddle_original_error_type': type(exc).__name__, 'paddle_original_error_message': str(exc), 'paddle_traceback_tail': format_traceback_tail(exc), 'fallback_error_type': type(fallback_exc).__name__, 'fallback_error_message': str(fallback_exc), 'fallback_traceback_tail': format_traceback_tail(fallback_exc)})
- except handlers: ModuleNotFoundError; AttributeError; Exception; Exception; Exception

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
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/backends/local_unstructured.py`
- symbols: LocalUnstructuredBackend; _load_partition_fn; _EXTRA_BY_KIND


## `packages/uns-stream/src/uns_stream/chunking/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/chunking/__init__.py`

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
- cross-package imports: uns_stream.chunking.rule_based import build_chunk_id_v1,default_chunking_config_v1,read_chunk_manifest_v1,read_chunks_jsonl_v1,run_rule_based_chunker_v1,write_chunk_manifest_v1,write_chunks_jsonl_v1; uns_stream.chunking.strategy_registry import default_chunking_strategy_registry_v1,get_chunking_strategy_capability_v1,list_deferred_chunking_strategy_ids_v1,list_runtime_ready_chunking_strategy_ids_v1,resolve_runtime_chunking_strategy_v1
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
- config-like symbols/strings: default_chunking_config_v1

### 10. Current support status
package_entrypoint, adapter_or_facade_observed

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/chunking/__init__.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/chunking/rule_based.py`

### 1. Path
`packages/uns-stream/src/uns_stream/chunking/rule_based.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _canonical_json_text; _sha256_text; _sha256_path; _atomic_write_text; _require_mapping_list; _require_optional_mapping; _coerce_text; _coerce_optional_str; _coerce_optional_page_number; _normalize_element_type; _normalize_input_items; _normalize_units; _build_input_sha256; _config_sha256; _artifact_ref_for_path; default_chunking_config_v1; write_chunks_jsonl_v1; read_chunks_jsonl_v1; write_chunk_manifest_v1; read_chunk_manifest_v1; run_rule_based_chunker_v1
- constants: _SUPPORTED_INPUT_ARTIFACT_KINDS; _DEFAULT_TITLE_ELEMENT_TYPES
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream.chunking.rule_based_strategies import NormalizedInputUnit,build_chunk_id_v1,run_rule_based_strategy_v1; uns_stream.chunking.strategy_registry import resolve_runtime_chunking_strategy_v1; zephyr_core.contracts.v2.chunk_contracts import CHUNK_CONTRACT_SCHEMA_VERSION,ChunkingConfigV1,ChunkingResultV1,ChunkingStrategyV1,ChunkManifestV1,ChunkV1,validate_chunk_manifest_v1,validate_chunk_v1,validate_chunking_config_v1,validate_chunking_result_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunInputV1,ModuleRunOutputV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1,validate_module_run_context_v1,validate_module_run_input_v1,validate_module_run_output_v1,validate_module_run_receipt_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_chunking_config_v1; write_chunks_jsonl_v1; read_chunks_jsonl_v1; write_chunk_manifest_v1; read_chunk_manifest_v1; run_rule_based_chunker_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _sha256_path; _atomic_write_text; _require_mapping_list; _require_optional_mapping; _coerce_text; _coerce_optional_str; _coerce_optional_page_number; _normalize_element_type; _normalize_input_items; _normalize_units; _build_input_sha256; _config_sha256; _artifact_ref_for_path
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
- artifacts observed: chunk_manifest.json; chunks.jsonl
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.chunk_contracts import CHUNK_CONTRACT_SCHEMA_VERSION,ChunkingConfigV1,ChunkingResultV1,ChunkingStrategyV1,ChunkManifestV1,ChunkV1,validate_chunk_manifest_v1,validate_chunk_v1,validate_chunking_config_v1,validate_chunking_result_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunInputV1,ModuleRunOutputV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1,validate_module_run_context_v1,validate_module_run_input_v1,validate_module_run_output_v1,validate_module_run_receipt_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=chunk_manifest.json; chunks.jsonl

### 8. Error handling
- raises: TypeError('input_payload must be an object or list'); TypeError(f'{field_name} must be a list'); TypeError(f'{field_name} must be an object or null'); TypeError(f'{field_name} must be a string or null'); TypeError(f'{field_name} must be a string or null'); TypeError(f'{field_name} must be an integer or null'); ValueError(f'Unsupported input_artifact_kind for rule-based chunker: {input_artifact_kind}'); ValueError(f'Unsupported input payload shape for {input_artifact_kind}'); ValueError('Chunk manifest JSON must be an object'); ValueError(f'Chunk manifest referenced chunks file does not exist: {chunks_path}'); ValueError('Chunk manifest chunks_sha256 does not match chunks.jsonl'); ValueError('ModuleRunContextV1.module_id must be chunker for rule-based chunker'); ValueError(f'Rule-based chunking strategy is not executable: {reason}'); TypeError(f'Chunker payload is not JSON-serializable: {exc}'); TypeError(f'{field_name} entries must be objects'); ValueError(f'Unable to read chunks.jsonl: {target_path}'); ValueError(f'chunks.jsonl line {line_index} must be an object'); ValueError('chunks.jsonl chunk_index values must start at 0 and be contiguous'); ValueError('chunks.jsonl chunk_count does not match manifest'); ValueError('chunks.jsonl sha256 does not match manifest'); ValueError(f'Invalid JSON in chunk manifest: {target_path}'); ValueError(f'Unable to read chunk manifest: {target_path}'); ValueError(f'Invalid JSON in chunks.jsonl line {line_index}')
- except handlers: TypeError; OSError; json.JSONDecodeError; OSError; json.JSONDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _require_optional_mapping; _coerce_optional_str; _coerce_optional_page_number; _config_sha256; default_chunking_config_v1; default_chunking_config_v1; config_sha256

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/chunking/rule_based.py`
- symbols: _canonical_json_text; _sha256_text; _sha256_path; _atomic_write_text; _require_mapping_list; _require_optional_mapping; _coerce_text; _coerce_optional_str; _coerce_optional_page_number; _normalize_element_type; _normalize_input_items; _normalize_units; _build_input_sha256; _config_sha256; _artifact_ref_for_path; default_chunking_config_v1; write_chunks_jsonl_v1; read_chunks_jsonl_v1; write_chunk_manifest_v1; read_chunk_manifest_v1; run_rule_based_chunker_v1; _SUPPORTED_INPUT_ARTIFACT_KINDS; _DEFAULT_TITLE_ELEMENT_TYPES


## `packages/uns-stream/src/uns_stream/chunking/rule_based_strategies.py`

### 1. Path
`packages/uns-stream/src/uns_stream/chunking/rule_based_strategies.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: NormalizedInputUnit; _UnitSpan; RuleBasedStrategyResult
- functions: _canonical_json_text; _sha256_text; _join_units; _window_ranges; _ordered_unique_source_ids; _shared_page_number; _source_metadata; build_chunk_id_v1; _chunk_source_ref; _build_chunk_metadata; _build_chunks_from_units; _by_character_chunks; _by_page_chunks; _by_title_chunks; _page_manifest_metadata; run_rule_based_strategy_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=NormalizedInputUnit; _UnitSpan; RuleBasedStrategyResult; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections import defaultdict; collections.abc import Mapping,Sequence; dataclasses import dataclass; hashlib; json; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.chunk_contracts import CHUNK_CONTRACT_SCHEMA_VERSION,ChunkingConfigV1,ChunkingStrategyV1,ChunkSourceRefV1,ChunkV1,validate_chunk_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: build_chunk_id_v1; run_rule_based_strategy_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _join_units; _window_ranges; _ordered_unique_source_ids; _shared_page_number; _source_metadata; _chunk_source_ref; _build_chunk_metadata; _build_chunks_from_units; _by_character_chunks; _by_page_chunks; _by_title_chunks; _page_manifest_metadata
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
- contracts imported: zephyr_core.contracts.v2.chunk_contracts import CHUNK_CONTRACT_SCHEMA_VERSION,ChunkingConfigV1,ChunkingStrategyV1,ChunkSourceRefV1,ChunkV1,validate_chunk_v1
- contracts produced/returned: NormalizedInputUnit; _UnitSpan; RuleBasedStrategyResult
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(f'Unsupported rule-based chunking strategy: {strategy}'); TypeError(f'Chunker payload is not JSON-serializable: {exc}')
- except handlers: TypeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: config_sha256

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/chunking/rule_based_strategies.py`
- symbols: NormalizedInputUnit; _UnitSpan; RuleBasedStrategyResult; _canonical_json_text; _sha256_text; _join_units; _window_ranges; _ordered_unique_source_ids; _shared_page_number; _source_metadata; build_chunk_id_v1; _chunk_source_ref; _build_chunk_metadata; _build_chunks_from_units; _by_character_chunks; _by_page_chunks; _by_title_chunks; _page_manifest_metadata; run_rule_based_strategy_v1


## `packages/uns-stream/src/uns_stream/chunking/strategy_registry.py`

### 1. Path
`packages/uns-stream/src/uns_stream/chunking/strategy_registry.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _canonical_json_text; _deterministic_request_id; _capability; _placement; _entry; default_chunking_strategy_registry_v1; get_chunking_strategy_capability_v1; resolve_runtime_chunking_strategy_v1; list_runtime_ready_chunking_strategy_ids_v1; list_deferred_chunking_strategy_ids_v1
- constants: _COMMON_ALLOWED_AFTER; _COMMON_ALLOWED_BEFORE; _COMMON_FORBIDDEN_AFTER; _COMMON_INPUT_ARTIFACT_KINDS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; hashlib; json; typing import Any
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2 import CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,ChunkingStrategyCapabilityV1,ChunkingStrategyCategoryV1,ChunkingStrategyDependencyClassV1,ChunkingStrategyIdV1,ChunkingStrategyPlacementRuleV1,ChunkingStrategyReadinessV1,ChunkingStrategyRegistryEntryV1,ChunkingStrategyRegistryV1,ChunkingStrategyResolutionResultV1,ChunkingStrategyRiskLevelV1,ChunkingStrategyRuntimeOwnerV1,build_chunking_strategy_registry_sha256_v1,list_deferred_chunking_strategies_v1,list_runtime_ready_chunking_strategies_v1,resolve_chunking_strategy_v1,validate_chunking_strategy_capability_v1,validate_chunking_strategy_placement_rule_v1,validate_chunking_strategy_registry_entry_v1,validate_chunking_strategy_registry_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_chunking_strategy_registry_v1; get_chunking_strategy_capability_v1; resolve_runtime_chunking_strategy_v1; list_runtime_ready_chunking_strategy_ids_v1; list_deferred_chunking_strategy_ids_v1
- internal entrypoints: _canonical_json_text; _deterministic_request_id; _capability; _placement; _entry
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
- contracts imported: zephyr_core.contracts.v2 import CHUNKING_STRATEGY_REGISTRY_CONTRACT_SCHEMA_VERSION,ChunkingStrategyCapabilityV1,ChunkingStrategyCategoryV1,ChunkingStrategyDependencyClassV1,ChunkingStrategyIdV1,ChunkingStrategyPlacementRuleV1,ChunkingStrategyReadinessV1,ChunkingStrategyRegistryEntryV1,ChunkingStrategyRegistryV1,ChunkingStrategyResolutionResultV1,ChunkingStrategyRiskLevelV1,ChunkingStrategyRuntimeOwnerV1,build_chunking_strategy_registry_sha256_v1,list_deferred_chunking_strategies_v1,list_runtime_ready_chunking_strategies_v1,resolve_chunking_strategy_v1,validate_chunking_strategy_capability_v1,validate_chunking_strategy_placement_rule_v1,validate_chunking_strategy_registry_entry_v1,validate_chunking_strategy_registry_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: config_schema_version

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/chunking/strategy_registry.py`
- symbols: _canonical_json_text; _deterministic_request_id; _capability; _placement; _entry; default_chunking_strategy_registry_v1; get_chunking_strategy_capability_v1; resolve_runtime_chunking_strategy_v1; list_runtime_ready_chunking_strategy_ids_v1; list_deferred_chunking_strategy_ids_v1; _COMMON_ALLOWED_AFTER; _COMMON_ALLOWED_BEFORE; _COMMON_FORBIDDEN_AFTER; _COMMON_INPUT_ARTIFACT_KINDS


## `packages/uns-stream/src/uns_stream/clients/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/clients/__init__.py`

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
- file: `packages/uns-stream/src/uns_stream/clients/__init__.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/clients/api.py`

### 1. Path
`packages/uns-stream/src/uns_stream/clients/api.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/clients/api.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/clients/base.py`

### 1. Path
`packages/uns-stream/src/uns_stream/clients/base.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/clients/base.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/clients/local.py`

### 1. Path
`packages/uns-stream/src/uns_stream/clients/local.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/clients/local.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/config.py`

### 1. Path
`packages/uns-stream/src/uns_stream/config.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/config.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/document_runtime_boundary.py`

### 1. Path
`packages/uns-stream/src/uns_stream/document_runtime_boundary.py`

### 2. Current factual role
Declarative boundary/support classification registry; not a behavior implementation.

### 3. Defined symbols
- classes: DocumentRuntimeBoundarySurface
- functions: list_document_runtime_boundary_surfaces; get_document_runtime_boundary_surface; require_document_runtime_boundary_surface; surfaces_requiring_document_runtime_phase; surfaces_future_provider_candidates; surfaces_public_contract_supported; surfaces_backend_internal
- constants: _SURFACES; _SURFACE_BY_ID
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=DocumentRuntimeBoundarySurface; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; typing import Final,Literal
- third-party imports: None observed from source.
- cross-package imports: None observed from source.
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: list_document_runtime_boundary_surfaces; get_document_runtime_boundary_surface; require_document_runtime_boundary_surface; surfaces_requiring_document_runtime_phase; surfaces_future_provider_candidates; surfaces_public_contract_supported; surfaces_backend_internal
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
- artifacts observed: elements.jsonl
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: None observed from source.
- contracts produced/returned: DocumentRuntimeBoundarySurface
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=elements.jsonl

### 8. Error handling
- raises: KeyError(f'unknown uns-stream document runtime boundary surface: {surface_id}')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: Safe local text and Markdown file partition path with local artifact writes and explicit OCR-disabled default config.; partition_option_surface; Broad partition options stay backend-internal until a phase promotes them.; public_partition_options_api; packages/uns-stream/src/uns_stream/tests/test_enhanced_partition_profiles.py

### 10. Current support status
contract_or_policy_only, support_boundary_only, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/document_runtime_boundary.py`
- symbols: DocumentRuntimeBoundarySurface; list_document_runtime_boundary_surfaces; get_document_runtime_boundary_surface; require_document_runtime_boundary_surface; surfaces_requiring_document_runtime_phase; surfaces_future_provider_candidates; surfaces_public_contract_supported; surfaces_backend_internal; _SURFACES; _SURFACE_BY_ID


## `packages/uns-stream/src/uns_stream/embedding/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/embedding/__init__.py`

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
- cross-package imports: uns_stream.embedding.deterministic import build_embedded_chunk_id_v1,default_embedding_config_v1,read_embedded_chunks_jsonl_v1,read_embedding_manifest_v1,run_deterministic_local_embedder_v1,write_embedded_chunks_jsonl_v1,write_embedding_manifest_v1; uns_stream.embedding.provider_embedder import default_embedding_provider_config_v1,run_semantic_embedder_v1; uns_stream.embedding.providers import run_embedding_provider_request_v1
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
- config-like symbols/strings: default_embedding_config_v1; default_embedding_provider_config_v1

### 10. Current support status
package_entrypoint, adapter_or_facade_observed

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/embedding/__init__.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/embedding/deterministic.py`

### 1. Path
`packages/uns-stream/src/uns_stream/embedding/deterministic.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _round_float; _vector_sha256; _zero_vector; _build_vector; _normalize_chunks; _embedded_source_ref; default_embedding_config_v1; build_embedded_chunk_id_v1; write_embedded_chunks_jsonl_v1; read_embedded_chunks_jsonl_v1; write_embedding_manifest_v1; read_embedding_manifest_v1; run_deterministic_local_embedder_v1
- constants: _SUPPORTED_INPUT_ARTIFACT_KIND; _PROVIDER; _MODEL; _FLOAT_PRECISION
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; json; math; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.chunk_contracts import ChunkV1,validate_chunk_v1; zephyr_core.contracts.v2.embedding_contracts import EMBEDDING_CONTRACT_SCHEMA_VERSION,EmbeddedChunkSourceRefV1,EmbeddedChunkV1,EmbeddingConfigV1,EmbeddingManifestV1,EmbeddingResultV1,EmbeddingVectorV1,validate_embedded_chunk_v1,validate_embedding_config_v1,validate_embedding_manifest_v1,validate_embedding_result_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunInputV1,ModuleRunOutputV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1,validate_module_run_context_v1,validate_module_run_input_v1,validate_module_run_output_v1,validate_module_run_receipt_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_embedding_config_v1; build_embedded_chunk_id_v1; write_embedded_chunks_jsonl_v1; read_embedded_chunks_jsonl_v1; write_embedding_manifest_v1; read_embedding_manifest_v1; run_deterministic_local_embedder_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _round_float; _vector_sha256; _zero_vector; _build_vector; _normalize_chunks; _embedded_source_ref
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
- artifacts observed: embedded_chunks.jsonl; embedding_manifest.json
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.chunk_contracts import ChunkV1,validate_chunk_v1; zephyr_core.contracts.v2.embedding_contracts import EMBEDDING_CONTRACT_SCHEMA_VERSION,EmbeddedChunkSourceRefV1,EmbeddedChunkV1,EmbeddingConfigV1,EmbeddingManifestV1,EmbeddingResultV1,EmbeddingVectorV1,validate_embedded_chunk_v1,validate_embedding_config_v1,validate_embedding_manifest_v1,validate_embedding_result_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunInputV1,ModuleRunOutputV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1,validate_module_run_context_v1,validate_module_run_input_v1,validate_module_run_output_v1,validate_module_run_receipt_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=embedded_chunks.jsonl; embedding_manifest.json

### 8. Error handling
- raises: ValueError(f'Unsupported input_artifact_kind: {input_artifact_kind}'); TypeError('chunks input payload must resolve to a list of chunks'); ValueError('Embedding manifest JSON must be an object'); ValueError(f'Embedding manifest referenced embedded_chunks file does not exist: {embedded_chunks_path}'); ValueError('Embedding manifest embedded_chunks_sha256 does not match embedded_chunks.jsonl'); ValueError('ModuleRunContextV1.module_id must be embedder for deterministic local embedder'); TypeError('chunks entries must be objects'); ValueError('chunks input chunk_index values must start at 0 and be contiguous'); ValueError(f'Unable to read embedded_chunks.jsonl: {target_path}'); ValueError(f'embedded_chunks.jsonl line {line_index} must be an object'); ValueError('embedded_chunks.jsonl chunk_index values must start at 0 and be contiguous'); ValueError('embedded_chunks.jsonl chunk_count does not match manifest'); ValueError('embedded_chunks.jsonl sha256 does not match manifest'); ValueError(f'Invalid JSON in embedding manifest: {target_path}'); ValueError(f'Unable to read embedding manifest: {target_path}'); ValueError("chunks input payload must contain 'chunks' or 'chunking_result'"); ValueError(f'Invalid JSON in embedded_chunks.jsonl line {line_index}'); TypeError('chunking_result must be an object when provided')
- except handlers: OSError; json.JSONDecodeError; OSError; json.JSONDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _config_sha256; default_embedding_config_v1; default_embedding_config_v1; embedding_config_sha256; config_sha256; embedding_config_sha256

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/embedding/deterministic.py`
- symbols: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _round_float; _vector_sha256; _zero_vector; _build_vector; _normalize_chunks; _embedded_source_ref; default_embedding_config_v1; build_embedded_chunk_id_v1; write_embedded_chunks_jsonl_v1; read_embedded_chunks_jsonl_v1; write_embedding_manifest_v1; read_embedding_manifest_v1; run_deterministic_local_embedder_v1; _SUPPORTED_INPUT_ARTIFACT_KIND; _PROVIDER; _MODEL; _FLOAT_PRECISION


## `packages/uns-stream/src/uns_stream/embedding/provider_embedder.py`

### 1. Path
`packages/uns-stream/src/uns_stream/embedding/provider_embedder.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _canonical_json_text; _sha256_text; _sha256_path; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _normalize_chunks; _embedded_source_ref; _provider_batches; _manifest_metadata; run_semantic_embedder_v1
- constants: _SUPPORTED_INPUT_ARTIFACT_KIND
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; json; pathlib import Path; typing import Any,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream.embedding.deterministic import build_embedded_chunk_id_v1,read_embedded_chunks_jsonl_v1,read_embedding_manifest_v1,write_embedded_chunks_jsonl_v1,write_embedding_manifest_v1; uns_stream.embedding.providers import default_embedding_provider_config_v1,run_embedding_provider_request_v1; zephyr_core.contracts.v2.chunk_contracts import ChunkV1,validate_chunk_v1; zephyr_core.contracts.v2.embedding_contracts import EMBEDDING_CONTRACT_SCHEMA_VERSION,EmbeddedChunkSourceRefV1,EmbeddedChunkV1,EmbeddingManifestV1,validate_embedded_chunk_v1,validate_embedding_manifest_v1; zephyr_core.contracts.v2.embedding_provider_contracts import EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,EmbeddingProviderConfigV1,EmbeddingProviderReadinessV1,SemanticEmbeddingResultV1,validate_embedding_provider_config_v1,validate_semantic_embedding_result_v1; zephyr_core.contracts.v2.embedding_provider_registry import resolve_embedding_provider_readiness_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunInputV1,ModuleRunOutputV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1,validate_module_run_context_v1,validate_module_run_input_v1,validate_module_run_output_v1,validate_module_run_receipt_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: run_semantic_embedder_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _sha256_path; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _normalize_chunks; _embedded_source_ref; _provider_batches; _manifest_metadata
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
- artifacts observed: embedded_chunks.jsonl; embedding_manifest.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.chunk_contracts import ChunkV1,validate_chunk_v1; zephyr_core.contracts.v2.embedding_contracts import EMBEDDING_CONTRACT_SCHEMA_VERSION,EmbeddedChunkSourceRefV1,EmbeddedChunkV1,EmbeddingManifestV1,validate_embedded_chunk_v1,validate_embedding_manifest_v1; zephyr_core.contracts.v2.embedding_provider_contracts import EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,EmbeddingProviderConfigV1,EmbeddingProviderReadinessV1,SemanticEmbeddingResultV1,validate_embedding_provider_config_v1,validate_semantic_embedding_result_v1; zephyr_core.contracts.v2.embedding_provider_registry import resolve_embedding_provider_readiness_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunInputV1,ModuleRunOutputV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1,validate_module_run_context_v1,validate_module_run_input_v1,validate_module_run_output_v1,validate_module_run_receipt_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=embedded_chunks.jsonl; embedding_manifest.json

### 8. Error handling
- raises: ValueError(f'Unsupported input_artifact_kind: {input_artifact_kind}'); TypeError('chunks input payload must resolve to a list of chunks'); ValueError('ModuleRunContextV1.module_id must be embedder for semantic embedder'); ValueError(f'Semantic embedding provider is not runtime-ready: {missing_reason}'); ValueError('Semantic embedder requires at least one chunk'); TypeError('chunks entries must be objects'); ValueError('chunks input chunk_index values must start at 0 and be contiguous'); ValueError('Provider response item count must match batch size'); ValueError("chunks input payload must contain 'chunks' or 'chunking_result'"); TypeError('chunking_result must be an object when provided')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _config_sha256; default_embedding_provider_config_v1; config_sha256; embedding_config_sha256

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/embedding/provider_embedder.py`
- symbols: _canonical_json_text; _sha256_text; _sha256_path; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _normalize_chunks; _embedded_source_ref; _provider_batches; _manifest_metadata; run_semantic_embedder_v1; _SUPPORTED_INPUT_ARTIFACT_KIND


## `packages/uns-stream/src/uns_stream/embedding/providers.py`

### 1. Path
`packages/uns-stream/src/uns_stream/embedding/providers.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _canonical_json_text; _sha256_text; _round_float; _vector_sha256; _zero_vector; _hash_vector; _usage_payload; _response_item; _embedding_endpoint; _request_timeout; _raise_provider_error; default_embedding_provider_config_v1; _fake_semantic_error; _deterministic_response; _fake_semantic_response; _parse_openai_compatible_response; _openai_compatible_response; run_embedding_provider_request_v1
- constants: _FLOAT_PRECISION
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; math; socket; typing import Any,Literal,cast; urllib import error; urllib import request
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.embedding_contracts import EMBEDDING_CONTRACT_SCHEMA_VERSION,EmbeddingVectorV1,validate_embedding_vector_v1; zephyr_core.contracts.v2.embedding_provider_contracts import EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,EmbeddingProviderConfigV1,EmbeddingProviderRequestV1,EmbeddingProviderResponseItemV1,EmbeddingProviderResponseV1,validate_embedding_provider_config_v1,validate_embedding_provider_request_v1,validate_embedding_provider_response_v1; zephyr_core.contracts.v2.embedding_provider_registry import resolve_embedding_provider_readiness_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_embedding_provider_config_v1; run_embedding_provider_request_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _round_float; _vector_sha256; _zero_vector; _hash_vector; _usage_payload; _response_item; _embedding_endpoint; _request_timeout; _raise_provider_error; _fake_semantic_error; _deterministic_response; _fake_semantic_response; _parse_openai_compatible_response; _openai_compatible_response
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
- contracts imported: zephyr_core.contracts.v2.embedding_contracts import EMBEDDING_CONTRACT_SCHEMA_VERSION,EmbeddingVectorV1,validate_embedding_vector_v1; zephyr_core.contracts.v2.embedding_provider_contracts import EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,EmbeddingProviderConfigV1,EmbeddingProviderRequestV1,EmbeddingProviderResponseItemV1,EmbeddingProviderResponseV1,validate_embedding_provider_config_v1,validate_embedding_provider_request_v1,validate_embedding_provider_response_v1; zephyr_core.contracts.v2.embedding_provider_registry import resolve_embedding_provider_readiness_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError(messages.get(error_code, f'{provider_id} provider request failed')); ValueError(f'openai_compatible provider request failed: {missing_reason}'); ValueError('openai_compatible provider request failed: missing credential env var value'); ValueError('Embedding provider request provider_id must match config provider_id'); ValueError('Embedding provider request model must match config model'); ValueError('Embedding provider request dimensions must match config dimensions'); ValueError('Embedding provider request normalize must match config normalize')
- except handlers: urllib_error.HTTPError; (urllib_error.URLError, socket.timeout, TimeoutError); json.JSONDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: default_embedding_provider_config_v1; default_embedding_provider_config_v1; Embedding provider request provider_id must match config provider_id; Embedding provider request model must match config model; Embedding provider request dimensions must match config dimensions; Embedding provider request normalize must match config normalize

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/embedding/providers.py`
- symbols: _canonical_json_text; _sha256_text; _round_float; _vector_sha256; _zero_vector; _hash_vector; _usage_payload; _response_item; _embedding_endpoint; _request_timeout; _raise_provider_error; default_embedding_provider_config_v1; _fake_semantic_error; _deterministic_response; _fake_semantic_response; _parse_openai_compatible_response; _openai_compatible_response; run_embedding_provider_request_v1; _FLOAT_PRECISION


## `packages/uns-stream/src/uns_stream/ingest_adapter.py`

### 1. Path
`packages/uns-stream/src/uns_stream/ingest_adapter.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: accepted_partition_profiles_for_ingest; build_http_uns_api_backend_for_ingest; normalize_uns_input_identity_sha_for_ingest; default_local_file_partition_config_for_ingest; run_safe_local_file_partition_for_ingest; process_uns_file_for_ingest; _as_partition_backend
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; pathlib import Path; typing import Literal,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream._internal.enhanced_partition import accepted_partition_profiles; uns_stream.backends.base import PartitionBackend; uns_stream.backends.http_uns_api import HttpUnsApiBackend; uns_stream.partitioning.local_file_partition import default_file_partition_config_v1,run_safe_local_file_partition_v1; uns_stream.sources import normalize_uns_input_identity_sha,process_file; zephyr_core import PartitionResult,PartitionStrategy; zephyr_core.contracts.v2.file_artifact_partition_contracts import FilePartitionConfigV1,FilePartitionResultV1,LocalFileArtifactV1
- private/internal imports: uns_stream._internal.enhanced_partition import accepted_partition_profiles

### 5. Entry points
- public entrypoints: accepted_partition_profiles_for_ingest; build_http_uns_api_backend_for_ingest; normalize_uns_input_identity_sha_for_ingest; default_local_file_partition_config_for_ingest; run_safe_local_file_partition_for_ingest; process_uns_file_for_ingest
- internal entrypoints: _as_partition_backend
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
- contracts imported: zephyr_core import PartitionResult,PartitionStrategy; zephyr_core.contracts.v2.file_artifact_partition_contracts import FilePartitionConfigV1,FilePartitionResultV1,LocalFileArtifactV1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: None observed from source.
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: accepted_partition_profiles_for_ingest; default_local_file_partition_config_for_ingest; Return the supported enhanced partition profiles for ingest CLI validation.; Build the controlled-runner local file partition config through the ingest seam.; accepted_partition_profiles_for_ingest; default_local_file_partition_config_for_ingest

### 10. Current support status
adapter_or_facade_observed, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Adapter/facade existence does not prove broad public API or runtime support.

### 13. Unknowns
No additional unknown beyond normal non-executed source review.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/ingest_adapter.py`
- symbols: accepted_partition_profiles_for_ingest; build_http_uns_api_backend_for_ingest; normalize_uns_input_identity_sha_for_ingest; default_local_file_partition_config_for_ingest; run_safe_local_file_partition_for_ingest; process_uns_file_for_ingest; _as_partition_backend


## `packages/uns-stream/src/uns_stream/local_partition_public_output.py`

### 1. Path
`packages/uns-stream/src/uns_stream/local_partition_public_output.py`

### 2. Current factual role
Narrow PublicElementV1/elements.jsonl bridge for local file partition results.

### 3. Defined symbols
- classes: None observed from source.
- functions: _sha256_text; _partition_element_to_public_element; public_elements_from_file_partition_result_v1; write_public_elements_jsonl_v1; write_public_elements_jsonl_from_file_partition_result_v1
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; pathlib import Path; typing import cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.file_artifact_partition_contracts import FilePartitionResultV1,validate_file_partition_result_v1; zephyr_core.contracts.v2.public_element_contracts import PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,PublicElementV1,canonical_public_element_json_v1,validate_public_element_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: public_elements_from_file_partition_result_v1; write_public_elements_jsonl_v1; write_public_elements_jsonl_from_file_partition_result_v1
- internal entrypoints: _sha256_text; _partition_element_to_public_element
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
- artifacts observed: elements.jsonl
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.file_artifact_partition_contracts import FilePartitionResultV1,validate_file_partition_result_v1; zephyr_core.contracts.v2.public_element_contracts import PUBLIC_ELEMENT_CONTRACT_SCHEMA_VERSION,PublicElementV1,canonical_public_element_json_v1,validate_public_element_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=elements.jsonl

### 8. Error handling
- raises: TypeError('File partition element metadata must be a mapping or null')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves conversion from FilePartitionResultV1 payload elements into validated PublicElementV1 JSONL.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/local_partition_public_output.py`
- symbols: _sha256_text; _partition_element_to_public_element; public_elements_from_file_partition_result_v1; write_public_elements_jsonl_v1; write_public_elements_jsonl_from_file_partition_result_v1


## `packages/uns-stream/src/uns_stream/partitioning/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partitioning/__init__.py`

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
- cross-package imports: uns_stream.partitioning.local_file_partition import default_file_partition_config_v1,read_file_partition_manifest_v1,read_file_partition_payload_v1,run_safe_local_file_partition_v1,write_file_partition_manifest_v1,write_file_partition_payload_v1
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
- config-like symbols/strings: default_file_partition_config_v1

### 10. Current support status
package_entrypoint, adapter_or_facade_observed

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partitioning/__init__.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/partitioning/local_file_partition.py`

### 1. Path
`packages/uns-stream/src/uns_stream/partitioning/local_file_partition.py`

### 2. Current factual role
Safe local UNS file partition runtime for UTF-8 text/Markdown-like files.

### 3. Defined symbols
- classes: None observed from source.
- functions: _contains_secret_like_data; _atomic_write_text; _artifact_ref_for_path; _safe_metadata; _read_text_for_partition; _element_id; _base_metadata; _txt_elements; _flush_paragraph; _markdown_elements; _output_artifact_id; _config_sha256; default_file_partition_config_v1; write_file_partition_payload_v1; read_file_partition_payload_v1; write_file_partition_manifest_v1; read_file_partition_manifest_v1; run_safe_local_file_partition_v1
- constants: _ALLOWED_EXTENSIONS; _TITLE_RE; _LIST_RE; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping; hashlib; json; pathlib import Path; re; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.file_artifact_partition_contracts import FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,FilePartitionConfigV1,FilePartitionManifestV1,FilePartitionResultV1,LocalFileArtifactV1,canonical_file_partition_json_v1,sha256_file_partition_text_v1,validate_file_partition_config_v1,validate_file_partition_manifest_v1,validate_file_partition_result_v1,validate_local_file_artifact_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,validate_module_artifact_ref_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_file_partition_config_v1; write_file_partition_payload_v1; read_file_partition_payload_v1; write_file_partition_manifest_v1; read_file_partition_manifest_v1; run_safe_local_file_partition_v1
- internal entrypoints: _contains_secret_like_data; _atomic_write_text; _artifact_ref_for_path; _safe_metadata; _read_text_for_partition; _element_id; _base_metadata; _txt_elements; _flush_paragraph; _markdown_elements; _output_artifact_id; _config_sha256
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
- artifacts observed: file_partition_manifest.json; file_partition_payload.json
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.file_artifact_partition_contracts import FILE_ARTIFACT_PARTITION_CONTRACT_SCHEMA_VERSION,FilePartitionConfigV1,FilePartitionManifestV1,FilePartitionResultV1,LocalFileArtifactV1,canonical_file_partition_json_v1,sha256_file_partition_text_v1,validate_file_partition_config_v1,validate_file_partition_manifest_v1,validate_file_partition_result_v1,validate_local_file_artifact_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,validate_module_artifact_ref_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=file_partition_manifest.json; file_partition_payload.json

### 8. Error handling
- raises: ValueError('SRC2 file partition metadata must not contain secret-like data'); ValueError('SRC2 file partition input file size does not match LocalFileArtifactV1'); ValueError('SRC2 file partition input content sha256 does not match LocalFileArtifactV1'); ValueError('SRC2 file partition binary-looking content is not supported'); ValueError('SRC2 safe file partition accepts only .txt, .md, and .markdown'); ValueError('SRC2 safe file partition input exceeds max_bytes'); ValueError('SRC2 file partition payload sha256 does not match manifest')
- except handlers: None observed from source.

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _config_sha256; default_file_partition_config_v1; default_file_partition_config_v1; config_sha256

### 10. Current support status
unknown_needs_verification

### 11. What source proves
Source proves a safe local partition implementation for text/Markdown-like files with payload/manifest artifacts.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/partitioning/local_file_partition.py`
- symbols: _contains_secret_like_data; _atomic_write_text; _artifact_ref_for_path; _safe_metadata; _read_text_for_partition; _element_id; _base_metadata; _txt_elements; _flush_paragraph; _markdown_elements; _output_artifact_id; _config_sha256; default_file_partition_config_v1; write_file_partition_payload_v1; read_file_partition_payload_v1; write_file_partition_manifest_v1; read_file_partition_manifest_v1; run_safe_local_file_partition_v1; _ALLOWED_EXTENSIONS; _TITLE_RE; _LIST_RE; _SECRET_KEY_MARKERS; _SECRET_VALUE_MARKERS


## `packages/uns-stream/src/uns_stream/processing/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/processing/__init__.py`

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
- file: `packages/uns-stream/src/uns_stream/processing/__init__.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/processing/chunkers.py`

### 1. Path
`packages/uns-stream/src/uns_stream/processing/chunkers.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/processing/chunkers.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/processing/cleaners.py`

### 1. Path
`packages/uns-stream/src/uns_stream/processing/cleaners.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/processing/cleaners.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/service.py`

### 1. Path
`packages/uns-stream/src/uns_stream/service.py`

### 2. Current factual role
Primary service/runtime conversion module for the package.

### 3. Defined symbols
- classes: None observed from source.
- functions: _collect_backend_runtime_warnings; _partition_with_backend; partition_file
- constants: None observed from source.
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; contextlib import nullcontext; datetime import datetime,timezone; json; logging; pathlib import Path; time; typing import Any,Mapping,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream._internal.enhanced_partition import UNSET_PARTITION_OPTION,resolve_partition_options,validate_unknown_partition_kwargs; uns_stream._internal.image_preflight import PreparedImageInput,prepared_image_input; uns_stream._internal.retry_policy import is_retryable_exception; uns_stream._internal.utils import sha256_file; uns_stream.backends.base import PartitionBackend; uns_stream.backends.local_unstructured import LocalUnstructuredBackend; zephyr_core import DocumentMetadata,EngineInfo,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- private/internal imports: uns_stream._internal.enhanced_partition import UNSET_PARTITION_OPTION,resolve_partition_options,validate_unknown_partition_kwargs; uns_stream._internal.image_preflight import PreparedImageInput,prepared_image_input; uns_stream._internal.retry_policy import is_retryable_exception; uns_stream._internal.utils import sha256_file

### 5. Entry points
- public entrypoints: partition_file
- internal entrypoints: _collect_backend_runtime_warnings; _partition_with_backend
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
- contracts imported: zephyr_core import DocumentMetadata,EngineInfo,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: wrapped
- except handlers: ZephyrError; Exception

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
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/service.py`
- symbols: _collect_backend_runtime_warnings; _partition_with_backend; partition_file


## `packages/uns-stream/src/uns_stream/sources/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/sources/__init__.py`

### 2. Current factual role
Package import/export surface for this package or subpackage.

### 3. Defined symbols
- classes: _SourceKindResolution
- functions: _unsupported_source_error; _load_source_kind; normalize_uns_input_identity_sha; process_file
- constants: SUPPORTED_SOURCE_KINDS; _SUPPORTED_SOURCE_KINDS
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=_SourceKindResolution; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; json; pathlib import Path; typing import Final,Mapping,cast
- third-party imports: None observed from source.
- cross-package imports: uns_stream.backends.base import PartitionBackend; uns_stream.sources import confluence_source,git_source,google_drive_source,http_source,s3_source; zephyr_core import ErrorCode,PartitionResult,PartitionStrategy,ZephyrError
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: normalize_uns_input_identity_sha; process_file
- internal entrypoints: _unsupported_source_error; _load_source_kind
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
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import ErrorCode,PartitionResult,PartitionStrategy,ZephyrError
- contracts produced/returned: _SourceKindResolution
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: AssertionError(f'Unhandled supported uns-stream source kind: {source_kind.kind}'); AssertionError(f'Unhandled supported uns-stream source kind: {source_kind.kind}'); _unsupported_source_error(filename=filename, kind=source_kind.kind, problem=source_kind.problem); _unsupported_source_error(filename=filename, kind=source_kind.kind, problem=source_kind.problem)
- except handlers: Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: None observed from source.

### 10. Current support status
package_entrypoint, adapter_or_facade_observed

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/sources/__init__.py`
- symbols: _SourceKindResolution; _unsupported_source_error; _load_source_kind; normalize_uns_input_identity_sha; process_file; SUPPORTED_SOURCE_KINDS; _SUPPORTED_SOURCE_KINDS


## `packages/uns-stream/src/uns_stream/sources/confluence_source.py`

### 1. Path
`packages/uns-stream/src/uns_stream/sources/confluence_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: ConfluenceDocumentSourceConfigV1; ConfluenceDocumentSourceFetchV1; ConfluenceResponseProtocol; _HttpxUrlopenResponse
- functions: is_confluence_document_source_spec; _normalize_site_url; load_confluence_document_source_config; normalize_confluence_document_source_identity_sha; _source_error; _is_retryable_http_status; _message_from_httpx_headers; urlopen; _api_root; _response_json; _storage_body_value; _space_key_from_payload; _page_version_from_payload; _sanitize_title_to_filename; _build_confluence_request; fetch_confluence_document_source; _load_confluence_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file
- constants: CONFLUENCE_DOCUMENT_SOURCE_KIND; _DEFAULT_TIMEOUT_S; _BODY_FORMAT
- protocols/dataclasses/models: protocols=ConfluenceResponseProtocol; dataclasses=ConfluenceDocumentSourceConfigV1; ConfluenceDocumentSourceFetchV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; base64; dataclasses import dataclass; email.message import Message; hashlib; json; pathlib import Path; re; shutil; typing import Mapping,Protocol,cast; urllib.error import HTTPError,URLError; urllib.parse import quote; urllib.request import Request; uuid import uuid4
- third-party imports: httpx
- cross-package imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs; uns_stream.backends.base import PartitionBackend; uns_stream.partition.auto import partition; zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- private/internal imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs

### 5. Entry points
- public entrypoints: is_confluence_document_source_spec; load_confluence_document_source_config; normalize_confluence_document_source_identity_sha; urlopen; fetch_confluence_document_source; normalize_uns_input_identity_sha; process_file
- internal entrypoints: _normalize_site_url; _source_error; _is_retryable_http_status; _message_from_httpx_headers; _api_root; _response_json; _storage_body_value; _space_key_from_payload; _page_version_from_payload; _sanitize_title_to_filename; _build_confluence_request; _load_confluence_document_source_config_from_path; _with_fetch_provenance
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
- artifacts observed: None observed.
- false-positive patterns removed: lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- contracts produced/returned: ConfluenceDocumentSourceConfigV1; ConfluenceDocumentSourceFetchV1; ConfluenceDocumentSourceConfigV1; ConfluenceDocumentSourceFetchV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError("uns-stream Confluence source field 'source.site_url' must use http:// or https://"); ValueError("uns-stream Confluence source field 'source' must be an object"); ValueError("uns-stream Confluence source field 'source.timeout_s' must be a positive number"); ValueError("uns-stream Confluence source field 'source.timeout_s' must be a positive number"); HTTPError(url=request.full_url, code=response.status_code, msg=response.reason_phrase or 'HTTP error', hdrs=headers, fp=None); ValueError('Confluence source response must be a JSON object'); ValueError("Confluence source response is missing 'body'"); ValueError("Confluence source response is missing 'body.storage'"); ValueError("Confluence source response is missing 'body.storage.value'"); _source_error(message="Confluence source response is missing 'title'", retryable=False, details={'site_url': config.site_url, 'page_id': config.page_id}); _source_error(message='uns-stream Confluence source space key did not match requested selector', retryable=False, details={'site_url': config.site_url, 'page_id': config.page_id, 'space_key': config.space_key, 'resolved_space_key': resolved_space_key}); _source_error(message='uns-stream Confluence source page version did not match requested version', retryable=False, details={'site_url': config.site_url, 'page_id': config.page_id, 'page_version': config.page_version, 'resolved_page_version': resolved_page_version}); ValueError(f"uns-stream Confluence source field 'source.{field_name}' must be a non-empty string"); ValueError(f"uns-stream Confluence source field 'source.{field_name}' must be a non-empty string"); ValueError("uns-stream Confluence source field 'source.page_version' must be a positive integer"); TimeoutError('request timed out'); URLError(str(err)); _source_error(message=f'uns-stream Confluence source request failed with status {err.code}', retryable=_is_retryable_http_status(err.code), details={'status_code': err.code, 'site_url': config.site_url, 'page_id': config.page_id, 'space_key': config.space_key, 'page_version': config.page_version}); _source_error(message='uns-stream Confluence source request failed', retryable=True, details={'site_url': config.site_url, 'page_id': config.page_id, 'space_key': config.space_key, 'page_version': config.page_version, 'reason': str(err.reason)}); _source_error(message='uns-stream Confluence source request timed out', retryable=True, details={'site_url': config.site_url, 'page_id': config.page_id, 'space_key': config.space_key, 'page_version': config.page_version}); _source_error(message=str(err), retryable=False, details={'site_url': config.site_url, 'page_id': config.page_id, 'space_key': config.space_key, 'page_version': config.page_version}); _source_error(message=str(err), retryable=False, details={'site_url': site_url, 'page_id': page_id})
- except handlers: httpx.TimeoutException; httpx.TransportError; HTTPError; URLError; TimeoutError; ValueError; Exception; ValueError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: ConfluenceDocumentSourceConfigV1; load_confluence_document_source_config; _load_confluence_document_source_config_from_path

### 10. Current support status
source_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/sources/confluence_source.py`
- symbols: ConfluenceDocumentSourceConfigV1; ConfluenceDocumentSourceFetchV1; ConfluenceResponseProtocol; _HttpxUrlopenResponse; is_confluence_document_source_spec; _normalize_site_url; load_confluence_document_source_config; normalize_confluence_document_source_identity_sha; _source_error; _is_retryable_http_status; _message_from_httpx_headers; urlopen; _api_root; _response_json; _storage_body_value; _space_key_from_payload; _page_version_from_payload; _sanitize_title_to_filename; _build_confluence_request; fetch_confluence_document_source; _load_confluence_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file; CONFLUENCE_DOCUMENT_SOURCE_KIND; _DEFAULT_TIMEOUT_S; _BODY_FORMAT


## `packages/uns-stream/src/uns_stream/sources/git_source.py`

### 1. Path
`packages/uns-stream/src/uns_stream/sources/git_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: GitDocumentSourceConfigV1; GitDocumentSourceFetchV1
- functions: is_git_document_source_spec; _normalize_repo_root; _normalize_relative_path; load_git_document_source_config; normalize_git_document_source_identity_sha; _source_error; _run_git_command; _run_git_text; _run_git_bytes; _infer_filename; _infer_mime_type; fetch_git_document_source; _load_git_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file
- constants: GIT_DOCUMENT_SOURCE_KIND
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=GitDocumentSourceConfigV1; GitDocumentSourceFetchV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; hashlib; json; mimetypes; pathlib import Path,PurePosixPath; shutil; subprocess; typing import Mapping,cast; uuid import uuid4
- third-party imports: None observed from source.
- cross-package imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs; uns_stream.backends.base import PartitionBackend; uns_stream.partition.auto import partition; zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- private/internal imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs

### 5. Entry points
- public entrypoints: is_git_document_source_spec; load_git_document_source_config; normalize_git_document_source_identity_sha; fetch_git_document_source; normalize_uns_input_identity_sha; process_file
- internal entrypoints: _normalize_repo_root; _normalize_relative_path; _source_error; _run_git_command; _run_git_text; _run_git_bytes; _infer_filename; _infer_mime_type; _load_git_document_source_config_from_path; _with_fetch_provenance
- CLI/runtime entrypoints if any: None observed from source.

### 6. IO and side effects
- filesystem reads: confirmed_filesystem_read
- filesystem writes: confirmed_filesystem_write
- network IO: None confirmed.
- database IO: None confirmed.
- queue IO: None confirmed.
- lock IO: None confirmed.
- subprocess calls: confirmed_subprocess
- environment variables: None confirmed.
- artifacts observed: None observed.
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- contracts produced/returned: GitDocumentSourceConfigV1; GitDocumentSourceFetchV1; GitDocumentSourceConfigV1; GitDocumentSourceFetchV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError("uns-stream git source field 'source.relative_path' must be a relative path"); ValueError("uns-stream git source field 'source.relative_path' must be a non-empty relative path"); ValueError("uns-stream git source field 'source.relative_path' must not contain '.' or '..' segments"); ValueError("uns-stream git source field 'source' must be an object"); _source_error(message=message, retryable=False, details={**details, 'stderr': stderr, 'git_args': list(args)}); _source_error(message=message, retryable=False, details={**details, 'stderr': stderr, 'git_args': list(args)}); ValueError(f"uns-stream git source field 'source.{field_name}' must be a non-empty string"); _source_error(message='uns-stream git source requires the git executable', retryable=False, details={'repo_root': repo_root, 'exc_type': type(exc).__name__}); _source_error(message='uns-stream git source command failed to start', retryable=False, details={'repo_root': repo_root, 'exc_type': type(exc).__name__, 'exc': str(exc)}); _source_error(message=str(err), retryable=False, details={'repo_root': repo_root, 'commit': commit, 'relative_path': relative_path})
- except handlers: FileNotFoundError; OSError; Exception; ValueError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: GitDocumentSourceConfigV1; load_git_document_source_config; _load_git_document_source_config_from_path

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/sources/git_source.py`
- symbols: GitDocumentSourceConfigV1; GitDocumentSourceFetchV1; is_git_document_source_spec; _normalize_repo_root; _normalize_relative_path; load_git_document_source_config; normalize_git_document_source_identity_sha; _source_error; _run_git_command; _run_git_text; _run_git_bytes; _infer_filename; _infer_mime_type; fetch_git_document_source; _load_git_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file; GIT_DOCUMENT_SOURCE_KIND


## `packages/uns-stream/src/uns_stream/sources/google_drive_source.py`

### 1. Path
`packages/uns-stream/src/uns_stream/sources/google_drive_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: GoogleDriveDocumentSourceAcquisitionContractV1; _HttpxUrlopenResponse; GoogleDriveDocumentSourceConfigV1; GoogleDriveDocumentSourceFetchV1
- functions: google_drive_document_source_acquisition_contract; google_drive_document_source_contract_metadata; is_google_drive_document_source_spec; load_google_drive_document_source_config; normalize_google_drive_document_source_identity_sha; _source_error; _is_retryable_http_status; _response_header; _normalize_mime_type; _filename_from_content_disposition; _message_from_httpx_headers; urlopen; _infer_filename; _build_google_drive_request; fetch_google_drive_document_source; _load_google_drive_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file
- constants: GOOGLE_DRIVE_DOCUMENT_SOURCE_KIND; _DEFAULT_TIMEOUT_S; _TEMP_DIR_PREFIX; _STAGING_MODEL; _MIME_MAPPING_SCOPE; _HTTP_TRUST_ENV; _CONTENT_TYPE_EXTENSION_MAP
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=GoogleDriveDocumentSourceAcquisitionContractV1; GoogleDriveDocumentSourceConfigV1; GoogleDriveDocumentSourceFetchV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; email.message import Message; hashlib; json; pathlib import Path; shutil; typing import Literal,Mapping,cast; urllib.error import HTTPError,URLError; urllib.parse import quote; urllib.request import Request; uuid import uuid4
- third-party imports: httpx
- cross-package imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs; uns_stream.backends.base import PartitionBackend; uns_stream.partition.auto import partition; zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- private/internal imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs

### 5. Entry points
- public entrypoints: google_drive_document_source_acquisition_contract; google_drive_document_source_contract_metadata; is_google_drive_document_source_spec; load_google_drive_document_source_config; normalize_google_drive_document_source_identity_sha; urlopen; fetch_google_drive_document_source; normalize_uns_input_identity_sha; process_file
- internal entrypoints: _source_error; _is_retryable_http_status; _response_header; _normalize_mime_type; _filename_from_content_disposition; _message_from_httpx_headers; _infer_filename; _build_google_drive_request; _load_google_drive_document_source_config_from_path; _with_fetch_provenance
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
- artifacts observed: None observed.
- false-positive patterns removed: lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- contracts produced/returned: GoogleDriveDocumentSourceAcquisitionContractV1; GoogleDriveDocumentSourceConfigV1; GoogleDriveDocumentSourceFetchV1; GoogleDriveDocumentSourceAcquisitionContractV1; GoogleDriveDocumentSourceConfigV1; GoogleDriveDocumentSourceFetchV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError("uns-stream Google Drive source field 'source' must be an object"); ValueError("uns-stream Google Drive source field 'source.acquisition_mode' must be 'download' or 'export'"); ValueError("uns-stream Google Drive source field 'source.export_mime_type' is required when 'source.acquisition_mode' is 'export'"); ValueError("uns-stream Google Drive source field 'source.export_mime_type' is only allowed when 'source.acquisition_mode' is 'export'"); ValueError("uns-stream Google Drive source field 'source.timeout_s' must be a positive number"); ValueError("uns-stream Google Drive source field 'source.timeout_s' must be a positive number"); HTTPError(url=request.full_url, code=response.status_code, msg=response.reason_phrase or 'HTTP error', hdrs=headers, fp=None); ValueError(f"uns-stream Google Drive source field 'source.{field_name}' must be a non-empty string"); ValueError(f"uns-stream Google Drive source field 'source.{field_name}' must be a non-empty string"); TimeoutError('request timed out'); URLError(str(err)); _source_error(message=f'uns-stream Google Drive source request failed with status {err.code}', retryable=_is_retryable_http_status(err.code), details={'status_code': err.code, 'file_id': config.file_id, 'drive_id': config.drive_id, 'acquisition_mode': config.acquisition_mode, 'export_mime_type': config.export_mime_type, 'source_acquisition_contract': google_drive_document_source_contract_metadata(config=config)}); _source_error(message='uns-stream Google Drive source request failed', retryable=True, details={'file_id': config.file_id, 'drive_id': config.drive_id, 'acquisition_mode': config.acquisition_mode, 'export_mime_type': config.export_mime_type, 'reason': str(err.reason), 'source_acquisition_contract': google_drive_document_source_contract_metadata(config=config)}); _source_error(message='uns-stream Google Drive source request timed out', retryable=True, details={'file_id': config.file_id, 'drive_id': config.drive_id, 'acquisition_mode': config.acquisition_mode, 'export_mime_type': config.export_mime_type, 'source_acquisition_contract': google_drive_document_source_contract_metadata(config=config)}); _source_error(message=str(err), retryable=False, details={'file_id': file_id, 'drive_id': drive_id})
- except handlers: httpx.TimeoutException; httpx.TransportError; HTTPError; URLError; TimeoutError; Exception; ValueError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: GoogleDriveDocumentSourceConfigV1; load_google_drive_document_source_config; _load_google_drive_document_source_config_from_path

### 10. Current support status
source_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/sources/google_drive_source.py`
- symbols: GoogleDriveDocumentSourceAcquisitionContractV1; _HttpxUrlopenResponse; GoogleDriveDocumentSourceConfigV1; GoogleDriveDocumentSourceFetchV1; google_drive_document_source_acquisition_contract; google_drive_document_source_contract_metadata; is_google_drive_document_source_spec; load_google_drive_document_source_config; normalize_google_drive_document_source_identity_sha; _source_error; _is_retryable_http_status; _response_header; _normalize_mime_type; _filename_from_content_disposition; _message_from_httpx_headers; urlopen; _infer_filename; _build_google_drive_request; fetch_google_drive_document_source; _load_google_drive_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file; GOOGLE_DRIVE_DOCUMENT_SOURCE_KIND; _DEFAULT_TIMEOUT_S; _TEMP_DIR_PREFIX; _STAGING_MODEL; _MIME_MAPPING_SCOPE; _HTTP_TRUST_ENV; _CONTENT_TYPE_EXTENSION_MAP


## `packages/uns-stream/src/uns_stream/sources/http_source.py`

### 1. Path
`packages/uns-stream/src/uns_stream/sources/http_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: HttpDocumentSourceConfigV1; HttpDocumentSourceFetchV1
- functions: is_http_document_source_spec; load_http_document_source_config; normalize_http_document_source_identity_sha; _source_error; _is_retryable_http_status; _response_header; _normalize_mime_type; _filename_from_content_disposition; _infer_filename; fetch_http_document_source; _load_http_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file
- constants: HTTP_DOCUMENT_SOURCE_KIND; _DEFAULT_TIMEOUT_S; _CONTENT_TYPE_EXTENSION_MAP
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=HttpDocumentSourceConfigV1; HttpDocumentSourceFetchV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; hashlib; json; pathlib import Path; shutil; typing import Mapping,cast; urllib.parse import unquote,urlsplit; uuid import uuid4
- third-party imports: httpx
- cross-package imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs; uns_stream.backends.base import PartitionBackend; uns_stream.partition.auto import partition; zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- private/internal imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs

### 5. Entry points
- public entrypoints: is_http_document_source_spec; load_http_document_source_config; normalize_http_document_source_identity_sha; fetch_http_document_source; normalize_uns_input_identity_sha; process_file
- internal entrypoints: _source_error; _is_retryable_http_status; _response_header; _normalize_mime_type; _filename_from_content_disposition; _infer_filename; _load_http_document_source_config_from_path; _with_fetch_provenance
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
- artifacts observed: None observed.
- false-positive patterns removed: lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- contracts produced/returned: HttpDocumentSourceConfigV1; HttpDocumentSourceFetchV1; HttpDocumentSourceConfigV1; HttpDocumentSourceFetchV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError("uns-stream HTTP source field 'source' must be an object"); ValueError("uns-stream HTTP source field 'source.url' must be a non-empty string"); ValueError("uns-stream HTTP source field 'source.url' must use http:// or https://"); ValueError("uns-stream HTTP source field 'source.accept' must be a non-empty string"); ValueError("uns-stream HTTP source field 'source.timeout_s' must be a positive number"); ValueError("uns-stream HTTP source field 'source.timeout_s' must be a positive number"); _source_error(message=f'uns-stream HTTP source request failed with status {response.status_code}', retryable=_is_retryable_http_status(response.status_code), details={'status_code': response.status_code, 'url': config.url}); _source_error(message='uns-stream HTTP source request timed out', retryable=True, details={'url': config.url}); _source_error(message='uns-stream HTTP source request failed', retryable=True, details={'url': config.url, 'reason': str(err)}); _source_error(message=str(err), retryable=False, details={'url': url})
- except handlers: httpx.TimeoutException; httpx.TransportError; Exception; ValueError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: HttpDocumentSourceConfigV1; load_http_document_source_config; _load_http_document_source_config_from_path

### 10. Current support status
source_connector_observed, dependency_gated, external_service_gated, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Third-party dependency behavior and optional install state are not proven by source alone. Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/sources/http_source.py`
- symbols: HttpDocumentSourceConfigV1; HttpDocumentSourceFetchV1; is_http_document_source_spec; load_http_document_source_config; normalize_http_document_source_identity_sha; _source_error; _is_retryable_http_status; _response_header; _normalize_mime_type; _filename_from_content_disposition; _infer_filename; fetch_http_document_source; _load_http_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file; HTTP_DOCUMENT_SOURCE_KIND; _DEFAULT_TIMEOUT_S; _CONTENT_TYPE_EXTENSION_MAP


## `packages/uns-stream/src/uns_stream/sources/s3_source.py`

### 1. Path
`packages/uns-stream/src/uns_stream/sources/s3_source.py`

### 2. Current factual role
Flow-local source connector/reader module; source proves bounded local implementation only where IO calls are present.

### 3. Defined symbols
- classes: S3ObjectBodyProtocol; S3DocumentSourceClientProtocol; S3DocumentSourceConfigV1; S3DocumentSourceFetchV1
- functions: is_s3_document_source_spec; load_s3_document_source_config; normalize_s3_document_source_identity_sha; _source_error; _status_retryable; _exception_retryable; _normalize_mime_type; _infer_filename; _build_s3_document_source_client; fetch_s3_document_source; _load_s3_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file
- constants: S3_DOCUMENT_SOURCE_KIND; _CONTENT_TYPE_EXTENSION_MAP
- protocols/dataclasses/models: protocols=S3ObjectBodyProtocol; S3DocumentSourceClientProtocol; dataclasses=S3DocumentSourceConfigV1; S3DocumentSourceFetchV1; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; dataclasses import dataclass; hashlib; importlib; json; pathlib import Path; shutil; typing import Mapping,Protocol,cast; uuid import uuid4
- third-party imports: None observed from source.
- cross-package imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs; uns_stream.backends.base import PartitionBackend; uns_stream.partition.auto import partition; zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- private/internal imports: uns_stream._internal.enhanced_partition import build_explicit_partition_kwargs

### 5. Entry points
- public entrypoints: is_s3_document_source_spec; load_s3_document_source_config; normalize_s3_document_source_identity_sha; fetch_s3_document_source; normalize_uns_input_identity_sha; process_file
- internal entrypoints: _source_error; _status_retryable; _exception_retryable; _normalize_mime_type; _infer_filename; _build_s3_document_source_client; _load_s3_document_source_config_from_path; _with_fetch_provenance
- CLI/runtime entrypoints if any: _build_s3_document_source_client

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
- false-positive patterns removed: .get(; lock substring
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core import DocumentMetadata,ErrorCode,PartitionResult,PartitionStrategy,ZephyrElement,ZephyrError
- contracts produced/returned: S3DocumentSourceConfigV1; S3DocumentSourceFetchV1; S3DocumentSourceConfigV1; S3DocumentSourceFetchV1
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=None observed from source.

### 8. Error handling
- raises: ValueError("uns-stream S3 source field 'source' must be an object"); _source_error(message='uns-stream S3 source response body is missing', retryable=False, details={'bucket': config.bucket, 'key': config.key, 'version_id': config.version_id}); ValueError(f"uns-stream S3 source field 'source.{field_name}' must be a non-empty string"); ValueError(f"uns-stream S3 source field 'source.{field_name}' must be a non-empty string"); _source_error(message='uns-stream S3 source request failed', retryable=retryable, details=details); _source_error(message=str(err), retryable=False, details={'bucket': bucket, 'key': key}); _source_error(message='uns-stream S3 source client initialization failed', retryable=False, details={'bucket': config.bucket, 'key': config.key, 'version_id': config.version_id, 'exc_type': type(exc).__name__, 'exc': str(exc)})
- except handlers: ModuleNotFoundError; Exception; Exception; ValueError; Exception

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: S3DocumentSourceConfigV1; load_s3_document_source_config; _load_s3_document_source_config_from_path; botocore.config; Config; config

### 10. Current support status
source_connector_observed, local_or_adapter_only, production_not_supported_from_source

### 11. What source proves
Source proves a bounded source reader/adapter module exists with the imports and IO listed here.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests. Source module existence does not prove a hosted connector platform or live service availability.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/sources/s3_source.py`
- symbols: S3ObjectBodyProtocol; S3DocumentSourceClientProtocol; S3DocumentSourceConfigV1; S3DocumentSourceFetchV1; is_s3_document_source_spec; load_s3_document_source_config; normalize_s3_document_source_identity_sha; _source_error; _status_retryable; _exception_retryable; _normalize_mime_type; _infer_filename; _build_s3_document_source_client; fetch_s3_document_source; _load_s3_document_source_config_from_path; normalize_uns_input_identity_sha; _with_fetch_provenance; process_file; S3_DOCUMENT_SOURCE_KIND; _CONTENT_TYPE_EXTENSION_MAP


## `packages/uns-stream/src/uns_stream/types.py`

### 1. Path
`packages/uns-stream/src/uns_stream/types.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/types.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/utils.py`

### 1. Path
`packages/uns-stream/src/uns_stream/utils.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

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
unknown_needs_verification

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/utils.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/vector_staging/__init__.py`

### 1. Path
`packages/uns-stream/src/uns_stream/vector_staging/__init__.py`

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
- cross-package imports: uns_stream.vector_staging.payload import build_vector_payload_id_v1,build_vector_point_id_v1,default_vector_payload_config_v1,read_vector_payload_jsonl_v1,read_vector_payload_manifest_v1,run_vector_stager_v1,write_vector_payload_jsonl_v1,write_vector_payload_manifest_v1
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
- config-like symbols/strings: default_vector_payload_config_v1

### 10. Current support status
package_entrypoint, adapter_or_facade_observed

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Behavior/readiness requires execution or integration verification.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/vector_staging/__init__.py`
- symbols: None observed from source.


## `packages/uns-stream/src/uns_stream/vector_staging/payload.py`

### 1. Path
`packages/uns-stream/src/uns_stream/vector_staging/payload.py`

### 2. Current factual role
Source module; factual role derived from defined symbols/imports in this ledger entry.

### 3. Defined symbols
- classes: None observed from source.
- functions: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_embedded_chunks; _vector_from_embedded_chunk; _source_ref; _metadata_for_record; default_vector_payload_config_v1; build_vector_point_id_v1; build_vector_payload_id_v1; write_vector_payload_jsonl_v1; read_vector_payload_jsonl_v1; write_vector_payload_manifest_v1; read_vector_payload_manifest_v1; run_vector_stager_v1
- constants: _SUPPORTED_INPUT_ARTIFACT_KIND; _PAYLOAD_FORMAT
- protocols/dataclasses/models: protocols=None observed from source.; dataclasses=None observed from source.; TypedDict/models=None observed from source.

### 4. Imports
- stdlib imports: __future__ import annotations; collections.abc import Mapping,Sequence; hashlib; json; pathlib import Path; typing import Any,Literal,cast
- third-party imports: None observed from source.
- cross-package imports: zephyr_core.contracts.v2.embedding_contracts import EmbeddedChunkV1,validate_embedded_chunk_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunInputV1,ModuleRunOutputV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1,validate_module_run_context_v1,validate_module_run_input_v1,validate_module_run_output_v1,validate_module_run_receipt_v1; zephyr_core.contracts.v2.vector_payload_contracts import VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,VectorPayloadConfigV1,VectorPayloadManifestV1,VectorPayloadRecordV1,VectorPayloadResultV1,VectorPayloadSourceRefV1,VectorPayloadVectorV1,validate_vector_payload_config_v1,validate_vector_payload_manifest_v1,validate_vector_payload_record_v1,validate_vector_payload_result_v1
- private/internal imports: None observed from source.

### 5. Entry points
- public entrypoints: default_vector_payload_config_v1; build_vector_point_id_v1; build_vector_payload_id_v1; write_vector_payload_jsonl_v1; read_vector_payload_jsonl_v1; write_vector_payload_manifest_v1; read_vector_payload_manifest_v1; run_vector_stager_v1
- internal entrypoints: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_embedded_chunks; _vector_from_embedded_chunk; _source_ref; _metadata_for_record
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
- artifacts observed: vector_payload.jsonl; vector_payload_manifest.json
- false-positive patterns removed: .get(
- import-time side effects: definitions/imports only unless source explicitly says otherwise.
- runtime side effects: confirmed only when listed entrypoints execute.

### 7. Contracts and data shapes
- contracts imported: zephyr_core.contracts.v2.embedding_contracts import EmbeddedChunkV1,validate_embedded_chunk_v1; zephyr_core.contracts.v2.module_runtime_contracts import MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,ModuleArtifactRefV1,ModuleRunContextV1,ModuleRunInputV1,ModuleRunOutputV1,ModuleRunReceiptV1,validate_module_artifact_ref_v1,validate_module_run_context_v1,validate_module_run_input_v1,validate_module_run_output_v1,validate_module_run_receipt_v1; zephyr_core.contracts.v2.vector_payload_contracts import VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,VectorPayloadConfigV1,VectorPayloadManifestV1,VectorPayloadRecordV1,VectorPayloadResultV1,VectorPayloadSourceRefV1,VectorPayloadVectorV1,validate_vector_payload_config_v1,validate_vector_payload_manifest_v1,validate_vector_payload_record_v1,validate_vector_payload_result_v1
- contracts produced/returned: None observed from source.
- JSON/artifact/schema shapes observed: schema_versions=None observed from source.; literals=None observed from source.; artifacts=vector_payload.jsonl; vector_payload_manifest.json

### 8. Error handling
- raises: ValueError(f'Secret-like data is not allowed in vector payload {field_name}'); ValueError(f'Unsupported input_artifact_kind: {input_artifact_kind}'); TypeError('embedded_chunks input payload must resolve to a list'); ValueError('Vector payload manifest JSON must be an object'); ValueError(f'Vector payload manifest referenced vector_payload file does not exist: {vector_payload_path}'); ValueError('Vector payload manifest vector_payload_sha256 does not match vector_payload.jsonl'); ValueError('ModuleRunContextV1.module_id must be vector_stager for vector stager'); TypeError('embedded_chunks entries must be objects'); ValueError('embedded_chunks input chunk_index values must start at 0 and be contiguous'); ValueError(f'Unable to read vector_payload.jsonl: {target_path}'); ValueError(f'vector_payload.jsonl line {line_index} must be an object'); ValueError('vector_payload.jsonl vector_count does not match manifest'); ValueError('vector_payload.jsonl dimensions do not match manifest'); ValueError('vector_payload.jsonl sha256 does not match manifest'); ValueError(f'Invalid JSON in vector payload manifest: {target_path}'); ValueError(f'Unable to read vector payload manifest: {target_path}'); ValueError("embedded_chunks input payload must contain 'embedded_chunks' or 'embedding_result'"); ValueError(f'Invalid JSON in vector_payload.jsonl line {line_index}'); TypeError('embedding_result must be an object when provided')
- except handlers: OSError; json.JSONDecodeError; OSError; json.JSONDecodeError

### 9. Config/env inputs
- env vars: None observed from source.
- config-like symbols/strings: _config_sha256; default_vector_payload_config_v1; default_vector_payload_config_v1; config_sha256; config_sha256; config metadata

### 10. Current support status
diagnostics_only, vector_runtime_not_proven, production_not_supported_from_source

### 11. What source proves
Source proves the listed symbols, imports, error paths, and direct side-effect expressions exist.

### 12. What source does not prove
Does not prove production readiness, SLA, hosted platform behavior, or behavior coverage without execution tests.

### 13. Unknowns
Live network/service behavior is not proven by source alone.

### 14. Evidence references
- file: `packages/uns-stream/src/uns_stream/vector_staging/payload.py`
- symbols: _canonical_json_text; _sha256_text; _sha256_bytes; _sha256_path; _atomic_write_text; _config_sha256; _build_input_sha256; _artifact_ref_for_path; _contains_secret_like_data; _reject_secret_like_input; _normalize_embedded_chunks; _vector_from_embedded_chunk; _source_ref; _metadata_for_record; default_vector_payload_config_v1; build_vector_point_id_v1; build_vector_payload_id_v1; write_vector_payload_jsonl_v1; read_vector_payload_jsonl_v1; write_vector_payload_manifest_v1; read_vector_payload_manifest_v1; run_vector_stager_v1; _SUPPORTED_INPUT_ARTIFACT_KIND; _PAYLOAD_FORMAT
