from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Any, Literal, NotRequired, TypedDict, cast

IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

ItStreamFieldTypeV1 = Literal["string", "integer", "number", "boolean", "object", "array", "null"]
ItStreamSyncModeV1 = Literal["full_refresh", "incremental"]
ItStreamCursorKindV1 = Literal["none", "cursor", "updated_at", "offset", "state_token"]
ItStreamPrimaryKeyKindV1 = Literal["none", "single", "composite"]
ItDiscoverStatusV1 = Literal["success", "partial", "failed"]


class ItStreamFieldV1(TypedDict):
    name: str
    type: ItStreamFieldTypeV1
    nullable: NotRequired[bool]
    required: NotRequired[bool]
    description: NotRequired[str]
    items: NotRequired[dict[str, Any]]
    properties: NotRequired[dict[str, Any]]
    metadata: NotRequired[dict[str, Any]]


class ItStreamSchemaV1(TypedDict):
    schema_version: Literal[1]
    fields: list[ItStreamFieldV1]
    json_schema: NotRequired[dict[str, Any]]
    metadata: NotRequired[dict[str, Any]]


class ItStreamV1(TypedDict):
    schema_version: Literal[1]
    stream_id: str
    name: str
    schema: ItStreamSchemaV1
    supported_sync_modes: list[ItStreamSyncModeV1]
    namespace: NotRequired[str]
    primary_key: NotRequired[list[str]]
    cursor_field: NotRequired[list[str]]
    cursor_kind: NotRequired[ItStreamCursorKindV1]
    source_defined_cursor: NotRequired[bool]
    source_defined_primary_key: NotRequired[bool]
    metadata: NotRequired[dict[str, Any]]


class ItCatalogV1(TypedDict):
    schema_version: Literal[1]
    catalog_id: str
    connector_ref: str
    streams: list[ItStreamV1]
    discovered_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class ItDiscoverRequestV1(TypedDict):
    schema_version: Literal[1]
    request_id: str
    connector_ref: str
    actor_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class ItDiscoverResultV1(TypedDict):
    schema_version: Literal[1]
    request: ItDiscoverRequestV1
    status: ItDiscoverStatusV1
    catalog: ItCatalogV1 | None
    errors: NotRequired[list[dict[str, Any]]]
    warnings: NotRequired[list[str]]
    metadata: NotRequired[dict[str, Any]]


_FIELD_TYPES: set[str] = {"string", "integer", "number", "boolean", "object", "array", "null"}
_SYNC_MODES: set[str] = {"full_refresh", "incremental"}
_CURSOR_KINDS: set[str] = {"none", "cursor", "updated_at", "offset", "state_token"}
_DISCOVER_STATUSES: set[str] = {"success", "partial", "failed"}
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$")
_SECRET_KEY_MARKERS = ("api_key", "token", "secret", "password", "bearer", "authorization")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization", "password", "secret token")
_FIELD_KEYS = {
    "name",
    "type",
    "nullable",
    "required",
    "description",
    "items",
    "properties",
    "metadata",
}
_SCHEMA_KEYS = {"schema_version", "fields", "json_schema", "metadata"}
_STREAM_KEYS = {
    "schema_version",
    "stream_id",
    "name",
    "schema",
    "supported_sync_modes",
    "namespace",
    "primary_key",
    "cursor_field",
    "cursor_kind",
    "source_defined_cursor",
    "source_defined_primary_key",
    "metadata",
}
_CATALOG_KEYS = {
    "schema_version",
    "catalog_id",
    "connector_ref",
    "streams",
    "discovered_at_utc",
    "metadata",
}
_REQUEST_KEYS = {
    "schema_version",
    "request_id",
    "connector_ref",
    "actor_ref",
    "workspace_ref",
    "credential_ref",
    "policy_context_ref",
    "metadata",
}
_RESULT_KEYS = {"schema_version", "request", "status", "catalog", "errors", "warnings", "metadata"}


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise TypeError(f"IT structured sync payload is not JSON-serializable: {exc}") from exc


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION:
        raise ValueError(f"{field_name} schema_version must be 1")


def _reject_unknown_keys(
    payload: Mapping[str, object],
    *,
    allowed_keys: set[str],
    field_name: str,
) -> None:
    unknown = set(payload) - allowed_keys
    if unknown:
        raise ValueError(f"{field_name} contains unknown keys: {sorted(unknown)}")


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{key} must be a non-empty string")
    return value


def _optional_str(payload: Mapping[str, object], key: str) -> str | None:
    if key not in payload:
        return None
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{key} must be a non-empty string when present")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise ValueError(f"{key} must be a boolean")
    return value


def _validate_path_safe_id(value: str, *, field_name: str) -> str:
    if not _ID_RE.fullmatch(value):
        raise ValueError(f"{field_name} must be path-safe")
    return value


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        for key, item in mapping.items():
            key_text = str(key).lower()
            if any(marker in key_text for marker in _SECRET_KEY_MARKERS):
                return True
            if _contains_secret_like_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_secret_like_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _SECRET_VALUE_MARKERS)
    return False


def _optional_metadata(
    payload: Mapping[str, object],
    key: str = "metadata",
) -> dict[str, Any] | None:
    if key not in payload:
        return None
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise ValueError(f"{key} must be an object when present")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"{key} must not contain secret-like data")
    return metadata


def _optional_object(payload: Mapping[str, object], key: str) -> dict[str, Any] | None:
    if key not in payload:
        return None
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise ValueError(f"{key} must be an object when present")
    data = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(data):
        raise ValueError(f"{key} must not contain secret-like data")
    return data


def _optional_str_list(payload: Mapping[str, object], key: str) -> list[str] | None:
    if key not in payload:
        return None
    value = payload.get(key)
    if not isinstance(value, list):
        raise ValueError(f"{key} must be a list when present")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{key} entries must be non-empty strings")
        result.append(item)
    return result


def _require_mapping_sequence(value: object, *, field_name: str) -> list[Mapping[str, object]]:
    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list")
    result: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise ValueError(f"{field_name} entries must be objects")
        result.append(cast("Mapping[str, object]", item))
    return result


def _require_str_sequence(value: object, *, field_name: str) -> list[str]:
    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list")
    result: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{field_name} entries must be non-empty strings")
        result.append(item)
    if not result:
        raise ValueError(f"{field_name} must not be empty")
    return result


def _validate_unique(values: Sequence[str], *, field_name: str) -> None:
    if len(set(values)) != len(values):
        raise ValueError(f"{field_name} entries must be unique")


def validate_it_stream_field_v1(payload: Mapping[str, object]) -> ItStreamFieldV1:
    _reject_unknown_keys(payload, allowed_keys=_FIELD_KEYS, field_name="IT stream field")
    name = _require_str(payload, "name")
    field_type = _require_str(payload, "type")
    if field_type not in _FIELD_TYPES:
        raise ValueError("field type must be supported")
    field: ItStreamFieldV1 = {
        "name": name,
        "type": cast("ItStreamFieldTypeV1", field_type),
    }
    if "nullable" in payload:
        field["nullable"] = _require_bool(payload, "nullable")
    if "required" in payload:
        field["required"] = _require_bool(payload, "required")
    description = _optional_str(payload, "description")
    if description is not None:
        field["description"] = description
    items = _optional_object(payload, "items")
    if items is not None:
        field["items"] = items
    properties = _optional_object(payload, "properties")
    if properties is not None:
        field["properties"] = properties
    metadata = _optional_metadata(payload)
    if metadata is not None:
        field["metadata"] = metadata
    return field


def validate_it_stream_schema_v1(payload: Mapping[str, object]) -> ItStreamSchemaV1:
    _reject_unknown_keys(payload, allowed_keys=_SCHEMA_KEYS, field_name="IT stream schema")
    _require_schema_version(payload, field_name="IT stream schema")
    raw_fields = _require_mapping_sequence(payload.get("fields"), field_name="fields")
    if not raw_fields:
        raise ValueError("fields must not be empty")
    fields = [validate_it_stream_field_v1(field) for field in raw_fields]
    _validate_unique([field["name"] for field in fields], field_name="field name")
    schema: ItStreamSchemaV1 = {
        "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
        "fields": fields,
    }
    json_schema = _optional_object(payload, "json_schema")
    if json_schema is not None:
        schema["json_schema"] = json_schema
    metadata = _optional_metadata(payload)
    if metadata is not None:
        schema["metadata"] = metadata
    return schema


def _validate_field_refs(
    *,
    field_names: set[str],
    refs: Sequence[str] | None,
    field_name: str,
) -> list[str] | None:
    if refs is None:
        return None
    for ref in refs:
        if ref not in field_names:
            raise ValueError(f"{field_name} entries must reference schema fields")
    return list(refs)


def validate_it_stream_v1(payload: Mapping[str, object]) -> ItStreamV1:
    _reject_unknown_keys(payload, allowed_keys=_STREAM_KEYS, field_name="IT stream")
    _require_schema_version(payload, field_name="IT stream")
    stream_id = _validate_path_safe_id(_require_str(payload, "stream_id"), field_name="stream_id")
    name = _require_str(payload, "name")
    schema_payload = payload.get("schema")
    if not isinstance(schema_payload, Mapping):
        raise ValueError("schema must be an object")
    schema = validate_it_stream_schema_v1(cast("Mapping[str, object]", schema_payload))
    sync_modes = _require_str_sequence(
        payload.get("supported_sync_modes"),
        field_name="supported_sync_modes",
    )
    for mode in sync_modes:
        if mode not in _SYNC_MODES:
            raise ValueError("supported_sync_modes entries must be supported")
    _validate_unique(sync_modes, field_name="supported_sync_modes")
    cursor_kind_raw = _optional_str(payload, "cursor_kind")
    if cursor_kind_raw is not None and cursor_kind_raw not in _CURSOR_KINDS:
        raise ValueError("cursor_kind must be supported")
    field_names = {field["name"] for field in schema["fields"]}
    primary_key = _validate_field_refs(
        field_names=field_names,
        refs=_optional_str_list(payload, "primary_key"),
        field_name="primary_key",
    )
    cursor_field = _validate_field_refs(
        field_names=field_names,
        refs=_optional_str_list(payload, "cursor_field"),
        field_name="cursor_field",
    )
    if (
        "incremental" in sync_modes
        and cursor_kind_raw is not None
        and cursor_kind_raw != "none"
        and not cursor_field
    ):
        raise ValueError("incremental streams with cursor_kind require cursor_field")
    stream: ItStreamV1 = {
        "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
        "stream_id": stream_id,
        "name": name,
        "schema": schema,
        "supported_sync_modes": cast("list[ItStreamSyncModeV1]", sync_modes),
    }
    namespace = _optional_str(payload, "namespace")
    if namespace is not None:
        stream["namespace"] = namespace
    if primary_key is not None:
        stream["primary_key"] = primary_key
    if cursor_field is not None:
        stream["cursor_field"] = cursor_field
    if cursor_kind_raw is not None:
        stream["cursor_kind"] = cast("ItStreamCursorKindV1", cursor_kind_raw)
    if "source_defined_cursor" in payload:
        stream["source_defined_cursor"] = _require_bool(payload, "source_defined_cursor")
    if "source_defined_primary_key" in payload:
        stream["source_defined_primary_key"] = _require_bool(
            payload,
            "source_defined_primary_key",
        )
    metadata = _optional_metadata(payload)
    if metadata is not None:
        stream["metadata"] = metadata
    return stream


def validate_it_catalog_v1(payload: Mapping[str, object]) -> ItCatalogV1:
    _reject_unknown_keys(payload, allowed_keys=_CATALOG_KEYS, field_name="IT catalog")
    _require_schema_version(payload, field_name="IT catalog")
    catalog_id = _validate_path_safe_id(
        _require_str(payload, "catalog_id"),
        field_name="catalog_id",
    )
    connector_ref = _validate_path_safe_id(
        _require_str(payload, "connector_ref"),
        field_name="connector_ref",
    )
    stream_payloads = _require_mapping_sequence(payload.get("streams"), field_name="streams")
    streams = [validate_it_stream_v1(stream) for stream in stream_payloads]
    stream_ids = [stream["stream_id"] for stream in streams]
    _validate_unique(stream_ids, field_name="stream_id")
    catalog: ItCatalogV1 = {
        "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
        "catalog_id": catalog_id,
        "connector_ref": connector_ref,
        "streams": streams,
    }
    discovered_at_utc = _optional_str(payload, "discovered_at_utc")
    if discovered_at_utc is not None:
        catalog["discovered_at_utc"] = discovered_at_utc
    metadata = _optional_metadata(payload)
    if metadata is not None:
        catalog["metadata"] = metadata
    return catalog


def validate_it_discover_request_v1(payload: Mapping[str, object]) -> ItDiscoverRequestV1:
    _reject_unknown_keys(payload, allowed_keys=_REQUEST_KEYS, field_name="IT discover request")
    _require_schema_version(payload, field_name="IT discover request")
    request_id = _validate_path_safe_id(
        _require_str(payload, "request_id"),
        field_name="request_id",
    )
    connector_ref = _validate_path_safe_id(
        _require_str(payload, "connector_ref"),
        field_name="connector_ref",
    )
    request: ItDiscoverRequestV1 = {
        "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
        "request_id": request_id,
        "connector_ref": connector_ref,
    }
    actor_ref = _optional_str(payload, "actor_ref")
    if actor_ref is not None:
        request["actor_ref"] = actor_ref
    workspace_ref = _optional_str(payload, "workspace_ref")
    if workspace_ref is not None:
        request["workspace_ref"] = workspace_ref
    credential_ref = _optional_str(payload, "credential_ref")
    if credential_ref is not None:
        request["credential_ref"] = credential_ref
    policy_context_ref = _optional_str(payload, "policy_context_ref")
    if policy_context_ref is not None:
        request["policy_context_ref"] = policy_context_ref
    metadata = _optional_metadata(payload)
    if metadata is not None:
        request["metadata"] = metadata
    return request


def _validate_error_list(payload: Mapping[str, object]) -> list[dict[str, Any]] | None:
    if "errors" not in payload:
        return None
    value = payload.get("errors")
    if not isinstance(value, list):
        raise ValueError("errors must be a list when present")
    errors: list[dict[str, Any]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise ValueError("errors entries must be objects")
        error = dict(cast("Mapping[str, Any]", item))
        if _contains_secret_like_data(error):
            raise ValueError("errors must not contain secret-like data")
        errors.append(error)
    return errors


def _validate_warning_list(payload: Mapping[str, object]) -> list[str] | None:
    if "warnings" not in payload:
        return None
    value = payload.get("warnings")
    if not isinstance(value, list):
        raise ValueError("warnings must be a list when present")
    warnings: list[str] = []
    for item in cast("list[object]", value):
        if not isinstance(item, str):
            raise ValueError("warnings entries must be strings")
        warnings.append(item)
    return warnings


def validate_it_discover_result_v1(payload: Mapping[str, object]) -> ItDiscoverResultV1:
    _reject_unknown_keys(payload, allowed_keys=_RESULT_KEYS, field_name="IT discover result")
    _require_schema_version(payload, field_name="IT discover result")
    request_payload = payload.get("request")
    if not isinstance(request_payload, Mapping):
        raise ValueError("request must be an object")
    request = validate_it_discover_request_v1(cast("Mapping[str, object]", request_payload))
    status = _require_str(payload, "status")
    if status not in _DISCOVER_STATUSES:
        raise ValueError("status must be supported")
    catalog_payload = payload.get("catalog")
    catalog = None
    if catalog_payload is not None:
        if not isinstance(catalog_payload, Mapping):
            raise ValueError("catalog must be an object or null")
        catalog = validate_it_catalog_v1(cast("Mapping[str, object]", catalog_payload))
    errors = _validate_error_list(payload)
    if status == "success" and catalog is None:
        raise ValueError("successful discover result requires catalog")
    if status == "failed" and not errors:
        raise ValueError("failed discover result requires errors")
    result: ItDiscoverResultV1 = {
        "schema_version": IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION,
        "request": request,
        "status": cast("ItDiscoverStatusV1", status),
        "catalog": catalog,
    }
    if errors is not None:
        result["errors"] = errors
    warnings = _validate_warning_list(payload)
    if warnings is not None:
        result["warnings"] = warnings
    metadata = _optional_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def canonical_it_stream_schema_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_stream_schema_v1(payload))


def canonical_it_stream_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_stream_v1(payload))


def canonical_it_catalog_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_catalog_v1(payload))


def canonical_it_discover_result_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_discover_result_v1(payload))


def sha256_it_stream_schema_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_it_stream_schema_json_v1(payload))


def sha256_it_catalog_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_it_catalog_json_v1(payload))


def sha256_it_discover_result_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_it_discover_result_json_v1(payload))


__all__ = [
    "IT_STRUCTURED_SYNC_CONTRACT_SCHEMA_VERSION",
    "ItCatalogV1",
    "ItDiscoverRequestV1",
    "ItDiscoverResultV1",
    "ItDiscoverStatusV1",
    "ItStreamCursorKindV1",
    "ItStreamFieldTypeV1",
    "ItStreamFieldV1",
    "ItStreamPrimaryKeyKindV1",
    "ItStreamSchemaV1",
    "ItStreamSyncModeV1",
    "ItStreamV1",
    "canonical_it_catalog_json_v1",
    "canonical_it_discover_result_json_v1",
    "canonical_it_stream_json_v1",
    "canonical_it_stream_schema_json_v1",
    "sha256_it_catalog_v1",
    "sha256_it_discover_result_v1",
    "sha256_it_stream_schema_v1",
    "validate_it_catalog_v1",
    "validate_it_discover_request_v1",
    "validate_it_discover_result_v1",
    "validate_it_stream_field_v1",
    "validate_it_stream_schema_v1",
    "validate_it_stream_v1",
]
