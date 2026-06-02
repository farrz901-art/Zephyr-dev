from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION: Literal[1] = 1

ItRecordOperationV1 = Literal["insert", "update", "delete", "snapshot"]
ItReadStatusV1 = Literal["success", "partial", "failed"]
ItCheckpointKindV1 = Literal["none", "cursor", "offset", "state_token", "composite"]
ItReadBatchKindV1 = Literal["records", "checkpoint_only"]


class ItRecordEnvelopeV1(TypedDict):
    schema_version: Literal[1]
    record_id: str
    stream_id: str
    data: dict[str, Any]
    namespace: NotRequired[str]
    operation: NotRequired[ItRecordOperationV1]
    emitted_at_utc: NotRequired[str]
    primary_key_values: NotRequired[dict[str, Any]]
    cursor_values: NotRequired[dict[str, Any]]
    record_hash: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class ItStateCheckpointV1(TypedDict):
    schema_version: Literal[1]
    checkpoint_id: str
    connector_ref: str
    stream_id: str
    checkpoint_kind: ItCheckpointKindV1
    state: dict[str, Any]
    record_count: int
    namespace: NotRequired[str]
    parent_checkpoint_ref: NotRequired[str]
    emitted_at_utc: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class ItReadRequestV1(TypedDict):
    schema_version: Literal[1]
    request_id: str
    connector_ref: str
    stream_id: str
    sync_mode: str
    namespace: NotRequired[str]
    catalog_id: NotRequired[str]
    actor_ref: NotRequired[str]
    workspace_ref: NotRequired[str]
    credential_ref: NotRequired[str]
    policy_context_ref: NotRequired[str]
    checkpoint_ref: NotRequired[str]
    limit: NotRequired[int]
    metadata: NotRequired[dict[str, Any]]


class ItReadBatchV1(TypedDict):
    schema_version: Literal[1]
    batch_id: str
    request: ItReadRequestV1
    stream_id: str
    records: list[ItRecordEnvelopeV1]
    is_final: bool
    checkpoint: NotRequired[ItStateCheckpointV1]
    batch_kind: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class ItReadResultV1(TypedDict):
    schema_version: Literal[1]
    request: ItReadRequestV1
    status: ItReadStatusV1
    batches: list[ItReadBatchV1]
    final_checkpoint: NotRequired[ItStateCheckpointV1]
    errors: NotRequired[list[dict[str, Any]]]
    warnings: NotRequired[list[str]]
    metadata: NotRequired[dict[str, Any]]


_OPERATIONS: set[str] = {"insert", "update", "delete", "snapshot"}
_STATUSES: set[str] = {"success", "partial", "failed"}
_CHECKPOINT_KINDS: set[str] = {"none", "cursor", "offset", "state_token", "composite"}
_SYNC_MODES: set[str] = {"full_refresh", "incremental"}
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]*$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SECRET_KEY_MARKERS = ("api_key", "token", "secret", "password", "bearer", "authorization")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization", "password", "secret token")
_CREDENTIAL_DATA_KEYS = {"api_key", "token", "secret", "password", "bearer", "authorization"}
_RECORD_KEYS = {
    "schema_version",
    "record_id",
    "stream_id",
    "data",
    "namespace",
    "operation",
    "emitted_at_utc",
    "primary_key_values",
    "cursor_values",
    "record_hash",
    "metadata",
}
_CHECKPOINT_KEYS = {
    "schema_version",
    "checkpoint_id",
    "connector_ref",
    "stream_id",
    "checkpoint_kind",
    "state",
    "record_count",
    "namespace",
    "parent_checkpoint_ref",
    "emitted_at_utc",
    "metadata",
}
_REQUEST_KEYS = {
    "schema_version",
    "request_id",
    "connector_ref",
    "stream_id",
    "sync_mode",
    "namespace",
    "catalog_id",
    "actor_ref",
    "workspace_ref",
    "credential_ref",
    "policy_context_ref",
    "checkpoint_ref",
    "limit",
    "metadata",
}
_BATCH_KEYS = {
    "schema_version",
    "batch_id",
    "request",
    "stream_id",
    "records",
    "is_final",
    "checkpoint",
    "batch_kind",
    "metadata",
}
_RESULT_KEYS = {
    "schema_version",
    "request",
    "status",
    "batches",
    "final_checkpoint",
    "errors",
    "warnings",
    "metadata",
}


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise TypeError(f"IT structured read payload is not JSON-serializable: {exc}") from exc


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_schema_version(payload: Mapping[str, object], *, field_name: str) -> None:
    if payload.get("schema_version") != IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION:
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


def _validate_path_safe_id(value: str, *, field_name: str) -> str:
    if not _ID_RE.fullmatch(value):
        raise ValueError(f"{field_name} must be path-safe")
    return value


def _validate_optional_path_safe_ref(payload: Mapping[str, object], key: str) -> str | None:
    value = _optional_str(payload, key)
    if value is None:
        return None
    return _validate_path_safe_id(value, field_name=key)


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


def _require_mapping(payload: Mapping[str, object], key: str) -> dict[str, Any]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise ValueError(f"{key} must be an object")
    data = dict(cast("Mapping[str, Any]", value))
    _canonical_json_text(data)
    return data


def _optional_clean_mapping(payload: Mapping[str, object], key: str) -> dict[str, Any] | None:
    if key not in payload:
        return None
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise ValueError(f"{key} must be an object when present")
    data = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(data):
        raise ValueError(f"{key} must not contain secret-like data")
    _canonical_json_text(data)
    return data


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{key} must be an integer")
    return value


def _optional_int(payload: Mapping[str, object], key: str) -> int | None:
    if key not in payload:
        return None
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise ValueError(f"{key} must be an integer when present")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise ValueError(f"{key} must be a boolean")
    return value


def _require_mapping_sequence(value: object, *, field_name: str) -> list[Mapping[str, object]]:
    if not isinstance(value, list):
        raise ValueError(f"{field_name} must be a list")
    result: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise ValueError(f"{field_name} entries must be objects")
        result.append(cast("Mapping[str, object]", item))
    return result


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


def validate_it_record_envelope_v1(payload: Mapping[str, object]) -> ItRecordEnvelopeV1:
    _reject_unknown_keys(payload, allowed_keys=_RECORD_KEYS, field_name="IT record envelope")
    _require_schema_version(payload, field_name="IT record envelope")
    record_id = _validate_path_safe_id(_require_str(payload, "record_id"), field_name="record_id")
    stream_id = _validate_path_safe_id(_require_str(payload, "stream_id"), field_name="stream_id")
    data = _require_mapping(payload, "data")
    credential_keys = {str(key).lower() for key in data} & _CREDENTIAL_DATA_KEYS
    if credential_keys:
        raise ValueError(f"data contains credential-like top-level keys: {sorted(credential_keys)}")
    record: ItRecordEnvelopeV1 = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "record_id": record_id,
        "stream_id": stream_id,
        "data": data,
    }
    namespace = _optional_str(payload, "namespace")
    if namespace is not None:
        record["namespace"] = namespace
    operation = _optional_str(payload, "operation")
    if operation is not None:
        if operation not in _OPERATIONS:
            raise ValueError("operation must be supported")
        record["operation"] = cast("ItRecordOperationV1", operation)
    emitted_at_utc = _optional_str(payload, "emitted_at_utc")
    if emitted_at_utc is not None:
        record["emitted_at_utc"] = emitted_at_utc
    primary_key_values = _optional_clean_mapping(payload, "primary_key_values")
    if primary_key_values is not None:
        record["primary_key_values"] = primary_key_values
    cursor_values = _optional_clean_mapping(payload, "cursor_values")
    if cursor_values is not None:
        record["cursor_values"] = cursor_values
    record_hash = _optional_str(payload, "record_hash")
    if record_hash is not None:
        if not _SHA256_RE.fullmatch(record_hash):
            raise ValueError("record_hash must be lowercase sha256")
        record["record_hash"] = record_hash
    metadata = _optional_metadata(payload)
    if metadata is not None:
        record["metadata"] = metadata
    return record


def validate_it_state_checkpoint_v1(payload: Mapping[str, object]) -> ItStateCheckpointV1:
    _reject_unknown_keys(payload, allowed_keys=_CHECKPOINT_KEYS, field_name="IT state checkpoint")
    _require_schema_version(payload, field_name="IT state checkpoint")
    checkpoint_id = _validate_path_safe_id(
        _require_str(payload, "checkpoint_id"),
        field_name="checkpoint_id",
    )
    connector_ref = _validate_path_safe_id(
        _require_str(payload, "connector_ref"),
        field_name="connector_ref",
    )
    stream_id = _validate_path_safe_id(_require_str(payload, "stream_id"), field_name="stream_id")
    checkpoint_kind = _require_str(payload, "checkpoint_kind")
    if checkpoint_kind not in _CHECKPOINT_KINDS:
        raise ValueError("checkpoint_kind must be supported")
    state = _require_mapping(payload, "state")
    if _contains_secret_like_data(state):
        raise ValueError("state must not contain secret-like data")
    record_count = _require_int(payload, "record_count")
    if record_count < 0:
        raise ValueError("record_count must be >= 0")
    checkpoint: ItStateCheckpointV1 = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "checkpoint_id": checkpoint_id,
        "connector_ref": connector_ref,
        "stream_id": stream_id,
        "checkpoint_kind": cast("ItCheckpointKindV1", checkpoint_kind),
        "state": state,
        "record_count": record_count,
    }
    namespace = _optional_str(payload, "namespace")
    if namespace is not None:
        checkpoint["namespace"] = namespace
    parent_checkpoint_ref = _validate_optional_path_safe_ref(payload, "parent_checkpoint_ref")
    if parent_checkpoint_ref is not None:
        checkpoint["parent_checkpoint_ref"] = parent_checkpoint_ref
    emitted_at_utc = _optional_str(payload, "emitted_at_utc")
    if emitted_at_utc is not None:
        checkpoint["emitted_at_utc"] = emitted_at_utc
    metadata = _optional_metadata(payload)
    if metadata is not None:
        checkpoint["metadata"] = metadata
    return checkpoint


def validate_it_read_request_v1(payload: Mapping[str, object]) -> ItReadRequestV1:
    _reject_unknown_keys(payload, allowed_keys=_REQUEST_KEYS, field_name="IT read request")
    _require_schema_version(payload, field_name="IT read request")
    request_id = _validate_path_safe_id(
        _require_str(payload, "request_id"),
        field_name="request_id",
    )
    connector_ref = _validate_path_safe_id(
        _require_str(payload, "connector_ref"),
        field_name="connector_ref",
    )
    stream_id = _validate_path_safe_id(_require_str(payload, "stream_id"), field_name="stream_id")
    sync_mode = _require_str(payload, "sync_mode")
    if sync_mode not in _SYNC_MODES:
        raise ValueError("sync_mode must be full_refresh or incremental")
    request: ItReadRequestV1 = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "request_id": request_id,
        "connector_ref": connector_ref,
        "stream_id": stream_id,
        "sync_mode": sync_mode,
    }
    namespace = _optional_str(payload, "namespace")
    if namespace is not None:
        request["namespace"] = namespace
    catalog_id = _validate_optional_path_safe_ref(payload, "catalog_id")
    if catalog_id is not None:
        request["catalog_id"] = catalog_id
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
    checkpoint_ref = _validate_optional_path_safe_ref(payload, "checkpoint_ref")
    if checkpoint_ref is not None:
        request["checkpoint_ref"] = checkpoint_ref
    limit = _optional_int(payload, "limit")
    if limit is not None:
        if limit <= 0:
            raise ValueError("limit must be > 0")
        request["limit"] = limit
    metadata = _optional_metadata(payload)
    if metadata is not None:
        request["metadata"] = metadata
    return request


def validate_it_read_batch_v1(payload: Mapping[str, object]) -> ItReadBatchV1:
    _reject_unknown_keys(payload, allowed_keys=_BATCH_KEYS, field_name="IT read batch")
    _require_schema_version(payload, field_name="IT read batch")
    batch_id = _validate_path_safe_id(_require_str(payload, "batch_id"), field_name="batch_id")
    request_payload = payload.get("request")
    if not isinstance(request_payload, Mapping):
        raise ValueError("request must be an object")
    request = validate_it_read_request_v1(cast("Mapping[str, object]", request_payload))
    stream_id = _validate_path_safe_id(_require_str(payload, "stream_id"), field_name="stream_id")
    if request["stream_id"] != stream_id:
        raise ValueError("request.stream_id must match batch stream_id")
    records = [
        validate_it_record_envelope_v1(record)
        for record in _require_mapping_sequence(payload.get("records"), field_name="records")
    ]
    for record in records:
        if record["stream_id"] != stream_id:
            raise ValueError("record stream_id must match batch stream_id")
    batch: ItReadBatchV1 = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "batch_id": batch_id,
        "request": request,
        "stream_id": stream_id,
        "records": records,
        "is_final": _require_bool(payload, "is_final"),
    }
    checkpoint_payload = payload.get("checkpoint")
    if checkpoint_payload is not None:
        if not isinstance(checkpoint_payload, Mapping):
            raise ValueError("checkpoint must be an object when present")
        checkpoint = validate_it_state_checkpoint_v1(
            cast("Mapping[str, object]", checkpoint_payload)
        )
        if checkpoint["stream_id"] != stream_id:
            raise ValueError("checkpoint stream_id must match batch stream_id")
        batch["checkpoint"] = checkpoint
    batch_kind = _optional_str(payload, "batch_kind")
    if batch_kind is not None:
        batch["batch_kind"] = batch_kind
    metadata = _optional_metadata(payload)
    if metadata is not None:
        batch["metadata"] = metadata
    return batch


def validate_it_read_result_v1(payload: Mapping[str, object]) -> ItReadResultV1:
    _reject_unknown_keys(payload, allowed_keys=_RESULT_KEYS, field_name="IT read result")
    _require_schema_version(payload, field_name="IT read result")
    request_payload = payload.get("request")
    if not isinstance(request_payload, Mapping):
        raise ValueError("request must be an object")
    request = validate_it_read_request_v1(cast("Mapping[str, object]", request_payload))
    status = _require_str(payload, "status")
    if status not in _STATUSES:
        raise ValueError("status must be supported")
    batches = [
        validate_it_read_batch_v1(batch)
        for batch in _require_mapping_sequence(payload.get("batches"), field_name="batches")
    ]
    for batch in batches:
        if batch["stream_id"] != request["stream_id"]:
            raise ValueError("batch stream_id must match result request stream_id")
    result: ItReadResultV1 = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "request": request,
        "status": cast("ItReadStatusV1", status),
        "batches": batches,
    }
    final_checkpoint_payload = payload.get("final_checkpoint")
    final_checkpoint: ItStateCheckpointV1 | None = None
    if final_checkpoint_payload is not None:
        if not isinstance(final_checkpoint_payload, Mapping):
            raise ValueError("final_checkpoint must be an object when present")
        final_checkpoint = validate_it_state_checkpoint_v1(
            cast("Mapping[str, object]", final_checkpoint_payload)
        )
        if final_checkpoint["stream_id"] != request["stream_id"]:
            raise ValueError("final_checkpoint stream_id must match request stream_id")
        result["final_checkpoint"] = final_checkpoint
    errors = _validate_error_list(payload)
    if status == "success" and not batches and final_checkpoint is None:
        raise ValueError("successful read result requires batches or final_checkpoint")
    if status == "failed" and not errors:
        raise ValueError("failed read result requires errors")
    if errors is not None:
        result["errors"] = errors
    warnings = _validate_warning_list(payload)
    if warnings is not None:
        result["warnings"] = warnings
    metadata = _optional_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result


def canonical_it_record_envelope_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_record_envelope_v1(payload))


def canonical_it_state_checkpoint_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_state_checkpoint_v1(payload))


def canonical_it_read_request_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_read_request_v1(payload))


def canonical_it_read_batch_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_read_batch_v1(payload))


def canonical_it_read_result_json_v1(payload: Mapping[str, object]) -> str:
    return _canonical_json_text(validate_it_read_result_v1(payload))


def sha256_it_record_envelope_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_it_record_envelope_json_v1(payload))


def sha256_it_state_checkpoint_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_it_state_checkpoint_json_v1(payload))


def sha256_it_read_request_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_it_read_request_json_v1(payload))


def sha256_it_read_batch_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_it_read_batch_json_v1(payload))


def sha256_it_read_result_v1(payload: Mapping[str, object]) -> str:
    return _sha256_text(canonical_it_read_result_json_v1(payload))


__all__ = [
    "IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION",
    "ItCheckpointKindV1",
    "ItReadBatchKindV1",
    "ItReadBatchV1",
    "ItReadRequestV1",
    "ItReadResultV1",
    "ItReadStatusV1",
    "ItRecordEnvelopeV1",
    "ItRecordOperationV1",
    "ItStateCheckpointV1",
    "canonical_it_read_batch_json_v1",
    "canonical_it_read_request_json_v1",
    "canonical_it_read_result_json_v1",
    "canonical_it_record_envelope_json_v1",
    "canonical_it_state_checkpoint_json_v1",
    "sha256_it_read_batch_v1",
    "sha256_it_read_request_v1",
    "sha256_it_read_result_v1",
    "sha256_it_record_envelope_v1",
    "sha256_it_state_checkpoint_v1",
    "validate_it_read_batch_v1",
    "validate_it_read_request_v1",
    "validate_it_read_result_v1",
    "validate_it_record_envelope_v1",
    "validate_it_state_checkpoint_v1",
]
