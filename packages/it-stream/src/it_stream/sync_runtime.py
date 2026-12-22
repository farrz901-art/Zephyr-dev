from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, cast

from it_stream.service import ItProcessResultV1, ItRecordV1
from it_stream.structured_read_contracts import (
    IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
    ItReadBatchV1,
    ItReadRequestV1,
    ItReadResultV1,
    ItRecordEnvelopeV1,
    ItRecordOperationV1,
    ItStateCheckpointV1,
    validate_it_read_batch_v1,
    validate_it_read_request_v1,
    validate_it_read_result_v1,
    validate_it_record_envelope_v1,
    validate_it_state_checkpoint_v1,
)

ItSyncModeV1 = Literal["full_refresh", "incremental"]

_SUPPORTED_OPERATIONS = {"insert", "update", "delete", "snapshot"}
_DEFAULT_BATCH_SIZE = 1000


class ItSyncRuntimeError(ValueError):
    """Raised when sync runtime inputs would produce unsafe or ambiguous state."""


@dataclass(frozen=True, slots=True)
class ItSyncCursorV1:
    cursor: str | None


@dataclass(frozen=True, slots=True)
class ItSyncPlanV1:
    request: ItReadRequestV1
    sync_mode: ItSyncModeV1
    cursor_field: str | None
    previous_cursor: str | None
    primary_key_fields: tuple[str, ...]
    batch_size: int


@dataclass(frozen=True, slots=True)
class ItSyncRuntimeSummaryV1:
    included_record_count: int
    batch_count: int
    final_cursor: str | None


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise ItSyncRuntimeError(f"IT sync payload is not JSON-serializable: {exc}") from exc


def _sha256_payload(payload: object) -> str:
    return hashlib.sha256(_canonical_json_text(payload).encode("utf-8")).hexdigest()


def _stable_ref(prefix: str, payload: object) -> str:
    return f"{prefix}_{_sha256_payload(payload)}"


def _validate_non_empty_ref(value: str, *, field_name: str) -> str:
    if not value.strip():
        raise ItSyncRuntimeError(f"{field_name} must be non-empty")
    return value


def _validate_optional_ref(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    return _validate_non_empty_ref(value, field_name=field_name)


def _validate_batch_size(batch_size: int) -> int:
    if type(batch_size) is not int or batch_size <= 0:
        raise ItSyncRuntimeError("batch_size must be an int > 0")
    return batch_size


def _copy_record_data(record: ItRecordV1) -> dict[str, Any]:
    data = dict(cast("Mapping[str, Any]", record.data))
    _canonical_json_text(data)
    return data


def _string_cursor(value: object) -> str:
    if isinstance(value, str):
        if not value.strip():
            raise ItSyncRuntimeError("cursor value must be non-empty")
        return value
    if isinstance(value, int | float) and not isinstance(value, bool):
        return str(value)
    raise ItSyncRuntimeError("cursor value must be a string or number")


def _cursor_for_record(
    *,
    record: ItRecordV1,
    data: Mapping[str, Any],
    cursor_field: str | None,
) -> str | None:
    if cursor_field is not None:
        if cursor_field not in data:
            return None
        return _string_cursor(data[cursor_field])
    if record.emitted_at is not None:
        return _string_cursor(record.emitted_at)
    return None


def _primary_key_values(
    *,
    data: Mapping[str, Any],
    primary_key_fields: Sequence[str],
) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for field in primary_key_fields:
        if field in data:
            values[field] = data[field]
    _canonical_json_text(values)
    return values


def _record_id_for_record(
    *,
    stream_id: str,
    record_index: int,
    data: Mapping[str, Any],
    primary_key_fields: Sequence[str],
) -> str:
    primary_key_values = _primary_key_values(data=data, primary_key_fields=primary_key_fields)
    if primary_key_fields and len(primary_key_values) == len(primary_key_fields):
        return _stable_ref("it_record", {"stream_id": stream_id, "primary_key": primary_key_values})
    return _stable_ref(
        "it_record",
        {"stream_id": stream_id, "record_index": record_index, "data_hash": _sha256_payload(data)},
    )


def _operation_for_record(
    *,
    data: Mapping[str, Any],
    sync_mode: ItSyncModeV1,
) -> ItRecordOperationV1:
    operation = data.get("operation")
    if isinstance(operation, str) and operation in _SUPPORTED_OPERATIONS:
        return cast("ItRecordOperationV1", operation)
    if sync_mode == "incremental":
        return "update"
    return "snapshot"


def build_it_read_request_v1(
    *,
    request_id: str,
    connector_ref: str,
    stream_id: str,
    sync_mode: ItSyncModeV1,
    namespace: str | None = None,
    catalog_id: str | None = None,
    actor_ref: str | None = None,
    workspace_ref: str | None = None,
    credential_ref: str | None = None,
    policy_context_ref: str | None = None,
    checkpoint_ref: str | None = None,
    limit: int | None = None,
    metadata: dict[str, Any] | None = None,
) -> ItReadRequestV1:
    payload: dict[str, object] = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "request_id": _validate_non_empty_ref(request_id, field_name="request_id"),
        "connector_ref": _validate_non_empty_ref(connector_ref, field_name="connector_ref"),
        "stream_id": _validate_non_empty_ref(stream_id, field_name="stream_id"),
        "sync_mode": sync_mode,
    }
    for key, value in (
        ("namespace", namespace),
        ("catalog_id", catalog_id),
        ("actor_ref", actor_ref),
        ("workspace_ref", workspace_ref),
        ("credential_ref", credential_ref),
        ("policy_context_ref", policy_context_ref),
        ("checkpoint_ref", checkpoint_ref),
    ):
        optional_value = _validate_optional_ref(value, field_name=key)
        if optional_value is not None:
            payload[key] = optional_value
    if limit is not None:
        if type(limit) is not int or limit <= 0:
            raise ItSyncRuntimeError("limit must be an int > 0 when present")
        payload["limit"] = limit
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_it_read_request_v1(payload)


def build_it_record_envelope_v1(
    *,
    record: ItRecordV1,
    stream_id: str,
    record_index: int,
    namespace: str | None = None,
    operation: ItRecordOperationV1 = "snapshot",
    cursor_field: str | None = None,
    primary_key_fields: Sequence[str] = (),
) -> ItRecordEnvelopeV1:
    data = _copy_record_data(record)
    record_hash = _sha256_payload(data)
    primary_key_values = _primary_key_values(data=data, primary_key_fields=primary_key_fields)
    cursor_value = _cursor_for_record(record=record, data=data, cursor_field=cursor_field)
    payload: dict[str, object] = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "record_id": _record_id_for_record(
            stream_id=stream_id,
            record_index=record_index,
            data=data,
            primary_key_fields=primary_key_fields,
        ),
        "stream_id": _validate_non_empty_ref(stream_id, field_name="stream_id"),
        "data": data,
        "operation": operation,
        "record_hash": record_hash,
    }
    if namespace is not None:
        payload["namespace"] = _validate_non_empty_ref(namespace, field_name="namespace")
    if record.emitted_at is not None:
        payload["emitted_at_utc"] = record.emitted_at
    if primary_key_values:
        payload["primary_key_values"] = primary_key_values
    if cursor_value is not None:
        key = cursor_field if cursor_field is not None else "emitted_at"
        payload["cursor_values"] = {key: cursor_value}
    return validate_it_record_envelope_v1(payload)


def build_it_state_checkpoint_v1(
    *,
    request_id: str,
    connector_ref: str,
    stream_id: str,
    record_count: int,
    final_cursor: str | None = None,
    namespace: str | None = None,
    parent_checkpoint_ref: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> ItStateCheckpointV1:
    if type(record_count) is not int or record_count < 0:
        raise ItSyncRuntimeError("record_count must be an int >= 0")
    checkpoint_id = _stable_ref(
        "it_checkpoint",
        {
            "request_id": request_id,
            "stream_id": stream_id,
            "final_cursor": final_cursor,
            "record_count": record_count,
        },
    )
    payload: dict[str, object] = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "checkpoint_id": checkpoint_id,
        "connector_ref": _validate_non_empty_ref(connector_ref, field_name="connector_ref"),
        "stream_id": _validate_non_empty_ref(stream_id, field_name="stream_id"),
        "checkpoint_kind": "cursor" if final_cursor is not None else "none",
        "state": {"cursor": final_cursor} if final_cursor is not None else {},
        "record_count": record_count,
    }
    if namespace is not None:
        payload["namespace"] = _validate_non_empty_ref(namespace, field_name="namespace")
    if parent_checkpoint_ref is not None:
        payload["parent_checkpoint_ref"] = _validate_non_empty_ref(
            parent_checkpoint_ref,
            field_name="parent_checkpoint_ref",
        )
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_it_state_checkpoint_v1(payload)


def build_it_read_batch_v1(
    *,
    request: ItReadRequestV1,
    batch_index: int,
    records: Sequence[ItRecordEnvelopeV1],
    is_final: bool,
    checkpoint: ItStateCheckpointV1 | None = None,
    batch_kind: Literal["records", "checkpoint_only"] | None = None,
    metadata: dict[str, Any] | None = None,
) -> ItReadBatchV1:
    if type(batch_index) is not int or batch_index < 0:
        raise ItSyncRuntimeError("batch_index must be an int >= 0")
    request_id = request["request_id"]
    stream_id = request["stream_id"]
    payload: dict[str, object] = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "batch_id": _stable_ref(
            "it_batch",
            {"request_id": request_id, "stream_id": stream_id, "batch_index": batch_index},
        ),
        "request": request,
        "stream_id": stream_id,
        "records": [dict(record) for record in records],
        "is_final": is_final,
    }
    if checkpoint is not None:
        payload["checkpoint"] = checkpoint
    if batch_kind is not None:
        payload["batch_kind"] = batch_kind
    elif not records:
        payload["batch_kind"] = "checkpoint_only"
    else:
        payload["batch_kind"] = "records"
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_it_read_batch_v1(payload)


def build_it_read_result_v1(
    *,
    request: ItReadRequestV1,
    batches: Sequence[ItReadBatchV1],
    final_checkpoint: ItStateCheckpointV1,
    warnings: Sequence[str] = (),
    metadata: dict[str, Any] | None = None,
) -> ItReadResultV1:
    payload: dict[str, object] = {
        "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
        "request": request,
        "status": "success",
        "batches": [dict(batch) for batch in batches],
        "final_checkpoint": final_checkpoint,
    }
    if warnings:
        payload["warnings"] = list(warnings)
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_it_read_result_v1(payload)


def _filter_records_for_sync(
    *,
    records: Sequence[ItRecordV1],
    sync_mode: ItSyncModeV1,
    previous_cursor: str | None,
    cursor_field: str | None,
) -> list[tuple[int, ItRecordV1, str | None]]:
    included: list[tuple[int, ItRecordV1, str | None]] = []
    for index, record in enumerate(records):
        data = _copy_record_data(record)
        cursor = _cursor_for_record(record=record, data=data, cursor_field=cursor_field)
        if sync_mode == "full_refresh":
            included.append((index, record, cursor))
            continue
        if previous_cursor is None:
            included.append((index, record, cursor))
            continue
        if cursor is None:
            raise ItSyncRuntimeError(
                "incremental sync with previous_cursor requires every included record to have "
                "a comparable cursor"
            )
        if cursor > previous_cursor:
            included.append((index, record, cursor))
    return included


def build_it_sync_batches_v1(
    *,
    request: ItReadRequestV1,
    records: Sequence[ItRecordEnvelopeV1],
    final_checkpoint: ItStateCheckpointV1,
    batch_size: int = _DEFAULT_BATCH_SIZE,
) -> list[ItReadBatchV1]:
    checked_batch_size = _validate_batch_size(batch_size)
    if not records:
        return [
            build_it_read_batch_v1(
                request=request,
                batch_index=0,
                records=[],
                is_final=True,
                checkpoint=final_checkpoint,
                batch_kind="checkpoint_only",
            )
        ]
    batches: list[ItReadBatchV1] = []
    for batch_index, start in enumerate(range(0, len(records), checked_batch_size)):
        chunk = list(records[start : start + checked_batch_size])
        is_final = start + checked_batch_size >= len(records)
        batches.append(
            build_it_read_batch_v1(
                request=request,
                batch_index=batch_index,
                records=chunk,
                is_final=is_final,
                checkpoint=final_checkpoint if is_final else None,
                batch_kind="records",
            )
        )
    return batches


def run_it_sync_from_process_result_v1(
    *,
    result: ItProcessResultV1,
    request_id: str,
    connector_ref: str,
    stream_id: str | None = None,
    sync_mode: ItSyncModeV1 = "full_refresh",
    namespace: str | None = None,
    catalog_id: str | None = None,
    actor_ref: str | None = None,
    workspace_ref: str | None = None,
    credential_ref: str | None = None,
    policy_context_ref: str | None = None,
    checkpoint_ref: str | None = None,
    previous_cursor: str | None = None,
    cursor_field: str | None = None,
    primary_key_fields: Sequence[str] = (),
    batch_size: int = _DEFAULT_BATCH_SIZE,
) -> ItReadResultV1:
    checked_batch_size = _validate_batch_size(batch_size)
    resolved_stream_id = _validate_non_empty_ref(
        stream_id or result.stream or "it",
        field_name="stream_id",
    )
    if sync_mode not in ("full_refresh", "incremental"):
        raise ItSyncRuntimeError("sync_mode must be full_refresh or incremental")
    if previous_cursor is not None and not previous_cursor.strip():
        raise ItSyncRuntimeError("previous_cursor must be non-empty when present")
    if cursor_field is not None and not cursor_field.strip():
        raise ItSyncRuntimeError("cursor_field must be non-empty when present")
    primary_key_tuple = tuple(primary_key_fields)
    request = build_it_read_request_v1(
        request_id=request_id,
        connector_ref=connector_ref,
        stream_id=resolved_stream_id,
        sync_mode=sync_mode,
        namespace=namespace,
        catalog_id=catalog_id,
        actor_ref=actor_ref,
        workspace_ref=workspace_ref,
        credential_ref=credential_ref,
        policy_context_ref=policy_context_ref,
        checkpoint_ref=checkpoint_ref,
        limit=checked_batch_size,
        metadata={"source_result_sha256": result.sha256},
    )
    included_records = _filter_records_for_sync(
        records=result.records,
        sync_mode=sync_mode,
        previous_cursor=previous_cursor,
        cursor_field=cursor_field,
    )
    envelopes: list[ItRecordEnvelopeV1] = []
    final_cursor: str | None = None
    for source_index, record, cursor in included_records:
        data = _copy_record_data(record)
        operation = _operation_for_record(data=data, sync_mode=sync_mode)
        envelopes.append(
            build_it_record_envelope_v1(
                record=record,
                stream_id=resolved_stream_id,
                record_index=source_index,
                namespace=namespace,
                operation=operation,
                cursor_field=cursor_field,
                primary_key_fields=primary_key_tuple,
            )
        )
        if cursor is not None:
            final_cursor = cursor
    if sync_mode == "incremental" and final_cursor is None and previous_cursor is not None:
        final_cursor = previous_cursor
    final_checkpoint = build_it_state_checkpoint_v1(
        request_id=request_id,
        connector_ref=connector_ref,
        stream_id=resolved_stream_id,
        record_count=len(envelopes),
        final_cursor=final_cursor,
        namespace=namespace,
        parent_checkpoint_ref=checkpoint_ref,
        metadata={"sync_mode": sync_mode},
    )
    batches = build_it_sync_batches_v1(
        request=request,
        records=envelopes,
        final_checkpoint=final_checkpoint,
        batch_size=checked_batch_size,
    )
    warnings = list(result.warnings)
    return build_it_read_result_v1(
        request=request,
        batches=batches,
        final_checkpoint=final_checkpoint,
        warnings=warnings,
        metadata={
            "included_record_count": len(envelopes),
            "batch_count": len(batches),
            "final_cursor": final_cursor,
        },
    )


__all__ = [
    "ItSyncCursorV1",
    "ItSyncPlanV1",
    "ItSyncRuntimeError",
    "ItSyncRuntimeSummaryV1",
    "build_it_read_batch_v1",
    "build_it_read_request_v1",
    "build_it_read_result_v1",
    "build_it_record_envelope_v1",
    "build_it_state_checkpoint_v1",
    "build_it_sync_batches_v1",
    "run_it_sync_from_process_result_v1",
]
