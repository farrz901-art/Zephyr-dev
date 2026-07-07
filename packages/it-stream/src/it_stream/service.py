from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from it_stream.sources.clickhouse_source import (
    fetch_clickhouse_incremental_source,
    is_clickhouse_incremental_source_spec,
    load_clickhouse_incremental_source_config,
    normalize_clickhouse_incremental_source_identity_sha,
)
from it_stream.sources.http_source import (
    fetch_http_json_cursor_source,
    is_http_json_cursor_source_spec,
    load_http_json_cursor_source_config,
    normalize_http_json_cursor_source_identity_sha,
)
from it_stream.sources.kafka_source import (
    fetch_kafka_partition_source,
    is_kafka_partition_source_spec,
    load_kafka_partition_source_config,
    normalize_kafka_partition_source_identity_sha,
)
from it_stream.sources.mongodb_source import (
    fetch_mongodb_incremental_source,
    is_mongodb_incremental_source_spec,
    load_mongodb_incremental_source_config,
    normalize_mongodb_incremental_source_identity_sha,
)
from it_stream.sources.postgresql_source import (
    fetch_postgresql_incremental_source,
    is_postgresql_incremental_source_spec,
    load_postgresql_incremental_source_config,
    normalize_postgresql_incremental_source_identity_sha,
)
from it_stream.sources.sqlite_source import (
    fetch_sqlite_local_source,
    is_sqlite_local_source_spec,
    load_sqlite_local_source_config,
    normalize_sqlite_local_source_identity_sha,
)
from zephyr_core import (
    ErrorCode,
    ZephyrError,
)


@dataclass(frozen=True, slots=True)
class ItRecordV1:
    data: dict[str, object]
    emitted_at: str | None = None


@dataclass(frozen=True, slots=True)
class ItStateV1:
    data: dict[str, object]


@dataclass(frozen=True, slots=True)
class ItLogV1:
    level: str
    message: str


@dataclass(frozen=True, slots=True)
class ItInputDocumentV1:
    stream: str
    records: list[ItRecordV1]


@dataclass(frozen=True, slots=True)
class ItNormalizedInputDocumentV1:
    stream: str | None
    records: list[ItRecordV1]
    states: list[ItStateV1]
    logs: list[ItLogV1]


@dataclass(frozen=True, slots=True)
class ItProcessResultV1:
    filename: str
    sha256: str
    size_bytes: int
    backend: str
    stream: str | None
    records: list[ItRecordV1]
    states: list[ItStateV1]
    logs: list[ItLogV1]
    warnings: list[str]


def _read_object_dict(value: object, *, error_message: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError(error_message)
    return cast("dict[str, object]", value)


def _load_legacy_input_document(raw: dict[str, object]) -> ItNormalizedInputDocumentV1:
    stream = raw.get("stream")
    records_raw = raw.get("records")
    if not isinstance(stream, str) or not stream:
        raise ValueError("it-stream input field 'stream' must be a non-empty string")
    if not isinstance(records_raw, list):
        raise ValueError("it-stream input field 'records' must be a list")
    typed_records_raw = cast("list[object]", records_raw)

    records: list[ItRecordV1] = []
    for item in typed_records_raw:
        typed_item = _read_object_dict(item, error_message="it-stream record must be a JSON object")
        data = _read_object_dict(
            typed_item.get("data"),
            error_message="it-stream record field 'data' must be a JSON object",
        )
        emitted_at = typed_item.get("emitted_at")
        if emitted_at is not None and not isinstance(emitted_at, str):
            raise ValueError("it-stream record field 'emitted_at' must be a string")
        records.append(ItRecordV1(data=data, emitted_at=emitted_at))

    return ItNormalizedInputDocumentV1(stream=stream, records=records, states=[], logs=[])


def _load_message_input_document(raw: dict[str, object]) -> ItNormalizedInputDocumentV1:
    messages_raw = raw.get("messages")
    if not isinstance(messages_raw, list):
        raise ValueError("it-stream input field 'messages' must be a list")
    typed_messages = cast("list[object]", messages_raw)

    stream: str | None = None
    records: list[ItRecordV1] = []
    states: list[ItStateV1] = []
    logs: list[ItLogV1] = []

    for item in typed_messages:
        typed_item = _read_object_dict(
            item,
            error_message="it-stream message must be a JSON object",
        )
        msg_type = typed_item.get("type")
        if msg_type == "RECORD":
            record_obj = _read_object_dict(
                typed_item.get("record"),
                error_message="it-stream RECORD message field 'record' must be an object",
            )
            record_stream = record_obj.get("stream")
            if not isinstance(record_stream, str) or not record_stream:
                raise ValueError(
                    "it-stream RECORD message field 'record.stream' must be a non-empty string"
                )
            data = _read_object_dict(
                record_obj.get("data"),
                error_message="it-stream RECORD message field 'record.data' must be an object",
            )
            emitted_at = record_obj.get("emitted_at")
            if emitted_at is not None and not isinstance(emitted_at, str):
                raise ValueError(
                    "it-stream RECORD message field 'record.emitted_at' must be a string"
                )
            if stream is None:
                stream = record_stream
            elif stream != record_stream:
                raise ValueError(
                    "it-stream message subset currently requires a single record stream"
                )
            records.append(ItRecordV1(data=data, emitted_at=emitted_at))
            continue

        if msg_type == "STATE":
            state_obj = _read_object_dict(
                typed_item.get("state"),
                error_message="it-stream STATE message field 'state' must be an object",
            )
            data = _read_object_dict(
                state_obj.get("data"),
                error_message="it-stream STATE message field 'state.data' must be an object",
            )
            states.append(ItStateV1(data=data))
            continue

        if msg_type == "LOG":
            log_obj = _read_object_dict(
                typed_item.get("log"),
                error_message="it-stream LOG message field 'log' must be an object",
            )
            level = log_obj.get("level")
            message = log_obj.get("message")
            if not isinstance(level, str) or not level:
                raise ValueError(
                    "it-stream LOG message field 'log.level' must be a non-empty string"
                )
            if not isinstance(message, str) or not message:
                raise ValueError(
                    "it-stream LOG message field 'log.message' must be a non-empty string"
                )
            logs.append(ItLogV1(level=level, message=message))
            continue

        raise ValueError(f"Unsupported it-stream message type: {msg_type!r}")

    return ItNormalizedInputDocumentV1(stream=stream, records=records, states=states, logs=logs)


def _load_http_source_input_document(raw: dict[str, object]) -> ItNormalizedInputDocumentV1:
    try:
        config = load_http_json_cursor_source_config(raw)
    except ValueError as err:
        raise ZephyrError(
            code=ErrorCode.IO_READ_FAILED,
            message=str(err),
            details={"retryable": False, "source_kind": "http_json_cursor_v1"},
        ) from err

    payload = fetch_http_json_cursor_source(config=config)
    return ItNormalizedInputDocumentV1(
        stream=payload.stream,
        records=[ItRecordV1(data=record, emitted_at=None) for record in payload.records],
        states=[ItStateV1(data=state) for state in payload.states],
        logs=[ItLogV1(level=level, message=message) for level, message in payload.logs],
    )


def _load_kafka_source_input_document(raw: dict[str, object]) -> ItNormalizedInputDocumentV1:
    try:
        config = load_kafka_partition_source_config(raw)
    except ValueError as err:
        raise ZephyrError(
            code=ErrorCode.IO_READ_FAILED,
            message=str(err),
            details={"retryable": False, "source_kind": "kafka_partition_offset_v1"},
        ) from err

    payload = fetch_kafka_partition_source(config=config)
    return ItNormalizedInputDocumentV1(
        stream=payload.stream,
        records=[
            ItRecordV1(data=record.data, emitted_at=record.cursor) for record in payload.records
        ],
        states=[ItStateV1(data=state) for state in payload.states],
        logs=[ItLogV1(level=level, message=message) for level, message in payload.logs],
    )


def _load_mongodb_source_input_document(raw: dict[str, object]) -> ItNormalizedInputDocumentV1:
    try:
        config = load_mongodb_incremental_source_config(raw)
    except ValueError as err:
        raise ZephyrError(
            code=ErrorCode.IO_READ_FAILED,
            message=str(err),
            details={"retryable": False, "source_kind": "mongodb_incremental_v1"},
        ) from err

    payload = fetch_mongodb_incremental_source(config=config)
    return ItNormalizedInputDocumentV1(
        stream=payload.stream,
        records=[
            ItRecordV1(data=record.data, emitted_at=record.cursor) for record in payload.records
        ],
        states=[ItStateV1(data=state) for state in payload.states],
        logs=[ItLogV1(level=level, message=message) for level, message in payload.logs],
    )


def _load_clickhouse_source_input_document(raw: dict[str, object]) -> ItNormalizedInputDocumentV1:
    try:
        config = load_clickhouse_incremental_source_config(raw)
    except ValueError as err:
        raise ZephyrError(
            code=ErrorCode.IO_READ_FAILED,
            message=str(err),
            details={"retryable": False, "source_kind": "clickhouse_incremental_v1"},
        ) from err

    payload = fetch_clickhouse_incremental_source(config=config)
    return ItNormalizedInputDocumentV1(
        stream=payload.stream,
        records=[
            ItRecordV1(data=record.data, emitted_at=record.cursor) for record in payload.records
        ],
        states=[ItStateV1(data=state) for state in payload.states],
        logs=[ItLogV1(level=level, message=message) for level, message in payload.logs],
    )


def _load_postgresql_source_input_document(raw: dict[str, object]) -> ItNormalizedInputDocumentV1:
    try:
        config = load_postgresql_incremental_source_config(raw)
    except ValueError as err:
        raise ZephyrError(
            code=ErrorCode.IO_READ_FAILED,
            message=str(err),
            details={"retryable": False, "source_kind": "postgresql_incremental_v1"},
        ) from err

    payload = fetch_postgresql_incremental_source(config=config)
    return ItNormalizedInputDocumentV1(
        stream=payload.stream,
        records=[
            ItRecordV1(data=record.data, emitted_at=record.cursor) for record in payload.records
        ],
        states=[ItStateV1(data=state) for state in payload.states],
        logs=[ItLogV1(level=level, message=message) for level, message in payload.logs],
    )


def _load_sqlite_source_input_document(raw: dict[str, object]) -> ItNormalizedInputDocumentV1:
    try:
        config = load_sqlite_local_source_config(raw)
    except ValueError as err:
        raise ZephyrError(
            code=ErrorCode.IO_READ_FAILED,
            message=str(err),
            details={"retryable": False, "source_kind": "sqlite_local_source_v1"},
        ) from err

    payload = fetch_sqlite_local_source(config=config)
    return ItNormalizedInputDocumentV1(
        stream=payload.stream,
        records=[
            ItRecordV1(data=record.data, emitted_at=record.cursor) for record in payload.records
        ],
        states=[ItStateV1(data=state) for state in payload.states],
        logs=[ItLogV1(level=level, message=message) for level, message in payload.logs],
    )


def _load_input_document_and_backend(path: Path) -> tuple[ItNormalizedInputDocumentV1, str]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("it-stream input must be a JSON object")
    typed_raw = cast("dict[str, object]", raw)

    if is_http_json_cursor_source_spec(typed_raw):
        return _load_http_source_input_document(typed_raw), "http-json-cursor"
    if is_kafka_partition_source_spec(typed_raw):
        return _load_kafka_source_input_document(typed_raw), "kafka-partition-offset"
    if is_mongodb_incremental_source_spec(typed_raw):
        return _load_mongodb_source_input_document(typed_raw), "mongodb-incremental"
    if is_clickhouse_incremental_source_spec(typed_raw):
        return _load_clickhouse_source_input_document(typed_raw), "clickhouse-incremental"
    if is_postgresql_incremental_source_spec(typed_raw):
        return _load_postgresql_source_input_document(typed_raw), "postgresql-incremental"
    if is_sqlite_local_source_spec(typed_raw):
        return _load_sqlite_source_input_document(typed_raw), "sqlite-local"
    if "messages" in typed_raw:
        return _load_message_input_document(typed_raw), "airbyte-message-json"
    return _load_legacy_input_document(typed_raw), "airbyte-message-json"


def load_input_document(path: Path) -> ItNormalizedInputDocumentV1:
    doc, _backend = _load_input_document_and_backend(path)
    return doc


def normalize_it_input_identity_sha(*, filename: str, default_sha: str) -> str:
    path = Path(filename)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default_sha

    if not isinstance(raw, dict):
        return default_sha
    typed_raw = cast("dict[str, object]", raw)
    if is_http_json_cursor_source_spec(typed_raw):
        try:
            http_config = load_http_json_cursor_source_config(typed_raw)
        except ValueError:
            return default_sha
        return normalize_http_json_cursor_source_identity_sha(config=http_config)
    if is_kafka_partition_source_spec(typed_raw):
        try:
            kafka_config = load_kafka_partition_source_config(typed_raw)
        except ValueError:
            return default_sha
        return normalize_kafka_partition_source_identity_sha(config=kafka_config)
    if is_mongodb_incremental_source_spec(typed_raw):
        try:
            mongodb_config = load_mongodb_incremental_source_config(typed_raw)
        except ValueError:
            return default_sha
        return normalize_mongodb_incremental_source_identity_sha(config=mongodb_config)
    if is_clickhouse_incremental_source_spec(typed_raw):
        try:
            clickhouse_config = load_clickhouse_incremental_source_config(typed_raw)
        except ValueError:
            return default_sha
        return normalize_clickhouse_incremental_source_identity_sha(config=clickhouse_config)
    if is_postgresql_incremental_source_spec(typed_raw):
        try:
            postgresql_config = load_postgresql_incremental_source_config(typed_raw)
        except ValueError:
            return default_sha
        return normalize_postgresql_incremental_source_identity_sha(config=postgresql_config)
    if is_sqlite_local_source_spec(typed_raw):
        try:
            sqlite_config = load_sqlite_local_source_config(typed_raw)
        except ValueError:
            return default_sha
        return normalize_sqlite_local_source_identity_sha(config=sqlite_config)
    return default_sha


def build_it_process_result(
    *,
    doc: ItNormalizedInputDocumentV1,
    filename: str,
    sha256: str,
    size_bytes: int,
    backend: str = "airbyte-message-json",
) -> ItProcessResultV1:
    return ItProcessResultV1(
        filename=filename,
        sha256=sha256,
        size_bytes=size_bytes,
        backend=backend,
        stream=doc.stream,
        records=list(doc.records),
        states=list(doc.states),
        logs=list(doc.logs),
        warnings=[],
    )


def process_file(
    *,
    filename: str,
    strategy: object | None = None,
    sha256: str,
    size_bytes: int | None = None,
) -> ItProcessResultV1:
    _ = strategy
    path = Path(filename)
    doc, backend = _load_input_document_and_backend(path)
    size = size_bytes if size_bytes is not None else path.stat().st_size
    return build_it_process_result(
        doc=doc,
        filename=path.name,
        sha256=sha256,
        size_bytes=size,
        backend=backend,
    )
