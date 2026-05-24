from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

from zephyr_core.contracts.v2.module_runtime_contracts import (
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)
from zephyr_core.contracts.v2.vector_payload_contracts import (
    VectorPayloadSourceRefV1,
    VectorPayloadVectorV1,
    validate_vector_payload_source_ref_v1,
    validate_vector_payload_vector_v1,
)

VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_PREFIXES = ("sk-",)


class LocalVectorDestinationConfigV1(TypedDict):
    schema_version: Literal[1]
    destination_kind: Literal["local_vector"]
    collection_name: str
    idempotency_mode: Literal["upsert"]
    index_format: Literal["local_vector_index_jsonl_v1"]
    metadata_mode: Literal["preserve", "minimal", "none"]
    allow_overwrite: bool
    metadata: NotRequired[dict[str, Any]]


class LocalVectorIndexRecordV1(TypedDict):
    schema_version: Literal[1]
    destination_kind: Literal["local_vector"]
    collection_name: str
    point_id: str
    vector_payload_id: str
    text: str
    text_sha256: str
    vector: VectorPayloadVectorV1
    metadata: dict[str, Any]
    source: VectorPayloadSourceRefV1


class LocalVectorDestinationManifestV1(TypedDict):
    schema_version: Literal[1]
    destination_kind: Literal["local_vector"]
    collection_name: str
    index_format: str
    write_count: int
    upsert_count: int
    skipped_count: int
    vector_dimensions: int
    local_index_sha256: str
    local_index_path: str
    config_sha256: str
    source_artifact_kind: str
    source_artifact_id: str | None
    run_id: str
    workflow_plan_id: str | None
    compile_id: str | None
    metadata: NotRequired[dict[str, Any]]


class LocalVectorDestinationWriteResultV1(TypedDict):
    schema_version: Literal[1]
    destination_kind: Literal["local_vector"]
    status: Literal["success", "failed"]
    write_count: int
    upsert_count: int
    skipped_count: int
    manifest: LocalVectorDestinationManifestV1
    artifact_descriptors: list[ModuleArtifactRefV1]
    error_code: str | None
    error_message: str | None
    metadata: NotRequired[dict[str, Any]]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(
            f"Vector destination contract field '{field_name}' must be a lowercase sha256 hex"
        )


def _contains_secret_like_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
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
        return lowered.startswith(_SECRET_VALUE_PREFIXES) or any(
            marker in lowered for marker in ("api_key", "password", "secret token")
        )
    return False


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Vector destination contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Vector destination contract field '{key}' must be a string or null")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Vector destination contract field '{key}' must be an integer")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Vector destination contract field '{key}' must be a boolean")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Vector destination contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Vector destination contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Vector destination contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _optional_metadata(payload: Mapping[str, object]) -> dict[str, Any] | None:
    metadata = payload.get("metadata")
    if metadata is None:
        return None
    if not isinstance(metadata, Mapping):
        raise TypeError("Vector destination contract metadata must be an object")
    data = dict(cast("Mapping[str, Any]", metadata))
    if _contains_secret_like_data(data):
        raise ValueError("Vector destination contract metadata must not contain secret-like data")
    return data


def _validate_collection_name(value: str) -> str:
    if not value.strip():
        raise ValueError("Local vector destination collection_name must be non-empty")
    if any(char in value for char in '\\/:*?"<>|'):
        raise ValueError("Local vector destination collection_name must be path-safe")
    return value


def validate_local_vector_destination_config_v1(
    payload: Mapping[str, object],
) -> LocalVectorDestinationConfigV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Local vector destination config schema_version must be 1")
    if payload.get("destination_kind") != "local_vector":
        raise ValueError("Local vector destination config destination_kind must be local_vector")
    if payload.get("idempotency_mode") != "upsert":
        raise ValueError("Local vector destination config idempotency_mode must be upsert")
    if payload.get("index_format") != "local_vector_index_jsonl_v1":
        raise ValueError(
            "Local vector destination config index_format must be local_vector_index_jsonl_v1"
        )
    metadata_mode = payload.get("metadata_mode")
    if metadata_mode not in {"preserve", "minimal", "none"}:
        raise ValueError(
            "Local vector destination config metadata_mode must be preserve, minimal, or none"
        )
    config: LocalVectorDestinationConfigV1 = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "collection_name": _validate_collection_name(_require_str(payload, "collection_name")),
        "idempotency_mode": "upsert",
        "index_format": "local_vector_index_jsonl_v1",
        "metadata_mode": cast('Literal["preserve", "minimal", "none"]', metadata_mode),
        "allow_overwrite": _require_bool(payload, "allow_overwrite"),
    }
    metadata = _optional_metadata(payload)
    if metadata is not None:
        config["metadata"] = metadata
    return config


def validate_local_vector_index_record_v1(
    payload: Mapping[str, object],
) -> LocalVectorIndexRecordV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Local vector index record schema_version must be 1")
    if payload.get("destination_kind") != "local_vector":
        raise ValueError("Local vector index record destination_kind must be local_vector")
    record: LocalVectorIndexRecordV1 = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "collection_name": _validate_collection_name(_require_str(payload, "collection_name")),
        "point_id": _require_str(payload, "point_id"),
        "vector_payload_id": _require_str(payload, "vector_payload_id"),
        "text": _require_str(payload, "text"),
        "text_sha256": _require_str(payload, "text_sha256"),
        "vector": validate_vector_payload_vector_v1(_require_mapping(payload, "vector")),
        "metadata": dict(cast("Mapping[str, Any]", _require_mapping(payload, "metadata"))),
        "source": validate_vector_payload_source_ref_v1(_require_mapping(payload, "source")),
    }
    if not record["point_id"]:
        raise ValueError("Local vector index record point_id must be non-empty")
    if not record["vector_payload_id"].startswith("vecpayload_v1_"):
        raise ValueError(
            "Local vector index record vector_payload_id must start with vecpayload_v1_"
        )
    _validate_sha256(record["text_sha256"], field_name="text_sha256")
    if record["text"] and record["text_sha256"] != _sha256_text(record["text"]):
        raise ValueError("Local vector index record text_sha256 must match sha256(text)")
    if record["text_sha256"] != record["source"]["text_sha256"]:
        raise ValueError(
            "Local vector index record source.text_sha256 must match record text_sha256"
        )
    if _contains_secret_like_data(record["metadata"]):
        raise ValueError("Local vector index record metadata must not contain secret-like data")
    return record


def validate_local_vector_destination_manifest_v1(
    payload: Mapping[str, object],
) -> LocalVectorDestinationManifestV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Local vector destination manifest schema_version must be 1")
    if payload.get("destination_kind") != "local_vector":
        raise ValueError("Local vector destination manifest destination_kind must be local_vector")
    manifest: LocalVectorDestinationManifestV1 = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "collection_name": _validate_collection_name(_require_str(payload, "collection_name")),
        "index_format": _require_str(payload, "index_format"),
        "write_count": _require_int(payload, "write_count"),
        "upsert_count": _require_int(payload, "upsert_count"),
        "skipped_count": _require_int(payload, "skipped_count"),
        "vector_dimensions": _require_int(payload, "vector_dimensions"),
        "local_index_sha256": _require_str(payload, "local_index_sha256"),
        "local_index_path": _require_str(payload, "local_index_path"),
        "config_sha256": _require_str(payload, "config_sha256"),
        "source_artifact_kind": _require_str(payload, "source_artifact_kind"),
        "source_artifact_id": _require_optional_str(payload, "source_artifact_id"),
        "run_id": _require_str(payload, "run_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "compile_id": _require_optional_str(payload, "compile_id"),
    }
    if manifest["index_format"] != "local_vector_index_jsonl_v1":
        raise ValueError(
            "Local vector destination manifest index_format must be local_vector_index_jsonl_v1"
        )
    if min(manifest["write_count"], manifest["upsert_count"], manifest["skipped_count"]) < 0:
        raise ValueError("Local vector destination manifest counts must be >= 0")
    if manifest["vector_dimensions"] <= 0:
        raise ValueError("Local vector destination manifest vector_dimensions must be > 0")
    _validate_sha256(manifest["local_index_sha256"], field_name="local_index_sha256")
    _validate_sha256(manifest["config_sha256"], field_name="config_sha256")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def validate_local_vector_destination_write_result_v1(
    payload: Mapping[str, object],
) -> LocalVectorDestinationWriteResultV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Local vector destination write result schema_version must be 1")
    if payload.get("destination_kind") != "local_vector":
        raise ValueError(
            "Local vector destination write result destination_kind must be local_vector"
        )
    status = payload.get("status")
    if status not in {"success", "failed"}:
        raise ValueError("Local vector destination write result status must be success or failed")
    result: LocalVectorDestinationWriteResultV1 = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "status": cast('Literal["success", "failed"]', status),
        "write_count": _require_int(payload, "write_count"),
        "upsert_count": _require_int(payload, "upsert_count"),
        "skipped_count": _require_int(payload, "skipped_count"),
        "manifest": validate_local_vector_destination_manifest_v1(
            _require_mapping(payload, "manifest")
        ),
        "artifact_descriptors": [
            validate_module_artifact_ref_v1(item)
            for item in _require_mapping_list(payload, "artifact_descriptors")
        ],
        "error_code": _require_optional_str(payload, "error_code"),
        "error_message": _require_optional_str(payload, "error_message"),
    }
    if min(result["write_count"], result["upsert_count"], result["skipped_count"]) < 0:
        raise ValueError("Local vector destination write result counts must be >= 0")
    if result["status"] == "success" and (
        result["error_code"] is not None or result["error_message"] is not None
    ):
        raise ValueError(
            "Local vector destination write result success status cannot carry an error"
        )
    if result["status"] == "success" and not result["artifact_descriptors"]:
        raise ValueError(
            "Local vector destination write result success status requires artifact_descriptors"
        )
    if result["write_count"] != result["manifest"]["write_count"]:
        raise ValueError("Local vector destination write result write_count must match manifest")
    if result["upsert_count"] != result["manifest"]["upsert_count"]:
        raise ValueError("Local vector destination write result upsert_count must match manifest")
    if result["skipped_count"] != result["manifest"]["skipped_count"]:
        raise ValueError("Local vector destination write result skipped_count must match manifest")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        result["metadata"] = metadata
    return result
