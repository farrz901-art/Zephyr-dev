from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast

from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleRunReceiptV1,
    validate_module_run_receipt_v1,
)

VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_PREFIXES = ("sk-",)


class VectorPayloadVectorV1(TypedDict):
    schema_version: Literal[1]
    dimensions: int
    values: list[float]
    vector_sha256: str


class VectorPayloadSourceRefV1(TypedDict):
    schema_version: Literal[1]
    embedded_chunk_id: str
    chunk_id: str
    chunk_index: int
    text_sha256: str
    source_artifact_kind: str | None
    source_artifact_id: str | None
    source_element_ids: list[str]
    page_number: int | None
    metadata: NotRequired[dict[str, Any]]


class VectorPayloadRecordV1(TypedDict):
    schema_version: Literal[1]
    vector_payload_id: str
    point_id: str
    text: str
    text_sha256: str
    vector: VectorPayloadVectorV1
    metadata: dict[str, Any]
    source: VectorPayloadSourceRefV1


class VectorPayloadConfigV1(TypedDict):
    schema_version: Literal[1]
    payload_format: Literal["generic_vector_payload_v1"]
    id_namespace: str
    include_text: bool
    include_source: bool
    metadata_mode: Literal["preserve", "minimal", "none"]
    metadata: NotRequired[dict[str, Any]]


class VectorPayloadManifestV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    payload_format: str
    vector_count: int
    dimensions: int
    vector_payload_sha256: str
    vector_payload_path: str
    config_sha256: str
    source_artifact_kind: str
    source_artifact_id: str | None
    run_id: str
    workflow_plan_id: str | None
    compile_id: str | None
    metadata: NotRequired[dict[str, Any]]


class VectorPayloadResultV1(TypedDict):
    schema_version: Literal[1]
    records: list[VectorPayloadRecordV1]
    manifest: VectorPayloadManifestV1
    receipt: ModuleRunReceiptV1


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(
            f"Vector payload contract field '{field_name}' must be a lowercase sha256 hex"
        )


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Vector payload contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Vector payload contract field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Vector payload contract field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Vector payload contract field '{key}' must be an integer")
    return value


def _require_optional_int(payload: Mapping[str, object], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Vector payload contract field '{key}' must be an integer or null")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Vector payload contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Vector payload contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Vector payload contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Vector payload contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Vector payload contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _require_float_list(payload: Mapping[str, object], key: str) -> list[float]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Vector payload contract field '{key}' must be a list")
    values: list[float] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, (int, float)) or isinstance(item, bool):
            raise TypeError(f"Vector payload contract field '{key}' entries must be finite floats")
        float_value = float(item)
        if not math.isfinite(float_value):
            raise ValueError(f"Vector payload contract field '{key}' entries must be finite floats")
        values.append(float_value)
    return values


def _optional_metadata(payload: Mapping[str, object]) -> dict[str, Any] | None:
    metadata = payload.get("metadata")
    if metadata is None:
        return None
    if not isinstance(metadata, Mapping):
        raise TypeError("Vector payload contract metadata must be an object")
    return dict(cast("Mapping[str, Any]", metadata))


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


def _validate_metadata(metadata: dict[str, Any], *, field_name: str) -> dict[str, Any]:
    if _contains_secret_like_data(metadata):
        raise ValueError(f"Vector payload contract {field_name} must not contain secret-like data")
    return metadata


def _canonical_vector_sha256(dimensions: int, values: list[float]) -> str:
    return _sha256_text(_canonical_json_text({"dimensions": dimensions, "values": values}))


def validate_vector_payload_vector_v1(payload: Mapping[str, object]) -> VectorPayloadVectorV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Vector payload vector schema_version must be 1")
    vector: VectorPayloadVectorV1 = {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "dimensions": _require_int(payload, "dimensions"),
        "values": _require_float_list(payload, "values"),
        "vector_sha256": _require_str(payload, "vector_sha256"),
    }
    if vector["dimensions"] <= 0:
        raise ValueError("Vector payload vector dimensions must be > 0")
    if len(vector["values"]) != vector["dimensions"]:
        raise ValueError("Vector payload vector len(values) must equal dimensions")
    _validate_sha256(vector["vector_sha256"], field_name="vector_sha256")
    expected_sha256 = _canonical_vector_sha256(vector["dimensions"], vector["values"])
    if vector["vector_sha256"] != expected_sha256:
        raise ValueError("Vector payload vector vector_sha256 must match canonical vector hash")
    return vector


def validate_vector_payload_source_ref_v1(
    payload: Mapping[str, object],
) -> VectorPayloadSourceRefV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Vector payload source ref schema_version must be 1")
    source_ref: VectorPayloadSourceRefV1 = {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "embedded_chunk_id": _require_str(payload, "embedded_chunk_id"),
        "chunk_id": _require_str(payload, "chunk_id"),
        "chunk_index": _require_int(payload, "chunk_index"),
        "text_sha256": _require_str(payload, "text_sha256"),
        "source_artifact_kind": _require_optional_str(payload, "source_artifact_kind"),
        "source_artifact_id": _require_optional_str(payload, "source_artifact_id"),
        "source_element_ids": _require_str_list(payload, "source_element_ids"),
        "page_number": _require_optional_int(payload, "page_number"),
    }
    if not source_ref["embedded_chunk_id"].startswith("embchunk_v1_"):
        raise ValueError("Vector payload source ref embedded_chunk_id must start with embchunk_v1_")
    if not source_ref["chunk_id"].startswith("chunk_v1_"):
        raise ValueError("Vector payload source ref chunk_id must start with chunk_v1_")
    if source_ref["chunk_index"] < 0:
        raise ValueError("Vector payload source ref chunk_index must be >= 0")
    _validate_sha256(source_ref["text_sha256"], field_name="text_sha256")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        source_ref["metadata"] = _validate_metadata(
            metadata,
            field_name="source.metadata",
        )
    return source_ref


def validate_vector_payload_record_v1(payload: Mapping[str, object]) -> VectorPayloadRecordV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Vector payload record schema_version must be 1")
    record: VectorPayloadRecordV1 = {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "vector_payload_id": _require_str(payload, "vector_payload_id"),
        "point_id": _require_str(payload, "point_id"),
        "text": _require_str(payload, "text"),
        "text_sha256": _require_str(payload, "text_sha256"),
        "vector": validate_vector_payload_vector_v1(_require_mapping(payload, "vector")),
        "metadata": _validate_metadata(
            dict(cast("Mapping[str, Any]", _require_mapping(payload, "metadata"))),
            field_name="metadata",
        ),
        "source": validate_vector_payload_source_ref_v1(_require_mapping(payload, "source")),
    }
    if not record["vector_payload_id"].startswith("vecpayload_v1_"):
        raise ValueError("Vector payload record vector_payload_id must start with vecpayload_v1_")
    if not record["point_id"]:
        raise ValueError("Vector payload record point_id must be non-empty")
    _validate_sha256(record["text_sha256"], field_name="text_sha256")
    if record["text"] and record["text_sha256"] != _sha256_text(record["text"]):
        raise ValueError("Vector payload record text_sha256 must match sha256(text)")
    if record["text_sha256"] != record["source"]["text_sha256"]:
        raise ValueError("Vector payload record source.text_sha256 must match text_sha256")
    return record


def validate_vector_payload_config_v1(payload: Mapping[str, object]) -> VectorPayloadConfigV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Vector payload config schema_version must be 1")
    payload_format = payload.get("payload_format")
    if payload_format != "generic_vector_payload_v1":
        raise ValueError("Vector payload config payload_format must be generic_vector_payload_v1")
    metadata_mode = payload.get("metadata_mode")
    if metadata_mode not in {"preserve", "minimal", "none"}:
        raise ValueError("Vector payload config metadata_mode must be preserve, minimal, or none")
    config: VectorPayloadConfigV1 = {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "payload_format": "generic_vector_payload_v1",
        "id_namespace": _require_str(payload, "id_namespace"),
        "include_text": _require_bool(payload, "include_text"),
        "include_source": _require_bool(payload, "include_source"),
        "metadata_mode": cast('Literal["preserve", "minimal", "none"]', metadata_mode),
    }
    if not config["id_namespace"].strip():
        raise ValueError("Vector payload config id_namespace must be non-empty")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        config["metadata"] = _validate_metadata(metadata, field_name="config.metadata")
    return config


def validate_vector_payload_manifest_v1(payload: Mapping[str, object]) -> VectorPayloadManifestV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Vector payload manifest schema_version must be 1")
    manifest: VectorPayloadManifestV1 = {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "payload_format": _require_str(payload, "payload_format"),
        "vector_count": _require_int(payload, "vector_count"),
        "dimensions": _require_int(payload, "dimensions"),
        "vector_payload_sha256": _require_str(payload, "vector_payload_sha256"),
        "vector_payload_path": _require_str(payload, "vector_payload_path"),
        "config_sha256": _require_str(payload, "config_sha256"),
        "source_artifact_kind": _require_str(payload, "source_artifact_kind"),
        "source_artifact_id": _require_optional_str(payload, "source_artifact_id"),
        "run_id": _require_str(payload, "run_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "compile_id": _require_optional_str(payload, "compile_id"),
    }
    if manifest["module_id"] != "vector_stager":
        raise ValueError("Vector payload manifest module_id must be vector_stager")
    if manifest["payload_format"] != "generic_vector_payload_v1":
        raise ValueError("Vector payload manifest payload_format must be generic_vector_payload_v1")
    if manifest["vector_count"] < 0:
        raise ValueError("Vector payload manifest vector_count must be >= 0")
    if manifest["dimensions"] <= 0:
        raise ValueError("Vector payload manifest dimensions must be > 0")
    _validate_sha256(manifest["vector_payload_sha256"], field_name="vector_payload_sha256")
    _validate_sha256(manifest["config_sha256"], field_name="config_sha256")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        manifest["metadata"] = _validate_metadata(metadata, field_name="manifest.metadata")
    return manifest


def validate_vector_payload_result_v1(payload: Mapping[str, object]) -> VectorPayloadResultV1:
    schema_version = payload.get("schema_version")
    if schema_version != VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Vector payload result schema_version must be 1")
    records = [
        validate_vector_payload_record_v1(item)
        for item in _require_mapping_list(payload, "records")
    ]
    manifest = validate_vector_payload_manifest_v1(_require_mapping(payload, "manifest"))
    receipt = validate_module_run_receipt_v1(_require_mapping(payload, "receipt"))
    if receipt["schema_version"] != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError(
            "Vector payload result receipt schema_version must match module runtime schema"
        )
    if len(records) != manifest["vector_count"]:
        raise ValueError("Vector payload manifest vector_count must equal len(records)")
    if records:
        dimensions = records[0]["vector"]["dimensions"]
        for record in records:
            if record["vector"]["dimensions"] != dimensions:
                raise ValueError("Vector payload record dimensions must be consistent")
        if dimensions != manifest["dimensions"]:
            raise ValueError("Vector payload manifest dimensions must match record dimensions")
    if receipt["module_id"] != "vector_stager":
        raise ValueError("Vector payload result receipt module_id must be vector_stager")
    if receipt["output"] is None or receipt["output"]["output_artifact_kind"] != "vector_payload":
        raise ValueError("Vector payload result receipt output must be a vector_payload artifact")
    if receipt["input"]["module_id"] != "vector_stager":
        raise ValueError("Vector payload result receipt input.module_id must be vector_stager")
    return {
        "schema_version": VECTOR_PAYLOAD_CONTRACT_SCHEMA_VERSION,
        "records": records,
        "manifest": manifest,
        "receipt": receipt,
    }
