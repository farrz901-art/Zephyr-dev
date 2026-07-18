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

EMBEDDING_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
EmbeddingProviderIdV1 = Literal[
    "deterministic_local",
    "fake_semantic",
    "openai_compatible",
    "qwen3_embedding_local",
]
_KNOWN_EMBEDDING_PROVIDERS = {
    "deterministic_local",
    "fake_semantic",
    "openai_compatible",
    "qwen3_embedding_local",
}
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_PREFIXES = ("sk-",)


class EmbeddingVectorV1(TypedDict):
    schema_version: Literal[1]
    dimensions: int
    values: list[float]
    vector_sha256: str


class EmbeddedChunkSourceRefV1(TypedDict):
    schema_version: Literal[1]
    chunk_id: str
    chunk_index: int
    chunk_text_sha256: str
    source_artifact_kind: str | None
    source_artifact_id: str | None
    source_element_ids: list[str]
    page_number: int | None
    metadata: NotRequired[dict[str, Any]]


class EmbeddedChunkV1(TypedDict):
    schema_version: Literal[1]
    embedded_chunk_id: str
    chunk_id: str
    chunk_index: int
    text: str
    text_sha256: str
    embedding: EmbeddingVectorV1
    embedding_model: str
    embedding_provider: EmbeddingProviderIdV1
    embedding_config_sha256: str
    source: EmbeddedChunkSourceRefV1
    metadata: NotRequired[dict[str, Any]]


class EmbeddingConfigV1(TypedDict):
    schema_version: Literal[1]
    provider: Literal["deterministic_local"]
    model: Literal["deterministic-hash-v1"]
    dimensions: int
    normalize: bool
    preserve_metadata: bool
    metadata: NotRequired[dict[str, Any]]


class EmbeddingManifestV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    provider: str
    model: str
    dimensions: int
    embedded_chunk_count: int
    embedded_chunks_sha256: str
    embedded_chunks_path: str
    config_sha256: str
    source_artifact_kind: str
    source_artifact_id: str | None
    run_id: str
    workflow_plan_id: str | None
    compile_id: str | None
    metadata: NotRequired[dict[str, Any]]


class EmbeddingResultV1(TypedDict):
    schema_version: Literal[1]
    embedded_chunks: list[EmbeddedChunkV1]
    manifest: EmbeddingManifestV1
    receipt: ModuleRunReceiptV1


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(f"Embedding contract field '{field_name}' must be a lowercase sha256 hex")


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Embedding contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Embedding contract field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Embedding contract field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Embedding contract field '{key}' must be an integer")
    return value


def _require_optional_int(payload: Mapping[str, object], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Embedding contract field '{key}' must be an integer or null")
    return value


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Embedding contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Embedding contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Embedding contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Embedding contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Embedding contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _require_float_list(payload: Mapping[str, object], key: str) -> list[float]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Embedding contract field '{key}' must be a list")
    values: list[float] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, (int, float)) or isinstance(item, bool):
            raise TypeError(f"Embedding contract field '{key}' entries must be finite floats")
        float_value = float(item)
        if not math.isfinite(float_value):
            raise ValueError(f"Embedding contract field '{key}' entries must be finite floats")
        values.append(float_value)
    return values


def _optional_notes(payload: Mapping[str, object]) -> dict[str, Any] | None:
    notes = payload.get("metadata")
    if notes is None:
        return None
    if not isinstance(notes, Mapping):
        raise TypeError("Embedding contract metadata must be an object")
    return _validate_metadata(dict(cast("Mapping[str, Any]", notes)), field_name="metadata")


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
        raise ValueError(
            f"Embedding contract field '{field_name}' must not contain Secret-like data"
        )
    return metadata


def _canonical_vector_sha256(dimensions: int, values: list[float]) -> str:
    return _sha256_text(_canonical_json_text({"dimensions": dimensions, "values": values}))


def validate_embedding_vector_v1(payload: Mapping[str, object]) -> EmbeddingVectorV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding vector schema_version must be 1")
    vector: EmbeddingVectorV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "dimensions": _require_int(payload, "dimensions"),
        "values": _require_float_list(payload, "values"),
        "vector_sha256": _require_str(payload, "vector_sha256"),
    }
    if vector["dimensions"] <= 0:
        raise ValueError("Embedding vector dimensions must be > 0")
    if len(vector["values"]) != vector["dimensions"]:
        raise ValueError("Embedding vector len(values) must equal dimensions")
    _validate_sha256(vector["vector_sha256"], field_name="vector_sha256")
    expected_sha256 = _canonical_vector_sha256(vector["dimensions"], vector["values"])
    if vector["vector_sha256"] != expected_sha256:
        raise ValueError("Embedding vector vector_sha256 must match canonical vector hash")
    return vector


def validate_embedded_chunk_source_ref_v1(
    payload: Mapping[str, object],
) -> EmbeddedChunkSourceRefV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedded chunk source ref schema_version must be 1")
    source_ref: EmbeddedChunkSourceRefV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "chunk_id": _require_str(payload, "chunk_id"),
        "chunk_index": _require_int(payload, "chunk_index"),
        "chunk_text_sha256": _require_str(payload, "chunk_text_sha256"),
        "source_artifact_kind": _require_optional_str(payload, "source_artifact_kind"),
        "source_artifact_id": _require_optional_str(payload, "source_artifact_id"),
        "source_element_ids": _require_str_list(payload, "source_element_ids"),
        "page_number": _require_optional_int(payload, "page_number"),
    }
    if not source_ref["chunk_id"].startswith("chunk_v1_"):
        raise ValueError("Embedded chunk source ref chunk_id must start with chunk_v1_")
    if source_ref["chunk_index"] < 0:
        raise ValueError("Embedded chunk source ref chunk_index must be >= 0")
    _validate_sha256(source_ref["chunk_text_sha256"], field_name="chunk_text_sha256")
    metadata = _optional_notes(payload)
    if metadata is not None:
        source_ref["metadata"] = metadata
    return source_ref


def validate_embedded_chunk_v1(payload: Mapping[str, object]) -> EmbeddedChunkV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedded chunk schema_version must be 1")
    provider = payload.get("embedding_provider")
    if not isinstance(provider, str) or provider not in _KNOWN_EMBEDDING_PROVIDERS:
        raise ValueError("Embedded chunk embedding_provider must be a known provider id")
    embedding_model = _require_str(payload, "embedding_model")
    embedded_chunk: EmbeddedChunkV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "embedded_chunk_id": _require_str(payload, "embedded_chunk_id"),
        "chunk_id": _require_str(payload, "chunk_id"),
        "chunk_index": _require_int(payload, "chunk_index"),
        "text": _require_str(payload, "text"),
        "text_sha256": _require_str(payload, "text_sha256"),
        "embedding": validate_embedding_vector_v1(_require_mapping(payload, "embedding")),
        "embedding_model": embedding_model,
        "embedding_provider": cast("EmbeddingProviderIdV1", provider),
        "embedding_config_sha256": _require_str(payload, "embedding_config_sha256"),
        "source": validate_embedded_chunk_source_ref_v1(_require_mapping(payload, "source")),
    }
    if not embedded_chunk["embedded_chunk_id"].startswith("embchunk_v1_"):
        raise ValueError("Embedded chunk embedded_chunk_id must start with embchunk_v1_")
    if embedded_chunk["chunk_id"] != embedded_chunk["source"]["chunk_id"]:
        raise ValueError("Embedded chunk chunk_id must match source.chunk_id")
    if embedded_chunk["chunk_index"] != embedded_chunk["source"]["chunk_index"]:
        raise ValueError("Embedded chunk chunk_index must match source.chunk_index")
    if embedded_chunk["chunk_index"] < 0:
        raise ValueError("Embedded chunk chunk_index must be >= 0")
    _validate_sha256(embedded_chunk["text_sha256"], field_name="text_sha256")
    if embedded_chunk["text_sha256"] != _sha256_text(embedded_chunk["text"]):
        raise ValueError("Embedded chunk text_sha256 must match sha256(text)")
    if embedded_chunk["text_sha256"] != embedded_chunk["source"]["chunk_text_sha256"]:
        raise ValueError("Embedded chunk source chunk_text_sha256 must match text_sha256")
    if provider == "deterministic_local" and embedding_model != "deterministic-hash-v1":
        raise ValueError("Embedded chunk embedding_model must be deterministic-hash-v1")
    if not embedding_model.strip():
        raise ValueError("Embedded chunk embedding_model must be non-empty")
    _validate_sha256(
        embedded_chunk["embedding_config_sha256"],
        field_name="embedding_config_sha256",
    )
    metadata = _optional_notes(payload)
    if metadata is not None:
        embedded_chunk["metadata"] = metadata
    return embedded_chunk


def validate_embedding_config_v1(payload: Mapping[str, object]) -> EmbeddingConfigV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding config schema_version must be 1")
    provider = payload.get("provider")
    if provider != "deterministic_local":
        raise ValueError("Embedding config provider must be deterministic_local")
    model = payload.get("model")
    if model != "deterministic-hash-v1":
        raise ValueError("Embedding config model must be deterministic-hash-v1")
    config: EmbeddingConfigV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "provider": "deterministic_local",
        "model": "deterministic-hash-v1",
        "dimensions": _require_int(payload, "dimensions"),
        "normalize": _require_bool(payload, "normalize"),
        "preserve_metadata": _require_bool(payload, "preserve_metadata"),
    }
    if not 1 <= config["dimensions"] <= 4096:
        raise ValueError("Embedding config dimensions must be in range 1..4096")
    metadata = _optional_notes(payload)
    if metadata is not None:
        config["metadata"] = metadata
    return config


def validate_embedding_manifest_v1(payload: Mapping[str, object]) -> EmbeddingManifestV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding manifest schema_version must be 1")
    manifest: EmbeddingManifestV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "provider": _require_str(payload, "provider"),
        "model": _require_str(payload, "model"),
        "dimensions": _require_int(payload, "dimensions"),
        "embedded_chunk_count": _require_int(payload, "embedded_chunk_count"),
        "embedded_chunks_sha256": _require_str(payload, "embedded_chunks_sha256"),
        "embedded_chunks_path": _require_str(payload, "embedded_chunks_path"),
        "config_sha256": _require_str(payload, "config_sha256"),
        "source_artifact_kind": _require_str(payload, "source_artifact_kind"),
        "source_artifact_id": _require_optional_str(payload, "source_artifact_id"),
        "run_id": _require_str(payload, "run_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "compile_id": _require_optional_str(payload, "compile_id"),
    }
    if manifest["module_id"] != "embedder":
        raise ValueError("Embedding manifest module_id must be embedder")
    if manifest["provider"] not in _KNOWN_EMBEDDING_PROVIDERS:
        raise ValueError("Embedding manifest provider must be a known provider id")
    if not manifest["model"].strip():
        raise ValueError("Embedding manifest model must be non-empty")
    if (
        manifest["provider"] == "deterministic_local"
        and manifest["model"] != "deterministic-hash-v1"
    ):
        raise ValueError("Embedding manifest model must be deterministic-hash-v1")
    if manifest["dimensions"] <= 0:
        raise ValueError("Embedding manifest dimensions must be > 0")
    if manifest["embedded_chunk_count"] < 0:
        raise ValueError("Embedding manifest embedded_chunk_count must be >= 0")
    _validate_sha256(manifest["embedded_chunks_sha256"], field_name="embedded_chunks_sha256")
    _validate_sha256(manifest["config_sha256"], field_name="config_sha256")
    metadata = _optional_notes(payload)
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def validate_embedding_result_v1(payload: Mapping[str, object]) -> EmbeddingResultV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding result schema_version must be 1")
    embedded_chunks = [
        validate_embedded_chunk_v1(item)
        for item in _require_mapping_list(payload, "embedded_chunks")
    ]
    manifest = validate_embedding_manifest_v1(_require_mapping(payload, "manifest"))
    receipt = validate_module_run_receipt_v1(_require_mapping(payload, "receipt"))
    if receipt["schema_version"] != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding result receipt schema_version must match module runtime schema")
    if len(embedded_chunks) != manifest["embedded_chunk_count"]:
        raise ValueError(
            "Embedding result manifest embedded_chunk_count must equal len(embedded_chunks)"
        )
    for expected_index, embedded_chunk in enumerate(embedded_chunks):
        if embedded_chunk["chunk_index"] != expected_index:
            raise ValueError(
                "Embedding result chunk_index values must start at 0 and be contiguous"
            )
        if embedded_chunk["embedding_provider"] != manifest["provider"]:
            raise ValueError("Embedding result provider must match manifest provider")
        if embedded_chunk["embedding_model"] != manifest["model"]:
            raise ValueError("Embedding result model must match manifest model")
        if embedded_chunk["embedding"]["dimensions"] != manifest["dimensions"]:
            raise ValueError("Embedding result dimensions must match manifest dimensions")
    if receipt["module_id"] != "embedder":
        raise ValueError("Embedding result receipt module_id must be embedder")
    if receipt["output"] is None or receipt["output"]["output_artifact_kind"] != "embedded_chunks":
        raise ValueError("Embedding result receipt output must be an embedded_chunks artifact")
    if receipt["input"]["module_id"] != "embedder":
        raise ValueError("Embedding result receipt input.module_id must be embedder")
    return {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "embedded_chunks": embedded_chunks,
        "manifest": manifest,
        "receipt": receipt,
    }
