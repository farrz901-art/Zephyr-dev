from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleRunReceiptV1,
    validate_module_run_receipt_v1,
)

CHUNK_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
ChunkingStrategyV1 = Literal["by_title", "by_character", "by_page", "layout_aware"]


class ChunkSourceRefV1(TypedDict):
    schema_version: Literal[1]
    source_artifact_kind: str
    source_artifact_id: str | None
    source_element_ids: list[str]
    source_node_ids: NotRequired[list[str]]
    source_page_refs: NotRequired[list[str]]
    source_sha256: str | None
    page_number: int | None
    metadata: NotRequired[dict[str, Any]]


class ChunkV1(TypedDict):
    schema_version: Literal[1]
    chunk_id: str
    chunk_index: int
    strategy: ChunkingStrategyV1
    text: str
    text_sha256: str
    char_start: int | None
    char_end: int | None
    source: ChunkSourceRefV1
    metadata: NotRequired[dict[str, Any]]


class ChunkingConfigV1(TypedDict):
    schema_version: Literal[1]
    strategy: ChunkingStrategyV1
    max_chars: int
    overlap_chars: int
    include_empty: bool
    preserve_metadata: bool
    title_element_types: list[str]
    metadata: NotRequired[dict[str, Any]]


class ChunkManifestV1(TypedDict):
    schema_version: Literal[1]
    module_id: str
    strategy: str
    chunk_count: int
    chunks_sha256: str
    chunks_path: str
    config_sha256: str
    source_artifact_kind: str
    source_artifact_id: str | None
    run_id: str
    workflow_plan_id: str | None
    compile_id: str | None
    metadata: NotRequired[dict[str, Any]]


class ChunkingResultV1(TypedDict):
    schema_version: Literal[1]
    chunks: list[ChunkV1]
    manifest: ChunkManifestV1
    receipt: ModuleRunReceiptV1


def _is_chunking_strategy_v1(value: object) -> TypeGuard[ChunkingStrategyV1]:
    return value in ("by_title", "by_character", "by_page", "layout_aware")


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Chunk contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Chunk contract field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Chunk contract field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Chunk contract field '{key}' must be an integer")
    return value


def _require_optional_int(payload: Mapping[str, object], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Chunk contract field '{key}' must be an integer or null")
    return value


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Chunk contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Chunk contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _optional_nonempty_unique_str_list(payload: Mapping[str, object], key: str) -> list[str] | None:
    if key not in payload:
        return None
    values = _require_str_list(payload, key)
    if any(not value for value in values):
        raise ValueError(f"Chunk contract field '{key}' entries must be non-empty")
    if len(values) != len(set(values)):
        raise ValueError(f"Chunk contract field '{key}' entries must be unique")
    return values


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Chunk contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Chunk contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Chunk contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _optional_notes(payload: Mapping[str, object], key: str = "metadata") -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Chunk contract field '{key}' must be an object or null")
    return dict(cast("Mapping[str, Any]", value))


def _validate_sha256(value: str, *, field_name: str) -> None:
    if len(value) != 64 or any(ch not in "0123456789abcdef" for ch in value):
        raise ValueError(f"Chunk contract field '{field_name}' must be a lowercase sha256 hex")


def validate_chunk_source_ref_v1(payload: Mapping[str, object]) -> ChunkSourceRefV1:
    schema_version = payload.get("schema_version")
    if schema_version != CHUNK_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunk source ref schema_version must be 1")
    source_ref: ChunkSourceRefV1 = {
        "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
        "source_artifact_kind": _require_str(payload, "source_artifact_kind"),
        "source_artifact_id": _require_optional_str(payload, "source_artifact_id"),
        "source_element_ids": _require_str_list(payload, "source_element_ids"),
        "source_sha256": _require_optional_str(payload, "source_sha256"),
        "page_number": _require_optional_int(payload, "page_number"),
    }
    if source_ref["source_sha256"] is not None:
        _validate_sha256(source_ref["source_sha256"], field_name="source_sha256")
    source_node_ids = _optional_nonempty_unique_str_list(payload, "source_node_ids")
    if source_node_ids is not None:
        source_ref["source_node_ids"] = source_node_ids
    source_page_refs = _optional_nonempty_unique_str_list(payload, "source_page_refs")
    if source_page_refs is not None:
        source_ref["source_page_refs"] = source_page_refs
    metadata = _optional_notes(payload)
    if metadata is not None:
        source_ref["metadata"] = metadata
    return source_ref


def validate_chunk_v1(payload: Mapping[str, object]) -> ChunkV1:
    schema_version = payload.get("schema_version")
    if schema_version != CHUNK_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunk schema_version must be 1")
    strategy = payload.get("strategy")
    if not _is_chunking_strategy_v1(strategy):
        raise ValueError("Chunk strategy must be by_title, by_character, by_page, or layout_aware")
    chunk: ChunkV1 = {
        "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
        "chunk_id": _require_str(payload, "chunk_id"),
        "chunk_index": _require_int(payload, "chunk_index"),
        "strategy": strategy,
        "text": _require_str(payload, "text"),
        "text_sha256": _require_str(payload, "text_sha256"),
        "char_start": _require_optional_int(payload, "char_start"),
        "char_end": _require_optional_int(payload, "char_end"),
        "source": validate_chunk_source_ref_v1(_require_mapping(payload, "source")),
    }
    if not chunk["chunk_id"].startswith("chunk_v1_"):
        raise ValueError("Chunk chunk_id must start with chunk_v1_")
    if chunk["chunk_index"] < 0:
        raise ValueError("Chunk chunk_index must be >= 0")
    _validate_sha256(chunk["text_sha256"], field_name="text_sha256")
    if chunk["text_sha256"] != _sha256_text(chunk["text"]):
        raise ValueError("Chunk text_sha256 must match sha256(text)")
    if chunk["char_start"] is not None and chunk["char_start"] < 0:
        raise ValueError("Chunk char_start must be >= 0 when present")
    if chunk["char_end"] is not None and chunk["char_end"] < 0:
        raise ValueError("Chunk char_end must be >= 0 when present")
    if (
        chunk["char_start"] is not None
        and chunk["char_end"] is not None
        and chunk["char_end"] < chunk["char_start"]
    ):
        raise ValueError("Chunk char_end must be >= char_start")
    if chunk["strategy"] == "layout_aware":
        source_node_ids = chunk["source"].get("source_node_ids", [])
        source_page_refs = chunk["source"].get("source_page_refs", [])
        page_number = chunk["source"]["page_number"]
        if not source_node_ids:
            raise ValueError("Layout-aware chunks must include source_node_ids")
        if page_number is None or page_number <= 0:
            raise ValueError("Layout-aware chunks must include a positive page_number")
        if source_page_refs != [f"page:{page_number - 1}"]:
            raise ValueError(
                "Layout-aware chunks must bind one zero-based source_page_ref to page_number"
            )
    metadata = _optional_notes(payload)
    if metadata is not None:
        chunk["metadata"] = metadata
    return chunk


def validate_chunking_config_v1(payload: Mapping[str, object]) -> ChunkingConfigV1:
    schema_version = payload.get("schema_version")
    if schema_version != CHUNK_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking config schema_version must be 1")
    strategy = payload.get("strategy")
    if not _is_chunking_strategy_v1(strategy):
        raise ValueError(
            "Chunking config strategy must be by_title, by_character, by_page, or layout_aware"
        )
    config: ChunkingConfigV1 = {
        "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
        "strategy": strategy,
        "max_chars": _require_int(payload, "max_chars"),
        "overlap_chars": _require_int(payload, "overlap_chars"),
        "include_empty": _require_bool(payload, "include_empty"),
        "preserve_metadata": _require_bool(payload, "preserve_metadata"),
        "title_element_types": _require_str_list(payload, "title_element_types"),
    }
    if config["max_chars"] <= 0:
        raise ValueError("Chunking config max_chars must be > 0")
    if config["overlap_chars"] < 0:
        raise ValueError("Chunking config overlap_chars must be >= 0")
    if config["overlap_chars"] >= config["max_chars"]:
        raise ValueError("Chunking config overlap_chars must be < max_chars")
    metadata = _optional_notes(payload)
    if metadata is not None:
        config["metadata"] = metadata
    return config


def validate_chunk_manifest_v1(payload: Mapping[str, object]) -> ChunkManifestV1:
    schema_version = payload.get("schema_version")
    if schema_version != CHUNK_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunk manifest schema_version must be 1")
    strategy = _require_str(payload, "strategy")
    if not _is_chunking_strategy_v1(strategy):
        raise ValueError(
            "Chunk manifest strategy must be by_title, by_character, by_page, or layout_aware"
        )
    manifest: ChunkManifestV1 = {
        "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
        "module_id": _require_str(payload, "module_id"),
        "strategy": strategy,
        "chunk_count": _require_int(payload, "chunk_count"),
        "chunks_sha256": _require_str(payload, "chunks_sha256"),
        "chunks_path": _require_str(payload, "chunks_path"),
        "config_sha256": _require_str(payload, "config_sha256"),
        "source_artifact_kind": _require_str(payload, "source_artifact_kind"),
        "source_artifact_id": _require_optional_str(payload, "source_artifact_id"),
        "run_id": _require_str(payload, "run_id"),
        "workflow_plan_id": _require_optional_str(payload, "workflow_plan_id"),
        "compile_id": _require_optional_str(payload, "compile_id"),
    }
    if manifest["module_id"] != "chunker":
        raise ValueError("Chunk manifest module_id must be chunker")
    if manifest["chunk_count"] < 0:
        raise ValueError("Chunk manifest chunk_count must be >= 0")
    _validate_sha256(manifest["chunks_sha256"], field_name="chunks_sha256")
    _validate_sha256(manifest["config_sha256"], field_name="config_sha256")
    metadata = _optional_notes(payload)
    if metadata is not None:
        manifest["metadata"] = metadata
    return manifest


def validate_chunking_result_v1(payload: Mapping[str, object]) -> ChunkingResultV1:
    schema_version = payload.get("schema_version")
    if schema_version != CHUNK_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking result schema_version must be 1")
    chunks = [validate_chunk_v1(item) for item in _require_mapping_list(payload, "chunks")]
    manifest = validate_chunk_manifest_v1(_require_mapping(payload, "manifest"))
    receipt = validate_module_run_receipt_v1(_require_mapping(payload, "receipt"))
    if receipt["schema_version"] != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Chunking result receipt schema_version must match module runtime schema")
    if len(chunks) != manifest["chunk_count"]:
        raise ValueError("Chunking result manifest chunk_count must equal len(chunks)")
    for expected_index, chunk in enumerate(chunks):
        if chunk["chunk_index"] != expected_index:
            raise ValueError("Chunking result chunk_index values must start at 0 and be contiguous")
        if chunk["strategy"] != manifest["strategy"]:
            raise ValueError("Chunking result chunk strategy must match manifest strategy")
    if receipt["module_id"] != "chunker":
        raise ValueError("Chunking result receipt module_id must be chunker")
    if receipt["output"] is None or receipt["output"]["output_artifact_kind"] != "chunks":
        raise ValueError("Chunking result receipt output must be a chunks artifact")
    if receipt["input"]["module_id"] != "chunker":
        raise ValueError("Chunking result receipt input.module_id must be chunker")
    return {
        "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
        "chunks": chunks,
        "manifest": manifest,
        "receipt": receipt,
    }
