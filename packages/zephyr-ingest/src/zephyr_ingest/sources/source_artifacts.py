from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from os import PathLike
from pathlib import Path
from typing import Any, Literal, cast

from zephyr_core.contracts.v2.chunk_contracts import (
    CHUNK_CONTRACT_SCHEMA_VERSION,
    ChunkSourceRefV1,
    ChunkV1,
    validate_chunk_source_ref_v1,
    validate_chunk_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    validate_module_artifact_ref_v1,
)
from zephyr_core.contracts.v2.source_artifact_runtime_contracts import (
    SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
    SourceArtifactConfigV1,
    SourceArtifactManifestV1,
    SourceArtifactReadResultV1,
    SourceArtifactRefV1,
    canonical_source_artifact_json_v1,
    sha256_source_artifact_text_v1,
    validate_source_artifact_config_v1,
    validate_source_artifact_manifest_v1,
    validate_source_artifact_read_result_v1,
    validate_source_artifact_ref_v1,
)

_ALLOWED_TEXT_EXTENSIONS = {".txt", ".md", ".markdown"}
_REJECTED_BINARY_EXTENSIONS = {
    ".pdf",
    ".png",
    ".jpg",
    ".jpeg",
    ".docx",
    ".xlsx",
    ".pptx",
}
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_MARKERS = ("sk-", "bearer ", "authorization")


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
        return any(marker in lowered for marker in _SECRET_KEY_MARKERS + _SECRET_VALUE_MARKERS)
    return False


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(content, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _artifact_ref_for_path(
    *,
    artifact_kind: str,
    artifact_id: str,
    path: Path,
    metadata: Mapping[str, Any] | None = None,
) -> ModuleArtifactRefV1:
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "path": str(path.resolve()),
        "sha256": _sha256_bytes(path.read_bytes()),
        "size_bytes": path.stat().st_size,
        "media_type": "application/json",
    }
    if metadata is not None:
        artifact_ref["metadata"] = dict(metadata)
    return validate_module_artifact_ref_v1(artifact_ref)


def _safe_metadata(value: object, *, field_name: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise TypeError(f"{field_name} must be an object or null")
    metadata = dict(cast("Mapping[str, Any]", value))
    if _contains_secret_like_data(metadata):
        raise ValueError(f"{field_name} must not contain secret-like data")
    return metadata


def _require_mapping_list(value: object, *, field_name: str) -> list[Mapping[str, object]]:
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list")
    items: list[Mapping[str, object]] = []
    for item in cast("list[object]", value):
        if not isinstance(item, Mapping):
            raise TypeError(f"{field_name} entries must be objects")
        items.append(cast("Mapping[str, object]", item))
    return items


def _coerce_optional_str(value: object, *, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string or null")
    return value


def _coerce_text(value: object, *, field_name: str) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a string or null")
    return value


def _coerce_optional_int(value: object, *, field_name: str) -> int | None:
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{field_name} must be an integer or null")
    return value


def _coerce_vector(value: object, *, field_name: str) -> list[float]:
    if not isinstance(value, list):
        raise TypeError(f"{field_name} must be a list")
    vector: list[float] = []
    for item in cast("list[object]", value):
        if not isinstance(item, (int, float)) or isinstance(item, bool):
            raise TypeError(f"{field_name} entries must be numbers")
        vector.append(float(item))
    if not vector:
        raise ValueError(f"{field_name} must be non-empty")
    return vector


def _build_chunk_id(
    *,
    source_id: str,
    chunk_index: int,
    text_sha256: str,
    source_element_ids: list[str],
) -> str:
    material = {
        "source_id": source_id,
        "chunk_index": chunk_index,
        "text_sha256": text_sha256,
        "source_element_ids": source_element_ids,
    }
    return f"chunk_v1_{sha256_source_artifact_text_v1(canonical_source_artifact_json_v1(material))}"


def _output_artifact_id(output_artifact_kind: str, payload_sha256: str) -> str:
    return f"{output_artifact_kind}_v1_{payload_sha256[:24]}"


def _artifact_count(payload: dict[str, Any], *, output_artifact_kind: str) -> int:
    if output_artifact_kind == "text_documents":
        return len(cast("list[object]", payload["text_documents"]))
    if output_artifact_kind == "partition_elements":
        return len(cast("list[object]", payload["elements"]))
    if output_artifact_kind == "chunks":
        return len(cast("list[object]", payload["chunks"]))
    if output_artifact_kind == "existing_vector":
        return len(cast("list[object]", payload["existing_vectors"]))
    raise ValueError(f"Unsupported output_artifact_kind '{output_artifact_kind}'")


def _payload_sha256(payload: dict[str, Any]) -> str:
    return sha256_source_artifact_text_v1(canonical_source_artifact_json_v1(payload))


def _config_sha256(config: SourceArtifactConfigV1) -> str:
    return sha256_source_artifact_text_v1(canonical_source_artifact_json_v1(config))


def _source_uri_for_config(config: SourceArtifactConfigV1) -> str:
    if config["source_kind"] == "local_text_file":
        path_value = config["path"]
        if path_value is None:
            raise ValueError("local_text_file requires path")
        return f"local_text_file://{Path(path_value).name}"
    return f"inline://{config['source_kind']}/{config['source_id']}"


def _source_ref_for_inline(
    *,
    config: SourceArtifactConfigV1,
    payload_sha256: str,
    size_bytes: int | None,
    metadata: Mapping[str, Any] | None = None,
) -> SourceArtifactRefV1:
    source_uri = _source_uri_for_config(config)
    source_ref: SourceArtifactRefV1 = {
        "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "source_kind": config["source_kind"],
        "source_id": config["source_id"],
        "source_uri": source_uri,
        "source_sha256": sha256_source_artifact_text_v1(source_uri),
        "content_sha256": payload_sha256,
        "size_bytes": size_bytes,
    }
    if metadata is not None:
        source_ref["metadata"] = dict(metadata)
    return validate_source_artifact_ref_v1(source_ref)


def _local_path(config: SourceArtifactConfigV1) -> Path:
    path_value = config["path"]
    if path_value is None:
        raise ValueError("local_text_file requires path")
    normalized_parts = path_value.replace("\\", "/").split("/")
    if any(part == ".." for part in normalized_parts):
        raise ValueError("SRC1 local_text_file path traversal is not allowed")
    candidate = Path(path_value)
    if any(part == ".." for part in candidate.parts):
        raise ValueError("SRC1 local_text_file path traversal is not allowed")
    if candidate.is_symlink():
        raise ValueError("SRC1 local_text_file symlink inputs are not supported")
    if candidate.is_dir():
        raise ValueError("SRC1 local_text_file directory paths are not supported")
    if not candidate.exists():
        raise ValueError("SRC1 local_text_file path does not exist")
    return candidate.resolve()


def _normalize_text_documents_payload(
    *,
    config: SourceArtifactConfigV1,
    inline_payload: Mapping[str, Any] | list[Mapping[str, Any]],
) -> dict[str, Any]:
    if isinstance(inline_payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", inline_payload)
        if "text_documents" in payload_mapping:
            raw_documents = _require_mapping_list(
                payload_mapping.get("text_documents"),
                field_name="text_documents",
            )
        elif "documents" in payload_mapping:
            raw_documents = _require_mapping_list(
                payload_mapping.get("documents"),
                field_name="documents",
            )
        else:
            raise ValueError(
                "inline_text_documents requires text_documents/documents list or a list payload"
            )
    else:
        raw_documents = _require_mapping_list(inline_payload, field_name="text_documents")

    documents: list[dict[str, Any]] = []
    for index, item in enumerate(raw_documents):
        text = _coerce_optional_str(item.get("text"), field_name="text") or _coerce_optional_str(
            item.get("content"),
            field_name="content",
        )
        if text is None or not text:
            raise ValueError("inline_text_documents entries must include non-empty text or content")
        text_sha256 = _coerce_optional_str(item.get("text_sha256"), field_name="text_sha256")
        normalized_sha256 = sha256_source_artifact_text_v1(text)
        if text_sha256 is not None and text_sha256 != normalized_sha256:
            raise ValueError("inline_text_documents text_sha256 must match sha256(text)")
        document_id = (
            _coerce_optional_str(
                item.get("document_id") or item.get("id"),
                field_name="document_id",
            )
            or f"{config['source_id']}_doc_{index}"
        )
        metadata = _safe_metadata(item.get("metadata"), field_name="text_documents.metadata")
        source = item.get("source")
        if source is not None and not isinstance(source, Mapping):
            raise TypeError("text_documents source must be an object or null")
        source_mapping = (
            dict(cast("Mapping[str, Any]", source)) if isinstance(source, Mapping) else {}
        )
        if _contains_secret_like_data(source_mapping):
            raise ValueError("text_documents source must not contain secret-like data")
        documents.append(
            {
                "document_id": document_id,
                "text": text,
                "text_sha256": normalized_sha256,
                "metadata": metadata,
                "source": source_mapping or None,
            }
        )
    return {"text_documents": documents}


def _normalize_partition_elements_payload(
    *,
    inline_payload: Mapping[str, Any] | list[Mapping[str, Any]],
) -> dict[str, Any]:
    if isinstance(inline_payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", inline_payload)
        if "elements" in payload_mapping:
            raw_elements = _require_mapping_list(
                payload_mapping.get("elements"),
                field_name="elements",
            )
        elif "partition_elements" in payload_mapping:
            raw_elements = _require_mapping_list(
                payload_mapping.get("partition_elements"),
                field_name="partition_elements",
            )
        else:
            raise ValueError(
                "inline_partition_elements requires elements/partition_elements list "
                "or a list payload"
            )
    else:
        raw_elements = _require_mapping_list(inline_payload, field_name="elements")

    elements: list[dict[str, Any]] = []
    for index, item in enumerate(raw_elements):
        element_id = (
            _coerce_optional_str(
                item.get("element_id") or item.get("id"),
                field_name="element_id",
            )
            or f"element_{index}"
        )
        metadata = _safe_metadata(item.get("metadata"), field_name="partition_elements.metadata")
        if "text" in item:
            _coerce_text(item.get("text"), field_name="text")
        normalized = dict(cast("Mapping[str, Any]", item))
        normalized["element_id"] = element_id
        normalized["metadata"] = metadata
        if _contains_secret_like_data(normalized):
            raise ValueError("partition_elements entries must not contain secret-like data")
        elements.append(normalized)
    return {"elements": elements}


def _normalize_chunks_payload(
    *,
    inline_payload: Mapping[str, Any] | list[Mapping[str, Any]],
) -> dict[str, Any]:
    if isinstance(inline_payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", inline_payload)
        if "chunks" not in payload_mapping:
            raise ValueError("inline_chunks requires chunks list or a list payload")
        raw_chunks = _require_mapping_list(payload_mapping.get("chunks"), field_name="chunks")
    else:
        raw_chunks = _require_mapping_list(inline_payload, field_name="chunks")
    chunks = [validate_chunk_v1(item) for item in raw_chunks]
    return {"chunks": chunks}


def _normalize_existing_chunk_records_payload(
    *,
    config: SourceArtifactConfigV1,
    inline_payload: Mapping[str, Any] | list[Mapping[str, Any]],
) -> dict[str, Any]:
    if isinstance(inline_payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", inline_payload)
        if "records" in payload_mapping:
            raw_records = _require_mapping_list(
                payload_mapping.get("records"),
                field_name="records",
            )
        elif "existing_chunks" in payload_mapping:
            raw_records = _require_mapping_list(
                payload_mapping.get("existing_chunks"),
                field_name="existing_chunks",
            )
        else:
            raise ValueError(
                "existing_chunk_records requires records/existing_chunks list or a list payload"
            )
    else:
        raw_records = _require_mapping_list(inline_payload, field_name="records")

    chunks: list[ChunkV1] = []
    for index, item in enumerate(raw_records):
        text = _coerce_optional_str(item.get("text"), field_name="text")
        if text is None or not text:
            raise ValueError("existing_chunk_records entries must include non-empty text")
        text_sha256 = _coerce_optional_str(item.get("text_sha256"), field_name="text_sha256")
        normalized_sha256 = sha256_source_artifact_text_v1(text)
        if text_sha256 is not None and text_sha256 != normalized_sha256:
            raise ValueError("existing_chunk_records text_sha256 must match sha256(text)")
        record_id = (
            _coerce_optional_str(
                item.get("chunk_id") or item.get("id") or item.get("record_id"),
                field_name="chunk_id",
            )
            or f"{config['source_id']}_chunk_{index}"
        )
        metadata = _safe_metadata(
            item.get("metadata"),
            field_name="existing_chunk_records.metadata",
        )
        source_value = item.get("source")
        source_ref: ChunkSourceRefV1
        if isinstance(source_value, Mapping):
            source_ref = validate_chunk_source_ref_v1(cast("Mapping[str, object]", source_value))
        else:
            page_number = _coerce_optional_int(
                item.get("page_number", metadata.get("page_number")),
                field_name="page_number",
            )
            source_ref = validate_chunk_source_ref_v1(
                {
                    "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
                    "source_artifact_kind": "existing_chunk",
                    "source_artifact_id": config["source_id"],
                    "source_element_ids": [record_id],
                    "source_sha256": None,
                    "page_number": page_number,
                }
            )
        chunk_index = _coerce_optional_int(item.get("chunk_index"), field_name="chunk_index")
        normalized_chunk_index = index if chunk_index is None else chunk_index
        chunk_id = _coerce_optional_str(item.get("chunk_id"), field_name="chunk_id")
        if chunk_id is None:
            chunk_id = _build_chunk_id(
                source_id=config["source_id"],
                chunk_index=normalized_chunk_index,
                text_sha256=normalized_sha256,
                source_element_ids=source_ref["source_element_ids"],
            )
        chunk = validate_chunk_v1(
            {
                "schema_version": CHUNK_CONTRACT_SCHEMA_VERSION,
                "chunk_id": chunk_id,
                "chunk_index": normalized_chunk_index,
                "strategy": _coerce_optional_str(item.get("strategy"), field_name="strategy")
                or "by_character",
                "text": text,
                "text_sha256": normalized_sha256,
                "char_start": _coerce_optional_int(item.get("char_start"), field_name="char_start"),
                "char_end": _coerce_optional_int(item.get("char_end"), field_name="char_end"),
                "source": source_ref,
                "metadata": metadata,
            }
        )
        chunks.append(chunk)
    return {"chunks": chunks}


def _normalize_existing_vector_records_payload(
    *,
    config: SourceArtifactConfigV1,
    inline_payload: Mapping[str, Any] | list[Mapping[str, Any]],
) -> dict[str, Any]:
    if isinstance(inline_payload, Mapping):
        payload_mapping = cast("Mapping[str, object]", inline_payload)
        if "records" in payload_mapping:
            raw_records = _require_mapping_list(
                payload_mapping.get("records"),
                field_name="records",
            )
        elif "existing_vectors" in payload_mapping:
            raw_records = _require_mapping_list(
                payload_mapping.get("existing_vectors"),
                field_name="existing_vectors",
            )
        else:
            raise ValueError(
                "existing_vector_records requires records/existing_vectors list or a list payload"
            )
    else:
        raw_records = _require_mapping_list(inline_payload, field_name="records")

    normalized_records: list[dict[str, Any]] = []
    for index, item in enumerate(raw_records):
        vector = _coerce_vector(item.get("vector"), field_name="vector")
        vector_sha256 = _coerce_optional_str(item.get("vector_sha256"), field_name="vector_sha256")
        normalized_vector_sha256 = sha256_source_artifact_text_v1(
            canonical_source_artifact_json_v1(vector)
        )
        if vector_sha256 is not None and vector_sha256 != normalized_vector_sha256:
            raise ValueError("existing_vector_records vector_sha256 must match vector")
        record_id = (
            _coerce_optional_str(
                item.get("id")
                or item.get("record_id")
                or item.get("point_id")
                or item.get("vector_id"),
                field_name="id",
            )
            or f"{config['source_id']}_vector_{index}"
        )
        text = _coerce_optional_str(item.get("text"), field_name="text")
        metadata = _safe_metadata(
            item.get("metadata"),
            field_name="existing_vector_records.metadata",
        )
        source_value = item.get("source")
        source_mapping = (
            dict(cast("Mapping[str, Any]", source_value))
            if isinstance(source_value, Mapping)
            else {
                "source_artifact_kind": "existing_vector",
                "source_artifact_id": config["source_id"],
            }
        )
        if _contains_secret_like_data(source_mapping):
            raise ValueError("existing_vector_records source must not contain secret-like data")
        normalized_records.append(
            {
                "record_id": record_id,
                "text": text,
                "text_sha256": (None if text is None else sha256_source_artifact_text_v1(text)),
                "vector": vector,
                "vector_sha256": normalized_vector_sha256,
                "metadata": metadata,
                "source": source_mapping,
            }
        )
    return {"existing_vectors": normalized_records}


def _local_text_file_payload(
    config: SourceArtifactConfigV1,
) -> tuple[dict[str, Any], SourceArtifactRefV1]:
    path = _local_path(config)
    extension = path.suffix.lower()
    if extension in _REJECTED_BINARY_EXTENSIONS:
        raise ValueError(f"SRC1 local_text_file does not support '{extension}' files")
    if extension not in _ALLOWED_TEXT_EXTENSIONS:
        raise ValueError(f"SRC1 local_text_file only supports {sorted(_ALLOWED_TEXT_EXTENSIONS)}")
    raw_bytes = path.read_bytes()
    if len(raw_bytes) > config["max_bytes"]:
        raise ValueError("SRC1 local_text_file exceeds max_bytes")
    if b"\x00" in raw_bytes and not config["allow_binary"]:
        raise ValueError("SRC1 local_text_file detected binary-looking content")
    try:
        text = raw_bytes.decode(config["encoding"])
    except UnicodeDecodeError as exc:
        raise ValueError("SRC1 local_text_file must decode as UTF-8 text") from exc
    if not text:
        raise ValueError("SRC1 local_text_file content must be non-empty")
    content_sha256 = sha256_source_artifact_text_v1(text)
    source_sha256 = _sha256_bytes(raw_bytes)
    document_id = f"{config['source_id']}_document"
    payload = {
        "text_documents": [
            {
                "document_id": document_id,
                "text": text,
                "text_sha256": content_sha256,
                "metadata": {
                    "filename": path.name,
                    "stem": path.stem,
                    "extension": extension,
                },
                "source": {
                    "source_artifact_kind": "local_text_file",
                    "source_artifact_id": config["source_id"],
                },
            }
        ]
    }
    source_ref = validate_source_artifact_ref_v1(
        {
            "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "source_kind": config["source_kind"],
            "source_id": config["source_id"],
            "source_uri": f"local_text_file://{path.name}",
            "source_sha256": source_sha256,
            "content_sha256": content_sha256,
            "size_bytes": len(raw_bytes),
            "metadata": {
                "filename": path.name,
                "stem": path.stem,
                "extension": extension,
            },
        }
    )
    return payload, source_ref


def default_source_artifact_config_v1(
    *,
    source_kind: Literal[
        "inline_text_documents",
        "inline_partition_elements",
        "inline_chunks",
        "local_text_file",
        "existing_chunk_records",
        "existing_vector_records",
    ],
    source_id: str,
    path: str | None = None,
    encoding: str = "utf-8",
    max_bytes: int = 5 * 1024 * 1024,
    allow_binary: bool = False,
    allow_network: bool = False,
    allow_credentials: bool = False,
    metadata: Mapping[str, Any] | None = None,
) -> SourceArtifactConfigV1:
    payload: SourceArtifactConfigV1 = {
        "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "source_kind": source_kind,
        "source_id": source_id,
        "path": path,
        "encoding": encoding,
        "max_bytes": max_bytes,
        "allow_binary": allow_binary,
        "allow_network": allow_network,
        "allow_credentials": allow_credentials,
    }
    if metadata is not None:
        payload["metadata"] = dict(metadata)
    return validate_source_artifact_config_v1(payload)


def write_source_artifact_payload_v1(
    *,
    payload: dict[str, Any],
    output_dir: str | PathLike[str],
) -> Path:
    output_path = Path(output_dir) / "source_artifact_payload.json"
    _atomic_write_text(output_path, canonical_source_artifact_json_v1(payload, pretty=True))
    return output_path


def read_source_artifact_payload_v1(
    *,
    payload_path: str | PathLike[str],
) -> dict[str, Any] | list[dict[str, Any]]:
    loaded = json.loads(Path(payload_path).read_text(encoding="utf-8"))
    if not isinstance(loaded, (dict, list)):
        raise TypeError("SRC1 source_artifact_payload.json must be an object or list")
    return cast("dict[str, Any] | list[dict[str, Any]]", loaded)


def write_source_artifact_manifest_v1(
    *,
    manifest: SourceArtifactManifestV1,
    output_dir: str | PathLike[str],
) -> Path:
    output_path = Path(output_dir) / "source_artifact_manifest.json"
    validated_manifest = validate_source_artifact_manifest_v1(manifest)
    _atomic_write_text(
        output_path,
        canonical_source_artifact_json_v1(validated_manifest, pretty=True),
    )
    return output_path


def read_source_artifact_manifest_v1(
    *,
    manifest_path: str | PathLike[str],
) -> SourceArtifactManifestV1:
    loaded = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    if not isinstance(loaded, Mapping):
        raise TypeError("SRC1 source_artifact_manifest.json must be a JSON object")
    return validate_source_artifact_manifest_v1(cast("Mapping[str, object]", loaded))


def read_source_artifact_v1(
    *,
    config: SourceArtifactConfigV1,
    inline_payload: Mapping[str, Any] | list[Mapping[str, Any]] | None = None,
    output_dir: str | PathLike[str],
    run_id: str | None = None,
    workflow_plan_id: str | None = None,
    compile_id: str | None = None,
) -> SourceArtifactReadResultV1:
    validated_config = validate_source_artifact_config_v1(config)

    if validated_config["source_kind"] == "local_text_file":
        normalized_payload, source_ref = _local_text_file_payload(validated_config)
    else:
        if inline_payload is None:
            raise ValueError("SRC1 inline and existing-record source kinds require inline_payload")
        if validated_config["source_kind"] == "inline_text_documents":
            normalized_payload = _normalize_text_documents_payload(
                config=validated_config,
                inline_payload=inline_payload,
            )
            source_ref = _source_ref_for_inline(
                config=validated_config,
                payload_sha256=_payload_sha256(normalized_payload),
                size_bytes=len(
                    canonical_source_artifact_json_v1(normalized_payload).encode("utf-8")
                ),
            )
        elif validated_config["source_kind"] == "inline_partition_elements":
            normalized_payload = _normalize_partition_elements_payload(
                inline_payload=inline_payload
            )
            source_ref = _source_ref_for_inline(
                config=validated_config,
                payload_sha256=_payload_sha256(normalized_payload),
                size_bytes=len(
                    canonical_source_artifact_json_v1(normalized_payload).encode("utf-8")
                ),
            )
        elif validated_config["source_kind"] == "inline_chunks":
            normalized_payload = _normalize_chunks_payload(inline_payload=inline_payload)
            source_ref = _source_ref_for_inline(
                config=validated_config,
                payload_sha256=_payload_sha256(normalized_payload),
                size_bytes=len(
                    canonical_source_artifact_json_v1(normalized_payload).encode("utf-8")
                ),
            )
        elif validated_config["source_kind"] == "existing_chunk_records":
            normalized_payload = _normalize_existing_chunk_records_payload(
                config=validated_config,
                inline_payload=inline_payload,
            )
            source_ref = _source_ref_for_inline(
                config=validated_config,
                payload_sha256=_payload_sha256(normalized_payload),
                size_bytes=len(
                    canonical_source_artifact_json_v1(normalized_payload).encode("utf-8")
                ),
            )
        elif validated_config["source_kind"] == "existing_vector_records":
            normalized_payload = _normalize_existing_vector_records_payload(
                config=validated_config,
                inline_payload=inline_payload,
            )
            source_ref = _source_ref_for_inline(
                config=validated_config,
                payload_sha256=_payload_sha256(normalized_payload),
                size_bytes=len(
                    canonical_source_artifact_json_v1(normalized_payload).encode("utf-8")
                ),
            )
        else:
            raise ValueError(f"Unsupported SRC1 source_kind '{validated_config['source_kind']}'")

    output_artifact_kind = {
        "inline_text_documents": "text_documents",
        "inline_partition_elements": "partition_elements",
        "inline_chunks": "chunks",
        "local_text_file": "text_documents",
        "existing_chunk_records": "chunks",
        "existing_vector_records": "existing_vector",
    }[validated_config["source_kind"]]
    payload_sha256 = _payload_sha256(normalized_payload)
    config_sha256 = _config_sha256(validated_config)
    output_artifact_id = _output_artifact_id(output_artifact_kind, payload_sha256)

    output_path = write_source_artifact_payload_v1(
        payload=normalized_payload,
        output_dir=output_dir,
    )
    manifest: SourceArtifactManifestV1 = validate_source_artifact_manifest_v1(
        {
            "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "source_kind": validated_config["source_kind"],
            "source_id": validated_config["source_id"],
            "output_artifact_kind": output_artifact_kind,
            "output_artifact_id": output_artifact_id,
            "artifact_count": _artifact_count(
                normalized_payload,
                output_artifact_kind=output_artifact_kind,
            ),
            "source_ref": source_ref,
            "payload_sha256": payload_sha256,
            "config_sha256": config_sha256,
            "artifact_path": str(output_path.resolve()),
            "manifest_path": str((Path(output_dir) / "source_artifact_manifest.json").resolve()),
            "run_id": run_id,
            "workflow_plan_id": workflow_plan_id,
            "compile_id": compile_id,
            "metadata": dict(validated_config.get("metadata", {})) or None,
        }
    )
    manifest_path = write_source_artifact_manifest_v1(manifest=manifest, output_dir=output_dir)

    artifact_descriptors: list[ModuleArtifactRefV1] = [
        _artifact_ref_for_path(
            artifact_kind="source_artifact_payload",
            artifact_id=f"source_artifact_payload_v1_{payload_sha256[:24]}",
            path=output_path,
            metadata={
                "output_artifact_kind": output_artifact_kind,
                "source_kind": validated_config["source_kind"],
            },
        ),
        _artifact_ref_for_path(
            artifact_kind="source_artifact_manifest",
            artifact_id=f"source_artifact_manifest_v1_{payload_sha256[:24]}",
            path=manifest_path,
            metadata={
                "output_artifact_kind": output_artifact_kind,
                "source_kind": validated_config["source_kind"],
            },
        ),
    ]
    return validate_source_artifact_read_result_v1(
        {
            "schema_version": SOURCE_ARTIFACT_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "source_kind": validated_config["source_kind"],
            "source_id": validated_config["source_id"],
            "output_artifact_kind": output_artifact_kind,
            "output_artifact_id": output_artifact_id,
            "payload": normalized_payload,
            "manifest": manifest,
            "artifact_descriptors": artifact_descriptors,
            "error_code": None,
            "error_message": None,
            "metadata": dict(validated_config.get("metadata", {})) or None,
        }
    )


__all__ = [
    "default_source_artifact_config_v1",
    "read_source_artifact_v1",
    "write_source_artifact_payload_v1",
    "read_source_artifact_payload_v1",
    "write_source_artifact_manifest_v1",
    "read_source_artifact_manifest_v1",
]
