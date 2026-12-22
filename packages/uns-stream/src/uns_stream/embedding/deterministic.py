from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2.chunk_contracts import ChunkV1, validate_chunk_v1
from zephyr_core.contracts.v2.embedding_contracts import (
    EMBEDDING_CONTRACT_SCHEMA_VERSION,
    EmbeddedChunkSourceRefV1,
    EmbeddedChunkV1,
    EmbeddingConfigV1,
    EmbeddingManifestV1,
    EmbeddingResultV1,
    EmbeddingVectorV1,
    validate_embedded_chunk_v1,
    validate_embedding_config_v1,
    validate_embedding_manifest_v1,
    validate_embedding_result_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleArtifactRefV1,
    ModuleRunContextV1,
    ModuleRunInputV1,
    ModuleRunOutputV1,
    ModuleRunReceiptV1,
    validate_module_artifact_ref_v1,
    validate_module_run_context_v1,
    validate_module_run_input_v1,
    validate_module_run_output_v1,
    validate_module_run_receipt_v1,
)

_SUPPORTED_INPUT_ARTIFACT_KIND = "chunks"
_PROVIDER = "deterministic_local"
_MODEL = "deterministic-hash-v1"
_FLOAT_PRECISION = 10


def _canonical_json_text(payload: object, *, pretty: bool = False) -> str:
    if pretty:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_path(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


def _atomic_write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(text, encoding="utf-8", newline="\n")
    tmp_path.replace(path)


def _config_sha256(config: EmbeddingConfigV1) -> str:
    return _sha256_text(_canonical_json_text(config))


def _build_input_sha256(input_payload: Mapping[str, Any] | list[Mapping[str, Any]]) -> str:
    return _sha256_text(_canonical_json_text(input_payload))


def _artifact_ref_for_path(
    *,
    artifact_kind: str,
    artifact_id: str,
    path: Path,
    media_type: str,
    metadata: dict[str, Any] | None = None,
) -> ModuleArtifactRefV1:
    artifact_ref: ModuleArtifactRefV1 = {
        "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
        "artifact_kind": artifact_kind,
        "artifact_id": artifact_id,
        "path": str(path.resolve()),
        "sha256": _sha256_path(path),
        "size_bytes": path.stat().st_size,
        "media_type": media_type,
    }
    if metadata is not None:
        artifact_ref["metadata"] = metadata
    return validate_module_artifact_ref_v1(artifact_ref)


def _round_float(value: float) -> float:
    rounded = round(value, _FLOAT_PRECISION)
    if rounded == 0:
        return 0.0
    return rounded


def _vector_sha256(dimensions: int, values: list[float]) -> str:
    return _sha256_text(_canonical_json_text({"dimensions": dimensions, "values": values}))


def _zero_vector(dimensions: int) -> EmbeddingVectorV1:
    values = [0.0] * dimensions
    return {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "dimensions": dimensions,
        "values": values,
        "vector_sha256": _vector_sha256(dimensions, values),
    }


def _build_vector(text: str, config: EmbeddingConfigV1) -> EmbeddingVectorV1:
    if not text.strip():
        return _zero_vector(config["dimensions"])

    seed = _canonical_json_text(
        {
            "text": text,
            "model": config["model"],
            "provider": config["provider"],
            "dimensions": config["dimensions"],
            "normalize": config["normalize"],
        }
    )
    required_bytes = config["dimensions"] * 4
    blocks: list[bytes] = []
    block_index = 0
    while sum(len(block) for block in blocks) < required_bytes:
        digest = hashlib.sha256(f"{seed}:{block_index}".encode("utf-8")).digest()
        blocks.append(digest)
        block_index += 1
    raw_bytes = b"".join(blocks)[:required_bytes]
    values: list[float] = []
    for index in range(config["dimensions"]):
        word = raw_bytes[index * 4 : (index + 1) * 4]
        scaled = (int.from_bytes(word, byteorder="big", signed=False) / 4294967295.0) * 2.0 - 1.0
        values.append(scaled)
    if config["normalize"]:
        norm = math.sqrt(sum(value * value for value in values))
        if norm > 0:
            values = [value / norm for value in values]
    rounded_values = [_round_float(value) for value in values]
    vector: EmbeddingVectorV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "dimensions": config["dimensions"],
        "values": rounded_values,
        "vector_sha256": _vector_sha256(config["dimensions"], rounded_values),
    }
    return vector


def _normalize_chunks(
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    *,
    input_artifact_kind: str,
) -> list[ChunkV1]:
    if input_artifact_kind != _SUPPORTED_INPUT_ARTIFACT_KIND:
        raise ValueError(f"Unsupported input_artifact_kind: {input_artifact_kind}")

    if isinstance(input_payload, list):
        raw_chunks: object = input_payload
    else:
        container = cast("Mapping[str, object]", input_payload)
        if "chunks" in container:
            raw_chunks = container["chunks"]
        elif "chunking_result" in container:
            chunking_result = container["chunking_result"]
            if not isinstance(chunking_result, Mapping):
                raise TypeError("chunking_result must be an object when provided")
            raw_chunks = cast("Mapping[str, object]", chunking_result).get("chunks")
        else:
            raise ValueError("chunks input payload must contain 'chunks' or 'chunking_result'")

    if not isinstance(raw_chunks, list):
        raise TypeError("chunks input payload must resolve to a list of chunks")

    chunks: list[ChunkV1] = []
    for item in cast("list[object]", raw_chunks):
        if not isinstance(item, Mapping):
            raise TypeError("chunks entries must be objects")
        chunks.append(validate_chunk_v1(cast("Mapping[str, object]", item)))
    for expected_index, chunk in enumerate(chunks):
        if chunk["chunk_index"] != expected_index:
            raise ValueError("chunks input chunk_index values must start at 0 and be contiguous")
    return chunks


def _embedded_source_ref(
    *,
    chunk: ChunkV1,
    preserve_metadata: bool,
) -> EmbeddedChunkSourceRefV1:
    source_ref: EmbeddedChunkSourceRefV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "chunk_id": chunk["chunk_id"],
        "chunk_index": chunk["chunk_index"],
        "chunk_text_sha256": chunk["text_sha256"],
        "source_artifact_kind": chunk["source"]["source_artifact_kind"],
        "source_artifact_id": chunk["source"]["source_artifact_id"],
        "source_element_ids": list(chunk["source"]["source_element_ids"]),
        "page_number": chunk["source"]["page_number"],
    }
    if preserve_metadata and "metadata" in chunk["source"]:
        source_ref["metadata"] = dict(chunk["source"]["metadata"])
    return source_ref


def default_embedding_config_v1(
    *,
    dimensions: int = 16,
    normalize: bool = True,
    preserve_metadata: bool = True,
) -> EmbeddingConfigV1:
    return validate_embedding_config_v1(
        {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "provider": _PROVIDER,
            "model": _MODEL,
            "dimensions": dimensions,
            "normalize": normalize,
            "preserve_metadata": preserve_metadata,
        }
    )


def build_embedded_chunk_id_v1(
    *,
    chunk_id: str,
    text_sha256: str,
    embedding_config_sha256: str,
    vector_sha256: str,
) -> str:
    material = {
        "chunk_id": chunk_id,
        "text_sha256": text_sha256,
        "embedding_config_sha256": embedding_config_sha256,
        "vector_sha256": vector_sha256,
    }
    return f"embchunk_v1_{_sha256_text(_canonical_json_text(material))}"


def write_embedded_chunks_jsonl_v1(
    path: str | Path,
    embedded_chunks: Sequence[EmbeddedChunkV1],
) -> str:
    target_path = Path(path)
    lines = "".join(
        _canonical_json_text(validate_embedded_chunk_v1(embedded_chunk)) + "\n"
        for embedded_chunk in embedded_chunks
    )
    _atomic_write_text(target_path, lines)
    return _sha256_path(target_path)


def read_embedded_chunks_jsonl_v1(
    path: str | Path,
    *,
    manifest: EmbeddingManifestV1 | None = None,
) -> list[EmbeddedChunkV1]:
    target_path = Path(path)
    try:
        raw_bytes = target_path.read_bytes()
    except OSError as exc:
        raise ValueError(f"Unable to read embedded_chunks.jsonl: {target_path}") from exc
    raw_text = raw_bytes.decode("utf-8")
    embedded_chunks: list[EmbeddedChunkV1] = []
    for line_index, line in enumerate(raw_text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            payload = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid JSON in embedded_chunks.jsonl line {line_index}") from exc
        if not isinstance(payload, Mapping):
            raise ValueError(f"embedded_chunks.jsonl line {line_index} must be an object")
        embedded_chunks.append(validate_embedded_chunk_v1(cast("Mapping[str, object]", payload)))
    for expected_index, embedded_chunk in enumerate(embedded_chunks):
        if embedded_chunk["chunk_index"] != expected_index:
            raise ValueError(
                "embedded_chunks.jsonl chunk_index values must start at 0 and be contiguous"
            )
    if manifest is not None:
        if len(embedded_chunks) != manifest["embedded_chunk_count"]:
            raise ValueError("embedded_chunks.jsonl chunk_count does not match manifest")
        actual_sha256 = _sha256_bytes(raw_bytes)
        if actual_sha256 != manifest["embedded_chunks_sha256"]:
            raise ValueError("embedded_chunks.jsonl sha256 does not match manifest")
    return embedded_chunks


def write_embedding_manifest_v1(path: str | Path, manifest: EmbeddingManifestV1) -> None:
    target_path = Path(path)
    validated = validate_embedding_manifest_v1(manifest)
    _atomic_write_text(target_path, _canonical_json_text(validated, pretty=True))


def read_embedding_manifest_v1(path: str | Path) -> EmbeddingManifestV1:
    target_path = Path(path)
    try:
        payload = json.loads(target_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in embedding manifest: {target_path}") from exc
    except OSError as exc:
        raise ValueError(f"Unable to read embedding manifest: {target_path}") from exc
    if not isinstance(payload, Mapping):
        raise ValueError("Embedding manifest JSON must be an object")
    manifest = validate_embedding_manifest_v1(cast("Mapping[str, object]", payload))
    embedded_chunks_path = Path(manifest["embedded_chunks_path"])
    if not embedded_chunks_path.exists():
        raise ValueError(
            "Embedding manifest referenced embedded_chunks file does not exist: "
            f"{embedded_chunks_path}"
        )
    actual_sha256 = _sha256_path(embedded_chunks_path)
    if actual_sha256 != manifest["embedded_chunks_sha256"]:
        raise ValueError(
            "Embedding manifest embedded_chunks_sha256 does not match embedded_chunks.jsonl"
        )
    return manifest


def run_deterministic_local_embedder_v1(
    *,
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    input_artifact_kind: str,
    input_artifact_id: str | None,
    context: ModuleRunContextV1,
    config: EmbeddingConfigV1,
    output_dir: str | Path,
) -> EmbeddingResultV1:
    validated_context = validate_module_run_context_v1(context)
    if validated_context["module_id"] != "embedder":
        raise ValueError(
            "ModuleRunContextV1.module_id must be embedder for deterministic local embedder"
        )
    validated_config = validate_embedding_config_v1(config)
    input_payload_sha256 = _build_input_sha256(input_payload)
    normalized_chunks = _normalize_chunks(
        input_payload,
        input_artifact_kind=input_artifact_kind,
    )
    config_sha256 = _config_sha256(validated_config)

    embedded_chunks: list[EmbeddedChunkV1] = []
    for chunk in normalized_chunks:
        vector = _build_vector(chunk["text"], validated_config)
        embedded_chunk: EmbeddedChunkV1 = {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "embedded_chunk_id": build_embedded_chunk_id_v1(
                chunk_id=chunk["chunk_id"],
                text_sha256=chunk["text_sha256"],
                embedding_config_sha256=config_sha256,
                vector_sha256=vector["vector_sha256"],
            ),
            "chunk_id": chunk["chunk_id"],
            "chunk_index": chunk["chunk_index"],
            "text": chunk["text"],
            "text_sha256": chunk["text_sha256"],
            "embedding": vector,
            "embedding_model": validated_config["model"],
            "embedding_provider": validated_config["provider"],
            "embedding_config_sha256": config_sha256,
            "source": _embedded_source_ref(
                chunk=chunk,
                preserve_metadata=validated_config["preserve_metadata"],
            ),
        }
        if validated_config["preserve_metadata"] and "metadata" in chunk:
            embedded_chunk["metadata"] = dict(chunk["metadata"])
        embedded_chunks.append(validate_embedded_chunk_v1(embedded_chunk))

    output_root = Path(output_dir).resolve()
    embedded_chunks_path = output_root / "embedded_chunks.jsonl"
    manifest_path = output_root / "embedding_manifest.json"
    embedded_chunks_sha256 = write_embedded_chunks_jsonl_v1(embedded_chunks_path, embedded_chunks)
    manifest: EmbeddingManifestV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "module_id": "embedder",
        "provider": validated_config["provider"],
        "model": validated_config["model"],
        "dimensions": validated_config["dimensions"],
        "embedded_chunk_count": len(embedded_chunks),
        "embedded_chunks_sha256": embedded_chunks_sha256,
        "embedded_chunks_path": str(embedded_chunks_path),
        "config_sha256": config_sha256,
        "source_artifact_kind": input_artifact_kind,
        "source_artifact_id": input_artifact_id,
        "run_id": validated_context["run_id"],
        "workflow_plan_id": validated_context["workflow_plan_id"],
        "compile_id": validated_context["compile_id"],
        "metadata": {
            "intended_use": "local_dev_test_boundary_validation_only",
            "semantic_quality": "not_semantic_production_embedding",
        },
    }
    validated_manifest = validate_embedding_manifest_v1(manifest)
    write_embedding_manifest_v1(manifest_path, validated_manifest)

    embedded_chunks_artifact_id = f"embedded_chunks_v1_{embedded_chunks_sha256[:24]}"
    embedded_chunks_ref = _artifact_ref_for_path(
        artifact_kind="embedded_chunks",
        artifact_id=embedded_chunks_artifact_id,
        path=embedded_chunks_path,
        media_type="application/jsonl",
        metadata={
            "embedded_chunk_count": len(embedded_chunks),
            "provider": validated_config["provider"],
            "model": validated_config["model"],
            "dimensions": validated_config["dimensions"],
        },
    )
    manifest_ref = _artifact_ref_for_path(
        artifact_kind="embedding_manifest",
        artifact_id=f"embedding_manifest_v1_{embedded_chunks_sha256[:24]}",
        path=manifest_path,
        media_type="application/json",
        metadata={"embedded_chunks_sha256": embedded_chunks_sha256},
    )
    input_ref: ModuleArtifactRefV1 = validate_module_artifact_ref_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "artifact_kind": input_artifact_kind,
            "artifact_id": input_artifact_id,
            "path": None,
            "sha256": input_payload_sha256,
            "size_bytes": len(_canonical_json_text(input_payload).encode("utf-8")),
            "media_type": "application/json",
        }
    )
    module_input: ModuleRunInputV1 = validate_module_run_input_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "embedder",
            "input_artifact_kind": input_artifact_kind,
            "input_ref": input_ref,
            "context": validated_context,
            "parameters": dict(validated_config),
        }
    )
    module_output: ModuleRunOutputV1 = validate_module_run_output_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "embedder",
            "output_artifact_kind": "embedded_chunks",
            "output_ref": embedded_chunks_ref,
            "metadata": {"manifest_path": str(manifest_path.resolve())},
        }
    )
    receipt: ModuleRunReceiptV1 = validate_module_run_receipt_v1(
        {
            "schema_version": MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
            "module_id": "embedder",
            "status": "success",
            "runtime_ready": True,
            "side_effect_free": True,
            "started_at_utc": None,
            "finished_at_utc": None,
            "duration_ms": None,
            "input": module_input,
            "output": module_output,
            "error_code": None,
            "error_message": None,
            "retryable": None,
            "artifact_descriptors": [embedded_chunks_ref, manifest_ref],
        }
    )
    result: EmbeddingResultV1 = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "embedded_chunks": embedded_chunks,
        "manifest": validated_manifest,
        "receipt": receipt,
    }
    return validate_embedding_result_v1(result)


__all__ = [
    "build_embedded_chunk_id_v1",
    "default_embedding_config_v1",
    "read_embedded_chunks_jsonl_v1",
    "read_embedding_manifest_v1",
    "run_deterministic_local_embedder_v1",
    "write_embedded_chunks_jsonl_v1",
    "write_embedding_manifest_v1",
]
