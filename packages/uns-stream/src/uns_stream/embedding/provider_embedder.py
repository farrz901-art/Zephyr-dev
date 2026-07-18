from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, cast

from uns_stream.embedding.deterministic import (
    build_embedded_chunk_id_v1,
    read_embedded_chunks_jsonl_v1,
    read_embedding_manifest_v1,
    write_embedded_chunks_jsonl_v1,
    write_embedding_manifest_v1,
)
from uns_stream.embedding.providers import (
    default_embedding_provider_config_v1,
    run_embedding_provider_request_v1,
)
from zephyr_core.contracts.v2.chunk_contracts import ChunkV1, validate_chunk_v1
from zephyr_core.contracts.v2.embedding_contracts import (
    EMBEDDING_CONTRACT_SCHEMA_VERSION,
    EmbeddedChunkSourceRefV1,
    EmbeddedChunkV1,
    EmbeddingManifestV1,
    validate_embedded_chunk_v1,
    validate_embedding_manifest_v1,
)
from zephyr_core.contracts.v2.embedding_provider_contracts import (
    EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
    EmbeddingProviderConfigV1,
    EmbeddingProviderReadinessV1,
    SemanticEmbeddingResultV1,
    validate_embedding_provider_config_v1,
    validate_semantic_embedding_result_v1,
)
from zephyr_core.contracts.v2.embedding_provider_registry import (
    resolve_embedding_provider_readiness_v1,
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


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_path(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _config_sha256(config: EmbeddingProviderConfigV1) -> str:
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


def _normalize_chunks(
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    *,
    input_artifact_kind: str,
) -> list[ChunkV1]:
    if input_artifact_kind != _SUPPORTED_INPUT_ARTIFACT_KIND:
        raise ValueError(f"Unsupported input_artifact_kind: {input_artifact_kind}")
    raw_chunks: object
    if isinstance(input_payload, list):
        raw_chunks = input_payload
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


def _provider_batches(chunks: Sequence[ChunkV1], *, batch_size: int) -> list[list[ChunkV1]]:
    return [list(chunks[index : index + batch_size]) for index in range(0, len(chunks), batch_size)]


def _manifest_metadata(
    *,
    provider_id: str,
    model: str,
    readiness: EmbeddingProviderReadinessV1,
    provider_request_count: int,
    provider_response_item_count: int,
) -> dict[str, Any]:
    metadata: dict[str, Any] = {
        "provider_id": provider_id,
        "model": model,
        "semantic_provider": provider_id
        in {"fake_semantic", "openai_compatible", "qwen3_embedding_local"},
        "live_enabled": readiness["live_enabled"],
        "requires_network": readiness["requires_network"],
        "requires_credentials": readiness["requires_credentials"],
        "credentials_ready": readiness["credentials_ready"],
        "provider_runtime_ready": readiness["runtime_ready"],
        "provider_request_count": provider_request_count,
        "provider_response_item_count": provider_response_item_count,
    }
    if provider_id == "deterministic_local":
        metadata["intended_use"] = "local_dev_test_boundary_validation_only"
        metadata["semantic_quality"] = "not_semantic_production_embedding"
    return metadata


def run_semantic_embedder_v1(
    *,
    input_payload: Mapping[str, Any] | list[Mapping[str, Any]],
    input_artifact_kind: str,
    input_artifact_id: str | None,
    context: ModuleRunContextV1,
    config: EmbeddingProviderConfigV1,
    output_dir: str | Path,
    env: Mapping[str, str] | None = None,
) -> SemanticEmbeddingResultV1:
    validated_context = validate_module_run_context_v1(context)
    if validated_context["module_id"] != "embedder":
        raise ValueError("ModuleRunContextV1.module_id must be embedder for semantic embedder")
    validated_config = validate_embedding_provider_config_v1(config)
    provider_readiness = resolve_embedding_provider_readiness_v1(
        config=validated_config,
        env=env,
    )
    if not provider_readiness["runtime_ready"]:
        missing_reason = provider_readiness["missing_reason"] or "provider is not runtime-ready"
        raise ValueError(f"Semantic embedding provider is not runtime-ready: {missing_reason}")

    input_payload_sha256 = _build_input_sha256(input_payload)
    normalized_chunks = _normalize_chunks(input_payload, input_artifact_kind=input_artifact_kind)
    if not normalized_chunks:
        raise ValueError("Semantic embedder requires at least one chunk")
    config_sha256 = _config_sha256(validated_config)
    batches = _provider_batches(normalized_chunks, batch_size=validated_config["batch_size"])

    embedded_chunks: list[EmbeddedChunkV1] = []
    provider_request_count = 0
    provider_response_item_count = 0
    for batch in batches:
        provider_response = run_embedding_provider_request_v1(
            request={
                "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
                "provider_id": validated_config["provider_id"],
                "model": validated_config["model"],
                "input_texts": [chunk["text"] for chunk in batch],
                "dimensions": validated_config["dimensions"],
                "normalize": validated_config["normalize"],
            },
            config=validated_config,
            env=env,
        )
        provider_request_count += 1
        provider_response_item_count += len(provider_response["items"])
        ordered_items = sorted(provider_response["items"], key=lambda item: item["index"])
        if len(ordered_items) != len(batch):
            raise ValueError("Provider response item count must match batch size")
        for chunk, item in zip(batch, ordered_items, strict=True):
            embedded_chunk: EmbeddedChunkV1 = {
                "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
                "embedded_chunk_id": build_embedded_chunk_id_v1(
                    chunk_id=chunk["chunk_id"],
                    text_sha256=chunk["text_sha256"],
                    embedding_config_sha256=config_sha256,
                    vector_sha256=item["vector"]["vector_sha256"],
                ),
                "chunk_id": chunk["chunk_id"],
                "chunk_index": chunk["chunk_index"],
                "text": chunk["text"],
                "text_sha256": chunk["text_sha256"],
                "embedding": item["vector"],
                "embedding_model": validated_config["model"],
                "embedding_provider": validated_config["provider_id"],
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
        "provider": validated_config["provider_id"],
        "model": validated_config["model"],
        "dimensions": embedded_chunks[0]["embedding"]["dimensions"],
        "embedded_chunk_count": len(embedded_chunks),
        "embedded_chunks_sha256": embedded_chunks_sha256,
        "embedded_chunks_path": str(embedded_chunks_path),
        "config_sha256": config_sha256,
        "source_artifact_kind": input_artifact_kind,
        "source_artifact_id": input_artifact_id,
        "run_id": validated_context["run_id"],
        "workflow_plan_id": validated_context["workflow_plan_id"],
        "compile_id": validated_context["compile_id"],
        "metadata": _manifest_metadata(
            provider_id=validated_config["provider_id"],
            model=validated_config["model"],
            readiness=provider_readiness,
            provider_request_count=provider_request_count,
            provider_response_item_count=provider_response_item_count,
        ),
    }
    validated_manifest = validate_embedding_manifest_v1(manifest)
    write_embedding_manifest_v1(manifest_path, validated_manifest)

    embedded_chunks_ref = _artifact_ref_for_path(
        artifact_kind="embedded_chunks",
        artifact_id=f"embedded_chunks_v1_{embedded_chunks_sha256[:24]}",
        path=embedded_chunks_path,
        media_type="application/jsonl",
        metadata={
            "embedded_chunk_count": len(embedded_chunks),
            "provider": validated_config["provider_id"],
            "model": validated_config["model"],
            "dimensions": embedded_chunks[0]["embedding"]["dimensions"],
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
            "runtime_ready": provider_readiness["runtime_ready"],
            "side_effect_free": not (
                provider_readiness["requires_network"] and provider_readiness["live_enabled"]
            ),
            "started_at_utc": None,
            "finished_at_utc": None,
            "duration_ms": None,
            "input": module_input,
            "output": module_output,
            "error_code": None,
            "error_message": None,
            "retryable": None,
            "artifact_descriptors": [embedded_chunks_ref, manifest_ref],
            "notes": {
                "provider_id": validated_config["provider_id"],
                "provider_runtime_ready": provider_readiness["runtime_ready"],
            },
        }
    )
    result: SemanticEmbeddingResultV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "embedded_chunks": embedded_chunks,
        "manifest": validated_manifest,
        "receipt": receipt,
        "provider_readiness": provider_readiness,
    }
    return validate_semantic_embedding_result_v1(result)


__all__ = [
    "default_embedding_provider_config_v1",
    "read_embedded_chunks_jsonl_v1",
    "read_embedding_manifest_v1",
    "run_semantic_embedder_v1",
]
