from __future__ import annotations

import hashlib
import json

import pytest

from zephyr_core.contracts.v2 import (
    EMBEDDING_CONTRACT_SCHEMA_VERSION,
    EmbeddedChunkV1,
    EmbeddingConfigV1,
    EmbeddingManifestV1,
    EmbeddingResultV1,
    EmbeddingVectorV1,
    validate_embedded_chunk_v1,
    validate_embedding_config_v1,
    validate_embedding_manifest_v1,
    validate_embedding_result_v1,
    validate_embedding_vector_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _vector_sha256(dimensions: int, values: list[float]) -> str:
    return _sha256_text(
        json.dumps(
            {"dimensions": dimensions, "values": values},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
    )


def _config_sha256(payload: EmbeddingConfigV1) -> str:
    return _sha256_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    )


def _vector_payload() -> EmbeddingVectorV1:
    values = [0.0, 1.0]
    return {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "dimensions": 2,
        "values": values,
        "vector_sha256": _vector_sha256(2, values),
    }


def _embedded_chunk_payload() -> EmbeddedChunkV1:
    text = "alpha"
    text_sha256 = _sha256_text(text)
    config_sha256 = _config_sha256(_config_payload())
    return {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "embedded_chunk_id": (
            "embchunk_v1_2c7ccfdde6a3e67ec4b4df6790d03b9fc4ae013b117d403239159f24793f223e"
        ),
        "chunk_id": "chunk_v1_1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcd",
        "chunk_index": 0,
        "text": text,
        "text_sha256": text_sha256,
        "embedding": _vector_payload(),
        "embedding_model": "deterministic-hash-v1",
        "embedding_provider": "deterministic_local",
        "embedding_config_sha256": config_sha256,
        "source": {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "chunk_id": "chunk_v1_1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcd",
            "chunk_index": 0,
            "chunk_text_sha256": text_sha256,
            "source_artifact_kind": "chunks",
            "source_artifact_id": "chunks_v1_demo",
            "source_element_ids": ["el_1"],
            "page_number": 1,
            "metadata": {"filename": "demo.pdf"},
        },
        "metadata": {"topic": "demo"},
    }


def _config_payload() -> EmbeddingConfigV1:
    return {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "provider": "deterministic_local",
        "model": "deterministic-hash-v1",
        "dimensions": 2,
        "normalize": True,
        "preserve_metadata": True,
    }


def _manifest_payload() -> EmbeddingManifestV1:
    config_sha256 = _config_sha256(_config_payload())
    return {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "module_id": "embedder",
        "provider": "deterministic_local",
        "model": "deterministic-hash-v1",
        "dimensions": 2,
        "embedded_chunk_count": 1,
        "embedded_chunks_sha256": (
            "e46f3caa6fa8d0f84ef778bac80d0c650bcdfdb945ec0f5e2a6a97893ef96310"
        ),
        "embedded_chunks_path": "/tmp/embedded_chunks.jsonl",
        "config_sha256": config_sha256,
        "source_artifact_kind": "chunks",
        "source_artifact_id": "chunks_v1_demo",
        "run_id": "run_embedder",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
    }


def _result_payload() -> EmbeddingResultV1:
    return {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "embedded_chunks": [_embedded_chunk_payload()],
        "manifest": _manifest_payload(),
        "receipt": {
            "schema_version": 1,
            "module_id": "embedder",
            "status": "success",
            "runtime_ready": True,
            "side_effect_free": True,
            "started_at_utc": None,
            "finished_at_utc": None,
            "duration_ms": None,
            "input": {
                "schema_version": 1,
                "module_id": "embedder",
                "input_artifact_kind": "chunks",
                "input_ref": {
                    "schema_version": 1,
                    "artifact_kind": "chunks",
                    "artifact_id": "chunks_v1_demo",
                    "path": None,
                    "sha256": "0" * 64,
                    "size_bytes": 10,
                    "media_type": "application/json",
                },
                "context": {
                    "schema_version": 1,
                    "run_id": "run_embedder",
                    "workflow_id": "wf_embedder",
                    "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
                    "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
                    "lane_id": "lane_vector",
                    "node_id": "node_embedder",
                    "module_id": "embedder",
                    "pipeline_version": "uns2-s3",
                },
                "parameters": dict(_config_payload()),
            },
            "output": {
                "schema_version": 1,
                "module_id": "embedder",
                "output_artifact_kind": "embedded_chunks",
                "output_ref": {
                    "schema_version": 1,
                    "artifact_kind": "embedded_chunks",
                    "artifact_id": "embedded_chunks_v1_demo",
                    "path": "/tmp/embedded_chunks.jsonl",
                    "sha256": "e46f3caa6fa8d0f84ef778bac80d0c650bcdfdb945ec0f5e2a6a97893ef96310",
                    "size_bytes": 10,
                    "media_type": "application/jsonl",
                },
            },
            "error_code": None,
            "error_message": None,
            "retryable": None,
            "artifact_descriptors": [
                {
                    "schema_version": 1,
                    "artifact_kind": "embedded_chunks",
                    "artifact_id": "embedded_chunks_v1_demo",
                    "path": "/tmp/embedded_chunks.jsonl",
                    "sha256": "e46f3caa6fa8d0f84ef778bac80d0c650bcdfdb945ec0f5e2a6a97893ef96310",
                    "size_bytes": 10,
                    "media_type": "application/jsonl",
                }
            ],
        },
    }


def test_embedding_vector_round_trips() -> None:
    payload = _vector_payload()
    restored = validate_embedding_vector_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_embedded_chunk_round_trips() -> None:
    payload = _embedded_chunk_payload()
    restored = validate_embedded_chunk_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_qwen_embedded_chunk_and_manifest_provider_identity_round_trip() -> None:
    embedded_chunk = {
        **_embedded_chunk_payload(),
        "embedding_model": "Qwen/Qwen3-Embedding-0.6B",
        "embedding_provider": "qwen3_embedding_local",
    }
    manifest = {
        **_manifest_payload(),
        "provider": "qwen3_embedding_local",
        "model": "Qwen/Qwen3-Embedding-0.6B",
    }

    assert validate_embedded_chunk_v1(embedded_chunk)["embedding_provider"] == (
        "qwen3_embedding_local"
    )
    assert validate_embedding_manifest_v1(manifest)["provider"] == "qwen3_embedding_local"


def test_embedding_config_round_trips() -> None:
    payload = _config_payload()
    restored = validate_embedding_config_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_embedding_manifest_round_trips() -> None:
    payload = _manifest_payload()
    restored = validate_embedding_manifest_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_embedding_result_round_trips() -> None:
    payload = _result_payload()
    restored = validate_embedding_result_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_schema_version_is_fixed() -> None:
    assert EMBEDDING_CONTRACT_SCHEMA_VERSION == 1


@pytest.mark.parametrize(
    "payload",
    [
        {**_config_payload(), "dimensions": 0},
        {**_config_payload(), "dimensions": 4097},
        {**_config_payload(), "provider": "openai"},
        {**_config_payload(), "model": "text-embedding-3-large"},
        {**_config_payload(), "normalize": "yes"},
    ],
)
def test_invalid_config_is_rejected(payload: dict[str, object]) -> None:
    with pytest.raises((TypeError, ValueError)):
        validate_embedding_config_v1(payload)


def test_vector_dimensions_are_enforced() -> None:
    payload = {**_vector_payload(), "values": [0.0]}
    with pytest.raises(ValueError, match="len\\(values\\) must equal dimensions"):
        validate_embedding_vector_v1(payload)


def test_vector_sha256_is_enforced() -> None:
    payload = {**_vector_payload(), "vector_sha256": "0" * 64}
    with pytest.raises(ValueError, match="vector_sha256 must match canonical vector hash"):
        validate_embedding_vector_v1(payload)


def test_text_sha256_is_enforced() -> None:
    payload = {**_embedded_chunk_payload(), "text_sha256": "0" * 64}
    with pytest.raises(ValueError, match="text_sha256 must match sha256\\(text\\)"):
        validate_embedded_chunk_v1(payload)
