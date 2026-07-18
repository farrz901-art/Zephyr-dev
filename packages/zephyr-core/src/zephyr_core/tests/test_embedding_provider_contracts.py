from __future__ import annotations

import hashlib
import json
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    EMBEDDING_CONTRACT_SCHEMA_VERSION,
    EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
    EmbeddingProviderConfigV1,
    EmbeddingProviderContractV1,
    EmbeddingProviderReadinessV1,
    EmbeddingProviderRequestV1,
    EmbeddingProviderResponseV1,
    SemanticEmbeddingResultV1,
    validate_embedding_provider_config_v1,
    validate_embedding_provider_contract_v1,
    validate_embedding_provider_readiness_v1,
    validate_embedding_provider_request_v1,
    validate_embedding_provider_response_v1,
    validate_semantic_embedding_result_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _vector_payload() -> dict[str, object]:
    values = [0.0, 1.0]
    return {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "dimensions": 2,
        "values": values,
        "vector_sha256": _sha256_text(
            json.dumps(
                {"dimensions": 2, "values": values},
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        ),
    }


def _provider_contract() -> EmbeddingProviderContractV1:
    return {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": "fake_semantic",
        "display_name": "Fake Semantic Provider",
        "currently_implemented": True,
        "runtime_ready_by_default": True,
        "requires_network": False,
        "requires_credentials": False,
        "requires_model_download": False,
        "dependency_free": True,
        "deterministic": True,
        "semantic_provider": True,
        "default_model": "fake-semantic-v1",
        "supported_models": ["fake-semantic-v1"],
        "supported_dimensions": None,
    }


def _provider_config() -> EmbeddingProviderConfigV1:
    return {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": "fake_semantic",
        "model": "fake-semantic-v1",
        "dimensions": 2,
        "batch_size": 2,
        "normalize": True,
        "timeout_seconds": None,
        "base_url": None,
        "api_key_env_var": None,
        "api_key_ref": None,
        "live_enabled": False,
        "preserve_metadata": True,
    }


def _qwen_provider_config() -> EmbeddingProviderConfigV1:
    return {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": "qwen3_embedding_local",
        "model": "Qwen/Qwen3-Embedding-0.6B",
        "dimensions": 1024,
        "batch_size": 4,
        "normalize": True,
        "timeout_seconds": 120.0,
        "base_url": None,
        "api_key_env_var": None,
        "api_key_ref": None,
        "live_enabled": False,
        "preserve_metadata": True,
    }


def _provider_readiness() -> EmbeddingProviderReadinessV1:
    return {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": "fake_semantic",
        "contract_known": True,
        "currently_implemented": True,
        "runtime_ready": True,
        "live_enabled": False,
        "requires_network": False,
        "requires_credentials": False,
        "credentials_ready": True,
        "dependency_ready": True,
        "model_ready": True,
        "missing_reason": None,
        "warnings": [],
        "errors": [],
    }


def _provider_request() -> EmbeddingProviderRequestV1:
    return {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": "fake_semantic",
        "model": "fake-semantic-v1",
        "input_texts": ["alpha", "beta"],
        "dimensions": 2,
        "normalize": True,
    }


def _provider_response() -> EmbeddingProviderResponseV1:
    vector = _vector_payload()
    payload = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": "fake_semantic",
        "model": "fake-semantic-v1",
        "dimensions": 2,
        "items": [
            {
                "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
                "index": 0,
                "text_sha256": _sha256_text("alpha"),
                "vector": vector,
                "provider_vector_id": "fake_sem_alpha",
            },
            {
                "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
                "index": 1,
                "text_sha256": _sha256_text("beta"),
                "vector": vector,
                "provider_vector_id": "fake_sem_beta",
            },
        ],
        "usage": {"input_count": 2, "vector_count": 2},
        "provider_request_id": "fake_req_1",
    }
    return cast(EmbeddingProviderResponseV1, payload)


def _semantic_result() -> SemanticEmbeddingResultV1:
    text = "alpha"
    text_sha256 = _sha256_text(text)
    config = _provider_config()
    config_sha256 = _sha256_text(
        json.dumps(config, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    )
    chunk_id = "chunk_v1_1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcd"
    embedded_chunk: dict[str, object] = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "embedded_chunk_id": (
            "embchunk_v1_1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcd"
        ),
        "chunk_id": chunk_id,
        "chunk_index": 0,
        "text": text,
        "text_sha256": text_sha256,
        "embedding": _vector_payload(),
        "embedding_model": "fake-semantic-v1",
        "embedding_provider": "fake_semantic",
        "embedding_config_sha256": config_sha256,
        "source": {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "chunk_id": chunk_id,
            "chunk_index": 0,
            "chunk_text_sha256": text_sha256,
            "source_artifact_kind": "chunks",
            "source_artifact_id": "chunks_v1_demo",
            "source_element_ids": ["el_1"],
            "page_number": 1,
        },
    }
    manifest: dict[str, object] = {
        "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
        "module_id": "embedder",
        "provider": "fake_semantic",
        "model": "fake-semantic-v1",
        "dimensions": 2,
        "embedded_chunk_count": 1,
        "embedded_chunks_sha256": "0" * 64,
        "embedded_chunks_path": "/tmp/embedded_chunks.jsonl",
        "config_sha256": config_sha256,
        "source_artifact_kind": "chunks",
        "source_artifact_id": "chunks_v1_demo",
        "run_id": "run_embedder",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "metadata": {"provider_id": "fake_semantic"},
    }
    receipt: dict[str, object] = {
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
                "sha256": "1" * 64,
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
                "pipeline_version": "emb1",
            },
            "parameters": dict(config),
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
                "sha256": "0" * 64,
                "size_bytes": 10,
                "media_type": "application/jsonl",
            },
        },
        "error_code": None,
        "error_message": None,
        "retryable": None,
        "artifact_descriptors": [],
    }
    payload: dict[str, object] = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "embedded_chunks": [embedded_chunk],
        "manifest": manifest,
        "receipt": receipt,
        "provider_readiness": _provider_readiness(),
    }
    return cast(SemanticEmbeddingResultV1, payload)


def test_provider_contract_round_trips() -> None:
    payload = _provider_contract()
    assert validate_embedding_provider_contract_v1(json.loads(json.dumps(payload))) == payload


def test_provider_config_round_trips() -> None:
    payload = _provider_config()
    assert validate_embedding_provider_config_v1(json.loads(json.dumps(payload))) == payload


def test_qwen_provider_config_is_fixed_to_bounded_local_profile() -> None:
    payload = _qwen_provider_config()

    assert validate_embedding_provider_config_v1(json.loads(json.dumps(payload))) == payload


@pytest.mark.parametrize(
    "payload",
    [
        {**_qwen_provider_config(), "model": "Qwen/Qwen3-Embedding-8B"},
        {**_qwen_provider_config(), "dimensions": 512},
        {**_qwen_provider_config(), "normalize": False},
        {**_qwen_provider_config(), "live_enabled": True},
        {**_qwen_provider_config(), "base_url": "https://example.invalid/v1"},
        {**_qwen_provider_config(), "api_key_env_var": "QWEN_API_KEY"},
        {**_qwen_provider_config(), "api_key_ref": "vault/qwen"},
    ],
)
def test_qwen_provider_config_rejects_unbounded_or_networked_profiles(
    payload: dict[str, object],
) -> None:
    with pytest.raises(ValueError, match="qwen3_embedding_local"):
        validate_embedding_provider_config_v1(payload)


def test_provider_readiness_round_trips() -> None:
    payload = _provider_readiness()
    assert validate_embedding_provider_readiness_v1(json.loads(json.dumps(payload))) == payload


def test_provider_request_round_trips() -> None:
    payload = _provider_request()
    assert validate_embedding_provider_request_v1(json.loads(json.dumps(payload))) == payload


def test_provider_response_round_trips() -> None:
    payload = _provider_response()
    assert validate_embedding_provider_response_v1(json.loads(json.dumps(payload))) == payload


def test_semantic_embedding_result_round_trips() -> None:
    payload = _semantic_result()
    assert validate_semantic_embedding_result_v1(json.loads(json.dumps(payload))) == payload


@pytest.mark.parametrize(
    "payload",
    [
        {**_provider_config(), "provider_id": "unknown"},
        {**_provider_config(), "dimensions": 0},
        {**_provider_config(), "batch_size": 0},
        {**_provider_config(), "batch_size": 2049},
        {**_provider_config(), "timeout_seconds": 0.0},
        {**_provider_config(), "api_key_env_var": "sk-secret"},
        {**_provider_config(), "base_url": "https://user:pass@example.com/v1"},
        {**_provider_config(), "metadata": {"api_key": "bad"}},
    ],
)
def test_invalid_provider_config_is_rejected(payload: dict[str, object]) -> None:
    with pytest.raises((TypeError, ValueError)):
        validate_embedding_provider_config_v1(payload)


def test_request_input_texts_must_not_be_empty() -> None:
    with pytest.raises(ValueError, match="input_texts must not be empty"):
        validate_embedding_provider_request_v1({**_provider_request(), "input_texts": []})


def test_response_index_mapping_must_be_contiguous() -> None:
    payload = _provider_response()
    payload["items"][1]["index"] = 2
    with pytest.raises(ValueError, match="contiguous index mapping"):
        validate_embedding_provider_response_v1(payload)
