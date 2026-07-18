from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    default_embedding_provider_contract_registry_v1,
    resolve_embedding_provider_readiness_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_default_provider_registry_contains_expected_ids() -> None:
    registry = default_embedding_provider_contract_registry_v1()

    assert set(registry) == {
        "deterministic_local",
        "fake_semantic",
        "openai_compatible",
        "qwen3_embedding_local",
    }
    assert registry["deterministic_local"]["runtime_ready_by_default"] is True
    assert registry["fake_semantic"]["runtime_ready_by_default"] is True
    assert registry["openai_compatible"]["runtime_ready_by_default"] is False
    assert registry["qwen3_embedding_local"]["runtime_ready_by_default"] is False
    assert registry["qwen3_embedding_local"]["requires_network"] is False
    assert registry["qwen3_embedding_local"]["supported_dimensions"] == [1024]


def test_deterministic_local_readiness_is_true_without_env() -> None:
    readiness = resolve_embedding_provider_readiness_v1(
        config={
            "schema_version": 1,
            "provider_id": "deterministic_local",
            "model": "deterministic-hash-v1",
            "dimensions": 16,
            "batch_size": 4,
            "normalize": True,
            "timeout_seconds": None,
            "base_url": None,
            "api_key_env_var": None,
            "api_key_ref": None,
            "live_enabled": False,
            "preserve_metadata": True,
        }
    )

    assert readiness["runtime_ready"] is True
    assert readiness["credentials_ready"] is True
    assert readiness["requires_network"] is False


def test_fake_semantic_readiness_is_true_without_env() -> None:
    readiness = resolve_embedding_provider_readiness_v1(
        config={
            "schema_version": 1,
            "provider_id": "fake_semantic",
            "model": "fake-semantic-v1",
            "dimensions": 16,
            "batch_size": 4,
            "normalize": True,
            "timeout_seconds": None,
            "base_url": None,
            "api_key_env_var": None,
            "api_key_ref": None,
            "live_enabled": False,
            "preserve_metadata": True,
        }
    )

    assert readiness["runtime_ready"] is True
    assert readiness["credentials_ready"] is True
    assert readiness["requires_network"] is False


def test_openai_compatible_default_readiness_is_false() -> None:
    readiness = resolve_embedding_provider_readiness_v1(
        config={
            "schema_version": 1,
            "provider_id": "openai_compatible",
            "model": "text-embedding-test",
            "dimensions": None,
            "batch_size": 4,
            "normalize": True,
            "timeout_seconds": 5.0,
            "base_url": "https://example.invalid/v1",
            "api_key_env_var": "ZEPHYR_TEST_OPENAI_KEY",
            "api_key_ref": None,
            "live_enabled": False,
            "preserve_metadata": True,
        }
    )

    assert readiness["runtime_ready"] is False
    assert readiness["missing_reason"] == "live provider is disabled by default"
    assert readiness["warnings"] == ["live provider disabled"]


def test_qwen_readiness_is_owned_by_isolated_candidate_gate() -> None:
    readiness = resolve_embedding_provider_readiness_v1(
        config={
            "schema_version": 1,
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
    )

    assert readiness["runtime_ready"] is False
    assert readiness["requires_network"] is False
    assert readiness["requires_credentials"] is False
    assert readiness["credentials_ready"] is True
    assert readiness["dependency_ready"] is False
    assert readiness["model_ready"] is True
    assert "P5-G07" in (readiness["missing_reason"] or "")


def test_openai_compatible_explicit_config_readiness_is_true_without_network() -> None:
    fake_secret = "sk-this-should-never-serialize"
    readiness = resolve_embedding_provider_readiness_v1(
        config={
            "schema_version": 1,
            "provider_id": "openai_compatible",
            "model": "text-embedding-test",
            "dimensions": None,
            "batch_size": 4,
            "normalize": True,
            "timeout_seconds": 5.0,
            "base_url": "https://example.invalid/v1",
            "api_key_env_var": "ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
            "api_key_ref": None,
            "live_enabled": True,
            "preserve_metadata": True,
        },
        env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": fake_secret},
    )

    assert readiness["runtime_ready"] is True
    assert readiness["credentials_ready"] is True
    assert readiness["dependency_ready"] is True
    assert readiness["model_ready"] is True
    assert fake_secret not in str(readiness)


def test_openai_compatible_missing_credentials_is_reported_without_secret_leak() -> None:
    readiness = resolve_embedding_provider_readiness_v1(
        config={
            "schema_version": 1,
            "provider_id": "openai_compatible",
            "model": "text-embedding-test",
            "dimensions": None,
            "batch_size": 4,
            "normalize": True,
            "timeout_seconds": 5.0,
            "base_url": "https://example.invalid/v1",
            "api_key_env_var": "ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
            "api_key_ref": None,
            "live_enabled": True,
            "preserve_metadata": True,
        },
        env={},
    )

    assert readiness["runtime_ready"] is False
    assert readiness["credentials_ready"] is False
    assert "ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY" in (readiness["missing_reason"] or "")
    assert "sk-" not in str(readiness)
