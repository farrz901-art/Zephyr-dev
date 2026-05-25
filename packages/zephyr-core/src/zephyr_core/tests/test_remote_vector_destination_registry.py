from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    default_remote_vector_destination_contract_registry_v1,
    resolve_remote_vector_destination_readiness_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def test_default_remote_vector_destination_registry_contains_expected_ids() -> None:
    registry = default_remote_vector_destination_contract_registry_v1()

    assert set(registry) == {"fake_remote_vector", "weaviate_compatible"}
    assert registry["fake_remote_vector"]["runtime_ready_by_default"] is True
    assert registry["weaviate_compatible"]["runtime_ready_by_default"] is False


def test_fake_remote_vector_readiness_is_true_without_env() -> None:
    readiness = resolve_remote_vector_destination_readiness_v1(
        config={
            "schema_version": 1,
            "destination_id": "fake_remote_vector",
            "collection_name": "demo",
            "endpoint_url": None,
            "api_key_env_var": None,
            "api_key_ref": None,
            "live_enabled": False,
            "batch_size": 4,
            "timeout_seconds": None,
            "idempotency_mode": "upsert",
            "vector_field_name": "vector",
            "text_field_name": "text",
            "metadata_field_name": "metadata",
            "source_field_name": "source",
            "metadata_mode": "preserve",
            "create_collection_if_missing": False,
            "dry_run": True,
        }
    )

    assert readiness["runtime_ready"] is True
    assert readiness["credentials_ready"] is True
    assert readiness["requires_network"] is False


def test_weaviate_compatible_default_readiness_is_false() -> None:
    readiness = resolve_remote_vector_destination_readiness_v1(
        config={
            "schema_version": 1,
            "destination_id": "weaviate_compatible",
            "collection_name": "ZephyrTest",
            "endpoint_url": "https://example.invalid",
            "api_key_env_var": "ZEPHYR_TEST_WEAVIATE_API_KEY",
            "api_key_ref": None,
            "live_enabled": False,
            "batch_size": 4,
            "timeout_seconds": 5.0,
            "idempotency_mode": "upsert",
            "vector_field_name": "vector",
            "text_field_name": "text",
            "metadata_field_name": "metadata",
            "source_field_name": "source",
            "metadata_mode": "preserve",
            "create_collection_if_missing": False,
            "dry_run": True,
        }
    )

    assert readiness["runtime_ready"] is False
    assert readiness["missing_reason"] == "live destination is disabled by default"
    assert readiness["warnings"] == ["live destination disabled"]


def test_weaviate_compatible_explicit_config_readiness_is_true_without_network() -> None:
    fake_secret = "secret-value-not-serialized"
    readiness = resolve_remote_vector_destination_readiness_v1(
        config={
            "schema_version": 1,
            "destination_id": "weaviate_compatible",
            "collection_name": "ZephyrTest",
            "endpoint_url": "https://example.invalid",
            "api_key_env_var": "ZEPHYR_TEST_WEAVIATE_API_KEY",
            "api_key_ref": None,
            "live_enabled": True,
            "batch_size": 4,
            "timeout_seconds": 5.0,
            "idempotency_mode": "upsert",
            "vector_field_name": "vector",
            "text_field_name": "text",
            "metadata_field_name": "metadata",
            "source_field_name": "source",
            "metadata_mode": "preserve",
            "create_collection_if_missing": False,
            "dry_run": False,
        },
        env={"ZEPHYR_TEST_WEAVIATE_API_KEY": fake_secret},
    )

    assert readiness["runtime_ready"] is True
    assert readiness["credentials_ready"] is True
    assert readiness["dependency_ready"] is True
    assert readiness["endpoint_ready"] is True
    assert fake_secret not in str(readiness)


def test_weaviate_compatible_missing_credentials_is_reported_without_secret_leak() -> None:
    readiness = resolve_remote_vector_destination_readiness_v1(
        config={
            "schema_version": 1,
            "destination_id": "weaviate_compatible",
            "collection_name": "ZephyrTest",
            "endpoint_url": "https://example.invalid",
            "api_key_env_var": "ZEPHYR_TEST_WEAVIATE_API_KEY",
            "api_key_ref": None,
            "live_enabled": True,
            "batch_size": 4,
            "timeout_seconds": 5.0,
            "idempotency_mode": "upsert",
            "vector_field_name": "vector",
            "text_field_name": "text",
            "metadata_field_name": "metadata",
            "source_field_name": "source",
            "metadata_mode": "preserve",
            "create_collection_if_missing": False,
            "dry_run": False,
        },
        env={},
    )

    assert readiness["runtime_ready"] is False
    assert readiness["credentials_ready"] is False
    assert "ZEPHYR_TEST_WEAVIATE_API_KEY" in (readiness["missing_reason"] or "")
    assert "sk-" not in str(readiness)
