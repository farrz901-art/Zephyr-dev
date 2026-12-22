from __future__ import annotations

from collections.abc import Mapping
from urllib.parse import urlparse

from zephyr_core.contracts.v2.embedding_provider_contracts import (
    EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
    EmbeddingProviderConfigV1,
    EmbeddingProviderContractV1,
    EmbeddingProviderReadinessV1,
    validate_embedding_provider_config_v1,
    validate_embedding_provider_contract_v1,
    validate_embedding_provider_readiness_v1,
)


def _provider_contract(
    *,
    provider_id: str,
    display_name: str,
    currently_implemented: bool,
    runtime_ready_by_default: bool,
    requires_network: bool,
    requires_credentials: bool,
    requires_model_download: bool,
    dependency_free: bool,
    deterministic: bool,
    semantic_provider: bool,
    default_model: str | None,
    supported_models: list[str],
    supported_dimensions: list[int] | None = None,
    notes: dict[str, object] | None = None,
) -> EmbeddingProviderContractV1:
    contract: EmbeddingProviderContractV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": provider_id,
        "display_name": display_name,
        "currently_implemented": currently_implemented,
        "runtime_ready_by_default": runtime_ready_by_default,
        "requires_network": requires_network,
        "requires_credentials": requires_credentials,
        "requires_model_download": requires_model_download,
        "dependency_free": dependency_free,
        "deterministic": deterministic,
        "semantic_provider": semantic_provider,
        "default_model": default_model,
        "supported_models": supported_models,
        "supported_dimensions": supported_dimensions,
    }
    if notes is not None:
        contract["notes"] = dict(notes)
    return validate_embedding_provider_contract_v1(contract)


_DEFAULT_PROVIDER_CONTRACTS_V1: dict[str, EmbeddingProviderContractV1] = {
    "deterministic_local": _provider_contract(
        provider_id="deterministic_local",
        display_name="Deterministic Local Provider",
        currently_implemented=True,
        runtime_ready_by_default=True,
        requires_network=False,
        requires_credentials=False,
        requires_model_download=False,
        dependency_free=True,
        deterministic=True,
        semantic_provider=False,
        default_model="deterministic-hash-v1",
        supported_models=["deterministic-hash-v1"],
        notes={
            "status": "default_local_dev_test_boundary",
            "represented_by": "packages/uns-stream/src/uns_stream/embedding/deterministic.py",
        },
    ),
    "fake_semantic": _provider_contract(
        provider_id="fake_semantic",
        display_name="Fake Semantic Provider",
        currently_implemented=True,
        runtime_ready_by_default=True,
        requires_network=False,
        requires_credentials=False,
        requires_model_download=False,
        dependency_free=True,
        deterministic=True,
        semantic_provider=True,
        default_model="fake-semantic-v1",
        supported_models=["fake-semantic-v1"],
        notes={
            "status": "test_only_semantic_adapter",
            "represented_by": "packages/uns-stream/src/uns_stream/embedding/providers.py",
        },
    ),
    "openai_compatible": _provider_contract(
        provider_id="openai_compatible",
        display_name="OpenAI-Compatible Embedding Adapter",
        currently_implemented=True,
        runtime_ready_by_default=False,
        requires_network=True,
        requires_credentials=True,
        requires_model_download=False,
        dependency_free=True,
        deterministic=False,
        semantic_provider=True,
        default_model="text-embedding-3-small",
        supported_models=[
            "text-embedding-3-small",
            "text-embedding-3-large",
            "text-embedding-test",
        ],
        notes={
            "status": "adapter_boundary_only",
            "represented_by": "packages/uns-stream/src/uns_stream/embedding/providers.py",
            "sdk_dependency": "not_required",
            "live_enabled_default": False,
        },
    ),
    "qwen3_embedding_local": _provider_contract(
        provider_id="qwen3_embedding_local",
        display_name="Qwen3 Embedding Local Candidate",
        currently_implemented=True,
        runtime_ready_by_default=False,
        requires_network=False,
        requires_credentials=False,
        requires_model_download=True,
        dependency_free=False,
        deterministic=False,
        semantic_provider=True,
        default_model="Qwen/Qwen3-Embedding-0.6B",
        supported_models=["Qwen/Qwen3-Embedding-0.6B"],
        supported_dimensions=[1024],
        notes={
            "status": "p5_g07_gated_local_candidate",
            "represented_by": ("packages/uns-stream/src/uns_stream/qwen3_embedding_candidate.py"),
            "runtime_assets": "external_runtime_plane_only",
        },
    ),
}


def default_embedding_provider_contract_registry_v1() -> dict[str, EmbeddingProviderContractV1]:
    return {
        provider_id: validate_embedding_provider_contract_v1(contract)
        for provider_id, contract in _DEFAULT_PROVIDER_CONTRACTS_V1.items()
    }


def _missing_readiness(
    *,
    provider_id: str,
    live_enabled: bool,
    requires_network: bool,
    requires_credentials: bool,
    credentials_ready: bool,
    dependency_ready: bool,
    model_ready: bool,
    missing_reason: str,
    warnings: list[str] | None = None,
    errors: list[str] | None = None,
) -> EmbeddingProviderReadinessV1:
    return validate_embedding_provider_readiness_v1(
        {
            "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
            "provider_id": provider_id,
            "contract_known": True,
            "currently_implemented": True,
            "runtime_ready": False,
            "live_enabled": live_enabled,
            "requires_network": requires_network,
            "requires_credentials": requires_credentials,
            "credentials_ready": credentials_ready,
            "dependency_ready": dependency_ready,
            "model_ready": model_ready,
            "missing_reason": missing_reason,
            "warnings": warnings or [],
            "errors": errors or [],
        }
    )


def resolve_embedding_provider_readiness_v1(
    *,
    config: EmbeddingProviderConfigV1,
    env: Mapping[str, str] | None = None,
    registry: Mapping[str, EmbeddingProviderContractV1] | None = None,
) -> EmbeddingProviderReadinessV1:
    validated_config = validate_embedding_provider_config_v1(config)
    provider_registry = (
        default_embedding_provider_contract_registry_v1()
        if registry is None
        else {
            provider_id: validate_embedding_provider_contract_v1(contract)
            for provider_id, contract in registry.items()
        }
    )
    contract = provider_registry.get(validated_config["provider_id"])
    if contract is None:
        return validate_embedding_provider_readiness_v1(
            {
                "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
                "provider_id": validated_config["provider_id"],
                "contract_known": False,
                "currently_implemented": False,
                "runtime_ready": False,
                "live_enabled": validated_config["live_enabled"],
                "requires_network": False,
                "requires_credentials": False,
                "credentials_ready": False,
                "dependency_ready": False,
                "model_ready": bool(validated_config["model"].strip()),
                "missing_reason": "unknown provider contract",
                "warnings": [],
                "errors": ["unknown provider contract"],
            }
        )

    env_map = dict(env or {})
    model_ready = bool(validated_config["model"].strip())

    if validated_config["provider_id"] in {"deterministic_local", "fake_semantic"}:
        return validate_embedding_provider_readiness_v1(
            {
                "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
                "provider_id": validated_config["provider_id"],
                "contract_known": True,
                "currently_implemented": contract["currently_implemented"],
                "runtime_ready": True,
                "live_enabled": False,
                "requires_network": contract["requires_network"],
                "requires_credentials": contract["requires_credentials"],
                "credentials_ready": True,
                "dependency_ready": True,
                "model_ready": model_ready,
                "missing_reason": None,
                "warnings": [],
                "errors": [],
            }
        )

    if validated_config["provider_id"] == "qwen3_embedding_local":
        return _missing_readiness(
            provider_id="qwen3_embedding_local",
            live_enabled=False,
            requires_network=False,
            requires_credentials=False,
            credentials_ready=True,
            dependency_ready=False,
            model_ready=(
                validated_config["model"] == "Qwen/Qwen3-Embedding-0.6B"
                and validated_config["dimensions"] == 1024
            ),
            missing_reason=(
                "runtime readiness is owned by the isolated P5-G07 local candidate gate"
            ),
            warnings=["generic provider runtime is intentionally disabled"],
        )

    if not validated_config["live_enabled"]:
        return _missing_readiness(
            provider_id="openai_compatible",
            live_enabled=False,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            model_ready=model_ready,
            missing_reason="live provider is disabled by default",
            warnings=["live provider disabled"],
        )

    if validated_config["base_url"] is None:
        return _missing_readiness(
            provider_id="openai_compatible",
            live_enabled=True,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            model_ready=model_ready,
            missing_reason="base_url is required when live_enabled=true",
            errors=["missing base_url"],
        )
    parsed = urlparse(validated_config["base_url"])
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        return _missing_readiness(
            provider_id="openai_compatible",
            live_enabled=True,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            model_ready=model_ready,
            missing_reason="base_url must be a valid http or https URL",
            errors=["invalid base_url"],
        )

    env_var_name = validated_config["api_key_env_var"]
    if env_var_name is None:
        return _missing_readiness(
            provider_id="openai_compatible",
            live_enabled=True,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            model_ready=model_ready,
            missing_reason="api_key_env_var is required when live_enabled=true",
            errors=["missing api_key_env_var"],
        )

    credentials_value = env_map.get(env_var_name, "")
    credentials_ready = bool(credentials_value)
    if not credentials_ready:
        return _missing_readiness(
            provider_id="openai_compatible",
            live_enabled=True,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=False,
            dependency_ready=True,
            model_ready=model_ready,
            missing_reason=f"credential env var '{env_var_name}' is not set",
            errors=["missing credential env var value"],
        )

    if not model_ready:
        return _missing_readiness(
            provider_id="openai_compatible",
            live_enabled=True,
            requires_network=True,
            requires_credentials=True,
            credentials_ready=True,
            dependency_ready=True,
            model_ready=False,
            missing_reason="model is required when live_enabled=true",
            errors=["missing model"],
        )

    return validate_embedding_provider_readiness_v1(
        {
            "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
            "provider_id": "openai_compatible",
            "contract_known": True,
            "currently_implemented": contract["currently_implemented"],
            "runtime_ready": True,
            "live_enabled": True,
            "requires_network": True,
            "requires_credentials": True,
            "credentials_ready": True,
            "dependency_ready": True,
            "model_ready": True,
            "missing_reason": None,
            "warnings": [],
            "errors": [],
        }
    )
