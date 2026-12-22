from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, cast
from urllib.parse import urlparse

from zephyr_core.contracts.v2.embedding_contracts import (
    EmbeddedChunkV1,
    EmbeddingManifestV1,
    EmbeddingVectorV1,
    validate_embedded_chunk_v1,
    validate_embedding_manifest_v1,
    validate_embedding_vector_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import (
    MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION,
    ModuleRunReceiptV1,
    validate_module_run_receipt_v1,
)

EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
EmbeddingProviderIdV1 = Literal[
    "deterministic_local",
    "fake_semantic",
    "openai_compatible",
    "qwen3_embedding_local",
]
_KNOWN_PROVIDER_IDS = {
    "deterministic_local",
    "fake_semantic",
    "openai_compatible",
    "qwen3_embedding_local",
}
_QWEN3_EMBEDDING_MODEL = "Qwen/Qwen3-Embedding-0.6B"
_QWEN3_EMBEDDING_DIMENSIONS = 1024
_SECRET_KEY_MARKERS = ("api_key", "apikey", "token", "secret", "password", "passwd", "auth")
_SECRET_VALUE_PREFIXES = ("sk-",)
_ENV_VAR_PATTERN = re.compile(r"^[A-Z_][A-Z0-9_]*$")


class EmbeddingProviderContractV1(TypedDict):
    schema_version: Literal[1]
    provider_id: str
    display_name: str
    currently_implemented: bool
    runtime_ready_by_default: bool
    requires_network: bool
    requires_credentials: bool
    requires_model_download: bool
    dependency_free: bool
    deterministic: bool
    semantic_provider: bool
    default_model: str | None
    supported_models: list[str]
    supported_dimensions: list[int] | None
    notes: NotRequired[dict[str, Any]]


class EmbeddingProviderConfigV1(TypedDict):
    schema_version: Literal[1]
    provider_id: EmbeddingProviderIdV1
    model: str
    dimensions: int | None
    batch_size: int
    normalize: bool
    timeout_seconds: float | None
    base_url: str | None
    api_key_env_var: str | None
    api_key_ref: str | None
    live_enabled: bool
    preserve_metadata: bool
    metadata: NotRequired[dict[str, Any]]


class EmbeddingProviderReadinessV1(TypedDict):
    schema_version: Literal[1]
    provider_id: str
    contract_known: bool
    currently_implemented: bool
    runtime_ready: bool
    live_enabled: bool
    requires_network: bool
    requires_credentials: bool
    credentials_ready: bool
    dependency_ready: bool
    model_ready: bool
    missing_reason: str | None
    warnings: list[str]
    errors: list[str]


class EmbeddingProviderRequestV1(TypedDict):
    schema_version: Literal[1]
    provider_id: str
    model: str
    input_texts: list[str]
    dimensions: int | None
    normalize: bool
    metadata: NotRequired[dict[str, Any]]


class EmbeddingProviderResponseItemV1(TypedDict):
    schema_version: Literal[1]
    index: int
    text_sha256: str
    vector: EmbeddingVectorV1
    provider_vector_id: str | None
    metadata: NotRequired[dict[str, Any]]


class EmbeddingProviderResponseV1(TypedDict):
    schema_version: Literal[1]
    provider_id: str
    model: str
    dimensions: int
    items: list[EmbeddingProviderResponseItemV1]
    usage: dict[str, int] | None
    provider_request_id: str | None
    metadata: NotRequired[dict[str, Any]]


class SemanticEmbeddingResultV1(TypedDict):
    schema_version: Literal[1]
    embedded_chunks: list[EmbeddedChunkV1]
    manifest: EmbeddingManifestV1
    receipt: ModuleRunReceiptV1
    provider_readiness: EmbeddingProviderReadinessV1


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Embedding provider contract field '{key}' must be a string")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Embedding provider contract field '{key}' must be a string or null")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Embedding provider contract field '{key}' must be a boolean")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Embedding provider contract field '{key}' must be an integer")
    return value


def _require_optional_int(payload: Mapping[str, object], key: str) -> int | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Embedding provider contract field '{key}' must be an integer or null")
    return value


def _require_optional_float(payload: Mapping[str, object], key: str) -> float | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise TypeError(f"Embedding provider contract field '{key}' must be a float or null")
    return float(value)


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Embedding provider contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Embedding provider contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Embedding provider contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Embedding provider contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Embedding provider contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _optional_metadata(
    payload: Mapping[str, object],
    key: str = "metadata",
) -> dict[str, Any] | None:
    value = payload.get(key)
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise TypeError(f"Embedding provider contract field '{key}' must be an object")
    metadata = dict(cast("Mapping[str, Any]", value))
    return _validate_metadata(metadata, field_name=key)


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
            f"Embedding provider contract field '{field_name}' must not contain secret-like data"
        )
    return metadata


def _validate_provider_id(provider_id: str) -> str:
    if provider_id not in _KNOWN_PROVIDER_IDS:
        raise ValueError(f"Unknown embedding provider_id '{provider_id}'")
    return provider_id


def _validate_supported_dimensions(values: list[int] | None) -> list[int] | None:
    if values is None:
        return None
    for item in values:
        if item <= 0:
            raise ValueError("Embedding provider contract supported_dimensions must be > 0")
    return values


def _validate_api_key_env_var(value: str | None) -> str | None:
    if value is None:
        return None
    if not _ENV_VAR_PATTERN.fullmatch(value):
        raise ValueError(
            "Embedding provider config api_key_env_var must be an env var name, not a secret value"
        )
    return value


def _validate_api_key_ref(value: str | None) -> str | None:
    if value is None:
        return None
    if not value.strip():
        raise ValueError("Embedding provider config api_key_ref must be non-empty when provided")
    if _contains_secret_like_data(value):
        raise ValueError("Embedding provider config api_key_ref must not contain a secret value")
    return value


def _validate_base_url(value: str | None) -> str | None:
    if value is None:
        return None
    parsed = urlparse(value)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("Embedding provider config base_url must be an http or https URL")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Embedding provider config base_url must not embed credentials")
    if not parsed.netloc:
        raise ValueError("Embedding provider config base_url must include a host")
    return value


def validate_embedding_provider_contract_v1(
    payload: Mapping[str, object],
) -> EmbeddingProviderContractV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding provider contract schema_version must be 1")
    provider_id = _validate_provider_id(_require_str(payload, "provider_id"))
    supported_models = _require_str_list(payload, "supported_models")
    supported_dimensions = payload.get("supported_dimensions")
    normalized_dimensions: list[int] | None
    if supported_dimensions is None:
        normalized_dimensions = None
    else:
        if not isinstance(supported_dimensions, list):
            raise TypeError(
                "Embedding provider contract supported_dimensions must be a list or null"
            )
        normalized_dimensions = []
        for item in cast("list[object]", supported_dimensions):
            if not isinstance(item, int) or isinstance(item, bool):
                raise TypeError(
                    "Embedding provider contract supported_dimensions entries must be integers"
                )
            normalized_dimensions.append(item)
        normalized_dimensions = _validate_supported_dimensions(normalized_dimensions)
    contract: EmbeddingProviderContractV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": provider_id,
        "display_name": _require_str(payload, "display_name"),
        "currently_implemented": _require_bool(payload, "currently_implemented"),
        "runtime_ready_by_default": _require_bool(payload, "runtime_ready_by_default"),
        "requires_network": _require_bool(payload, "requires_network"),
        "requires_credentials": _require_bool(payload, "requires_credentials"),
        "requires_model_download": _require_bool(payload, "requires_model_download"),
        "dependency_free": _require_bool(payload, "dependency_free"),
        "deterministic": _require_bool(payload, "deterministic"),
        "semantic_provider": _require_bool(payload, "semantic_provider"),
        "default_model": _require_optional_str(payload, "default_model"),
        "supported_models": supported_models,
        "supported_dimensions": normalized_dimensions,
    }
    if contract["runtime_ready_by_default"] and not contract["currently_implemented"]:
        raise ValueError(
            "Embedding provider contract runtime_ready_by_default=true "
            "requires currently_implemented=true"
        )
    if not contract["supported_models"]:
        raise ValueError("Embedding provider contract supported_models must not be empty")
    if contract["default_model"] is not None and contract["default_model"] not in supported_models:
        raise ValueError(
            "Embedding provider contract default_model must be included in supported_models"
        )
    metadata = _optional_metadata(payload, "notes")
    if metadata is not None:
        contract["notes"] = metadata
    return contract


def validate_embedding_provider_config_v1(
    payload: Mapping[str, object],
) -> EmbeddingProviderConfigV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding provider config schema_version must be 1")
    provider_id = _validate_provider_id(_require_str(payload, "provider_id"))
    config: EmbeddingProviderConfigV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": cast("EmbeddingProviderIdV1", provider_id),
        "model": _require_str(payload, "model"),
        "dimensions": _require_optional_int(payload, "dimensions"),
        "batch_size": _require_int(payload, "batch_size"),
        "normalize": _require_bool(payload, "normalize"),
        "timeout_seconds": _require_optional_float(payload, "timeout_seconds"),
        "base_url": _validate_base_url(_require_optional_str(payload, "base_url")),
        "api_key_env_var": _validate_api_key_env_var(
            _require_optional_str(payload, "api_key_env_var")
        ),
        "api_key_ref": _validate_api_key_ref(_require_optional_str(payload, "api_key_ref")),
        "live_enabled": _require_bool(payload, "live_enabled"),
        "preserve_metadata": _require_bool(payload, "preserve_metadata"),
    }
    if (
        provider_id
        in {
            "fake_semantic",
            "openai_compatible",
            "qwen3_embedding_local",
        }
        and not config["model"].strip()
    ):
        raise ValueError("Embedding provider config model must be non-empty for semantic providers")
    if config["dimensions"] is not None and config["dimensions"] <= 0:
        raise ValueError("Embedding provider config dimensions must be positive when provided")
    if not 1 <= config["batch_size"] <= 2048:
        raise ValueError("Embedding provider config batch_size must be in range 1..2048")
    if config["timeout_seconds"] is not None and config["timeout_seconds"] <= 0:
        raise ValueError("Embedding provider config timeout_seconds must be positive when provided")
    if provider_id == "qwen3_embedding_local":
        if config["model"] != _QWEN3_EMBEDDING_MODEL:
            raise ValueError(
                f"qwen3_embedding_local provider config model must be '{_QWEN3_EMBEDDING_MODEL}'"
            )
        if config["dimensions"] != _QWEN3_EMBEDDING_DIMENSIONS:
            raise ValueError("qwen3_embedding_local provider config dimensions must be 1024")
        if not config["normalize"]:
            raise ValueError("qwen3_embedding_local provider config normalize must be true")
        if config["live_enabled"]:
            raise ValueError("qwen3_embedding_local provider config live_enabled must be false")
        if any(
            value is not None
            for value in (
                config["base_url"],
                config["api_key_env_var"],
                config["api_key_ref"],
            )
        ):
            raise ValueError(
                "qwen3_embedding_local provider config must not define network or credential fields"
            )
    metadata = _optional_metadata(payload)
    if metadata is not None:
        config["metadata"] = metadata
    return config


def validate_embedding_provider_readiness_v1(
    payload: Mapping[str, object],
) -> EmbeddingProviderReadinessV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding provider readiness schema_version must be 1")
    provider_id = _validate_provider_id(_require_str(payload, "provider_id"))
    readiness: EmbeddingProviderReadinessV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": provider_id,
        "contract_known": _require_bool(payload, "contract_known"),
        "currently_implemented": _require_bool(payload, "currently_implemented"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "live_enabled": _require_bool(payload, "live_enabled"),
        "requires_network": _require_bool(payload, "requires_network"),
        "requires_credentials": _require_bool(payload, "requires_credentials"),
        "credentials_ready": _require_bool(payload, "credentials_ready"),
        "dependency_ready": _require_bool(payload, "dependency_ready"),
        "model_ready": _require_bool(payload, "model_ready"),
        "missing_reason": _require_optional_str(payload, "missing_reason"),
        "warnings": _require_str_list(payload, "warnings"),
        "errors": _require_str_list(payload, "errors"),
    }
    if readiness["runtime_ready"] and not readiness["currently_implemented"]:
        raise ValueError(
            "Embedding provider readiness runtime_ready=true requires currently_implemented=true"
        )
    return readiness


def validate_embedding_provider_request_v1(
    payload: Mapping[str, object],
) -> EmbeddingProviderRequestV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding provider request schema_version must be 1")
    provider_id = _validate_provider_id(_require_str(payload, "provider_id"))
    request: EmbeddingProviderRequestV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": provider_id,
        "model": _require_str(payload, "model"),
        "input_texts": _require_str_list(payload, "input_texts"),
        "dimensions": _require_optional_int(payload, "dimensions"),
        "normalize": _require_bool(payload, "normalize"),
    }
    if not request["input_texts"]:
        raise ValueError("Embedding provider request input_texts must not be empty")
    if request["dimensions"] is not None and request["dimensions"] <= 0:
        raise ValueError("Embedding provider request dimensions must be positive when provided")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        request["metadata"] = metadata
    return request


def validate_embedding_provider_response_item_v1(
    payload: Mapping[str, object],
) -> EmbeddingProviderResponseItemV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding provider response item schema_version must be 1")
    item: EmbeddingProviderResponseItemV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "index": _require_int(payload, "index"),
        "text_sha256": _require_str(payload, "text_sha256"),
        "vector": validate_embedding_vector_v1(_require_mapping(payload, "vector")),
        "provider_vector_id": _require_optional_str(payload, "provider_vector_id"),
    }
    if item["index"] < 0:
        raise ValueError("Embedding provider response item index must be >= 0")
    metadata = _optional_metadata(payload)
    if metadata is not None:
        item["metadata"] = metadata
    return item


def validate_embedding_provider_response_v1(
    payload: Mapping[str, object],
) -> EmbeddingProviderResponseV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Embedding provider response schema_version must be 1")
    provider_id = _validate_provider_id(_require_str(payload, "provider_id"))
    response: EmbeddingProviderResponseV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_id": provider_id,
        "model": _require_str(payload, "model"),
        "dimensions": _require_int(payload, "dimensions"),
        "items": [
            validate_embedding_provider_response_item_v1(item)
            for item in _require_mapping_list(payload, "items")
        ],
        "usage": None,
        "provider_request_id": _require_optional_str(payload, "provider_request_id"),
    }
    if response["dimensions"] <= 0:
        raise ValueError("Embedding provider response dimensions must be > 0")
    if not response["items"]:
        raise ValueError("Embedding provider response items must not be empty")
    indexes = [item["index"] for item in response["items"]]
    if sorted(indexes) != list(range(len(response["items"]))):
        raise ValueError(
            "Embedding provider response items must preserve contiguous index mapping from 0"
        )
    for item in response["items"]:
        if item["vector"]["dimensions"] != response["dimensions"]:
            raise ValueError(
                "Embedding provider response item vector dimensions must match response dimensions"
            )
    usage_value = payload.get("usage")
    if usage_value is not None:
        if not isinstance(usage_value, Mapping):
            raise TypeError("Embedding provider response usage must be an object or null")
        usage: dict[str, int] = {}
        for key, usage_item in cast("Mapping[str, object]", usage_value).items():
            if not isinstance(usage_item, int) or isinstance(usage_item, bool):
                raise TypeError("Embedding provider response usage values must be integers")
            usage[key] = usage_item
        response["usage"] = usage
    metadata = _optional_metadata(payload)
    if metadata is not None:
        response["metadata"] = metadata
    return response


def validate_semantic_embedding_result_v1(
    payload: Mapping[str, object],
) -> SemanticEmbeddingResultV1:
    schema_version = payload.get("schema_version")
    if schema_version != EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Semantic embedding result schema_version must be 1")
    embedded_chunks = [
        validate_embedded_chunk_v1(item)
        for item in _require_mapping_list(payload, "embedded_chunks")
    ]
    manifest = validate_embedding_manifest_v1(_require_mapping(payload, "manifest"))
    receipt = validate_module_run_receipt_v1(_require_mapping(payload, "receipt"))
    provider_readiness = validate_embedding_provider_readiness_v1(
        _require_mapping(payload, "provider_readiness")
    )
    if receipt["schema_version"] != MODULE_RUNTIME_CONTRACT_SCHEMA_VERSION:
        raise ValueError(
            "Semantic embedding result receipt schema_version must match module runtime schema"
        )
    if len(embedded_chunks) != manifest["embedded_chunk_count"]:
        raise ValueError(
            "Semantic embedding result manifest embedded_chunk_count "
            "must equal len(embedded_chunks)"
        )
    if manifest["provider"] != provider_readiness["provider_id"]:
        raise ValueError(
            "Semantic embedding result manifest provider must match provider_readiness"
        )
    return {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "embedded_chunks": embedded_chunks,
        "manifest": manifest,
        "receipt": receipt,
        "provider_readiness": provider_readiness,
    }
