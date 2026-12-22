from __future__ import annotations

import hashlib
import json
import math
import socket
from collections.abc import Mapping
from typing import Any, Literal, cast
from urllib import error as urllib_error
from urllib import request as urllib_request

from zephyr_core.contracts.v2.embedding_contracts import (
    EMBEDDING_CONTRACT_SCHEMA_VERSION,
    EmbeddingVectorV1,
    validate_embedding_vector_v1,
)
from zephyr_core.contracts.v2.embedding_provider_contracts import (
    EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
    EmbeddingProviderConfigV1,
    EmbeddingProviderRequestV1,
    EmbeddingProviderResponseItemV1,
    EmbeddingProviderResponseV1,
    validate_embedding_provider_config_v1,
    validate_embedding_provider_request_v1,
    validate_embedding_provider_response_v1,
)
from zephyr_core.contracts.v2.embedding_provider_registry import (
    resolve_embedding_provider_readiness_v1,
)

_FLOAT_PRECISION = 10


def _canonical_json_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _round_float(value: float) -> float:
    rounded = round(value, _FLOAT_PRECISION)
    if rounded == 0:
        return 0.0
    return rounded


def _vector_sha256(dimensions: int, values: list[float]) -> str:
    return _sha256_text(_canonical_json_text({"dimensions": dimensions, "values": values}))


def _zero_vector(dimensions: int) -> EmbeddingVectorV1:
    values = [0.0] * dimensions
    return validate_embedding_vector_v1(
        {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "dimensions": dimensions,
            "values": values,
            "vector_sha256": _vector_sha256(dimensions, values),
        }
    )


def _hash_vector(
    *,
    provider_id: str,
    model: str,
    dimensions: int,
    normalize: bool,
    text: str,
) -> EmbeddingVectorV1:
    if not text.strip():
        return _zero_vector(dimensions)
    seed = _canonical_json_text(
        {
            "text": text,
            "model": model,
            "provider": provider_id,
            "dimensions": dimensions,
            "normalize": normalize,
        }
    )
    required_bytes = dimensions * 4
    blocks: list[bytes] = []
    block_index = 0
    while sum(len(block) for block in blocks) < required_bytes:
        blocks.append(hashlib.sha256(f"{seed}:{block_index}".encode("utf-8")).digest())
        block_index += 1
    raw_bytes = b"".join(blocks)[:required_bytes]
    values: list[float] = []
    for index in range(dimensions):
        word = raw_bytes[index * 4 : (index + 1) * 4]
        scaled = (int.from_bytes(word, byteorder="big", signed=False) / 4294967295.0) * 2.0 - 1.0
        values.append(scaled)
    if normalize:
        norm = math.sqrt(sum(value * value for value in values))
        if norm > 0:
            values = [value / norm for value in values]
    rounded_values = [_round_float(value) for value in values]
    return validate_embedding_vector_v1(
        {
            "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
            "dimensions": dimensions,
            "values": rounded_values,
            "vector_sha256": _vector_sha256(dimensions, rounded_values),
        }
    )


def _usage_payload(input_count: int, dimensions: int) -> dict[str, int]:
    return {
        "input_count": input_count,
        "vector_count": input_count,
        "dimensions": dimensions,
    }


def _response_item(
    *,
    index: int,
    text: str,
    vector: EmbeddingVectorV1,
    provider_vector_id: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> EmbeddingProviderResponseItemV1:
    item: EmbeddingProviderResponseItemV1 = {
        "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "index": index,
        "text_sha256": _sha256_text(text),
        "vector": vector,
        "provider_vector_id": provider_vector_id,
    }
    if metadata is not None:
        item["metadata"] = dict(metadata)
    return item


def _embedding_endpoint(base_url: str) -> str:
    stripped = base_url.rstrip("/")
    if stripped.endswith("/embeddings"):
        return stripped
    return f"{stripped}/embeddings"


def _request_timeout(config: EmbeddingProviderConfigV1) -> float:
    return 30.0 if config["timeout_seconds"] is None else config["timeout_seconds"]


def _raise_provider_error(provider_id: str, error_code: str) -> None:
    messages = {
        "rate_limit": f"{provider_id} provider request failed: rate limited",
        "auth_error": f"{provider_id} provider request failed: authentication rejected",
        "malformed_response": f"{provider_id} provider request failed: malformed response",
        "timeout": f"{provider_id} provider request failed: timeout",
    }
    raise ValueError(messages.get(error_code, f"{provider_id} provider request failed"))


def default_embedding_provider_config_v1(
    *,
    provider_id: Literal[
        "deterministic_local",
        "fake_semantic",
        "openai_compatible",
        "qwen3_embedding_local",
    ] = "deterministic_local",
    model: str | None = None,
    dimensions: int | None = None,
    batch_size: int = 64,
    normalize: bool = True,
    timeout_seconds: float | None = None,
    base_url: str | None = None,
    api_key_env_var: str | None = None,
    live_enabled: bool = False,
    preserve_metadata: bool = True,
) -> EmbeddingProviderConfigV1:
    default_model = {
        "deterministic_local": "deterministic-hash-v1",
        "fake_semantic": "fake-semantic-v1",
        "openai_compatible": "text-embedding-3-small",
        "qwen3_embedding_local": "Qwen/Qwen3-Embedding-0.6B",
    }[provider_id]
    default_dimensions = {
        "deterministic_local": 16,
        "fake_semantic": 16,
        "openai_compatible": None,
        "qwen3_embedding_local": 1024,
    }[provider_id]
    return validate_embedding_provider_config_v1(
        {
            "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
            "provider_id": provider_id,
            "model": default_model if model is None else model,
            "dimensions": default_dimensions if dimensions is None else dimensions,
            "batch_size": batch_size,
            "normalize": normalize,
            "timeout_seconds": timeout_seconds,
            "base_url": base_url,
            "api_key_env_var": api_key_env_var,
            "api_key_ref": None,
            "live_enabled": live_enabled,
            "preserve_metadata": preserve_metadata,
        }
    )


def _fake_semantic_error(config: EmbeddingProviderConfigV1) -> str | None:
    metadata = config.get("metadata")
    if metadata is None:
        return None
    simulate_error = metadata.get("simulate_error")
    if not isinstance(simulate_error, str):
        return None
    return simulate_error


def _deterministic_response(
    *,
    request: EmbeddingProviderRequestV1,
) -> EmbeddingProviderResponseV1:
    dimensions = 16 if request["dimensions"] is None else request["dimensions"]
    items = [
        _response_item(
            index=index,
            text=text,
            vector=_hash_vector(
                provider_id=request["provider_id"],
                model=request["model"],
                dimensions=dimensions,
                normalize=request["normalize"],
                text=text,
            ),
        )
        for index, text in enumerate(request["input_texts"])
    ]
    return validate_embedding_provider_response_v1(
        {
            "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
            "provider_id": request["provider_id"],
            "model": request["model"],
            "dimensions": dimensions,
            "items": items,
            "usage": _usage_payload(len(request["input_texts"]), dimensions),
            "provider_request_id": None,
        }
    )


def _fake_semantic_response(
    *,
    request: EmbeddingProviderRequestV1,
    config: EmbeddingProviderConfigV1,
) -> EmbeddingProviderResponseV1:
    simulate_error = _fake_semantic_error(config)
    if simulate_error is not None:
        _raise_provider_error("fake_semantic", simulate_error)
    dimensions = 16 if request["dimensions"] is None else request["dimensions"]
    items = [
        _response_item(
            index=index,
            text=text,
            vector=_hash_vector(
                provider_id="fake_semantic",
                model=request["model"],
                dimensions=dimensions,
                normalize=request["normalize"],
                text=text,
            ),
            provider_vector_id=f"fake_sem_{_sha256_text(text + request['model'])[:24]}",
        )
        for index, text in enumerate(request["input_texts"])
    ]
    return validate_embedding_provider_response_v1(
        {
            "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
            "provider_id": "fake_semantic",
            "model": request["model"],
            "dimensions": dimensions,
            "items": items,
            "usage": _usage_payload(len(request["input_texts"]), dimensions),
            "provider_request_id": f"fake_req_{_sha256_text(_canonical_json_text(request))[:24]}",
            "metadata": {"semantic_provider": True},
        }
    )


def _parse_openai_compatible_response(
    *,
    request: EmbeddingProviderRequestV1,
    response_payload: Mapping[str, object],
) -> EmbeddingProviderResponseV1:
    raw_data = response_payload.get("data")
    if not isinstance(raw_data, list):
        _raise_provider_error("openai_compatible", "malformed_response")
    items: list[EmbeddingProviderResponseItemV1] = []
    expected_dimensions: int | None = request["dimensions"]
    for raw_item in cast("list[object]", raw_data):
        if not isinstance(raw_item, Mapping):
            _raise_provider_error("openai_compatible", "malformed_response")
        payload = cast("Mapping[str, object]", raw_item)
        index_obj = payload.get("index")
        embedding_obj = payload.get("embedding")
        if not isinstance(index_obj, int) or isinstance(index_obj, bool):
            _raise_provider_error("openai_compatible", "malformed_response")
        if not isinstance(embedding_obj, list):
            _raise_provider_error("openai_compatible", "malformed_response")
        index = cast("int", index_obj)
        embedding: list[object] = cast("list[object]", embedding_obj)
        if index < 0 or index >= len(request["input_texts"]):
            _raise_provider_error("openai_compatible", "malformed_response")
        vector_values: list[float] = []
        for raw_value in embedding:
            if isinstance(raw_value, bool):
                _raise_provider_error("openai_compatible", "malformed_response")
            if isinstance(raw_value, int):
                vector_values.append(float(raw_value))
                continue
            if isinstance(raw_value, float):
                vector_values.append(float(raw_value))
                continue
            _raise_provider_error("openai_compatible", "malformed_response")
        dimensions = len(vector_values)
        if dimensions <= 0:
            _raise_provider_error("openai_compatible", "malformed_response")
        if expected_dimensions is None:
            expected_dimensions = dimensions
        if dimensions != expected_dimensions:
            _raise_provider_error("openai_compatible", "malformed_response")
        if request["normalize"]:
            norm = math.sqrt(sum(value * value for value in vector_values))
            if norm > 0:
                vector_values = [value / norm for value in vector_values]
        rounded_values = [_round_float(value) for value in vector_values]
        vector = validate_embedding_vector_v1(
            {
                "schema_version": EMBEDDING_CONTRACT_SCHEMA_VERSION,
                "dimensions": dimensions,
                "values": rounded_values,
                "vector_sha256": _vector_sha256(dimensions, rounded_values),
            }
        )
        items.append(
            _response_item(
                index=index,
                text=request["input_texts"][index],
                vector=vector,
                provider_vector_id=None,
            )
        )
    if len(items) != len(request["input_texts"]):
        _raise_provider_error("openai_compatible", "malformed_response")
    items = sorted(items, key=lambda item: item["index"])
    usage_value = response_payload.get("usage")
    usage: dict[str, int] | None = None
    if usage_value is not None:
        if not isinstance(usage_value, Mapping):
            _raise_provider_error("openai_compatible", "malformed_response")
        usage = {}
        for key, raw_value in cast("Mapping[str, object]", usage_value).items():
            if not isinstance(raw_value, int) or isinstance(raw_value, bool):
                _raise_provider_error("openai_compatible", "malformed_response")
            usage[key] = cast("int", raw_value)
    provider_request_id = response_payload.get("id")
    if provider_request_id is not None and not isinstance(provider_request_id, str):
        _raise_provider_error("openai_compatible", "malformed_response")
    dimensions = 0 if expected_dimensions is None else expected_dimensions
    return validate_embedding_provider_response_v1(
        {
            "schema_version": EMBEDDING_PROVIDER_CONTRACT_SCHEMA_VERSION,
            "provider_id": "openai_compatible",
            "model": request["model"],
            "dimensions": dimensions,
            "items": items,
            "usage": usage,
            "provider_request_id": cast("str | None", provider_request_id),
            "metadata": {"transport": "urllib.request"},
        }
    )


def _openai_compatible_response(
    *,
    request: EmbeddingProviderRequestV1,
    config: EmbeddingProviderConfigV1,
    env: Mapping[str, str] | None,
) -> EmbeddingProviderResponseV1:
    readiness = resolve_embedding_provider_readiness_v1(config=config, env=env)
    if not readiness["runtime_ready"]:
        missing_reason = readiness["missing_reason"] or "provider is not runtime-ready"
        raise ValueError(f"openai_compatible provider request failed: {missing_reason}")
    assert config["base_url"] is not None
    assert config["api_key_env_var"] is not None
    env_map = dict(env or {})
    api_key = env_map.get(config["api_key_env_var"], "")
    if not api_key:
        raise ValueError(
            "openai_compatible provider request failed: missing credential env var value"
        )

    body = json.dumps(
        {
            "model": request["model"],
            "input": request["input_texts"],
            "dimensions": request["dimensions"],
        }
    ).encode("utf-8")
    req = urllib_request.Request(
        _embedding_endpoint(config["base_url"]),
        data=body,
        headers={
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
        method="POST",
    )
    payload: object = None
    try:
        with urllib_request.urlopen(req, timeout=_request_timeout(config)) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib_error.HTTPError as exc:
        if exc.code == 429:
            _raise_provider_error("openai_compatible", "rate_limit")
        if exc.code in {401, 403}:
            _raise_provider_error("openai_compatible", "auth_error")
        _raise_provider_error("openai_compatible", "malformed_response")
    except (urllib_error.URLError, socket.timeout, TimeoutError):
        _raise_provider_error("openai_compatible", "timeout")
    except json.JSONDecodeError:
        _raise_provider_error("openai_compatible", "malformed_response")

    if not isinstance(payload, Mapping):
        _raise_provider_error("openai_compatible", "malformed_response")
    return _parse_openai_compatible_response(
        request=request,
        response_payload=cast("Mapping[str, object]", payload),
    )


def run_embedding_provider_request_v1(
    *,
    request: EmbeddingProviderRequestV1,
    config: EmbeddingProviderConfigV1,
    env: Mapping[str, str] | None = None,
) -> EmbeddingProviderResponseV1:
    validated_request = validate_embedding_provider_request_v1(request)
    validated_config = validate_embedding_provider_config_v1(config)
    if validated_request["provider_id"] != validated_config["provider_id"]:
        raise ValueError("Embedding provider request provider_id must match config provider_id")
    if validated_request["model"] != validated_config["model"]:
        raise ValueError("Embedding provider request model must match config model")
    if validated_request["dimensions"] != validated_config["dimensions"]:
        raise ValueError("Embedding provider request dimensions must match config dimensions")
    if validated_request["normalize"] != validated_config["normalize"]:
        raise ValueError("Embedding provider request normalize must match config normalize")

    provider_id = validated_config["provider_id"]
    if provider_id == "deterministic_local":
        return _deterministic_response(request=validated_request)
    if provider_id == "fake_semantic":
        return _fake_semantic_response(request=validated_request, config=validated_config)
    if provider_id == "qwen3_embedding_local":
        raise ValueError(
            "qwen3_embedding_local provider must run through the isolated P5-G07 local gate"
        )
    return _openai_compatible_response(
        request=validated_request,
        config=validated_config,
        env=env,
    )


__all__ = [
    "default_embedding_provider_config_v1",
    "run_embedding_provider_request_v1",
]
