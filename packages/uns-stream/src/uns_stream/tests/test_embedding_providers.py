from __future__ import annotations

import inspect
import io
import json
import socket
from email.message import Message
from urllib import error as urllib_error

import pytest

from uns_stream.embedding import providers as provider_mod
from uns_stream.embedding.providers import (
    default_embedding_provider_config_v1,
    run_embedding_provider_request_v1,
)
from zephyr_core.contracts.v2 import EmbeddingProviderRequestV1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _request(provider_id: str, *, dimensions: int | None = 8) -> EmbeddingProviderRequestV1:
    return {
        "schema_version": 1,
        "provider_id": provider_id,
        "model": {
            "deterministic_local": "deterministic-hash-v1",
            "fake_semantic": "fake-semantic-v1",
            "openai_compatible": "text-embedding-test",
            "qwen3_embedding_local": "Qwen/Qwen3-Embedding-0.6B",
        }[provider_id],
        "input_texts": ["alpha", "beta"],
        "dimensions": dimensions,
        "normalize": True,
    }


class _FakeHttpResponse:
    def __init__(self, payload: dict[str, object]) -> None:
        self._payload = payload

    def read(self) -> bytes:
        return json.dumps(self._payload).encode("utf-8")

    def __enter__(self) -> _FakeHttpResponse:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        return None


def test_deterministic_local_provider_adapter_is_repeatable() -> None:
    config = default_embedding_provider_config_v1(
        provider_id="deterministic_local",
        model="deterministic-hash-v1",
        dimensions=8,
    )
    first = run_embedding_provider_request_v1(
        request=_request("deterministic_local"),
        config=config,
    )
    second = run_embedding_provider_request_v1(
        request=_request("deterministic_local"),
        config=config,
    )

    assert first == second
    assert first["provider_id"] == "deterministic_local"
    assert first["dimensions"] == 8


def test_fake_semantic_provider_adapter_is_deterministic() -> None:
    config = default_embedding_provider_config_v1(
        provider_id="fake_semantic",
        model="fake-semantic-v1",
        dimensions=8,
    )
    result = run_embedding_provider_request_v1(
        request=_request("fake_semantic"),
        config=config,
    )

    assert result["provider_id"] == "fake_semantic"
    assert result["model"] == "fake-semantic-v1"
    assert len(result["items"]) == 2
    assert all(item["provider_vector_id"] is not None for item in result["items"])


def test_qwen_provider_cannot_bypass_isolated_candidate_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = default_embedding_provider_config_v1(
        provider_id="qwen3_embedding_local",
        batch_size=2,
    )

    def _unexpected_urlopen(*args: object, **kwargs: object) -> object:
        del args, kwargs
        raise AssertionError("Qwen local candidate must not use HTTP")

    monkeypatch.setattr(provider_mod.urllib_request, "urlopen", _unexpected_urlopen)
    with pytest.raises(ValueError, match="isolated P5-G07 local gate"):
        run_embedding_provider_request_v1(
            request=_request("qwen3_embedding_local", dimensions=1024),
            config=config,
        )


def test_openai_compatible_response_parser_uses_stubbed_stdlib_http(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = default_embedding_provider_config_v1(
        provider_id="openai_compatible",
        model="text-embedding-test",
        dimensions=3,
        live_enabled=True,
        base_url="https://example.invalid/v1",
        api_key_env_var="ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
    )

    def _fake_urlopen(req: object, timeout: float) -> _FakeHttpResponse:
        del req, timeout
        return _FakeHttpResponse(
            {
                "id": "req_123",
                "data": [
                    {"index": 1, "embedding": [0.5, 0.25, 0.25]},
                    {"index": 0, "embedding": [1.0, 0.0, 0.0]},
                ],
                "usage": {"prompt_tokens": 12, "total_tokens": 12},
            }
        )

    monkeypatch.setattr(provider_mod.urllib_request, "urlopen", _fake_urlopen)
    result = run_embedding_provider_request_v1(
        request=_request("openai_compatible", dimensions=3),
        config=config,
        env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": "sk-fake-secret"},
    )

    assert result["provider_id"] == "openai_compatible"
    assert result["provider_request_id"] == "req_123"
    assert [item["index"] for item in result["items"]] == [0, 1]
    assert result["usage"] == {"prompt_tokens": 12, "total_tokens": 12}
    assert "sk-fake-secret" not in json.dumps(result, ensure_ascii=False)


@pytest.mark.parametrize(
    ("status", "error_code"),
    [
        (429, "rate limited"),
        (401, "authentication rejected"),
    ],
)
def test_openai_compatible_http_error_mapping(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    error_code: str,
) -> None:
    config = default_embedding_provider_config_v1(
        provider_id="openai_compatible",
        model="text-embedding-test",
        dimensions=3,
        live_enabled=True,
        base_url="https://example.invalid/v1",
        api_key_env_var="ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
    )

    def _failing_urlopen(req: object, timeout: float) -> object:
        del req, timeout
        raise urllib_error.HTTPError(
            url="https://example.invalid/v1/embeddings",
            code=status,
            msg="bad",
            hdrs=Message(),
            fp=io.BytesIO(b"{}"),
        )

    monkeypatch.setattr(provider_mod.urllib_request, "urlopen", _failing_urlopen)
    with pytest.raises(ValueError, match=error_code):
        run_embedding_provider_request_v1(
            request=_request("openai_compatible", dimensions=3),
            config=config,
            env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": "sk-fake-secret"},
        )


def test_openai_compatible_malformed_response_and_timeout_are_redacted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = default_embedding_provider_config_v1(
        provider_id="openai_compatible",
        model="text-embedding-test",
        dimensions=3,
        live_enabled=True,
        base_url="https://example.invalid/v1",
        api_key_env_var="ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY",
    )

    def _bad_urlopen(req: object, timeout: float) -> _FakeHttpResponse:
        del req, timeout
        return _FakeHttpResponse({"data": [{"index": 0, "embedding": []}]})

    monkeypatch.setattr(provider_mod.urllib_request, "urlopen", _bad_urlopen)
    with pytest.raises(ValueError, match="malformed response"):
        run_embedding_provider_request_v1(
            request=_request("openai_compatible", dimensions=3),
            config=config,
            env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": "sk-fake-secret"},
        )

    def _timeout_urlopen(req: object, timeout: float) -> object:
        del req, timeout
        raise socket.timeout("timed out")

    monkeypatch.setattr(provider_mod.urllib_request, "urlopen", _timeout_urlopen)
    with pytest.raises(ValueError, match="timeout"):
        run_embedding_provider_request_v1(
            request=_request("openai_compatible", dimensions=3),
            config=config,
            env={"ZEPHYR_TEST_OPENAI_COMPATIBLE_API_KEY": "sk-fake-secret"},
        )


def test_provider_source_has_no_forbidden_dependency_imports() -> None:
    source = inspect.getsource(provider_mod)
    for forbidden in (
        "import openai",
        "import torch",
        "import paddle",
        "import transformers",
        "import sentence_transformers",
        "import ollama",
        "import requests",
        "import httpx",
    ):
        assert forbidden not in source
