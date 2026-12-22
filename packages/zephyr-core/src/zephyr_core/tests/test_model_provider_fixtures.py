from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.model_provider_contracts import (
    validate_model_artifact_ref_v1,
    validate_model_capability_ref_v1,
    validate_model_invocation_policy_ref_v1,
    validate_model_live_provider_gate_v1,
    validate_model_provider_boundary_set_v1,
    validate_model_provider_ref_v1,
    validate_model_runtime_profile_ref_v1,
)
from zephyr_core.contracts.v2.model_provider_fixtures import (
    valid_model_artifact_ref_fixture_v1,
    valid_model_capability_ref_fixture_v1,
    valid_model_invocation_policy_ref_fixture_v1,
    valid_model_live_provider_gate_fixture_v1,
    valid_model_provider_boundary_set_fixture_v1,
    valid_model_provider_ref_fixture_v1,
    valid_model_remote_runtime_profile_ref_fixture_v1,
    valid_model_runtime_profile_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FORBIDDEN_FIXTURE_KEYS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "provider_response",
    "backend_request",
    "backend_response",
    "model_output",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
    "prompt_payload",
    "inference_result",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "ocr_result",
    "layout_result",
    "vlm_result",
    "gpu_runtime",
    "cuda_runtime",
    "torch_module",
    "paddle_runtime",
    "transformers_pipeline",
    "endpoint_url",
    "download_url",
    "local_path",
    "file_path",
    "weights_path",
    "resolved_credential",
    "resolved_secret",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "payload",
    "data",
    "body",
    "request",
    "response",
    "model",
    "weights",
    "tokenizer",
    "endpoint",
    "provider_payload",
    "runtime_payload",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
    "api_key=",
    "access_token=",
    "password=",
    "secret=",
    "bearer ",
    "authorization:",
    "deepseek",
    "paddleocr",
    "download_url",
    "weights_path",
    "local_path",
    "provider_response",
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
)


def _contains_forbidden_fixture_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if str(key).lower() in _FORBIDDEN_FIXTURE_KEYS:
                return True
            if _contains_forbidden_fixture_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_forbidden_fixture_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS)
    return False


def test_model_provider_ref_fixture_validates_without_runtime_payloads() -> None:
    fixture = valid_model_provider_ref_fixture_v1()

    validated = validate_model_provider_ref_v1(fixture)

    assert validated["provider_kind"] == "mock"
    assert validated["provider_line"] == "model"
    assert not _contains_forbidden_fixture_data(fixture)


def test_model_runtime_profile_fixture_validates_as_local_cpu_default() -> None:
    fixture = valid_model_runtime_profile_ref_fixture_v1()

    validated = validate_model_runtime_profile_ref_v1(fixture)

    assert validated["runtime_profile"] == "local_cpu"
    assert validated["network_allowed_by_default"] is False
    assert validated["requires_live_provider_gate"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_model_remote_runtime_profile_fixture_is_gate_only_and_disabled_by_default() -> None:
    fixture = valid_model_remote_runtime_profile_ref_fixture_v1()

    validated = validate_model_runtime_profile_ref_v1(fixture)

    assert validated["runtime_profile"] == "remote_api"
    assert validated["network_allowed_by_default"] is False
    assert validated["requires_live_provider_gate"] is True
    assert "endpoint_url" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_model_capability_fixture_validates_without_model_runtime_payloads() -> None:
    fixture = valid_model_capability_ref_fixture_v1()

    validated = validate_model_capability_ref_v1(fixture)

    assert validated["capability_kind"] == "text_generation"
    assert "it_vector_handoff_ref" in validated["input_surfaces"]
    assert not _contains_forbidden_fixture_data(fixture)


def test_model_live_provider_gate_fixture_validates_without_live_call_material() -> None:
    fixture = valid_model_live_provider_gate_fixture_v1()

    validated = validate_model_live_provider_gate_v1(fixture)

    assert validated["gate_mode"] == "explicit_enable_required"
    assert validated["live_calls_allowed_by_default"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_model_invocation_policy_fixture_validates_with_no_default_remote() -> None:
    fixture = valid_model_invocation_policy_ref_fixture_v1()

    validated = validate_model_invocation_policy_ref_v1(fixture)

    assert validated["policy_kind"] == "explicit_live_gate_required"
    assert validated["default_remote_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_model_artifact_ref_fixture_validates_without_weights_or_tokenizer_payload() -> None:
    fixture = valid_model_artifact_ref_fixture_v1()

    validated = validate_model_artifact_ref_v1(fixture)

    assert validated["artifact_kind"] == "provider_manifest_ref"
    assert "download_url" not in fixture
    assert "local_path" not in fixture
    assert "weights_path" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_model_boundary_set_fixture_validates_and_remains_refs_only() -> None:
    fixture = valid_model_provider_boundary_set_fixture_v1()

    validated = validate_model_provider_boundary_set_v1(fixture)

    assert validated["provider"]["provider_ref"] == "model_provider_ref_local_mock"
    assert validated["runtime_profiles"][1]["runtime_profile"] == "remote_api"
    assert validated.get("live_provider_gates", [])[0]["live_calls_allowed_by_default"] is False
    assert not _contains_forbidden_fixture_data(fixture)
