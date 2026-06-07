from __future__ import annotations

import ast
from copy import deepcopy
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2.vlm_provider_contracts import (
    canonical_vlm_artifact_ref_json_v1,
    canonical_vlm_boundary_set_json_v1,
    canonical_vlm_capability_ref_json_v1,
    canonical_vlm_invocation_policy_ref_json_v1,
    canonical_vlm_provider_gate_json_v1,
    canonical_vlm_provider_ref_json_v1,
    canonical_vlm_runtime_profile_ref_json_v1,
    sha256_vlm_artifact_ref_v1,
    sha256_vlm_boundary_set_v1,
    sha256_vlm_capability_ref_v1,
    sha256_vlm_invocation_policy_ref_v1,
    sha256_vlm_provider_gate_v1,
    sha256_vlm_provider_ref_v1,
    sha256_vlm_runtime_profile_ref_v1,
    validate_vlm_artifact_ref_v1,
    validate_vlm_boundary_set_v1,
    validate_vlm_capability_ref_v1,
    validate_vlm_invocation_policy_ref_v1,
    validate_vlm_provider_gate_v1,
    validate_vlm_provider_ref_v1,
    validate_vlm_runtime_profile_ref_v1,
)
from zephyr_core.contracts.v2.vlm_provider_fixtures import (
    valid_vlm_artifact_ref_fixture_v1,
    valid_vlm_boundary_set_fixture_v1,
    valid_vlm_capability_ref_fixture_v1,
    valid_vlm_invocation_policy_ref_fixture_v1,
    valid_vlm_provider_gate_fixture_v1,
    valid_vlm_provider_ref_fixture_v1,
    valid_vlm_remote_runtime_profile_ref_fixture_v1,
    valid_vlm_runtime_profile_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FORBIDDEN_TEST_IMPORTS = {
    "it_stream",
    "uns_stream",
    "zephyr_ingest",
    "requests",
    "httpx",
    "aiohttp",
    "fastapi",
    "flask",
    "django",
    "starlette",
    "boto3",
    "botocore",
    "openai",
    "anthropic",
    "google.cloud",
    "azure",
    "kubernetes",
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "chroma",
    "qdrant",
    "milvus",
    "faiss",
    "pinecone",
    "weaviate",
}
_EXACT_MODEL_ID_MARKERS = ("deepseek-ai/", "deepseek/deepseek", "deepseek-ocr-")


def _provider_payload() -> dict[str, Any]:
    return dict(valid_vlm_provider_ref_fixture_v1())


def _runtime_profile_payload() -> dict[str, Any]:
    return dict(valid_vlm_runtime_profile_ref_fixture_v1())


def _remote_runtime_profile_payload() -> dict[str, Any]:
    return dict(valid_vlm_remote_runtime_profile_ref_fixture_v1())


def _capability_payload() -> dict[str, Any]:
    return dict(valid_vlm_capability_ref_fixture_v1())


def _gate_payload() -> dict[str, Any]:
    return dict(valid_vlm_provider_gate_fixture_v1())


def _policy_payload() -> dict[str, Any]:
    return dict(valid_vlm_invocation_policy_ref_fixture_v1())


def _artifact_payload() -> dict[str, Any]:
    return dict(valid_vlm_artifact_ref_fixture_v1())


def _boundary_payload() -> dict[str, Any]:
    return cast("dict[str, Any]", deepcopy(valid_vlm_boundary_set_fixture_v1()))


def test_valid_vlm_fixtures_validate() -> None:
    assert validate_vlm_provider_ref_v1(_provider_payload())["vlm_provider_ref"]
    assert validate_vlm_runtime_profile_ref_v1(_runtime_profile_payload())["runtime_profile"]
    assert validate_vlm_runtime_profile_ref_v1(_remote_runtime_profile_payload())[
        "requires_provider_gate"
    ]
    assert validate_vlm_capability_ref_v1(_capability_payload())["capability_kind"]
    assert validate_vlm_provider_gate_v1(_gate_payload())["gate_mode"]
    assert validate_vlm_invocation_policy_ref_v1(_policy_payload())["policy_kind"]
    assert validate_vlm_artifact_ref_v1(_artifact_payload())["artifact_kind"]
    assert validate_vlm_boundary_set_v1(_boundary_payload())["provider"]["vlm_provider_ref"]


def test_remote_api_runtime_profile_requires_provider_gate() -> None:
    payload = _remote_runtime_profile_payload()
    payload["requires_provider_gate"] = False

    with pytest.raises(ValueError, match="requires a provider gate"):
        validate_vlm_runtime_profile_ref_v1(payload)


def test_runtime_profile_network_allowed_by_default_must_be_false() -> None:
    payload = _runtime_profile_payload()
    payload["network_allowed_by_default"] = True

    with pytest.raises(ValueError, match="network_allowed_by_default"):
        validate_vlm_runtime_profile_ref_v1(payload)


def test_provider_gate_live_calls_allowed_by_default_must_be_false() -> None:
    payload = _gate_payload()
    payload["live_calls_allowed_by_default"] = True

    with pytest.raises(ValueError, match="live_calls_allowed_by_default"):
        validate_vlm_provider_gate_v1(payload)


def test_invocation_policy_default_remote_allowed_must_be_false() -> None:
    payload = _policy_payload()
    payload["default_remote_allowed"] = True

    with pytest.raises(ValueError, match="default_remote_allowed"):
        validate_vlm_invocation_policy_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "endpoint_url",
        "download_url",
        "local_path",
        "weights_path",
        "model_binary",
        "prompt_payload",
    ],
)
def test_vlm_artifact_ref_rejects_material_fields(field: str) -> None:
    payload = _artifact_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_artifact_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_vlm_provider_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _provider_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_provider_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"provider_response": {"ok": True}},
        {"nested": {"backend_response": {"ok": True}}},
        {"model_output": "not allowed"},
    ],
)
def test_metadata_rejects_provider_backend_and_model_outputs(
    metadata: dict[str, object],
) -> None:
    payload = _provider_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_provider_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"vlm_output": {"text": "not allowed"}},
        {"vlm_result": {"text": "not allowed"}},
        {"document_understanding_payload": {"text": "not allowed"}},
        {"page_understanding_payload": {"text": "not allowed"}},
        {"table_understanding_payload": {"text": "not allowed"}},
    ],
)
def test_metadata_rejects_vlm_output_and_document_understanding_payloads(
    metadata: dict[str, object],
) -> None:
    payload = _capability_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_capability_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"ocr_output": {"text": "not allowed"}},
        {"ocr_text": "not allowed"},
        {"layout_output": {"blocks": []}},
        {"layout_result": {"blocks": []}},
    ],
)
def test_metadata_rejects_ocr_output_and_layout_payloads(
    metadata: dict[str, object],
) -> None:
    payload = _capability_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_capability_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"embeddings": [1.0]},
        {"vectors": [[1.0]]},
        {"vector_db_call": "not allowed"},
    ],
)
def test_metadata_rejects_embedding_vector_material(metadata: dict[str, object]) -> None:
    payload = _capability_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_capability_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [
        {"run_manifest": {"ok": True}},
        {"nested": {"pipeline_result": {"ok": True}}},
        {"artifact_registry": {"ok": True}},
    ],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _artifact_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_artifact_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["payload", "data", "body", "request", "response", "model", "weights", "endpoint"],
)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _provider_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_provider_ref_v1(payload)


@pytest.mark.parametrize("bad_sha", ["A" * 64, "a" * 63, "not_hex"])
def test_sha256_rejects_uppercase_non_hex_and_wrong_length(bad_sha: str) -> None:
    payload = _artifact_payload()
    payload["sha256"] = bad_sha

    with pytest.raises(ValueError, match="sha256"):
        validate_vlm_artifact_ref_v1(payload)


@pytest.mark.parametrize("bad_size", [-1, True])
def test_size_bytes_rejects_negative_and_bool(bad_size: int | bool) -> None:
    payload = _artifact_payload()
    payload["size_bytes"] = bad_size

    with pytest.raises((TypeError, ValueError), match="size_bytes"):
        validate_vlm_artifact_ref_v1(payload)


def test_boundary_set_rejects_duplicate_runtime_profile_ref() -> None:
    payload = _boundary_payload()
    payload["runtime_profiles"].append(deepcopy(payload["runtime_profiles"][0]))

    with pytest.raises(ValueError, match="runtime_profile_ref"):
        validate_vlm_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_capability_ref() -> None:
    payload = _boundary_payload()
    payload["capabilities"].append(deepcopy(payload["capabilities"][0]))

    with pytest.raises(ValueError, match="capability_ref"):
        validate_vlm_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_gate_ref() -> None:
    payload = _boundary_payload()
    payload["provider_gates"].append(deepcopy(payload["provider_gates"][0]))

    with pytest.raises(ValueError, match="gate_ref"):
        validate_vlm_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_artifact_ref() -> None:
    payload = _boundary_payload()
    payload["artifacts"].append(deepcopy(payload["artifacts"][0]))

    with pytest.raises(ValueError, match="artifact_ref"):
        validate_vlm_boundary_set_v1(payload)


def test_boundary_set_rejects_capability_provider_mismatch() -> None:
    payload = _boundary_payload()
    payload["capabilities"][0]["vlm_provider_ref"] = "vlm_provider_ref_other"

    with pytest.raises(ValueError, match="vlm_provider_ref"):
        validate_vlm_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_capability_runtime_profile_ref() -> None:
    payload = _boundary_payload()
    payload["capabilities"][0]["runtime_profile_refs"] = ["vlm_runtime_profile_missing"]

    with pytest.raises(ValueError, match="runtime_profile_ref"):
        validate_vlm_boundary_set_v1(payload)


def test_boundary_set_rejects_remote_api_profile_without_gate() -> None:
    payload = _boundary_payload()
    payload["provider_gates"] = []

    with pytest.raises(ValueError, match="remote_api"):
        validate_vlm_boundary_set_v1(payload)


def test_boundary_set_valid_fixture_validates() -> None:
    validated = validate_vlm_boundary_set_v1(_boundary_payload())

    assert validated["runtime_profiles"][1]["runtime_profile"] == "remote_api"
    assert validated.get("provider_gates", [])[0]["live_calls_allowed_by_default"] is False


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    provider = _provider_payload()
    runtime_profile = _runtime_profile_payload()
    capability = _capability_payload()
    gate = _gate_payload()
    policy = _policy_payload()
    artifact = _artifact_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_provider_ref_json_v1(provider) == canonical_vlm_provider_ref_json_v1(
        dict(reversed(list(provider.items())))
    )
    assert sha256_vlm_provider_ref_v1(provider) == sha256_vlm_provider_ref_v1(provider)
    assert sha256_vlm_runtime_profile_ref_v1(runtime_profile) == sha256_vlm_runtime_profile_ref_v1(
        runtime_profile
    )
    assert sha256_vlm_capability_ref_v1(capability) == sha256_vlm_capability_ref_v1(capability)
    assert sha256_vlm_provider_gate_v1(gate) == sha256_vlm_provider_gate_v1(gate)
    assert sha256_vlm_invocation_policy_ref_v1(policy) == sha256_vlm_invocation_policy_ref_v1(
        policy
    )
    assert sha256_vlm_artifact_ref_v1(artifact) == sha256_vlm_artifact_ref_v1(artifact)
    assert sha256_vlm_boundary_set_v1(boundary) == sha256_vlm_boundary_set_v1(boundary)
    assert canonical_vlm_runtime_profile_ref_json_v1(runtime_profile)
    assert canonical_vlm_capability_ref_json_v1(capability)
    assert canonical_vlm_provider_gate_json_v1(gate)
    assert canonical_vlm_invocation_policy_ref_json_v1(policy)
    assert canonical_vlm_artifact_ref_json_v1(artifact)
    assert canonical_vlm_boundary_set_json_v1(boundary)


def test_vlm_fixtures_and_docs_contain_no_exact_model_id() -> None:
    paths = [
        Path("packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_provider_fixtures.py"),
        Path("docs/p6k/P6K_VLM1_LOCAL_DOCUMENT_VLM_BOUNDARY.md"),
    ]
    findings: list[str] = []
    for path in paths:
        text = path.read_text(encoding="utf-8").lower()
        for marker in _EXACT_MODEL_ID_MARKERS:
            if marker in text:
                findings.append(f"{path.as_posix()} contains {marker}")

    assert findings == []


def test_vlm_contract_tests_do_not_import_runtime_packages() -> None:
    test_paths = [
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_provider_contracts.py"),
        Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_provider_fixtures.py"),
    ]
    forbidden_imports: list[str] = []
    for path in test_paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                imported = [node.module or ""]
            else:
                continue
            for name in imported:
                if any(
                    name == root or name.startswith(f"{root}.") for root in _FORBIDDEN_TEST_IMPORTS
                ):
                    forbidden_imports.append(f"{path.as_posix()} imports {name}")

    assert forbidden_imports == []
