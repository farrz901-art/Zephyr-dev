from __future__ import annotations

import ast
import os
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_dependency_review_plan_contracts import (
    canonical_vlm_package_dependency_boundary_set_json_v1,
    canonical_vlm_package_dependency_gate_json_v1,
    canonical_vlm_package_dependency_prerequisite_ref_json_v1,
    canonical_vlm_package_dependency_review_plan_ref_json_v1,
    sha256_vlm_package_dependency_boundary_set_v1,
    sha256_vlm_package_dependency_gate_v1,
    sha256_vlm_package_dependency_prerequisite_ref_v1,
    sha256_vlm_package_dependency_review_plan_ref_v1,
    validate_vlm_package_dependency_boundary_set_v1,
    validate_vlm_package_dependency_gate_v1,
    validate_vlm_package_dependency_prerequisite_ref_v1,
    validate_vlm_package_dependency_review_plan_ref_v1,
)
from zephyr_core.contracts.v2.vlm_package_dependency_review_plan_fixtures import (
    valid_vlm_package_dependency_boundary_set_fixture_v1,
    valid_vlm_package_dependency_gate_fixture_v1,
    valid_vlm_package_dependency_prerequisite_ref_fixture_v1,
    valid_vlm_package_dependency_review_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
    "dependency_install_allowed",
    "optional_dependency_allowed",
    "root_pyproject_change_allowed",
    "uv_lock_change_allowed",
    "package_pyproject_change_allowed",
    "provider_sdk_allowed",
    "local_model_runtime_allowed",
    "remote_provider_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "runtime_behavior_allowed",
]
_DEPENDENCY_FIELDS = [
    "dependency_spec",
    "optional_dependency_spec",
    "dependency_group_payload",
]
_PYPROJECT_LOCK_FIELDS = [
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
]
_RUNTIME_PROVIDER_FIELDS = ["provider_sdk_payload", "runtime_config", "launch_config"]
_LOCATION_FIELDS = ["endpoint_url", "download_url", "clone_url", "local_path"]
_MODEL_ASSET_FIELDS = ["model_weights", "model_binary", "tokenizer_bytes"]
_OUTPUT_FIELDS = ["provider_response", "model_output", "vlm_output", "ocr_output", "layout_output"]
_SECRET_FIELDS = ["api_key", "access_token", "token", "secret", "credential"]
_RAW_MATERIAL_FIELDS = [
    "payload",
    "data",
    "body",
    "request",
    "response",
    "model",
    "weights",
    "endpoint",
    "provider_payload",
    "runtime_payload",
    "package_payload",
    "dependency_payload",
    "dependency_review_payload",
    "model_payload",
    "gpu_payload",
]
_FORBIDDEN_TEST_IMPORTS = {
    "it_stream",
    "uns_stream",
    "zephyr_ingest",
    "zephyr_vlm",
    "requests",
    "httpx",
    "urllib",
    "socket",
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
    "pydantic",
    "sqlalchemy",
    "redis",
    "celery",
    "cryptography",
    "keyring",
    "hvac",
    "vault",
    "chroma",
    "qdrant",
    "milvus",
    "faiss",
    "pinecone",
    "weaviate",
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "deepseek",
    "paddleocr",
    "github",
    "huggingface_hub",
}
_TEST_PATHS = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_vlm_package_dependency_review_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_vlm_package_dependency_review_plan_fixtures.py",
)


def _plan_payload() -> dict[str, object]:
    return dict(valid_vlm_package_dependency_review_plan_ref_fixture_v1())


def _prerequisite_payload() -> dict[str, object]:
    return dict(valid_vlm_package_dependency_prerequisite_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_vlm_package_dependency_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast(
        "dict[str, object]", deepcopy(valid_vlm_package_dependency_boundary_set_fixture_v1())
    )


def _repo_path(relative_path: str) -> str:
    repo_root = os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", "..")
    )
    return os.path.join(repo_root, *relative_path.split("/"))


def _import_names(path: str) -> list[str]:
    with open(_repo_path(path), encoding="utf-8") as handle:
        tree = ast.parse(handle.read(), filename=path)
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.append(node.module or "")
    return names


def _is_forbidden_import(name: str, forbidden: str) -> bool:
    return name == forbidden or name.startswith(f"{forbidden}.")


def test_valid_vlm_package_dependency_review_plan_fixtures_validate() -> None:
    assert validate_vlm_package_dependency_review_plan_ref_v1(_plan_payload())[
        "dependency_review_plan_ref"
    ]
    assert validate_vlm_package_dependency_prerequisite_ref_v1(_prerequisite_payload())[
        "dependency_prerequisite_ref"
    ]
    assert validate_vlm_package_dependency_gate_v1(_gate_payload())["dependency_gate_ref"]
    assert validate_vlm_package_dependency_boundary_set_v1(_boundary_payload())[
        "dependency_review_plans"
    ]


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    plan = _plan_payload()
    prerequisite = _prerequisite_payload()
    gate = _gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_package_dependency_review_plan_ref_json_v1(
        plan
    ) == canonical_vlm_package_dependency_review_plan_ref_json_v1(
        dict(reversed(list(plan.items())))
    )
    assert canonical_vlm_package_dependency_prerequisite_ref_json_v1(prerequisite)
    assert canonical_vlm_package_dependency_gate_json_v1(gate)
    assert canonical_vlm_package_dependency_boundary_set_json_v1(boundary)
    assert sha256_vlm_package_dependency_review_plan_ref_v1(
        plan
    ) == sha256_vlm_package_dependency_review_plan_ref_v1(plan)
    assert sha256_vlm_package_dependency_prerequisite_ref_v1(
        prerequisite
    ) == sha256_vlm_package_dependency_prerequisite_ref_v1(prerequisite)
    assert sha256_vlm_package_dependency_gate_v1(gate) == sha256_vlm_package_dependency_gate_v1(
        gate
    )
    assert sha256_vlm_package_dependency_boundary_set_v1(
        boundary
    ) == sha256_vlm_package_dependency_boundary_set_v1(boundary)


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_dependency_review_plan_false_only_gate_fields_reject_true(field: str) -> None:
    payload = _plan_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_dependency_gate_false_only_fields_reject_true(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_dependency_gate_v1(payload)


def test_dependency_prerequisite_satisfied_rejects_true() -> None:
    payload = _prerequisite_payload()
    payload["prerequisite_satisfied"] = True

    with pytest.raises(ValueError, match="prerequisite_satisfied"):
        validate_vlm_package_dependency_prerequisite_ref_v1(payload)


@pytest.mark.parametrize("field", _DEPENDENCY_FIELDS)
def test_dependency_specs_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="dependency|runtime|model|GPU|material|unsupported"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _PYPROJECT_LOCK_FIELDS)
def test_pyproject_uv_and_lock_payloads_are_rejected(field: str) -> None:
    payload = _gate_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="dependency|runtime|model|GPU|material|unsupported"):
        validate_vlm_package_dependency_gate_v1(payload)


@pytest.mark.parametrize("field", _RUNTIME_PROVIDER_FIELDS)
def test_provider_sdk_runtime_and_launch_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="dependency|runtime|model|GPU|material|unsupported"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _LOCATION_FIELDS)
def test_endpoint_download_clone_and_local_paths_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="dependency|runtime|model|GPU|material|unsupported"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _MODEL_ASSET_FIELDS)
def test_model_weights_binaries_and_tokenizers_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="dependency|runtime|model|GPU|material|unsupported"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _OUTPUT_FIELDS)
def test_provider_model_vlm_ocr_and_layout_outputs_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="dependency|runtime|model|GPU|material|unsupported"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _SECRET_FIELDS)
def test_metadata_rejects_secrets(field: str) -> None:
    payload = _plan_payload()
    payload["metadata"] = {field: "not_allowed"}

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"machine_evidence": {}}, {"run_manifest": {}}])
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _gate_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="material"):
        validate_vlm_package_dependency_gate_v1(payload)


@pytest.mark.parametrize("field", _RAW_MATERIAL_FIELDS)
def test_raw_body_payload_data_request_response_fields_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="dependency|runtime|model|GPU|material|unsupported"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


def test_boundary_set_rejects_duplicate_refs() -> None:
    for list_key, match in (
        ("dependency_review_plans", "dependency_review_plan_ref"),
        ("prerequisites", "dependency_prerequisite_ref"),
        ("dependency_gates", "dependency_gate_ref"),
    ):
        payload = _boundary_payload()
        items = cast("list[dict[str, object]]", payload[list_key])
        items.append(dict(items[0]))

        with pytest.raises(ValueError, match=match):
            validate_vlm_package_dependency_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_gate_dependency_review_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["dependency_gates"])
    gates[0]["dependency_review_plan_ref"] = "missing_dependency_review_plan_ref"

    with pytest.raises(ValueError, match="gate dependency_review_plan_ref"):
        validate_vlm_package_dependency_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_gate_prerequisite_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["dependency_gates"])
    gates[0]["prerequisite_refs"] = ["missing_dependency_prerequisite_ref"]

    with pytest.raises(ValueError, match="gate prerequisite_refs"):
        validate_vlm_package_dependency_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_prerequisite_dependency_review_plan_ref() -> None:
    payload = _boundary_payload()
    prerequisites = cast("list[dict[str, object]]", payload["prerequisites"])
    prerequisites[0]["dependency_review_plan_ref"] = "missing_dependency_review_plan_ref"

    with pytest.raises(ValueError, match="prerequisite dependency_review_plan_ref"):
        validate_vlm_package_dependency_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_plan_and_gate_lists() -> None:
    payload = _boundary_payload()
    payload["dependency_review_plans"] = []
    with pytest.raises(ValueError, match="dependency_review_plans"):
        validate_vlm_package_dependency_boundary_set_v1(payload)

    payload = _boundary_payload()
    payload["dependency_gates"] = []
    with pytest.raises(ValueError, match="dependency_gates"):
        validate_vlm_package_dependency_boundary_set_v1(payload)


def test_deepseek_references_are_dependency_review_candidate_refs_only() -> None:
    payload = _plan_payload()
    validated = validate_vlm_package_dependency_review_plan_ref_v1(payload)

    assert validated["candidate_kind"] == "document_vlm_candidate"
    assert validated["candidate_ref"] == "deepseek_ocr_2_dependency_review_candidate_ref"
    assert validated["dependency_install_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False


def test_deepseek_candidate_must_remain_document_vlm_scoped() -> None:
    payload = _plan_payload()
    payload["candidate_kind"] = "ocr_layout_candidate"

    with pytest.raises(ValueError, match="DeepSeek"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


def test_paddleocr_is_ocr_layout_dependency_review_only_not_vlm_provider_approval() -> None:
    payload = _plan_payload()
    payload["candidate_kind"] = "ocr_layout_candidate"
    payload["candidate_ref"] = "paddleocr_ocr_layout_dependency_review_candidate_ref"

    validated = validate_vlm_package_dependency_review_plan_ref_v1(payload)

    assert validated["candidate_kind"] == "ocr_layout_candidate"
    assert validated["dependency_install_allowed"] is False
    assert validated["provider_sdk_allowed"] is False

    payload = _plan_payload()
    payload["candidate_kind"] = "document_vlm_candidate"
    payload["candidate_ref"] = "paddleocr_vlm_provider_candidate_ref"
    with pytest.raises(ValueError, match="PaddleOCR"):
        validate_vlm_package_dependency_review_plan_ref_v1(payload)


def test_dependency_review_tests_do_not_import_runtime_provider_or_dependency_packages() -> None:
    for path in _TEST_PATHS:
        imports = _import_names(path)
        for imported in imports:
            for forbidden in _FORBIDDEN_TEST_IMPORTS:
                assert not _is_forbidden_import(imported, forbidden), (
                    f"{path} imports forbidden package {imported}"
                )
