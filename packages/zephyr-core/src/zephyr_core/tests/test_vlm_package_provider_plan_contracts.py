from __future__ import annotations

import ast
import os
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_provider_plan_contracts import (
    canonical_vlm_package_provider_boundary_set_json_v1,
    canonical_vlm_package_provider_gate_json_v1,
    canonical_vlm_package_provider_plan_ref_json_v1,
    canonical_vlm_package_provider_prerequisite_ref_json_v1,
    sha256_vlm_package_provider_boundary_set_v1,
    sha256_vlm_package_provider_gate_v1,
    sha256_vlm_package_provider_plan_ref_v1,
    sha256_vlm_package_provider_prerequisite_ref_v1,
    validate_vlm_package_provider_boundary_set_v1,
    validate_vlm_package_provider_gate_v1,
    validate_vlm_package_provider_plan_ref_v1,
    validate_vlm_package_provider_prerequisite_ref_v1,
)
from zephyr_core.contracts.v2.vlm_package_provider_plan_fixtures import (
    valid_vlm_package_provider_boundary_set_fixture_v1,
    valid_vlm_package_provider_gate_fixture_v1,
    valid_vlm_package_provider_plan_ref_fixture_v1,
    valid_vlm_package_provider_prerequisite_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_FALSE_ONLY_FIELDS = [
    "provider_adapter_allowed",
    "provider_call_allowed",
    "local_model_connection_allowed",
    "remote_provider_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
]
_PROVIDER_BODY_FIELDS = ["provider_adapter_body", "provider_call_body"]
_OUTPUT_FIELDS = ["provider_response", "model_output", "vlm_output"]
_LOCATION_FIELDS = ["endpoint_url", "download_url", "clone_url", "local_path"]
_DEPENDENCY_FIELDS = ["dependency_spec", "root_pyproject_snippet", "uv_lock_entry"]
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
    "provider_plan_payload",
    "provider_call_payload",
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
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_provider_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_provider_plan_fixtures.py",
)


def _plan_payload() -> dict[str, object]:
    return dict(valid_vlm_package_provider_plan_ref_fixture_v1())


def _prerequisite_payload() -> dict[str, object]:
    return dict(valid_vlm_package_provider_prerequisite_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_vlm_package_provider_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast("dict[str, object]", deepcopy(valid_vlm_package_provider_boundary_set_fixture_v1()))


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


def test_valid_vlm_package_provider_plan_fixtures_validate() -> None:
    assert validate_vlm_package_provider_plan_ref_v1(_plan_payload())["provider_plan_ref"]
    assert validate_vlm_package_provider_prerequisite_ref_v1(_prerequisite_payload())[
        "provider_prerequisite_ref"
    ]
    assert validate_vlm_package_provider_gate_v1(_gate_payload())["provider_gate_ref"]
    assert validate_vlm_package_provider_boundary_set_v1(_boundary_payload())["provider_plans"]


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    plan = _plan_payload()
    prerequisite = _prerequisite_payload()
    gate = _gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_package_provider_plan_ref_json_v1(
        plan
    ) == canonical_vlm_package_provider_plan_ref_json_v1(dict(reversed(list(plan.items()))))
    assert canonical_vlm_package_provider_prerequisite_ref_json_v1(prerequisite)
    assert canonical_vlm_package_provider_gate_json_v1(gate)
    assert canonical_vlm_package_provider_boundary_set_json_v1(boundary)
    assert sha256_vlm_package_provider_plan_ref_v1(plan) == sha256_vlm_package_provider_plan_ref_v1(
        plan
    )
    assert sha256_vlm_package_provider_prerequisite_ref_v1(
        prerequisite
    ) == sha256_vlm_package_provider_prerequisite_ref_v1(prerequisite)
    assert sha256_vlm_package_provider_gate_v1(gate) == sha256_vlm_package_provider_gate_v1(gate)
    assert sha256_vlm_package_provider_boundary_set_v1(
        boundary
    ) == sha256_vlm_package_provider_boundary_set_v1(boundary)


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_provider_plan_false_only_gate_fields_reject_true(field: str) -> None:
    payload = _plan_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_provider_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _FALSE_ONLY_FIELDS)
def test_provider_gate_false_only_fields_reject_true(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_provider_gate_v1(payload)


def test_provider_prerequisite_satisfied_rejects_true() -> None:
    payload = _prerequisite_payload()
    payload["prerequisite_satisfied"] = True

    with pytest.raises(ValueError, match="prerequisite_satisfied"):
        validate_vlm_package_provider_prerequisite_ref_v1(payload)


@pytest.mark.parametrize("field", _PROVIDER_BODY_FIELDS)
def test_provider_adapter_and_call_bodies_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="provider|model|GPU|material|unsupported"):
        validate_vlm_package_provider_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _OUTPUT_FIELDS)
def test_provider_model_and_vlm_outputs_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="provider|model|GPU|material|unsupported"):
        validate_vlm_package_provider_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _LOCATION_FIELDS)
def test_endpoint_download_clone_and_local_paths_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="provider|model|GPU|material|unsupported"):
        validate_vlm_package_provider_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _DEPENDENCY_FIELDS)
def test_dependency_root_and_uv_payloads_are_rejected(field: str) -> None:
    payload = _gate_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="provider|model|GPU|material|unsupported"):
        validate_vlm_package_provider_gate_v1(payload)


@pytest.mark.parametrize("field", _SECRET_FIELDS)
def test_metadata_rejects_secrets(field: str) -> None:
    payload = _plan_payload()
    payload["metadata"] = {field: "not_allowed"}

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_package_provider_plan_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"machine_evidence": {}}, {"run_manifest": {}}])
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _gate_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="material"):
        validate_vlm_package_provider_gate_v1(payload)


@pytest.mark.parametrize("field", _RAW_MATERIAL_FIELDS)
def test_raw_body_payload_data_request_response_fields_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="provider|model|GPU|material|unsupported"):
        validate_vlm_package_provider_plan_ref_v1(payload)


def test_boundary_set_rejects_duplicate_refs() -> None:
    for list_key, match in (
        ("provider_plans", "provider_plan_ref"),
        ("prerequisites", "provider_prerequisite_ref"),
        ("provider_gates", "provider_gate_ref"),
    ):
        payload = _boundary_payload()
        items = cast("list[dict[str, object]]", payload[list_key])
        items.append(dict(items[0]))

        with pytest.raises(ValueError, match=match):
            validate_vlm_package_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_gate_provider_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["provider_gates"])
    gates[0]["provider_plan_ref"] = "missing_provider_plan_ref"

    with pytest.raises(ValueError, match="gate provider_plan_ref"):
        validate_vlm_package_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_gate_prerequisite_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["provider_gates"])
    gates[0]["prerequisite_refs"] = ["missing_provider_prerequisite_ref"]

    with pytest.raises(ValueError, match="gate prerequisite_refs"):
        validate_vlm_package_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_missing_prerequisite_provider_plan_ref() -> None:
    payload = _boundary_payload()
    prerequisites = cast("list[dict[str, object]]", payload["prerequisites"])
    prerequisites[0]["provider_plan_ref"] = "missing_provider_plan_ref"

    with pytest.raises(ValueError, match="prerequisite provider_plan_ref"):
        validate_vlm_package_provider_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_plan_and_gate_lists() -> None:
    payload = _boundary_payload()
    payload["provider_plans"] = []
    with pytest.raises(ValueError, match="provider_plans"):
        validate_vlm_package_provider_boundary_set_v1(payload)

    payload = _boundary_payload()
    payload["provider_gates"] = []
    with pytest.raises(ValueError, match="provider_gates"):
        validate_vlm_package_provider_boundary_set_v1(payload)


def test_deepseek_references_are_candidate_refs_only() -> None:
    payload = _plan_payload()
    validated = validate_vlm_package_provider_plan_ref_v1(payload)

    assert validated["provider_kind"] == "local_document_vlm_candidate"
    assert validated["candidate_kind"] == "deepseek_ocr_2_candidate"
    assert validated["candidate_ref"] == "deepseek_ocr_2_local_document_vlm_candidate_ref"
    assert validated["provider_adapter_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False


def test_deepseek_ocr_candidate_ref_is_allowed_without_dependency_or_runtime() -> None:
    payload = _plan_payload()
    payload["candidate_kind"] = "deepseek_ocr_candidate"
    payload["candidate_ref"] = "deepseek_ocr_local_document_vlm_candidate_ref"

    validated = validate_vlm_package_provider_plan_ref_v1(payload)

    assert validated["candidate_kind"] == "deepseek_ocr_candidate"
    assert validated["provider_call_allowed"] is False
    assert validated["dependency_install_allowed"] is False


def test_paddleocr_is_not_a_vlm_provider_candidate() -> None:
    payload = _plan_payload()
    payload["candidate_ref"] = "paddleocr_vlm_provider_candidate_ref"

    with pytest.raises(ValueError, match="PaddleOCR"):
        validate_vlm_package_provider_plan_ref_v1(payload)

    payload = _plan_payload()
    payload["candidate_kind"] = "paddleocr_candidate"
    with pytest.raises(ValueError, match="unsupported"):
        validate_vlm_package_provider_plan_ref_v1(payload)


def test_provider_plan_tests_do_not_import_runtime_provider_or_dependency_packages() -> None:
    for path in _TEST_PATHS:
        imports = _import_names(path)
        for imported in imports:
            for forbidden in _FORBIDDEN_TEST_IMPORTS:
                assert not _is_forbidden_import(imported, forbidden), (
                    f"{path} imports forbidden package {imported}"
                )
