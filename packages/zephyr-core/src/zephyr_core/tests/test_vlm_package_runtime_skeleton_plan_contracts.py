from __future__ import annotations

import ast
import os
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_runtime_skeleton_plan_contracts import (
    canonical_vlm_package_runtime_skeleton_boundary_set_json_v1,
    canonical_vlm_package_runtime_skeleton_gate_json_v1,
    canonical_vlm_package_runtime_skeleton_plan_ref_json_v1,
    canonical_vlm_package_runtime_skeleton_prerequisite_ref_json_v1,
    sha256_vlm_package_runtime_skeleton_boundary_set_v1,
    sha256_vlm_package_runtime_skeleton_gate_v1,
    sha256_vlm_package_runtime_skeleton_plan_ref_v1,
    sha256_vlm_package_runtime_skeleton_prerequisite_ref_v1,
    validate_vlm_package_runtime_skeleton_boundary_set_v1,
    validate_vlm_package_runtime_skeleton_gate_v1,
    validate_vlm_package_runtime_skeleton_plan_ref_v1,
    validate_vlm_package_runtime_skeleton_prerequisite_ref_v1,
)
from zephyr_core.contracts.v2.vlm_package_runtime_skeleton_plan_fixtures import (
    valid_vlm_package_runtime_skeleton_boundary_set_fixture_v1,
    valid_vlm_package_runtime_skeleton_gate_fixture_v1,
    valid_vlm_package_runtime_skeleton_plan_ref_fixture_v1,
    valid_vlm_package_runtime_skeleton_prerequisite_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_PLAN_FALSE_ONLY_FIELDS = [
    "runtime_module_created",
    "runtime_api_allowed",
    "runtime_behavior_allowed",
    "worker_module_allowed",
    "provider_adapter_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
]
_GATE_FALSE_ONLY_FIELDS = [
    "runtime_skeleton_allowed",
    "runtime_api_allowed",
    "runtime_behavior_allowed",
    "worker_module_allowed",
    "provider_adapter_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
]
_RUNTIME_WORKER_BODY_FIELDS = [
    "runtime_body",
    "runtime_api_body",
    "worker_body",
    "worker_api_body",
]
_PROVIDER_MODEL_GPU_BODY_FIELDS = [
    "provider_adapter_body",
    "model_body",
    "model_api_body",
    "gpu_body",
    "gpu_api_body",
]
_SOURCE_FIELDS = ["module_source", "package_source"]
_IMPORT_FIELDS = ["import_statement", "runtime_import"]
_DEPENDENCY_FIELDS = ["dependency_spec", "dependency_group_payload"]
_ROOT_WIRING_FIELDS = ["root_pyproject_snippet", "uv_lock_entry", "tool_uv_sources_payload"]
_RUNTIME_CONFIG_FIELDS = ["runtime_config", "launch_config"]
_LOCATION_FIELDS = ["endpoint_url", "download_url", "clone_url", "local_path"]
_MODEL_ASSET_FIELDS = [
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
]
_OUTPUT_FIELDS = ["provider_response", "model_output", "vlm_output", "ocr_output", "layout_output"]
_EVAL_PROMPT_DOCUMENT_FIELDS = [
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
]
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
    "runtime_skeleton_payload",
    "worker_payload",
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
    "test_vlm_package_runtime_skeleton_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_runtime_skeleton_plan_fixtures.py",
)


def _plan_payload() -> dict[str, object]:
    return dict(valid_vlm_package_runtime_skeleton_plan_ref_fixture_v1())


def _prerequisite_payload() -> dict[str, object]:
    return dict(valid_vlm_package_runtime_skeleton_prerequisite_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_vlm_package_runtime_skeleton_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast(
        "dict[str, object]",
        deepcopy(valid_vlm_package_runtime_skeleton_boundary_set_fixture_v1()),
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


def test_valid_vlm_package_runtime_skeleton_plan_fixtures_validate() -> None:
    assert validate_vlm_package_runtime_skeleton_plan_ref_v1(_plan_payload())[
        "runtime_skeleton_plan_ref"
    ]
    assert validate_vlm_package_runtime_skeleton_prerequisite_ref_v1(_prerequisite_payload())[
        "runtime_prerequisite_ref"
    ]
    assert validate_vlm_package_runtime_skeleton_gate_v1(_gate_payload())[
        "runtime_skeleton_gate_ref"
    ]
    assert validate_vlm_package_runtime_skeleton_boundary_set_v1(_boundary_payload())[
        "runtime_skeleton_plans"
    ]


@pytest.mark.parametrize("field", _PLAN_FALSE_ONLY_FIELDS)
def test_runtime_skeleton_plan_false_fields_must_be_false(field: str) -> None:
    payload = _plan_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


def test_runtime_skeleton_prerequisite_satisfied_must_be_false() -> None:
    payload = _prerequisite_payload()
    payload["prerequisite_satisfied"] = True

    with pytest.raises(ValueError, match="prerequisite_satisfied"):
        validate_vlm_package_runtime_skeleton_prerequisite_ref_v1(payload)


@pytest.mark.parametrize("field", _GATE_FALSE_ONLY_FIELDS)
def test_runtime_skeleton_gate_false_fields_must_be_false(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_runtime_skeleton_gate_v1(payload)


@pytest.mark.parametrize(
    "decision_kind",
    [
        "created",
        "approved",
        "ready",
        "enabled",
        "allowed",
        "connected",
        "downloaded",
        "safe",
        "production_ready",
        "runtime_ready",
        "model_ready",
        "gpu_ready",
    ],
)
def test_runtime_skeleton_gate_rejects_decision_kind_that_implies_positive_state(
    decision_kind: str,
) -> None:
    payload = _gate_payload()
    payload["decision_kind"] = decision_kind

    with pytest.raises(ValueError, match="runtime|model|GPU|provider|unsupported"):
        validate_vlm_package_runtime_skeleton_gate_v1(payload)


@pytest.mark.parametrize("field", _RUNTIME_WORKER_BODY_FIELDS)
def test_runtime_and_worker_bodies_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _PROVIDER_MODEL_GPU_BODY_FIELDS)
def test_provider_model_and_gpu_bodies_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _SOURCE_FIELDS)
def test_module_and_package_source_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _IMPORT_FIELDS)
def test_import_statements_and_runtime_import_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _DEPENDENCY_FIELDS)
def test_dependency_specs_and_dependency_group_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _ROOT_WIRING_FIELDS)
def test_root_pyproject_uv_lock_and_tool_uv_sources_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _RUNTIME_CONFIG_FIELDS)
def test_runtime_config_and_launch_config_are_rejected(field: str) -> None:
    payload = _gate_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_gate_v1(payload)


@pytest.mark.parametrize("field", _LOCATION_FIELDS)
def test_endpoint_download_clone_and_local_path_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _MODEL_ASSET_FIELDS)
def test_model_asset_payload_fields_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _OUTPUT_FIELDS)
def test_provider_model_vlm_ocr_and_layout_outputs_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _EVAL_PROMPT_DOCUMENT_FIELDS)
def test_eval_prompt_and_document_text_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"embeddings": [1.0]}, {"vectors": [[1.0]]}, {"vector_db_call": "not allowed"}],
)
def test_metadata_rejects_embeddings_vectors_and_vector_db_call(
    metadata: dict[str, object],
) -> None:
    payload = _prerequisite_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/model/GPU/material"):
        validate_vlm_package_runtime_skeleton_prerequisite_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"run_manifest": {"ok": True}}, {"pipeline_result": {}}])
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _gate_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/model/GPU/material"):
        validate_vlm_package_runtime_skeleton_gate_v1(payload)


@pytest.mark.parametrize("field", _RAW_MATERIAL_FIELDS)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime|model|GPU|material|unsupported"):
        validate_vlm_package_runtime_skeleton_plan_ref_v1(payload)


def test_sha256_helpers_are_deterministic() -> None:
    plan = _plan_payload()
    prerequisite = _prerequisite_payload()
    gate = _gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_package_runtime_skeleton_plan_ref_json_v1(
        plan
    ) == canonical_vlm_package_runtime_skeleton_plan_ref_json_v1(dict(reversed(list(plan.items()))))
    assert sha256_vlm_package_runtime_skeleton_plan_ref_v1(
        plan
    ) == sha256_vlm_package_runtime_skeleton_plan_ref_v1(plan)
    assert sha256_vlm_package_runtime_skeleton_prerequisite_ref_v1(
        prerequisite
    ) == sha256_vlm_package_runtime_skeleton_prerequisite_ref_v1(prerequisite)
    assert sha256_vlm_package_runtime_skeleton_gate_v1(
        gate
    ) == sha256_vlm_package_runtime_skeleton_gate_v1(gate)
    assert sha256_vlm_package_runtime_skeleton_boundary_set_v1(
        boundary
    ) == sha256_vlm_package_runtime_skeleton_boundary_set_v1(boundary)
    assert canonical_vlm_package_runtime_skeleton_prerequisite_ref_json_v1(prerequisite)
    assert canonical_vlm_package_runtime_skeleton_gate_json_v1(gate)
    assert canonical_vlm_package_runtime_skeleton_boundary_set_json_v1(boundary)


def test_boundary_set_rejects_empty_runtime_skeleton_plans() -> None:
    payload = _boundary_payload()
    payload["runtime_skeleton_plans"] = []

    with pytest.raises(ValueError, match="runtime_skeleton_plans"):
        validate_vlm_package_runtime_skeleton_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_runtime_skeleton_gates() -> None:
    payload = _boundary_payload()
    payload["runtime_skeleton_gates"] = []

    with pytest.raises(ValueError, match="runtime_skeleton_gates"):
        validate_vlm_package_runtime_skeleton_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("list_key", "match"),
    [
        ("runtime_skeleton_plans", "runtime_skeleton_plan_ref"),
        ("prerequisites", "runtime_prerequisite_ref"),
        ("runtime_skeleton_gates", "runtime_skeleton_gate_ref"),
    ],
)
def test_boundary_set_rejects_duplicate_refs(list_key: str, match: str) -> None:
    payload = _boundary_payload()
    items = cast("list[dict[str, object]]", payload[list_key])
    items.append(dict(items[0]))

    with pytest.raises(ValueError, match=match):
        validate_vlm_package_runtime_skeleton_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_runtime_skeleton_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["runtime_skeleton_gates"])
    gates[0]["runtime_skeleton_plan_ref"] = "vlm_package_runtime_skeleton_plan_missing"

    with pytest.raises(ValueError, match="gate runtime_skeleton_plan_ref"):
        validate_vlm_package_runtime_skeleton_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_prerequisite_refs() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["runtime_skeleton_gates"])
    gates[0]["prerequisite_refs"] = ["vlm_package_runtime_skeleton_prereq_missing"]

    with pytest.raises(ValueError, match="gate prerequisite_refs"):
        validate_vlm_package_runtime_skeleton_boundary_set_v1(payload)


def test_boundary_set_rejects_prerequisite_missing_runtime_skeleton_plan_ref() -> None:
    payload = _boundary_payload()
    prerequisites = cast("list[dict[str, object]]", payload["prerequisites"])
    prerequisites[0]["runtime_skeleton_plan_ref"] = "vlm_package_runtime_skeleton_plan_missing"

    with pytest.raises(ValueError, match="prerequisite runtime_skeleton_plan_ref"):
        validate_vlm_package_runtime_skeleton_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("list_key", "field", "match"),
    [
        ("runtime_skeleton_plans", "runtime_module_created", "runtime_module_created"),
        ("runtime_skeleton_plans", "runtime_api_allowed", "runtime_api_allowed"),
        ("runtime_skeleton_plans", "runtime_behavior_allowed", "runtime_behavior_allowed"),
        ("runtime_skeleton_plans", "worker_module_allowed", "worker_module_allowed"),
        ("runtime_skeleton_plans", "provider_adapter_allowed", "provider_adapter_allowed"),
        ("runtime_skeleton_plans", "model_connection_allowed", "model_connection_allowed"),
        ("runtime_skeleton_plans", "model_download_allowed", "model_download_allowed"),
        ("runtime_skeleton_plans", "gpu_runtime_allowed", "gpu_runtime_allowed"),
        ("prerequisites", "prerequisite_satisfied", "prerequisite_satisfied"),
        ("runtime_skeleton_gates", "runtime_skeleton_allowed", "runtime_skeleton_allowed"),
        ("runtime_skeleton_gates", "runtime_api_allowed", "runtime_api_allowed"),
        ("runtime_skeleton_gates", "runtime_behavior_allowed", "runtime_behavior_allowed"),
        ("runtime_skeleton_gates", "worker_module_allowed", "worker_module_allowed"),
        ("runtime_skeleton_gates", "provider_adapter_allowed", "provider_adapter_allowed"),
        ("runtime_skeleton_gates", "dependency_install_allowed", "dependency_install_allowed"),
        ("runtime_skeleton_gates", "provider_call_allowed", "provider_call_allowed"),
        ("runtime_skeleton_gates", "model_connection_allowed", "model_connection_allowed"),
        ("runtime_skeleton_gates", "model_download_allowed", "model_download_allowed"),
        ("runtime_skeleton_gates", "gpu_runtime_allowed", "gpu_runtime_allowed"),
    ],
)
def test_boundary_set_rejects_any_false_gated_field_true(
    list_key: str, field: str, match: str
) -> None:
    payload = _boundary_payload()
    items = cast("list[dict[str, object]]", payload[list_key])
    items[0][field] = True

    with pytest.raises(ValueError, match=match):
        validate_vlm_package_runtime_skeleton_boundary_set_v1(payload)


def test_runtime_skeleton_plan_tests_do_not_import_runtime_or_provider_packages() -> None:
    for path in _TEST_PATHS:
        imports = _import_names(path)
        for imported in imports:
            for forbidden in _FORBIDDEN_TEST_IMPORTS:
                assert not _is_forbidden_import(imported, forbidden), (
                    f"{path} imports forbidden package {imported}"
                )
