from __future__ import annotations

import ast
import os
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_import_exposure_plan_contracts import (
    canonical_vlm_package_import_exposure_boundary_set_json_v1,
    canonical_vlm_package_import_exposure_gate_json_v1,
    canonical_vlm_package_import_exposure_plan_ref_json_v1,
    canonical_vlm_package_import_exposure_prerequisite_ref_json_v1,
    sha256_vlm_package_import_exposure_boundary_set_v1,
    sha256_vlm_package_import_exposure_gate_v1,
    sha256_vlm_package_import_exposure_plan_ref_v1,
    sha256_vlm_package_import_exposure_prerequisite_ref_v1,
    validate_vlm_package_import_exposure_boundary_set_v1,
    validate_vlm_package_import_exposure_gate_v1,
    validate_vlm_package_import_exposure_plan_ref_v1,
    validate_vlm_package_import_exposure_prerequisite_ref_v1,
)
from zephyr_core.contracts.v2.vlm_package_import_exposure_plan_fixtures import (
    valid_vlm_package_import_exposure_boundary_set_fixture_v1,
    valid_vlm_package_import_exposure_gate_fixture_v1,
    valid_vlm_package_import_exposure_plan_ref_fixture_v1,
    valid_vlm_package_import_exposure_prerequisite_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_IMPORT_FIELDS = ["import_statement", "runtime_import"]
_SOURCE_FIELDS = ["module_source", "package_source"]
_API_BODY_FIELDS = ["package_api_body", "runtime_api_body", "provider_adapter_body"]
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
    "import_payload",
    "exposure_payload",
]
_GATE_FALSE_ONLY_FIELDS = [
    "import_exposure_allowed",
    "runtime_import_allowed",
    "package_api_exposed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
    "provider_call_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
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
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_plan_fixtures.py",
)


def _plan_payload() -> dict[str, object]:
    return dict(valid_vlm_package_import_exposure_plan_ref_fixture_v1())


def _prerequisite_payload() -> dict[str, object]:
    return dict(valid_vlm_package_import_exposure_prerequisite_ref_fixture_v1())


def _gate_payload() -> dict[str, object]:
    return dict(valid_vlm_package_import_exposure_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast(
        "dict[str, object]", deepcopy(valid_vlm_package_import_exposure_boundary_set_fixture_v1())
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


def test_valid_vlm_package_import_exposure_plan_fixtures_validate() -> None:
    assert validate_vlm_package_import_exposure_plan_ref_v1(_plan_payload())[
        "import_exposure_plan_ref"
    ]
    assert validate_vlm_package_import_exposure_prerequisite_ref_v1(_prerequisite_payload())[
        "prerequisite_ref"
    ]
    assert validate_vlm_package_import_exposure_gate_v1(_gate_payload())["import_exposure_gate_ref"]
    assert validate_vlm_package_import_exposure_boundary_set_v1(_boundary_payload())[
        "import_exposure_plans"
    ]


def test_import_exposure_approved_must_be_false() -> None:
    payload = _plan_payload()
    payload["import_exposure_approved"] = True

    with pytest.raises(ValueError, match="import_exposure_approved"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


def test_runtime_import_allowed_must_be_false() -> None:
    payload = _plan_payload()
    payload["runtime_import_allowed"] = True

    with pytest.raises(ValueError, match="runtime_import_allowed"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


def test_package_api_exposed_must_be_false() -> None:
    payload = _plan_payload()
    payload["package_api_exposed"] = True

    with pytest.raises(ValueError, match="package_api_exposed"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


def test_prerequisite_satisfied_must_be_false() -> None:
    payload = _prerequisite_payload()
    payload["prerequisite_satisfied"] = True

    with pytest.raises(ValueError, match="prerequisite_satisfied"):
        validate_vlm_package_import_exposure_prerequisite_ref_v1(payload)


@pytest.mark.parametrize("field", _GATE_FALSE_ONLY_FIELDS)
def test_import_exposure_gate_false_fields_must_be_false(field: str) -> None:
    payload = _gate_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_import_exposure_gate_v1(payload)


@pytest.mark.parametrize(
    "decision_kind",
    [
        "exposed",
        "approved",
        "ready",
        "enabled",
        "allowed",
        "safe",
        "production_ready",
        "runtime_ready",
        "import_allowed",
    ],
)
def test_import_exposure_gate_rejects_decision_kind_that_implies_positive_state(
    decision_kind: str,
) -> None:
    payload = _gate_payload()
    payload["decision_kind"] = decision_kind

    with pytest.raises(ValueError, match="import exposure|approval|readiness|unsupported"):
        validate_vlm_package_import_exposure_gate_v1(payload)


@pytest.mark.parametrize("field", _IMPORT_FIELDS)
def test_import_statements_and_runtime_import_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _SOURCE_FIELDS)
def test_module_and_package_source_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _API_BODY_FIELDS)
def test_package_runtime_and_provider_api_bodies_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _DEPENDENCY_FIELDS)
def test_dependency_specs_and_dependency_group_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _ROOT_WIRING_FIELDS)
def test_root_pyproject_uv_lock_and_tool_uv_sources_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _RUNTIME_CONFIG_FIELDS)
def test_runtime_config_and_launch_config_are_rejected(field: str) -> None:
    payload = _gate_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_gate_v1(payload)


@pytest.mark.parametrize("field", _LOCATION_FIELDS)
def test_endpoint_download_clone_and_local_path_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _MODEL_ASSET_FIELDS)
def test_model_asset_payload_fields_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _OUTPUT_FIELDS)
def test_provider_model_vlm_ocr_and_layout_outputs_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _EVAL_PROMPT_DOCUMENT_FIELDS)
def test_eval_prompt_and_document_text_payloads_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"embeddings": [1.0]}, {"vectors": [[1.0]]}, {"vector_db_call": "not allowed"}],
)
def test_metadata_rejects_embeddings_vectors_and_vector_db_call(
    metadata: dict[str, object],
) -> None:
    payload = _prerequisite_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_package_import_exposure_prerequisite_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"run_manifest": {"ok": True}}, {"pipeline_result": {"ok": True}}],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _gate_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_package_import_exposure_gate_v1(payload)


@pytest.mark.parametrize("field", _RAW_MATERIAL_FIELDS)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _plan_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


def test_sha256_helpers_are_deterministic() -> None:
    plan = _plan_payload()
    prerequisite = _prerequisite_payload()
    gate = _gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_package_import_exposure_plan_ref_json_v1(
        plan
    ) == canonical_vlm_package_import_exposure_plan_ref_json_v1(dict(reversed(list(plan.items()))))
    assert sha256_vlm_package_import_exposure_plan_ref_v1(
        plan
    ) == sha256_vlm_package_import_exposure_plan_ref_v1(plan)
    assert sha256_vlm_package_import_exposure_prerequisite_ref_v1(
        prerequisite
    ) == sha256_vlm_package_import_exposure_prerequisite_ref_v1(prerequisite)
    assert sha256_vlm_package_import_exposure_gate_v1(
        gate
    ) == sha256_vlm_package_import_exposure_gate_v1(gate)
    assert sha256_vlm_package_import_exposure_boundary_set_v1(
        boundary
    ) == sha256_vlm_package_import_exposure_boundary_set_v1(boundary)
    assert canonical_vlm_package_import_exposure_prerequisite_ref_json_v1(prerequisite)
    assert canonical_vlm_package_import_exposure_gate_json_v1(gate)
    assert canonical_vlm_package_import_exposure_boundary_set_json_v1(boundary)


def test_boundary_set_rejects_empty_import_exposure_plans() -> None:
    payload = _boundary_payload()
    payload["import_exposure_plans"] = []

    with pytest.raises(ValueError, match="import_exposure_plans"):
        validate_vlm_package_import_exposure_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_import_exposure_gates() -> None:
    payload = _boundary_payload()
    payload["import_exposure_gates"] = []

    with pytest.raises(ValueError, match="import_exposure_gates"):
        validate_vlm_package_import_exposure_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("list_key", "ref_key", "match"),
    [
        ("import_exposure_plans", "import_exposure_plan_ref", "import_exposure_plan_ref"),
        ("prerequisites", "prerequisite_ref", "prerequisite_ref"),
        ("import_exposure_gates", "import_exposure_gate_ref", "import_exposure_gate_ref"),
    ],
)
def test_boundary_set_rejects_duplicate_refs(list_key: str, ref_key: str, match: str) -> None:
    payload = _boundary_payload()
    items = cast("list[dict[str, object]]", payload[list_key])
    items.append(dict(items[0]))

    with pytest.raises(ValueError, match=match):
        validate_vlm_package_import_exposure_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_import_exposure_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["import_exposure_gates"])
    gates[0]["import_exposure_plan_ref"] = "vlm_import_exposure_plan_missing"

    with pytest.raises(ValueError, match="gate import_exposure_plan_ref"):
        validate_vlm_package_import_exposure_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_prerequisite_refs() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["import_exposure_gates"])
    gates[0]["prerequisite_refs"] = ["vlm_import_exposure_prerequisite_missing"]

    with pytest.raises(ValueError, match="gate prerequisite_refs"):
        validate_vlm_package_import_exposure_boundary_set_v1(payload)


def test_boundary_set_rejects_prerequisite_missing_import_exposure_plan_ref() -> None:
    payload = _boundary_payload()
    prerequisites = cast("list[dict[str, object]]", payload["prerequisites"])
    prerequisites[0]["import_exposure_plan_ref"] = "vlm_import_exposure_plan_missing"

    with pytest.raises(ValueError, match="prerequisite import_exposure_plan_ref"):
        validate_vlm_package_import_exposure_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("list_key", "field", "match"),
    [
        ("import_exposure_plans", "import_exposure_approved", "import_exposure_approved"),
        ("import_exposure_plans", "runtime_import_allowed", "runtime_import_allowed"),
        ("import_exposure_plans", "package_api_exposed", "package_api_exposed"),
        ("prerequisites", "prerequisite_satisfied", "prerequisite_satisfied"),
        ("import_exposure_gates", "import_exposure_allowed", "import_exposure_allowed"),
        ("import_exposure_gates", "runtime_import_allowed", "runtime_import_allowed"),
        ("import_exposure_gates", "package_api_exposed", "package_api_exposed"),
        ("import_exposure_gates", "dependency_install_allowed", "dependency_install_allowed"),
        ("import_exposure_gates", "runtime_behavior_allowed", "runtime_behavior_allowed"),
        ("import_exposure_gates", "provider_call_allowed", "provider_call_allowed"),
        ("import_exposure_gates", "model_download_allowed", "model_download_allowed"),
        ("import_exposure_gates", "gpu_runtime_allowed", "gpu_runtime_allowed"),
    ],
)
def test_boundary_set_rejects_any_false_gated_field_true(
    list_key: str, field: str, match: str
) -> None:
    payload = _boundary_payload()
    items = cast("list[dict[str, object]]", payload[list_key])
    items[0][field] = True

    with pytest.raises(ValueError, match=match):
        validate_vlm_package_import_exposure_boundary_set_v1(payload)


def test_import_exposure_plan_tests_do_not_import_runtime_or_provider_packages() -> None:
    for path in _TEST_PATHS:
        imports = _import_names(path)
        for imported in imports:
            for forbidden in _FORBIDDEN_TEST_IMPORTS:
                assert not _is_forbidden_import(imported, forbidden), (
                    f"{path} imports forbidden package {imported}"
                )
