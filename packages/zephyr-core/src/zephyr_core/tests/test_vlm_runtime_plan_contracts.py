from __future__ import annotations

import ast
import os
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_runtime_plan_contracts import (
    canonical_vlm_model_asset_plan_ref_json_v1,
    canonical_vlm_runtime_dependency_plan_ref_json_v1,
    canonical_vlm_runtime_environment_plan_ref_json_v1,
    canonical_vlm_runtime_package_plan_ref_json_v1,
    canonical_vlm_runtime_plan_boundary_set_json_v1,
    canonical_vlm_runtime_plan_ref_json_v1,
    canonical_vlm_runtime_readiness_gate_json_v1,
    sha256_vlm_model_asset_plan_ref_v1,
    sha256_vlm_runtime_dependency_plan_ref_v1,
    sha256_vlm_runtime_environment_plan_ref_v1,
    sha256_vlm_runtime_package_plan_ref_v1,
    sha256_vlm_runtime_plan_boundary_set_v1,
    sha256_vlm_runtime_plan_ref_v1,
    sha256_vlm_runtime_readiness_gate_v1,
    validate_vlm_model_asset_plan_ref_v1,
    validate_vlm_runtime_dependency_plan_ref_v1,
    validate_vlm_runtime_environment_plan_ref_v1,
    validate_vlm_runtime_package_plan_ref_v1,
    validate_vlm_runtime_plan_boundary_set_v1,
    validate_vlm_runtime_plan_ref_v1,
    validate_vlm_runtime_readiness_gate_v1,
)
from zephyr_core.contracts.v2.vlm_runtime_plan_fixtures import (
    valid_vlm_model_asset_plan_ref_fixture_v1,
    valid_vlm_remote_runtime_environment_plan_ref_fixture_v1,
    valid_vlm_runtime_dependency_plan_ref_fixture_v1,
    valid_vlm_runtime_environment_plan_ref_fixture_v1,
    valid_vlm_runtime_package_plan_ref_fixture_v1,
    valid_vlm_runtime_plan_boundary_set_fixture_v1,
    valid_vlm_runtime_plan_ref_fixture_v1,
    valid_vlm_runtime_readiness_gate_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_RUNTIME_PAYLOAD_FIELDS = [
    "package_source",
    "package_file",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
]
_MODEL_ASSET_FIELDS = [
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
]
_RUNTIME_CONFIG_FIELDS = [
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "weights_path",
    "launch_config",
    "runtime_object",
]
_OUTPUT_FIELDS = [
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
]
_PROMPT_EVAL_DOCUMENT_FIELDS = [
    "red_team_prompt",
    "attack_prompt",
    "eval_result_body",
    "eval_log",
    "document_text",
]
_FORBIDDEN_TEST_IMPORTS = {
    "it_stream",
    "uns_stream",
    "zephyr_ingest",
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
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_runtime_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_runtime_plan_fixtures.py",
)


def _runtime_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_runtime_plan_ref_fixture_v1())


def _package_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_runtime_package_plan_ref_fixture_v1())


def _dependency_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_runtime_dependency_plan_ref_fixture_v1())


def _model_asset_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_model_asset_plan_ref_fixture_v1())


def _environment_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_runtime_environment_plan_ref_fixture_v1())


def _remote_environment_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_remote_runtime_environment_plan_ref_fixture_v1())


def _readiness_gate_payload() -> dict[str, object]:
    return dict(valid_vlm_runtime_readiness_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast("dict[str, object]", deepcopy(valid_vlm_runtime_plan_boundary_set_fixture_v1()))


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


def test_valid_vlm_runtime_plan_fixtures_validate() -> None:
    assert validate_vlm_runtime_plan_ref_v1(_runtime_plan_payload())["runtime_plan_ref"]
    assert validate_vlm_runtime_package_plan_ref_v1(_package_plan_payload())["package_plan_ref"]
    assert validate_vlm_runtime_dependency_plan_ref_v1(_dependency_plan_payload())[
        "dependency_plan_ref"
    ]
    assert validate_vlm_model_asset_plan_ref_v1(_model_asset_plan_payload())["model_asset_plan_ref"]
    assert validate_vlm_runtime_environment_plan_ref_v1(_environment_plan_payload())[
        "environment_plan_ref"
    ]
    assert validate_vlm_runtime_environment_plan_ref_v1(_remote_environment_plan_payload())[
        "environment_plan_ref"
    ]
    assert validate_vlm_runtime_readiness_gate_v1(_readiness_gate_payload())["readiness_gate_ref"]
    assert validate_vlm_runtime_plan_boundary_set_v1(_boundary_payload())["runtime_plans"]


def test_package_plan_package_created_must_be_false() -> None:
    payload = _package_plan_payload()
    payload["package_created"] = True

    with pytest.raises(ValueError, match="package_created"):
        validate_vlm_runtime_package_plan_ref_v1(payload)


def test_dependency_plan_dependency_added_must_be_false() -> None:
    payload = _dependency_plan_payload()
    payload["dependency_added"] = True

    with pytest.raises(ValueError, match="dependency_added"):
        validate_vlm_runtime_dependency_plan_ref_v1(payload)


def test_dependency_plan_dependency_install_allowed_must_be_false() -> None:
    payload = _dependency_plan_payload()
    payload["dependency_install_allowed"] = True

    with pytest.raises(ValueError, match="dependency_install_allowed"):
        validate_vlm_runtime_dependency_plan_ref_v1(payload)


def test_model_asset_plan_model_asset_downloaded_must_be_false() -> None:
    payload = _model_asset_plan_payload()
    payload["model_asset_downloaded"] = True

    with pytest.raises(ValueError, match="model_asset_downloaded"):
        validate_vlm_model_asset_plan_ref_v1(payload)


def test_model_asset_plan_model_download_allowed_must_be_false() -> None:
    payload = _model_asset_plan_payload()
    payload["model_download_allowed"] = True

    with pytest.raises(ValueError, match="model_download_allowed"):
        validate_vlm_model_asset_plan_ref_v1(payload)


def test_environment_plan_gpu_runtime_enabled_must_be_false() -> None:
    payload = _environment_plan_payload()
    payload["gpu_runtime_enabled"] = True

    with pytest.raises(ValueError, match="gpu_runtime_enabled"):
        validate_vlm_runtime_environment_plan_ref_v1(payload)


def test_environment_plan_network_allowed_by_default_must_be_false() -> None:
    payload = _environment_plan_payload()
    payload["network_allowed_by_default"] = True

    with pytest.raises(ValueError, match="network_allowed_by_default"):
        validate_vlm_runtime_environment_plan_ref_v1(payload)


def test_remote_api_environment_requires_provider_gate_ref() -> None:
    payload = _remote_environment_plan_payload()
    del payload["provider_gate_ref"]

    with pytest.raises(ValueError, match="provider_gate_ref"):
        validate_vlm_runtime_environment_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "runtime_ready",
        "package_creation_allowed",
        "dependency_install_allowed",
        "model_download_allowed",
        "gpu_runtime_allowed",
        "provider_call_allowed",
        "eval_execution_allowed",
    ],
)
def test_readiness_gate_false_fields_must_be_false(field: str) -> None:
    payload = _readiness_gate_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_runtime_readiness_gate_v1(payload)


@pytest.mark.parametrize("decision_kind", ["ready", "approved", "executed", "production_ready"])
def test_readiness_gate_rejects_decision_kind_that_implies_readiness_approval_or_execution(
    decision_kind: str,
) -> None:
    payload = _readiness_gate_payload()
    payload["decision_kind"] = decision_kind

    with pytest.raises(ValueError, match="readiness|approval|execution|unsupported"):
        validate_vlm_runtime_readiness_gate_v1(payload)


@pytest.mark.parametrize("field", _RUNTIME_PAYLOAD_FIELDS)
def test_runtime_plan_rejects_package_source_dependency_spec_and_lockfile_fields(
    field: str,
) -> None:
    payload = _runtime_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_runtime_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _MODEL_ASSET_FIELDS)
def test_runtime_plan_rejects_model_asset_payload_fields(field: str) -> None:
    payload = _runtime_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_runtime_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _RUNTIME_CONFIG_FIELDS)
def test_runtime_plan_rejects_runtime_config_path_and_url_fields(field: str) -> None:
    payload = _runtime_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_runtime_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _OUTPUT_FIELDS)
def test_runtime_plan_rejects_provider_model_vlm_ocr_and_layout_outputs(field: str) -> None:
    payload = _runtime_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_runtime_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _PROMPT_EVAL_DOCUMENT_FIELDS)
def test_runtime_plan_rejects_raw_prompt_eval_output_and_document_text(field: str) -> None:
    payload = _runtime_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_runtime_plan_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _runtime_plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_runtime_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"embeddings": [1.0]}, {"vectors": [[1.0]]}, {"vector_db_call": "not allowed"}],
)
def test_metadata_rejects_embeddings_vectors_and_vector_db_call(
    metadata: dict[str, object],
) -> None:
    payload = _dependency_plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_runtime_dependency_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"run_manifest": {"ok": True}}, {"pipeline_result": {"ok": True}}],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _model_asset_plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_model_asset_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["payload", "data", "body", "request", "response", "model", "weights", "endpoint"],
)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _runtime_plan_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_runtime_plan_ref_v1(payload)


def test_sha256_helpers_are_deterministic() -> None:
    runtime_plan = _runtime_plan_payload()
    package_plan = _package_plan_payload()
    dependency_plan = _dependency_plan_payload()
    model_asset_plan = _model_asset_plan_payload()
    environment_plan = _environment_plan_payload()
    readiness_gate = _readiness_gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_runtime_plan_ref_json_v1(
        runtime_plan
    ) == canonical_vlm_runtime_plan_ref_json_v1(dict(reversed(list(runtime_plan.items()))))
    assert sha256_vlm_runtime_plan_ref_v1(runtime_plan) == sha256_vlm_runtime_plan_ref_v1(
        runtime_plan
    )
    assert sha256_vlm_runtime_package_plan_ref_v1(
        package_plan
    ) == sha256_vlm_runtime_package_plan_ref_v1(package_plan)
    assert sha256_vlm_runtime_dependency_plan_ref_v1(
        dependency_plan
    ) == sha256_vlm_runtime_dependency_plan_ref_v1(dependency_plan)
    assert sha256_vlm_model_asset_plan_ref_v1(
        model_asset_plan
    ) == sha256_vlm_model_asset_plan_ref_v1(model_asset_plan)
    assert sha256_vlm_runtime_environment_plan_ref_v1(
        environment_plan
    ) == sha256_vlm_runtime_environment_plan_ref_v1(environment_plan)
    assert sha256_vlm_runtime_readiness_gate_v1(
        readiness_gate
    ) == sha256_vlm_runtime_readiness_gate_v1(readiness_gate)
    assert sha256_vlm_runtime_plan_boundary_set_v1(
        boundary
    ) == sha256_vlm_runtime_plan_boundary_set_v1(boundary)
    assert canonical_vlm_runtime_package_plan_ref_json_v1(package_plan)
    assert canonical_vlm_runtime_dependency_plan_ref_json_v1(dependency_plan)
    assert canonical_vlm_model_asset_plan_ref_json_v1(model_asset_plan)
    assert canonical_vlm_runtime_environment_plan_ref_json_v1(environment_plan)
    assert canonical_vlm_runtime_readiness_gate_json_v1(readiness_gate)
    assert canonical_vlm_runtime_plan_boundary_set_json_v1(boundary)


def test_boundary_set_rejects_empty_runtime_plans() -> None:
    payload = _boundary_payload()
    payload["runtime_plans"] = []

    with pytest.raises(ValueError, match="runtime_plans"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_readiness_gates() -> None:
    payload = _boundary_payload()
    payload["readiness_gates"] = []

    with pytest.raises(ValueError, match="readiness_gates"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_runtime_plan_ref() -> None:
    payload = _boundary_payload()
    runtime_plans = cast("list[dict[str, object]]", payload["runtime_plans"])
    runtime_plans[1]["runtime_plan_ref"] = runtime_plans[0]["runtime_plan_ref"]

    with pytest.raises(ValueError, match="runtime_plan_ref"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_package_plan_ref() -> None:
    payload = _boundary_payload()
    package_plans = cast("list[dict[str, object]]", payload["package_plans"])
    package_plans[1]["package_plan_ref"] = package_plans[0]["package_plan_ref"]

    with pytest.raises(ValueError, match="package_plan_ref"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_dependency_plan_ref() -> None:
    payload = _boundary_payload()
    dependency_plans = cast("list[dict[str, object]]", payload["dependency_plans"])
    dependency_plans[1]["dependency_plan_ref"] = dependency_plans[0]["dependency_plan_ref"]

    with pytest.raises(ValueError, match="dependency_plan_ref"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_model_asset_plan_ref() -> None:
    payload = _boundary_payload()
    model_asset_plans = cast("list[dict[str, object]]", payload["model_asset_plans"])
    model_asset_plans[1]["model_asset_plan_ref"] = model_asset_plans[0]["model_asset_plan_ref"]

    with pytest.raises(ValueError, match="model_asset_plan_ref"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_environment_plan_ref() -> None:
    payload = _boundary_payload()
    environment_plans = cast("list[dict[str, object]]", payload["environment_plans"])
    environment_plans[1]["environment_plan_ref"] = environment_plans[0]["environment_plan_ref"]

    with pytest.raises(ValueError, match="environment_plan_ref"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_readiness_gate_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["readiness_gates"])
    gates.append(dict(gates[0]))

    with pytest.raises(ValueError, match="readiness_gate_ref"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("gate_field", "missing_ref"),
    [
        ("runtime_plan_ref", "vlm_runtime_plan_missing"),
        ("package_plan_ref", "vlm_package_plan_missing"),
        ("dependency_plan_ref", "vlm_dependency_plan_missing"),
        ("model_asset_plan_ref", "vlm_model_asset_plan_missing"),
        ("environment_plan_ref", "vlm_environment_plan_missing"),
    ],
)
def test_boundary_set_rejects_readiness_gate_missing_refs(
    gate_field: str, missing_ref: str
) -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["readiness_gates"])
    gates[0][gate_field] = missing_ref

    with pytest.raises(ValueError, match=gate_field):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_package_created_true() -> None:
    payload = _boundary_payload()
    package_plans = cast("list[dict[str, object]]", payload["package_plans"])
    package_plans[0]["package_created"] = True

    with pytest.raises(ValueError, match="package_created"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_dependency_added_true() -> None:
    payload = _boundary_payload()
    dependency_plans = cast("list[dict[str, object]]", payload["dependency_plans"])
    dependency_plans[0]["dependency_added"] = True

    with pytest.raises(ValueError, match="dependency_added"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_model_asset_downloaded_true() -> None:
    payload = _boundary_payload()
    model_asset_plans = cast("list[dict[str, object]]", payload["model_asset_plans"])
    model_asset_plans[0]["model_asset_downloaded"] = True

    with pytest.raises(ValueError, match="model_asset_downloaded"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_gpu_runtime_enabled_true() -> None:
    payload = _boundary_payload()
    environment_plans = cast("list[dict[str, object]]", payload["environment_plans"])
    environment_plans[0]["gpu_runtime_enabled"] = True

    with pytest.raises(ValueError, match="gpu_runtime_enabled"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_readiness_gate_boolean_true() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["readiness_gates"])
    gates[0]["provider_call_allowed"] = True

    with pytest.raises(ValueError, match="provider_call_allowed"):
        validate_vlm_runtime_plan_boundary_set_v1(payload)


def test_vlm_runtime_plan_tests_do_not_import_runtime_packages() -> None:
    findings: list[str] = []
    for path in _TEST_PATHS:
        for name in _import_names(path):
            for forbidden in _FORBIDDEN_TEST_IMPORTS:
                if _is_forbidden_import(name, forbidden):
                    findings.append(f"{path}: {name}")

    assert findings == []
