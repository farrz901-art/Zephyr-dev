from __future__ import annotations

import ast
import os
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_plan_contracts import (
    canonical_vlm_package_dependency_boundary_ref_json_v1,
    canonical_vlm_package_entrypoint_plan_ref_json_v1,
    canonical_vlm_package_implementation_gate_json_v1,
    canonical_vlm_package_import_policy_ref_json_v1,
    canonical_vlm_package_module_plan_ref_json_v1,
    canonical_vlm_package_ownership_plan_ref_json_v1,
    canonical_vlm_package_plan_boundary_set_json_v1,
    sha256_vlm_package_dependency_boundary_ref_v1,
    sha256_vlm_package_entrypoint_plan_ref_v1,
    sha256_vlm_package_implementation_gate_v1,
    sha256_vlm_package_import_policy_ref_v1,
    sha256_vlm_package_module_plan_ref_v1,
    sha256_vlm_package_ownership_plan_ref_v1,
    sha256_vlm_package_plan_boundary_set_v1,
    validate_vlm_package_dependency_boundary_ref_v1,
    validate_vlm_package_entrypoint_plan_ref_v1,
    validate_vlm_package_implementation_gate_v1,
    validate_vlm_package_import_policy_ref_v1,
    validate_vlm_package_module_plan_ref_v1,
    validate_vlm_package_ownership_plan_ref_v1,
    validate_vlm_package_plan_boundary_set_v1,
)
from zephyr_core.contracts.v2.vlm_package_plan_fixtures import (
    valid_vlm_package_dependency_boundary_ref_fixture_v1,
    valid_vlm_package_entrypoint_plan_ref_fixture_v1,
    valid_vlm_package_implementation_gate_fixture_v1,
    valid_vlm_package_import_policy_ref_fixture_v1,
    valid_vlm_package_module_plan_ref_fixture_v1,
    valid_vlm_package_ownership_plan_ref_fixture_v1,
    valid_vlm_package_plan_boundary_set_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_PACKAGE_MATERIAL_FIELDS = ["package_source", "package_file", "package_path"]
_MODULE_MATERIAL_FIELDS = ["module_source", "module_file", "module_path"]
_IMPORT_PAYLOAD_FIELDS = [
    "import_statement",
    "provider_sdk_import",
    "model_runtime_import",
    "gpu_runtime_import",
]
_DEPENDENCY_PAYLOAD_FIELDS = [
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
]
_ENTRYPOINT_RUNTIME_FIELDS = ["runtime_config", "launch_config", "endpoint_url", "local_path"]
_MODEL_ASSET_FIELDS = [
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
]
_OUTPUT_FIELDS = ["provider_response", "model_output", "vlm_output", "ocr_output", "layout_output"]
_PROMPT_EVAL_DOCUMENT_FIELDS = [
    "red_team_prompt",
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
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_plan_fixtures.py",
)


def _ownership_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_package_ownership_plan_ref_fixture_v1())


def _module_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_package_module_plan_ref_fixture_v1())


def _import_policy_payload() -> dict[str, object]:
    return dict(valid_vlm_package_import_policy_ref_fixture_v1())


def _dependency_boundary_payload() -> dict[str, object]:
    return dict(valid_vlm_package_dependency_boundary_ref_fixture_v1())


def _entrypoint_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_package_entrypoint_plan_ref_fixture_v1())


def _implementation_gate_payload() -> dict[str, object]:
    return dict(valid_vlm_package_implementation_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast("dict[str, object]", deepcopy(valid_vlm_package_plan_boundary_set_fixture_v1()))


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


def test_valid_vlm_package_plan_fixtures_validate() -> None:
    assert validate_vlm_package_ownership_plan_ref_v1(_ownership_plan_payload())["package_plan_ref"]
    assert validate_vlm_package_module_plan_ref_v1(_module_plan_payload())["module_plan_ref"]
    assert validate_vlm_package_import_policy_ref_v1(_import_policy_payload())["import_policy_ref"]
    assert validate_vlm_package_dependency_boundary_ref_v1(_dependency_boundary_payload())[
        "dependency_boundary_ref"
    ]
    assert validate_vlm_package_entrypoint_plan_ref_v1(_entrypoint_plan_payload())[
        "entrypoint_plan_ref"
    ]
    assert validate_vlm_package_implementation_gate_v1(_implementation_gate_payload())[
        "implementation_gate_ref"
    ]
    assert validate_vlm_package_plan_boundary_set_v1(_boundary_payload())["package_plans"]


def test_package_plan_package_created_must_be_false() -> None:
    payload = _ownership_plan_payload()
    payload["package_created"] = True

    with pytest.raises(ValueError, match="package_created"):
        validate_vlm_package_ownership_plan_ref_v1(payload)


def test_module_plan_module_created_must_be_false() -> None:
    payload = _module_plan_payload()
    payload["module_created"] = True

    with pytest.raises(ValueError, match="module_created"):
        validate_vlm_package_module_plan_ref_v1(payload)


def test_import_policy_import_policy_approved_must_be_false() -> None:
    payload = _import_policy_payload()
    payload["import_policy_approved"] = True

    with pytest.raises(ValueError, match="import_policy_approved"):
        validate_vlm_package_import_policy_ref_v1(payload)


def test_dependency_boundary_dependency_added_must_be_false() -> None:
    payload = _dependency_boundary_payload()
    payload["dependency_added"] = True

    with pytest.raises(ValueError, match="dependency_added"):
        validate_vlm_package_dependency_boundary_ref_v1(payload)


def test_dependency_boundary_dependency_install_allowed_must_be_false() -> None:
    payload = _dependency_boundary_payload()
    payload["dependency_install_allowed"] = True

    with pytest.raises(ValueError, match="dependency_install_allowed"):
        validate_vlm_package_dependency_boundary_ref_v1(payload)


def test_entrypoint_plan_entrypoint_created_must_be_false() -> None:
    payload = _entrypoint_plan_payload()
    payload["entrypoint_created"] = True

    with pytest.raises(ValueError, match="entrypoint_created"):
        validate_vlm_package_entrypoint_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "package_creation_allowed",
        "module_creation_allowed",
        "dependency_install_allowed",
        "runtime_implementation_allowed",
        "worker_implementation_allowed",
        "provider_sdk_import_allowed",
        "model_download_allowed",
    ],
)
def test_implementation_gate_false_fields_must_be_false(field: str) -> None:
    payload = _implementation_gate_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_implementation_gate_v1(payload)


@pytest.mark.parametrize("decision_kind", ["ready", "approved", "executed", "production_ready"])
def test_implementation_gate_rejects_decision_kind_that_implies_readiness_approval_or_execution(
    decision_kind: str,
) -> None:
    payload = _implementation_gate_payload()
    payload["decision_kind"] = decision_kind

    with pytest.raises(ValueError, match="readiness|approval|execution|unsupported"):
        validate_vlm_package_implementation_gate_v1(payload)


@pytest.mark.parametrize("field", _PACKAGE_MATERIAL_FIELDS)
def test_package_plan_rejects_package_source_package_file_and_package_path(field: str) -> None:
    payload = _ownership_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_ownership_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _MODULE_MATERIAL_FIELDS)
def test_module_plan_rejects_module_source_module_file_and_module_path(field: str) -> None:
    payload = _module_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_module_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _IMPORT_PAYLOAD_FIELDS)
def test_import_policy_rejects_import_statement_and_runtime_import_payloads(field: str) -> None:
    payload = _import_policy_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_policy_ref_v1(payload)


@pytest.mark.parametrize("field", _DEPENDENCY_PAYLOAD_FIELDS)
def test_dependency_boundary_rejects_dependency_specs_and_lockfile_entries(field: str) -> None:
    payload = _dependency_boundary_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_dependency_boundary_ref_v1(payload)


@pytest.mark.parametrize("field", _ENTRYPOINT_RUNTIME_FIELDS)
def test_entrypoint_plan_rejects_runtime_config_launch_config_endpoint_and_path(
    field: str,
) -> None:
    payload = _entrypoint_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_entrypoint_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _MODEL_ASSET_FIELDS)
def test_package_plan_rejects_model_asset_payload_fields(field: str) -> None:
    payload = _ownership_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_ownership_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _OUTPUT_FIELDS)
def test_package_plan_rejects_provider_model_vlm_ocr_and_layout_outputs(field: str) -> None:
    payload = _ownership_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_ownership_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _PROMPT_EVAL_DOCUMENT_FIELDS)
def test_package_plan_rejects_raw_prompt_eval_output_and_document_text(field: str) -> None:
    payload = _ownership_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_ownership_plan_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _ownership_plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_package_ownership_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"embeddings": [1.0]}, {"vectors": [[1.0]]}, {"vector_db_call": "not allowed"}],
)
def test_metadata_rejects_embeddings_vectors_and_vector_db_call(
    metadata: dict[str, object],
) -> None:
    payload = _dependency_boundary_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_package_dependency_boundary_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"run_manifest": {"ok": True}}, {"pipeline_result": {"ok": True}}],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _module_plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_package_module_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["payload", "data", "body", "request", "response", "model", "weights", "endpoint"],
)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _ownership_plan_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_ownership_plan_ref_v1(payload)


def test_sha256_helpers_are_deterministic() -> None:
    ownership_plan = _ownership_plan_payload()
    module_plan = _module_plan_payload()
    import_policy = _import_policy_payload()
    dependency_boundary = _dependency_boundary_payload()
    entrypoint_plan = _entrypoint_plan_payload()
    implementation_gate = _implementation_gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_package_ownership_plan_ref_json_v1(
        ownership_plan
    ) == canonical_vlm_package_ownership_plan_ref_json_v1(
        dict(reversed(list(ownership_plan.items())))
    )
    assert sha256_vlm_package_ownership_plan_ref_v1(
        ownership_plan
    ) == sha256_vlm_package_ownership_plan_ref_v1(ownership_plan)
    assert sha256_vlm_package_module_plan_ref_v1(
        module_plan
    ) == sha256_vlm_package_module_plan_ref_v1(module_plan)
    assert sha256_vlm_package_import_policy_ref_v1(
        import_policy
    ) == sha256_vlm_package_import_policy_ref_v1(import_policy)
    assert sha256_vlm_package_dependency_boundary_ref_v1(
        dependency_boundary
    ) == sha256_vlm_package_dependency_boundary_ref_v1(dependency_boundary)
    assert sha256_vlm_package_entrypoint_plan_ref_v1(
        entrypoint_plan
    ) == sha256_vlm_package_entrypoint_plan_ref_v1(entrypoint_plan)
    assert sha256_vlm_package_implementation_gate_v1(
        implementation_gate
    ) == sha256_vlm_package_implementation_gate_v1(implementation_gate)
    assert sha256_vlm_package_plan_boundary_set_v1(
        boundary
    ) == sha256_vlm_package_plan_boundary_set_v1(boundary)
    assert canonical_vlm_package_module_plan_ref_json_v1(module_plan)
    assert canonical_vlm_package_import_policy_ref_json_v1(import_policy)
    assert canonical_vlm_package_dependency_boundary_ref_json_v1(dependency_boundary)
    assert canonical_vlm_package_entrypoint_plan_ref_json_v1(entrypoint_plan)
    assert canonical_vlm_package_implementation_gate_json_v1(implementation_gate)
    assert canonical_vlm_package_plan_boundary_set_json_v1(boundary)


def test_boundary_set_rejects_empty_package_plans() -> None:
    payload = _boundary_payload()
    payload["package_plans"] = []

    with pytest.raises(ValueError, match="package_plans"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_implementation_gates() -> None:
    payload = _boundary_payload()
    payload["implementation_gates"] = []

    with pytest.raises(ValueError, match="implementation_gates"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_package_plan_ref() -> None:
    payload = _boundary_payload()
    package_plans = cast("list[dict[str, object]]", payload["package_plans"])
    package_plans.append(dict(package_plans[0]))

    with pytest.raises(ValueError, match="package_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_module_plan_ref() -> None:
    payload = _boundary_payload()
    module_plans = cast("list[dict[str, object]]", payload["module_plans"])
    module_plans[1]["module_plan_ref"] = module_plans[0]["module_plan_ref"]

    with pytest.raises(ValueError, match="module_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_import_policy_ref() -> None:
    payload = _boundary_payload()
    import_policies = cast("list[dict[str, object]]", payload["import_policies"])
    import_policies[1]["import_policy_ref"] = import_policies[0]["import_policy_ref"]

    with pytest.raises(ValueError, match="import_policy_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_dependency_boundary_ref() -> None:
    payload = _boundary_payload()
    dependencies = cast("list[dict[str, object]]", payload["dependency_boundaries"])
    dependencies[1]["dependency_boundary_ref"] = dependencies[0]["dependency_boundary_ref"]

    with pytest.raises(ValueError, match="dependency_boundary_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_entrypoint_plan_ref() -> None:
    payload = _boundary_payload()
    entrypoints = cast("list[dict[str, object]]", payload["entrypoint_plans"])
    entrypoints.append(dict(entrypoints[0]))

    with pytest.raises(ValueError, match="entrypoint_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_duplicate_implementation_gate_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["implementation_gates"])
    gates.append(dict(gates[0]))

    with pytest.raises(ValueError, match="implementation_gate_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_module_missing_package_plan_ref() -> None:
    payload = _boundary_payload()
    modules = cast("list[dict[str, object]]", payload["module_plans"])
    modules[0]["package_plan_ref"] = "vlm_package_plan_missing"

    with pytest.raises(ValueError, match="module package_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_import_policy_missing_package_plan_ref() -> None:
    payload = _boundary_payload()
    policies = cast("list[dict[str, object]]", payload["import_policies"])
    policies[0]["package_plan_ref"] = "vlm_package_plan_missing"

    with pytest.raises(ValueError, match="import policy package_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_import_policy_missing_module_plan_ref() -> None:
    payload = _boundary_payload()
    policies = cast("list[dict[str, object]]", payload["import_policies"])
    policies[0]["module_plan_ref"] = "vlm_module_plan_missing"

    with pytest.raises(ValueError, match="import policy module_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_dependency_missing_package_plan_ref() -> None:
    payload = _boundary_payload()
    dependencies = cast("list[dict[str, object]]", payload["dependency_boundaries"])
    dependencies[0]["package_plan_ref"] = "vlm_package_plan_missing"

    with pytest.raises(ValueError, match="dependency package_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_entrypoint_missing_package_plan_ref() -> None:
    payload = _boundary_payload()
    entrypoints = cast("list[dict[str, object]]", payload["entrypoint_plans"])
    entrypoints[0]["package_plan_ref"] = "vlm_package_plan_missing"

    with pytest.raises(ValueError, match="entrypoint package_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_entrypoint_missing_module_plan_ref() -> None:
    payload = _boundary_payload()
    entrypoints = cast("list[dict[str, object]]", payload["entrypoint_plans"])
    entrypoints[0]["module_plan_ref"] = "vlm_module_plan_missing"

    with pytest.raises(ValueError, match="entrypoint module_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_package_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["implementation_gates"])
    gates[0]["package_plan_ref"] = "vlm_package_plan_missing"

    with pytest.raises(ValueError, match="gate package_plan_ref"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_package_created_true() -> None:
    payload = _boundary_payload()
    package_plans = cast("list[dict[str, object]]", payload["package_plans"])
    package_plans[0]["package_created"] = True

    with pytest.raises(ValueError, match="package_created"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_module_created_true() -> None:
    payload = _boundary_payload()
    module_plans = cast("list[dict[str, object]]", payload["module_plans"])
    module_plans[0]["module_created"] = True

    with pytest.raises(ValueError, match="module_created"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_import_policy_approved_true() -> None:
    payload = _boundary_payload()
    policies = cast("list[dict[str, object]]", payload["import_policies"])
    policies[0]["import_policy_approved"] = True

    with pytest.raises(ValueError, match="import_policy_approved"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_dependency_added_true() -> None:
    payload = _boundary_payload()
    dependencies = cast("list[dict[str, object]]", payload["dependency_boundaries"])
    dependencies[0]["dependency_added"] = True

    with pytest.raises(ValueError, match="dependency_added"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_dependency_install_allowed_true() -> None:
    payload = _boundary_payload()
    dependencies = cast("list[dict[str, object]]", payload["dependency_boundaries"])
    dependencies[0]["dependency_install_allowed"] = True

    with pytest.raises(ValueError, match="dependency_install_allowed"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_entrypoint_created_true() -> None:
    payload = _boundary_payload()
    entrypoints = cast("list[dict[str, object]]", payload["entrypoint_plans"])
    entrypoints[0]["entrypoint_created"] = True

    with pytest.raises(ValueError, match="entrypoint_created"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_boundary_set_rejects_implementation_gate_boolean_true() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["implementation_gates"])
    gates[0]["provider_sdk_import_allowed"] = True

    with pytest.raises(ValueError, match="provider_sdk_import_allowed"):
        validate_vlm_package_plan_boundary_set_v1(payload)


def test_vlm_package_plan_tests_do_not_import_runtime_packages() -> None:
    findings: list[str] = []
    for path in _TEST_PATHS:
        for name in _import_names(path):
            for forbidden in _FORBIDDEN_TEST_IMPORTS:
                if _is_forbidden_import(name, forbidden):
                    findings.append(f"{path}: {name}")

    assert findings == []
