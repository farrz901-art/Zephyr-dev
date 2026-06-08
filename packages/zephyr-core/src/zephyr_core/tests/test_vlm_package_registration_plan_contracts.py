from __future__ import annotations

import ast
import os
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_registration_plan_contracts import (
    canonical_vlm_package_import_exposure_plan_ref_json_v1,
    canonical_vlm_package_registration_boundary_set_json_v1,
    canonical_vlm_package_registration_gate_json_v1,
    canonical_vlm_package_registration_plan_ref_json_v1,
    canonical_vlm_root_dependency_group_plan_ref_json_v1,
    canonical_vlm_root_workspace_wiring_plan_ref_json_v1,
    sha256_vlm_package_import_exposure_plan_ref_v1,
    sha256_vlm_package_registration_boundary_set_v1,
    sha256_vlm_package_registration_gate_v1,
    sha256_vlm_package_registration_plan_ref_v1,
    sha256_vlm_root_dependency_group_plan_ref_v1,
    sha256_vlm_root_workspace_wiring_plan_ref_v1,
    validate_vlm_package_import_exposure_plan_ref_v1,
    validate_vlm_package_registration_boundary_set_v1,
    validate_vlm_package_registration_gate_v1,
    validate_vlm_package_registration_plan_ref_v1,
    validate_vlm_root_dependency_group_plan_ref_v1,
    validate_vlm_root_workspace_wiring_plan_ref_v1,
)
from zephyr_core.contracts.v2.vlm_package_registration_plan_fixtures import (
    valid_vlm_package_import_exposure_plan_ref_fixture_v1,
    valid_vlm_package_registration_boundary_set_fixture_v1,
    valid_vlm_package_registration_gate_fixture_v1,
    valid_vlm_package_registration_plan_ref_fixture_v1,
    valid_vlm_root_dependency_group_plan_ref_fixture_v1,
    valid_vlm_root_workspace_wiring_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_ROOT_WIRING_FIELDS = [
    "root_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
]
_DEPENDENCY_FIELDS = ["dependency_spec", "dependency_group_payload"]
_IMPORT_FIELDS = ["import_statement", "runtime_import"]
_SOURCE_FIELDS = ["package_source", "module_source"]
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
    "registration_payload",
    "wiring_payload",
]
_GATE_FALSE_ONLY_FIELDS = [
    "package_registration_allowed",
    "root_dependency_wiring_allowed",
    "root_source_wiring_allowed",
    "dependency_group_wiring_allowed",
    "import_exposure_allowed",
    "dependency_install_allowed",
    "runtime_import_allowed",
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
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_plan_fixtures.py",
)


def _registration_plan_payload() -> dict[str, object]:
    return dict(valid_vlm_package_registration_plan_ref_fixture_v1())


def _workspace_wiring_payload() -> dict[str, object]:
    return dict(valid_vlm_root_workspace_wiring_plan_ref_fixture_v1())


def _dependency_group_payload() -> dict[str, object]:
    return dict(valid_vlm_root_dependency_group_plan_ref_fixture_v1())


def _import_exposure_payload() -> dict[str, object]:
    return dict(valid_vlm_package_import_exposure_plan_ref_fixture_v1())


def _registration_gate_payload() -> dict[str, object]:
    return dict(valid_vlm_package_registration_gate_fixture_v1())


def _boundary_payload() -> dict[str, object]:
    return cast(
        "dict[str, object]", deepcopy(valid_vlm_package_registration_boundary_set_fixture_v1())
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


def test_valid_vlm_package_registration_plan_fixtures_validate() -> None:
    assert validate_vlm_package_registration_plan_ref_v1(_registration_plan_payload())[
        "registration_plan_ref"
    ]
    assert validate_vlm_root_workspace_wiring_plan_ref_v1(_workspace_wiring_payload())[
        "workspace_wiring_plan_ref"
    ]
    assert validate_vlm_root_dependency_group_plan_ref_v1(_dependency_group_payload())[
        "dependency_group_plan_ref"
    ]
    assert validate_vlm_package_import_exposure_plan_ref_v1(_import_exposure_payload())[
        "import_exposure_plan_ref"
    ]
    assert validate_vlm_package_registration_gate_v1(_registration_gate_payload())[
        "registration_gate_ref"
    ]
    assert validate_vlm_package_registration_boundary_set_v1(_boundary_payload())[
        "registration_plans"
    ]


def test_package_registered_must_be_false() -> None:
    payload = _registration_plan_payload()
    payload["package_registered"] = True

    with pytest.raises(ValueError, match="package_registered"):
        validate_vlm_package_registration_plan_ref_v1(payload)


def test_root_source_added_must_be_false() -> None:
    payload = _workspace_wiring_payload()
    payload["root_source_added"] = True

    with pytest.raises(ValueError, match="root_source_added"):
        validate_vlm_root_workspace_wiring_plan_ref_v1(payload)


def test_root_dependency_added_must_be_false() -> None:
    payload = _workspace_wiring_payload()
    payload["root_dependency_added"] = True

    with pytest.raises(ValueError, match="root_dependency_added"):
        validate_vlm_root_workspace_wiring_plan_ref_v1(payload)


def test_dependency_group_added_must_be_false() -> None:
    payload = _dependency_group_payload()
    payload["dependency_group_added"] = True

    with pytest.raises(ValueError, match="dependency_group_added"):
        validate_vlm_root_dependency_group_plan_ref_v1(payload)


def test_dependency_install_allowed_must_be_false() -> None:
    payload = _dependency_group_payload()
    payload["dependency_install_allowed"] = True

    with pytest.raises(ValueError, match="dependency_install_allowed"):
        validate_vlm_root_dependency_group_plan_ref_v1(payload)


def test_import_exposure_approved_must_be_false() -> None:
    payload = _import_exposure_payload()
    payload["import_exposure_approved"] = True

    with pytest.raises(ValueError, match="import_exposure_approved"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _GATE_FALSE_ONLY_FIELDS)
def test_registration_gate_false_fields_must_be_false(field: str) -> None:
    payload = _registration_gate_payload()
    payload[field] = True

    with pytest.raises(ValueError, match=field):
        validate_vlm_package_registration_gate_v1(payload)


@pytest.mark.parametrize(
    "decision_kind",
    ["registered", "wired", "approved", "ready", "enabled", "installed", "production_ready"],
)
def test_registration_gate_rejects_decision_kind_that_implies_positive_state(
    decision_kind: str,
) -> None:
    payload = _registration_gate_payload()
    payload["decision_kind"] = decision_kind

    with pytest.raises(ValueError, match="registration|wiring|approval|unsupported"):
        validate_vlm_package_registration_gate_v1(payload)


@pytest.mark.parametrize("field", _ROOT_WIRING_FIELDS)
def test_root_pyproject_uv_lock_and_sources_payloads_are_rejected(field: str) -> None:
    payload = _workspace_wiring_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_root_workspace_wiring_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _DEPENDENCY_FIELDS)
def test_dependency_specs_and_dependency_group_payloads_are_rejected(field: str) -> None:
    payload = _dependency_group_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_root_dependency_group_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _IMPORT_FIELDS)
def test_import_statements_and_runtime_import_payloads_are_rejected(field: str) -> None:
    payload = _import_exposure_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_import_exposure_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _SOURCE_FIELDS)
def test_package_and_module_source_payloads_are_rejected(field: str) -> None:
    payload = _registration_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_registration_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _RUNTIME_CONFIG_FIELDS)
def test_runtime_config_and_launch_config_are_rejected(field: str) -> None:
    payload = _registration_gate_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_registration_gate_v1(payload)


@pytest.mark.parametrize("field", _LOCATION_FIELDS)
def test_endpoint_download_clone_and_local_path_are_rejected(field: str) -> None:
    payload = _registration_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_registration_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _MODEL_ASSET_FIELDS)
def test_model_asset_payload_fields_are_rejected(field: str) -> None:
    payload = _registration_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_registration_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _OUTPUT_FIELDS)
def test_provider_model_vlm_ocr_and_layout_outputs_are_rejected(field: str) -> None:
    payload = _registration_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_registration_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _EVAL_PROMPT_DOCUMENT_FIELDS)
def test_eval_prompt_and_document_text_payloads_are_rejected(field: str) -> None:
    payload = _registration_plan_payload()
    payload[field] = "not_allowed"

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_registration_plan_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"api_key": "x"}, {"access_token": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _registration_plan_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_vlm_package_registration_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"embeddings": [1.0]}, {"vectors": [[1.0]]}, {"vector_db_call": "not allowed"}],
)
def test_metadata_rejects_embeddings_vectors_and_vector_db_call(
    metadata: dict[str, object],
) -> None:
    payload = _dependency_group_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_root_dependency_group_plan_ref_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"run_manifest": {"ok": True}}, {"pipeline_result": {"ok": True}}],
)
def test_metadata_rejects_machine_evidence(metadata: dict[str, object]) -> None:
    payload = _workspace_wiring_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="runtime/material"):
        validate_vlm_root_workspace_wiring_plan_ref_v1(payload)


@pytest.mark.parametrize("field", _RAW_MATERIAL_FIELDS)
def test_top_level_raw_material_fields_are_rejected(field: str) -> None:
    payload = _registration_plan_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="runtime or material fields|unsupported"):
        validate_vlm_package_registration_plan_ref_v1(payload)


def test_sha256_helpers_are_deterministic() -> None:
    registration_plan = _registration_plan_payload()
    workspace_wiring = _workspace_wiring_payload()
    dependency_group = _dependency_group_payload()
    import_exposure = _import_exposure_payload()
    registration_gate = _registration_gate_payload()
    boundary = _boundary_payload()

    assert canonical_vlm_package_registration_plan_ref_json_v1(
        registration_plan
    ) == canonical_vlm_package_registration_plan_ref_json_v1(
        dict(reversed(list(registration_plan.items())))
    )
    assert sha256_vlm_package_registration_plan_ref_v1(
        registration_plan
    ) == sha256_vlm_package_registration_plan_ref_v1(registration_plan)
    assert sha256_vlm_root_workspace_wiring_plan_ref_v1(
        workspace_wiring
    ) == sha256_vlm_root_workspace_wiring_plan_ref_v1(workspace_wiring)
    assert sha256_vlm_root_dependency_group_plan_ref_v1(
        dependency_group
    ) == sha256_vlm_root_dependency_group_plan_ref_v1(dependency_group)
    assert sha256_vlm_package_import_exposure_plan_ref_v1(
        import_exposure
    ) == sha256_vlm_package_import_exposure_plan_ref_v1(import_exposure)
    assert sha256_vlm_package_registration_gate_v1(
        registration_gate
    ) == sha256_vlm_package_registration_gate_v1(registration_gate)
    assert sha256_vlm_package_registration_boundary_set_v1(
        boundary
    ) == sha256_vlm_package_registration_boundary_set_v1(boundary)
    assert canonical_vlm_root_workspace_wiring_plan_ref_json_v1(workspace_wiring)
    assert canonical_vlm_root_dependency_group_plan_ref_json_v1(dependency_group)
    assert canonical_vlm_package_import_exposure_plan_ref_json_v1(import_exposure)
    assert canonical_vlm_package_registration_gate_json_v1(registration_gate)
    assert canonical_vlm_package_registration_boundary_set_json_v1(boundary)


def test_boundary_set_rejects_empty_registration_plans() -> None:
    payload = _boundary_payload()
    payload["registration_plans"] = []

    with pytest.raises(ValueError, match="registration_plans"):
        validate_vlm_package_registration_boundary_set_v1(payload)


def test_boundary_set_rejects_empty_registration_gates() -> None:
    payload = _boundary_payload()
    payload["registration_gates"] = []

    with pytest.raises(ValueError, match="registration_gates"):
        validate_vlm_package_registration_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("list_key", "ref_key", "match"),
    [
        ("registration_plans", "registration_plan_ref", "registration_plan_ref"),
        ("workspace_wiring_plans", "workspace_wiring_plan_ref", "workspace_wiring_plan_ref"),
        ("dependency_group_plans", "dependency_group_plan_ref", "dependency_group_plan_ref"),
        ("import_exposure_plans", "import_exposure_plan_ref", "import_exposure_plan_ref"),
        ("registration_gates", "registration_gate_ref", "registration_gate_ref"),
    ],
)
def test_boundary_set_rejects_duplicate_refs(list_key: str, ref_key: str, match: str) -> None:
    payload = _boundary_payload()
    items = cast("list[dict[str, object]]", payload[list_key])
    items.append(dict(items[0]))

    with pytest.raises(ValueError, match=match):
        validate_vlm_package_registration_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_registration_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["registration_gates"])
    gates[0]["registration_plan_ref"] = "vlm_registration_plan_missing"

    with pytest.raises(ValueError, match="gate registration_plan_ref"):
        validate_vlm_package_registration_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_workspace_wiring_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["registration_gates"])
    gates[0]["workspace_wiring_plan_ref"] = "vlm_workspace_wiring_plan_missing"

    with pytest.raises(ValueError, match="gate workspace_wiring_plan_ref"):
        validate_vlm_package_registration_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_dependency_group_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["registration_gates"])
    gates[0]["dependency_group_plan_ref"] = "vlm_dependency_group_plan_missing"

    with pytest.raises(ValueError, match="gate dependency_group_plan_ref"):
        validate_vlm_package_registration_boundary_set_v1(payload)


def test_boundary_set_rejects_gate_missing_import_exposure_plan_ref() -> None:
    payload = _boundary_payload()
    gates = cast("list[dict[str, object]]", payload["registration_gates"])
    gates[0]["import_exposure_plan_ref"] = "vlm_import_exposure_plan_missing"

    with pytest.raises(ValueError, match="gate import_exposure_plan_ref"):
        validate_vlm_package_registration_boundary_set_v1(payload)


@pytest.mark.parametrize(
    ("list_key", "field", "match"),
    [
        ("registration_plans", "package_registered", "package_registered"),
        ("workspace_wiring_plans", "root_source_added", "root_source_added"),
        ("workspace_wiring_plans", "root_dependency_added", "root_dependency_added"),
        ("dependency_group_plans", "dependency_group_added", "dependency_group_added"),
        ("dependency_group_plans", "dependency_install_allowed", "dependency_install_allowed"),
        ("import_exposure_plans", "import_exposure_approved", "import_exposure_approved"),
        ("registration_gates", "package_registration_allowed", "package_registration_allowed"),
        (
            "registration_gates",
            "root_dependency_wiring_allowed",
            "root_dependency_wiring_allowed",
        ),
        ("registration_gates", "root_source_wiring_allowed", "root_source_wiring_allowed"),
        (
            "registration_gates",
            "dependency_group_wiring_allowed",
            "dependency_group_wiring_allowed",
        ),
        ("registration_gates", "import_exposure_allowed", "import_exposure_allowed"),
        ("registration_gates", "dependency_install_allowed", "dependency_install_allowed"),
        ("registration_gates", "runtime_import_allowed", "runtime_import_allowed"),
    ],
)
def test_boundary_set_rejects_any_false_gated_field_true(
    list_key: str, field: str, match: str
) -> None:
    payload = _boundary_payload()
    items = cast("list[dict[str, object]]", payload[list_key])
    items[0][field] = True

    with pytest.raises(ValueError, match=match):
        validate_vlm_package_registration_boundary_set_v1(payload)


def test_registration_plan_tests_do_not_import_runtime_or_provider_packages() -> None:
    for path in _TEST_PATHS:
        imports = _import_names(path)
        for imported in imports:
            for forbidden in _FORBIDDEN_TEST_IMPORTS:
                assert not _is_forbidden_import(imported, forbidden), (
                    f"{path} imports forbidden package {imported}"
                )
