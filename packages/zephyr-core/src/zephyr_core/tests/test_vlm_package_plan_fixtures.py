from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_plan_contracts import (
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

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "package_created",
    "module_created",
    "import_policy_approved",
    "dependency_added",
    "dependency_install_allowed",
    "entrypoint_created",
    "package_creation_allowed",
    "module_creation_allowed",
    "runtime_implementation_allowed",
    "worker_implementation_allowed",
    "provider_sdk_import_allowed",
    "model_download_allowed",
}
_FORBIDDEN_FIXTURE_KEYS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "package_source",
    "package_file",
    "module_source",
    "module_file",
    "package_path",
    "module_path",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "import_statement",
    "provider_sdk_import",
    "model_runtime_import",
    "gpu_runtime_import",
    "provider_response",
    "backend_request",
    "backend_response",
    "github_api_response",
    "huggingface_api_response",
    "red_team_prompt",
    "attack_prompt",
    "exploit_payload",
    "eval_result_body",
    "eval_log",
    "document_text",
    "model_output",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "ocr_output",
    "layout_output",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "inference_result",
    "prompt_payload",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "weights_path",
    "resolved_credential",
    "resolved_secret",
    "safety_conclusion",
    "license_conclusion",
    "approval_result",
    "runtime_readiness_result",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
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
    "module_payload",
    "entrypoint_payload",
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
    "packages/zephyr-vlm",
    "packages/zephyr-ocr",
    "package_source",
    "module_source",
    "package_path",
    "module_path",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "import_statement",
    "runtime_config",
    "launch_config",
    "download_url",
    "clone_url",
    "weights_path",
    "local_path",
    "provider_response",
    "github_api_response",
    "huggingface_api_response",
    "red_team_prompt",
    "attack_prompt",
    "eval_result_body",
    "eval_log",
    "document_text",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
    "runtime_object",
)


def _contains_forbidden_fixture_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if key_text in _FALSE_ONLY_KEYS:
                if item is not False:
                    return True
                continue
            if key_text in _FORBIDDEN_FIXTURE_KEYS:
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


def test_vlm_package_ownership_plan_fixture_is_future_package_ref_only() -> None:
    fixture = valid_vlm_package_ownership_plan_ref_fixture_v1()

    validated = validate_vlm_package_ownership_plan_ref_v1(fixture)

    assert validated["package_plan_kind"] == "future_package"
    assert validated["package_created"] is False
    assert validated.get("future_package_ref") == "zephyr_vlm_future_package_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_module_plan_fixture_is_module_ref_only() -> None:
    fixture = valid_vlm_package_module_plan_ref_fixture_v1()

    validated = validate_vlm_package_module_plan_ref_v1(fixture)

    assert validated["module_kind"] == "provider_adapter_module"
    assert validated["module_created"] is False
    assert validated.get("module_ref") == "zephyr_vlm_provider_adapter_module_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_import_policy_fixture_is_policy_ref_only() -> None:
    fixture = valid_vlm_package_import_policy_ref_fixture_v1()

    validated = validate_vlm_package_import_policy_ref_v1(fixture)

    assert validated["import_policy_kind"] == "core_contracts_only"
    assert validated["import_policy_approved"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_dependency_boundary_fixture_is_category_ref_only() -> None:
    fixture = valid_vlm_package_dependency_boundary_ref_fixture_v1()

    validated = validate_vlm_package_dependency_boundary_ref_v1(fixture)

    assert validated["dependency_boundary_kind"] == "dependency_category_ref_only"
    assert validated["dependency_added"] is False
    assert validated["dependency_install_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_entrypoint_plan_fixture_is_entrypoint_ref_only() -> None:
    fixture = valid_vlm_package_entrypoint_plan_ref_fixture_v1()

    validated = validate_vlm_package_entrypoint_plan_ref_v1(fixture)

    assert validated["entrypoint_kind"] == "future_worker_entrypoint"
    assert validated["entrypoint_created"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_implementation_gate_fixture_is_false_only() -> None:
    fixture = valid_vlm_package_implementation_gate_fixture_v1()

    validated = validate_vlm_package_implementation_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_package_review"
    assert validated["package_creation_allowed"] is False
    assert validated["module_creation_allowed"] is False
    assert validated["dependency_install_allowed"] is False
    assert validated["runtime_implementation_allowed"] is False
    assert validated["worker_implementation_allowed"] is False
    assert validated["provider_sdk_import_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_plan_boundary_set_fixture_validates_and_remains_planning_only() -> None:
    fixture = valid_vlm_package_plan_boundary_set_fixture_v1()

    validated = validate_vlm_package_plan_boundary_set_v1(fixture)

    assert validated["package_plans"]
    assert validated["implementation_gates"]
    module_plans = validated.get("module_plans", [])
    import_policies = validated.get("import_policies", [])
    dependency_boundaries = validated.get("dependency_boundaries", [])
    entrypoint_plans = validated.get("entrypoint_plans", [])
    assert all(package["package_created"] is False for package in validated["package_plans"])
    assert all(module["module_created"] is False for module in module_plans)
    assert all(policy["import_policy_approved"] is False for policy in import_policies)
    assert all(dependency["dependency_added"] is False for dependency in dependency_boundaries)
    assert all(
        dependency["dependency_install_allowed"] is False for dependency in dependency_boundaries
    )
    assert all(entrypoint["entrypoint_created"] is False for entrypoint in entrypoint_plans)
    assert all(
        gate["package_creation_allowed"] is False for gate in validated["implementation_gates"]
    )
    assert all(
        gate["runtime_implementation_allowed"] is False
        for gate in validated["implementation_gates"]
    )
    assert all(
        gate["worker_implementation_allowed"] is False for gate in validated["implementation_gates"]
    )
    assert all(
        gate["provider_sdk_import_allowed"] is False for gate in validated["implementation_gates"]
    )
    assert all(
        gate["model_download_allowed"] is False for gate in validated["implementation_gates"]
    )
    assert {
        package.get("future_package_ref")
        for package in validated["package_plans"]
        if "future_package_ref" in package
    } == {"zephyr_vlm_future_package_ref"}
    assert not _contains_forbidden_fixture_data(fixture)
