from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_runtime_plan_contracts import (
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

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "package_created",
    "dependency_added",
    "dependency_install_allowed",
    "model_asset_downloaded",
    "model_download_allowed",
    "gpu_runtime_enabled",
    "network_allowed_by_default",
    "runtime_ready",
    "package_creation_allowed",
    "gpu_runtime_allowed",
    "provider_call_allowed",
    "eval_execution_allowed",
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
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "provider_response",
    "backend_request",
    "backend_response",
    "github_api_response",
    "huggingface_api_response",
    "model_card_markdown",
    "readme_text",
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "test_case_body",
    "expected_output",
    "actual_output",
    "eval_result_body",
    "eval_log",
    "document_text",
    "source_document_payload",
    "raw_document_payload",
    "model_output",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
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
    "asset_payload",
    "environment_payload",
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
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "package_source",
    "package_file",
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
    "launch_config",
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


def test_vlm_runtime_plan_fixture_is_planning_ref_only() -> None:
    fixture = valid_vlm_runtime_plan_ref_fixture_v1()

    validated = validate_vlm_runtime_plan_ref_v1(fixture)

    assert validated["plan_kind"] == "package_planning"
    assert validated["review_status"] == "planned"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_runtime_package_plan_fixture_is_future_ref_only() -> None:
    fixture = valid_vlm_runtime_package_plan_ref_fixture_v1()

    validated = validate_vlm_runtime_package_plan_ref_v1(fixture)

    assert validated["package_plan_kind"] == "future_package"
    assert validated["package_created"] is False
    assert validated.get("future_package_ref") == "zephyr_vlm_future_package_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_runtime_dependency_plan_fixture_is_category_ref_only() -> None:
    fixture = valid_vlm_runtime_dependency_plan_ref_fixture_v1()

    validated = validate_vlm_runtime_dependency_plan_ref_v1(fixture)

    assert validated["dependency_plan_kind"] == "model_framework_category"
    assert validated["dependency_added"] is False
    assert validated["dependency_install_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_model_asset_plan_fixture_is_ref_only() -> None:
    fixture = valid_vlm_model_asset_plan_ref_fixture_v1()

    validated = validate_vlm_model_asset_plan_ref_v1(fixture)

    assert validated["asset_plan_kind"] == "model_card_ref"
    assert validated["model_asset_downloaded"] is False
    assert validated["model_download_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_runtime_environment_plan_fixture_is_local_cpu_default() -> None:
    fixture = valid_vlm_runtime_environment_plan_ref_fixture_v1()

    validated = validate_vlm_runtime_environment_plan_ref_v1(fixture)

    assert validated["environment_kind"] == "local_cpu"
    assert validated["gpu_runtime_enabled"] is False
    assert validated["network_allowed_by_default"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_remote_runtime_environment_plan_fixture_is_gated_ref_only() -> None:
    fixture = valid_vlm_remote_runtime_environment_plan_ref_fixture_v1()

    validated = validate_vlm_runtime_environment_plan_ref_v1(fixture)

    assert validated["environment_kind"] == "remote_api"
    assert validated.get("provider_gate_ref") == "vlm_provider_gate_ref_deferred"
    assert validated["network_allowed_by_default"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_runtime_readiness_gate_fixture_is_false_only() -> None:
    fixture = valid_vlm_runtime_readiness_gate_fixture_v1()

    validated = validate_vlm_runtime_readiness_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_runtime_review"
    assert validated["runtime_ready"] is False
    assert validated["package_creation_allowed"] is False
    assert validated["dependency_install_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert validated["provider_call_allowed"] is False
    assert validated["eval_execution_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_runtime_plan_boundary_set_fixture_validates_and_remains_planning_only() -> None:
    fixture = valid_vlm_runtime_plan_boundary_set_fixture_v1()

    validated = validate_vlm_runtime_plan_boundary_set_v1(fixture)

    assert validated["runtime_plans"]
    assert validated["readiness_gates"]
    package_plans = validated.get("package_plans", [])
    dependency_plans = validated.get("dependency_plans", [])
    model_asset_plans = validated.get("model_asset_plans", [])
    environment_plans = validated.get("environment_plans", [])
    assert {plan["plan_kind"] for plan in validated["runtime_plans"]} >= {
        "package_planning",
        "worker_planning",
        "dependency_planning",
    }
    assert all(package["package_created"] is False for package in package_plans)
    assert all(dependency["dependency_added"] is False for dependency in dependency_plans)
    assert all(dependency["dependency_install_allowed"] is False for dependency in dependency_plans)
    assert all(asset["model_asset_downloaded"] is False for asset in model_asset_plans)
    assert all(asset["model_download_allowed"] is False for asset in model_asset_plans)
    assert all(environment["gpu_runtime_enabled"] is False for environment in environment_plans)
    assert all(
        environment["network_allowed_by_default"] is False for environment in environment_plans
    )
    assert all(gate["runtime_ready"] is False for gate in validated["readiness_gates"])
    assert all(gate["provider_call_allowed"] is False for gate in validated["readiness_gates"])
    assert all(gate["eval_execution_allowed"] is False for gate in validated["readiness_gates"])
    assert not _contains_forbidden_fixture_data(fixture)
