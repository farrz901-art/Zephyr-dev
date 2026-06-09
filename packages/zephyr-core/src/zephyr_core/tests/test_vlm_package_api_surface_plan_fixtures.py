from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_api_surface_plan_contracts import (
    validate_vlm_package_api_prerequisite_ref_v1,
    validate_vlm_package_api_surface_boundary_set_v1,
    validate_vlm_package_api_surface_gate_v1,
    validate_vlm_package_api_surface_plan_ref_v1,
)
from zephyr_core.contracts.v2.vlm_package_api_surface_plan_fixtures import (
    valid_vlm_package_api_prerequisite_ref_fixture_v1,
    valid_vlm_package_api_surface_boundary_set_fixture_v1,
    valid_vlm_package_api_surface_gate_fixture_v1,
    valid_vlm_package_api_surface_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "package_api_exposed",
    "public_api_allowed",
    "runtime_api_allowed",
    "worker_api_allowed",
    "provider_api_allowed",
    "model_api_allowed",
    "gpu_api_allowed",
    "prerequisite_satisfied",
    "package_api_allowed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
    "provider_call_allowed",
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
    "api_body",
    "package_api_body",
    "runtime_api_body",
    "worker_api_body",
    "provider_adapter_body",
    "model_api_body",
    "gpu_api_body",
    "import_statement",
    "runtime_import",
    "module_source",
    "package_source",
    "dependency_spec",
    "dependency_group_payload",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "resolved_credential",
    "resolved_secret",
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
    "api_payload",
    "surface_payload",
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
    "api_body",
    "package_api_body",
    "runtime_api_body",
    "worker_api_body",
    "provider_adapter_body",
    "model_api_body",
    "gpu_api_body",
    "import_statement",
    "runtime_import",
    "module_source",
    "package_source",
    "dependency_spec",
    "dependency_group_payload",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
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


def test_vlm_package_api_surface_plan_fixture_is_ref_only() -> None:
    fixture = valid_vlm_package_api_surface_plan_ref_fixture_v1()

    validated = validate_vlm_package_api_surface_plan_ref_v1(fixture)

    assert validated["surface_kind"] == "metadata_constants_current"
    assert validated["consumer_kind"] == "zephyr_core_tests"
    assert validated["decision_kind"] == "requires_api_review"
    assert validated["package_api_exposed"] is False
    assert validated["public_api_allowed"] is False
    assert validated["runtime_api_allowed"] is False
    assert validated["worker_api_allowed"] is False
    assert validated["provider_api_allowed"] is False
    assert validated["model_api_allowed"] is False
    assert validated["gpu_api_allowed"] is False
    assert validated.get("package_ref") == "zephyr_vlm_registered_inert_workspace_package_ref"
    assert validated.get("import_exposure_ref") == "p6k_vlm_package_import_exposure_qa1_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_api_prerequisite_fixture_is_ref_only() -> None:
    fixture = valid_vlm_package_api_prerequisite_ref_fixture_v1()

    validated = validate_vlm_package_api_prerequisite_ref_v1(fixture)

    assert validated["prerequisite_kind"] == "import_exposure_qa_passed"
    assert validated["prerequisite_satisfied"] is False
    assert validated.get("package_ref") == "zephyr_vlm_registered_inert_workspace_package_ref"
    assert validated.get("review_ref") == "p6k_vlm_package_import_exposure_qa1_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_api_surface_gate_fixture_is_false_only() -> None:
    fixture = valid_vlm_package_api_surface_gate_fixture_v1()

    validated = validate_vlm_package_api_surface_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_api_review"
    assert validated["package_api_allowed"] is False
    assert validated["public_api_allowed"] is False
    assert validated["runtime_api_allowed"] is False
    assert validated["worker_api_allowed"] is False
    assert validated["provider_api_allowed"] is False
    assert validated["model_api_allowed"] is False
    assert validated["gpu_api_allowed"] is False
    assert validated["dependency_install_allowed"] is False
    assert validated["runtime_behavior_allowed"] is False
    assert validated["provider_call_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_api_surface_boundary_set_fixture_validates_and_stays_planning_only() -> None:
    fixture = valid_vlm_package_api_surface_boundary_set_fixture_v1()

    validated = validate_vlm_package_api_surface_boundary_set_v1(fixture)

    assert validated["api_surface_plans"]
    assert validated["api_surface_gates"]
    prerequisites = validated.get("prerequisites", [])
    assert all(plan["package_api_exposed"] is False for plan in validated["api_surface_plans"])
    assert all(plan["public_api_allowed"] is False for plan in validated["api_surface_plans"])
    assert all(plan["runtime_api_allowed"] is False for plan in validated["api_surface_plans"])
    assert all(plan["worker_api_allowed"] is False for plan in validated["api_surface_plans"])
    assert all(plan["provider_api_allowed"] is False for plan in validated["api_surface_plans"])
    assert all(plan["model_api_allowed"] is False for plan in validated["api_surface_plans"])
    assert all(plan["gpu_api_allowed"] is False for plan in validated["api_surface_plans"])
    assert all(prerequisite["prerequisite_satisfied"] is False for prerequisite in prerequisites)
    assert all(gate["package_api_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(gate["public_api_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(gate["runtime_api_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(gate["worker_api_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(gate["provider_api_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(gate["model_api_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(gate["gpu_api_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(
        gate["dependency_install_allowed"] is False for gate in validated["api_surface_gates"]
    )
    assert all(gate["runtime_behavior_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(gate["provider_call_allowed"] is False for gate in validated["api_surface_gates"])
    assert all(gate["model_download_allowed"] is False for gate in validated["api_surface_gates"])
    assert not _contains_forbidden_fixture_data(fixture)
