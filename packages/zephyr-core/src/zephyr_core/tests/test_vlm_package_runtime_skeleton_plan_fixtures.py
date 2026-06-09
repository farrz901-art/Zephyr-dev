from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_runtime_skeleton_plan_contracts import (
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

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "runtime_module_created",
    "runtime_api_allowed",
    "runtime_behavior_allowed",
    "worker_module_allowed",
    "provider_adapter_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "prerequisite_satisfied",
    "runtime_skeleton_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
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
    "runtime_body",
    "runtime_api_body",
    "worker_body",
    "worker_api_body",
    "provider_adapter_body",
    "model_body",
    "model_api_body",
    "gpu_body",
    "gpu_api_body",
    "module_source",
    "package_source",
    "import_statement",
    "runtime_import",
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
    "runtime_skeleton_payload",
    "worker_payload",
    "model_payload",
    "gpu_payload",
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
    "runtime_body",
    "runtime_api_body",
    "worker_body",
    "worker_api_body",
    "provider_adapter_body",
    "model_body",
    "model_api_body",
    "gpu_body",
    "gpu_api_body",
    "module_source",
    "package_source",
    "import_statement",
    "runtime_import",
    "dependency_spec",
    "dependency_group_payload",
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


def test_vlm_package_runtime_skeleton_plan_fixture_is_ref_only() -> None:
    fixture = valid_vlm_package_runtime_skeleton_plan_ref_fixture_v1()

    validated = validate_vlm_package_runtime_skeleton_plan_ref_v1(fixture)

    assert validated["module_kind"] == "future_runtime_module"
    assert validated["surface_kind"] == "metadata_only_current"
    assert validated["decision_kind"] == "requires_runtime_skeleton_review"
    assert validated["runtime_module_created"] is False
    assert validated["runtime_api_allowed"] is False
    assert validated["runtime_behavior_allowed"] is False
    assert validated["worker_module_allowed"] is False
    assert validated["provider_adapter_allowed"] is False
    assert validated["model_connection_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert validated.get("package_ref") == "zephyr_vlm_registered_inert_workspace_package_ref"
    assert validated.get("api_surface_ref") == "p6k_vlm_package_api_surface_qa1_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_runtime_skeleton_prerequisite_fixture_is_ref_only() -> None:
    fixture = valid_vlm_package_runtime_skeleton_prerequisite_ref_fixture_v1()

    validated = validate_vlm_package_runtime_skeleton_prerequisite_ref_v1(fixture)

    assert validated["prerequisite_kind"] == "metadata_api_surface_qa_passed"
    assert validated["prerequisite_satisfied"] is False
    assert validated.get("package_ref") == "zephyr_vlm_registered_inert_workspace_package_ref"
    assert validated.get("review_ref") == "p6k_vlm_package_api_surface_qa1_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_runtime_skeleton_gate_fixture_is_false_only() -> None:
    fixture = valid_vlm_package_runtime_skeleton_gate_fixture_v1()

    validated = validate_vlm_package_runtime_skeleton_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_runtime_skeleton_review"
    assert validated["runtime_skeleton_allowed"] is False
    assert validated["runtime_api_allowed"] is False
    assert validated["runtime_behavior_allowed"] is False
    assert validated["worker_module_allowed"] is False
    assert validated["provider_adapter_allowed"] is False
    assert validated["dependency_install_allowed"] is False
    assert validated["provider_call_allowed"] is False
    assert validated["model_connection_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_runtime_skeleton_boundary_set_fixture_validates_and_stays_planning_only() -> None:
    fixture = valid_vlm_package_runtime_skeleton_boundary_set_fixture_v1()

    validated = validate_vlm_package_runtime_skeleton_boundary_set_v1(fixture)

    assert validated["runtime_skeleton_plans"]
    assert validated["runtime_skeleton_gates"]
    prerequisites = validated.get("prerequisites", [])
    assert all(
        plan["runtime_module_created"] is False for plan in validated["runtime_skeleton_plans"]
    )
    assert all(plan["runtime_api_allowed"] is False for plan in validated["runtime_skeleton_plans"])
    assert all(
        plan["runtime_behavior_allowed"] is False for plan in validated["runtime_skeleton_plans"]
    )
    assert all(
        plan["worker_module_allowed"] is False for plan in validated["runtime_skeleton_plans"]
    )
    assert all(
        plan["provider_adapter_allowed"] is False for plan in validated["runtime_skeleton_plans"]
    )
    assert all(
        plan["model_connection_allowed"] is False for plan in validated["runtime_skeleton_plans"]
    )
    assert all(
        plan["model_download_allowed"] is False for plan in validated["runtime_skeleton_plans"]
    )
    assert all(plan["gpu_runtime_allowed"] is False for plan in validated["runtime_skeleton_plans"])
    assert all(prerequisite["prerequisite_satisfied"] is False for prerequisite in prerequisites)
    assert all(
        gate["runtime_skeleton_allowed"] is False for gate in validated["runtime_skeleton_gates"]
    )
    assert all(gate["runtime_api_allowed"] is False for gate in validated["runtime_skeleton_gates"])
    assert all(
        gate["runtime_behavior_allowed"] is False for gate in validated["runtime_skeleton_gates"]
    )
    assert all(
        gate["worker_module_allowed"] is False for gate in validated["runtime_skeleton_gates"]
    )
    assert all(
        gate["provider_adapter_allowed"] is False for gate in validated["runtime_skeleton_gates"]
    )
    assert all(
        gate["dependency_install_allowed"] is False for gate in validated["runtime_skeleton_gates"]
    )
    assert all(
        gate["provider_call_allowed"] is False for gate in validated["runtime_skeleton_gates"]
    )
    assert all(
        gate["model_connection_allowed"] is False for gate in validated["runtime_skeleton_gates"]
    )
    assert all(
        gate["model_download_allowed"] is False for gate in validated["runtime_skeleton_gates"]
    )
    assert all(gate["gpu_runtime_allowed"] is False for gate in validated["runtime_skeleton_gates"])
    assert not _contains_forbidden_fixture_data(fixture)
