from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_provider_plan_contracts import (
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

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "provider_adapter_allowed",
    "provider_call_allowed",
    "local_model_connection_allowed",
    "remote_provider_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
    "prerequisite_satisfied",
}
_FORBIDDEN_FIXTURE_KEYS = {
    "api_key",
    "access_token",
    "token",
    "secret",
    "credential",
    "provider_adapter_body",
    "provider_call_body",
    "provider_response",
    "model_output",
    "vlm_output",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "tokenizer",
    "dependency_spec",
    "root_pyproject_snippet",
    "uv_lock_entry",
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
    "dependency_payload",
    "machine_evidence",
}
_FORBIDDEN_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
    "api_key=",
    "access_token=",
    "secret=",
    "token=",
    "provider_adapter_body",
    "provider_call_body",
    "provider_response",
    "model_output",
    "vlm_output",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "tokenizer",
    "dependency_spec",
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
        return any(marker in lowered for marker in _FORBIDDEN_VALUE_MARKERS)
    return False


def test_vlm_package_provider_plan_fixture_is_refs_only() -> None:
    fixture = valid_vlm_package_provider_plan_ref_fixture_v1()

    validated = validate_vlm_package_provider_plan_ref_v1(fixture)

    assert validated["provider_kind"] == "local_document_vlm_candidate"
    assert validated["execution_mode"] == "deferred"
    assert validated["candidate_kind"] == "deepseek_ocr_2_candidate"
    assert validated["candidate_ref"] == "deepseek_ocr_2_local_document_vlm_candidate_ref"
    assert validated["provider_adapter_allowed"] is False
    assert validated["provider_call_allowed"] is False
    assert validated["local_model_connection_allowed"] is False
    assert validated["remote_provider_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert validated["dependency_install_allowed"] is False
    assert validated["runtime_behavior_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_provider_prerequisite_fixture_is_refs_only() -> None:
    fixture = valid_vlm_package_provider_prerequisite_ref_fixture_v1()

    validated = validate_vlm_package_provider_prerequisite_ref_v1(fixture)

    assert validated["prerequisite_kind"] == "runtime_skeleton_qa_passed"
    assert validated["prerequisite_satisfied"] is False
    assert validated.get("provider_plan_ref") == "vlm_package_provider_deepseek_ocr_2_plan_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_provider_gate_fixture_is_false_only() -> None:
    fixture = valid_vlm_package_provider_gate_fixture_v1()

    validated = validate_vlm_package_provider_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_provider_review"
    assert validated["provider_adapter_allowed"] is False
    assert validated["provider_call_allowed"] is False
    assert validated["local_model_connection_allowed"] is False
    assert validated["remote_provider_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert validated["dependency_install_allowed"] is False
    assert validated["runtime_behavior_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_provider_boundary_set_fixture_stays_planning_only() -> None:
    fixture = valid_vlm_package_provider_boundary_set_fixture_v1()

    validated = validate_vlm_package_provider_boundary_set_v1(fixture)

    assert validated["provider_plans"]
    assert validated["provider_gates"]
    assert all(plan["provider_adapter_allowed"] is False for plan in validated["provider_plans"])
    assert all(plan["provider_call_allowed"] is False for plan in validated["provider_plans"])
    assert all(
        plan["local_model_connection_allowed"] is False for plan in validated["provider_plans"]
    )
    assert all(plan["remote_provider_allowed"] is False for plan in validated["provider_plans"])
    assert all(plan["model_download_allowed"] is False for plan in validated["provider_plans"])
    assert all(plan["gpu_runtime_allowed"] is False for plan in validated["provider_plans"])
    assert all(plan["dependency_install_allowed"] is False for plan in validated["provider_plans"])
    assert all(plan["runtime_behavior_allowed"] is False for plan in validated["provider_plans"])
    assert all(gate["provider_adapter_allowed"] is False for gate in validated["provider_gates"])
    assert all(gate["provider_call_allowed"] is False for gate in validated["provider_gates"])
    assert all(
        gate["local_model_connection_allowed"] is False for gate in validated["provider_gates"]
    )
    assert all(gate["remote_provider_allowed"] is False for gate in validated["provider_gates"])
    assert all(gate["model_download_allowed"] is False for gate in validated["provider_gates"])
    assert all(gate["gpu_runtime_allowed"] is False for gate in validated["provider_gates"])
    assert all(gate["dependency_install_allowed"] is False for gate in validated["provider_gates"])
    assert all(gate["runtime_behavior_allowed"] is False for gate in validated["provider_gates"])
    prerequisites = validated.get("prerequisites", [])
    assert all(prerequisite["prerequisite_satisfied"] is False for prerequisite in prerequisites)
    assert not _contains_forbidden_fixture_data(fixture)
