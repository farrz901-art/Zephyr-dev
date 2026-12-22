from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_dependency_review_plan_contracts import (
    validate_vlm_package_dependency_boundary_set_v1,
    validate_vlm_package_dependency_gate_v1,
    validate_vlm_package_dependency_prerequisite_ref_v1,
    validate_vlm_package_dependency_review_plan_ref_v1,
)
from zephyr_core.contracts.v2.vlm_package_dependency_review_plan_fixtures import (
    valid_vlm_package_dependency_boundary_set_fixture_v1,
    valid_vlm_package_dependency_gate_fixture_v1,
    valid_vlm_package_dependency_prerequisite_ref_fixture_v1,
    valid_vlm_package_dependency_review_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "dependency_install_allowed",
    "optional_dependency_allowed",
    "root_pyproject_change_allowed",
    "uv_lock_change_allowed",
    "package_pyproject_change_allowed",
    "provider_sdk_allowed",
    "local_model_runtime_allowed",
    "remote_provider_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "runtime_behavior_allowed",
    "prerequisite_satisfied",
}
_FORBIDDEN_FIXTURE_KEYS = {
    "api_key",
    "access_token",
    "token",
    "secret",
    "credential",
    "dependency_spec",
    "optional_dependency_spec",
    "dependency_group_payload",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
    "provider_sdk_payload",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "payload",
    "data",
    "body",
    "request",
    "response",
    "model",
    "weights",
    "endpoint",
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
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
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


def test_vlm_package_dependency_review_plan_fixture_is_refs_only() -> None:
    fixture = valid_vlm_package_dependency_review_plan_ref_fixture_v1()

    validated = validate_vlm_package_dependency_review_plan_ref_v1(fixture)

    assert validated["candidate_kind"] == "document_vlm_candidate"
    assert validated["candidate_ref"] == "deepseek_ocr_2_dependency_review_candidate_ref"
    assert validated["dependency_install_allowed"] is False
    assert validated["optional_dependency_allowed"] is False
    assert validated["root_pyproject_change_allowed"] is False
    assert validated["uv_lock_change_allowed"] is False
    assert validated["package_pyproject_change_allowed"] is False
    assert validated["provider_sdk_allowed"] is False
    assert validated["local_model_runtime_allowed"] is False
    assert validated["remote_provider_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert validated["runtime_behavior_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_dependency_prerequisite_fixture_is_refs_only() -> None:
    fixture = valid_vlm_package_dependency_prerequisite_ref_fixture_v1()

    validated = validate_vlm_package_dependency_prerequisite_ref_v1(fixture)

    assert validated["prerequisite_kind"] == "provider_plan_qa_passed"
    assert validated["prerequisite_satisfied"] is False
    assert (
        validated.get("dependency_review_plan_ref")
        == "vlm_package_dependency_deepseek_ocr_2_review_plan_ref"
    )
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_dependency_gate_fixture_is_false_only() -> None:
    fixture = valid_vlm_package_dependency_gate_fixture_v1()

    validated = validate_vlm_package_dependency_gate_v1(fixture)

    assert validated["decision_kind"] == "review_required"
    assert validated["dependency_install_allowed"] is False
    assert validated["optional_dependency_allowed"] is False
    assert validated["root_pyproject_change_allowed"] is False
    assert validated["uv_lock_change_allowed"] is False
    assert validated["package_pyproject_change_allowed"] is False
    assert validated["provider_sdk_allowed"] is False
    assert validated["local_model_runtime_allowed"] is False
    assert validated["remote_provider_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert validated["runtime_behavior_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_package_dependency_boundary_set_fixture_stays_planning_only() -> None:
    fixture = valid_vlm_package_dependency_boundary_set_fixture_v1()

    validated = validate_vlm_package_dependency_boundary_set_v1(fixture)

    candidate_refs = {plan["candidate_ref"] for plan in validated["dependency_review_plans"]}
    assert "deepseek_ocr_2_dependency_review_candidate_ref" in candidate_refs
    assert "torch_dependency_review_candidate_ref" in candidate_refs
    assert "transformers_dependency_review_candidate_ref" in candidate_refs
    assert "vllm_dependency_review_candidate_ref" in candidate_refs
    assert "paddleocr_ocr_layout_dependency_review_candidate_ref" in candidate_refs
    assert all(
        plan["dependency_install_allowed"] is False for plan in validated["dependency_review_plans"]
    )
    assert all(
        plan["model_download_allowed"] is False for plan in validated["dependency_review_plans"]
    )
    assert all(
        plan["gpu_runtime_allowed"] is False for plan in validated["dependency_review_plans"]
    )
    assert all(
        gate["dependency_install_allowed"] is False for gate in validated["dependency_gates"]
    )
    assert all(gate["model_download_allowed"] is False for gate in validated["dependency_gates"])
    assert all(gate["gpu_runtime_allowed"] is False for gate in validated["dependency_gates"])
    prerequisites = validated.get("prerequisites", [])
    assert all(prerequisite["prerequisite_satisfied"] is False for prerequisite in prerequisites)
    assert not _contains_forbidden_fixture_data(fixture)
