from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.route_capability_plan_contracts import (
    validate_route_capability_boundary_set_v1,
    validate_route_capability_eligibility_ref_v1,
    validate_route_capability_fallback_policy_ref_v1,
    validate_route_capability_gate_v1,
    validate_route_capability_ref_v1,
    validate_route_capability_strategy_plan_ref_v1,
)
from zephyr_core.contracts.v2.route_capability_plan_fixtures import (
    valid_route_capability_boundary_set_fixture_v1,
    valid_route_capability_eligibility_ref_fixture_v1,
    valid_route_capability_fallback_policy_ref_fixture_v1,
    valid_route_capability_gate_fixture_v1,
    valid_route_capability_ref_fixture_v1,
    valid_route_capability_strategy_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "routing_runtime_allowed",
    "file_level_routing_allowed",
    "page_level_routing_allowed",
    "strategy_selection_allowed",
    "capability_evaluation_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "fast_runtime_allowed",
    "hi_res_runtime_allowed",
    "ocr_runtime_allowed",
    "vlm_runtime_allowed",
    "hybrid_runtime_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "prerequisite_satisfied",
}
_FORBIDDEN_FIXTURE_KEYS = {
    "document_bytes",
    "document_text",
    "page_image",
    "page_images",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "runtime_route_decision",
    "parser_execution_result",
    "route_execution_payload",
    "routing_engine_config",
    "parser_config",
    "runtime_config",
    "launch_config",
    "file_path",
    "local_path",
    "endpoint_url",
    "download_url",
    "clone_url",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "provider_response",
    "model_output",
    "source_execution_payload",
    "destination_execution_payload",
    "workflow_execution_payload",
    "job_execution_payload",
    "api_key",
    "access_token",
    "token",
    "secret",
    "credential",
    "payload",
    "body",
    "data",
    "request",
    "response",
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
    "document_bytes",
    "page_image",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "download_url",
    "endpoint_url",
    "local_path",
    "dependency_spec",
    "model_weights",
    "provider_response",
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


def test_route_capability_strategy_plan_fixture_is_refs_only() -> None:
    fixture = valid_route_capability_strategy_plan_ref_fixture_v1()

    validated = validate_route_capability_strategy_plan_ref_v1(fixture)

    assert validated["strategy_kind"] == "fast"
    assert validated["granularity_kind"] == "file_level"
    assert validated["routing_runtime_allowed"] is False
    assert validated["strategy_selection_allowed"] is False
    assert validated["dependency_install_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_route_capability_ref_fixture_is_refs_only() -> None:
    fixture = valid_route_capability_ref_fixture_v1()

    validated = validate_route_capability_ref_v1(fixture)

    assert validated["capability_kind"] == "text_extraction"
    assert validated["capability_evaluation_allowed"] is False
    assert validated["provider_call_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_route_capability_eligibility_fixture_is_false_only() -> None:
    fixture = valid_route_capability_eligibility_ref_fixture_v1()

    validated = validate_route_capability_eligibility_ref_v1(fixture)

    assert validated["prerequisite_kind"] == "dependency_review_qa_passed"
    assert validated["prerequisite_satisfied"] is False
    assert validated["file_level_routing_allowed"] is False
    assert validated["page_level_routing_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_route_capability_fallback_policy_fixture_is_planning_only() -> None:
    fixture = valid_route_capability_fallback_policy_ref_fixture_v1()

    validated = validate_route_capability_fallback_policy_ref_v1(fixture)

    assert validated["decision_kind"] == "requires_fallback_review"
    assert validated["fallback_execution_allowed"] is False
    assert validated["degradation_execution_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_route_capability_gate_fixture_is_false_only() -> None:
    fixture = valid_route_capability_gate_fixture_v1()

    validated = validate_route_capability_gate_v1(fixture)

    assert validated["decision_kind"] == "review_required"
    assert validated["prerequisite_satisfied"] is False
    assert validated["routing_runtime_allowed"] is False
    assert validated["provider_call_allowed"] is False
    assert validated["model_connection_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_route_capability_boundary_set_fixture_stays_planning_only() -> None:
    fixture = valid_route_capability_boundary_set_fixture_v1()

    validated = validate_route_capability_boundary_set_v1(fixture)

    strategy_kinds = {strategy["strategy_kind"] for strategy in validated["strategy_plans"]}
    granularity_kinds = {strategy["granularity_kind"] for strategy in validated["strategy_plans"]}
    capability_kinds = {capability["capability_kind"] for capability in validated["capabilities"]}
    assert {"fast", "hi_res", "ocr", "vlm", "hybrid"} <= strategy_kinds
    assert "file_level" in granularity_kinds
    assert "page_level_future" in granularity_kinds
    assert "ocr_text_extraction" in capability_kinds
    assert "vlm_image_understanding" in capability_kinds
    assert "hybrid_reconciliation" in capability_kinds
    assert all(
        strategy["routing_runtime_allowed"] is False for strategy in validated["strategy_plans"]
    )
    assert all(
        strategy["strategy_selection_allowed"] is False for strategy in validated["strategy_plans"]
    )
    assert all(
        capability["capability_evaluation_allowed"] is False
        for capability in validated["capabilities"]
    )
    assert all(gate["provider_call_allowed"] is False for gate in validated["gates"])
    assert not _contains_forbidden_fixture_data(fixture)
