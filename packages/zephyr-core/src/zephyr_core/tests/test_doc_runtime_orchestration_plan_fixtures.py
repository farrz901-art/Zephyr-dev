from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.doc_runtime_orchestration_plan_contracts import (
    validate_doc_runtime_orchestration_boundary_set_v1,
    validate_doc_runtime_orchestration_fallback_ref_v1,
    validate_doc_runtime_orchestration_gate_v1,
    validate_doc_runtime_orchestration_plan_ref_v1,
    validate_doc_runtime_orchestration_recovery_ref_v1,
    validate_doc_runtime_orchestration_worker_plan_ref_v1,
)
from zephyr_core.contracts.v2.doc_runtime_orchestration_plan_fixtures import (
    valid_doc_runtime_orchestration_boundary_set_fixture_v1,
    valid_doc_runtime_orchestration_fallback_ref_fixture_v1,
    valid_doc_runtime_orchestration_gate_fixture_v1,
    valid_doc_runtime_orchestration_plan_ref_fixture_v1,
    valid_doc_runtime_orchestration_recovery_ref_fixture_v1,
    valid_doc_runtime_orchestration_worker_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_KEYS = {
    "orchestration_runtime_allowed",
    "route_handoff_runtime_allowed",
    "strategy_preflight_allowed",
    "worker_dispatch_allowed",
    "artifact_collection_allowed",
    "normalization_handoff_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "recovery_execution_allowed",
    "fast_worker_allowed",
    "hi_res_worker_allowed",
    "ocr_worker_allowed",
    "vlm_worker_allowed",
    "hybrid_worker_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
    "prerequisite_satisfied",
}
_FORBIDDEN_FIXTURE_KEYS = {
    "document_bytes",
    "page_image",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "table_output",
    "route_execution_payload",
    "orchestration_runtime_config",
    "worker_dispatch_payload",
    "worker_result_payload",
    "artifact_payload",
    "normalization_payload",
    "fallback_execution_payload",
    "recovery_execution_payload",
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
    "parsed_document_output",
    "markdown_output",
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


def test_doc_runtime_orchestration_plan_fixture_is_refs_only() -> None:
    fixture = valid_doc_runtime_orchestration_plan_ref_fixture_v1()

    validated = validate_doc_runtime_orchestration_plan_ref_v1(fixture)

    assert validated["strategy_kind"] == "fast"
    assert validated["stage_kind"] == "route_handoff"
    assert validated["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert validated["orchestration_runtime_allowed"] is False
    assert validated["parsed_output_allowed"] is False
    assert validated["markdown_output_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_doc_runtime_orchestration_worker_fixture_is_refs_only() -> None:
    fixture = valid_doc_runtime_orchestration_worker_plan_ref_fixture_v1()

    validated = validate_doc_runtime_orchestration_worker_plan_ref_v1(fixture)

    assert validated["worker_kind"] == "fast_parser_worker_candidate"
    assert validated["worker_dispatch_allowed"] is False
    assert validated["fast_worker_allowed"] is False
    assert validated["provider_call_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_doc_runtime_orchestration_fallback_fixture_is_planning_only() -> None:
    fixture = valid_doc_runtime_orchestration_fallback_ref_fixture_v1()

    validated = validate_doc_runtime_orchestration_fallback_ref_v1(fixture)

    assert validated["failure_kind"] == "worker_unavailable"
    assert validated["fallback_execution_allowed"] is False
    assert validated["degradation_execution_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_doc_runtime_orchestration_recovery_fixture_is_planning_only() -> None:
    fixture = valid_doc_runtime_orchestration_recovery_ref_fixture_v1()

    validated = validate_doc_runtime_orchestration_recovery_ref_v1(fixture)

    assert validated["failure_kind"] == "partial_failure_risk"
    assert validated["recovery_execution_allowed"] is False
    assert validated["artifact_collection_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_doc_runtime_orchestration_gate_fixture_is_false_only() -> None:
    fixture = valid_doc_runtime_orchestration_gate_fixture_v1()

    validated = validate_doc_runtime_orchestration_gate_v1(fixture)

    assert validated["prerequisite_satisfied"] is False
    assert validated["model_connection_allowed"] is False
    assert validated["model_download_allowed"] is False
    assert validated["gpu_runtime_allowed"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_doc_runtime_orchestration_boundary_set_fixture_covers_worker_candidates() -> None:
    fixture = valid_doc_runtime_orchestration_boundary_set_fixture_v1()

    validated = validate_doc_runtime_orchestration_boundary_set_v1(fixture)

    strategies = {plan["strategy_kind"] for plan in validated["orchestration_plans"]}
    worker_kinds = {worker["worker_kind"] for worker in validated["worker_plans"]}
    assert {"fast", "hi_res", "ocr", "vlm", "hybrid", "degradation"} <= strategies
    assert {
        "fast_parser_worker_candidate",
        "hi_res_parser_worker_candidate",
        "ocr_worker_candidate",
        "vlm_worker_candidate",
        "hybrid_worker_candidate",
        "fallback_worker_candidate",
    } <= worker_kinds
    assert validated["fallback_refs"]
    assert validated["recovery_refs"]
    assert not _contains_forbidden_fixture_data(fixture)
