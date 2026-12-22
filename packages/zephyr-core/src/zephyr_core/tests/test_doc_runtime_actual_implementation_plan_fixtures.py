from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import cast

import pytest

from zephyr_core.contracts.v2.doc_runtime_actual_implementation_plan_contracts import (
    validate_api_and_shell_actual_implementation_plan_ref_v1,
    validate_benchmark_actual_implementation_plan_ref_v1,
    validate_doc_runtime_actual_implementation_plan_boundary_set_v1,
    validate_doc_runtime_actual_implementation_plan_gate_v1,
    validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1,
    validate_doc_runtime_actual_implementation_plan_surface_ref_v1,
    validate_ocr_actual_implementation_plan_ref_v1,
    validate_output_actual_implementation_plan_ref_v1,
    validate_parser_actual_implementation_plan_ref_v1,
    validate_partition_actual_implementation_plan_ref_v1,
    validate_provider_model_actual_implementation_plan_ref_v1,
    validate_runtime_handoff_actual_implementation_plan_ref_v1,
    validate_vlm_actual_implementation_plan_ref_v1,
)
from zephyr_core.contracts.v2.doc_runtime_actual_implementation_plan_fixtures import (
    valid_api_and_shell_actual_implementation_plan_ref_fixture_v1,
    valid_benchmark_actual_implementation_plan_ref_fixture_v1,
    valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1,
    valid_doc_runtime_actual_implementation_plan_gate_fixture_v1,
    valid_doc_runtime_actual_implementation_plan_release_gate_ref_fixture_v1,
    valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1,
    valid_ocr_actual_implementation_plan_ref_fixture_v1,
    valid_output_actual_implementation_plan_ref_fixture_v1,
    valid_parser_actual_implementation_plan_ref_fixture_v1,
    valid_partition_actual_implementation_plan_ref_fixture_v1,
    valid_provider_model_actual_implementation_plan_ref_fixture_v1,
    valid_runtime_handoff_actual_implementation_plan_ref_fixture_v1,
    valid_vlm_actual_implementation_plan_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FALSE_ONLY_FIELDS = {
    "actual_implementation_allowed",
    "actual_implementation_started",
    "runtime_enablement_allowed",
    "document_runtime_allowed",
    "parser_runtime_allowed",
    "partition_runtime_allowed",
    "unstructured_call_allowed",
    "ocr_runtime_allowed",
    "paddleocr_call_allowed",
    "vlm_runtime_allowed",
    "local_document_vlm_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "hybrid_worker_runtime_allowed",
    "benchmark_runner_allowed",
    "dataset_access_allowed",
    "scoring_allowed",
    "measurement_allowed",
    "output_implementation_allowed",
    "elements_jsonl_output_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
    "route_runtime_allowed",
    "orchestration_runtime_allowed",
    "production_acceptance_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "worker_pool_runtime_allowed",
    "queue_runtime_allowed",
    "scheduler_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
    "sync_runtime_allowed",
    "event_bus_allowed",
    "message_queue_allowed",
    "stream_processor_allowed",
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "connector_runtime_allowed",
    "connector_execution_allowed",
    "source_ingestion_allowed",
    "destination_write_allowed",
    "plat_shell_runtime_allowed",
    "public_api_runtime_allowed",
    "http_route_allowed",
    "graphql_route_allowed",
    "web_ui_allowed",
    "dashboard_allowed",
    "account_runtime_allowed",
    "tenant_runtime_allowed",
    "billing_runtime_allowed",
    "commercial_runtime_allowed",
    "auth_runtime_allowed",
    "credential_access_allowed",
    "dependency_install_allowed",
    "package_creation_allowed",
}
_REQUIRED_PREREQUISITES = {
    "p6k_doc_runtime_actual_implementation_planning_gate_ref",
    "p6k_doc_runtime_implementation_lock_qa1_ref",
    "p6k_doc_runtime_implementation_lock1_manifest_ref",
    "p6k_doc_runtime_implementation_qa1_ref",
    "p6k_doc_runtime_implementation1_matrix_ref",
    "p6k_doc_runtime_implementation_plan_qa1_ref",
    "p6k_doc_runtime_implementation_plan1_contract_ref",
    "p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_ref",
    "p6k_doc_runtime_readiness_lock_qa1_ref",
    "p6k_doc_runtime_readiness_lock1_manifest_ref",
}
_FORBIDDEN_FIXTURE_FIELDS = {
    "actual_implementation_payload",
    "implementation_payload",
    "runtime_design_payload",
    "document_runtime_payload",
    "parser_runtime_payload",
    "partition_runtime_payload",
    "unstructured_payload",
    "unstructured_response",
    "ocr_runtime_payload",
    "paddleocr_payload",
    "layout_payload",
    "vlm_runtime_payload",
    "local_document_vlm_payload",
    "provider_request",
    "provider_response",
    "model_input",
    "model_output",
    "model_weights",
    "model_checkpoint",
    "gpu_payload",
    "source_document_payload",
    "destination_artifact_payload",
    "parsed_document_output",
    "elements_jsonl_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "credential",
    "api_key",
    "token",
    "secret",
    "endpoint_url",
    "download_url",
    "clone_url",
    "file_path",
    "local_path",
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "package_creation",
    "payload",
    "body",
    "data",
    "request",
    "response",
}


def _walk(value: object) -> list[object]:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        return list(mapping.keys()) + list(mapping.values())
    if isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        return list(cast("Sequence[object]", value))
    return []


def _assert_no_forbidden_material(value: object) -> None:
    pending: list[object] = [value]
    while pending:
        current = pending.pop()
        if isinstance(current, str):
            assert "://" not in current
            assert "\\" not in current
        if isinstance(current, Mapping):
            mapping = cast("Mapping[object, object]", current)
            assert not (_FORBIDDEN_FIXTURE_FIELDS & {str(key) for key in mapping})
        pending.extend(_walk(cast("object", current)))


def test_doc_runtime_actual_implementation_fixture_refs_validate() -> None:
    validate_doc_runtime_actual_implementation_plan_surface_ref_v1(
        valid_doc_runtime_actual_implementation_plan_surface_ref_fixture_v1()
    )
    validate_parser_actual_implementation_plan_ref_v1(
        valid_parser_actual_implementation_plan_ref_fixture_v1()
    )
    validate_partition_actual_implementation_plan_ref_v1(
        valid_partition_actual_implementation_plan_ref_fixture_v1()
    )
    validate_ocr_actual_implementation_plan_ref_v1(
        valid_ocr_actual_implementation_plan_ref_fixture_v1()
    )
    validate_vlm_actual_implementation_plan_ref_v1(
        valid_vlm_actual_implementation_plan_ref_fixture_v1()
    )
    validate_provider_model_actual_implementation_plan_ref_v1(
        valid_provider_model_actual_implementation_plan_ref_fixture_v1()
    )
    validate_output_actual_implementation_plan_ref_v1(
        valid_output_actual_implementation_plan_ref_fixture_v1()
    )
    validate_benchmark_actual_implementation_plan_ref_v1(
        valid_benchmark_actual_implementation_plan_ref_fixture_v1()
    )
    validate_runtime_handoff_actual_implementation_plan_ref_v1(
        valid_runtime_handoff_actual_implementation_plan_ref_fixture_v1()
    )
    validate_api_and_shell_actual_implementation_plan_ref_v1(
        valid_api_and_shell_actual_implementation_plan_ref_fixture_v1()
    )
    validate_doc_runtime_actual_implementation_plan_release_gate_ref_v1(
        valid_doc_runtime_actual_implementation_plan_release_gate_ref_fixture_v1()
    )
    validate_doc_runtime_actual_implementation_plan_gate_v1(
        valid_doc_runtime_actual_implementation_plan_gate_fixture_v1()
    )
    validate_doc_runtime_actual_implementation_plan_boundary_set_v1(
        valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1()
    )


def test_doc_runtime_actual_implementation_fixture_gates_are_false_only() -> None:
    gate = valid_doc_runtime_actual_implementation_plan_gate_fixture_v1()
    gate_mapping = cast("Mapping[str, object]", gate)
    for field in _FALSE_ONLY_FIELDS:
        assert gate_mapping[field] is False
    assert gate["prerequisite_satisfied"] is False


def test_doc_runtime_actual_implementation_fixtures_are_refs_only_and_material_free() -> None:
    boundary = valid_doc_runtime_actual_implementation_plan_boundary_set_fixture_v1()
    _assert_no_forbidden_material(boundary)
    gate = valid_doc_runtime_actual_implementation_plan_gate_fixture_v1()
    assert set(gate["prerequisite_refs"]) == _REQUIRED_PREREQUISITES
    assert gate["actual_implementation_allowed"] is False
    assert gate["actual_implementation_started"] is False
    assert gate["runtime_enablement_allowed"] is False
    assert gate["package_creation_allowed"] is False
