from __future__ import annotations

import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_doc_runtime_implementation1_matrix.json"
_REPORT_PATH = "validation/p6k_doc_runtime_implementation1_report.json"
_PLAN_REPORT_PATH = "validation/p6k_doc_runtime_implementation_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_doc_runtime_implementation_plan_qa1_report.json"
_POST_LOCK_GATE_REPORT_PATH = (
    "validation/p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_report.json"
)
_VLM_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src/zephyr_vlm"
_VLM_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_TOP_REFS = {
    "doc_runtime_implementation_plan_contract_ref": (
        "p6k_doc_runtime_implementation_plan1_contract_ref"
    ),
    "doc_runtime_implementation_plan_qa_ref": "p6k_doc_runtime_implementation_plan_qa1_ref",
    "post_lock_planning_gate_ref": (
        "p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_ref"
    ),
    "readiness_lock_qa_ref": "p6k_doc_runtime_readiness_lock_qa1_ref",
    "readiness_lock_manifest_ref": "p6k_doc_runtime_readiness_lock1_manifest_ref",
    "doc_runtime_readiness_matrix_qa_ref": "p6k_doc_runtime_readiness_qa1_ref",
    "job_worker_public_status_qa_ref": "p6k_job_worker_public_status_qa1_ref",
    "it_stream_public_sync_qa_ref": "p6k_it_stream_public_sync_qa1_ref",
    "source_destination_public_view_qa_ref": "p6k_src_dest_public_view_qa1_ref",
    "route_capability_matrix_ref": "p6k_route_capability1_matrix_ref",
    "doc_runtime_orchestration_qa_ref": "p6k_doc_runtime_orchestration_qa1_ref",
    "production_acceptance_qa_ref": "p6k_production_acceptance_qa1_ref",
    "plat_public_contract_matrix1_ref": "p6k_plat_public_contract1_matrix_ref",
    "plat_public_contract_matrix2_ref": "p6k_plat_public_contract2_matrix_ref",
}
_ROW_GROUPS = {
    "surface_rows",
    "parser_partition_rows",
    "ocr_rows",
    "vlm_provider_rows",
    "output_rows",
    "benchmark_rows",
    "handoff_rows",
    "api_shell_product_rows",
    "release_gate_rows",
    "prerequisite_rows",
}
_REQUIRED_ROW_REFS = {
    "document_runtime_implementation_candidate_ref",
    "parser_adapter_implementation_candidate_ref",
    "partition_pipeline_implementation_candidate_ref",
    "unstructured_adapter_implementation_candidate_ref",
    "ocr_adapter_implementation_candidate_ref",
    "paddleocr_ocr_layout_implementation_candidate_ref",
    "vlm_adapter_implementation_candidate_ref",
    "local_document_vlm_implementation_candidate_ref",
    "deepseek_ocr_vlm_provider_implementation_candidate_ref",
    "provider_model_implementation_candidate_ref",
    "public_output_implementation_candidate_ref",
    "public_element_output_boundary_implementation_candidate_ref",
    "markdown_derived_export_implementation_candidate_ref",
    "benchmark_dataset_implementation_candidate_ref",
    "scoring_implementation_candidate_ref",
    "runtime_handoff_implementation_candidate_ref",
    "route_orchestration_handoff_implementation_candidate_ref",
    "job_worker_handoff_implementation_candidate_ref",
    "source_destination_handoff_implementation_candidate_ref",
    "it_stream_sync_handoff_implementation_candidate_ref",
    "api_shell_product_handoff_implementation_candidate_ref",
    "qa_ci_release_gate_candidate_ref",
    "doc_runtime_implementation_plan_contract_handoff_ref_candidate_ref",
    "doc_runtime_implementation_plan_qa_handoff_ref_candidate_ref",
    "post_lock_planning_gate_handoff_ref_candidate_ref",
    "readiness_lock_qa_handoff_ref_candidate_ref",
    "readiness_lock_manifest_handoff_ref_candidate_ref",
    "doc_runtime_readiness_matrix_qa_handoff_ref_candidate_ref",
    "job_worker_public_status_qa_handoff_ref_candidate_ref",
    "it_stream_public_sync_qa_handoff_ref_candidate_ref",
    "source_destination_public_view_qa_handoff_ref_candidate_ref",
    "route_capability_matrix_handoff_ref_candidate_ref",
    "doc_runtime_orchestration_qa_handoff_ref_candidate_ref",
    "production_acceptance_qa_handoff_ref_candidate_ref",
    "plat_public_contract_matrix1_handoff_ref_candidate_ref",
    "plat_public_contract_matrix2_handoff_ref_candidate_ref",
}
_ROW_REQUIRED_FIELDS = {
    "row_ref",
    "row_kind",
    "surface_kind",
    "entity_kind",
    "capability_kind",
    "projection_kind",
    "state_kind",
    "decision_kind",
    "review_status",
    "prerequisite_refs",
    "rationale",
    "required_future_reviews",
    *_TOP_REFS,
}
_GATE_FIELDS = {
    "implementation_allowed",
    "implementation_started",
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
    "prerequisite_satisfied",
}
_TOP_FALSE_FLAGS = {
    "document_runtime_enabled",
    "parser_runtime_enabled",
    "partition_runtime_enabled",
    "unstructured_call_enabled",
    "ocr_runtime_enabled",
    "paddleocr_call_enabled",
    "vlm_runtime_enabled",
    "local_document_vlm_enabled",
    "provider_call_enabled",
    "model_connection_enabled",
    "model_download_enabled",
    "gpu_runtime_enabled",
    "hybrid_worker_runtime_enabled",
    "benchmark_runner_enabled",
    "benchmark_dataset_enabled",
    "benchmark_scoring_enabled",
    "measurement_output_enabled",
    "output_implementation_enabled",
    "elements_jsonl_output_enabled",
    "parsed_output_added",
    "markdown_output_added",
    "route_runtime_enabled",
    "orchestration_runtime_enabled",
    "production_acceptance_runtime_enabled",
    "job_runtime_enabled",
    "worker_runtime_enabled",
    "worker_pool_runtime_enabled",
    "queue_runtime_enabled",
    "scheduler_runtime_enabled",
    "cache_runtime_enabled",
    "backpressure_runtime_enabled",
    "it_stream_runtime_enabled",
    "sync_runtime_enabled",
    "event_bus_enabled",
    "message_queue_enabled",
    "stream_processor_enabled",
    "source_runtime_enabled",
    "destination_runtime_enabled",
    "connector_runtime_enabled",
    "connector_execution_enabled",
    "source_ingestion_enabled",
    "destination_write_enabled",
    "plat_shell_runtime_enabled",
    "public_api_runtime_enabled",
    "http_route_enabled",
    "graphql_route_enabled",
    "web_ui_enabled",
    "dashboard_enabled",
    "account_runtime_enabled",
    "tenant_runtime_enabled",
    "billing_runtime_enabled",
    "commercial_runtime_enabled",
    "auth_runtime_enabled",
}
_REPORT_FALSE_FLAGS = {
    "document_runtime_added",
    "parser_runtime_added",
    "partition_runtime_added",
    "unstructured_call_added",
    "ocr_runtime_added",
    "paddleocr_call_added",
    "vlm_runtime_added",
    "local_document_vlm_added",
    "provider_call_added",
    "model_connection_added",
    "model_weights_downloaded",
    "gpu_runtime_enabled",
    "hybrid_worker_runtime_added",
    "route_runtime_added",
    "orchestration_runtime_added",
    "production_acceptance_runtime_added",
    "job_runtime_added",
    "worker_runtime_added",
    "worker_pool_runtime_added",
    "queue_runtime_added",
    "scheduler_runtime_added",
    "cache_runtime_added",
    "backpressure_runtime_added",
    "it_stream_runtime_added",
    "sync_runtime_added",
    "event_bus_added",
    "message_queue_added",
    "stream_processor_added",
    "source_runtime_added",
    "destination_runtime_added",
    "connector_runtime_added",
    "connector_execution_added",
    "source_ingestion_added",
    "destination_write_added",
    "plat_shell_runtime_added",
    "public_api_runtime_added",
    "http_route_added",
    "graphql_route_added",
    "web_ui_added",
    "dashboard_added",
    "account_runtime_added",
    "tenant_runtime_added",
    "billing_runtime_added",
    "commercial_runtime_added",
    "auth_runtime_added",
    "benchmark_runner_added",
    "benchmark_dataset_added",
    "benchmark_scoring_added",
    "measurement_output_added",
    "dependency_changed",
    "root_pyproject_changed",
    "uv_lock_changed",
    "packages_zephyr_vlm_changed",
    "runtime_py_changed",
    "zephyr_ocr_package_created",
    "parsed_document_output_added",
    "elements_jsonl_output_added",
    "markdown_output_added",
    "account_web_billing_commercial_logic_added",
    "commercial_logic_added",
}
_ALLOWED_DECISIONS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_implementation_plan_review",
    "requires_runtime_design_review",
    "requires_parser_review",
    "requires_partition_review",
    "requires_ocr_review",
    "requires_vlm_review",
    "requires_provider_model_review",
    "requires_output_contract_review",
    "requires_benchmark_review",
    "requires_api_shell_product_review",
    "requires_route_orchestration_review",
    "requires_job_worker_handoff_review",
    "requires_source_destination_review",
    "requires_it_stream_sync_review",
    "requires_shell_boundary_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
}
_FORBIDDEN_POSITIVE_VALUES = {
    "approved",
    "allowed",
    "enabled",
    "installed",
    "ready",
    "safe",
    "public_ready",
    "shell_ready",
    "api_ready",
    "release_ready",
    "production_ready",
    "runtime_ready",
    "implementation_ready",
    "implementation_approved",
    "runtime_enablement_approved",
    "document_runtime_ready",
    "parser_ready",
    "ocr_ready",
    "vlm_ready",
    "provider_ready",
    "model_ready",
    "gpu_ready",
    "output_ready",
    "job_ready",
    "worker_ready",
    "queue_ready",
}
_MATERIAL_KEYS = {
    "implementation_payload",
    "implementation_plan_payload",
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
    "route_execution_payload",
    "orchestration_runtime_config",
    "production_acceptance_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "queue_runtime_payload",
    "scheduler_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
    "sync_runtime_payload",
    "event_bus_payload",
    "message_queue_payload",
    "stream_processor_payload",
    "source_connector_payload",
    "destination_connector_payload",
    "connector_execution_payload",
    "source_ingestion_payload",
    "destination_write_payload",
    "api_server_payload",
    "http_route_payload",
    "graphql_route_payload",
    "request_payload",
    "response_payload",
    "web_payload",
    "dashboard_payload",
    "account_payload",
    "tenant_payload",
    "billing_payload",
    "commercial_payload",
    "auth_payload",
    "session_payload",
    "permission_payload",
    "credential",
    "api_key",
    "token",
    "secret",
    "endpoint_url",
    "download_url",
    "clone_url",
    "file_path",
    "local_path",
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
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}


def _read_json(path: str) -> Mapping[str, object]:
    with open(path, encoding="utf-8") as file:
        value = json.load(file)
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


def _walk(value: object) -> list[object]:
    found: list[object] = [value]
    if isinstance(value, Mapping):
        for key, nested in cast("Mapping[object, object]", value).items():
            found.append(key)
            found.extend(_walk(nested))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            found.extend(_walk(nested))
    return found


def _rows(matrix: Mapping[str, object]) -> list[Mapping[str, object]]:
    rows: list[Mapping[str, object]] = []
    for group in _ROW_GROUPS:
        group_value = matrix[group]
        assert isinstance(group_value, list), group
        rows.extend(cast("list[Mapping[str, object]]", group_value))
    return rows


def test_doc_runtime_implementation_matrix_json_exists_and_is_valid() -> None:
    matrix = _read_json(_MATRIX_PATH)
    assert matrix["phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION1"
    assert matrix["baseline_sha"] == "6daa493ade5dec4126a0e9f3c6303da47858dd01"
    assert matrix["matrix_type"] == "static_doc_runtime_implementation_planning_decision_matrix"
    assert matrix["latest_completed_phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN-QA1"
    assert matrix["known_unrelated_dirty_workspace_ignored"] is True
    assert matrix["implementation_planning_only"] is True
    assert matrix["implementation_not_approved"] is True
    assert matrix["implementation_not_started"] is True
    assert matrix["runtime_enablement_not_approved"] is True
    assert matrix["positive_implementation_claims_absent"] is True
    for key, value in _TOP_REFS.items():
        assert matrix[key] == value
    for key in _TOP_FALSE_FLAGS:
        assert matrix[key] is False, key


def test_doc_runtime_implementation_required_rows_and_refs() -> None:
    matrix = _read_json(_MATRIX_PATH)
    rows = _rows(matrix)
    assert {row["row_ref"] for row in rows} == _REQUIRED_ROW_REFS
    for row in rows:
        assert set(row) >= _ROW_REQUIRED_FIELDS
        assert set(cast("list[str]", row["prerequisite_refs"])) == set(_TOP_REFS.values())
        for key, value in _TOP_REFS.items():
            assert row[key] == value


def test_doc_runtime_implementation_rows_are_planning_only_and_false_gated() -> None:
    matrix = _read_json(_MATRIX_PATH)
    for row in _rows(matrix):
        assert row["decision_kind"] in _ALLOWED_DECISIONS
        assert row["review_status"] in _ALLOWED_DECISIONS
        for key in _GATE_FIELDS:
            assert row[key] is False, f"{row['row_ref']}:{key}"


def test_doc_runtime_implementation_candidate_boundaries_are_preserved() -> None:
    matrix = _read_json(_MATRIX_PATH)
    by_ref = {str(row["row_ref"]): row for row in _rows(matrix)}
    assert (
        by_ref["paddleocr_ocr_layout_implementation_candidate_ref"]["capability_kind"]
        == "ocr_plan_only"
    )
    assert by_ref["paddleocr_ocr_layout_implementation_candidate_ref"]["surface_kind"] != (
        "vlm_implementation_plan_surface"
    )
    assert by_ref["deepseek_ocr_vlm_provider_implementation_candidate_ref"]["capability_kind"] == (
        "provider_model_plan_only"
    )
    assert "not OCRAgent implementations" in str(
        by_ref["deepseek_ocr_vlm_provider_implementation_candidate_ref"]["rationale"]
    )
    assert matrix["public_element_canonical_output_preserved"] is True
    assert matrix["markdown_future_derived_export_only"] is True
    assert matrix["paddleocr_ocr_layout_boundary_preserved"] is True
    assert matrix["deepseek_ocr_vlm_provider_boundary_preserved"] is True


def test_doc_runtime_implementation_matrix_has_no_positive_values_or_material_fields() -> None:
    matrix = _read_json(_MATRIX_PATH)
    string_values = {value for value in _walk(matrix) if isinstance(value, str)}
    assert string_values.isdisjoint(_FORBIDDEN_POSITIVE_VALUES)
    mapping_keys = {value for value in _walk(matrix) if isinstance(value, str)}
    assert mapping_keys.isdisjoint(_MATERIAL_KEYS)


def test_doc_runtime_implementation_report_consistency() -> None:
    report = _read_json(_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION1"
    assert report["baseline_sha"] == "6daa493ade5dec4126a0e9f3c6303da47858dd01"
    for key in (
        "doc_runtime_implementation_matrix_added",
        "doc_runtime_implementation_tests_added",
        "doc_runtime_implementation_doc_added",
        "implementation_planning_only",
        "implementation_not_approved",
        "implementation_not_started",
        "runtime_enablement_not_approved",
        "positive_implementation_claims_absent",
        "document_runtime_implementation_refs_only",
        "parser_implementation_refs_only",
        "partition_implementation_refs_only",
        "ocr_implementation_refs_only",
        "vlm_implementation_refs_only",
        "provider_model_implementation_refs_only",
        "output_implementation_refs_only",
        "benchmark_implementation_refs_only",
        "runtime_handoff_implementation_refs_only",
        "api_shell_product_handoff_refs_only",
        "doc_runtime_implementation_gates_false_only",
        "doc_runtime_implementation_plan_contract_ref_only",
        "doc_runtime_implementation_plan_qa_ref_only",
        "post_lock_planning_gate_ref_only",
        "readiness_lock_qa_ref_only",
        "readiness_lock_manifest_ref_only",
        "public_element_canonical_output_preserved",
        "markdown_future_derived_export_only",
        "paddleocr_ocr_layout_boundary_preserved",
        "deepseek_ocr_vlm_provider_boundary_preserved",
    ):
        assert report[key] is True, key
    for key in _REPORT_FALSE_FLAGS:
        assert report[key] is False, key
    assert report["ideal_kernel_route_health"] == "healthy"
    assert report["followups"] == ["P6K-DOC-RUNTIME-IMPLEMENTATION-QA1"]


def test_existing_plan_and_gate_reports_remain_consistent() -> None:
    plan = _read_json(_PLAN_REPORT_PATH)
    plan_qa = _read_json(_PLAN_QA_REPORT_PATH)
    gate = _read_json(_POST_LOCK_GATE_REPORT_PATH)
    assert plan["phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1"
    assert plan_qa["phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN-QA1"
    assert gate["phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK2-OR-IMPLEMENTATION-PLANNING-GATE"
    for artifact in (plan, plan_qa):
        assert (
            artifact.get("implementation_planning_only") is True
            or artifact.get("implementation_planning_only_verified") is True
        )
        assert (
            artifact.get("implementation_not_approved") is True
            or artifact.get("implementation_not_approved_verified") is True
        )
        assert (
            artifact.get("implementation_not_started") is True
            or artifact.get("implementation_not_started_verified") is True
        )
        assert (
            artifact.get("runtime_enablement_not_approved") is True
            or artifact.get("runtime_enablement_not_approved_verified") is True
        )
        for key in _REPORT_FALSE_FLAGS:
            if key in artifact:
                assert artifact[key] is False, key
        assert artifact["ideal_kernel_route_health"] == "healthy"
    assert gate["selected_next_route_decision"] == "requires_implementation_planning_gate"
    assert gate["runtime_enablement_not_approved"] is True
    assert gate["implementation_not_started"] is True
    assert gate["implementation_planning_only"] is True
    assert gate["ideal_kernel_route_health"] == "healthy"


def test_doc_runtime_implementation_package_and_output_absence_invariants() -> None:
    assert not os.path.exists("packages/zephyr-ocr")
    with open(_VLM_PYPROJECT_PATH, "rb") as file:
        vlm_pyproject = tomllib.load(file)
    assert vlm_pyproject["project"]["dependencies"] == []
    source_names = {
        name
        for name in os.listdir(_VLM_SOURCE_ROOT)
        if name != "__pycache__" and not name.endswith(".egg-info")
    }
    assert source_names == {"__init__.py", "py.typed", "runtime.py"}
    with open(_VLM_RUNTIME_PATH, encoding="utf-8") as file:
        runtime_text = file.read()
    assert 'RUNTIME_SKELETON_STATUS: Final[str] = "skeleton_only"' in runtime_text
    assert "RUNTIME_READY: Final[bool] = False" in runtime_text
    assert "PROVIDER_CALL_AVAILABLE: Final[bool] = False" in runtime_text


def test_no_new_doc_runtime_material_files_exist() -> None:
    forbidden_paths = [
        "packages/zephyr-core/src/zephyr_core/doc_runtime",
        "packages/zephyr-core/src/zephyr_core/document_runtime",
        "packages/zephyr-core/src/zephyr_core/parser_runtime",
        "packages/zephyr-core/src/zephyr_core/ocr_runtime",
        "packages/zephyr-core/src/zephyr_core/vlm_runtime",
        "packages/zephyr-core/src/zephyr_core/provider_runtime",
        "packages/zephyr-core/src/zephyr_core/model_runtime",
        "packages/zephyr-core/src/zephyr_core/public_api_runtime",
        "packages/zephyr-core/src/zephyr_core/benchmark_runtime",
    ]
    for path in forbidden_paths:
        assert not os.path.exists(path), path
