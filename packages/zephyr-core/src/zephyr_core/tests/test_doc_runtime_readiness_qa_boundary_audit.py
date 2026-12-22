from __future__ import annotations

import json
import os
import re
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_doc_runtime_readiness1_matrix.json"
_REPORT_PATH = "validation/p6k_doc_runtime_readiness1_report.json"
_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_READINESS1_BOUNDARY.md"
_QA_REPORT_PATH = "validation/p6k_doc_runtime_readiness_qa1_report.json"
_QA_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_READINESS_QA1_BOUNDARY_AUDIT.md"
_PLAN_REPORT_PATH = "validation/p6k_doc_runtime_readiness_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_doc_runtime_readiness_plan_qa1_report.json"
_JOB_WORKER_QA_REPORT_PATH = "validation/p6k_job_worker_public_status_qa1_report.json"
_IT_STREAM_QA_REPORT_PATH = "validation/p6k_it_stream_public_sync_qa1_report.json"
_SRC_DEST_QA_REPORT_PATH = "validation/p6k_src_dest_public_view_qa1_report.json"
_PLAT1_REPORT_PATH = "validation/p6k_plat_public_contract1_report.json"
_PLAT2_REPORT_PATH = "validation/p6k_plat_public_contract2_report.json"
_ROUTE_REPORT_PATH = "validation/p6k_route_capability_qa1_report.json"
_ORCHESTRATION_REPORT_PATH = "validation/p6k_doc_runtime_orchestration_qa1_report.json"
_ACCEPTANCE_REPORT_PATH = "validation/p6k_production_acceptance_qa1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_ROW_SECTIONS = (
    "surface_rows",
    "parser_partition_rows",
    "ocr_rows",
    "vlm_provider_rows",
    "handoff_rows",
    "public_output_rows",
    "release_gate_rows",
    "prerequisite_rows",
)
_REQUIRED_ROW_REFS = {
    "document_runtime_readiness_candidate_ref",
    "parser_readiness_review_candidate_ref",
    "partition_readiness_review_candidate_ref",
    "unstructured_readiness_review_candidate_ref",
    "ocr_readiness_review_candidate_ref",
    "paddleocr_ocr_layout_review_candidate_ref",
    "vlm_readiness_review_candidate_ref",
    "local_document_vlm_review_candidate_ref",
    "deepseek_ocr_vlm_provider_review_candidate_ref",
    "provider_model_readiness_review_candidate_ref",
    "route_capability_readiness_handoff_candidate_ref",
    "doc_orchestration_readiness_handoff_candidate_ref",
    "production_acceptance_readiness_handoff_candidate_ref",
    "job_worker_status_readiness_handoff_candidate_ref",
    "source_destination_readiness_handoff_candidate_ref",
    "it_stream_sync_readiness_handoff_candidate_ref",
    "public_output_readiness_review_candidate_ref",
    "public_element_output_boundary_review_candidate_ref",
    "markdown_derived_export_review_candidate_ref",
    "qa_ci_release_gate_candidate_ref",
    "shell_core_boundary_handoff_candidate_ref",
    "out_of_core_product_shell_boundary_candidate_ref",
    "doc_runtime_readiness_plan_contract_handoff_ref_candidate_ref",
    "doc_runtime_readiness_plan_qa_handoff_ref_candidate_ref",
    "doc_runtime_orchestration_qa_handoff_ref_candidate_ref",
    "production_acceptance_qa_handoff_ref_candidate_ref",
    "job_worker_public_status_qa_handoff_ref_candidate_ref",
    "it_stream_public_sync_qa_handoff_ref_candidate_ref",
    "source_destination_public_view_qa_handoff_ref_candidate_ref",
    "route_capability_matrix_handoff_ref_candidate_ref",
    "plat_public_contract_matrix1_handoff_ref_candidate_ref",
    "plat_public_contract_matrix2_handoff_ref_candidate_ref",
}
_EXPECTED_REFS = {
    "doc_runtime_readiness_plan_contract_ref": "p6k_doc_runtime_readiness_plan1_contract_ref",
    "doc_runtime_readiness_plan_qa_ref": "p6k_doc_runtime_readiness_plan_qa1_ref",
    "doc_runtime_orchestration_qa_ref": "p6k_doc_runtime_orchestration_qa1_ref",
    "production_acceptance_qa_ref": "p6k_production_acceptance_qa1_ref",
    "job_worker_public_status_qa_ref": "p6k_job_worker_public_status_qa1_ref",
    "it_stream_public_sync_qa_ref": "p6k_it_stream_public_sync_qa1_ref",
    "source_destination_public_view_qa_ref": "p6k_src_dest_public_view_qa1_ref",
    "route_capability_matrix_ref": "p6k_route_capability1_matrix_ref",
    "plat_public_contract_matrix1_ref": "p6k_plat_public_contract1_matrix_ref",
    "plat_public_contract_matrix2_ref": "p6k_plat_public_contract2_matrix_ref",
}
_TOP_LEVEL_FALSE_KEYS = {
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
    "benchmark_runner_enabled",
    "benchmark_dataset_enabled",
    "benchmark_scoring_enabled",
    "measurement_output_enabled",
    "parsed_output_added",
    "elements_jsonl_output_added",
    "markdown_output_added",
}
_FALSE_GATE_FIELDS = {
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
    "benchmark_runner_allowed",
    "dataset_access_allowed",
    "scoring_allowed",
    "measurement_allowed",
    "dependency_install_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
    "prerequisite_satisfied",
}
_ALLOWED_DECISIONS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_parser_review",
    "requires_partition_review",
    "requires_ocr_review",
    "requires_vlm_review",
    "requires_provider_model_review",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_job_worker_status_review",
    "requires_source_destination_review",
    "requires_it_stream_sync_review",
    "requires_output_contract_review",
    "requires_shell_boundary_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
}
_FORBIDDEN_READINESS_VALUES = {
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
    "document_runtime_ready",
    "parser_ready",
    "ocr_ready",
    "vlm_ready",
    "provider_ready",
    "model_ready",
    "gpu_ready",
    "job_ready",
    "worker_ready",
    "queue_ready",
}
_MATERIAL_KEYS = {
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
_REPORT_TRUE_FLAGS = {
    "known_unrelated_dirty_workspace_ignored",
    "doc_runtime_readiness_matrix_added",
    "doc_runtime_readiness_tests_added",
    "doc_runtime_readiness_doc_added",
    "readiness_review_planning_only",
    "positive_readiness_claims_absent",
    "document_runtime_readiness_refs_only",
    "parser_readiness_review_refs_only",
    "partition_readiness_review_refs_only",
    "ocr_readiness_review_refs_only",
    "vlm_readiness_review_refs_only",
    "provider_model_readiness_review_refs_only",
    "route_capability_readiness_handoff_refs_only",
    "doc_orchestration_readiness_handoff_refs_only",
    "production_acceptance_readiness_handoff_refs_only",
    "job_worker_status_readiness_handoff_refs_only",
    "source_destination_readiness_handoff_refs_only",
    "it_stream_sync_readiness_handoff_refs_only",
    "public_output_readiness_review_refs_only",
    "doc_runtime_readiness_gates_false_only",
    "doc_runtime_readiness_plan_contract_ref_only",
    "doc_runtime_readiness_plan_qa_ref_only",
    "job_worker_public_status_qa_ref_only",
    "doc_runtime_orchestration_qa_ref_only",
    "production_acceptance_qa_ref_only",
    "it_stream_public_sync_qa_ref_only",
    "source_destination_public_view_qa_ref_only",
    "route_capability_matrix_ref_only",
    "plat_public_contract_matrix1_ref_only",
    "plat_public_contract_matrix2_ref_only",
    "document_runtime_readiness_matrix_added",
    "parser_partition_readiness_matrix_added",
    "ocr_readiness_matrix_added",
    "vlm_provider_readiness_matrix_added",
    "handoff_readiness_matrix_added",
    "public_output_readiness_matrix_added",
    "release_gate_matrix_added",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    "paddleocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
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
_QA_REPORT_TRUE_FLAGS = {
    "known_unrelated_dirty_workspace_ignored",
    "doc_runtime_readiness_matrix_audited",
    "readiness_review_planning_only_verified",
    "positive_readiness_claims_absent",
    "document_runtime_readiness_refs_only_verified",
    "parser_readiness_review_refs_only_verified",
    "partition_readiness_review_refs_only_verified",
    "ocr_readiness_review_refs_only_verified",
    "vlm_readiness_review_refs_only_verified",
    "provider_model_readiness_review_refs_only_verified",
    "route_capability_readiness_handoff_refs_only_verified",
    "doc_orchestration_readiness_handoff_refs_only_verified",
    "production_acceptance_readiness_handoff_refs_only_verified",
    "job_worker_status_readiness_handoff_refs_only_verified",
    "source_destination_readiness_handoff_refs_only_verified",
    "it_stream_sync_readiness_handoff_refs_only_verified",
    "public_output_readiness_review_refs_only_verified",
    "doc_runtime_readiness_gates_false_only_verified",
    "doc_runtime_readiness_plan_contract_ref_only_verified",
    "doc_runtime_readiness_plan_qa_ref_only_verified",
    "job_worker_public_status_qa_ref_only_verified",
    "doc_runtime_orchestration_qa_ref_only_verified",
    "production_acceptance_qa_ref_only_verified",
    "it_stream_public_sync_qa_ref_only_verified",
    "source_destination_public_view_qa_ref_only_verified",
    "route_capability_matrix_ref_only_verified",
    "plat_public_contract_matrix1_ref_only_verified",
    "plat_public_contract_matrix2_ref_only_verified",
    "document_runtime_readiness_matrix_verified",
    "parser_partition_readiness_matrix_verified",
    "ocr_readiness_matrix_verified",
    "vlm_provider_readiness_matrix_verified",
    "handoff_readiness_matrix_verified",
    "public_output_readiness_matrix_verified",
    "release_gate_matrix_verified",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    "paddleocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
}
_FINDING_FIELDS = {
    "matrix_findings",
    "row_boundary_findings",
    "gate_findings",
    "readiness_claim_findings",
    "decision_boundary_findings",
    "material_field_findings",
    "runtime_drift_findings",
    "root_lock_package_findings",
    "output_boundary_findings",
    "egg_info_commit_findings",
    "existing_test_coverage_findings",
}
_RUNTIME_FORBIDDEN_PATH_MARKERS = {
    "document_runtime",
    "parser_runtime",
    "partition_runtime",
    "unstructured_call",
    "ocr_runtime",
    "paddleocr_call",
    "vlm_runtime",
    "local_document_vlm",
    "provider_model",
    "model_connection",
    "model_download",
    "gpu_runtime",
    "hybrid_worker",
    "route_runtime",
    "orchestration_runtime",
    "production_acceptance_runtime",
    "job_runtime",
    "worker_runtime",
    "worker_pool_runtime",
    "queue_runtime",
    "scheduler_runtime",
    "cache_runtime",
    "backpressure_runtime",
    "it_stream_runtime",
    "sync_runtime",
    "event_bus",
    "message_queue",
    "stream_processor",
    "source_runtime",
    "destination_runtime",
    "connector_runtime",
    "connector_execution",
    "plat_shell",
    "public_api",
    "api_server",
    "http_route",
    "graphql_route",
    "web_ui",
    "dashboard",
    "account_runtime",
    "billing_runtime",
    "commercial_runtime",
    "auth_runtime",
    "benchmark_runner",
    "benchmark_dataset",
    "benchmark_scoring",
}
_NEGATED_CLAIM_MARKERS = (
    "does not",
    "must not",
    "no ",
    "not ",
    "absent",
    "without",
    "never",
    "forbid",
)


def _read_text(path: str) -> str:
    with open(path, encoding="utf-8") as file:
        return file.read()


def _read_json(path: str) -> Mapping[str, object]:
    with open(path, encoding="utf-8") as file:
        value = json.load(file)
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


def _rows(matrix: Mapping[str, object]) -> list[Mapping[str, object]]:
    rows: list[Mapping[str, object]] = []
    for section in _ROW_SECTIONS:
        section_rows = matrix[section]
        assert isinstance(section_rows, Sequence)
        for row in cast("Sequence[object]", section_rows):
            assert isinstance(row, Mapping)
            rows.append(cast("Mapping[str, object]", row))
    return rows


def _walk(value: object) -> list[object]:
    found: list[object] = [value]
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        for key, nested in mapping.items():
            found.append(key)
            found.extend(_walk(nested))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            found.extend(_walk(nested))
    return found


def _iter_repo_files() -> list[str]:
    ignored_dirs = {".git", ".mypy_cache", ".pytest_cache", ".ruff_cache", "__pycache__"}
    files: list[str] = []
    for root, dirs, filenames in os.walk("."):
        dirs[:] = [
            directory
            for directory in dirs
            if directory not in ignored_dirs and not directory.endswith(".egg-info")
        ]
        for filename in filenames:
            path = os.path.join(root, filename).replace("\\", "/").lstrip("./")
            if ".egg-info/" not in path:
                files.append(path)
    return files


def _assert_no_positive_readiness_claims_in_text(text: str) -> None:
    for line in text.splitlines():
        normalized = line.lower()
        if not normalized.strip():
            continue
        for value in _FORBIDDEN_READINESS_VALUES:
            pattern = rf"(?<![-_A-Za-z]){re.escape(value)}(?![-_A-Za-z])"
            if re.search(pattern, normalized):
                assert any(marker in normalized for marker in _NEGATED_CLAIM_MARKERS), line


def test_doc_runtime_readiness_qa_matrix_artifact_validity() -> None:
    matrix = _read_json(_MATRIX_PATH)
    assert matrix["phase"] == "P6K-DOC-RUNTIME-READINESS1"
    assert matrix["matrix_type"] == "static_doc_runtime_readiness_decision_matrix"
    assert matrix["latest_completed_phase"] == "P6K-DOC-RUNTIME-READINESS-PLAN-QA1"
    assert matrix["known_unrelated_dirty_workspace_ignored"] is True
    assert matrix["readiness_review_planning_only"] is True
    assert matrix["positive_readiness_claims_absent"] is True
    for key, expected in _EXPECTED_REFS.items():
        assert matrix[key] == expected


def test_doc_runtime_readiness_qa_required_row_refs_exist() -> None:
    matrix = _read_json(_MATRIX_PATH)
    row_refs = {row["row_ref"] for row in _rows(matrix)}
    assert row_refs == _REQUIRED_ROW_REFS


def test_doc_runtime_readiness_qa_matrix_semantics_are_review_only() -> None:
    matrix = _read_json(_MATRIX_PATH)
    rows_by_ref = {str(row["row_ref"]): row for row in _rows(matrix)}
    assert matrix["readiness_review_planning_only"] is True
    assert matrix["positive_readiness_claims_absent"] is True
    for row_ref in (
        "document_runtime_readiness_candidate_ref",
        "parser_readiness_review_candidate_ref",
        "partition_readiness_review_candidate_ref",
        "unstructured_readiness_review_candidate_ref",
    ):
        row = rows_by_ref[row_ref]
        assert row["projection_kind"] in {"read_only_review_projection", "no_runtime_projection"}
        assert row["state_kind"] == "not_runtime_available"
    assert rows_by_ref["paddleocr_ocr_layout_review_candidate_ref"]["entity_kind"] == (
        "layout_ocr_candidate_ref"
    )
    for row_ref in (
        "ocr_readiness_review_candidate_ref",
        "paddleocr_ocr_layout_review_candidate_ref",
    ):
        assert rows_by_ref[row_ref]["capability_kind"] == "ocr_review_only"
    for row_ref in (
        "vlm_readiness_review_candidate_ref",
        "local_document_vlm_review_candidate_ref",
        "deepseek_ocr_vlm_provider_review_candidate_ref",
        "provider_model_readiness_review_candidate_ref",
    ):
        assert rows_by_ref[row_ref]["capability_kind"] in {
            "vlm_review_only",
            "provider_model_review_only",
        }
    deepseek = rows_by_ref["deepseek_ocr_vlm_provider_review_candidate_ref"]
    assert "LocalDocumentVLM" in str(deepseek["rationale"])
    assert "VLMProvider" in str(deepseek["rationale"])
    assert "not OCRAgent" in str(deepseek["rationale"])
    for row_ref in (
        "public_output_readiness_review_candidate_ref",
        "public_element_output_boundary_review_candidate_ref",
        "markdown_derived_export_review_candidate_ref",
    ):
        assert rows_by_ref[row_ref]["capability_kind"] == "output_contract_review_only"
    for row in _rows(matrix):
        refs = row["prerequisite_refs"]
        assert isinstance(refs, list)
        assert set(_EXPECTED_REFS.values()).issubset(cast("list[object]", refs))


def test_doc_runtime_readiness_qa_top_level_runtime_flags_are_false() -> None:
    matrix = _read_json(_MATRIX_PATH)
    for key in _TOP_LEVEL_FALSE_KEYS:
        assert matrix[key] is False, key


def test_doc_runtime_readiness_qa_row_gates_are_false() -> None:
    matrix = _read_json(_MATRIX_PATH)
    for row in _rows(matrix):
        for field in _FALSE_GATE_FIELDS:
            assert row[field] is False, (row["row_ref"], field)


def test_doc_runtime_readiness_qa_decisions_use_allowlist_only() -> None:
    matrix = _read_json(_MATRIX_PATH)
    for row in _rows(matrix):
        assert row["decision_kind"] in _ALLOWED_DECISIONS
        assert row["review_status"] in _ALLOWED_DECISIONS


def test_doc_runtime_readiness_qa_positive_readiness_claims_absent() -> None:
    matrix = _read_json(_MATRIX_PATH)
    report = _read_json(_REPORT_PATH)
    qa_report = _read_json(_QA_REPORT_PATH)
    doc = _read_text(_DOC_PATH)
    qa_doc = _read_text(_QA_DOC_PATH)
    structured_values = {
        value
        for artifact in (matrix, report, qa_report)
        for value in _walk(artifact)
        if isinstance(value, str)
    }
    assert structured_values.isdisjoint(_FORBIDDEN_READINESS_VALUES)
    _assert_no_positive_readiness_claims_in_text(doc)
    _assert_no_positive_readiness_claims_in_text(qa_doc)


def test_doc_runtime_readiness_qa_forbidden_material_fields_absent() -> None:
    matrix = _read_json(_MATRIX_PATH)
    report = _read_json(_REPORT_PATH)
    qa_report = _read_json(_QA_REPORT_PATH)
    values = {
        value
        for artifact in (matrix, report, qa_report)
        for value in _walk(artifact)
        if isinstance(value, str)
    }
    assert values.isdisjoint(_MATERIAL_KEYS)


def test_doc_runtime_readiness_qa_runtime_files_absent_from_core_boundary() -> None:
    files = _iter_repo_files()
    assert not os.path.exists("packages/zephyr-ocr")
    allowed_task_files = {
        _MATRIX_PATH,
        _REPORT_PATH,
        _DOC_PATH,
        _QA_REPORT_PATH,
        _QA_DOC_PATH,
        __file__.replace("\\", "/"),
    }
    suspicious = [
        path
        for path in files
        if path not in allowed_task_files
        and "/contracts/" not in path
        and "/tests/" not in path
        and path != _RUNTIME_PATH
        and any(
            marker in path.lower().replace("-", "_") for marker in _RUNTIME_FORBIDDEN_PATH_MARKERS
        )
        and path.startswith(("packages/zephyr-core/src/zephyr_core", "packages/zephyr-vlm"))
    ]
    assert suspicious == []


def test_doc_runtime_readiness_qa_root_lock_package_invariants() -> None:
    assert os.path.exists(_ROOT_PYPROJECT_PATH)
    assert os.path.exists(_UV_LOCK_PATH)
    with open(_PACKAGE_PYPROJECT_PATH, "rb") as file:
        package_pyproject = tomllib.load(file)
    assert package_pyproject["project"].get("dependencies", []) == []

    source_files: list[str] = []
    for root, dirs, files in os.walk(_VLM_SOURCE_ROOT):
        dirs[:] = [
            directory
            for directory in dirs
            if directory != "__pycache__" and not directory.endswith(".egg-info")
        ]
        for filename in files:
            source_files.append(
                os.path.relpath(os.path.join(root, filename), _VLM_SOURCE_ROOT).replace("\\", "/")
            )
    assert sorted(source_files) == sorted(
        [
            "zephyr_vlm/__init__.py",
            "zephyr_vlm/py.typed",
            "zephyr_vlm/runtime.py",
        ]
    )
    runtime_text = _read_text(_RUNTIME_PATH)
    assert 'RUNTIME_SKELETON_STATUS: Final[str] = "skeleton_only"' in runtime_text
    assert "RUNTIME_READY: Final[bool] = False" in runtime_text
    assert "RUNTIME_BEHAVIOR_AVAILABLE: Final[bool] = False" in runtime_text
    assert "PROVIDER_CALL_AVAILABLE: Final[bool] = False" in runtime_text
    assert "import torch" not in runtime_text
    assert "import zephyr_vlm" not in runtime_text


def test_doc_runtime_readiness_qa_public_output_boundary_preserved() -> None:
    matrix = _read_json(_MATRIX_PATH)
    report = _read_json(_REPORT_PATH)
    doc = _read_text(_DOC_PATH)
    qa_doc = _read_text(_QA_DOC_PATH)
    assert matrix["public_element_canonical_output_preserved"] is True
    assert matrix["markdown_future_derived_export_only"] is True
    assert matrix["parsed_output_added"] is False
    assert matrix["elements_jsonl_output_added"] is False
    assert matrix["markdown_output_added"] is False
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["elements_jsonl_output_added"] is False
    assert report["markdown_output_added"] is False
    for text in (doc, qa_doc):
        assert "PublicElementV1" in text
        assert "elements.jsonl" in text
        assert "future derived export route" in " ".join(text.split())


def test_doc_runtime_readiness_qa_report_consistency() -> None:
    report = _read_json(_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-READINESS1"
    assert report["ideal_kernel_route_health"] == "healthy"
    for flag in _REPORT_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    for flag in _REPORT_FALSE_FLAGS:
        assert report.get(flag) is False, flag
    assert report["future_actual_doc_runtime_readiness_requires_new_explicit_phase"] is True
    assert report["future_doc_runtime_enablement_requires_new_explicit_phase"] is True
    assert report["future_provider_model_runtime_requires_new_explicit_phase"] is True


def test_doc_runtime_readiness_qa_self_report_consistency() -> None:
    report = _read_json(_QA_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-READINESS-QA1"
    assert report["baseline_sha"] == "840e01818d8e98606b5377ac0283b5115054083a"
    assert report["task_type"] == "audit_only_static_doc_runtime_readiness_matrix_boundary"
    assert report["latest_completed_phase"] == "P6K-DOC-RUNTIME-READINESS1"
    assert report["ideal_kernel_route_health"] == "healthy"
    for flag in _QA_REPORT_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    for flag in _REPORT_FALSE_FLAGS:
        assert report.get(flag) is False, flag
    for field in _FINDING_FIELDS:
        assert report[field] == 0, field


def test_existing_doc_runtime_readiness_plan_and_qa_reports_remain_consistent() -> None:
    plan = _read_json(_PLAN_REPORT_PATH)
    qa = _read_json(_PLAN_QA_REPORT_PATH)
    assert plan["phase"] == "P6K-DOC-RUNTIME-READINESS-PLAN1"
    assert plan["known_unrelated_dirty_workspace_ignored"] is True
    assert plan["ideal_kernel_route_health"] == "healthy"
    assert qa["phase"] == "P6K-DOC-RUNTIME-READINESS-PLAN-QA1"
    assert qa["known_unrelated_dirty_workspace_ignored"] is True
    assert qa["ideal_kernel_route_health"] == "healthy"


@pytest.mark.parametrize(
    "path",
    [
        _JOB_WORKER_QA_REPORT_PATH,
        _IT_STREAM_QA_REPORT_PATH,
        _SRC_DEST_QA_REPORT_PATH,
        _PLAT1_REPORT_PATH,
        _PLAT2_REPORT_PATH,
        _ROUTE_REPORT_PATH,
        _ORCHESTRATION_REPORT_PATH,
        _ACCEPTANCE_REPORT_PATH,
    ],
)
def test_existing_prerequisite_reports_remain_consistent(path: str) -> None:
    report = _read_json(path)
    assert isinstance(report["phase"], str)
    if "ideal_kernel_route_health" in report:
        assert report["ideal_kernel_route_health"] in {
            "healthy",
            "healthy-with-conditional-workspace-note",
        }
    for flag in (
        "dependency_changed",
        "root_pyproject_changed",
        "uv_lock_changed",
        "packages_zephyr_vlm_changed",
        "runtime_py_changed",
        "zephyr_ocr_package_created",
        "parsed_document_output_added",
        "elements_jsonl_output_added",
        "markdown_output_added",
    ):
        if flag in report:
            assert report[flag] is False, (path, flag)
