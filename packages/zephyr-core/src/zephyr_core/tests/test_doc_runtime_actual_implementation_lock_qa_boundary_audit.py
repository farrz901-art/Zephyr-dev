from __future__ import annotations

import json
import os
import re
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_LOCK_MANIFEST_PATH = "validation/p6k_doc_runtime_actual_implementation_lock1_manifest.json"
_LOCK_REPORT_PATH = "validation/p6k_doc_runtime_actual_implementation_lock1_report.json"
_LOCK_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_ACTUAL_IMPLEMENTATION_LOCK1_BOUNDARY.md"
_LOCK_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_actual_implementation_lock_boundary.py"
)
_LOCK_QA_REPORT_PATH = "validation/p6k_doc_runtime_actual_implementation_lock_qa1_report.json"
_LOCK_QA_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_ACTUAL_IMPLEMENTATION_LOCK_QA1_BOUNDARY_AUDIT.md"
_LOCK_QA_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_actual_implementation_lock_qa_boundary_audit.py"
)
_MATRIX_PATH = "validation/p6k_doc_runtime_actual_implementation1_matrix.json"
_MATRIX_REPORT_PATH = "validation/p6k_doc_runtime_actual_implementation1_report.json"
_MATRIX_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_ACTUAL_IMPLEMENTATION1_BOUNDARY.md"
_MATRIX_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_actual_implementation_boundary.py"
)
_ACTUAL_QA_REPORT_PATH = "validation/p6k_doc_runtime_actual_implementation_qa1_report.json"
_ACTUAL_QA_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_ACTUAL_IMPLEMENTATION_QA1_BOUNDARY_AUDIT.md"
_ACTUAL_QA_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_actual_implementation_qa_boundary_audit.py"
)
_VLM_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src/zephyr_vlm"
_VLM_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_LOCKED_SEQUENCE = [
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLANNING-GATE",
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN1",
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN-QA1",
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION1",
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-QA1",
]
_LOCKED_SHA_REFS = {
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLANNING-GATE": (
        "0ba13f6b97300057105bd743cced2601c1951659"
    ),
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN1": "778f7e09e06d8e17e81073a04ce09fe9f936abec",
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLAN-QA1": ("71e5c4ac56c2b2ec51566f306a41d6c8b9ca7b0e"),
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION1": "aa69d916bc774240fe9db0b071e600db96d04a31",
    "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-QA1": "1c05b47ab6ad4d9cd40f0284862ad359d47a0109",
}
_PRIOR_SHA_REFS = {
    "implementation_lock_qa_sha_ref": "163f0789413541f5301c8f444a03de217204bc82",
    "implementation_lock1_sha_ref": "715280f9610ce0b17c88898cf67201a8ce6d65af",
    "implementation_matrix_qa_sha_ref": "7e2d09ed0b627c90acbec4fe529b4f4e680f87c0",
    "implementation_matrix_sha_ref": "83ff8f3bd4bf376f8bf6609af8fbdce9020ec66d",
    "implementation_plan_qa_sha_ref": "6daa493ade5dec4126a0e9f3c6303da47858dd01",
    "implementation_plan1_sha_ref": "f84ae4051c126dcea12f50968a957a6bb72988fb",
    "readiness_lock_qa_sha_ref": "fc46cc5f457c7fead3e62c321518c7baba7db488",
    "readiness_lock_manifest_sha_ref": "dc87f460a6caa83b3b8fc56165224582befd9616",
    "post_lock_planning_gate_sha_ref": "5c74abe101c0924890bc16fe93f851b057a51d42",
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
    "document_runtime_actual_candidate_ref",
    "parser_adapter_actual_candidate_ref",
    "partition_pipeline_actual_candidate_ref",
    "unstructured_adapter_actual_candidate_ref",
    "ocr_adapter_actual_candidate_ref",
    "paddleocr_ocr_layout_actual_candidate_ref",
    "vlm_adapter_actual_candidate_ref",
    "local_document_vlm_actual_candidate_ref",
    "deepseek_ocr_vlm_provider_actual_candidate_ref",
    "provider_model_actual_candidate_ref",
    "public_output_actual_candidate_ref",
    "public_element_output_boundary_actual_candidate_ref",
    "markdown_derived_export_actual_candidate_ref",
    "benchmark_dataset_actual_candidate_ref",
    "scoring_actual_candidate_ref",
    "runtime_handoff_actual_candidate_ref",
    "route_orchestration_handoff_actual_candidate_ref",
    "job_worker_handoff_actual_candidate_ref",
    "source_destination_handoff_actual_candidate_ref",
    "it_stream_sync_handoff_actual_candidate_ref",
    "api_shell_product_handoff_actual_candidate_ref",
    "qa_ci_release_gate_actual_candidate_ref",
    "doc_runtime_actual_implementation_plan_contract_handoff_ref_candidate_ref",
    "doc_runtime_actual_implementation_plan_qa_handoff_ref_candidate_ref",
    "actual_implementation_planning_gate_handoff_ref_candidate_ref",
    "implementation_lock_qa_handoff_ref_candidate_ref",
    "implementation_lock_manifest_handoff_ref_candidate_ref",
    "implementation_matrix_qa_handoff_ref_candidate_ref",
    "implementation_matrix_handoff_ref_candidate_ref",
    "implementation_plan_qa_handoff_ref_candidate_ref",
    "implementation_plan_contract_handoff_ref_candidate_ref",
    "readiness_lock_qa_handoff_ref_candidate_ref",
    "readiness_lock_manifest_handoff_ref_candidate_ref",
    "post_lock_planning_gate_handoff_ref_candidate_ref",
}
_GATE_FIELDS = {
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
    "prerequisite_satisfied",
}
_ALLOWED_DECISIONS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_actual_implementation_plan_review",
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
_LOCK_TRUE_FLAGS = {
    "actual_implementation_plan_only_locked",
    "actual_implementation_not_approved_locked",
    "actual_implementation_not_started_locked",
    "runtime_enablement_not_approved_locked",
    "positive_actual_implementation_claims_absent_locked",
    "static_actual_implementation_matrix_locked",
    "refs_only_boundary_locked",
    "prerequisite_ref_boundary_locked",
    "false_only_gate_boundary_locked",
    "decision_allowlist_boundary_locked",
    "matrix_row_coverage_locked",
    "matrix_required_refs_locked",
    "matrix_prerequisite_refs_locked",
    "matrix_false_only_rows_locked",
    "doc_runtime_actual_implementation_plan_contract_ref_only_locked",
    "doc_runtime_actual_implementation_plan_qa_ref_only_locked",
    "actual_implementation_planning_gate_ref_only_locked",
    "actual_implementation_matrix_ref_only_locked",
    "actual_implementation_matrix_qa_ref_only_locked",
    "implementation_lock_qa_ref_only_locked",
    "implementation_lock_manifest_ref_only_locked",
    "implementation_matrix_qa_ref_only_locked",
    "implementation_matrix_ref_only_locked",
    "implementation_plan_qa_ref_only_locked",
    "implementation_plan_contract_ref_only_locked",
    "readiness_lock_refs_only_locked",
    "document_runtime_actual_implementation_refs_only_locked",
    "parser_actual_implementation_refs_only_locked",
    "partition_actual_implementation_refs_only_locked",
    "ocr_actual_implementation_refs_only_locked",
    "vlm_actual_implementation_refs_only_locked",
    "provider_model_actual_implementation_refs_only_locked",
    "output_actual_implementation_refs_only_locked",
    "benchmark_actual_implementation_refs_only_locked",
    "runtime_handoff_actual_implementation_refs_only_locked",
    "api_shell_product_handoff_actual_refs_only_locked",
    "document_runtime_actual_matrix_locked",
    "parser_partition_actual_matrix_locked",
    "ocr_actual_matrix_locked",
    "vlm_provider_actual_matrix_locked",
    "output_actual_matrix_locked",
    "benchmark_actual_matrix_locked",
    "handoff_actual_matrix_locked",
    "api_shell_product_handoff_actual_matrix_locked",
    "release_gate_actual_matrix_locked",
    "public_element_canonical_output_locked",
    "markdown_future_derived_export_only_locked",
    "paddleocr_ocr_layout_boundary_locked",
    "deepseek_ocr_vlm_provider_boundary_locked",
    "runtime_enablement_locked_out",
    "provider_model_runtime_locked_out",
    "public_api_shell_product_locked_out",
    "output_implementation_locked_out",
    "benchmark_execution_locked_out",
    "dependency_drift_locked_out",
    "package_drift_locked_out",
    "future_actual_doc_runtime_implementation_requires_new_explicit_phase",
    "future_parser_runtime_requires_new_explicit_phase",
    "future_ocr_runtime_requires_new_explicit_phase",
    "future_vlm_provider_runtime_requires_new_explicit_phase",
    "future_output_implementation_requires_new_explicit_phase",
    "future_benchmark_execution_requires_new_explicit_phase",
    "future_api_shell_product_runtime_requires_new_explicit_phase",
}
_LOCK_TO_QA_FLAG = {
    "actual_implementation_plan_only_locked": "actual_implementation_plan_only_lock_verified",
    "actual_implementation_not_approved_locked": "actual_implementation_not_approved_lock_verified",
    "actual_implementation_not_started_locked": "actual_implementation_not_started_lock_verified",
    "runtime_enablement_not_approved_locked": "runtime_enablement_not_approved_lock_verified",
    "positive_actual_implementation_claims_absent_locked": (
        "positive_actual_implementation_claims_absent_lock_verified"
    ),
    "static_actual_implementation_matrix_locked": (
        "static_actual_implementation_matrix_lock_verified"
    ),
    "refs_only_boundary_locked": "refs_only_boundary_lock_verified",
    "prerequisite_ref_boundary_locked": "prerequisite_ref_boundary_lock_verified",
    "false_only_gate_boundary_locked": "false_only_gate_boundary_lock_verified",
    "decision_allowlist_boundary_locked": "decision_allowlist_boundary_lock_verified",
    "matrix_row_coverage_locked": "matrix_row_coverage_lock_verified",
    "matrix_required_refs_locked": "matrix_required_refs_lock_verified",
    "matrix_prerequisite_refs_locked": "matrix_prerequisite_refs_lock_verified",
    "matrix_false_only_rows_locked": "matrix_false_only_rows_lock_verified",
    "doc_runtime_actual_implementation_plan_contract_ref_only_locked": (
        "doc_runtime_actual_implementation_plan_contract_ref_only_lock_verified"
    ),
    "doc_runtime_actual_implementation_plan_qa_ref_only_locked": (
        "doc_runtime_actual_implementation_plan_qa_ref_only_lock_verified"
    ),
    "actual_implementation_planning_gate_ref_only_locked": (
        "actual_implementation_planning_gate_ref_only_lock_verified"
    ),
    "actual_implementation_matrix_ref_only_locked": (
        "actual_implementation_matrix_ref_only_lock_verified"
    ),
    "actual_implementation_matrix_qa_ref_only_locked": (
        "actual_implementation_matrix_qa_ref_only_lock_verified"
    ),
    "implementation_lock_qa_ref_only_locked": "implementation_lock_qa_ref_only_lock_verified",
    "implementation_lock_manifest_ref_only_locked": (
        "implementation_lock_manifest_ref_only_lock_verified"
    ),
    "implementation_matrix_qa_ref_only_locked": "implementation_matrix_qa_ref_only_lock_verified",
    "implementation_matrix_ref_only_locked": "implementation_matrix_ref_only_lock_verified",
    "implementation_plan_qa_ref_only_locked": "implementation_plan_qa_ref_only_lock_verified",
    "implementation_plan_contract_ref_only_locked": (
        "implementation_plan_contract_ref_only_lock_verified"
    ),
    "readiness_lock_refs_only_locked": "readiness_lock_refs_only_lock_verified",
    "document_runtime_actual_implementation_refs_only_locked": (
        "document_runtime_actual_implementation_refs_only_lock_verified"
    ),
    "parser_actual_implementation_refs_only_locked": (
        "parser_actual_implementation_refs_only_lock_verified"
    ),
    "partition_actual_implementation_refs_only_locked": (
        "partition_actual_implementation_refs_only_lock_verified"
    ),
    "ocr_actual_implementation_refs_only_locked": (
        "ocr_actual_implementation_refs_only_lock_verified"
    ),
    "vlm_actual_implementation_refs_only_locked": (
        "vlm_actual_implementation_refs_only_lock_verified"
    ),
    "provider_model_actual_implementation_refs_only_locked": (
        "provider_model_actual_implementation_refs_only_lock_verified"
    ),
    "output_actual_implementation_refs_only_locked": (
        "output_actual_implementation_refs_only_lock_verified"
    ),
    "benchmark_actual_implementation_refs_only_locked": (
        "benchmark_actual_implementation_refs_only_lock_verified"
    ),
    "runtime_handoff_actual_implementation_refs_only_locked": (
        "runtime_handoff_actual_implementation_refs_only_lock_verified"
    ),
    "api_shell_product_handoff_actual_refs_only_locked": (
        "api_shell_product_handoff_actual_refs_only_lock_verified"
    ),
    "document_runtime_actual_matrix_locked": "document_runtime_actual_matrix_lock_verified",
    "parser_partition_actual_matrix_locked": "parser_partition_actual_matrix_lock_verified",
    "ocr_actual_matrix_locked": "ocr_actual_matrix_lock_verified",
    "vlm_provider_actual_matrix_locked": "vlm_provider_actual_matrix_lock_verified",
    "output_actual_matrix_locked": "output_actual_matrix_lock_verified",
    "benchmark_actual_matrix_locked": "benchmark_actual_matrix_lock_verified",
    "handoff_actual_matrix_locked": "handoff_actual_matrix_lock_verified",
    "api_shell_product_handoff_actual_matrix_locked": (
        "api_shell_product_handoff_actual_matrix_lock_verified"
    ),
    "release_gate_actual_matrix_locked": "release_gate_actual_matrix_lock_verified",
    "public_element_canonical_output_locked": "public_element_canonical_output_lock_verified",
    "markdown_future_derived_export_only_locked": (
        "markdown_future_derived_export_only_lock_verified"
    ),
    "paddleocr_ocr_layout_boundary_locked": "paddleocr_ocr_layout_boundary_lock_verified",
    "deepseek_ocr_vlm_provider_boundary_locked": "deepseek_ocr_vlm_provider_boundary_lock_verified",
    "runtime_enablement_locked_out": "runtime_enablement_lockout_verified",
    "provider_model_runtime_locked_out": "provider_model_runtime_lockout_verified",
    "public_api_shell_product_locked_out": "public_api_shell_product_lockout_verified",
    "output_implementation_locked_out": "output_implementation_lockout_verified",
    "benchmark_execution_locked_out": "benchmark_execution_lockout_verified",
    "dependency_drift_locked_out": "dependency_drift_lockout_verified",
    "package_drift_locked_out": "package_drift_lockout_verified",
}
_RUNTIME_FALSE_FLAGS = {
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
_FINDING_FIELDS = {
    "lock_findings",
    "sequence_findings",
    "sha_ref_findings",
    "matrix_findings",
    "row_boundary_findings",
    "gate_findings",
    "actual_implementation_claim_findings",
    "forbidden_field_findings",
    "runtime_drift_findings",
    "root_lock_package_findings",
    "output_boundary_findings",
    "egg_info_commit_findings",
    "existing_test_coverage_findings",
}
# explicit-negated-forbidden-positive-values:start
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
    "actual_implementation_ready",
    "actual_implementation_approved",
    "actual_implementation_started",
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
# explicit-negated-forbidden-positive-values:end
# explicit-negated-forbidden-material-fields:start
_FORBIDDEN_MATERIAL_FIELDS = {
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
    "package_creation",
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
# explicit-negated-forbidden-material-fields:end


def _read_json(path: str) -> Mapping[str, object]:
    assert os.path.exists(path), path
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


def _walk_values(value: object) -> list[object]:
    found: list[object] = []
    if isinstance(value, Mapping):
        for nested in cast("Mapping[object, object]", value).values():
            found.append(nested)
            found.extend(_walk_values(nested))
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            found.append(nested)
            found.extend(_walk_values(nested))
    return found


def _rows(matrix: Mapping[str, object]) -> list[Mapping[str, object]]:
    rows: list[Mapping[str, object]] = []
    for group in _ROW_GROUPS:
        group_value = matrix[group]
        assert isinstance(group_value, list), group
        assert group_value, group
        rows.extend(cast("list[Mapping[str, object]]", group_value))
    return rows


def _strip_explicit_list(text: str, marker: str) -> str:
    return re.sub(
        rf"# explicit-negated-{marker}:start.*?# explicit-negated-{marker}:end",
        "",
        text,
        flags=re.DOTALL,
    )


def _safe_text_tokens(path: str) -> set[str]:
    with open(path, encoding="utf-8") as file:
        text = file.read()
    text = _strip_explicit_list(text, "forbidden-positive-values")
    text = _strip_explicit_list(text, "forbidden-material-fields")
    for phrase in (
        "not approved",
        "not started",
        "not runtime-readiness approval",
        "not actual implementation",
        "not runtime enablement",
        "not document runtime approval",
        "not a new lock manifest",
        "not a new matrix",
        "not a matrix rewrite",
        "not a new implementation plan",
        "not cleaned",
        "not staged",
        "not committed",
        "not pushed",
        "not deleted",
    ):
        text = text.replace(phrase, "")
    return set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", text))


def test_lock1_artifacts_metadata_sequence_and_sha_refs() -> None:
    for path in (_LOCK_MANIFEST_PATH, _LOCK_REPORT_PATH, _LOCK_DOC_PATH, _LOCK_TEST_PATH):
        assert os.path.exists(path), path
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    assert manifest["phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-LOCK1"
    assert manifest["baseline_sha"] == "1c05b47ab6ad4d9cd40f0284862ad359d47a0109"
    assert (
        manifest["lock_type"] == "static_doc_runtime_actual_implementation_planning_boundary_lock"
    )
    assert manifest["latest_completed_phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-QA1"
    assert manifest["known_unrelated_dirty_workspace_ignored"] is True
    assert manifest["locked_sequence"] == _LOCKED_SEQUENCE
    assert manifest["locked_sha_refs"] == _LOCKED_SHA_REFS
    for key, value in _PRIOR_SHA_REFS.items():
        assert manifest[key] == value, key


def test_lock1_and_lock_qa_reports_verify_all_lock_flags() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    lock_report = _read_json(_LOCK_REPORT_PATH)
    qa_report = _read_json(_LOCK_QA_REPORT_PATH)
    assert qa_report["phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-LOCK-QA1"
    assert qa_report["baseline_sha"] == "89813b83186c528d9fbeb7398838198ca3c09c24"
    assert qa_report["task_type"] == (
        "audit_only_static_doc_runtime_actual_implementation_planning_boundary_lock"
    )
    assert qa_report["latest_completed_phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-LOCK1"
    assert qa_report["known_unrelated_dirty_workspace_ignored"] is True
    for key in (
        "lock_manifest_audited",
        "lock_tests_audited",
        "lock_doc_audited",
        "locked_sequence_verified",
        "locked_sha_refs_verified",
        "prior_implementation_refs_verified",
        "prior_readiness_refs_verified",
        "future_explicit_phase_requirements_verified",
    ):
        assert qa_report[key] is True, key
    for lock_key in _LOCK_TRUE_FLAGS:
        assert manifest[lock_key] is True, lock_key
        assert lock_report[lock_key] is True, lock_key
        qa_key = _LOCK_TO_QA_FLAG.get(lock_key)
        if qa_key is not None:
            assert qa_report[qa_key] is True, qa_key
    locked_runtime_flags = manifest["locked_runtime_flags"]
    assert isinstance(locked_runtime_flags, dict)
    locked_runtime_flags = cast("Mapping[str, object]", locked_runtime_flags)
    assert set(locked_runtime_flags) == _RUNTIME_FALSE_FLAGS
    for key in _RUNTIME_FALSE_FLAGS:
        assert locked_runtime_flags[key] is False, key
        assert lock_report[key] is False, key
        assert qa_report[key] is False, key
    for key in _FINDING_FIELDS:
        assert qa_report[key] == 0, key
    assert qa_report["ideal_kernel_route_health"] == "healthy"
    assert qa_report["followups"] == [
        "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION-PLANNING-GATE-OR-P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-LOCK2"
    ]


def test_locked_actual_implementation_matrix_rows_remain_false_only() -> None:
    matrix = _read_json(_MATRIX_PATH)
    rows = _rows(matrix)
    row_refs = [str(row["row_ref"]) for row in rows]
    assert set(row_refs) == _REQUIRED_ROW_REFS
    assert len(row_refs) == len(set(row_refs))
    for row in rows:
        assert row["decision_kind"] in _ALLOWED_DECISIONS
        assert row["review_status"] in _ALLOWED_DECISIONS
        prerequisite_refs = row["prerequisite_refs"]
        assert isinstance(prerequisite_refs, list)
        assert prerequisite_refs
        for gate in _GATE_FIELDS:
            assert row[gate] is False, f"{row['row_ref']}:{gate}"


def test_existing_actual_implementation_artifacts_remain_consistent() -> None:
    for path in (
        _MATRIX_PATH,
        _MATRIX_REPORT_PATH,
        _MATRIX_DOC_PATH,
        _MATRIX_TEST_PATH,
        _ACTUAL_QA_REPORT_PATH,
        _ACTUAL_QA_DOC_PATH,
        _ACTUAL_QA_TEST_PATH,
        _LOCK_QA_DOC_PATH,
        _LOCK_QA_TEST_PATH,
    ):
        assert os.path.exists(path), path
    matrix = _read_json(_MATRIX_PATH)
    matrix_report = _read_json(_MATRIX_REPORT_PATH)
    actual_qa_report = _read_json(_ACTUAL_QA_REPORT_PATH)
    assert matrix["phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION1"
    assert matrix_report["phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION1"
    assert actual_qa_report["phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-QA1"
    for key in (
        "actual_implementation_plan_only",
        "actual_implementation_not_approved",
        "actual_implementation_not_started",
        "runtime_enablement_not_approved",
        "positive_actual_implementation_claims_absent",
    ):
        assert matrix[key] is True, key
    for key in (
        "matrix_row_coverage_verified",
        "matrix_required_refs_verified",
        "matrix_prerequisite_refs_verified",
        "matrix_decision_allowlist_verified",
        "matrix_false_only_rows_verified",
    ):
        assert actual_qa_report[key] is True, key


def test_existing_plan_gate_implementation_and_readiness_reports() -> None:
    for path in (
        "validation/p6k_doc_runtime_actual_implementation_plan1_report.json",
        "validation/p6k_doc_runtime_actual_implementation_plan_qa1_report.json",
        "validation/p6k_doc_runtime_actual_implementation_planning_gate_report.json",
        "validation/p6k_doc_runtime_implementation_lock_qa1_report.json",
        "validation/p6k_doc_runtime_implementation_lock1_report.json",
        "validation/p6k_doc_runtime_implementation_qa1_report.json",
        "validation/p6k_doc_runtime_implementation1_report.json",
        "validation/p6k_doc_runtime_readiness_lock_qa1_report.json",
        "validation/p6k_doc_runtime_readiness_lock1_report.json",
        "validation/p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_report.json",
    ):
        artifact = _read_json(path)
        assert artifact
        if "known_unrelated_dirty_workspace_ignored" in artifact:
            assert artifact["known_unrelated_dirty_workspace_ignored"] is True
        if "ideal_kernel_route_health" in artifact:
            assert artifact["ideal_kernel_route_health"] == "healthy"
        for key in _RUNTIME_FALSE_FLAGS:
            if key in artifact:
                assert artifact[key] is False, f"{path}:{key}"


def test_forbidden_values_and_material_fields_absent_from_lock_qa_artifacts() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    lock_report = _read_json(_LOCK_REPORT_PATH)
    qa_report = _read_json(_LOCK_QA_REPORT_PATH)
    string_values = {
        value
        for artifact in (manifest, lock_report, qa_report)
        for value in _walk_values(artifact)
        if isinstance(value, str)
    }
    assert string_values.isdisjoint(_FORBIDDEN_POSITIVE_VALUES)
    mapping_keys = {
        key
        for artifact in (manifest, lock_report, qa_report)
        for key in _walk(artifact)
        if isinstance(key, str)
    }
    assert mapping_keys.isdisjoint(_FORBIDDEN_MATERIAL_FIELDS)
    for path in (_LOCK_QA_DOC_PATH, _LOCK_QA_TEST_PATH):
        tokens = _safe_text_tokens(path)
        tokens -= _GATE_FIELDS
        assert tokens.isdisjoint(_FORBIDDEN_POSITIVE_VALUES), path
        assert tokens.isdisjoint(_FORBIDDEN_MATERIAL_FIELDS), path


def test_runtime_absence_and_dependency_invariants() -> None:
    assert not os.path.exists("packages/zephyr-ocr")
    for path in (
        "packages/zephyr-core/src/zephyr_core/doc_runtime",
        "packages/zephyr-core/src/zephyr_core/document_runtime",
        "packages/zephyr-core/src/zephyr_core/parser_runtime",
        "packages/zephyr-core/src/zephyr_core/partition_runtime",
        "packages/zephyr-core/src/zephyr_core/unstructured_runtime",
        "packages/zephyr-core/src/zephyr_core/ocr_runtime",
        "packages/zephyr-core/src/zephyr_core/paddleocr_runtime",
        "packages/zephyr-core/src/zephyr_core/vlm_runtime",
        "packages/zephyr-core/src/zephyr_core/local_document_vlm_runtime",
        "packages/zephyr-core/src/zephyr_core/provider_runtime",
        "packages/zephyr-core/src/zephyr_core/model_runtime",
        "packages/zephyr-core/src/zephyr_core/gpu_runtime",
        "packages/zephyr-core/src/zephyr_core/hybrid_worker_runtime",
        "packages/zephyr-core/src/zephyr_core/route_runtime",
        "packages/zephyr-core/src/zephyr_core/orchestration_runtime",
        "packages/zephyr-core/src/zephyr_core/production_acceptance_runtime",
        "packages/zephyr-core/src/zephyr_core/job_runtime",
        "packages/zephyr-core/src/zephyr_core/worker_runtime",
        "packages/zephyr-core/src/zephyr_core/queue_runtime",
        "packages/zephyr-core/src/zephyr_core/scheduler_runtime",
        "packages/zephyr-core/src/zephyr_core/cache_runtime",
        "packages/zephyr-core/src/zephyr_core/backpressure_runtime",
        "packages/zephyr-core/src/zephyr_core/it_stream_runtime",
        "packages/zephyr-core/src/zephyr_core/sync_runtime",
        "packages/zephyr-core/src/zephyr_core/event_bus",
        "packages/zephyr-core/src/zephyr_core/message_queue",
        "packages/zephyr-core/src/zephyr_core/stream_processor",
        "packages/zephyr-core/src/zephyr_core/source_runtime",
        "packages/zephyr-core/src/zephyr_core/destination_runtime",
        "packages/zephyr-core/src/zephyr_core/connector_runtime",
        "packages/zephyr-core/src/zephyr_core/public_api_runtime",
        "packages/zephyr-core/src/zephyr_core/api_runtime",
        "packages/zephyr-core/src/zephyr_core/shell_runtime",
        "packages/zephyr-core/src/zephyr_core/web_runtime",
        "packages/zephyr-core/src/zephyr_core/account_runtime",
        "packages/zephyr-core/src/zephyr_core/billing_runtime",
        "packages/zephyr-core/src/zephyr_core/commercial_runtime",
        "packages/zephyr-core/src/zephyr_core/auth_runtime",
        "packages/zephyr-core/src/zephyr_core/benchmark_runtime",
        "packages/zephyr-core/src/zephyr_core/benchmark_runner",
        "packages/zephyr-core/src/zephyr_core/scoring_runtime",
        "packages/zephyr-core/src/zephyr_core/measurement_runtime",
    ):
        assert not os.path.exists(path), path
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
