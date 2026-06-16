from __future__ import annotations

import json
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_doc_runtime_runtime_implementation1_matrix.json"
_IMPLEMENTATION_REPORT_PATH = "validation/p6k_doc_runtime_runtime_implementation1_report.json"
_IMPLEMENTATION_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_RUNTIME_IMPLEMENTATION1_BOUNDARY.md"
_IMPLEMENTATION_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_runtime_implementation_boundary.py"
)
_QA_REPORT_PATH = "validation/p6k_doc_runtime_runtime_implementation_qa1_report.json"
_QA_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_RUNTIME_IMPLEMENTATION_QA1_BOUNDARY_AUDIT.md"
_VLM_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src/zephyr_vlm"
_VLM_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_TOP_REFS = {
    "runtime_implementation_plan_contract_ref": (
        "p6k_doc_runtime_runtime_implementation_plan1_contract_ref"
    ),
    "runtime_implementation_plan_qa_ref": ("p6k_doc_runtime_runtime_implementation_plan_qa1_ref"),
    "runtime_implementation_planning_gate_ref": (
        "p6k_doc_runtime_runtime_implementation_planning_gate_ref"
    ),
    "actual_implementation_lock_qa_ref": "p6k_doc_runtime_actual_implementation_lock_qa1_ref",
    "actual_implementation_lock_manifest_ref": (
        "p6k_doc_runtime_actual_implementation_lock1_manifest_ref"
    ),
    "actual_implementation_matrix_qa_ref": "p6k_doc_runtime_actual_implementation_qa1_ref",
    "actual_implementation_matrix_ref": "p6k_doc_runtime_actual_implementation1_matrix_ref",
    "actual_implementation_plan_qa_ref": "p6k_doc_runtime_actual_implementation_plan_qa1_ref",
    "actual_implementation_plan_contract_ref": (
        "p6k_doc_runtime_actual_implementation_plan1_contract_ref"
    ),
    "actual_implementation_planning_gate_ref": (
        "p6k_doc_runtime_actual_implementation_planning_gate_ref"
    ),
    "implementation_lock_qa_ref": "p6k_doc_runtime_implementation_lock_qa1_ref",
    "implementation_lock_manifest_ref": "p6k_doc_runtime_implementation_lock1_manifest_ref",
    "implementation_matrix_qa_ref": "p6k_doc_runtime_implementation_qa1_ref",
    "implementation_matrix_ref": "p6k_doc_runtime_implementation1_matrix_ref",
    "implementation_plan_qa_ref": "p6k_doc_runtime_implementation_plan_qa1_ref",
    "implementation_plan_contract_ref": "p6k_doc_runtime_implementation_plan1_contract_ref",
    "readiness_lock_qa_ref": "p6k_doc_runtime_readiness_lock_qa1_ref",
    "readiness_lock_manifest_ref": "p6k_doc_runtime_readiness_lock1_manifest_ref",
    "post_lock_planning_gate_ref": (
        "p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_ref"
    ),
}
_SHA_REFS = {
    "runtime_implementation_plan_qa_sha_ref": "894ed8602f1660d5df7ec74196f1c587bff764a1",
    "runtime_implementation_plan1_sha_ref": "45e0e492dd9a3aafd5f1db51796bde193096958f",
    "runtime_implementation_planning_gate_sha_ref": ("f75bd4648b2da66376ea3c1812c7532edc529e49"),
    "actual_implementation_lock_qa_sha_ref": "2a64f0058c07ea97e57ece05cf70084066ef12ec",
    "actual_implementation_lock1_sha_ref": "89813b83186c528d9fbeb7398838198ca3c09c24",
    "actual_implementation_matrix_qa_sha_ref": "1c05b47ab6ad4d9cd40f0284862ad359d47a0109",
    "actual_implementation_matrix_sha_ref": "aa69d916bc774240fe9db0b071e600db96d04a31",
    "actual_implementation_plan_qa_sha_ref": "71e5c4ac56c2b2ec51566f306a41d6c8b9ca7b0e",
    "actual_implementation_plan1_sha_ref": "778f7e09e06d8e17e81073a04ce09fe9f936abec",
    "actual_implementation_planning_gate_sha_ref": "0ba13f6b97300057105bd743cced2601c1951659",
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
    "dependency_package_rows",
    "release_gate_rows",
    "prerequisite_rows",
}
_REQUIRED_ROW_REFS = {
    "document_runtime_runtime_candidate_ref",
    "parser_adapter_runtime_candidate_ref",
    "partition_pipeline_runtime_candidate_ref",
    "unstructured_adapter_runtime_candidate_ref",
    "ocr_adapter_runtime_candidate_ref",
    "paddleocr_ocr_layout_runtime_candidate_ref",
    "vlm_adapter_runtime_candidate_ref",
    "local_document_vlm_runtime_candidate_ref",
    "deepseek_ocr_vlm_provider_runtime_candidate_ref",
    "provider_model_runtime_candidate_ref",
    "public_output_runtime_candidate_ref",
    "public_element_output_boundary_runtime_candidate_ref",
    "markdown_derived_export_runtime_candidate_ref",
    "benchmark_dataset_runtime_candidate_ref",
    "scoring_runtime_candidate_ref",
    "runtime_handoff_runtime_candidate_ref",
    "route_orchestration_handoff_runtime_candidate_ref",
    "job_worker_handoff_runtime_candidate_ref",
    "source_destination_handoff_runtime_candidate_ref",
    "it_stream_sync_handoff_runtime_candidate_ref",
    "api_shell_product_handoff_runtime_candidate_ref",
    "dependency_package_runtime_candidate_ref",
    "qa_ci_security_release_gate_runtime_candidate_ref",
    "runtime_implementation_planning_gate_handoff_ref_candidate_ref",
    "runtime_implementation_plan_qa_handoff_ref_candidate_ref",
    "runtime_implementation_plan_contract_handoff_ref_candidate_ref",
    "actual_implementation_lock_qa_handoff_ref_candidate_ref",
    "actual_implementation_lock_manifest_handoff_ref_candidate_ref",
    "actual_implementation_matrix_qa_handoff_ref_candidate_ref",
    "actual_implementation_matrix_handoff_ref_candidate_ref",
    "actual_implementation_plan_qa_handoff_ref_candidate_ref",
    "actual_implementation_plan_contract_handoff_ref_candidate_ref",
    "implementation_lock_qa_handoff_ref_candidate_ref",
    "implementation_lock_manifest_handoff_ref_candidate_ref",
    "readiness_lock_qa_handoff_ref_candidate_ref",
    "readiness_lock_manifest_handoff_ref_candidate_ref",
}
_FALSE_ONLY_FIELDS = {
    "runtime_implementation_allowed",
    "runtime_implementation_started",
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
    *_FALSE_ONLY_FIELDS,
}
_ALLOWLIST = {
    "review_required",
    "blocked",
    "deferred",
    "requires_runtime_implementation_plan_review",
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
    "requires_dependency_review",
    "requires_security_review",
    "requires_shell_boundary_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "other",
}
_MATRIX_TRUE_FLAGS = {
    "runtime_implementation_matrix_only",
    "runtime_implementation_not_approved",
    "runtime_implementation_not_started",
    "runtime_enablement_not_approved",
    "positive_runtime_implementation_claims_absent",
    "runtime_implementation_plan_contracts_verified",
    "runtime_implementation_plan_qa_verified",
    "runtime_implementation_planning_gate_verified",
    "actual_implementation_planning_lock_verified",
    "actual_implementation_plan_only_still_locked",
    "actual_implementation_not_approved_still_locked",
    "actual_implementation_not_started_still_locked",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    "paddleocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
}
_IMPLEMENTATION_REPORT_TRUE_FLAGS = {
    "runtime_implementation_matrix_added",
    "runtime_implementation_tests_added",
    "runtime_implementation_doc_added",
    "runtime_implementation_matrix_only",
    "runtime_implementation_not_approved",
    "runtime_implementation_not_started",
    "runtime_enablement_not_approved",
    "runtime_implementation_row_coverage_verified",
    "runtime_implementation_required_refs_verified",
    "runtime_implementation_prerequisite_refs_verified",
    "runtime_implementation_decision_allowlist_verified",
    "runtime_implementation_false_only_rows_verified",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    "paddleocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
}
_QA_REPORT_TRUE_FLAGS = {
    "runtime_implementation_matrix_audited",
    "runtime_implementation_tests_audited",
    "runtime_implementation_doc_audited",
    "runtime_implementation_matrix_only_verified",
    "runtime_implementation_not_approved_verified",
    "runtime_implementation_not_started_verified",
    "runtime_enablement_not_approved_verified",
    "positive_runtime_implementation_claims_absent_verified",
    "runtime_implementation_plan_contracts_verified",
    "runtime_implementation_plan_qa_verified",
    "runtime_implementation_planning_gate_verified",
    "actual_implementation_planning_lock_verified",
    "actual_implementation_plan_only_still_locked",
    "actual_implementation_not_approved_still_locked",
    "actual_implementation_not_started_still_locked",
    "runtime_implementation_plan_contract_ref_only_verified",
    "runtime_implementation_plan_qa_ref_only_verified",
    "runtime_implementation_planning_gate_ref_only_verified",
    "actual_implementation_lock_qa_ref_only_verified",
    "actual_implementation_lock_manifest_ref_only_verified",
    "actual_implementation_matrix_qa_ref_only_verified",
    "actual_implementation_matrix_ref_only_verified",
    "actual_implementation_plan_qa_ref_only_verified",
    "actual_implementation_plan_contract_ref_only_verified",
    "implementation_lock_refs_only_verified",
    "readiness_lock_refs_only_verified",
    "document_runtime_runtime_implementation_matrix_verified",
    "parser_partition_runtime_implementation_matrix_verified",
    "ocr_runtime_implementation_matrix_verified",
    "vlm_provider_runtime_implementation_matrix_verified",
    "output_runtime_implementation_matrix_verified",
    "benchmark_runtime_implementation_matrix_verified",
    "handoff_runtime_implementation_matrix_verified",
    "api_shell_product_handoff_runtime_matrix_verified",
    "dependency_package_runtime_matrix_verified",
    "release_gate_runtime_matrix_verified",
    "runtime_implementation_row_coverage_verified",
    "runtime_implementation_required_refs_verified",
    "runtime_implementation_prerequisite_refs_verified",
    "runtime_implementation_decision_allowlist_verified",
    "runtime_implementation_false_only_rows_verified",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    "paddleocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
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
    "matrix_findings",
    "row_boundary_findings",
    "gate_findings",
    "runtime_implementation_claim_findings",
    "actual_implementation_claim_findings",
    "forbidden_field_findings",
    "runtime_drift_findings",
    "root_lock_package_findings",
    "output_boundary_findings",
    "egg_info_commit_findings",
    "existing_test_coverage_findings",
}
_POSITIVE_VALUES = {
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
    "runtime_implementation_ready",
    "runtime_implementation_approved",
    "runtime_implementation_started",
    "implementation_ready",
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
_FORBIDDEN_MATERIAL_FIELDS = {
    "runtime_implementation_payload",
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
_RUNTIME_ABSENCE_PATHS = {
    "packages/zephyr-ocr",
    "packages/zephyr-core/src/zephyr_core/document_runtime.py",
    "packages/zephyr-core/src/zephyr_core/parser_runtime.py",
    "packages/zephyr-core/src/zephyr_core/partition_runtime.py",
    "packages/zephyr-core/src/zephyr_core/unstructured_runtime.py",
    "packages/zephyr-core/src/zephyr_core/ocr_runtime.py",
    "packages/zephyr-core/src/zephyr_core/paddleocr_runtime.py",
    "packages/zephyr-core/src/zephyr_core/vlm_runtime.py",
    "packages/zephyr-core/src/zephyr_core/local_document_vlm_runtime.py",
    "packages/zephyr-core/src/zephyr_core/provider_runtime.py",
    "packages/zephyr-core/src/zephyr_core/model_runtime.py",
    "packages/zephyr-core/src/zephyr_core/gpu_runtime.py",
    "packages/zephyr-core/src/zephyr_core/api_runtime.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_runtime.py",
}


def _load_json(path: str) -> Mapping[str, object]:
    return _as_mapping(json.loads(Path(path).read_text(encoding="utf-8")))


def _as_mapping(value: object) -> Mapping[str, object]:
    assert isinstance(value, Mapping)
    return cast(Mapping[str, object], value)


def _as_sequence(value: object) -> Sequence[object]:
    assert isinstance(value, Sequence)
    assert not isinstance(value, str)
    return cast(Sequence[object], value)


def _as_string_set(value: object) -> set[str]:
    sequence = _as_sequence(value)
    assert all(isinstance(item, str) for item in sequence)
    return set(cast(Sequence[str], sequence))


def _all_rows(matrix: Mapping[str, object]) -> list[Mapping[str, object]]:
    rows: list[Mapping[str, object]] = []
    for group in _ROW_GROUPS:
        rows.extend(_as_mapping(row) for row in _as_sequence(matrix[group]))
    return rows


def _walk_values(value: object) -> Sequence[object]:
    values: list[object] = []
    if isinstance(value, Mapping):
        mapping = cast(Mapping[object, object], value)
        for item_value in mapping.values():
            values.append(item_value)
            values.extend(_walk_values(item_value))
    elif isinstance(value, Sequence) and not isinstance(value, str):
        sequence = cast(Sequence[object], value)
        for item in sequence:
            values.append(item)
            values.extend(_walk_values(item))
    return values


def _walk_keys(value: object) -> Sequence[str]:
    keys: list[str] = []
    if isinstance(value, Mapping):
        mapping = cast(Mapping[object, object], value)
        for item_key, item_value in mapping.items():
            if isinstance(item_key, str):
                keys.append(item_key)
            keys.extend(_walk_keys(item_value))
    elif isinstance(value, Sequence) and not isinstance(value, str):
        sequence = cast(Sequence[object], value)
        for item in sequence:
            keys.extend(_walk_keys(item))
    return keys


def _positive_tokens_without_negation(text: str) -> set[str]:
    tokens = [
        token.strip("`*_()[]{}:;\"'")
        for token in text.replace(",", " ").replace(".", " ").replace("/", " ").split()
    ]
    findings: set[str] = set()
    for index, token in enumerate(tokens):
        if token not in _POSITIVE_VALUES:
            continue
        previous = tokens[index - 1] if index > 0 else ""
        if previous in {"not", "no", "without"}:
            continue
        findings.add(token)
    return findings


def test_runtime_implementation1_artifacts_exist() -> None:
    for path in (
        _MATRIX_PATH,
        _IMPLEMENTATION_REPORT_PATH,
        _IMPLEMENTATION_DOC_PATH,
        _IMPLEMENTATION_TEST_PATH,
    ):
        assert Path(path).exists()


def test_matrix_metadata_semantics_refs_and_sha_refs() -> None:
    matrix = _load_json(_MATRIX_PATH)
    assert matrix["phase"] == "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION1"
    assert matrix["baseline_sha"] == "894ed8602f1660d5df7ec74196f1c587bff764a1"
    assert matrix["matrix_type"] == "static_doc_runtime_runtime_implementation_planning_matrix"
    assert matrix["latest_completed_phase"] == "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION-PLAN-QA1"
    assert matrix["known_unrelated_dirty_workspace_ignored"] is True
    for field in _MATRIX_TRUE_FLAGS:
        assert matrix[field] is True
    for field, expected in _TOP_REFS.items():
        assert matrix[field] == expected
    for field, expected in _SHA_REFS.items():
        assert matrix[field] == expected


def test_matrix_rows_are_refs_only_prerequisite_ref_only_and_false_gated() -> None:
    matrix = _load_json(_MATRIX_PATH)
    assert set(matrix) >= _ROW_GROUPS
    rows = _all_rows(matrix)
    row_refs = [row["row_ref"] for row in rows]
    assert all(isinstance(row_ref, str) for row_ref in row_refs)
    assert len(row_refs) == len(set(row_refs))
    assert set(cast(list[str], row_refs)) == _REQUIRED_ROW_REFS

    for row in rows:
        assert set(row) >= _ROW_REQUIRED_FIELDS
        assert row["decision_kind"] in _ALLOWLIST
        assert row["review_status"] in _ALLOWLIST
        assert _as_string_set(row["prerequisite_refs"])
        assert _as_string_set(row["required_future_reviews"])
        for field, expected in _TOP_REFS.items():
            assert row[field] == expected
        for field in _FALSE_ONLY_FIELDS:
            assert row[field] is False


def test_runtime_flags_report_consistency_and_findings() -> None:
    matrix = _load_json(_MATRIX_PATH)
    implementation_report = _load_json(_IMPLEMENTATION_REPORT_PATH)
    qa_report = _load_json(_QA_REPORT_PATH)

    runtime_flags = _as_mapping(matrix["runtime_flags"])
    assert set(runtime_flags) == _RUNTIME_FALSE_FLAGS
    assert all(value is False for value in runtime_flags.values())

    for field in _IMPLEMENTATION_REPORT_TRUE_FLAGS:
        assert implementation_report[field] is True
    for field in _RUNTIME_FALSE_FLAGS:
        assert implementation_report[field] is False
    for field in _FINDING_FIELDS:
        assert implementation_report[field] == 0
    assert implementation_report["ideal_kernel_route_health"] == "healthy"

    assert qa_report["phase"] == "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION-QA1"
    assert qa_report["baseline_sha"] == "4f83a25a8f262fcbe7e144783cd405cd0c10fb32"
    assert (
        qa_report["task_type"]
        == "audit_only_static_doc_runtime_runtime_implementation_planning_matrix"
    )
    assert qa_report["latest_completed_phase"] == "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION1"
    assert qa_report["known_unrelated_dirty_workspace_ignored"] is True
    for field in _QA_REPORT_TRUE_FLAGS:
        assert qa_report[field] is True
    for field in _RUNTIME_FALSE_FLAGS:
        assert qa_report[field] is False
    for field in _FINDING_FIELDS:
        assert qa_report[field] == 0
    assert qa_report["ideal_kernel_route_health"] == "healthy"
    assert _as_string_set(qa_report["followups"]) == {
        "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION-LOCK1"
    }


def test_output_ocr_vlm_boundary_notes_are_preserved() -> None:
    matrix = _load_json(_MATRIX_PATH)
    implementation_report = _load_json(_IMPLEMENTATION_REPORT_PATH)
    implementation_doc = Path(_IMPLEMENTATION_DOC_PATH).read_text(encoding="utf-8")
    qa_doc = Path(_QA_DOC_PATH).read_text(encoding="utf-8")

    for artifact in (matrix, implementation_report):
        assert artifact["public_element_canonical_output_preserved"] is True
        assert artifact["markdown_future_derived_export_only"] is True
        assert artifact["paddleocr_ocr_layout_boundary_preserved"] is True
        assert artifact["deepseek_ocr_vlm_provider_boundary_preserved"] is True

    for text in (implementation_doc, qa_doc):
        assert "PublicElementV1" in text
        assert "elements.jsonl" in text
        assert "Markdown remains a future derived export" in text
        assert "PaddleOCR" in text
        assert "OCR/Layout" in text
        assert "DeepSeek-OCR" in text
        assert "LocalDocumentVLM" in text
        assert "VLMProvider" in text


def test_forbidden_positive_values_and_material_fields_absent() -> None:
    matrix = _load_json(_MATRIX_PATH)
    implementation_report = _load_json(_IMPLEMENTATION_REPORT_PATH)
    qa_report = _load_json(_QA_REPORT_PATH)
    implementation_doc = Path(_IMPLEMENTATION_DOC_PATH).read_text(encoding="utf-8")
    qa_doc = Path(_QA_DOC_PATH).read_text(encoding="utf-8")

    for artifact in (matrix, implementation_report, qa_report):
        string_values = {value for value in _walk_values(artifact) if isinstance(value, str)}
        assert string_values.isdisjoint(_POSITIVE_VALUES)
        assert (string_values | set(_walk_keys(artifact))).isdisjoint(_FORBIDDEN_MATERIAL_FIELDS)

    for text in (implementation_doc, qa_doc):
        tokens = set(text.replace(",", " ").replace(".", " ").replace("/", " ").split())
        assert not _positive_tokens_without_negation(text)
        assert tokens.isdisjoint(_FORBIDDEN_MATERIAL_FIELDS)


def test_no_runtime_files_or_package_dependency_drift() -> None:
    for path in _RUNTIME_ABSENCE_PATHS:
        assert not Path(path).exists()

    assert Path("pyproject.toml").exists()
    assert Path("uv.lock").exists()
    vlm_pyproject = tomllib.loads(Path(_VLM_PYPROJECT_PATH).read_text(encoding="utf-8"))
    vlm_project = _as_mapping(vlm_pyproject["project"])
    assert vlm_project["dependencies"] == []

    vlm_source_files = {
        path.name
        for path in Path(_VLM_SOURCE_ROOT).iterdir()
        if not path.name.endswith(".egg-info") and path.name != "__pycache__"
    }
    assert vlm_source_files == {"__init__.py", "py.typed", "runtime.py"}

    runtime_text = Path(_VLM_RUNTIME_PATH).read_text(encoding="utf-8")
    assert 'RUNTIME_SKELETON_STATUS: Final[str] = "skeleton_only"' in runtime_text
    assert "RUNTIME_READY: Final[bool] = False" in runtime_text
    assert "RUNTIME_BEHAVIOR_AVAILABLE: Final[bool] = False" in runtime_text
    assert "PROVIDER_CALL_AVAILABLE: Final[bool] = False" in runtime_text
    assert "import unstructured" not in runtime_text
    assert "import paddleocr" not in runtime_text
    assert "provider_request" not in runtime_text
