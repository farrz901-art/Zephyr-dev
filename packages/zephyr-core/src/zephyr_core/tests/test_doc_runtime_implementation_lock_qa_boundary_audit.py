from __future__ import annotations

import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MANIFEST_PATH = "validation/p6k_doc_runtime_implementation_lock1_manifest.json"
_LOCK_REPORT_PATH = "validation/p6k_doc_runtime_implementation_lock1_report.json"
_LOCK_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_IMPLEMENTATION_LOCK1_BOUNDARY.md"
_LOCK_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_implementation_lock_boundary.py"
)
_QA_REPORT_PATH = "validation/p6k_doc_runtime_implementation_lock_qa1_report.json"
_VLM_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src/zephyr_vlm"
_VLM_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_LOCKED_SEQUENCE = [
    "P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1",
    "P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN-QA1",
    "P6K-DOC-RUNTIME-IMPLEMENTATION1",
    "P6K-DOC-RUNTIME-IMPLEMENTATION-QA1",
]
_LOCKED_SHA_REFS = {
    "P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN1": "f84ae4051c126dcea12f50968a957a6bb72988fb",
    "P6K-DOC-RUNTIME-IMPLEMENTATION-PLAN-QA1": "6daa493ade5dec4126a0e9f3c6303da47858dd01",
    "P6K-DOC-RUNTIME-IMPLEMENTATION1": "83ff8f3bd4bf376f8bf6609af8fbdce9020ec66d",
    "P6K-DOC-RUNTIME-IMPLEMENTATION-QA1": "7e2d09ed0b627c90acbec4fe529b4f4e680f87c0",
}
_COMMON_LOCK_TRUE_FLAGS = {
    "implementation_planning_only_locked",
    "implementation_not_approved_locked",
    "implementation_not_started_locked",
    "runtime_enablement_not_approved_locked",
    "positive_implementation_claims_absent_locked",
    "static_matrix_boundary_locked",
    "refs_only_boundary_locked",
    "prerequisite_ref_boundary_locked",
    "false_only_gate_boundary_locked",
    "decision_allowlist_boundary_locked",
    "matrix_row_coverage_locked",
    "matrix_required_refs_locked",
    "matrix_prerequisite_refs_locked",
    "matrix_false_only_rows_locked",
    "document_runtime_implementation_refs_only_locked",
    "parser_implementation_refs_only_locked",
    "partition_implementation_refs_only_locked",
    "ocr_implementation_refs_only_locked",
    "vlm_implementation_refs_only_locked",
    "provider_model_implementation_refs_only_locked",
    "output_implementation_refs_only_locked",
    "benchmark_implementation_refs_only_locked",
    "runtime_handoff_implementation_refs_only_locked",
    "api_shell_product_handoff_refs_only_locked",
    "doc_runtime_implementation_plan_contract_ref_only_locked",
    "doc_runtime_implementation_plan_qa_ref_only_locked",
    "post_lock_planning_gate_ref_only_locked",
    "readiness_lock_qa_ref_only_locked",
    "readiness_lock_manifest_ref_only_locked",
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
}
_REPORT_ONLY_LOCK_TRUE_FLAGS = {
    "doc_runtime_implementation_plan1_locked",
    "doc_runtime_implementation_plan_qa1_locked",
    "doc_runtime_implementation_matrix1_locked",
    "doc_runtime_implementation_qa1_locked",
}
_FUTURE_TRUE_FLAGS = {
    "future_actual_doc_runtime_implementation_requires_new_explicit_phase",
    "future_parser_runtime_requires_new_explicit_phase",
    "future_ocr_runtime_requires_new_explicit_phase",
    "future_vlm_provider_runtime_requires_new_explicit_phase",
    "future_output_implementation_requires_new_explicit_phase",
    "future_benchmark_execution_requires_new_explicit_phase",
    "future_api_shell_product_runtime_requires_new_explicit_phase",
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
_QA_TRUE_FLAGS = {
    "lock_manifest_audited",
    "lock_tests_audited",
    "lock_doc_audited",
    "locked_sequence_verified",
    "locked_sha_refs_verified",
    "post_lock_planning_gate_sha_ref_verified",
    "readiness_lock_qa_sha_ref_verified",
    "readiness_lock_manifest_sha_ref_verified",
    "future_explicit_phase_requirements_verified",
    "implementation_planning_only_lock_verified",
    "implementation_not_approved_lock_verified",
    "implementation_not_started_lock_verified",
    "runtime_enablement_not_approved_lock_verified",
    "positive_implementation_claims_absent_lock_verified",
    "static_matrix_boundary_lock_verified",
    "refs_only_boundary_lock_verified",
    "prerequisite_ref_boundary_lock_verified",
    "false_only_gate_boundary_lock_verified",
    "decision_allowlist_boundary_lock_verified",
    "matrix_row_coverage_lock_verified",
    "matrix_required_refs_lock_verified",
    "matrix_prerequisite_refs_lock_verified",
    "matrix_false_only_rows_lock_verified",
    "doc_runtime_implementation_plan1_lock_verified",
    "doc_runtime_implementation_plan_qa1_lock_verified",
    "doc_runtime_implementation_matrix1_lock_verified",
    "doc_runtime_implementation_qa1_lock_verified",
    "document_runtime_implementation_refs_only_lock_verified",
    "parser_implementation_refs_only_lock_verified",
    "partition_implementation_refs_only_lock_verified",
    "ocr_implementation_refs_only_lock_verified",
    "vlm_implementation_refs_only_lock_verified",
    "provider_model_implementation_refs_only_lock_verified",
    "output_implementation_refs_only_lock_verified",
    "benchmark_implementation_refs_only_lock_verified",
    "runtime_handoff_implementation_refs_only_lock_verified",
    "api_shell_product_handoff_refs_only_lock_verified",
    "doc_runtime_implementation_plan_contract_ref_only_lock_verified",
    "doc_runtime_implementation_plan_qa_ref_only_lock_verified",
    "post_lock_planning_gate_ref_only_lock_verified",
    "readiness_lock_qa_ref_only_lock_verified",
    "readiness_lock_manifest_ref_only_lock_verified",
    "public_element_canonical_output_lock_verified",
    "markdown_future_derived_export_only_lock_verified",
    "paddleocr_ocr_layout_boundary_lock_verified",
    "deepseek_ocr_vlm_provider_boundary_lock_verified",
    "runtime_enablement_lockout_verified",
    "provider_model_runtime_lockout_verified",
    "public_api_shell_product_lockout_verified",
    "output_implementation_lockout_verified",
    "benchmark_execution_lockout_verified",
    "dependency_drift_lockout_verified",
    "package_drift_lockout_verified",
}
_FINDING_FIELDS = {
    "lock_findings",
    "sequence_findings",
    "sha_ref_findings",
    "implementation_claim_findings",
    "forbidden_field_findings",
    "runtime_drift_findings",
    "root_lock_package_findings",
    "output_boundary_findings",
    "egg_info_commit_findings",
}
_QA_FINDING_FIELDS = {*_FINDING_FIELDS, "existing_test_coverage_findings"}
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
_FORBIDDEN_MATERIAL_FIELDS = {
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
    "Machine " + "Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}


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


def test_lock1_artifacts_and_manifest_identity() -> None:
    assert os.path.exists(_MANIFEST_PATH)
    assert os.path.exists(_LOCK_REPORT_PATH)
    assert os.path.exists(_LOCK_DOC_PATH)
    assert os.path.exists(_LOCK_TEST_PATH)
    manifest = _read_json(_MANIFEST_PATH)
    assert manifest["phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION-LOCK1"
    assert manifest["baseline_sha"] == "7e2d09ed0b627c90acbec4fe529b4f4e680f87c0"
    assert manifest["lock_type"] == "static_doc_runtime_implementation_planning_boundary_lock"
    assert manifest["latest_completed_phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION-QA1"
    assert manifest["known_unrelated_dirty_workspace_ignored"] is True
    assert manifest["locked_sequence"] == _LOCKED_SEQUENCE
    assert manifest["locked_sha_refs"] == _LOCKED_SHA_REFS
    assert manifest["post_lock_planning_gate_sha_ref"] == (
        "5c74abe101c0924890bc16fe93f851b057a51d42"
    )
    assert manifest["readiness_lock_qa_sha_ref"] == "fc46cc5f457c7fead3e62c321518c7baba7db488"
    assert manifest["readiness_lock_manifest_sha_ref"] == (
        "dc87f460a6caa83b3b8fc56165224582befd9616"
    )


def test_lock_semantics_and_runtime_flags() -> None:
    manifest = _read_json(_MANIFEST_PATH)
    report = _read_json(_LOCK_REPORT_PATH)
    for artifact in (manifest, report):
        for key in _COMMON_LOCK_TRUE_FLAGS:
            assert artifact[key] is True, key
    for key in _FUTURE_TRUE_FLAGS:
        assert manifest[key] is True, key
    for key in _REPORT_ONLY_LOCK_TRUE_FLAGS:
        assert report[key] is True, key
    locked_runtime_flags = manifest["locked_runtime_flags"]
    assert isinstance(locked_runtime_flags, Mapping)
    assert set(cast("Mapping[str, object]", locked_runtime_flags)) == _RUNTIME_FALSE_FLAGS
    for key in _RUNTIME_FALSE_FLAGS:
        assert cast("Mapping[str, object]", locked_runtime_flags)[key] is False, key
        assert report[key] is False, key


def test_existing_implementation_reports_remain_consistent() -> None:
    for path in (
        "validation/p6k_doc_runtime_implementation1_matrix.json",
        "validation/p6k_doc_runtime_implementation1_report.json",
        "validation/p6k_doc_runtime_implementation_qa1_report.json",
        "validation/p6k_doc_runtime_implementation_plan1_report.json",
        "validation/p6k_doc_runtime_implementation_plan_qa1_report.json",
        "validation/p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_report.json",
        "validation/p6k_doc_runtime_readiness_lock_qa1_report.json",
        "validation/p6k_doc_runtime_readiness_lock1_report.json",
    ):
        artifact = _read_json(path)
        assert artifact
        if "ideal_kernel_route_health" in artifact:
            assert artifact["ideal_kernel_route_health"] == "healthy", path
        for key in _RUNTIME_FALSE_FLAGS:
            if key in artifact:
                assert artifact[key] is False, f"{path}:{key}"
    qa_report = _read_json("validation/p6k_doc_runtime_implementation_qa1_report.json")
    for key in (
        "doc_runtime_implementation_matrix_audited",
        "implementation_planning_only_verified",
        "implementation_not_approved_verified",
        "implementation_not_started_verified",
        "runtime_enablement_not_approved_verified",
        "positive_implementation_claims_absent_verified",
        "matrix_row_coverage_verified",
        "matrix_required_refs_verified",
        "matrix_prerequisite_refs_verified",
        "matrix_decision_allowlist_verified",
        "matrix_false_only_rows_verified",
    ):
        assert qa_report[key] is True, key


def test_runtime_absence_and_package_invariants() -> None:
    assert not os.path.exists("packages/zephyr-ocr")
    for path in (
        "packages/zephyr-core/src/zephyr_core/doc_runtime",
        "packages/zephyr-core/src/zephyr_core/document_runtime",
        "packages/zephyr-core/src/zephyr_core/parser_runtime",
        "packages/zephyr-core/src/zephyr_core/partition_runtime",
        "packages/zephyr-core/src/zephyr_core/ocr_runtime",
        "packages/zephyr-core/src/zephyr_core/paddleocr_runtime",
        "packages/zephyr-core/src/zephyr_core/vlm_runtime",
        "packages/zephyr-core/src/zephyr_core/local_document_vlm_runtime",
        "packages/zephyr-core/src/zephyr_core/provider_runtime",
        "packages/zephyr-core/src/zephyr_core/model_runtime",
        "packages/zephyr-core/src/zephyr_core/gpu_runtime",
        "packages/zephyr-core/src/zephyr_core/public_api_runtime",
        "packages/zephyr-core/src/zephyr_core/benchmark_runtime",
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


def test_no_forbidden_positive_values_or_material_fields() -> None:
    manifest = _read_json(_MANIFEST_PATH)
    report = _read_json(_LOCK_REPORT_PATH)
    qa_report = _read_json(_QA_REPORT_PATH)
    string_values = {
        value
        for artifact in (manifest, report, qa_report)
        for value in _walk(artifact)
        if isinstance(value, str)
    }
    assert string_values.isdisjoint(_FORBIDDEN_POSITIVE_VALUES)
    mapping_keys = {
        key
        for artifact in (manifest, report, qa_report)
        for key in _walk(artifact)
        if isinstance(key, str)
    }
    assert mapping_keys.isdisjoint(_FORBIDDEN_MATERIAL_FIELDS)


def test_lock_qa_report_consistency() -> None:
    report = _read_json(_QA_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION-LOCK-QA1"
    assert report["baseline_sha"] == "715280f9610ce0b17c88898cf67201a8ce6d65af"
    assert report["latest_completed_phase"] == "P6K-DOC-RUNTIME-IMPLEMENTATION-LOCK1"
    for key in _QA_TRUE_FLAGS:
        assert report[key] is True, key
    for key in _RUNTIME_FALSE_FLAGS:
        assert report[key] is False, key
    for key in _QA_FINDING_FIELDS:
        assert report[key] == 0, key
    assert report["ideal_kernel_route_health"] == "healthy"
    assert report["followups"] == [
        "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-PLANNING-GATE-OR-P6K-DOC-RUNTIME-IMPLEMENTATION-LOCK2"
    ]
