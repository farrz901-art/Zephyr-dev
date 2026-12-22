from __future__ import annotations

import json
import os
import re
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_GATE_PATH = "validation/p6k_doc_runtime_runtime_implementation_planning_gate.json"
_REPORT_PATH = "validation/p6k_doc_runtime_runtime_implementation_planning_gate_report.json"
_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_RUNTIME_IMPLEMENTATION_PLANNING_GATE.md"
_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_runtime_implementation_planning_gate.py"
)
_VLM_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src/zephyr_vlm"
_VLM_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REFS = {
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
_ALLOWED_ROUTE_DECISIONS = {
    "requires_runtime_implementation_plan1",
    "requires_actual_implementation_lock2",
    "blocked",
    "deferred",
    "requires_qa_review",
    "requires_ci_review",
    "requires_architecture_review",
    "requires_runtime_design_review",
    "requires_dependency_review",
    "requires_security_review",
}
_GATE_TRUE_FLAGS = {
    "runtime_implementation_planning_gate_only",
    "runtime_implementation_not_approved",
    "runtime_implementation_not_started",
    "runtime_enablement_not_approved",
    "positive_runtime_implementation_claims_absent",
    "actual_implementation_planning_lock_verified",
    "actual_implementation_lock_qa_verified",
    "actual_implementation_matrix_qa_verified",
    "actual_implementation_matrix_verified",
    "actual_implementation_plan_qa_verified",
    "actual_implementation_plan_contracts_verified",
    "actual_implementation_planning_gate_verified",
    "actual_implementation_plan_only_still_locked",
    "actual_implementation_not_approved_still_locked",
    "actual_implementation_not_started_still_locked",
    "implementation_lock_refs_verified",
    "readiness_lock_refs_verified",
    "static_actual_implementation_matrix_carried_forward",
    "refs_only_boundary_carried_forward",
    "prerequisite_ref_boundary_carried_forward",
    "false_only_gate_boundary_carried_forward",
    "decision_allowlist_boundary_carried_forward",
    "matrix_row_coverage_carried_forward",
    "matrix_required_refs_carried_forward",
    "matrix_prerequisite_refs_carried_forward",
    "matrix_false_only_rows_carried_forward",
    "runtime_enablement_locked_out",
    "provider_model_runtime_locked_out",
    "public_api_shell_product_locked_out",
    "output_implementation_locked_out",
    "benchmark_execution_locked_out",
    "dependency_drift_locked_out",
    "package_drift_locked_out",
    "public_element_canonical_output_preserved",
    "markdown_future_derived_export_only",
    "paddleocr_ocr_layout_boundary_preserved",
    "deepseek_ocr_vlm_provider_boundary_preserved",
    "future_runtime_implementation_requires_new_explicit_phase",
    "future_document_runtime_implementation_requires_new_explicit_phase",
    "future_parser_runtime_requires_new_explicit_phase",
    "future_ocr_runtime_requires_new_explicit_phase",
    "future_vlm_provider_runtime_requires_new_explicit_phase",
    "future_output_implementation_requires_new_explicit_phase",
    "future_benchmark_execution_requires_new_explicit_phase",
    "future_api_shell_product_runtime_requires_new_explicit_phase",
    "future_dependency_or_package_change_requires_new_explicit_phase",
}
_REPORT_TRUE_FLAGS = {
    "planning_gate_added",
    "planning_gate_tests_added",
    "planning_gate_doc_added",
    "actual_implementation_lock_qa_ref_only",
    "actual_implementation_lock_manifest_ref_only",
    "actual_implementation_matrix_qa_ref_only",
    "actual_implementation_matrix_ref_only",
    "actual_implementation_plan_qa_ref_only",
    "actual_implementation_plan_contract_ref_only",
    "actual_implementation_planning_gate_ref_only",
    "implementation_lock_qa_ref_only",
    "implementation_lock_manifest_ref_only",
    "implementation_matrix_qa_ref_only",
    "implementation_matrix_ref_only",
    "implementation_plan_qa_ref_only",
    "implementation_plan_contract_ref_only",
    "readiness_lock_refs_only",
    "runtime_enablement_lockout_carried_forward",
    "provider_model_runtime_lockout_carried_forward",
    "public_api_shell_product_lockout_carried_forward",
    "output_implementation_lockout_carried_forward",
    "benchmark_execution_lockout_carried_forward",
    "dependency_drift_lockout_carried_forward",
    "package_drift_lockout_carried_forward",
    *_GATE_TRUE_FLAGS
    - {
        "runtime_enablement_locked_out",
        "provider_model_runtime_locked_out",
        "public_api_shell_product_locked_out",
        "output_implementation_locked_out",
        "benchmark_execution_locked_out",
        "dependency_drift_locked_out",
        "package_drift_locked_out",
    },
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
    "planning_gate_findings",
    "decision_boundary_findings",
    "runtime_implementation_claim_findings",
    "actual_implementation_claim_findings",
    "forbidden_field_findings",
    "runtime_drift_findings",
    "root_lock_package_findings",
    "output_boundary_findings",
    "egg_info_commit_findings",
}
_FORBIDDEN_DIRECT_NEXT_STEPS = {
    "document_runtime_implementation",
    "parser_runtime_implementation",
    "partition_runtime_implementation",
    "unstructured_runtime_call",
    "ocr_runtime_implementation",
    "paddleocr_runtime_call",
    "vlm_runtime_implementation",
    "local_document_vlm_runtime_implementation",
    "provider_model_runtime_implementation",
    "model_download",
    "gpu_runtime_enablement",
    "public_api_runtime_implementation",
    "shell_product_implementation",
    "benchmark_execution",
    "output_implementation",
    "dependency_install",
    "package_creation",
    "runtime_enablement",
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
# explicit-negated-forbidden-positive-values:end
# explicit-negated-forbidden-material-fields:start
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
        "not runtime implementation",
        "not runtime enablement",
        "not cleaned",
        "not staged",
        "not committed",
        "not pushed",
        "not deleted",
        "does not approve",
        "does not enable",
        "does not start",
    ):
        text = text.replace(phrase, "")
    return set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", text))


def test_gate_metadata_decisions_refs_and_sha_refs() -> None:
    gate = _read_json(_GATE_PATH)
    assert gate["phase"] == "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION-PLANNING-GATE"
    assert gate["baseline_sha"] == "2a64f0058c07ea97e57ece05cf70084066ef12ec"
    assert gate["gate_type"] == "static_doc_runtime_runtime_implementation_planning_gate"
    assert gate["latest_completed_phase"] == "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-LOCK-QA1"
    assert gate["known_unrelated_dirty_workspace_ignored"] is True
    assert gate["selected_next_route_decision"] == "requires_runtime_implementation_plan1"
    assert gate["alternate_next_route_decision"] == "requires_actual_implementation_lock2"
    allowed_decisions = cast("Sequence[str]", gate["allowed_next_route_decisions"])
    selected_decision = cast("str", gate["selected_next_route_decision"])
    assert set(allowed_decisions) == _ALLOWED_ROUTE_DECISIONS
    assert selected_decision in allowed_decisions
    for key, value in _REFS.items():
        assert gate[key] == value, key
    for key, value in _SHA_REFS.items():
        assert gate[key] == value, key


def test_gate_and_report_booleans_and_runtime_flags() -> None:
    gate = _read_json(_GATE_PATH)
    report = _read_json(_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION-PLANNING-GATE"
    assert report["baseline_sha"] == "2a64f0058c07ea97e57ece05cf70084066ef12ec"
    assert report["task_type"] == "static_doc_runtime_runtime_implementation_planning_gate"
    for key in _GATE_TRUE_FLAGS:
        assert gate[key] is True, key
    for key in _REPORT_TRUE_FLAGS:
        assert report[key] is True, key
    for key in _FINDING_FIELDS:
        assert report[key] == 0, key
    runtime_flags = gate["runtime_flags"]
    assert isinstance(runtime_flags, dict)
    runtime_flags = cast("Mapping[str, object]", runtime_flags)
    assert set(runtime_flags) == _RUNTIME_FALSE_FLAGS
    for key in _RUNTIME_FALSE_FLAGS:
        assert runtime_flags[key] is False, key
        assert report[key] is False, key
    assert gate["ideal_kernel_route_health"] == "healthy"
    assert report["ideal_kernel_route_health"] == "healthy"


def test_future_candidates_and_forbidden_direct_next_steps() -> None:
    gate = _read_json(_GATE_PATH)
    assert set(cast("Sequence[str]", gate["forbidden_direct_next_steps"])) == (
        _FORBIDDEN_DIRECT_NEXT_STEPS
    )
    candidates = set(cast("Sequence[str]", gate["future_allowed_explicit_phase_candidates"]))
    assert "P6K-DOC-RUNTIME-RUNTIME-IMPLEMENTATION-PLAN1" in candidates
    assert "P6K-DOC-RUNTIME-ACTUAL-IMPLEMENTATION-LOCK2" in candidates


def test_existing_reports_remain_consistent() -> None:
    for path in (
        "validation/p6k_doc_runtime_actual_implementation_lock_qa1_report.json",
        "validation/p6k_doc_runtime_actual_implementation_lock1_report.json",
        "validation/p6k_doc_runtime_actual_implementation_qa1_report.json",
        "validation/p6k_doc_runtime_actual_implementation1_report.json",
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


def test_forbidden_values_and_material_fields_absent() -> None:
    gate = _read_json(_GATE_PATH)
    report = _read_json(_REPORT_PATH)
    string_values = {
        value
        for artifact in (gate, report)
        for value in _walk_values(artifact)
        if isinstance(value, str)
    }
    assert string_values.isdisjoint(_FORBIDDEN_POSITIVE_VALUES)
    mapping_keys = {
        key for artifact in (gate, report) for key in _walk(artifact) if isinstance(key, str)
    }
    mapping_keys -= _FORBIDDEN_DIRECT_NEXT_STEPS
    assert mapping_keys.isdisjoint(_FORBIDDEN_MATERIAL_FIELDS)
    for path in (_DOC_PATH, _TEST_PATH):
        tokens = _safe_text_tokens(path)
        tokens -= _RUNTIME_FALSE_FLAGS
        tokens -= _FORBIDDEN_DIRECT_NEXT_STEPS
        assert tokens.isdisjoint(_FORBIDDEN_POSITIVE_VALUES), path
        assert tokens.isdisjoint(_FORBIDDEN_MATERIAL_FIELDS), path


def test_runtime_absence_and_dependency_invariants() -> None:
    assert os.path.exists(_DOC_PATH)
    assert os.path.exists(_TEST_PATH)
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
