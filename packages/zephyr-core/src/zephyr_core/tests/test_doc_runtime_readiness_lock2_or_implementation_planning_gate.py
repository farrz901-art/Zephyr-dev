from __future__ import annotations

import json
import os
import re
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_GATE_PATH = "validation/p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate.json"
_REPORT_PATH = (
    "validation/p6k_doc_runtime_readiness_lock2_or_implementation_planning_gate_report.json"
)
_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_READINESS_LOCK2_OR_IMPLEMENTATION_PLANNING_GATE.md"
_LOCK_MANIFEST_PATH = "validation/p6k_doc_runtime_readiness_lock1_manifest.json"
_LOCK_REPORT_PATH = "validation/p6k_doc_runtime_readiness_lock1_report.json"
_LOCK_QA_REPORT_PATH = "validation/p6k_doc_runtime_readiness_lock_qa1_report.json"
_MATRIX_REPORT_PATH = "validation/p6k_doc_runtime_readiness1_report.json"
_MATRIX_QA_REPORT_PATH = "validation/p6k_doc_runtime_readiness_qa1_report.json"
_PLAN_REPORT_PATH = "validation/p6k_doc_runtime_readiness_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_doc_runtime_readiness_plan_qa1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_ALLOWED_NEXT_ROUTE_DECISIONS = [
    "requires_lock2_review",
    "requires_implementation_planning_gate",
    "blocked",
    "deferred",
    "requires_qa_review",
    "requires_ci_review",
]
_FORBIDDEN_DIRECT_NEXT_STEPS = {
    "document_runtime_implementation",
    "parser_runtime_implementation",
    "ocr_runtime_implementation",
    "vlm_runtime_implementation",
    "provider_model_runtime_implementation",
    "gpu_runtime_enablement",
    "public_api_runtime_implementation",
    "shell_product_implementation",
    "benchmark_execution",
    "output_implementation",
}
_TRUE_GATE_KEYS = {
    "readiness_review_planning_only",
    "positive_readiness_claims_absent",
    "runtime_enablement_not_approved",
    "implementation_not_started",
    "implementation_planning_only",
}
_REPORT_TRUE_FLAGS = {
    "known_unrelated_dirty_workspace_ignored",
    "planning_gate_added",
    "planning_gate_tests_added",
    "planning_gate_doc_added",
    "readiness_review_planning_only",
    "positive_readiness_claims_absent",
    "runtime_enablement_not_approved",
    "implementation_not_started",
    "implementation_planning_only",
    "lock_manifest_ref_only",
    "lock_qa_ref_only",
    "locked_sequence_carried_forward",
    "locked_sha_refs_carried_forward",
    "runtime_enablement_lockout_carried_forward",
    "provider_model_runtime_lockout_carried_forward",
    "public_api_shell_product_lockout_carried_forward",
    "output_implementation_lockout_carried_forward",
    "dependency_drift_lockout_carried_forward",
    "future_explicit_phase_requirements_carried_forward",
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
    "gate_findings",
    "decision_boundary_findings",
    "readiness_claim_findings",
    "implementation_claim_findings",
    "runtime_drift_findings",
    "root_lock_package_findings",
    "output_boundary_findings",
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
    "document_runtime_ready",
    "parser_ready",
    "ocr_ready",
    "vlm_ready",
    "provider_ready",
    "model_ready",
    "gpu_ready",
    "implementation_ready",
    "implementation_approved",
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
    "without",
    "absent",
    "never",
    "out",
)


def _read_text(path: str) -> str:
    with open(path, encoding="utf-8") as file:
        return file.read()


def _read_json(path: str) -> Mapping[str, object]:
    with open(path, encoding="utf-8") as file:
        value = json.load(file)
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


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


def _assert_no_positive_claims_in_text(text: str) -> None:
    for line in text.splitlines():
        normalized = line.lower()
        if not normalized.strip():
            continue
        for value in _FORBIDDEN_POSITIVE_VALUES:
            pattern = rf"(?<![-_A-Za-z]){re.escape(value)}(?![-_A-Za-z])"
            if re.search(pattern, normalized):
                assert any(marker in normalized for marker in _NEGATED_CLAIM_MARKERS), line


def test_doc_runtime_readiness_planning_gate_json_exists_and_is_valid() -> None:
    gate = _read_json(_GATE_PATH)
    assert gate["phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK2-OR-IMPLEMENTATION-PLANNING-GATE"
    assert gate["gate_type"] == "static_post_lock_doc_runtime_readiness_planning_gate"
    assert gate["baseline_sha"] == "fc46cc5f457c7fead3e62c321518c7baba7db488"
    assert gate["latest_completed_phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK-QA1"
    assert gate["known_unrelated_dirty_workspace_ignored"] is True
    assert gate["locked_sequence_ref"] == "p6k_doc_runtime_readiness_lock1_manifest_ref"
    assert gate["lock_qa_ref"] == "p6k_doc_runtime_readiness_lock_qa1_ref"
    for key in _TRUE_GATE_KEYS:
        assert gate[key] is True, key


def test_doc_runtime_readiness_planning_gate_route_decision_is_planning_only() -> None:
    gate = _read_json(_GATE_PATH)
    assert gate["allowed_next_route_decisions"] == _ALLOWED_NEXT_ROUTE_DECISIONS
    assert gate["selected_next_route_decision"] in _ALLOWED_NEXT_ROUTE_DECISIONS
    assert gate["selected_next_route_decision"] == "requires_implementation_planning_gate"
    assert gate["alternate_next_route_decision"] == "requires_lock2_review"
    assert "separate explicit implementation-planning gate" in str(
        gate["selected_next_route_rationale"]
    )
    assert "second lock pass" in str(gate["alternate_next_route_rationale"])


def test_doc_runtime_readiness_planning_gate_forbidden_direct_steps_present() -> None:
    gate = _read_json(_GATE_PATH)
    direct_steps = gate["forbidden_direct_next_steps"]
    assert isinstance(direct_steps, list)
    direct_step_values = cast("list[str]", direct_steps)
    assert set(direct_step_values) == _FORBIDDEN_DIRECT_NEXT_STEPS


def test_doc_runtime_readiness_planning_gate_prerequisites_and_locks_true() -> None:
    gate = _read_json(_GATE_PATH)
    for key in (
        "gate_prerequisites",
        "boundary_locks_carried_forward",
        "future_explicit_phase_requirements_carried_forward",
    ):
        nested = gate[key]
        assert isinstance(nested, Mapping)
        nested_flags = cast("Mapping[str, object]", nested)
        assert nested_flags
        for flag, value in nested_flags.items():
            assert value is True, flag


def test_doc_runtime_readiness_planning_gate_runtime_flags_false() -> None:
    gate = _read_json(_GATE_PATH)
    runtime_flags_value = gate["runtime_flags"]
    assert isinstance(runtime_flags_value, Mapping)
    runtime_flags = cast("Mapping[str, object]", runtime_flags_value)
    assert set(runtime_flags) == _RUNTIME_FALSE_FLAGS
    for flag, value in runtime_flags.items():
        assert value is False, flag


def test_doc_runtime_readiness_planning_gate_no_positive_claims() -> None:
    gate = _read_json(_GATE_PATH)
    report = _read_json(_REPORT_PATH)
    values = {
        value for artifact in (gate, report) for value in _walk(artifact) if isinstance(value, str)
    }
    assert values.isdisjoint(_FORBIDDEN_POSITIVE_VALUES)
    _assert_no_positive_claims_in_text(_read_text(_DOC_PATH))
    test_text_without_constant_values = "\n".join(
        line
        for line in _read_text(__file__.replace("\\", "/")).splitlines()
        if not line.strip().startswith('"') and "RUNTIME_READY: Final[bool] = False" not in line
    )
    _assert_no_positive_claims_in_text(test_text_without_constant_values)


def test_doc_runtime_readiness_planning_gate_forbidden_material_fields_absent() -> None:
    gate = _read_json(_GATE_PATH)
    report = _read_json(_REPORT_PATH)
    values = {
        value for artifact in (gate, report) for value in _walk(artifact) if isinstance(value, str)
    }
    assert values.isdisjoint(_MATERIAL_KEYS)


def test_doc_runtime_readiness_planning_gate_prior_lock_reports_consistent() -> None:
    lock = _read_json(_LOCK_MANIFEST_PATH)
    lock_report = _read_json(_LOCK_REPORT_PATH)
    lock_qa = _read_json(_LOCK_QA_REPORT_PATH)
    assert lock["phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK1"
    assert lock_report["phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK1"
    assert lock_qa["phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK-QA1"
    assert lock["ideal_kernel_route_health"] == "healthy"
    assert lock_report["ideal_kernel_route_health"] == "healthy"
    assert lock_qa["ideal_kernel_route_health"] == "healthy"
    assert lock_qa["locked_sequence_verified"] is True
    assert lock_qa["locked_sha_refs_verified"] is True
    for flag in _RUNTIME_FALSE_FLAGS:
        if flag in lock_report:
            assert lock_report[flag] is False, flag
        if flag in lock_qa:
            assert lock_qa[flag] is False, flag


def test_doc_runtime_readiness_planning_gate_prior_readiness_reports_consistent() -> None:
    reports = [
        _read_json(_PLAN_REPORT_PATH),
        _read_json(_PLAN_QA_REPORT_PATH),
        _read_json(_MATRIX_REPORT_PATH),
        _read_json(_MATRIX_QA_REPORT_PATH),
    ]
    for report in reports:
        assert report["known_unrelated_dirty_workspace_ignored"] is True
        assert report["ideal_kernel_route_health"] == "healthy"
        for flag in _RUNTIME_FALSE_FLAGS:
            if flag in report:
                assert report[flag] is False, flag
    assert reports[2]["readiness_review_planning_only"] is True
    assert reports[2]["positive_readiness_claims_absent"] is True
    assert reports[3]["readiness_review_planning_only_verified"] is True
    assert reports[3]["positive_readiness_claims_absent"] is True


def test_doc_runtime_readiness_planning_gate_runtime_files_absent() -> None:
    files = _iter_repo_files()
    assert not os.path.exists("packages/zephyr-ocr")
    allowed_task_files = {_GATE_PATH, _REPORT_PATH, _DOC_PATH, __file__.replace("\\", "/")}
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


def test_doc_runtime_readiness_planning_gate_root_lock_package_invariants() -> None:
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


def test_doc_runtime_readiness_planning_gate_report_consistency() -> None:
    report = _read_json(_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK2-OR-IMPLEMENTATION-PLANNING-GATE"
    assert report["baseline_sha"] == "fc46cc5f457c7fead3e62c321518c7baba7db488"
    assert report["task_type"] == "static_post_lock_doc_runtime_readiness_planning_gate"
    assert report["latest_completed_phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK-QA1"
    assert report["selected_next_route_decision"] == "requires_implementation_planning_gate"
    assert report["alternate_next_route_decision"] == "requires_lock2_review"
    for flag in _REPORT_TRUE_FLAGS:
        assert report[flag] is True, flag
    for flag in _RUNTIME_FALSE_FLAGS:
        assert report[flag] is False, flag
    for field in _FINDING_FIELDS:
        assert report[field] == 0, field
    assert report["ideal_kernel_route_health"] == "healthy"
