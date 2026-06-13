from __future__ import annotations

import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_job_worker_public_status1_matrix.json"
_REPORT_PATH = "validation/p6k_job_worker_public_status1_report.json"
_DOC_PATH = "docs/p6k/P6K_JOB_WORKER_PUBLIC_STATUS1_BOUNDARY.md"
_PLAN_REPORT_PATH = "validation/p6k_job_worker_public_status_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_job_worker_public_status_plan_qa1_report.json"
_IT_STREAM_REPORT_PATH = "validation/p6k_it_stream_public_sync1_report.json"
_IT_STREAM_QA_REPORT_PATH = "validation/p6k_it_stream_public_sync_qa1_report.json"
_SRC_DEST_REPORT_PATH = "validation/p6k_src_dest_public_view1_report.json"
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
    "pipeline_status_rows",
    "job_status_rows",
    "worker_status_rows",
    "cache_status_rows",
    "backpressure_status_rows",
    "retry_dlq_visibility_rows",
    "manifest_rows",
    "projection_rows",
    "release_gate_rows",
    "handoff_prerequisite_rows",
)
_REQUIRED_ROW_REFS = {
    "pipeline_public_status_candidate_ref",
    "job_public_status_candidate_ref",
    "job_attempt_public_status_candidate_ref",
    "worker_public_status_candidate_ref",
    "worker_pool_public_status_candidate_ref",
    "cache_public_status_candidate_ref",
    "backpressure_public_status_candidate_ref",
    "retry_public_status_review_candidate_ref",
    "dlq_public_status_review_candidate_ref",
    "visibility_timeout_public_status_review_candidate_ref",
    "status_manifest_public_view_candidate_ref",
    "status_projection_public_view_candidate_ref",
    "job_worker_handoff_public_view_candidate_ref",
    "status_surface_review_gate_candidate_ref",
    "job_boundary_review_gate_candidate_ref",
    "worker_boundary_review_gate_candidate_ref",
    "cache_boundary_review_gate_candidate_ref",
    "backpressure_boundary_review_gate_candidate_ref",
    "retry_dlq_review_gate_candidate_ref",
    "visibility_review_gate_candidate_ref",
    "schema_review_gate_candidate_ref",
    "qa_ci_release_gate_candidate_ref",
    "shell_core_boundary_handoff_candidate_ref",
    "out_of_core_product_shell_boundary_candidate_ref",
    "job_worker_public_status_plan_contract_handoff_ref_candidate_ref",
    "job_worker_public_status_plan_qa_handoff_ref_candidate_ref",
    "it_stream_public_sync_matrix_handoff_ref_candidate_ref",
    "it_stream_public_sync_qa_handoff_ref_candidate_ref",
    "source_destination_public_view_matrix_handoff_ref_candidate_ref",
    "source_destination_public_view_qa_handoff_ref_candidate_ref",
    "plat_public_contract_matrix1_handoff_ref_candidate_ref",
    "plat_public_contract_matrix2_handoff_ref_candidate_ref",
    "route_capability_matrix_handoff_ref_candidate_ref",
    "doc_orchestration_matrix_handoff_ref_candidate_ref",
    "production_acceptance_matrix_handoff_ref_candidate_ref",
}
_TOP_LEVEL_FALSE_KEYS = {
    "pipeline_runtime_enabled",
    "job_runtime_enabled",
    "worker_runtime_enabled",
    "worker_pool_runtime_enabled",
    "queue_runtime_enabled",
    "scheduler_runtime_enabled",
    "cache_runtime_enabled",
    "backpressure_runtime_enabled",
    "retry_executor_enabled",
    "replay_executor_enabled",
    "dlq_runtime_enabled",
    "visibility_timeout_runtime_enabled",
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
    "route_runtime_enabled",
    "orchestration_runtime_enabled",
    "production_acceptance_runtime_enabled",
    "parsed_output_added",
    "markdown_output_added",
}
_FALSE_GATE_FIELDS = {
    "pipeline_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "worker_pool_runtime_allowed",
    "queue_runtime_allowed",
    "scheduler_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "retry_executor_allowed",
    "replay_executor_allowed",
    "dlq_runtime_allowed",
    "visibility_timeout_runtime_allowed",
    "it_stream_runtime_allowed",
    "sync_runtime_allowed",
    "stream_processor_allowed",
    "event_bus_allowed",
    "message_queue_allowed",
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
    "route_runtime_allowed",
    "orchestration_runtime_allowed",
    "production_acceptance_runtime_allowed",
    "benchmark_runner_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
    "prerequisite_satisfied",
}
_REQUIRED_ROW_KEYS = {
    "row_ref",
    "row_kind",
    "surface_kind",
    "entity_kind",
    "projection_kind",
    "state_kind",
    "visibility_kind",
    "release_gate_kind",
    "job_worker_public_status_plan_contract_ref",
    "job_worker_public_status_plan_qa_ref",
    "it_stream_public_sync_matrix_ref",
    "it_stream_public_sync_qa_ref",
    "source_destination_public_view_matrix_ref",
    "source_destination_public_view_qa_ref",
    "plat_public_contract_matrix1_ref",
    "plat_public_contract_matrix2_ref",
    "route_capability_matrix_ref",
    "doc_runtime_orchestration_matrix_ref",
    "production_acceptance_matrix_ref",
    "decision_kind",
    "review_status",
    "prerequisite_refs",
    "rationale",
    "required_future_reviews",
    *_FALSE_GATE_FIELDS,
}
_ALLOWED_DECISIONS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_status_review",
    "requires_job_boundary_review",
    "requires_worker_boundary_review",
    "requires_cache_boundary_review",
    "requires_backpressure_boundary_review",
    "requires_retry_dlq_review",
    "requires_visibility_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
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
    "job_ready",
    "worker_ready",
    "queue_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_MATERIAL_KEYS = {
    "pipeline_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "worker_pool_payload",
    "queue_runtime_payload",
    "scheduler_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "retry_executor_payload",
    "replay_executor_payload",
    "dlq_payload",
    "visibility_timeout_payload",
    "runtime_status_payload",
    "heartbeat_payload",
    "it_stream_runtime_payload",
    "sync_runtime_payload",
    "stream_processor_payload",
    "event_bus_payload",
    "message_queue_payload",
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
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "provider_response",
    "model_output",
    "route_execution_payload",
    "orchestration_runtime_config",
    "production_acceptance_runtime_payload",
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
    "job_worker_public_status_matrix_added",
    "job_worker_public_status_tests_added",
    "job_worker_public_status_doc_added",
    "pipeline_status_refs_only",
    "job_status_refs_only",
    "worker_status_refs_only",
    "cache_status_refs_only",
    "backpressure_status_refs_only",
    "retry_dlq_visibility_review_refs_only",
    "status_manifest_refs_only",
    "status_projection_refs_only",
    "job_worker_public_status_gates_false_only",
    "job_worker_public_status_plan_contract_ref_only",
    "job_worker_public_status_plan_qa_ref_only",
    "it_stream_public_sync_matrix_ref_only",
    "it_stream_public_sync_qa_ref_only",
    "source_destination_public_view_matrix_ref_only",
    "source_destination_public_view_qa_ref_only",
    "plat_public_contract_matrix1_ref_only",
    "plat_public_contract_matrix2_ref_only",
    "route_capability_matrix_ref_only",
    "doc_runtime_orchestration_matrix_ref_only",
    "production_acceptance_matrix_ref_only",
}
_REPORT_FALSE_FLAGS = {
    "pipeline_runtime_added",
    "job_runtime_added",
    "worker_runtime_added",
    "worker_pool_runtime_added",
    "queue_runtime_added",
    "scheduler_runtime_added",
    "cache_runtime_added",
    "backpressure_runtime_added",
    "retry_executor_added",
    "replay_executor_added",
    "dlq_runtime_added",
    "visibility_timeout_runtime_added",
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
    "route_runtime_added",
    "orchestration_runtime_added",
    "production_acceptance_runtime_added",
    "benchmark_runner_added",
    "benchmark_dataset_added",
    "benchmark_scoring_added",
    "unstructured_call_added",
    "paddleocr_call_added",
    "vlm_call_added",
    "provider_call_added",
    "model_connection_added",
    "model_weights_downloaded",
    "gpu_runtime_enabled",
    "dependency_changed",
    "root_pyproject_changed",
    "uv_lock_changed",
    "packages_zephyr_vlm_changed",
    "runtime_py_changed",
    "zephyr_ocr_package_created",
    "parsed_document_output_added",
    "markdown_output_added",
    "account_web_billing_commercial_logic_added",
    "commercial_logic_added",
}
_RUNTIME_FORBIDDEN_PATH_MARKERS = {
    "pipeline_runtime",
    "job_runtime",
    "worker_runtime",
    "worker_pool_runtime",
    "queue_runtime",
    "scheduler_runtime",
    "cache_runtime",
    "backpressure_runtime",
    "retry_executor",
    "replay_executor",
    "dlq_runtime",
    "visibility_timeout_runtime",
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
    "route_runtime",
    "orchestration_runtime",
    "production_acceptance_runtime",
    "benchmark_runner",
    "benchmark_dataset",
    "benchmark_scoring",
    "ocr_worker",
    "vlm_worker",
    "hybrid_worker",
}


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


def test_job_worker_public_status_matrix_json_exists_and_is_valid() -> None:
    matrix = _read_json(_MATRIX_PATH)
    assert matrix["phase"] == "P6K-JOB-WORKER-PUBLIC-STATUS1"
    assert matrix["baseline_sha"] == "74111669e5cfbb65faee92b192b74c5fab54bfda"
    assert matrix["matrix_type"] == "static_job_worker_public_status_decision_matrix"
    assert matrix["latest_completed_phase"] == "P6K-JOB-WORKER-PUBLIC-STATUS-PLAN-QA1"
    assert matrix["known_unrelated_dirty_workspace_ignored"] is True
    assert matrix["public_element_canonical_output_preserved"] is True


def test_job_worker_public_status_required_top_level_refs_and_flags_exist() -> None:
    matrix = _read_json(_MATRIX_PATH)
    expected_refs = {
        "job_worker_public_status_plan_contract_ref": (
            "p6k_job_worker_public_status_plan1_contract_ref"
        ),
        "job_worker_public_status_plan_qa_ref": "p6k_job_worker_public_status_plan_qa1_ref",
        "it_stream_public_sync_matrix_ref": "p6k_it_stream_public_sync1_matrix_ref",
        "it_stream_public_sync_qa_ref": "p6k_it_stream_public_sync_qa1_ref",
        "source_destination_public_view_matrix_ref": "p6k_src_dest_public_view1_matrix_ref",
        "source_destination_public_view_qa_ref": "p6k_src_dest_public_view_qa1_ref",
        "plat_public_contract_matrix1_ref": "p6k_plat_public_contract1_matrix_ref",
        "plat_public_contract_matrix2_ref": "p6k_plat_public_contract2_matrix_ref",
        "route_capability_matrix_ref": "p6k_route_capability1_matrix_ref",
        "doc_runtime_orchestration_matrix_ref": "p6k_doc_runtime_orchestration1_matrix_ref",
        "production_acceptance_matrix_ref": "p6k_production_acceptance1_matrix_ref",
    }
    for key, expected in expected_refs.items():
        assert matrix[key] == expected
    for key in _TOP_LEVEL_FALSE_KEYS:
        assert matrix[key] is False, key


def test_job_worker_public_status_required_row_refs_exist() -> None:
    matrix = _read_json(_MATRIX_PATH)
    row_refs = {row["row_ref"] for row in _rows(matrix)}
    assert row_refs == _REQUIRED_ROW_REFS


def test_job_worker_public_status_rows_have_required_keys_and_false_gates() -> None:
    matrix = _read_json(_MATRIX_PATH)
    for row in _rows(matrix):
        assert set(row) >= _REQUIRED_ROW_KEYS
        for field in _FALSE_GATE_FIELDS:
            assert row[field] is False, (row["row_ref"], field)


def test_job_worker_public_status_prerequisite_refs_are_ref_only() -> None:
    matrix = _read_json(_MATRIX_PATH)
    required_refs = {
        "p6k_job_worker_public_status_plan1_contract_ref",
        "p6k_job_worker_public_status_plan_qa1_ref",
        "p6k_it_stream_public_sync1_matrix_ref",
        "p6k_it_stream_public_sync_qa1_ref",
        "p6k_src_dest_public_view1_matrix_ref",
        "p6k_src_dest_public_view_qa1_ref",
        "p6k_plat_public_contract1_matrix_ref",
        "p6k_plat_public_contract2_matrix_ref",
        "p6k_route_capability1_matrix_ref",
        "p6k_doc_runtime_orchestration1_matrix_ref",
        "p6k_production_acceptance1_matrix_ref",
    }
    combined = json.dumps(matrix, sort_keys=True)
    for ref in required_refs:
        assert ref in combined
    for row in _rows(matrix):
        refs = row["prerequisite_refs"]
        assert isinstance(refs, list)
        prerequisite_refs = cast("list[object]", refs)
        assert all(isinstance(ref, str) and ref.endswith("_ref") for ref in prerequisite_refs)


def test_job_worker_public_status_row_semantics_are_static_refs_only() -> None:
    matrix = _read_json(_MATRIX_PATH)
    rows_by_ref = {str(row["row_ref"]): row for row in _rows(matrix)}
    for row_ref in (
        "pipeline_public_status_candidate_ref",
        "job_public_status_candidate_ref",
        "job_attempt_public_status_candidate_ref",
        "worker_public_status_candidate_ref",
        "worker_pool_public_status_candidate_ref",
        "cache_public_status_candidate_ref",
        "backpressure_public_status_candidate_ref",
    ):
        row = rows_by_ref[row_ref]
        assert row["projection_kind"] == "read_only_status_projection"
        assert row["review_status"] == "review_required"
    for row_ref in (
        "retry_public_status_review_candidate_ref",
        "dlq_public_status_review_candidate_ref",
        "visibility_timeout_public_status_review_candidate_ref",
    ):
        row = rows_by_ref[row_ref]
        assert row["projection_kind"] == "no_runtime_projection"
        assert row["decision_kind"] in {"requires_retry_dlq_review", "requires_visibility_review"}
    for row_ref in (
        "status_manifest_public_view_candidate_ref",
        "status_projection_public_view_candidate_ref",
    ):
        assert rows_by_ref[row_ref]["review_status"] == "review_required"
    release_rows = cast("Sequence[Mapping[str, object]]", matrix["release_gate_rows"])
    handoff_rows = cast("Sequence[Mapping[str, object]]", matrix["handoff_prerequisite_rows"])
    for row in [*release_rows, *handoff_rows]:
        assert row["review_status"] == "review_required"


def test_job_worker_public_status_decisions_use_allowlist_only() -> None:
    matrix = _read_json(_MATRIX_PATH)
    for row in _rows(matrix):
        assert row["decision_kind"] in _ALLOWED_DECISIONS


def test_job_worker_public_status_forbidden_readiness_values_absent() -> None:
    matrix = _read_json(_MATRIX_PATH)
    values = {value for value in _walk(matrix) if isinstance(value, str)}
    assert values.isdisjoint(_FORBIDDEN_READINESS_VALUES)


def test_job_worker_public_status_forbidden_material_fields_absent_recursively() -> None:
    matrix = _read_json(_MATRIX_PATH)
    keys = {value for value in _walk(matrix) if isinstance(value, str)}
    assert keys.isdisjoint(_MATERIAL_KEYS)


def test_job_worker_public_status_runtime_files_absent_from_core_boundary() -> None:
    files = _iter_repo_files()
    assert not os.path.exists("packages/zephyr-ocr")
    allowed_task_files = {_MATRIX_PATH, _REPORT_PATH, _DOC_PATH, __file__.replace("\\", "/")}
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


def test_job_worker_public_status_root_lock_package_invariants() -> None:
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


def test_job_worker_public_status_output_boundary_preserved() -> None:
    matrix = _read_json(_MATRIX_PATH)
    report = _read_json(_REPORT_PATH)
    doc = _read_text(_DOC_PATH)
    assert matrix["public_element_canonical_output_preserved"] is True
    assert report["public_element_canonical_output_preserved"] is True
    assert matrix["parsed_output_added"] is False
    assert matrix["markdown_output_added"] is False
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert "PublicElementV1" in doc
    assert "elements.jsonl" in doc
    assert "future derived export route" in " ".join(doc.split())


def test_job_worker_public_status_report_consistency() -> None:
    report = _read_json(_REPORT_PATH)
    assert report["phase"] == "P6K-JOB-WORKER-PUBLIC-STATUS1"
    assert report["ideal_kernel_route_health"] == "healthy"
    assert report["known_unrelated_dirty_workspace_ignored"] is True
    for flag in _REPORT_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    for flag in _REPORT_FALSE_FLAGS:
        assert report.get(flag) is False, flag


def test_existing_job_worker_plan_and_qa_reports_remain_consistent() -> None:
    plan = _read_json(_PLAN_REPORT_PATH)
    qa = _read_json(_PLAN_QA_REPORT_PATH)
    assert plan["phase"] == "P6K-JOB-WORKER-PUBLIC-STATUS-PLAN1"
    assert plan["known_unrelated_dirty_workspace_ignored"] is True
    assert plan["ideal_kernel_route_health"] == "healthy"
    assert qa["phase"] == "P6K-JOB-WORKER-PUBLIC-STATUS-PLAN-QA1"
    assert qa["known_unrelated_dirty_workspace_ignored"] is True
    assert qa["ideal_kernel_route_health"] == "healthy"


@pytest.mark.parametrize(
    "path",
    [
        _IT_STREAM_REPORT_PATH,
        _IT_STREAM_QA_REPORT_PATH,
        _SRC_DEST_REPORT_PATH,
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
        "markdown_output_added",
    ):
        if flag in report:
            assert report[flag] is False, (path, flag)
