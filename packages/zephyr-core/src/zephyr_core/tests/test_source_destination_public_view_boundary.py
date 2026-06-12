from __future__ import annotations

import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_src_dest_public_view1_matrix.json"
_REPORT_PATH = "validation/p6k_src_dest_public_view1_report.json"
_DOC_PATH = "docs/p6k/P6K_SRC_DEST_PUBLIC_VIEW1_BOUNDARY.md"
_PLAN_REPORT_PATH = "validation/p6k_src_dest_public_view_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_src_dest_public_view_plan_qa1_report.json"
_PLAT1_REPORT_PATH = "validation/p6k_plat_public_contract1_report.json"
_PLAT2_REPORT_PATH = "validation/p6k_plat_public_contract2_report.json"
_PLAT_QA2_REPORT_PATH = "validation/p6k_plat_public_contract_qa2_report.json"
_ROUTE_REPORT_PATH = "validation/p6k_route_capability_qa1_report.json"
_ORCHESTRATION_REPORT_PATH = "validation/p6k_doc_runtime_orchestration_qa1_report.json"
_ACCEPTANCE_REPORT_PATH = "validation/p6k_production_acceptance_qa1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_ROW_SECTIONS = (
    "source_identity_rows",
    "destination_identity_rows",
    "identity_join_rows",
    "projection_rows",
    "status_rows",
    "artifact_link_rows",
    "manifest_rows",
    "visibility_rows",
    "release_gate_rows",
    "handoff_prerequisite_rows",
)
_REQUIRED_ROW_REFS = {
    "source_system_identity_public_view_candidate_ref",
    "source_collection_identity_public_view_candidate_ref",
    "source_document_identity_public_view_candidate_ref",
    "destination_system_identity_public_view_candidate_ref",
    "destination_collection_identity_public_view_candidate_ref",
    "destination_artifact_identity_public_view_candidate_ref",
    "source_destination_identity_join_public_view_candidate_ref",
    "source_identity_projection_public_view_candidate_ref",
    "destination_identity_projection_public_view_candidate_ref",
    "source_destination_status_projection_public_view_candidate_ref",
    "source_destination_artifact_link_public_view_candidate_ref",
    "source_destination_manifest_public_view_candidate_ref",
    "source_destination_visibility_public_view_candidate_ref",
    "source_destination_release_gate_candidate_ref",
    "source_boundary_review_gate_candidate_ref",
    "destination_boundary_review_gate_candidate_ref",
    "artifact_link_review_gate_candidate_ref",
    "visibility_review_gate_candidate_ref",
    "schema_review_gate_candidate_ref",
    "qa_ci_release_gate_candidate_ref",
    "shell_core_boundary_handoff_candidate_ref",
    "out_of_core_product_shell_boundary_candidate_ref",
    "plat_public_contract_matrix1_handoff_ref_candidate_ref",
    "plat_public_contract_matrix2_handoff_ref_candidate_ref",
    "route_capability_matrix_handoff_ref_candidate_ref",
    "doc_orchestration_matrix_handoff_ref_candidate_ref",
    "production_acceptance_matrix_handoff_ref_candidate_ref",
}
_TOP_LEVEL_FALSE_KEYS = {
    "source_runtime_enabled",
    "destination_runtime_enabled",
    "connector_runtime_enabled",
    "connector_execution_enabled",
    "source_ingestion_enabled",
    "destination_write_enabled",
    "sync_runtime_enabled",
    "workflow_runtime_enabled",
    "job_runtime_enabled",
    "worker_runtime_enabled",
    "cache_runtime_enabled",
    "backpressure_runtime_enabled",
    "it_stream_runtime_enabled",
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
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "connector_runtime_allowed",
    "connector_execution_allowed",
    "source_ingestion_allowed",
    "destination_write_allowed",
    "sync_runtime_allowed",
    "workflow_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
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
    "identity_kind",
    "projection_kind",
    "status_kind",
    "visibility_kind",
    "release_gate_kind",
    "source_destination_public_view_plan_contract_ref",
    "source_destination_public_view_plan_qa_ref",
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
    "requires_identity_review",
    "requires_source_boundary_review",
    "requires_destination_boundary_review",
    "requires_artifact_link_review",
    "requires_visibility_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_acceptance_review",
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
    "connector_ready",
    "source_ready",
    "destination_ready",
    "worker_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_MATERIAL_KEYS = {
    "source_connector_payload",
    "destination_connector_payload",
    "connector_execution_payload",
    "source_ingestion_payload",
    "destination_write_payload",
    "sync_runtime_payload",
    "workflow_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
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
    "source_destination_public_view_matrix_added",
    "source_destination_public_view_tests_added",
    "source_destination_public_view_doc_added",
    "source_identity_public_view_refs_only",
    "destination_identity_public_view_refs_only",
    "source_destination_identity_join_refs_only",
    "source_destination_projection_refs_only",
    "source_destination_status_refs_only",
    "source_destination_artifact_link_refs_only",
    "source_destination_manifest_refs_only",
    "source_destination_visibility_refs_only",
    "source_destination_release_gate_refs_only",
    "source_destination_public_view_gates_false_only",
    "source_destination_public_view_plan_contract_ref_only",
    "source_destination_public_view_plan_qa_ref_only",
    "plat_public_contract_matrix1_ref_only",
    "plat_public_contract_matrix2_ref_only",
    "route_capability_matrix_ref_only",
    "doc_runtime_orchestration_matrix_ref_only",
    "production_acceptance_matrix_ref_only",
}
_REPORT_FALSE_FLAGS = {
    "source_runtime_added",
    "destination_runtime_added",
    "connector_runtime_added",
    "connector_execution_added",
    "source_ingestion_added",
    "destination_write_added",
    "sync_runtime_added",
    "workflow_runtime_added",
    "job_runtime_added",
    "worker_runtime_added",
    "cache_runtime_added",
    "backpressure_runtime_added",
    "it_stream_runtime_added",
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
_FORBIDDEN_RUNTIME_FILES = {
    "packages/zephyr-core/src/zephyr_core/source_runtime.py",
    "packages/zephyr-core/src/zephyr_core/destination_runtime.py",
    "packages/zephyr-core/src/zephyr_core/connector_runtime.py",
    "packages/zephyr-core/src/zephyr_core/connector_execution.py",
    "packages/zephyr-core/src/zephyr_core/source_ingestion.py",
    "packages/zephyr-core/src/zephyr_core/destination_write.py",
    "packages/zephyr-core/src/zephyr_core/sync_runtime.py",
    "packages/zephyr-core/src/zephyr_core/workflow_runtime.py",
    "packages/zephyr-core/src/zephyr_core/job_runtime.py",
    "packages/zephyr-core/src/zephyr_core/worker_runtime.py",
    "packages/zephyr-core/src/zephyr_core/cache_runtime.py",
    "packages/zephyr-core/src/zephyr_core/backpressure_runtime.py",
    "packages/zephyr-core/src/zephyr_core/it_stream_runtime.py",
    "packages/zephyr-core/src/zephyr_core/plat_shell_runtime.py",
    "packages/zephyr-core/src/zephyr_core/public_api_runtime.py",
    "packages/zephyr-core/src/zephyr_core/api_server.py",
    "packages/zephyr-core/src/zephyr_core/http_routes.py",
    "packages/zephyr-core/src/zephyr_core/graphql_routes.py",
    "packages/zephyr-core/src/zephyr_core/web_ui.py",
    "packages/zephyr-core/src/zephyr_core/dashboard.py",
    "packages/zephyr-core/src/zephyr_core/account_runtime.py",
    "packages/zephyr-core/src/zephyr_core/tenant_runtime.py",
    "packages/zephyr-core/src/zephyr_core/billing_runtime.py",
    "packages/zephyr-core/src/zephyr_core/commercial_runtime.py",
    "packages/zephyr-core/src/zephyr_core/auth_runtime.py",
    "packages/zephyr-core/src/zephyr_core/route_runtime.py",
    "packages/zephyr-core/src/zephyr_core/orchestration_runtime.py",
    "packages/zephyr-core/src/zephyr_core/production_acceptance_runtime.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_runner.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_dataset_loader.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_scoring.py",
    "packages/zephyr-core/src/zephyr_core/budget_measurement.py",
    "packages/zephyr-core/src/zephyr_core/ocr_worker.py",
    "packages/zephyr-core/src/zephyr_core/vlm_worker.py",
    "packages/zephyr-core/src/zephyr_core/hybrid_worker.py",
}


def _read_text(path: str) -> str:
    with open(path, encoding="utf-8") as file:
        return file.read()


def _read_json(path: str) -> Mapping[str, object]:
    with open(path, encoding="utf-8") as file:
        value = json.load(file)
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


def _as_sequence(value: object) -> Sequence[object]:
    assert isinstance(value, Sequence)
    assert not isinstance(value, str | bytes | bytearray)
    return cast("Sequence[object]", value)


def _as_mapping(value: object) -> Mapping[str, object]:
    assert isinstance(value, Mapping)
    return cast("Mapping[str, object]", value)


def _rows(matrix: Mapping[str, object]) -> list[Mapping[str, object]]:
    rows: list[Mapping[str, object]] = []
    for section in _ROW_SECTIONS:
        section_rows = _as_sequence(matrix[section])
        assert section_rows
        rows.extend(_as_mapping(row) for row in section_rows)
    return rows


def _find_nested_key(value: object, forbidden: set[str]) -> str | None:
    if isinstance(value, Mapping):
        mapping = cast("Mapping[object, object]", value)
        for key, nested in mapping.items():
            if isinstance(key, str) and key in forbidden:
                return key
            found = _find_nested_key(nested, forbidden)
            if found is not None:
                return found
    elif isinstance(value, Sequence) and not isinstance(value, str | bytes | bytearray):
        for nested in cast("Sequence[object]", value):
            found = _find_nested_key(nested, forbidden)
            if found is not None:
                return found
    return None


def _row_by_ref(rows: Sequence[Mapping[str, object]], row_ref: str) -> Mapping[str, object]:
    for row in rows:
        if row.get("row_ref") == row_ref:
            return row
    raise AssertionError(f"missing row_ref {row_ref}")


def test_source_destination_public_view_matrix_json_exists_and_is_valid() -> None:
    matrix = _read_json(_MATRIX_PATH)
    assert matrix["phase"] == "P6K-SRC-DEST-PUBLIC-VIEW1"
    assert matrix["baseline_sha"] == "95035dabe5c5b8729f97b50220af5feab2ba2772"
    assert matrix["matrix_type"] == "static_source_destination_public_view_decision_matrix"
    assert matrix["latest_completed_phase"] == "P6K-SRC-DEST-PUBLIC-VIEW-PLAN-QA1"
    assert matrix["public_element_canonical_output_preserved"] is True


def test_source_destination_public_view_top_level_refs_and_flags_exist() -> None:
    matrix = _read_json(_MATRIX_PATH)
    assert (
        matrix["source_destination_public_view_plan_contract_ref"]
        == "p6k_src_dest_public_view_plan1_contract_ref"
    )
    assert (
        matrix["source_destination_public_view_plan_qa_ref"]
        == "p6k_src_dest_public_view_plan_qa1_ref"
    )
    assert matrix["plat_public_contract_matrix1_ref"] == "p6k_plat_public_contract1_matrix_ref"
    assert matrix["plat_public_contract_matrix2_ref"] == "p6k_plat_public_contract2_matrix_ref"
    assert matrix["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert (
        matrix["doc_runtime_orchestration_matrix_ref"]
        == "p6k_doc_runtime_orchestration1_matrix_ref"
    )
    assert matrix["production_acceptance_matrix_ref"] == "p6k_production_acceptance1_matrix_ref"
    for key in _TOP_LEVEL_FALSE_KEYS:
        assert matrix[key] is False, key


def test_source_destination_public_view_required_row_refs_exist() -> None:
    rows = _rows(_read_json(_MATRIX_PATH))
    row_refs = {str(row["row_ref"]) for row in rows}
    assert row_refs == _REQUIRED_ROW_REFS
    assert len(row_refs) == len(rows)


def test_source_destination_public_view_rows_have_required_ref_only_shape() -> None:
    rows = _rows(_read_json(_MATRIX_PATH))
    for row in rows:
        assert set(row) >= _REQUIRED_ROW_KEYS
        assert row["source_destination_public_view_plan_contract_ref"] == (
            "p6k_src_dest_public_view_plan1_contract_ref"
        )
        assert row["source_destination_public_view_plan_qa_ref"] == (
            "p6k_src_dest_public_view_plan_qa1_ref"
        )
        assert row["plat_public_contract_matrix1_ref"] == "p6k_plat_public_contract1_matrix_ref"
        assert row["plat_public_contract_matrix2_ref"] == "p6k_plat_public_contract2_matrix_ref"
        assert row["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
        assert (
            row["doc_runtime_orchestration_matrix_ref"]
            == "p6k_doc_runtime_orchestration1_matrix_ref"
        )
        assert row["production_acceptance_matrix_ref"] == "p6k_production_acceptance1_matrix_ref"
        assert _as_sequence(row["prerequisite_refs"])
        assert _as_sequence(row["required_future_reviews"])


def test_source_destination_public_view_candidate_sections_are_boundary_only() -> None:
    rows = _rows(_read_json(_MATRIX_PATH))
    assert (
        _row_by_ref(rows, "source_system_identity_public_view_candidate_ref")["surface_kind"]
        == "source_identity_public_view"
    )
    assert (
        _row_by_ref(rows, "destination_system_identity_public_view_candidate_ref")["surface_kind"]
        == "destination_identity_public_view"
    )
    assert (
        _row_by_ref(rows, "source_destination_identity_join_public_view_candidate_ref")[
            "surface_kind"
        ]
        == "source_destination_identity_join_view"
    )
    assert (
        _row_by_ref(rows, "source_identity_projection_public_view_candidate_ref")["projection_kind"]
        == "read_only_identity_projection"
    )
    assert (
        _row_by_ref(rows, "source_destination_status_projection_public_view_candidate_ref")[
            "projection_kind"
        ]
        == "read_only_status_projection"
    )
    assert (
        _row_by_ref(rows, "source_destination_artifact_link_public_view_candidate_ref")[
            "projection_kind"
        ]
        == "artifact_link_projection"
    )
    assert (
        _row_by_ref(rows, "source_destination_manifest_public_view_candidate_ref")[
            "projection_kind"
        ]
        == "manifest_projection"
    )
    assert (
        _row_by_ref(rows, "source_destination_visibility_public_view_candidate_ref")[
            "decision_kind"
        ]
        == "requires_visibility_review"
    )
    assert (
        _row_by_ref(rows, "source_destination_release_gate_candidate_ref")["decision_kind"]
        == "requires_release_review"
    )


def test_source_destination_public_view_handoff_rows_are_review_only() -> None:
    rows = _rows(_read_json(_MATRIX_PATH))
    for row_ref in {
        "shell_core_boundary_handoff_candidate_ref",
        "out_of_core_product_shell_boundary_candidate_ref",
        "plat_public_contract_matrix1_handoff_ref_candidate_ref",
        "plat_public_contract_matrix2_handoff_ref_candidate_ref",
        "route_capability_matrix_handoff_ref_candidate_ref",
        "doc_orchestration_matrix_handoff_ref_candidate_ref",
        "production_acceptance_matrix_handoff_ref_candidate_ref",
    }:
        row = _row_by_ref(rows, row_ref)
        assert row["review_status"] == "review_required"
        assert row["prerequisite_satisfied"] is False
        assert row["decision_kind"] in _ALLOWED_DECISIONS


def test_source_destination_public_view_all_gates_false_and_decisions_allowlisted() -> None:
    rows = _rows(_read_json(_MATRIX_PATH))
    for row in rows:
        for field in _FALSE_GATE_FIELDS:
            assert row[field] is False, f"{row['row_ref']} {field}"
        assert row["decision_kind"] in _ALLOWED_DECISIONS
        assert row["decision_kind"] not in _FORBIDDEN_READINESS_VALUES
        assert row["review_status"] not in _FORBIDDEN_READINESS_VALUES
        assert row["status_kind"] not in _FORBIDDEN_READINESS_VALUES


def test_source_destination_public_view_material_fields_absent_recursively() -> None:
    matrix = _read_json(_MATRIX_PATH)
    assert _find_nested_key(matrix, _MATERIAL_KEYS) is None
    text = json.dumps(matrix, sort_keys=True)
    for forbidden in _FORBIDDEN_READINESS_VALUES:
        assert f'"{forbidden}"' not in text


def test_source_destination_public_view_runtime_files_absent() -> None:
    for path in _FORBIDDEN_RUNTIME_FILES:
        assert not os.path.exists(path), path
    assert not os.path.exists("packages/zephyr-ocr")


def test_source_destination_public_view_dependency_and_vlm_invariants() -> None:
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


def test_source_destination_public_view_output_boundary_is_preserved() -> None:
    matrix_text = _read_text(_MATRIX_PATH)
    doc_text = _read_text(_DOC_PATH)
    assert "PublicElementV1" in matrix_text
    assert "elements.jsonl" in matrix_text
    assert "PublicElementV1" in doc_text
    assert "elements.jsonl" in doc_text
    assert "future derived export route" in " ".join(doc_text.split())
    matrix = _read_json(_MATRIX_PATH)
    assert matrix["parsed_output_added"] is False
    assert matrix["markdown_output_added"] is False


def test_source_destination_public_view_plan_and_report_consistency() -> None:
    report = _read_json(_REPORT_PATH)
    assert report["phase"] == "P6K-SRC-DEST-PUBLIC-VIEW1"
    assert report["ideal_kernel_route_health"] == "healthy"
    assert report["public_element_canonical_output_preserved"] is True
    for flag in _REPORT_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    for flag in _REPORT_FALSE_FLAGS:
        assert report.get(flag) is False, flag

    plan_report = _read_json(_PLAN_REPORT_PATH)
    plan_qa_report = _read_json(_PLAN_QA_REPORT_PATH)
    assert plan_report["phase"] == "P6K-SRC-DEST-PUBLIC-VIEW-PLAN1"
    assert plan_qa_report["phase"] == "P6K-SRC-DEST-PUBLIC-VIEW-PLAN-QA1"
    assert plan_report["source_destination_public_view_contracts_added"] is True
    assert plan_qa_report["source_destination_public_view_contracts_audited"] is True


def test_source_destination_public_view_upstream_reports_remain_consistent() -> None:
    for path in (
        _PLAT1_REPORT_PATH,
        _PLAT2_REPORT_PATH,
        _PLAT_QA2_REPORT_PATH,
        _ROUTE_REPORT_PATH,
        _ORCHESTRATION_REPORT_PATH,
        _ACCEPTANCE_REPORT_PATH,
    ):
        report = _read_json(path)
        assert report["ideal_kernel_route_health"] == "healthy", path
