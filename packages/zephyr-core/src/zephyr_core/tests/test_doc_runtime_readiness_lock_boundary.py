from __future__ import annotations

import json
import os
import re
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_LOCK_MANIFEST_PATH = "validation/p6k_doc_runtime_readiness_lock1_manifest.json"
_LOCK_REPORT_PATH = "validation/p6k_doc_runtime_readiness_lock1_report.json"
_LOCK_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_READINESS_LOCK1_BOUNDARY.md"
_MATRIX_REPORT_PATH = "validation/p6k_doc_runtime_readiness1_report.json"
_QA_REPORT_PATH = "validation/p6k_doc_runtime_readiness_qa1_report.json"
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

_LOCKED_SEQUENCE = [
    "P6K-DOC-RUNTIME-READINESS-PLAN1",
    "P6K-DOC-RUNTIME-READINESS-PLAN-QA1",
    "P6K-DOC-RUNTIME-READINESS1",
    "P6K-DOC-RUNTIME-READINESS-QA1",
]
_LOCKED_SHA_REFS = {
    "P6K-DOC-RUNTIME-READINESS-PLAN1": "995717e868daf7e3c2b9ce3f55918d9ee7d1f1e1",
    "P6K-DOC-RUNTIME-READINESS-PLAN-QA1": "85fe7947d8a4ea1f815a13c3c69c1e2c30f1a91c",
    "P6K-DOC-RUNTIME-READINESS1": "840e01818d8e98606b5377ac0283b5115054083a",
    "P6K-DOC-RUNTIME-READINESS-QA1": "22b8faa7fe06a5b9be09b46637f3aa01ce89ec27",
}
_LOCK_TRUE_FLAGS = {
    "readiness_review_planning_only_locked",
    "positive_readiness_claims_absent_locked",
    "static_matrix_boundary_locked",
    "refs_only_boundary_locked",
    "false_only_gate_boundary_locked",
    "prerequisite_ref_boundary_locked",
    "public_element_canonical_output_locked",
    "markdown_future_derived_export_only_locked",
    "paddleocr_ocr_layout_boundary_locked",
    "deepseek_ocr_vlm_provider_boundary_locked",
    "runtime_enablement_locked_out",
    "provider_model_runtime_locked_out",
    "public_api_shell_product_locked_out",
    "output_implementation_locked_out",
    "dependency_drift_locked_out",
    "future_actual_doc_runtime_readiness_requires_new_explicit_phase",
    "future_doc_runtime_enablement_requires_new_explicit_phase",
    "future_provider_model_runtime_requires_new_explicit_phase",
    "future_public_api_shell_product_requires_new_explicit_phase",
    "future_output_implementation_requires_new_explicit_phase",
}
_REPORT_TRUE_FLAGS = {
    "known_unrelated_dirty_workspace_ignored",
    "lock_manifest_added",
    "lock_tests_added",
    "lock_doc_added",
    "readiness_review_planning_only_locked",
    "positive_readiness_claims_absent_locked",
    "static_matrix_boundary_locked",
    "refs_only_boundary_locked",
    "false_only_gate_boundary_locked",
    "prerequisite_ref_boundary_locked",
    "public_element_canonical_output_locked",
    "markdown_future_derived_export_only_locked",
    "paddleocr_ocr_layout_boundary_locked",
    "deepseek_ocr_vlm_provider_boundary_locked",
    "doc_runtime_readiness_plan1_locked",
    "doc_runtime_readiness_plan_qa1_locked",
    "doc_runtime_readiness_matrix1_locked",
    "doc_runtime_readiness_qa1_locked",
    "future_actual_doc_runtime_readiness_requires_new_explicit_phase",
    "future_doc_runtime_enablement_requires_new_explicit_phase",
    "future_provider_model_runtime_requires_new_explicit_phase",
    "future_public_api_shell_product_requires_new_explicit_phase",
    "future_output_implementation_requires_new_explicit_phase",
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
_MATRIX_TRUE_FLAGS = {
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
}
_QA_TRUE_FLAGS = {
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
_LOCK_FINDING_FIELDS = {
    "lock_findings",
    "runtime_drift_findings",
    "root_lock_package_findings",
    "output_boundary_findings",
    "readiness_claim_findings",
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


def _assert_no_positive_readiness_claims_in_text(text: str) -> None:
    for line in text.splitlines():
        normalized = line.lower()
        if not normalized.strip():
            continue
        for value in _FORBIDDEN_READINESS_VALUES:
            pattern = rf"(?<![-_A-Za-z]){re.escape(value)}(?![-_A-Za-z])"
            if re.search(pattern, normalized):
                assert any(marker in normalized for marker in _NEGATED_CLAIM_MARKERS), line


def test_doc_runtime_readiness_lock_manifest_exists_and_is_valid() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    assert manifest["phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK1"
    assert manifest["baseline_sha"] == "22b8faa7fe06a5b9be09b46637f3aa01ce89ec27"
    assert manifest["lock_type"] == "static_doc_runtime_readiness_boundary_lock"
    assert manifest["latest_completed_phase"] == "P6K-DOC-RUNTIME-READINESS-QA1"
    assert manifest["known_unrelated_dirty_workspace_ignored"] is True


def test_doc_runtime_readiness_lock_sequence_and_sha_refs_are_frozen() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    assert manifest["locked_sequence"] == _LOCKED_SEQUENCE
    assert manifest["locked_sha_refs"] == _LOCKED_SHA_REFS


def test_doc_runtime_readiness_lock_boundary_flags_are_locked() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    for flag in _LOCK_TRUE_FLAGS:
        assert manifest[flag] is True, flag
    locked_prerequisites = manifest["locked_prerequisite_refs"]
    assert isinstance(locked_prerequisites, Mapping)
    assert locked_prerequisites == {
        "job_worker_public_status_qa_ref": "p6k_job_worker_public_status_qa1_ref",
        "doc_runtime_orchestration_qa_ref": "p6k_doc_runtime_orchestration_qa1_ref",
        "production_acceptance_qa_ref": "p6k_production_acceptance_qa1_ref",
        "it_stream_public_sync_qa_ref": "p6k_it_stream_public_sync_qa1_ref",
        "source_destination_public_view_qa_ref": "p6k_src_dest_public_view_qa1_ref",
        "route_capability_matrix_ref": "p6k_route_capability1_matrix_ref",
        "plat_public_contract_matrix1_ref": "p6k_plat_public_contract1_matrix_ref",
        "plat_public_contract_matrix2_ref": "p6k_plat_public_contract2_matrix_ref",
    }


def test_doc_runtime_readiness_lock_runtime_flags_are_false() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    runtime_flags_value = manifest["locked_runtime_flags"]
    assert isinstance(runtime_flags_value, Mapping)
    runtime_flags = cast("Mapping[str, object]", runtime_flags_value)
    assert set(runtime_flags) == _RUNTIME_FALSE_FLAGS
    for flag, value in runtime_flags.items():
        assert value is False, flag


def test_doc_runtime_readiness_lock_forbidden_readiness_values_absent() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    report = _read_json(_LOCK_REPORT_PATH)
    values = {
        value
        for artifact in (manifest, report)
        for value in _walk(artifact)
        if isinstance(value, str)
    }
    assert values.isdisjoint(_FORBIDDEN_READINESS_VALUES)
    _assert_no_positive_readiness_claims_in_text(_read_text(_LOCK_DOC_PATH))


def test_doc_runtime_readiness_lock_forbidden_material_fields_absent() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    values = {value for value in _walk(manifest) if isinstance(value, str)}
    assert values.isdisjoint(_MATERIAL_KEYS)


def test_doc_runtime_readiness_lock_matrix_report_remains_consistent() -> None:
    report = _read_json(_MATRIX_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-READINESS1"
    assert report["ideal_kernel_route_health"] == "healthy"
    for flag in _MATRIX_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    for flag in _RUNTIME_FALSE_FLAGS:
        assert report.get(flag) is False, flag


def test_doc_runtime_readiness_lock_qa_report_remains_consistent() -> None:
    report = _read_json(_QA_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-READINESS-QA1"
    assert report["ideal_kernel_route_health"] == "healthy"
    for flag in _QA_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    for flag in _RUNTIME_FALSE_FLAGS:
        assert report.get(flag) is False, flag
    for field in _FINDING_FIELDS:
        assert report[field] == 0, field


def test_doc_runtime_readiness_lock_self_report_consistency() -> None:
    report = _read_json(_LOCK_REPORT_PATH)
    assert report["phase"] == "P6K-DOC-RUNTIME-READINESS-LOCK1"
    assert report["baseline_sha"] == "22b8faa7fe06a5b9be09b46637f3aa01ce89ec27"
    assert report["task_type"] == "static_doc_runtime_readiness_boundary_lock"
    assert report["latest_completed_phase"] == "P6K-DOC-RUNTIME-READINESS-QA1"
    assert report["ideal_kernel_route_health"] == "healthy"
    for flag in _REPORT_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    for flag in _RUNTIME_FALSE_FLAGS:
        assert report.get(flag) is False, flag
    for field in _LOCK_FINDING_FIELDS:
        assert report[field] == 0, field


def test_existing_doc_runtime_readiness_plan_reports_remain_consistent() -> None:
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


def test_doc_runtime_readiness_lock_runtime_files_absent_from_core_boundary() -> None:
    files = _iter_repo_files()
    assert not os.path.exists("packages/zephyr-ocr")
    allowed_task_files = {
        _LOCK_MANIFEST_PATH,
        _LOCK_REPORT_PATH,
        _LOCK_DOC_PATH,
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


def test_doc_runtime_readiness_lock_root_lock_package_invariants() -> None:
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


def test_doc_runtime_readiness_lock_output_boundary_absence() -> None:
    manifest = _read_json(_LOCK_MANIFEST_PATH)
    runtime_flags = cast("Mapping[str, object]", manifest["locked_runtime_flags"])
    assert runtime_flags["parsed_document_output_added"] is False
    assert runtime_flags["elements_jsonl_output_added"] is False
    assert runtime_flags["markdown_output_added"] is False
    doc = _read_text(_LOCK_DOC_PATH)
    assert "PublicElementV1" in doc
    assert "elements.jsonl" in doc
    assert "future derived export route" in " ".join(doc.split())
