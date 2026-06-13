from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping
from copy import deepcopy
from typing import cast

import pytest

from zephyr_core.contracts.v2.job_worker_public_status_plan_contracts import (
    validate_backpressure_public_status_ref_v1,
    validate_cache_public_status_ref_v1,
    validate_job_public_status_ref_v1,
    validate_job_worker_public_status_boundary_set_v1,
    validate_job_worker_public_status_gate_v1,
    validate_job_worker_public_status_release_gate_ref_v1,
    validate_job_worker_public_status_surface_ref_v1,
    validate_job_worker_status_manifest_ref_v1,
    validate_job_worker_status_projection_ref_v1,
    validate_pipeline_public_status_ref_v1,
    validate_retry_dlq_public_status_review_ref_v1,
    validate_worker_public_status_ref_v1,
)
from zephyr_core.contracts.v2.job_worker_public_status_plan_fixtures import (
    valid_backpressure_public_status_ref_fixture_v1,
    valid_cache_public_status_ref_fixture_v1,
    valid_job_public_status_ref_fixture_v1,
    valid_job_worker_public_status_boundary_set_fixture_v1,
    valid_job_worker_public_status_gate_fixture_v1,
    valid_job_worker_public_status_release_gate_ref_fixture_v1,
    valid_job_worker_public_status_surface_ref_fixture_v1,
    valid_job_worker_status_manifest_ref_fixture_v1,
    valid_job_worker_status_projection_ref_fixture_v1,
    valid_pipeline_public_status_ref_fixture_v1,
    valid_retry_dlq_public_status_review_ref_fixture_v1,
    valid_worker_public_status_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_CONTRACT_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/job_worker_public_status_plan_contracts.py"
)
_FIXTURE_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/job_worker_public_status_plan_fixtures.py"
)
_EXPORT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_job_worker_public_status_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_job_worker_public_status_plan_fixtures.py"
)
_PLAN_DOC_PATH = "docs/p6k/P6K_JOB_WORKER_PUBLIC_STATUS_PLAN1_BOUNDARY.md"
_PLAN_REPORT_PATH = "validation/p6k_job_worker_public_status_plan1_report.json"
_QA_DOC_PATH = "docs/p6k/P6K_JOB_WORKER_PUBLIC_STATUS_PLAN_QA1_BOUNDARY_AUDIT.md"
_QA_REPORT_PATH = "validation/p6k_job_worker_public_status_plan_qa1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_SYMBOLS = {
    "JOB_WORKER_PUBLIC_STATUS_PLAN_SCHEMA_VERSION",
    "JobWorkerPublicStatusSurfaceKindV1",
    "JobWorkerPublicStatusEntityKindV1",
    "JobWorkerPublicStatusProjectionKindV1",
    "JobWorkerPublicStatusStateKindV1",
    "JobWorkerPublicStatusVisibilityKindV1",
    "JobWorkerPublicStatusReleaseGateKindV1",
    "JobWorkerPublicStatusDecisionKindV1",
    "JobWorkerPublicStatusReviewStatusV1",
    "JobWorkerPublicStatusPrerequisiteKindV1",
    "JobWorkerPublicStatusSurfaceRefV1",
    "PipelinePublicStatusRefV1",
    "JobPublicStatusRefV1",
    "WorkerPublicStatusRefV1",
    "CachePublicStatusRefV1",
    "BackpressurePublicStatusRefV1",
    "RetryDlqPublicStatusReviewRefV1",
    "JobWorkerStatusManifestRefV1",
    "JobWorkerStatusProjectionRefV1",
    "JobWorkerPublicStatusReleaseGateRefV1",
    "JobWorkerPublicStatusGateV1",
    "JobWorkerPublicStatusBoundarySetV1",
    "validate_job_worker_public_status_surface_ref_v1",
    "validate_pipeline_public_status_ref_v1",
    "validate_job_public_status_ref_v1",
    "validate_worker_public_status_ref_v1",
    "validate_cache_public_status_ref_v1",
    "validate_backpressure_public_status_ref_v1",
    "validate_retry_dlq_public_status_review_ref_v1",
    "validate_job_worker_status_manifest_ref_v1",
    "validate_job_worker_status_projection_ref_v1",
    "validate_job_worker_public_status_release_gate_ref_v1",
    "validate_job_worker_public_status_gate_v1",
    "validate_job_worker_public_status_boundary_set_v1",
    "canonical_job_worker_public_status_surface_ref_json_v1",
    "canonical_pipeline_public_status_ref_json_v1",
    "canonical_job_public_status_ref_json_v1",
    "canonical_worker_public_status_ref_json_v1",
    "canonical_cache_public_status_ref_json_v1",
    "canonical_backpressure_public_status_ref_json_v1",
    "canonical_retry_dlq_public_status_review_ref_json_v1",
    "canonical_job_worker_status_manifest_ref_json_v1",
    "canonical_job_worker_status_projection_ref_json_v1",
    "canonical_job_worker_public_status_release_gate_ref_json_v1",
    "canonical_job_worker_public_status_gate_json_v1",
    "canonical_job_worker_public_status_boundary_set_json_v1",
    "sha256_job_worker_public_status_surface_ref_v1",
    "sha256_pipeline_public_status_ref_v1",
    "sha256_job_public_status_ref_v1",
    "sha256_worker_public_status_ref_v1",
    "sha256_cache_public_status_ref_v1",
    "sha256_backpressure_public_status_ref_v1",
    "sha256_retry_dlq_public_status_review_ref_v1",
    "sha256_job_worker_status_manifest_ref_v1",
    "sha256_job_worker_status_projection_ref_v1",
    "sha256_job_worker_public_status_release_gate_ref_v1",
    "sha256_job_worker_public_status_gate_v1",
    "sha256_job_worker_public_status_boundary_set_v1",
}
_REQUIRED_FIXTURES = {
    "valid_job_worker_public_status_surface_ref_fixture_v1",
    "valid_pipeline_public_status_ref_fixture_v1",
    "valid_job_public_status_ref_fixture_v1",
    "valid_worker_public_status_ref_fixture_v1",
    "valid_cache_public_status_ref_fixture_v1",
    "valid_backpressure_public_status_ref_fixture_v1",
    "valid_retry_dlq_public_status_review_ref_fixture_v1",
    "valid_job_worker_status_manifest_ref_fixture_v1",
    "valid_job_worker_status_projection_ref_fixture_v1",
    "valid_job_worker_public_status_release_gate_ref_fixture_v1",
    "valid_job_worker_public_status_gate_fixture_v1",
    "valid_job_worker_public_status_boundary_set_fixture_v1",
}
_FALSE_GATE_FIELDS = [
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
]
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
_FORBIDDEN_FIELDS = {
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
    "job_worker_public_status_contracts_added",
    "job_worker_public_status_fixtures_added",
    "job_worker_public_status_tests_added",
    "pipeline_status_refs_only",
    "job_status_refs_only",
    "worker_status_refs_only",
    "cache_status_refs_only",
    "backpressure_status_refs_only",
    "retry_dlq_visibility_review_refs_only",
    "status_manifest_refs_only",
    "status_projection_refs_only",
    "job_worker_public_status_gates_false_only",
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
_FORBIDDEN_IMPORT_ROOTS = {
    "zephyr_vlm",
    "unstructured",
    "paddleocr",
    "requests",
    "httpx",
    "fastapi",
    "flask",
    "django",
    "starlette",
    "graphene",
    "strawberry",
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "openai",
    "anthropic",
    "google.cloud",
}
_ALLOWED_CONTRACT_IMPORTS = {"__future__", "hashlib", "json", "re", "collections.abc", "typing"}
_ALLOWED_FIXTURE_IMPORTS = {
    "__future__",
    "typing",
    "zephyr_core.contracts.v2.job_worker_public_status_plan_contracts",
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
    "source_ingestion",
    "destination_write",
    "plat_shell",
    "public_api",
    "api_server",
    "http_route",
    "graphql_route",
    "web_ui",
    "dashboard",
    "account_runtime",
    "tenant_runtime",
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


def _defined_names(path: str) -> set[str]:
    tree = ast.parse(_read_text(path))
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.add(node.target.id)
        elif isinstance(node, ast.ClassDef | ast.FunctionDef):
            names.add(node.name)
    return names


def _import_modules(path: str) -> set[str]:
    tree = ast.parse(_read_text(path))
    imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            imports.add(node.module)
    return imports


def _assert_no_forbidden_imports(path: str) -> None:
    imported = _import_modules(path)
    assert not any(
        module == forbidden or module.startswith(f"{forbidden}.")
        for module in imported
        for forbidden in _FORBIDDEN_IMPORT_ROOTS
    )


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


def test_job_worker_public_status_plan_artifacts_exist_and_exports_are_present() -> None:
    for path in (
        _CONTRACT_PATH,
        _FIXTURE_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _PLAN_DOC_PATH,
        _PLAN_REPORT_PATH,
        _QA_DOC_PATH,
        _QA_REPORT_PATH,
    ):
        assert os.path.exists(path), path

    export_text = _read_text(_EXPORT_PATH)
    for symbol in _REQUIRED_SYMBOLS | _REQUIRED_FIXTURES:
        assert symbol in export_text


def test_job_worker_public_status_plan_contract_surface_is_complete() -> None:
    names = _defined_names(_CONTRACT_PATH)
    assert names >= _REQUIRED_SYMBOLS
    text = _read_text(_CONTRACT_PATH)
    for field in _FALSE_GATE_FIELDS:
        assert field in text


def test_job_worker_public_status_plan_import_purity() -> None:
    assert _import_modules(_CONTRACT_PATH) <= _ALLOWED_CONTRACT_IMPORTS
    assert _import_modules(_FIXTURE_PATH) <= _ALLOWED_FIXTURE_IMPORTS
    for path in (_CONTRACT_PATH, _FIXTURE_PATH, _CONTRACT_TEST_PATH, _FIXTURE_TEST_PATH):
        _assert_no_forbidden_imports(path)
    assert "zephyr_vlm" not in _read_text(_CONTRACT_PATH)
    assert "zephyr_vlm" not in _read_text(_FIXTURE_PATH)


def test_job_worker_public_status_plan_fixtures_validate() -> None:
    assert validate_job_worker_public_status_surface_ref_v1(
        valid_job_worker_public_status_surface_ref_fixture_v1()
    )
    assert validate_pipeline_public_status_ref_v1(valid_pipeline_public_status_ref_fixture_v1())
    assert validate_job_public_status_ref_v1(valid_job_public_status_ref_fixture_v1())
    assert validate_worker_public_status_ref_v1(valid_worker_public_status_ref_fixture_v1())
    assert validate_cache_public_status_ref_v1(valid_cache_public_status_ref_fixture_v1())
    assert validate_backpressure_public_status_ref_v1(
        valid_backpressure_public_status_ref_fixture_v1()
    )
    assert validate_retry_dlq_public_status_review_ref_v1(
        valid_retry_dlq_public_status_review_ref_fixture_v1()
    )
    assert validate_job_worker_status_manifest_ref_v1(
        valid_job_worker_status_manifest_ref_fixture_v1()
    )
    assert validate_job_worker_status_projection_ref_v1(
        valid_job_worker_status_projection_ref_fixture_v1()
    )
    assert validate_job_worker_public_status_release_gate_ref_v1(
        valid_job_worker_public_status_release_gate_ref_fixture_v1()
    )
    assert validate_job_worker_public_status_gate_v1(
        valid_job_worker_public_status_gate_fixture_v1()
    )
    assert validate_job_worker_public_status_boundary_set_v1(
        valid_job_worker_public_status_boundary_set_fixture_v1()
    )


def test_job_worker_public_status_plan_boundary_semantics_are_refs_only() -> None:
    report = _read_json(_PLAN_REPORT_PATH)
    doc = _read_text(_PLAN_DOC_PATH)
    contract_text = _read_text(_CONTRACT_PATH)
    fixture_text = _read_text(_FIXTURE_PATH)
    combined = "\n".join([doc, contract_text, fixture_text, json.dumps(report, sort_keys=True)])

    for flag in _REPORT_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    assert report.get("public_element_canonical_output_preserved") is True
    for ref in (
        "p6k_it_stream_public_sync1_matrix_ref",
        "p6k_it_stream_public_sync_qa1_ref",
        "p6k_src_dest_public_view1_matrix_ref",
        "p6k_src_dest_public_view_qa1_ref",
        "p6k_plat_public_contract1_matrix_ref",
        "p6k_plat_public_contract2_matrix_ref",
        "p6k_route_capability1_matrix_ref",
        "p6k_doc_runtime_orchestration1_matrix_ref",
        "p6k_production_acceptance1_matrix_ref",
    ):
        assert ref in combined
    assert "PublicElementV1" in doc
    assert "elements.jsonl" in doc
    assert "future derived export route" in " ".join(doc.split())


@pytest.mark.parametrize("field", _FALSE_GATE_FIELDS)
def test_job_worker_public_status_plan_true_gates_are_rejected(field: str) -> None:
    payload = dict(valid_job_worker_public_status_gate_fixture_v1())
    payload[field] = True
    with pytest.raises(ValueError):
        validate_job_worker_public_status_gate_v1(payload)


@pytest.mark.parametrize("decision", sorted(_FORBIDDEN_READINESS_VALUES))
def test_job_worker_public_status_plan_forbidden_decision_values_rejected(
    decision: str,
) -> None:
    payload = dict(valid_job_worker_public_status_surface_ref_fixture_v1())
    payload["decision_kind"] = decision
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)


@pytest.mark.parametrize("state", sorted(_FORBIDDEN_READINESS_VALUES))
def test_job_worker_public_status_plan_forbidden_state_values_rejected(state: str) -> None:
    payload = dict(valid_job_worker_public_status_surface_ref_fixture_v1())
    payload["state_kind"] = state
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)


@pytest.mark.parametrize("review_status", sorted(_FORBIDDEN_READINESS_VALUES))
def test_job_worker_public_status_plan_forbidden_review_status_values_rejected(
    review_status: str,
) -> None:
    payload = dict(valid_job_worker_public_status_surface_ref_fixture_v1())
    payload["review_status"] = review_status
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)


@pytest.mark.parametrize("field", sorted(_FORBIDDEN_FIELDS))
def test_job_worker_public_status_plan_forbidden_material_fields_rejected(field: str) -> None:
    payload = dict(valid_job_worker_public_status_surface_ref_fixture_v1())
    payload[field] = "forbidden"
    with pytest.raises(ValueError):
        validate_job_worker_public_status_surface_ref_v1(payload)


def test_job_worker_public_status_plan_existing_tests_cover_boundaries() -> None:
    test_text = _read_text(_CONTRACT_TEST_PATH) + "\n" + _read_text(_FIXTURE_TEST_PATH)
    for phrase in (
        "valid_fixtures_validate",
        "canonical_json_and_sha256_are_deterministic",
        "duplicate_refs_rejected",
        "missing_boundary_refs_rejected",
        "false_only_gates_reject_true",
        "unsupported_kinds_rejected",
        "positive_readiness_decisions_rejected",
        "material_fields_rejected",
        "url_and_path_refs_rejected",
        "contract_imports_are_stdlib_only",
        "tests_do_not_import_runtime_packages",
    ):
        assert phrase in test_text


def test_job_worker_public_status_plan_runtime_absence() -> None:
    files = _iter_repo_files()
    assert not os.path.exists("packages/zephyr-ocr")
    allowed_task_files = {
        _CONTRACT_PATH,
        _FIXTURE_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _PLAN_DOC_PATH,
        _PLAN_REPORT_PATH,
        _QA_DOC_PATH,
        _QA_REPORT_PATH,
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


def test_job_worker_public_status_plan_root_lock_package_invariants() -> None:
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


def test_job_worker_public_status_plan_report_consistency() -> None:
    report = _read_json(_PLAN_REPORT_PATH)
    assert report["phase"] == "P6K-JOB-WORKER-PUBLIC-STATUS-PLAN1"
    assert report["known_unrelated_dirty_workspace_ignored"] is True
    assert report["ideal_kernel_route_health"] == "healthy"
    assert report["public_element_canonical_output_preserved"] is True
    for flag in _REPORT_TRUE_FLAGS:
        assert report.get(flag) is True, flag
    for flag in _REPORT_FALSE_FLAGS:
        assert report.get(flag) is False, flag


def test_job_worker_public_status_plan_qa_report_consistency() -> None:
    qa_report = _read_json(_QA_REPORT_PATH)
    assert qa_report["phase"] == "P6K-JOB-WORKER-PUBLIC-STATUS-PLAN-QA1"
    assert qa_report["ideal_kernel_route_health"] == "healthy"
    assert qa_report["known_unrelated_dirty_workspace_ignored"] is True
    assert qa_report["job_worker_public_status_contracts_audited"] is True
    assert qa_report["job_worker_public_status_fixtures_audited"] is True


def test_job_worker_public_status_plan_payload_mutation_rejects_runtime_material() -> None:
    boundary = validate_job_worker_public_status_boundary_set_v1(
        valid_job_worker_public_status_boundary_set_fixture_v1()
    )
    payload = deepcopy(dict(boundary))
    manifests = cast("list[Mapping[str, object]]", payload["status_manifests"])
    payload["status_manifests"] = [
        {
            **dict(manifests[0]),
            "metadata": {"job_runtime_payload": "forbidden"},
        }
    ]
    with pytest.raises(ValueError):
        validate_job_worker_public_status_boundary_set_v1(payload)
