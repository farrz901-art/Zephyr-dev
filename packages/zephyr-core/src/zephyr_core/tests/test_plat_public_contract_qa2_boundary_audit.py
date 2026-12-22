from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_plat_public_contract2_matrix.json"
_REPORT_PATH = "validation/p6k_plat_public_contract2_report.json"
_QA_REPORT_PATH = "validation/p6k_plat_public_contract_qa2_report.json"
_DOC_PATH = "docs/p6k/P6K_PLAT_PUBLIC_CONTRACT2_BOUNDARY.md"
_QA_DOC_PATH = "docs/p6k/P6K_PLAT_PUBLIC_CONTRACT_QA2_BOUNDARY_AUDIT.md"
_BOUNDARY_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract2_boundary.py"
)
_PLAT1_REPORT_PATH = "validation/p6k_plat_public_contract1_report.json"
_PLAT_QA1_REPORT_PATH = "validation/p6k_plat_public_contract_qa1_report.json"
_PLAN_REPORT_PATH = "validation/p6k_plat_public_contract_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_plat_public_contract_plan_qa1_report.json"
_ROUTE_REPORT_PATH = "validation/p6k_route_capability_qa1_report.json"
_ORCHESTRATION_REPORT_PATH = "validation/p6k_doc_runtime_orchestration_qa1_report.json"
_ACCEPTANCE_REPORT_PATH = "validation/p6k_production_acceptance_qa1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_ROW_SECTIONS = (
    "surface_version_rows",
    "compatibility_rows",
    "job_view_shape_rows",
    "artifact_manifest_rows",
    "matrix_reference_rows",
    "identity_projection_rows",
    "status_projection_rows",
    "sync_projection_rows",
    "release_gate_rows",
    "out_of_core_boundary_rows",
)
_REQUIRED_ROW_REFS = {
    "public_surface_version_candidate_ref",
    "public_contract_schema_version_candidate_ref",
    "public_contract_backward_compatibility_candidate_ref",
    "public_contract_deprecation_policy_candidate_ref",
    "public_contract_release_manifest_candidate_ref",
    "public_job_read_only_shape_candidate_ref",
    "public_job_status_projection_candidate_ref",
    "public_job_error_summary_projection_candidate_ref",
    "public_artifact_manifest_shape_candidate_ref",
    "public_artifact_elements_jsonl_ref_candidate_ref",
    "public_artifact_route_matrix_ref_candidate_ref",
    "public_artifact_orchestration_matrix_ref_candidate_ref",
    "public_artifact_acceptance_matrix_ref_candidate_ref",
    "route_capability_public_matrix_ref_candidate_ref",
    "doc_orchestration_public_matrix_ref_candidate_ref",
    "production_acceptance_public_matrix_ref_candidate_ref",
    "source_identity_public_projection_candidate_ref",
    "destination_identity_public_projection_candidate_ref",
    "source_destination_identity_join_candidate_ref",
    "pipeline_status_public_projection_candidate_ref",
    "job_status_public_projection_candidate_ref",
    "worker_status_public_projection_candidate_ref",
    "cache_status_public_projection_candidate_ref",
    "backpressure_status_public_projection_candidate_ref",
    "it_stream_structured_sync_public_projection_candidate_ref",
    "qa_release_gate_candidate_ref",
    "ci_release_gate_candidate_ref",
    "schema_release_gate_candidate_ref",
    "shell_core_boundary_release_gate_candidate_ref",
    "out_of_core_shell_product_boundary_candidate_ref",
    "public_api_future_phase_gate_candidate_ref",
}
_FALSE_GATE_FIELDS = {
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
    "source_runtime_allowed",
    "destination_runtime_allowed",
    "workflow_runtime_allowed",
    "job_runtime_allowed",
    "worker_runtime_allowed",
    "cache_runtime_allowed",
    "backpressure_runtime_allowed",
    "it_stream_runtime_allowed",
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
}
_TOP_LEVEL_FALSE_KEYS = {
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
    "source_runtime_enabled",
    "destination_runtime_enabled",
    "workflow_runtime_enabled",
    "job_runtime_enabled",
    "worker_runtime_enabled",
    "cache_runtime_enabled",
    "backpressure_runtime_enabled",
    "it_stream_runtime_enabled",
    "parsed_output_added",
    "markdown_output_added",
}
_ALLOWED_DECISIONS = {
    "review_required",
    "blocked",
    "deferred",
    "requires_contract_review",
    "requires_schema_review",
    "requires_shell_boundary_review",
    "requires_public_view_review",
    "requires_identity_review",
    "requires_sync_review",
    "requires_release_review",
    "requires_qa_review",
    "requires_ci_review",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_acceptance_review",
    "other",
}
_FORBIDDEN_DECISIONS = {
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
    "worker_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_MATERIAL_KEYS = {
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
    "source_connector_runtime_payload",
    "destination_connector_runtime_payload",
    "workflow_runtime_payload",
    "job_runtime_payload",
    "worker_runtime_payload",
    "cache_runtime_payload",
    "backpressure_runtime_payload",
    "it_stream_runtime_payload",
    "route_execution_payload",
    "orchestration_runtime_config",
    "production_acceptance_runtime_payload",
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "document_bytes",
    "document_text",
    "page_image",
    "page_images",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "table_output",
    "provider_response",
    "model_output",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "file_path",
    "local_path",
    "endpoint_url",
    "download_url",
    "clone_url",
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "api_key",
    "token",
    "secret",
    "credential",
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
_FORBIDDEN_RUNTIME_FILES = {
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
    "packages/zephyr-core/src/zephyr_core/source_runtime.py",
    "packages/zephyr-core/src/zephyr_core/destination_runtime.py",
    "packages/zephyr-core/src/zephyr_core/workflow_runtime.py",
    "packages/zephyr-core/src/zephyr_core/job_runtime.py",
    "packages/zephyr-core/src/zephyr_core/worker_runtime.py",
    "packages/zephyr-core/src/zephyr_core/cache_runtime.py",
    "packages/zephyr-core/src/zephyr_core/backpressure_runtime.py",
    "packages/zephyr-core/src/zephyr_core/it_stream_runtime.py",
    "packages/zephyr-core/src/zephyr_core/route_runtime.py",
    "packages/zephyr-core/src/zephyr_core/orchestration_runtime.py",
    "packages/zephyr-core/src/zephyr_core/production_acceptance_runtime.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_runner.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_dataset_loader.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_scoring.py",
    "packages/zephyr-core/src/zephyr_core/document_runtime_engine.py",
    "packages/zephyr-core/src/zephyr_core/ocr_worker.py",
    "packages/zephyr-core/src/zephyr_core/vlm_worker.py",
    "packages/zephyr-core/src/zephyr_core/hybrid_worker.py",
    "packages/zephyr-vlm/src/zephyr_vlm/provider.py",
    "packages/zephyr-vlm/src/zephyr_vlm/adapter.py",
    "packages/zephyr-vlm/src/zephyr_vlm/model.py",
    "packages/zephyr-vlm/src/zephyr_vlm/gpu.py",
    "packages/zephyr-vlm/src/zephyr_vlm/worker.py",
}
_EXPECTED_VLM_SOURCE_FILES = {
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    _RUNTIME_PATH,
}
_RUNTIME_FALSE_FLAGS = {
    "RUNTIME_READY",
    "RUNTIME_BEHAVIOR_AVAILABLE",
    "PROVIDER_ADAPTER_AVAILABLE",
    "MODEL_CONNECTION_AVAILABLE",
    "MODEL_DOWNLOAD_AVAILABLE",
    "GPU_RUNTIME_AVAILABLE",
    "DEPENDENCIES_AVAILABLE",
    "PROVIDER_CALL_AVAILABLE",
}
_CANDIDATE_DEPENDENCY_NAMES = {
    "fastapi",
    "flask",
    "django",
    "strawberry",
    "graphene",
    "stripe",
    "paddleocr",
    "torch",
    "transformers",
    "vllm",
    "llama-cpp",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
}
_COVERAGE_MARKERS = {
    "Matrix2 refs": "test_plat_public_contract2_required_row_refs_exist",
    "gates": "test_plat_public_contract2_all_gates_false_and_decisions_non_ready",
    "material-field absence": "test_plat_public_contract2_has_no_material_or_payload_fields",
    "runtime absence": "test_plat_public_contract2_runtime_files_absent",
    "root/lock/package invariants": "test_plat_public_contract2_root_package_dependency_invariants",
    "output boundary": "test_plat_public_contract2_output_boundary_and_reports_consistent",
    "PLAT/commercial absence": "test_plat_public_contract2_no_plat_shell_or_commercial_markers",
}


def _repo_root() -> str:
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))


def _repo_path(relative_path: str) -> str:
    return os.path.join(_repo_root(), *relative_path.split("/"))


def _read_text(relative_path: str) -> str:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return handle.read()


def _load_json(relative_path: str) -> dict[str, object]:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        loaded: object = json.load(handle)
    assert isinstance(loaded, dict)
    return cast(dict[str, object], loaded)


def _load_toml(relative_path: str) -> dict[str, object]:
    with open(_repo_path(relative_path), "rb") as handle:
        loaded = tomllib.load(handle)
    return cast(dict[str, object], loaded)


def _as_mapping(value: object) -> Mapping[str, object]:
    assert isinstance(value, Mapping)
    return cast(Mapping[str, object], value)


def _as_sequence(value: object) -> Sequence[object]:
    assert isinstance(value, Sequence)
    assert not isinstance(value, str)
    return cast(Sequence[object], value)


def _rows(matrix: Mapping[str, object]) -> list[Mapping[str, object]]:
    rows: list[Mapping[str, object]] = []
    for section in _ROW_SECTIONS:
        rows.extend(_as_mapping(row) for row in _as_sequence(matrix[section]))
    return rows


def _row_refs(matrix: Mapping[str, object], section: str) -> set[str]:
    return {cast(str, _as_mapping(row)["row_ref"]) for row in _as_sequence(matrix[section])}


def _row_by_ref(matrix: Mapping[str, object], row_ref: str) -> Mapping[str, object]:
    for row in _rows(matrix):
        if row["row_ref"] == row_ref:
            return row
    raise AssertionError(f"Missing row_ref: {row_ref}")


def _walk_keys(value: object) -> set[str]:
    keys: set[str] = set()
    if isinstance(value, Mapping):
        for key, item in cast(Mapping[object, object], value).items():
            keys.add(str(key))
            keys.update(_walk_keys(item))
    elif isinstance(value, list):
        for item in cast(list[object], value):
            keys.update(_walk_keys(item))
    return keys


def _filtered_vlm_source_files() -> set[str]:
    root = _repo_path(_VLM_SOURCE_ROOT)
    files: set[str] = set()
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [
            dirname
            for dirname in dirnames
            if not dirname.endswith(".egg-info") and dirname != "__pycache__"
        ]
        for filename in filenames:
            files.add(
                os.path.relpath(os.path.join(dirpath, filename), _repo_root()).replace(os.sep, "/")
            )
    return files


def _runtime_constants() -> dict[str, object]:
    constants: dict[str, object] = {}
    tree = ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)
    for node in tree.body:
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.value is not None
        ):
            constants[node.target.id] = ast.literal_eval(node.value)
    return constants


def _uv_lock_zephyr_vlm_block() -> str:
    text = _read_text(_UV_LOCK_PATH)
    marker = '[[package]]\nname = "zephyr-vlm"'
    start = text.index(marker)
    next_package = text.find("\n[[package]]", start + len(marker))
    return text[start:] if next_package == -1 else text[start:next_package]


def test_plat_public_contract_qa2_matrix_validity_and_top_level_gates() -> None:
    matrix = _load_json(_MATRIX_PATH)
    assert matrix["phase"] == "P6K-PLAT-PUBLIC-CONTRACT2"
    assert matrix["matrix_type"] == "static_plat_public_contract_extension_matrix"
    assert matrix["latest_completed_phase"] == "P6K-PLAT-PUBLIC-CONTRACT-QA1"
    assert matrix["previous_plat_public_contract_matrix_ref"] == (
        "p6k_plat_public_contract1_matrix_ref"
    )
    assert matrix["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert matrix["doc_runtime_orchestration_matrix_ref"] == (
        "p6k_doc_runtime_orchestration1_matrix_ref"
    )
    assert matrix["production_acceptance_matrix_ref"] == "p6k_production_acceptance1_matrix_ref"
    for key in _TOP_LEVEL_FALSE_KEYS:
        assert matrix[key] is False
    assert matrix["public_element_canonical_output_preserved"] is True


def test_plat_public_contract_qa2_required_row_refs_exist() -> None:
    matrix = _load_json(_MATRIX_PATH)
    row_refs = {cast(str, row["row_ref"]) for row in _rows(matrix)}
    assert row_refs >= _REQUIRED_ROW_REFS
    assert len(row_refs) == len(_rows(matrix))


def test_plat_public_contract_qa2_row_boundaries_are_static_refs_only() -> None:
    matrix = _load_json(_MATRIX_PATH)
    for row in _rows(matrix):
        assert row["previous_plat_public_contract_matrix_ref"] == (
            "p6k_plat_public_contract1_matrix_ref"
        )
        assert row["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
        assert (
            row["doc_runtime_orchestration_matrix_ref"]
            == "p6k_doc_runtime_orchestration1_matrix_ref"
        )
        assert row["production_acceptance_matrix_ref"] == "p6k_production_acceptance1_matrix_ref"
        assert isinstance(row["prerequisite_refs"], list)
        assert isinstance(row["required_future_reviews"], list)
        assert isinstance(row["rationale"], str)
        assert cast(str, row["row_kind"]).endswith("_candidate")
        for ref in cast(Sequence[object], row["prerequisite_refs"]):
            assert isinstance(ref, str)
            assert "://" not in ref
            assert "/" not in ref
            assert "\\" not in ref


def test_plat_public_contract_qa2_view_sections_remain_planning_only() -> None:
    matrix = _load_json(_MATRIX_PATH)
    assert _row_refs(matrix, "surface_version_rows") == {
        "public_surface_version_candidate_ref",
        "public_contract_schema_version_candidate_ref",
    }
    assert _row_refs(matrix, "compatibility_rows") == {
        "public_contract_backward_compatibility_candidate_ref",
        "public_contract_deprecation_policy_candidate_ref",
        "public_contract_release_manifest_candidate_ref",
    }
    assert _row_refs(matrix, "job_view_shape_rows") == {
        "public_job_read_only_shape_candidate_ref",
        "public_job_status_projection_candidate_ref",
        "public_job_error_summary_projection_candidate_ref",
    }
    assert _row_refs(matrix, "artifact_manifest_rows") >= {
        "public_artifact_manifest_shape_candidate_ref",
        "public_artifact_elements_jsonl_ref_candidate_ref",
    }
    assert _row_refs(matrix, "matrix_reference_rows") == {
        "route_capability_public_matrix_ref_candidate_ref",
        "doc_orchestration_public_matrix_ref_candidate_ref",
        "production_acceptance_public_matrix_ref_candidate_ref",
    }
    assert _row_refs(matrix, "identity_projection_rows") == {
        "source_identity_public_projection_candidate_ref",
        "destination_identity_public_projection_candidate_ref",
        "source_destination_identity_join_candidate_ref",
    }
    assert _row_refs(matrix, "status_projection_rows") == {
        "pipeline_status_public_projection_candidate_ref",
        "job_status_public_projection_candidate_ref",
        "worker_status_public_projection_candidate_ref",
        "cache_status_public_projection_candidate_ref",
        "backpressure_status_public_projection_candidate_ref",
    }
    assert _row_refs(matrix, "sync_projection_rows") == {
        "it_stream_structured_sync_public_projection_candidate_ref"
    }
    assert _row_refs(matrix, "out_of_core_boundary_rows") == {
        "out_of_core_shell_product_boundary_candidate_ref",
        "public_api_future_phase_gate_candidate_ref",
    }


def test_plat_public_contract_qa2_specific_boundary_semantics() -> None:
    matrix = _load_json(_MATRIX_PATH)
    assert (
        _row_by_ref(matrix, "public_contract_backward_compatibility_candidate_ref")[
            "release_gate_kind"
        ]
        == "backward_compatibility_review_required"
    )
    assert (
        _row_by_ref(matrix, "public_contract_release_manifest_candidate_ref")["decision_kind"]
        == "requires_release_review"
    )
    assert (
        _row_by_ref(matrix, "public_job_read_only_shape_candidate_ref")["view_kind"]
        == "read_only_public_view"
    )
    artifact = _row_by_ref(matrix, "public_artifact_elements_jsonl_ref_candidate_ref")
    assert artifact["view_kind"] == "artifact_manifest_view"
    assert artifact["parsed_output_allowed"] is False
    assert artifact["markdown_output_allowed"] is False
    assert (
        _row_by_ref(matrix, "it_stream_structured_sync_public_projection_candidate_ref")[
            "sync_kind"
        ]
        == "structured_sync_planning"
    )
    assert (
        _row_by_ref(matrix, "out_of_core_shell_product_boundary_candidate_ref")["release_gate_kind"]
        == "shell_core_boundary_review_required"
    )


def test_plat_public_contract_qa2_all_gates_false_and_decisions_non_ready() -> None:
    matrix = _load_json(_MATRIX_PATH)
    for row in _rows(matrix):
        for gate in _FALSE_GATE_FIELDS:
            assert row[gate] is False, (row["row_ref"], gate)
        decision = cast(str, row["decision_kind"])
        assert decision in _ALLOWED_DECISIONS
        assert decision not in _FORBIDDEN_DECISIONS
        assert not any(decision.endswith(f"_{suffix}") for suffix in ("ready", "safe", "enabled"))


def test_plat_public_contract_qa2_no_material_fields_anywhere() -> None:
    matrix = _load_json(_MATRIX_PATH)
    keys = _walk_keys(matrix)
    assert not (keys & _MATERIAL_KEYS)
    text = json.dumps(matrix, sort_keys=True).lower()
    for marker in (
        "api_server_payload",
        "http_route_payload",
        "graphql_route_payload",
        "account_payload",
        "tenant_payload",
        "billing_payload",
        "commercial_payload",
        "auth_payload",
        "source_connector_runtime_payload",
        "destination_connector_runtime_payload",
        "workflow_runtime_payload",
        "job_runtime_payload",
        "worker_runtime_payload",
        "it_stream_runtime_payload",
        "route_execution_payload",
        "orchestration_runtime_config",
        "production_acceptance_runtime_payload",
        "benchmark_execution_payload",
        "benchmark_dataset",
        "scoring_output",
        "measurement_output",
        "document_bytes",
        "ocr_output",
        "vlm_output",
        "provider_response",
        "model_weights",
        "api_key",
        "machine evidence",
    ):
        assert marker not in text


def test_plat_public_contract_qa2_runtime_files_absent() -> None:
    for relative_path in _FORBIDDEN_RUNTIME_FILES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_plat_public_contract_qa2_root_package_dependency_invariants() -> None:
    root_pyproject = _load_toml(_ROOT_PYPROJECT_PATH)
    package_pyproject = _load_toml(_PACKAGE_PYPROJECT_PATH)
    root_text = _read_text(_ROOT_PYPROJECT_PATH).lower()
    package_text = _read_text(_PACKAGE_PYPROJECT_PATH).lower()
    vlm_lock_block = _uv_lock_zephyr_vlm_block().lower()

    workspace = _as_mapping(_as_mapping(root_pyproject["tool"])["uv"])["workspace"]
    assert "packages/*" in _as_sequence(_as_mapping(workspace)["members"])
    project = _as_mapping(package_pyproject["project"])
    assert project["dependencies"] == []
    assert "optional-dependencies" not in project
    assert "scripts" not in project
    assert "entry-points" not in project
    assert "dependencies = []" in package_text
    for name in _CANDIDATE_DEPENDENCY_NAMES:
        assert name not in root_text
        assert name not in package_text
        assert name not in vlm_lock_block


def test_plat_public_contract_qa2_vlm_runtime_remains_inert() -> None:
    runtime_tree = ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)
    constants = _runtime_constants()

    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    assert not any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Call))
        for node in ast.walk(runtime_tree)
    )
    for flag in _RUNTIME_FALSE_FLAGS:
        assert constants.get(flag) is False


def test_plat_public_contract_qa2_output_boundary_and_reports_consistent() -> None:
    matrix = _load_json(_MATRIX_PATH)
    report = _load_json(_REPORT_PATH)
    qa_report = _load_json(_QA_REPORT_PATH)
    plat1_report = _load_json(_PLAT1_REPORT_PATH)
    plat_qa1_report = _load_json(_PLAT_QA1_REPORT_PATH)
    plan_report = _load_json(_PLAN_REPORT_PATH)
    plan_qa_report = _load_json(_PLAN_QA_REPORT_PATH)
    route_report = _load_json(_ROUTE_REPORT_PATH)
    orchestration_report = _load_json(_ORCHESTRATION_REPORT_PATH)
    acceptance_report = _load_json(_ACCEPTANCE_REPORT_PATH)
    doc_text = _read_text(_DOC_PATH)
    qa_doc_text = _read_text(_QA_DOC_PATH)

    assert matrix["public_element_canonical_output_preserved"] is True
    assert report["plat_public_contract2_matrix_added"] is True
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert qa_report["plat_public_contract2_matrix_audited"] is True
    assert qa_report["matrix_findings"] == 0
    assert plat1_report["plat_public_contract_matrix_added"] is True
    assert plat_qa1_report["plat_public_contract_matrix_audited"] is True
    assert plan_report["plat_public_contracts_added"] is True
    assert plan_qa_report["plat_public_contract_plan_boundary_audited"] is True
    assert route_report["public_element_canonical_output_preserved"] is True
    assert orchestration_report["public_element_canonical_output_preserved"] is True
    assert acceptance_report["public_element_canonical_output_preserved"] is True
    assert "PublicElementV1" in doc_text
    assert "elements.jsonl" in doc_text
    assert "PublicElementV1" in qa_doc_text
    assert "elements.jsonl" in qa_doc_text
    assert "No parsed document output" in doc_text
    assert "no parsed document output" in qa_doc_text.lower()
    assert "Markdown output" in doc_text
    assert "markdown output" in qa_doc_text.lower()


def test_plat_public_contract_qa2_existing_test_covers_matrix2_boundary() -> None:
    test_text = _read_text(_BOUNDARY_TEST_PATH)
    for description, marker in _COVERAGE_MARKERS.items():
        assert marker in test_text, description


def test_plat_public_contract_qa2_no_plat_shell_or_commercial_markers() -> None:
    text = (
        _read_text(_MATRIX_PATH) + _read_text(_REPORT_PATH) + _read_text(_QA_REPORT_PATH)
    ).lower()
    for phrase in (
        "stripe",
        "checkout",
        "billing payload",
        "account payload",
        "tenant payload",
        "oauth client",
        "api server payload",
        "graphql route payload",
    ):
        assert phrase not in text
