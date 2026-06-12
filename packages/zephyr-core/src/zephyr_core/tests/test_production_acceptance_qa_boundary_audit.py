from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_production_acceptance1_matrix.json"
_REPORT_PATH = "validation/p6k_production_acceptance1_report.json"
_QA_REPORT_PATH = "validation/p6k_production_acceptance_qa1_report.json"
_DOC_PATH = "docs/p6k/P6K_PRODUCTION_ACCEPTANCE1_BOUNDARY.md"
_QA_DOC_PATH = "docs/p6k/P6K_PRODUCTION_ACCEPTANCE_QA1_BOUNDARY_AUDIT.md"
_BOUNDARY_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_boundary.py"
)
_PLAN_REPORT_PATH = "validation/p6k_production_acceptance_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_production_acceptance_plan_qa1_report.json"
_ROUTE_REPORT_PATH = "validation/p6k_route_capability1_report.json"
_DOC_ORCHESTRATION_REPORT_PATH = "validation/p6k_doc_runtime_orchestration1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_ROW_SECTIONS = (
    "file_type_strategy_provider_rows",
    "benchmark_plan_rows",
    "quality_gate_rows",
    "budget_gate_rows",
    "stress_gate_rows",
    "recovery_gate_rows",
    "output_gate_rows",
    "handoff_prerequisite_rows",
)
_REQUIRED_FILE_STRATEGY_PROVIDER_REFS = {
    "pdf_text_fast_none_acceptance_candidate_ref",
    "pdf_text_hi_res_parser_acceptance_candidate_ref",
    "pdf_scanned_ocr_layout_acceptance_candidate_ref",
    "image_document_ocr_layout_acceptance_candidate_ref",
    "image_document_vlm_acceptance_candidate_ref",
    "office_document_fast_acceptance_candidate_ref",
    "html_document_fast_acceptance_candidate_ref",
    "table_heavy_hybrid_acceptance_candidate_ref",
    "image_heavy_vlm_acceptance_candidate_ref",
    "long_document_hybrid_acceptance_candidate_ref",
}
_REQUIRED_BENCHMARK_REFS = {
    "text_extraction_quality_benchmark_candidate_ref",
    "layout_quality_benchmark_candidate_ref",
    "ocr_quality_benchmark_candidate_ref",
    "vlm_quality_benchmark_candidate_ref",
    "table_quality_benchmark_candidate_ref",
    "image_description_quality_benchmark_candidate_ref",
    "hybrid_reconciliation_quality_benchmark_candidate_ref",
    "fallback_degradation_quality_benchmark_candidate_ref",
}
_REQUIRED_QUALITY_REFS = {
    "text_extraction_quality_gate_candidate_ref",
    "layout_quality_gate_candidate_ref",
    "ocr_quality_gate_candidate_ref",
    "vlm_quality_gate_candidate_ref",
    "table_quality_gate_candidate_ref",
    "image_description_quality_gate_candidate_ref",
    "hybrid_reconciliation_quality_gate_candidate_ref",
    "fallback_degradation_quality_gate_candidate_ref",
}
_REQUIRED_BUDGET_REFS = {
    "latency_budget_gate_candidate_ref",
    "memory_budget_gate_candidate_ref",
    "gpu_budget_gate_candidate_ref",
    "cpu_budget_gate_candidate_ref",
    "worker_concurrency_budget_gate_candidate_ref",
    "document_length_budget_gate_candidate_ref",
    "page_count_budget_gate_candidate_ref",
    "artifact_size_budget_gate_candidate_ref",
}
_REQUIRED_STRESS_RECOVERY_REFS = {
    "long_document_stress_gate_candidate_ref",
    "many_pages_stress_gate_candidate_ref",
    "mixed_modal_pages_stress_gate_candidate_ref",
    "table_heavy_stress_gate_candidate_ref",
    "image_heavy_stress_gate_candidate_ref",
    "timeout_recovery_gate_candidate_ref",
    "partial_failure_recovery_gate_candidate_ref",
    "fallback_recovery_gate_candidate_ref",
    "degradation_recovery_gate_candidate_ref",
    "output_validation_recovery_gate_candidate_ref",
}
_REQUIRED_OUTPUT_HANDOFF_REFS = {
    "canonical_output_validation_gate_candidate_ref",
    "public_element_elements_jsonl_output_gate_candidate_ref",
    "parsed_document_output_blocked_gate_candidate_ref",
    "markdown_output_future_derived_gate_candidate_ref",
    "route_capability_matrix_handoff_candidate_ref",
    "doc_runtime_orchestration_matrix_handoff_candidate_ref",
    "production_readiness_review_gate_candidate_ref",
}
_FALSE_GATE_FIELDS = {
    "production_acceptance_runtime_allowed",
    "benchmark_runner_allowed",
    "benchmark_dataset_allowed",
    "benchmark_scoring_allowed",
    "quality_scoring_allowed",
    "budget_measurement_allowed",
    "stress_test_execution_allowed",
    "recovery_test_execution_allowed",
    "route_handoff_runtime_allowed",
    "orchestration_runtime_allowed",
    "strategy_selection_allowed",
    "worker_dispatch_allowed",
    "artifact_collection_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "recovery_execution_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "parsed_output_allowed",
    "markdown_output_allowed",
}
_ALLOWED_DECISIONS = {
    "review_required",
    "deferred",
    "blocked",
    "requires_route_review",
    "requires_orchestration_review",
    "requires_runtime_review",
    "requires_worker_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_quality_review",
    "requires_budget_review",
    "requires_stress_review",
    "requires_recovery_review",
    "requires_output_review",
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
    "production_ready",
    "runtime_ready",
    "worker_ready",
    "orchestration_ready",
    "benchmark_ready",
    "acceptance_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_MATERIAL_KEYS = {
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_dataset_payload",
    "benchmark_scoring_output",
    "scoring_output",
    "quality_score_output",
    "latency_measurement",
    "memory_measurement",
    "gpu_measurement",
    "stress_test_result",
    "recovery_execution_result",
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
    "route_execution_payload",
    "orchestration_runtime_config",
    "worker_dispatch_payload",
    "worker_result_payload",
    "artifact_payload",
    "normalization_payload",
    "fallback_execution_payload",
    "recovery_execution_payload",
    "file_path",
    "local_path",
    "endpoint_url",
    "download_url",
    "clone_url",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "dependency_spec",
    "optional_dependency_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "provider_response",
    "model_output",
    "source_execution_payload",
    "destination_execution_payload",
    "workflow_execution_payload",
    "job_execution_payload",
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
    "packages/zephyr-core/src/zephyr_core/production_acceptance_runtime.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_runner.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_dataset_loader.py",
    "packages/zephyr-core/src/zephyr_core/benchmark_scoring.py",
    "packages/zephyr-core/src/zephyr_core/quality_scoring.py",
    "packages/zephyr-core/src/zephyr_core/budget_measurement.py",
    "packages/zephyr-core/src/zephyr_core/stress_test_runtime.py",
    "packages/zephyr-core/src/zephyr_core/recovery_test_runtime.py",
    "packages/zephyr-core/src/zephyr_core/document_runtime_engine.py",
    "packages/zephyr-core/src/zephyr_core/doc_runtime_engine.py",
    "packages/zephyr-core/src/zephyr_core/orchestration_runtime.py",
    "packages/zephyr-core/src/zephyr_core/route_runtime.py",
    "packages/zephyr-core/src/zephyr_core/strategy_selection_runtime.py",
    "packages/zephyr-core/src/zephyr_core/worker_dispatch_runtime.py",
    "packages/zephyr-core/src/zephyr_core/artifact_collection_runtime.py",
    "packages/zephyr-core/src/zephyr_core/fallback_executor.py",
    "packages/zephyr-core/src/zephyr_core/degradation_executor.py",
    "packages/zephyr-core/src/zephyr_core/recovery_executor.py",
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
    "paddleocr",
    "torch",
    "transformers",
    "vllm",
    "llama-cpp",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "deepseek",
}
_COVERAGE_MARKERS = {
    "matrix refs": "test_production_acceptance_matrix_required_refs_exist",
    "gates": "test_production_acceptance_matrix_false_gates_and_decisions",
    "material-field absence": "test_production_acceptance_matrix_has_no_material_or_payload_fields",
    "runtime absence": "test_production_acceptance_runtime_and_worker_files_absent",
    "root/lock/package invariants": "test_production_acceptance_root_package_dependency_invariants",
    "output boundary": "test_production_acceptance_output_boundary_and_reports_remain_consistent",
    "PLAT/commercial absence": "test_production_acceptance_no_plat_or_commercial_markers",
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


def test_production_acceptance_qa_matrix_validity_and_top_level_gates() -> None:
    matrix = _load_json(_MATRIX_PATH)
    assert matrix["phase"] == "P6K-PRODUCTION-ACCEPTANCE1"
    assert matrix["matrix_type"] == "static_production_acceptance_decision_matrix"
    assert matrix["latest_completed_phase"] == "P6K-PRODUCTION-ACCEPTANCE-PLAN-QA1"
    assert matrix["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert (
        matrix["doc_runtime_orchestration_matrix_ref"]
        == "p6k_doc_runtime_orchestration1_matrix_ref"
    )
    assert matrix["production_acceptance_runtime_enabled"] is False
    assert matrix["benchmark_runner_enabled"] is False
    assert matrix["benchmark_dataset_enabled"] is False
    assert matrix["benchmark_scoring_enabled"] is False
    assert matrix["quality_scoring_enabled"] is False
    assert matrix["budget_measurement_enabled"] is False
    assert matrix["stress_test_execution_enabled"] is False
    assert matrix["recovery_test_execution_enabled"] is False
    assert matrix["parsed_output_added"] is False
    assert matrix["markdown_output_added"] is False
    assert matrix["public_element_canonical_output_preserved"] is True


def test_production_acceptance_qa_required_row_refs_exist() -> None:
    matrix = _load_json(_MATRIX_PATH)
    assert _row_refs(matrix, "file_type_strategy_provider_rows") >= (
        _REQUIRED_FILE_STRATEGY_PROVIDER_REFS
    )
    assert _row_refs(matrix, "benchmark_plan_rows") >= _REQUIRED_BENCHMARK_REFS
    assert _row_refs(matrix, "quality_gate_rows") >= _REQUIRED_QUALITY_REFS
    assert _row_refs(matrix, "budget_gate_rows") >= _REQUIRED_BUDGET_REFS
    assert (_row_refs(matrix, "stress_gate_rows") | _row_refs(matrix, "recovery_gate_rows")) >= (
        _REQUIRED_STRESS_RECOVERY_REFS
    )
    assert (
        _row_refs(matrix, "output_gate_rows") | _row_refs(matrix, "handoff_prerequisite_rows")
    ) >= _REQUIRED_OUTPUT_HANDOFF_REFS


def test_production_acceptance_qa_row_boundaries_are_static_refs_only() -> None:
    matrix = _load_json(_MATRIX_PATH)
    all_rows = _rows(matrix)
    row_refs = {cast(str, row["row_ref"]) for row in all_rows}
    assert len(row_refs) == len(all_rows)

    for row in all_rows:
        assert row["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
        assert (
            row["doc_runtime_orchestration_matrix_ref"]
            == "p6k_doc_runtime_orchestration1_matrix_ref"
        )
        assert isinstance(row["prerequisite_refs"], list)
        assert isinstance(row["required_future_reviews"], list)
        assert isinstance(row["rationale"], str)
        assert cast(str, row["row_kind"]).endswith("_candidate")
        prerequisite_refs = cast(Sequence[object], row["prerequisite_refs"])
        for ref in prerequisite_refs:
            assert isinstance(ref, str)
            assert "://" not in ref
            assert "/" not in ref
            assert "\\" not in ref


def test_production_acceptance_qa_benchmark_quality_budget_stress_recovery_semantics() -> None:
    matrix = _load_json(_MATRIX_PATH)
    benchmark_rows = [_as_mapping(row) for row in _as_sequence(matrix["benchmark_plan_rows"])]
    quality_rows = [_as_mapping(row) for row in _as_sequence(matrix["quality_gate_rows"])]
    budget_rows = [_as_mapping(row) for row in _as_sequence(matrix["budget_gate_rows"])]
    stress_rows = [_as_mapping(row) for row in _as_sequence(matrix["stress_gate_rows"])]
    recovery_rows = [_as_mapping(row) for row in _as_sequence(matrix["recovery_gate_rows"])]

    assert all(row["row_kind"] == "benchmark_plan_candidate" for row in benchmark_rows)
    assert all(row["row_kind"] == "quality_gate_candidate" for row in quality_rows)
    assert all(row["row_kind"] == "budget_gate_candidate" for row in budget_rows)
    assert all(row["row_kind"] == "stress_gate_candidate" for row in stress_rows)
    assert all(row["row_kind"] == "recovery_gate_candidate" for row in recovery_rows)
    assert {cast(str, row["budget_kind"]) for row in budget_rows} >= {
        "latency_ms_budget",
        "memory_mb_budget",
        "gpu_memory_mb_budget",
    }
    assert {cast(str, row["stress_kind"]) for row in stress_rows} >= {
        "long_document",
        "many_pages",
        "mixed_modal_pages",
    }
    assert {cast(str, row["failure_recovery_kind"]) for row in recovery_rows} >= {
        "timeout_recovery",
        "partial_output_recovery",
        "fallback_recovery",
        "degradation_recovery",
    }


def test_production_acceptance_qa_false_gates_and_decision_allowlist() -> None:
    matrix = _load_json(_MATRIX_PATH)
    for row in _rows(matrix):
        for gate in _FALSE_GATE_FIELDS:
            assert row[gate] is False, (row["row_ref"], gate)
        decision = cast(str, row["decision_kind"])
        assert decision in _ALLOWED_DECISIONS
        assert decision not in _FORBIDDEN_DECISIONS


def test_production_acceptance_qa_no_material_fields_anywhere() -> None:
    matrix = _load_json(_MATRIX_PATH)
    keys = _walk_keys(matrix)
    assert not (keys & _MATERIAL_KEYS)
    text = json.dumps(matrix, sort_keys=True)
    for marker in (
        "benchmark_execution_payload",
        "benchmark_dataset_payload",
        "benchmark_scoring_output",
        "quality_score_output",
        "latency_measurement",
        "memory_measurement",
        "gpu_measurement",
        "stress_test_result",
        "recovery_execution_result",
        "document_bytes",
        "page_image",
        "ocr_output",
        "vlm_output",
        "route_execution_payload",
        "worker_dispatch_payload",
        "Machine Evidence",
    ):
        assert marker not in text


def test_production_acceptance_qa_runtime_files_absent() -> None:
    for relative_path in _FORBIDDEN_RUNTIME_FILES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_production_acceptance_qa_root_package_dependency_invariants() -> None:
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


def test_production_acceptance_qa_vlm_runtime_remains_inert() -> None:
    runtime_tree = ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)
    constants = _runtime_constants()

    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    assert not any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Call))
        for node in ast.walk(runtime_tree)
    )
    for flag in _RUNTIME_FALSE_FLAGS:
        assert constants.get(flag) is False


def test_production_acceptance_qa_output_boundary_and_reports_consistent() -> None:
    report = _load_json(_REPORT_PATH)
    qa_report = _load_json(_QA_REPORT_PATH)
    plan_report = _load_json(_PLAN_REPORT_PATH)
    plan_qa_report = _load_json(_PLAN_QA_REPORT_PATH)
    route_report = _load_json(_ROUTE_REPORT_PATH)
    orchestration_report = _load_json(_DOC_ORCHESTRATION_REPORT_PATH)
    doc_text = _read_text(_DOC_PATH)
    qa_doc_text = _read_text(_QA_DOC_PATH)

    assert "PublicElementV1" in doc_text
    assert "elements.jsonl" in doc_text
    assert "PublicElementV1" in qa_doc_text
    assert "elements.jsonl" in qa_doc_text
    assert report["production_acceptance_matrix_added"] is True
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert qa_report["production_acceptance_matrix_audited"] is True
    assert qa_report["matrix_findings"] == 0
    assert plan_report["production_acceptance_contracts_added"] is True
    assert plan_qa_report["production_acceptance_plan_boundary_audited"] is True
    assert route_report["public_element_canonical_output_preserved"] is True
    assert orchestration_report["public_element_canonical_output_preserved"] is True


def test_production_acceptance_qa_existing_test_covers_matrix_boundary() -> None:
    test_text = _read_text(_BOUNDARY_TEST_PATH)
    for description, marker in _COVERAGE_MARKERS.items():
        assert marker in test_text, description


def test_production_acceptance_qa_no_plat_or_commercial_markers_in_matrix_or_report() -> None:
    text = (
        _read_text(_MATRIX_PATH) + _read_text(_REPORT_PATH) + _read_text(_QA_REPORT_PATH)
    ).lower()
    for phrase in ("stripe", "checkout", "billing runtime", "account web", "oauth client"):
        assert phrase not in text
