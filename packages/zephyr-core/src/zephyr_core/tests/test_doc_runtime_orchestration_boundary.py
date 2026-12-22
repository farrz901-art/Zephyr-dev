from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_doc_runtime_orchestration1_matrix.json"
_REPORT_PATH = "validation/p6k_doc_runtime_orchestration1_report.json"
_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_ORCHESTRATION1_BOUNDARY.md"
_PLAN_REPORT_PATH = "validation/p6k_doc_runtime_orchestration_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_doc_runtime_orchestration_plan_qa1_report.json"
_PLAN_QA_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_doc_runtime_orchestration_plan_boundary_audit.py"
)
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_ORCHESTRATION_REFS = {
    "route_handoff_orchestration_candidate_ref",
    "fast_doc_orchestration_candidate_ref",
    "hi_res_doc_orchestration_candidate_ref",
    "ocr_doc_orchestration_candidate_ref",
    "vlm_doc_orchestration_candidate_ref",
    "hybrid_doc_orchestration_candidate_ref",
    "fallback_degradation_orchestration_candidate_ref",
    "recovery_orchestration_candidate_ref",
    "long_document_orchestration_risk_candidate_ref",
    "output_boundary_orchestration_candidate_ref",
}
_REQUIRED_WORKER_REFS = {
    "fast_parser_worker_candidate_ref",
    "hi_res_parser_worker_candidate_ref",
    "ocr_worker_candidate_ref",
    "vlm_worker_candidate_ref",
    "hybrid_worker_candidate_ref",
    "fallback_worker_candidate_ref",
}
_REQUIRED_STAGE_REFS = {
    "route_handoff_stage_ref",
    "strategy_preflight_stage_ref",
    "worker_dispatch_stage_ref",
    "artifact_collection_stage_ref",
    "normalization_handoff_stage_ref",
    "failure_classification_stage_ref",
    "fallback_selection_stage_ref",
    "recovery_planning_stage_ref",
}
_REQUIRED_RECOVERY_RISK_REFS = {
    "partial_recovery_candidate_ref",
    "long_document_risk_candidate_ref",
    "timeout_risk_candidate_ref",
    "memory_risk_candidate_ref",
    "output_validation_risk_candidate_ref",
}
_REQUIRED_STRATEGIES = {"fast", "hi_res", "ocr", "vlm", "hybrid"}
_FALSE_GATE_FIELDS = {
    "orchestration_runtime_allowed",
    "route_handoff_runtime_allowed",
    "strategy_preflight_allowed",
    "worker_dispatch_allowed",
    "artifact_collection_allowed",
    "normalization_handoff_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "recovery_execution_allowed",
    "fast_worker_allowed",
    "hi_res_worker_allowed",
    "ocr_worker_allowed",
    "vlm_worker_allowed",
    "hybrid_worker_allowed",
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
    "requires_runtime_review",
    "requires_worker_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_recovery_review",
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
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_MATERIAL_FIELDS = {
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
_FORBIDDEN_VALUE_MARKERS = {
    "document_bytes",
    "document_text",
    "page_image",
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
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "dependency_spec",
    "provider_response",
    "machine evidence",
}
_FORBIDDEN_MODULE_FILES = {
    "packages/zephyr-core/src/zephyr_core/document_runtime_engine.py",
    "packages/zephyr-core/src/zephyr_core/doc_runtime_engine.py",
    "packages/zephyr-core/src/zephyr_core/doc_runtime_orchestrator.py",
    "packages/zephyr-core/src/zephyr_core/orchestration_runtime.py",
    "packages/zephyr-core/src/zephyr_core/route_runtime.py",
    "packages/zephyr-core/src/zephyr_core/strategy_preflight_runtime.py",
    "packages/zephyr-core/src/zephyr_core/worker_dispatch_runtime.py",
    "packages/zephyr-core/src/zephyr_core/artifact_collection_runtime.py",
    "packages/zephyr-core/src/zephyr_core/normalization_handoff_runtime.py",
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
    "WORKER_AVAILABLE",
    "PROVIDER_ADAPTER_AVAILABLE",
    "MODEL_CONNECTION_AVAILABLE",
    "MODEL_DOWNLOAD_AVAILABLE",
    "GPU_RUNTIME_AVAILABLE",
    "DEPENDENCIES_AVAILABLE",
    "PROVIDER_CALL_AVAILABLE",
}
_ALLOWED_RUNTIME_IMPORTS = {"__future__", "typing"}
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


def _as_string_set(value: object) -> set[str]:
    return {item for item in _as_sequence(value) if isinstance(item, str)}


def _matrix() -> Mapping[str, object]:
    return _load_json(_MATRIX_PATH)


def _rows(name: str) -> list[Mapping[str, object]]:
    return [cast(Mapping[str, object], item) for item in _as_sequence(_matrix()[name])]


def _all_rows() -> list[Mapping[str, object]]:
    return [
        *_rows("orchestration_rows"),
        *_rows("worker_rows"),
        *_rows("stage_rows"),
        *_rows("fallback_rows"),
        *_rows("recovery_rows"),
        *_rows("risk_rows"),
        *_rows("output_boundary_rows"),
    ]


def _row_by_ref(row_ref: str) -> Mapping[str, object]:
    for row in _all_rows():
        if row["row_ref"] == row_ref:
            return row
    raise AssertionError(f"Missing row ref: {row_ref}")


def _walk_values(value: object) -> list[object]:
    values: list[object] = [value]
    if isinstance(value, Mapping):
        for item in cast(Mapping[object, object], value).values():
            values.extend(_walk_values(item))
    elif isinstance(value, list):
        for item in cast(list[object], value):
            values.extend(_walk_values(item))
    return values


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


def _runtime_tree() -> ast.Module:
    return ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)


def _runtime_constants() -> dict[str, object]:
    constants: dict[str, object] = {}
    for node in _runtime_tree().body:
        if (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.value is not None
        ):
            constants[node.target.id] = ast.literal_eval(node.value)
    return constants


def _runtime_imports() -> set[str]:
    imports: set[str] = set()
    for node in ast.walk(_runtime_tree()):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imports.add(node.module or "")
    return imports


def _uv_lock_zephyr_vlm_block() -> str:
    text = _read_text(_UV_LOCK_PATH)
    marker = '[[package]]\nname = "zephyr-vlm"'
    start = text.index(marker)
    next_package = text.find("\n[[package]]", start + len(marker))
    return text[start:] if next_package == -1 else text[start:next_package]


def test_doc_runtime_orchestration_matrix_json_exists_and_is_static_only() -> None:
    matrix = _matrix()

    assert matrix["phase"] == "P6K-DOC-RUNTIME-ORCHESTRATION1"
    assert matrix["baseline_sha"] == "8f5ad1bcc41d92d0546b95b39b11ebfe0c7847c5"
    assert matrix["matrix_type"] == "static_doc_runtime_orchestration_decision_matrix"
    assert matrix["latest_completed_phase"] == "P6K-DOC-RUNTIME-ORCHESTRATION-PLAN-QA1"
    assert matrix["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert matrix["orchestration_runtime_enabled"] is False
    assert matrix["route_handoff_runtime_enabled"] is False
    assert matrix["strategy_preflight_enabled"] is False
    assert matrix["worker_dispatch_enabled"] is False
    assert matrix["artifact_collection_enabled"] is False
    assert matrix["normalization_handoff_enabled"] is False
    assert matrix["fallback_execution_enabled"] is False
    assert matrix["degradation_execution_enabled"] is False
    assert matrix["recovery_execution_enabled"] is False
    assert matrix["parsed_output_added"] is False
    assert matrix["markdown_output_added"] is False
    assert matrix["public_element_canonical_output_preserved"] is True


def test_doc_runtime_orchestration_matrix_includes_required_refs() -> None:
    assert {
        cast(str, row["row_ref"]) for row in _rows("orchestration_rows")
    } == _REQUIRED_ORCHESTRATION_REFS
    assert {cast(str, row["row_ref"]) for row in _rows("worker_rows")} == _REQUIRED_WORKER_REFS
    assert {cast(str, row["row_ref"]) for row in _rows("stage_rows")} == _REQUIRED_STAGE_REFS
    assert {
        cast(str, row["row_ref"]) for row in [*_rows("recovery_rows"), *_rows("risk_rows")]
    } == _REQUIRED_RECOVERY_RISK_REFS


def test_doc_runtime_orchestration_route_handoff_is_ref_only() -> None:
    route_row = _row_by_ref("route_handoff_orchestration_candidate_ref")
    route_stage = _row_by_ref("route_handoff_stage_ref")

    assert route_row["route_capability_matrix_ref"] == "p6k_route_capability1_matrix_ref"
    assert route_stage["prerequisite_refs"] == ["p6k_route_capability1_matrix_ref"]
    assert route_row["route_handoff_runtime_allowed"] is False
    assert route_row["strategy_preflight_allowed"] is False
    assert "route_execution_payload" not in route_row


def test_doc_runtime_orchestration_worker_candidates_are_represented() -> None:
    worker_kinds = {cast(str, row["worker_kind"]) for row in _rows("worker_rows")}
    strategy_kinds = {
        cast(str, row["strategy_kind"])
        for row in _rows("orchestration_rows")
        if "strategy_kind" in row
    }

    assert strategy_kinds >= _REQUIRED_STRATEGIES
    assert {
        "fast_parser_worker_candidate",
        "hi_res_parser_worker_candidate",
        "ocr_worker_candidate",
        "vlm_worker_candidate",
        "hybrid_worker_candidate",
        "fallback_worker_candidate",
    } == worker_kinds
    assert _row_by_ref("ocr_worker_candidate_ref")["ocr_worker_allowed"] is False
    assert _row_by_ref("vlm_worker_candidate_ref")["model_connection_allowed"] is False
    assert _row_by_ref("hybrid_worker_candidate_ref")["hybrid_worker_allowed"] is False


def test_doc_runtime_orchestration_fallback_recovery_and_risks_are_refs_only() -> None:
    assert {row["row_kind"] for row in _rows("fallback_rows")} == {
        "fallback_ref",
        "degradation_ref",
    }
    assert _row_by_ref("partial_recovery_candidate_ref")["recovery_execution_allowed"] is False
    assert _row_by_ref("long_document_risk_candidate_ref")["orchestration_runtime_allowed"] is False
    assert _row_by_ref("memory_risk_candidate_ref")["gpu_runtime_allowed"] is False
    assert _row_by_ref("output_validation_risk_candidate_ref")["parsed_output_allowed"] is False
    for row in [*_rows("fallback_rows"), *_rows("recovery_rows"), *_rows("risk_rows")]:
        assert row["fallback_execution_allowed"] is False
        assert row["degradation_execution_allowed"] is False
        assert row["recovery_execution_allowed"] is False


def test_doc_runtime_orchestration_all_runtime_worker_and_output_gates_are_false() -> None:
    for row in _all_rows():
        for gate in _FALSE_GATE_FIELDS:
            assert row[gate] is False, f"{row['row_ref']} {gate}"


def test_doc_runtime_orchestration_decisions_use_review_allowlist_only() -> None:
    for row in _all_rows():
        decision = row["decision_kind"]
        assert decision in _ALLOWED_DECISIONS
        assert decision not in _FORBIDDEN_DECISIONS


def test_doc_runtime_orchestration_matrix_has_no_material_fields_or_payload_markers() -> None:
    for row in _all_rows():
        assert not (_MATERIAL_FIELDS & {str(key) for key in row})
        for value in _walk_values(row):
            if isinstance(value, str):
                lowered = value.lower()
                assert not any(marker.lower() in lowered for marker in _FORBIDDEN_VALUE_MARKERS)


def test_doc_runtime_orchestration_root_lock_package_and_runtime_invariants_hold() -> None:
    root_pyproject = _load_toml(_ROOT_PYPROJECT_PATH)
    package_pyproject = _load_toml(_PACKAGE_PYPROJECT_PATH)
    root_project = _as_mapping(root_pyproject["project"])
    dependency_groups = _as_mapping(root_pyproject["dependency-groups"])
    sources = _as_mapping(_as_mapping(_as_mapping(root_pyproject["tool"])["uv"])["sources"])
    package_project = _as_mapping(package_pyproject["project"])
    zephyr_vlm_block = _uv_lock_zephyr_vlm_block().lower()

    assert "zephyr-vlm" in _as_string_set(dependency_groups["dev"])
    assert "zephyr-vlm" not in _as_string_set(root_project.get("dependencies", []))
    assert _as_mapping(sources["zephyr-vlm"]) == {"workspace": True}
    assert package_project.get("dependencies") == []
    assert "optional-dependencies" not in package_project
    assert "scripts" not in package_project
    assert "entry-points" not in package_project
    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    assert "dependencies =" not in zephyr_vlm_block
    assert "requires-dist" not in zephyr_vlm_block
    for dependency_name in _CANDIDATE_DEPENDENCY_NAMES:
        assert dependency_name not in zephyr_vlm_block
    assert _runtime_imports() <= _ALLOWED_RUNTIME_IMPORTS
    assert not any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Call))
        for node in ast.walk(_runtime_tree())
    )
    for flag in _RUNTIME_FALSE_FLAGS:
        assert _runtime_constants()[flag] is False


def test_doc_runtime_orchestration_no_runtime_worker_or_ocr_package_files_exist() -> None:
    for relative_path in _FORBIDDEN_MODULE_FILES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))


def test_doc_runtime_orchestration_output_boundary_and_reports_remain_consistent() -> None:
    doc = _read_text(_DOC_PATH)
    report = _load_json(_REPORT_PATH)
    plan_report = _load_json(_PLAN_REPORT_PATH)
    plan_qa_report = _load_json(_PLAN_QA_REPORT_PATH)
    plan_qa_test = _read_text(_PLAN_QA_TEST_PATH)

    assert "PublicElementV1" in doc
    assert "elements.jsonl" in doc
    assert report["doc_runtime_orchestration_matrix_added"] is True
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert plan_report["future_actual_orchestration_runtime_requires_new_explicit_phase"] is True
    assert plan_qa_report["doc_runtime_orchestration_plan_boundary_audited"] is True
    assert "test_doc_runtime_orchestration_plan_qa_no_runtime_or_worker_files_exist" in plan_qa_test


def test_doc_runtime_orchestration_no_plat_shell_or_commercial_logic_added() -> None:
    combined = "\n".join(
        [
            json.dumps(_matrix(), sort_keys=True),
            _read_text(_DOC_PATH),
            json.dumps(_load_json(_REPORT_PATH), sort_keys=True),
        ]
    ).lower()
    forbidden_markers = {
        "stripe",
        "checkout",
        "invoice",
        "subscription",
        "tenant billing",
        "account system",
        "web app implementation",
    }

    assert not any(marker in combined for marker in forbidden_markers)
