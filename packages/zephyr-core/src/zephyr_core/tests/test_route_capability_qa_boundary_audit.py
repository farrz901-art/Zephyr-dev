from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_route_capability1_matrix.json"
_REVIEW_REPORT_PATH = "validation/p6k_route_capability1_report.json"
_QA_REPORT_PATH = "validation/p6k_route_capability_qa1_report.json"
_QA_DOC_PATH = "docs/p6k/P6K_ROUTE_CAPABILITY_QA1_BOUNDARY_AUDIT.md"
_BOUNDARY_TEST_PATH = "packages/zephyr-core/src/zephyr_core/tests/test_route_capability_boundary.py"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_STRATEGY_REFS = {
    "fast_file_level_route_candidate_ref",
    "hi_res_file_level_route_candidate_ref",
    "ocr_file_level_route_candidate_ref",
    "vlm_file_level_route_candidate_ref",
    "hybrid_file_level_route_candidate_ref",
    "page_level_route_future_candidate_ref",
}
_REQUIRED_CAPABILITY_REFS = {
    "text_extraction_capability_ref",
    "layout_detection_capability_ref",
    "ocr_text_extraction_capability_ref",
    "vlm_image_understanding_capability_ref",
    "table_structure_capability_ref",
    "image_description_capability_ref",
    "hybrid_reconciliation_capability_ref",
    "fallback_policy_capability_ref",
}
_EXPECTED_ROUTE_SCOPES = {
    "fast": "file_level_text_candidate",
    "hi_res": "file_level_layout_candidate",
    "ocr": "file_level_ocr_candidate",
    "vlm": "file_level_vlm_candidate",
    "hybrid": "file_level_hybrid_candidate",
    "deferred": "page_level_future_only",
}
_FALSE_GATE_FIELDS = {
    "routing_runtime_allowed",
    "file_level_routing_allowed",
    "page_level_routing_allowed",
    "strategy_selection_allowed",
    "capability_evaluation_allowed",
    "fallback_execution_allowed",
    "degradation_execution_allowed",
    "fast_runtime_allowed",
    "hi_res_runtime_allowed",
    "ocr_runtime_allowed",
    "vlm_runtime_allowed",
    "hybrid_runtime_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
}
_ALLOWED_DECISIONS = {
    "review_required",
    "deferred",
    "blocked",
    "requires_strategy_review",
    "requires_capability_review",
    "requires_fallback_review",
    "requires_runtime_review",
    "requires_dependency_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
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
    "routing_ready",
    "runtime_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_MATERIAL_FIELDS = {
    "document_bytes",
    "page_image",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "route_execution_payload",
    "routing_engine_config",
    "parser_execution_result",
    "file_path",
    "local_path",
    "endpoint_url",
    "download_url",
    "clone_url",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "dependency_spec",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "provider_response",
    "source_payload",
    "destination_payload",
    "workflow_payload",
    "job_payload",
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
    "page_image",
    "parsed_document_output",
    "markdown_output",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "route_execution_payload",
    "routing_engine_config",
    "parser_execution_result",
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
_FORBIDDEN_RUNTIME_FILES = {
    "packages/zephyr-core/src/zephyr_core/route_runtime.py",
    "packages/zephyr-core/src/zephyr_core/routing_engine.py",
    "packages/zephyr-core/src/zephyr_core/strategy_selector.py",
    "packages/zephyr-core/src/zephyr_core/capability_evaluator.py",
    "packages/zephyr-core/src/zephyr_core/fallback_executor.py",
    "packages/zephyr-core/src/zephyr_core/degradation_executor.py",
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
_COVERAGE_MARKERS = {
    "matrix JSON exists": "test_route_capability_matrix_json_exists_and_is_valid",
    "strategy refs": "test_route_capability_matrix_includes_required_refs_and_strategy_kinds",
    "capability refs": "_REQUIRED_CAPABILITY_REFS",
    "all gates false": "test_route_capability_matrix_all_route_and_runtime_gates_are_false",
    "decision allowlist": "test_route_capability_matrix_decisions_use_review_allowlist_only",
    "material absence": "test_route_capability_matrix_has_no_material_fields_or_payload_markers",
    "strategy boundaries": "test_route_capability_matrix_candidate_specific_boundaries",
    "page-level future": "page_level_future_only",
    "fallback refs": "test_route_capability_fallback_and_degradation_policies_are_refs_only",
    "root package lock": "test_route_capability_root_package_lock_and_vlm_runtime_invariants_hold",
    "runtime inert": "_RUNTIME_FALSE_FLAGS",
    "no runtime files": "test_route_capability_no_routing_or_worker_runtime_files_exist",
    "output boundary": "test_route_capability_public_output_boundary_and_reports_remain_consistent",
    "commercial logic": "test_route_capability_no_plat_shell_or_commercial_logic_added",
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


def _strategies() -> list[Mapping[str, object]]:
    return [cast(Mapping[str, object], item) for item in _as_sequence(_matrix()["strategies"])]


def _capabilities() -> list[Mapping[str, object]]:
    return [cast(Mapping[str, object], item) for item in _as_sequence(_matrix()["capabilities"])]


def _eligibility() -> list[Mapping[str, object]]:
    return [cast(Mapping[str, object], item) for item in _as_sequence(_matrix()["eligibility"])]


def _fallback_policies() -> list[Mapping[str, object]]:
    return [
        cast(Mapping[str, object], item) for item in _as_sequence(_matrix()["fallback_policies"])
    ]


def _strategy_by_kind(kind: str) -> Mapping[str, object]:
    for strategy in _strategies():
        if strategy["strategy_kind"] == kind:
            return strategy
    raise AssertionError(f"Missing strategy kind: {kind}")


def _walk_values(value: object) -> list[object]:
    values: list[object] = [value]
    if isinstance(value, Mapping):
        for key, item in cast(Mapping[object, object], value).items():
            values.extend(_walk_values(key))
            values.extend(_walk_values(item))
    elif isinstance(value, list):
        for item in cast(list[object], value):
            values.extend(_walk_values(item))
    return values


def _candidate_objects() -> list[Mapping[str, object]]:
    return [*_strategies(), *_capabilities(), *_eligibility(), *_fallback_policies()]


def _filtered_vlm_source_files() -> set[str]:
    root = _repo_path("packages/zephyr-vlm/src")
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


def test_route_capability_qa_matrix_exists_and_is_static_only() -> None:
    matrix = _matrix()

    assert matrix["phase"] == "P6K-ROUTE-CAPABILITY1"
    assert matrix["matrix_type"] == "static_route_capability_decision_matrix"
    assert matrix["route_runtime_enabled"] is False
    assert matrix["strategy_selection_enabled"] is False
    assert matrix["capability_evaluation_enabled"] is False
    assert matrix["fallback_execution_enabled"] is False
    assert matrix["degradation_execution_enabled"] is False
    assert matrix["file_level_routing_planned"] is True
    assert matrix["page_level_routing_future_only"] is True
    assert matrix["public_element_canonical_output_preserved"] is True
    assert matrix["markdown_output_added"] is False


def test_route_capability_qa_required_refs_are_present() -> None:
    assert {cast(str, item["strategy_ref"]) for item in _strategies()} == _REQUIRED_STRATEGY_REFS
    assert {
        cast(str, item["capability_ref"]) for item in _capabilities()
    } == _REQUIRED_CAPABILITY_REFS


def test_route_capability_qa_strategy_boundaries_are_static_and_future_safe() -> None:
    for kind, route_scope in _EXPECTED_ROUTE_SCOPES.items():
        strategy = _strategy_by_kind(kind)
        assert strategy["route_scope"] == route_scope
    assert _strategy_by_kind("fast")["granularity_kind"] == "file_level"
    assert _strategy_by_kind("hi_res")["granularity_kind"] == "file_level"
    assert _strategy_by_kind("ocr")["granularity_kind"] == "file_level"
    assert _strategy_by_kind("vlm")["granularity_kind"] == "file_level"
    assert _strategy_by_kind("hybrid")["granularity_kind"] == "file_level"
    assert _strategy_by_kind("deferred")["granularity_kind"] == "page_level_future"
    assert _strategy_by_kind("deferred")["page_level_routing_allowed"] is False


def test_route_capability_qa_all_gates_are_false() -> None:
    for strategy in _strategies():
        for gate in _FALSE_GATE_FIELDS:
            assert strategy[gate] is False, f"{strategy['strategy_ref']} {gate}"
    for eligibility in _eligibility():
        assert eligibility["prerequisite_satisfied"] is False
    for policy in _fallback_policies():
        assert policy["execution_allowed"] is False
        assert policy["degradation_allowed"] is False


def test_route_capability_qa_decisions_use_allowlist_only() -> None:
    for item in _candidate_objects():
        decision = item.get("decision_kind")
        if decision is not None:
            assert decision in _ALLOWED_DECISIONS
            assert decision not in _FORBIDDEN_DECISIONS


def test_route_capability_qa_no_material_fields_anywhere_in_matrix() -> None:
    for item in _candidate_objects():
        assert not (_MATERIAL_FIELDS & {str(key) for key in item})
        for value in _walk_values(item):
            if isinstance(value, str):
                lowered = value.lower()
                assert not any(marker.lower() in lowered for marker in _FORBIDDEN_VALUE_MARKERS)


def test_route_capability_qa_no_runtime_or_worker_files_exist() -> None:
    for relative_path in _FORBIDDEN_RUNTIME_FILES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))


def test_route_capability_qa_root_lock_package_and_runtime_invariants_hold() -> None:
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


def test_route_capability_qa_output_boundary_and_reports_are_consistent() -> None:
    doc = _read_text(_QA_DOC_PATH)
    report = _load_json(_QA_REPORT_PATH)
    review_report = _load_json(_REVIEW_REPORT_PATH)

    assert "PublicElementV1" in doc
    assert "elements.jsonl" in doc
    assert report["route_capability_matrix_audited"] is True
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert review_report["public_element_canonical_output_preserved"] is True
    assert review_report["parsed_document_output_added"] is False
    assert review_report["markdown_output_added"] is False


def test_route_capability_qa_report_records_zero_findings_and_healthy_kernel_route() -> None:
    report = _load_json(_QA_REPORT_PATH)
    zero_keys = [
        "matrix_findings",
        "strategy_boundary_findings",
        "capability_boundary_findings",
        "gate_findings",
        "decision_boundary_findings",
        "material_field_findings",
        "runtime_drift_findings",
        "root_lock_package_findings",
        "output_boundary_findings",
        "egg_info_commit_findings",
        "plat_shell_commercial_logic_findings",
        "existing_test_coverage_findings",
    ]

    assert report["phase"] == "P6K-ROUTE-CAPABILITY-QA1"
    assert report["baseline_sha"] == "d5e4d46f8b0d87419f20a40dec664b68ce820136"
    assert report["ideal_kernel_route_health"] == "healthy"
    for key in zero_keys:
        assert report[key] == 0


def test_route_capability_qa_existing_route_capability_tests_cover_boundaries() -> None:
    test_text = _read_text(_BOUNDARY_TEST_PATH)

    for label, marker in _COVERAGE_MARKERS.items():
        assert marker in test_text, label


def test_route_capability_qa_scans_required_files_and_ignores_generated_egg_info() -> None:
    for relative_path in [_MATRIX_PATH, _REVIEW_REPORT_PATH, _QA_REPORT_PATH, _QA_DOC_PATH]:
        assert os.path.exists(_repo_path(relative_path)), relative_path
    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    assert all(".egg-info" not in source for source in _filtered_vlm_source_files())
