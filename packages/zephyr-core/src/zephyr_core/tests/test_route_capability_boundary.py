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
_REPORT_PATH = "validation/p6k_route_capability1_report.json"
_DOC_PATH = "docs/p6k/P6K_ROUTE_CAPABILITY1_BOUNDARY.md"
_PLAN_REPORT_PATH = "validation/p6k_route_capability_plan1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_route_capability_plan_qa1_report.json"
_PLAN_QA_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_route_capability_plan_boundary_audit.py"
)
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
_REQUIRED_STRATEGY_KINDS = {"fast", "hi_res", "ocr", "vlm", "hybrid"}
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
_EXPECTED_ROUTE_SCOPES = {
    "fast": "file_level_text_candidate",
    "hi_res": "file_level_layout_candidate",
    "ocr": "file_level_ocr_candidate",
    "vlm": "file_level_vlm_candidate",
    "hybrid": "file_level_hybrid_candidate",
    "deferred": "page_level_future_only",
}
_EXPECTED_VLM_SOURCE_FILES = {
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    _RUNTIME_PATH,
}
_FORBIDDEN_MODULE_FILES = {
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
    root = _repo_path(_VLM_SOURCE_ROOT)
    files: set[str] = set()
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [
            dirname
            for dirname in dirnames
            if not dirname.endswith(".egg-info") and dirname != "__pycache__"
        ]
        for filename in filenames:
            path = os.path.join(dirpath, filename)
            files.add(os.path.relpath(path, _repo_root()).replace(os.sep, "/"))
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


def _runtime_imports() -> set[str]:
    tree = ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)
    imports: set[str] = set()
    for node in ast.walk(tree):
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


def test_route_capability_matrix_json_exists_and_is_valid() -> None:
    matrix = _matrix()

    assert matrix["phase"] == "P6K-ROUTE-CAPABILITY1"
    assert matrix["baseline_sha"] == "8acc6a78aada4d0a178c51b81293ecb24d63ed93"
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
    assert _strategies()
    assert _capabilities()
    assert _eligibility()
    assert _fallback_policies()


def test_route_capability_matrix_includes_required_refs_and_strategy_kinds() -> None:
    strategy_refs = {cast(str, strategy["strategy_ref"]) for strategy in _strategies()}
    capability_refs = {cast(str, capability["capability_ref"]) for capability in _capabilities()}
    strategy_kinds = {cast(str, strategy["strategy_kind"]) for strategy in _strategies()}

    assert strategy_refs == _REQUIRED_STRATEGY_REFS
    assert capability_refs == _REQUIRED_CAPABILITY_REFS
    assert strategy_kinds >= _REQUIRED_STRATEGY_KINDS
    assert _strategy_by_kind("deferred")["route_scope"] == "page_level_future_only"


def test_route_capability_matrix_file_level_planned_and_page_level_future_only() -> None:
    file_level = [
        strategy for strategy in _strategies() if strategy["granularity_kind"] == "file_level"
    ]
    page_level = _strategy_by_kind("deferred")

    assert {strategy["strategy_kind"] for strategy in file_level} == _REQUIRED_STRATEGY_KINDS
    assert page_level["granularity_kind"] == "page_level_future"
    assert page_level["page_level_routing_allowed"] is False
    assert page_level["decision_kind"] == "deferred"


def test_route_capability_matrix_all_route_and_runtime_gates_are_false() -> None:
    for strategy in _strategies():
        for gate in _FALSE_GATE_FIELDS:
            assert strategy[gate] is False, f"{strategy['strategy_ref']} {gate}"
    for eligibility in _eligibility():
        assert eligibility["prerequisite_satisfied"] is False
    for policy in _fallback_policies():
        assert policy["execution_allowed"] is False
        assert policy["degradation_allowed"] is False


def test_route_capability_matrix_decisions_use_review_allowlist_only() -> None:
    for item in _candidate_objects():
        decision = item.get("decision_kind")
        if decision is not None:
            assert decision in _ALLOWED_DECISIONS
            assert decision not in _FORBIDDEN_DECISIONS


def test_route_capability_matrix_has_no_material_fields_or_payload_markers() -> None:
    for item in _candidate_objects():
        keys = {str(key) for key in item}
        assert not (_MATERIAL_FIELDS & keys)
        for value in _walk_values(item):
            if isinstance(value, str):
                lowered = value.lower()
                assert not any(marker.lower() in lowered for marker in _FORBIDDEN_VALUE_MARKERS)


def test_route_capability_matrix_candidate_specific_boundaries() -> None:
    fast = _strategy_by_kind("fast")
    hi_res = _strategy_by_kind("hi_res")
    ocr = _strategy_by_kind("ocr")
    vlm = _strategy_by_kind("vlm")
    hybrid = _strategy_by_kind("hybrid")

    assert fast["route_scope"] == _EXPECTED_ROUTE_SCOPES["fast"]
    assert fast["fast_runtime_allowed"] is False
    assert hi_res["route_scope"] == _EXPECTED_ROUTE_SCOPES["hi_res"]
    assert hi_res["hi_res_runtime_allowed"] is False
    assert ocr["route_scope"] == _EXPECTED_ROUTE_SCOPES["ocr"]
    assert ocr["ocr_runtime_allowed"] is False
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))
    assert vlm["route_scope"] == _EXPECTED_ROUTE_SCOPES["vlm"]
    assert vlm["vlm_runtime_allowed"] is False
    assert vlm["model_connection_allowed"] is False
    assert vlm["model_download_allowed"] is False
    assert vlm["gpu_runtime_allowed"] is False
    assert hybrid["route_scope"] == _EXPECTED_ROUTE_SCOPES["hybrid"]
    assert hybrid["hybrid_runtime_allowed"] is False
    assert hybrid["fallback_execution_allowed"] is False
    assert hybrid["degradation_execution_allowed"] is False


def test_route_capability_fallback_and_degradation_policies_are_refs_only() -> None:
    strategy_refs = {cast(str, strategy["strategy_ref"]) for strategy in _strategies()}
    for policy in _fallback_policies():
        assert policy["from_strategy_ref"] in strategy_refs
        assert policy["to_strategy_ref"] in strategy_refs
        assert str(policy["policy_kind"]).endswith("_ref_only")
        assert policy["execution_allowed"] is False
        assert policy["degradation_allowed"] is False
        assert "route_execution_payload" not in policy


def test_route_capability_root_package_lock_and_vlm_runtime_invariants_hold() -> None:
    root_pyproject = _load_toml(_ROOT_PYPROJECT_PATH)
    package_pyproject = _load_toml(_PACKAGE_PYPROJECT_PATH)
    root_project = _as_mapping(root_pyproject["project"])
    dependency_groups = _as_mapping(root_pyproject["dependency-groups"])
    dev_dependencies = _as_string_set(dependency_groups["dev"])
    sources = _as_mapping(_as_mapping(_as_mapping(root_pyproject["tool"])["uv"])["sources"])
    package_project = _as_mapping(package_pyproject["project"])
    zephyr_vlm_block = _uv_lock_zephyr_vlm_block().lower()
    runtime_tree = ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)

    assert "zephyr-vlm" in dev_dependencies
    assert "zephyr-vlm" not in _as_string_set(root_project.get("dependencies", []))
    assert _as_mapping(sources["zephyr-vlm"]) == {"workspace": True}
    assert package_project.get("dependencies") == []
    assert "optional-dependencies" not in package_project
    assert "scripts" not in package_project
    assert "entry-points" not in package_project
    assert "entry_points" not in package_project
    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    assert "dependencies =" not in zephyr_vlm_block
    assert "requires-dist" not in zephyr_vlm_block
    for dependency_name in _CANDIDATE_DEPENDENCY_NAMES:
        assert dependency_name not in zephyr_vlm_block
    assert _runtime_imports() <= _ALLOWED_RUNTIME_IMPORTS
    assert not any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Call))
        for node in ast.walk(runtime_tree)
    )
    runtime_constants = _runtime_constants()
    for flag in _RUNTIME_FALSE_FLAGS:
        assert runtime_constants[flag] is False


def test_route_capability_no_routing_or_worker_runtime_files_exist() -> None:
    for relative_path in _FORBIDDEN_MODULE_FILES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))


def test_route_capability_public_output_boundary_and_reports_remain_consistent() -> None:
    doc = _read_text(_DOC_PATH)
    report = _load_json(_REPORT_PATH)
    plan_report = _load_json(_PLAN_REPORT_PATH)
    plan_qa_report = _load_json(_PLAN_QA_REPORT_PATH)

    assert "PublicElementV1" in doc
    assert "elements.jsonl" in doc
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert report["route_strategy_refs_only"] is True
    assert report["route_gates_false_only"] is True
    assert plan_report["route_strategy_refs_only"] is True
    assert plan_qa_report["route_strategy_refs_only_verified"] is True
    assert plan_qa_report["route_gates_false_only_verified"] is True
    assert "P6K-ROUTE-CAPABILITY1" in _as_string_set(plan_qa_report["followups"])


def test_route_capability_no_plat_shell_or_commercial_logic_added() -> None:
    report = _load_json(_REPORT_PATH)
    matrix_text = _read_text(_MATRIX_PATH).lower()

    assert report["plat_shell_logic_added"] is False
    assert report["account_web_billing_commercial_logic_added"] is False
    assert report["commercial_logic_added"] is False
    for marker in ["tenant", "invoice", "subscription", "pricing", "checkout", "stripe"]:
        assert marker not in matrix_text


def test_route_capability_existing_plan_qa_test_remains_available() -> None:
    qa_text = _read_text(_PLAN_QA_TEST_PATH)

    for marker in [
        "test_route_capability_plan_qa_false_gates_are_guarded_and_true_rejected_by_tests",
        "test_route_capability_plan_qa_no_route_runtime_or_worker_modules_exist",
        "test_route_capability_plan_qa_output_boundary_remains_canonical_and_no_markdown_output",
    ]:
        assert marker in qa_text
