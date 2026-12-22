from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_CONTRACT_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/route_capability_plan_contracts.py"
)
_FIXTURE_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/route_capability_plan_fixtures.py"
)
_INIT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_route_capability_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_route_capability_plan_fixtures.py"
)
_DOC_PATH = "docs/p6k/P6K_ROUTE_CAPABILITY_PLAN_QA1_BOUNDARY_AUDIT.md"
_REPORT_PATH = "validation/p6k_route_capability_plan_qa1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_CONTRACT_SYMBOLS = {
    "ROUTE_CAPABILITY_PLAN_CONTRACT_SCHEMA_VERSION",
    "RouteCapabilityStrategyKindV1",
    "RouteCapabilityGranularityKindV1",
    "RouteCapabilityKindV1",
    "RouteCapabilityDecisionKindV1",
    "RouteCapabilityReviewStatusV1",
    "RouteCapabilityPrerequisiteKindV1",
    "RouteCapabilityStrategyPlanRefV1",
    "RouteCapabilityRefV1",
    "RouteCapabilityEligibilityRefV1",
    "RouteCapabilityFallbackPolicyRefV1",
    "RouteCapabilityGateV1",
    "RouteCapabilityBoundarySetV1",
    "validate_route_capability_strategy_plan_ref_v1",
    "validate_route_capability_ref_v1",
    "validate_route_capability_eligibility_ref_v1",
    "validate_route_capability_fallback_policy_ref_v1",
    "validate_route_capability_gate_v1",
    "validate_route_capability_boundary_set_v1",
    "canonical_route_capability_strategy_plan_ref_json_v1",
    "canonical_route_capability_ref_json_v1",
    "canonical_route_capability_eligibility_ref_json_v1",
    "canonical_route_capability_fallback_policy_ref_json_v1",
    "canonical_route_capability_gate_json_v1",
    "canonical_route_capability_boundary_set_json_v1",
    "sha256_route_capability_strategy_plan_ref_v1",
    "sha256_route_capability_ref_v1",
    "sha256_route_capability_eligibility_ref_v1",
    "sha256_route_capability_fallback_policy_ref_v1",
    "sha256_route_capability_gate_v1",
    "sha256_route_capability_boundary_set_v1",
}
_REQUIRED_FIXTURE_SYMBOLS = {
    "valid_route_capability_strategy_plan_ref_fixture_v1",
    "valid_route_capability_ref_fixture_v1",
    "valid_route_capability_eligibility_ref_fixture_v1",
    "valid_route_capability_fallback_policy_ref_fixture_v1",
    "valid_route_capability_gate_fixture_v1",
    "valid_route_capability_boundary_set_fixture_v1",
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
    "prerequisite_satisfied",
}
_MATERIAL_FIELDS = {
    "document_bytes",
    "document_text",
    "page_image",
    "page_images",
    "ocr_output",
    "vlm_output",
    "layout_output",
    "parsed_document_output",
    "markdown_output",
    "runtime_route_decision",
    "parser_execution_result",
    "route_execution_payload",
    "routing_engine_config",
    "parser_config",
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
    "access_token",
    "token",
    "secret",
    "credential",
    "machine_evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
_FORBIDDEN_IMPORT_PREFIXES = {
    "zephyr_vlm",
    "unstructured",
    "paddleocr",
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "requests",
    "httpx",
    "aiohttp",
    "openai",
    "anthropic",
    "google.cloud",
    "huggingface_hub",
}
_ALLOWED_CONTRACT_IMPORTS = {
    "__future__",
    "hashlib",
    "json",
    "re",
    "collections.abc",
    "typing",
}
_ALLOWED_FIXTURE_IMPORTS = {
    "__future__",
    "typing",
    "zephyr_core.contracts.v2.route_capability_plan_contracts",
}
_EXPECTED_VLM_SOURCE_FILES = {
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    _RUNTIME_PATH,
}
_FORBIDDEN_VLM_MODULES = {
    "packages/zephyr-vlm/src/zephyr_vlm/provider.py",
    "packages/zephyr-vlm/src/zephyr_vlm/adapter.py",
    "packages/zephyr-vlm/src/zephyr_vlm/model.py",
    "packages/zephyr-vlm/src/zephyr_vlm/gpu.py",
    "packages/zephyr-vlm/src/zephyr_vlm/worker.py",
    "packages/zephyr-vlm/src/zephyr_vlm/cli.py",
    "packages/zephyr-vlm/src/zephyr_vlm/config.py",
    "packages/zephyr-vlm/src/zephyr_vlm/assets.py",
    "packages/zephyr-vlm/src/zephyr_vlm/eval.py",
    "packages/zephyr-vlm/src/zephyr_vlm/redteam.py",
}
_FORBIDDEN_ROUTE_RUNTIME_FILES = {
    "packages/zephyr-core/src/zephyr_core/route_runtime.py",
    "packages/zephyr-core/src/zephyr_core/routing_engine.py",
    "packages/zephyr-core/src/zephyr_core/strategy_selector.py",
    "packages/zephyr-core/src/zephyr_core/capability_evaluator.py",
    "packages/zephyr-core/src/zephyr_core/fallback_executor.py",
    "packages/zephyr-core/src/zephyr_core/degradation_executor.py",
    "packages/zephyr-core/src/zephyr_core/ocr_worker.py",
    "packages/zephyr-core/src/zephyr_core/vlm_worker.py",
    "packages/zephyr-core/src/zephyr_core/hybrid_worker.py",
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
_DEPENDENCY_DRIFT_MARKERS = {
    "unstructured",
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
    "openai",
    "anthropic",
    "google-cloud",
}
_EXISTING_TEST_COVERAGE = {
    "valid fixtures": "test_valid_route_capability_plan_fixtures_validate",
    "duplicate refs": "test_boundary_set_rejects_duplicate_refs",
    "missing refs": "test_boundary_set_rejects_missing_gate_refs",
    "false gates reject true": "test_route_capability_gate_false_only_fields_reject_true",
    "unsupported strategy": "test_unsupported_strategy_and_granularity_values_are_rejected",
    "unsupported capability": "test_unsupported_capability_value_is_rejected",
    "positive readiness": "test_positive_readiness_decision_values_are_rejected",
    "material payloads": "test_material_fields_are_rejected",
    "document payload fields": "_DOCUMENT_FIELDS",
    "route execution fields": "_ROUTE_EXECUTION_FIELDS",
    "dependency payload fields": "_DEPENDENCY_FIELDS",
    "output fields": "_OUTPUT_FIELDS",
    "execution payload fields": "_EXECUTION_PAYLOAD_FIELDS",
    "secrets": "test_metadata_rejects_secrets",
    "Machine Evidence": "test_metadata_rejects_machine_evidence",
    "canonical hash": "test_canonical_json_and_sha256_helpers_are_deterministic",
    "forbidden imports": (
        "test_route_capability_tests_do_not_import_runtime_provider_or_dependency_packages"
    ),
}


def _repo_root() -> str:
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))


def _repo_path(relative_path: str) -> str:
    return os.path.join(_repo_root(), *relative_path.split("/"))


def _read_text(relative_path: str) -> str:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return handle.read()


def _parse(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _load_toml(relative_path: str) -> dict[str, object]:
    with open(_repo_path(relative_path), "rb") as handle:
        loaded = tomllib.load(handle)
    return cast(dict[str, object], loaded)


def _load_json(relative_path: str) -> dict[str, object]:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        loaded: object = json.load(handle)
    assert isinstance(loaded, dict)
    return cast(dict[str, object], loaded)


def _as_mapping(value: object) -> Mapping[str, object]:
    assert isinstance(value, Mapping)
    return cast(Mapping[str, object], value)


def _import_modules(tree: ast.Module) -> set[str]:
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            modules.add(node.module or "")
    return modules


def _top_level_symbols(tree: ast.Module) -> set[str]:
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    names.add(target.id)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.add(node.target.id)
    return names


def _literal_alias_values(tree: ast.Module, alias_name: str) -> set[str]:
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(
            isinstance(target, ast.Name) and target.id == alias_name for target in node.targets
        ):
            continue
        value = node.value
        if not isinstance(value, ast.Subscript):
            return set()
        slice_node = value.slice
        values = slice_node.elts if isinstance(slice_node, ast.Tuple) else [slice_node]
        return {
            item.value
            for item in values
            if isinstance(item, ast.Constant) and isinstance(item.value, str)
        }
    return set()


def _assigned_list(tree: ast.Module, name: str) -> list[str]:
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(isinstance(target, ast.Name) and target.id == name for target in node.targets):
            continue
        loaded: object = ast.literal_eval(node.value)
        assert isinstance(loaded, list)
        return [item for item in cast(list[object], loaded) if isinstance(item, str)]
    return []


def _class_annotation_names(tree: ast.Module) -> set[str]:
    names: set[str] = set()
    for node in tree.body:
        if not isinstance(node, ast.ClassDef):
            continue
        for statement in node.body:
            if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
                names.add(statement.target.id)
    return names


def _walk_json(value: object) -> list[object]:
    values: list[object] = [value]
    if isinstance(value, Mapping):
        for key, item in cast(Mapping[object, object], value).items():
            values.extend(_walk_json(key))
            values.extend(_walk_json(item))
    elif isinstance(value, list):
        for item in cast(list[object], value):
            values.extend(_walk_json(item))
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
            path = os.path.join(dirpath, filename)
            relpath = os.path.relpath(path, _repo_root()).replace(os.sep, "/")
            files.add(relpath)
    return files


def _runtime_constants() -> dict[str, object]:
    constants: dict[str, object] = {}
    for node in _parse(_RUNTIME_PATH).body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if node.value is None:
                continue
            constants[node.target.id] = ast.literal_eval(node.value)
    return constants


def _uv_lock_zephyr_vlm_block() -> str:
    text = _read_text(_UV_LOCK_PATH)
    marker = '[[package]]\nname = "zephyr-vlm"'
    start = text.index(marker)
    next_package = text.find("\n[[package]]", start + len(marker))
    return text[start:] if next_package == -1 else text[start:next_package]


def test_route_capability_plan_qa_contract_and_fixture_import_purity() -> None:
    contract_imports = _import_modules(_parse(_CONTRACT_PATH))
    fixture_imports = _import_modules(_parse(_FIXTURE_PATH))

    assert contract_imports <= _ALLOWED_CONTRACT_IMPORTS
    assert fixture_imports <= _ALLOWED_FIXTURE_IMPORTS
    for imported in contract_imports | fixture_imports:
        assert not any(
            imported == forbidden or imported.startswith(f"{forbidden}.")
            for forbidden in _FORBIDDEN_IMPORT_PREFIXES
        )


def test_route_capability_plan_qa_required_symbols_and_exports_are_present() -> None:
    contract_symbols = _top_level_symbols(_parse(_CONTRACT_PATH))
    fixture_symbols = _top_level_symbols(_parse(_FIXTURE_PATH))
    exports = _assigned_list(_parse(_INIT_PATH), "__all__")

    assert contract_symbols >= _REQUIRED_CONTRACT_SYMBOLS
    assert fixture_symbols >= _REQUIRED_FIXTURE_SYMBOLS
    assert len(exports) == len(set(exports))
    for symbol in _REQUIRED_CONTRACT_SYMBOLS | _REQUIRED_FIXTURE_SYMBOLS:
        assert exports.count(symbol) == 1
        assert symbol in _read_text(_INIT_PATH)


def test_route_capability_plan_qa_strategy_capability_boundary_is_planning_only() -> None:
    tree = _parse(_CONTRACT_PATH)
    text = _read_text(_CONTRACT_PATH)

    assert {"fast", "hi_res", "ocr", "vlm", "hybrid"} <= _literal_alias_values(
        tree, "RouteCapabilityStrategyKindV1"
    )
    assert {"file_level", "page_level_future"} <= _literal_alias_values(
        tree, "RouteCapabilityGranularityKindV1"
    )
    assert {
        "text_extraction",
        "layout_detection",
        "ocr_text_extraction",
        "vlm_image_understanding",
        "hybrid_reconciliation",
        "fallback_policy",
    } <= _literal_alias_values(tree, "RouteCapabilityKindV1")
    assert "page_level_future" in text
    assert "strategy_selection_allowed" in text
    assert "fallback_execution_allowed" in text
    assert "degradation_execution_allowed" in text
    assert "routing_runtime_allowed" in text
    assert "runtime_route_decision" in text
    assert "parser_execution_result" in text


def test_route_capability_plan_qa_false_gates_are_guarded_and_true_rejected_by_tests() -> None:
    contract_text = _read_text(_CONTRACT_PATH)
    test_text = _read_text(_CONTRACT_TEST_PATH)

    assert "_validate_false_only" in contract_text
    assert "is not False" in contract_text
    for field in _FALSE_GATE_FIELDS:
        assert field in contract_text
        assert field in test_text
    assert "payload[field] = True" in test_text
    assert "test_prerequisite_satisfied_rejects_true" in test_text


def test_route_capability_plan_qa_material_fields_are_rejected_not_modeled() -> None:
    contract_text = _read_text(_CONTRACT_PATH)
    contract_test_text = _read_text(_CONTRACT_TEST_PATH)
    fixture_test_text = _read_text(_FIXTURE_TEST_PATH)
    typed_dict_fields = _class_annotation_names(_parse(_CONTRACT_PATH))

    assert not (_MATERIAL_FIELDS & typed_dict_fields)
    for field in _MATERIAL_FIELDS:
        assert field in contract_text or field in contract_test_text or field in fixture_test_text
    assert "machine_evidence" in contract_test_text
    assert "pytest.raises" in contract_test_text


def test_route_capability_plan_qa_no_route_runtime_or_worker_modules_exist() -> None:
    for relative_path in _FORBIDDEN_ROUTE_RUNTIME_FILES | _FORBIDDEN_VLM_MODULES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))


def test_route_capability_plan_qa_root_package_lock_and_vlm_runtime_invariants_hold() -> None:
    root_pyproject = _load_toml(_ROOT_PYPROJECT_PATH)
    package_pyproject = _load_toml(_PACKAGE_PYPROJECT_PATH)
    root_project = _as_mapping(root_pyproject["project"])
    root_dependencies = set(cast(Sequence[str], root_project.get("dependencies", [])))
    dependency_groups = _as_mapping(root_pyproject["dependency-groups"])
    dev_dependencies = set(cast(Sequence[str], dependency_groups["dev"]))
    tool = _as_mapping(root_pyproject["tool"])
    uv_tool = _as_mapping(tool["uv"])
    sources = _as_mapping(uv_tool["sources"])
    zephyr_vlm_source = _as_mapping(sources["zephyr-vlm"])
    package_project = _as_mapping(package_pyproject["project"])
    runtime_tree = _parse(_RUNTIME_PATH)
    runtime_imports = _import_modules(runtime_tree)
    runtime_constants = _runtime_constants()
    uv_block = _uv_lock_zephyr_vlm_block()

    assert "zephyr-vlm" in dev_dependencies
    assert "zephyr-vlm" not in root_dependencies
    assert zephyr_vlm_source == {"workspace": True}
    assert package_project.get("dependencies") == []
    assert "optional-dependencies" not in package_project
    assert "scripts" not in package_project
    assert "entry-points" not in package_project
    assert "entry_points" not in package_project
    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    assert runtime_imports <= _ALLOWED_RUNTIME_IMPORTS
    assert not any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Call))
        for node in ast.walk(runtime_tree)
    )
    for flag in _RUNTIME_FALSE_FLAGS:
        assert runtime_constants[flag] is False
    assert 'name = "zephyr-vlm"' in uv_block
    assert "dependencies =" not in uv_block
    assert "requires-dist" not in uv_block


def test_route_capability_plan_qa_no_dependency_or_provider_drift_in_root_package_lock() -> None:
    root_text = _read_text(_ROOT_PYPROJECT_PATH).lower()
    package_text = _read_text(_PACKAGE_PYPROJECT_PATH).lower()
    uv_block = _uv_lock_zephyr_vlm_block().lower()

    for marker in _DEPENDENCY_DRIFT_MARKERS:
        assert marker not in package_text
        assert marker not in uv_block
    assert "zephyr-vlm" not in set(
        cast(
            Sequence[str],
            _as_mapping(_load_toml(_ROOT_PYPROJECT_PATH)["project"]).get("dependencies", []),
        )
    )
    assert "zephyr-vlm" in root_text


def test_route_capability_plan_qa_output_boundary_remains_canonical_and_no_markdown_output() -> (
    None
):
    plan_doc = _read_text("docs/p6k/P6K_ROUTE_CAPABILITY_PLAN1_BOUNDARY.md")
    qa_doc = _read_text(_DOC_PATH)
    report = _load_json(_REPORT_PATH)
    contract_text = _read_text(_CONTRACT_PATH)

    assert "PublicElementV1" in plan_doc
    assert "elements.jsonl" in plan_doc
    assert "PublicElementV1" in qa_doc
    assert "elements.jsonl" in qa_doc
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert "parsed_document_output" in contract_text
    assert "markdown_output" in contract_text


def test_route_capability_plan_qa_report_records_zero_findings_and_healthy_boundary() -> None:
    report = _load_json(_REPORT_PATH)
    zero_finding_keys = [
        "import_purity_findings",
        "route_marker_findings",
        "public_export_findings",
        "false_gate_guard_findings",
        "material_field_findings",
        "fixture_safety_findings",
        "runtime_drift_findings",
        "root_lock_package_findings",
        "output_boundary_findings",
        "egg_info_commit_findings",
        "plat_shell_commercial_logic_findings",
        "existing_test_coverage_findings",
    ]

    assert report["phase"] == "P6K-ROUTE-CAPABILITY-PLAN-QA1"
    assert report["baseline_sha"] == "df590c28c0a15b9718e24b18e5ca9e2bf9868008"
    assert report["route_capability_plan_boundary_audited"] is True
    assert report["route_strategy_refs_only_verified"] is True
    assert report["capability_refs_only_verified"] is True
    assert report["eligibility_refs_only_verified"] is True
    assert report["fallback_policy_refs_only_verified"] is True
    assert report["route_gates_false_only_verified"] is True
    assert report["routing_runtime_added"] is False
    assert report["dependency_changed"] is False
    assert report["packages_zephyr_vlm_changed"] is False
    assert report["runtime_py_changed"] is False
    assert report["ideal_kernel_route_health"] == "healthy"
    for key in zero_finding_keys:
        assert report[key] == 0


def test_route_capability_plan_qa_existing_plan_tests_cover_required_boundaries() -> None:
    combined_test_text = _read_text(_CONTRACT_TEST_PATH) + "\n" + _read_text(_FIXTURE_TEST_PATH)

    for label, marker in _EXISTING_TEST_COVERAGE.items():
        assert marker in combined_test_text, label
    for marker in [
        "document_bytes",
        "ocr_output",
        "vlm_output",
        "provider_response",
        "source_execution_payload",
        "destination_execution_payload",
        "test_route_capability_tests_do_not_import_runtime_provider_or_dependency_packages",
    ]:
        assert marker in combined_test_text


def test_route_capability_plan_qa_scans_required_files_and_ignores_generated_egg_info() -> None:
    for relative_path in [
        _CONTRACT_PATH,
        _FIXTURE_PATH,
        _INIT_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _DOC_PATH,
        _REPORT_PATH,
        _RUNTIME_PATH,
    ]:
        assert os.path.exists(_repo_path(relative_path)), relative_path
    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    assert all(".egg-info" not in path for path in _filtered_vlm_source_files())


def test_route_capability_plan_qa_no_executable_runtime_payloads_in_report_or_fixtures() -> None:
    report_values = [str(value).lower() for value in _walk_json(_load_json(_REPORT_PATH))]
    fixture_text = _read_text(_FIXTURE_PATH).lower()

    for marker in [
        "endpoint_url",
        "download_url",
        "clone_url",
        "local_path",
        "model_weights",
        "provider_response",
        "model_output",
        "vlm_output",
        "ocr_output",
        "layout_output",
        "runtime_config",
        "launch_config",
        "api_key",
        "access_token",
        "machine evidence",
    ]:
        assert marker not in fixture_text
        assert not any(value == marker for value in report_values)
