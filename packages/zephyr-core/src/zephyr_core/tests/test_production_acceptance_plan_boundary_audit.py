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
    "packages/zephyr-core/src/zephyr_core/contracts/v2/production_acceptance_plan_contracts.py"
)
_FIXTURE_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/production_acceptance_plan_fixtures.py"
)
_EXPORT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_production_acceptance_plan_fixtures.py"
)
_QA_DOC_PATH = "docs/p6k/P6K_PRODUCTION_ACCEPTANCE_PLAN_QA1_BOUNDARY_AUDIT.md"
_QA_REPORT_PATH = "validation/p6k_production_acceptance_plan_qa1_report.json"
_PLAN_REPORT_PATH = "validation/p6k_production_acceptance_plan1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_SYMBOLS = {
    "PRODUCTION_ACCEPTANCE_PLAN_CONTRACT_SCHEMA_VERSION",
    "ProductionAcceptanceDomainKindV1",
    "ProductionAcceptanceFileTypeKindV1",
    "ProductionAcceptanceStrategyKindV1",
    "ProductionAcceptanceProviderKindV1",
    "ProductionAcceptanceMetricKindV1",
    "ProductionAcceptanceBudgetKindV1",
    "ProductionAcceptanceStressKindV1",
    "ProductionAcceptanceFailureRecoveryKindV1",
    "ProductionAcceptanceDecisionKindV1",
    "ProductionAcceptanceReviewStatusV1",
    "ProductionAcceptancePrerequisiteKindV1",
    "ProductionAcceptanceMatrixRefV1",
    "ProductionAcceptanceBenchmarkPlanRefV1",
    "ProductionAcceptanceQualityGateRefV1",
    "ProductionAcceptanceBudgetGateRefV1",
    "ProductionAcceptanceStressGateRefV1",
    "ProductionAcceptanceRecoveryGateRefV1",
    "ProductionAcceptanceOutputGateRefV1",
    "ProductionAcceptanceGateV1",
    "ProductionAcceptanceBoundarySetV1",
    "validate_production_acceptance_matrix_ref_v1",
    "validate_production_acceptance_benchmark_plan_ref_v1",
    "validate_production_acceptance_quality_gate_ref_v1",
    "validate_production_acceptance_budget_gate_ref_v1",
    "validate_production_acceptance_stress_gate_ref_v1",
    "validate_production_acceptance_recovery_gate_ref_v1",
    "validate_production_acceptance_output_gate_ref_v1",
    "validate_production_acceptance_gate_v1",
    "validate_production_acceptance_boundary_set_v1",
    "canonical_production_acceptance_matrix_ref_json_v1",
    "canonical_production_acceptance_benchmark_plan_ref_json_v1",
    "canonical_production_acceptance_quality_gate_ref_json_v1",
    "canonical_production_acceptance_budget_gate_ref_json_v1",
    "canonical_production_acceptance_stress_gate_ref_json_v1",
    "canonical_production_acceptance_recovery_gate_ref_json_v1",
    "canonical_production_acceptance_output_gate_ref_json_v1",
    "canonical_production_acceptance_gate_json_v1",
    "canonical_production_acceptance_boundary_set_json_v1",
    "sha256_production_acceptance_matrix_ref_v1",
    "sha256_production_acceptance_benchmark_plan_ref_v1",
    "sha256_production_acceptance_quality_gate_ref_v1",
    "sha256_production_acceptance_budget_gate_ref_v1",
    "sha256_production_acceptance_stress_gate_ref_v1",
    "sha256_production_acceptance_recovery_gate_ref_v1",
    "sha256_production_acceptance_output_gate_ref_v1",
    "sha256_production_acceptance_gate_v1",
    "sha256_production_acceptance_boundary_set_v1",
}
_REQUIRED_FIXTURE_SYMBOLS = {
    "valid_production_acceptance_matrix_ref_fixture_v1",
    "valid_production_acceptance_benchmark_plan_ref_fixture_v1",
    "valid_production_acceptance_quality_gate_ref_fixture_v1",
    "valid_production_acceptance_budget_gate_ref_fixture_v1",
    "valid_production_acceptance_stress_gate_ref_fixture_v1",
    "valid_production_acceptance_recovery_gate_ref_fixture_v1",
    "valid_production_acceptance_output_gate_ref_fixture_v1",
    "valid_production_acceptance_gate_fixture_v1",
    "valid_production_acceptance_boundary_set_fixture_v1",
}
_ALLOWED_CONTRACT_IMPORTS = {"__future__", "hashlib", "json", "re", "collections.abc", "typing"}
_ALLOWED_FIXTURE_IMPORTS = {
    "__future__",
    "typing",
    "zephyr_core.contracts.v2.production_acceptance_plan_contracts",
}
_FORBIDDEN_IMPORT_ROOTS = {
    "zephyr_vlm",
    "unstructured",
    "paddleocr",
    "requests",
    "httpx",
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
    "huggingface_hub",
}
_DOMAIN_KINDS = {
    "file_type_strategy_provider_matrix",
    "quality_benchmark",
    "canonical_output_validation",
    "latency_budget",
    "memory_budget",
    "gpu_budget",
    "long_document_stress",
    "timeout_risk",
    "partial_failure_recovery",
    "fallback_degradation_acceptance",
    "route_capability_handoff",
    "orchestration_handoff",
}
_FILE_TYPE_KINDS = {
    "pdf_text",
    "pdf_scanned",
    "image_document",
    "office_document",
    "html_document",
    "text_document",
    "mixed_document",
    "long_document",
    "table_heavy_document",
    "image_heavy_document",
}
_STRATEGY_KINDS = {"fast", "hi_res", "ocr", "vlm", "hybrid", "fallback", "degradation"}
_PROVIDER_KINDS = {
    "none",
    "local_candidate",
    "remote_candidate",
    "local_document_vlm_candidate",
    "ocr_layout_candidate",
    "parser_candidate",
}
_METRIC_KINDS = {
    "text_extraction_quality",
    "layout_quality",
    "ocr_quality",
    "vlm_quality",
    "table_quality",
    "image_description_quality",
    "hybrid_reconciliation_quality",
    "canonical_output_validity",
    "latency_budget",
    "memory_budget",
    "gpu_budget",
    "long_document_stress",
    "timeout_recovery",
    "partial_failure_recovery",
    "fallback_degradation_quality",
}
_BUDGET_KINDS = {
    "latency_ms_budget",
    "memory_mb_budget",
    "gpu_memory_mb_budget",
    "cpu_budget",
    "worker_concurrency_budget",
    "document_length_budget",
    "page_count_budget",
    "artifact_size_budget",
}
_STRESS_KINDS = {
    "long_document",
    "many_pages",
    "mixed_modal_pages",
    "table_heavy",
    "image_heavy",
    "timeout_risk",
    "memory_risk",
    "partial_failure_risk",
    "output_validation_risk",
}
_FAILURE_RECOVERY_KINDS = {
    "timeout_recovery",
    "worker_unavailable_recovery",
    "dependency_unavailable_recovery",
    "model_unavailable_recovery",
    "gpu_unavailable_recovery",
    "provider_unavailable_recovery",
    "partial_output_recovery",
    "fallback_recovery",
    "degradation_recovery",
    "output_validation_recovery",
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
_MATERIAL_FIELDS = {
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
    "machine_evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
_FORBIDDEN_VALUE_MARKERS = {
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "quality_score_output",
    "latency_measurement",
    "memory_measurement",
    "gpu_measurement",
    "stress_test_result",
    "recovery_execution_result",
    "document_bytes",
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
    "packages/zephyr-core/src/zephyr_core/doc_runtime_orchestrator.py",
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
    "valid fixtures": "test_production_acceptance_plan_valid_fixtures_validate",
    "duplicate refs": "test_production_acceptance_plan_duplicate_refs_are_rejected",
    "missing refs": "test_production_acceptance_plan_missing_refs_are_rejected",
    "false gates": "test_production_acceptance_plan_false_only_gates_reject_true",
    "unsupported kinds": "test_production_acceptance_plan_unsupported_literals_are_rejected",
    "positive decisions": (
        "test_production_acceptance_plan_positive_readiness_decisions_are_rejected"
    ),
    "benchmark payloads": "benchmark_execution_payload",
    "benchmark dataset": "benchmark_dataset",
    "scoring": "scoring_output",
    "measurements": "latency_measurement",
    "document payloads": "document_bytes",
    "runtime payloads": "orchestration_runtime_config",
    "dependency/root/uv": "root_pyproject_snippet",
    "parsed output": "parsed_document_output",
    "markdown output": "markdown_output",
    "secrets": "api_key",
    "Machine Evidence": "machine_evidence",
    "canonical hash": "test_production_acceptance_plan_canonical_json_and_sha256_are_deterministic",
    "forbidden imports": (
        "test_production_acceptance_plan_tests_do_not_import_runtime_or_external_dependencies"
    ),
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


def _tree(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _import_modules(relative_path: str) -> set[str]:
    imports: set[str] = set()
    for node in ast.walk(_tree(relative_path)):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imports.add(node.module or "")
    return imports


def _assigned_names(relative_path: str) -> set[str]:
    names: set[str] = set()
    for node in _tree(relative_path).body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names.update(target.id for target in targets if isinstance(target, ast.Name))
        elif isinstance(node, (ast.ClassDef, ast.FunctionDef)):
            names.add(node.name)
    return names


def _string_literals(relative_path: str) -> set[str]:
    strings: set[str] = set()
    for node in ast.walk(_tree(relative_path)):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            strings.add(node.value)
    return strings


def _literal_string_set(relative_path: str, name: str) -> set[str]:
    for node in _tree(relative_path).body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == name:
                    assert isinstance(node.value, ast.Set)
                    return {_literal_string_value(item) for item in node.value.elts}
    raise AssertionError(f"Missing set assignment: {name}")


def _literal_string_value(node: ast.AST) -> str:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _literal_string_value(node.left) + _literal_string_value(node.right)
    raise AssertionError(f"Unsupported string literal node: {ast.dump(node)}")


def _exported_names() -> list[str]:
    names: list[str] = []
    for node in _tree(_EXPORT_PATH).body:
        if isinstance(node, ast.ImportFrom) and node.module in {
            "zephyr_core.contracts.v2.production_acceptance_plan_contracts",
            "zephyr_core.contracts.v2.production_acceptance_plan_fixtures",
        }:
            names.extend(alias.name for alias in node.names)
    return names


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
    return _tree(_RUNTIME_PATH)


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


def _uv_lock_zephyr_vlm_block() -> str:
    text = _read_text(_UV_LOCK_PATH)
    marker = '[[package]]\nname = "zephyr-vlm"'
    start = text.index(marker)
    next_package = text.find("\n[[package]]", start + len(marker))
    return text[start:] if next_package == -1 else text[start:next_package]


def test_production_acceptance_plan_qa_import_purity_and_symbols() -> None:
    contract_imports = _import_modules(_CONTRACT_PATH)
    fixture_imports = _import_modules(_FIXTURE_PATH)
    contract_text = _read_text(_CONTRACT_PATH)
    fixture_text = _read_text(_FIXTURE_PATH)

    assert contract_imports <= _ALLOWED_CONTRACT_IMPORTS
    assert fixture_imports <= _ALLOWED_FIXTURE_IMPORTS
    assert not any(
        import_name.split(".")[0] in _FORBIDDEN_IMPORT_ROOTS for import_name in contract_imports
    )
    assert not any(
        import_name.split(".")[0] in _FORBIDDEN_IMPORT_ROOTS for import_name in fixture_imports
    )
    assert _assigned_names(_CONTRACT_PATH) >= _REQUIRED_SYMBOLS
    assert _assigned_names(_FIXTURE_PATH) >= _REQUIRED_FIXTURE_SYMBOLS
    for marker in ("unstructured", "paddleocr", "zephyr_vlm", "torch", "transformers", "vllm"):
        assert marker not in contract_text.lower()
        assert marker not in fixture_text.lower()


def test_production_acceptance_plan_qa_public_exports_are_exact_once() -> None:
    exports = _exported_names()
    required = _REQUIRED_SYMBOLS | _REQUIRED_FIXTURE_SYMBOLS

    for name in required:
        assert exports.count(name) == 1, name
    assert len(exports) == len(set(exports))


def test_production_acceptance_plan_qa_planning_literal_coverage() -> None:
    assert _literal_string_set(_CONTRACT_PATH, "_DOMAIN_KINDS") >= _DOMAIN_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_FILE_TYPE_KINDS") >= _FILE_TYPE_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_STRATEGY_KINDS") >= _STRATEGY_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_PROVIDER_KINDS") >= _PROVIDER_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_METRIC_KINDS") >= _METRIC_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_BUDGET_KINDS") >= _BUDGET_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_STRESS_KINDS") >= _STRESS_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_FAILURE_RECOVERY_KINDS") >= (
        _FAILURE_RECOVERY_KINDS
    )

    fixture_text = _read_text(_FIXTURE_PATH)
    assert "p6k_route_capability1_matrix_ref" in fixture_text
    assert "p6k_doc_runtime_orchestration1_matrix_ref" in fixture_text
    assert "production_acceptance_quality_benchmark_plan_ref" in fixture_text
    assert "production_acceptance_canonical_output_gate_ref" in fixture_text
    fixture_strings = _string_literals(_FIXTURE_PATH)
    assert "benchmark_dataset" not in fixture_strings
    assert "scoring_output" not in fixture_strings


def test_production_acceptance_plan_qa_false_gates_are_guarded() -> None:
    false_keys = _literal_string_set(_CONTRACT_PATH, "_FALSE_ONLY_KEYS")
    contract_text = _read_text(_CONTRACT_PATH)
    existing_tests = _read_text(_CONTRACT_TEST_PATH)

    assert false_keys >= _FALSE_GATE_FIELDS
    assert "prerequisite_satisfied" in contract_text
    assert "prerequisite_satisfied must be false" in contract_text
    assert "test_production_acceptance_plan_false_only_gates_reject_true" in existing_tests
    for gate in _FALSE_GATE_FIELDS:
        assert gate in existing_tests


def test_production_acceptance_plan_qa_material_fields_are_rejected_or_omitted() -> None:
    material_keys = _literal_string_set(_CONTRACT_PATH, "_MATERIAL_KEYS")
    raw_material_keys = _literal_string_set(_CONTRACT_PATH, "_RAW_MATERIAL_KEYS")
    secret_keys = _literal_string_set(_CONTRACT_PATH, "_SECRET_KEY_MARKERS")
    evidence_keys = _literal_string_set(_CONTRACT_PATH, "_MACHINE_EVIDENCE_KEYS")
    fixture_strings = {value.lower() for value in _string_literals(_FIXTURE_PATH)}
    existing_tests = _read_text(_CONTRACT_TEST_PATH)

    assert (
        _MATERIAL_FIELDS
        - {
            "api_key",
            "token",
            "secret",
            "credential",
            "payload",
            "body",
            "data",
            "request",
            "response",
            "machine_evidence",
        }
    ) <= material_keys
    assert {"payload", "body", "data", "request", "response"} <= raw_material_keys
    assert {"api_key", "token", "secret", "credential"} <= secret_keys
    assert "machine_evidence" in evidence_keys
    for field in {
        "benchmark_execution_payload",
        "benchmark_dataset",
        "scoring_output",
        "latency_measurement",
        "memory_measurement",
        "gpu_measurement",
        "stress_test_result",
        "recovery_execution_result",
        "document_bytes",
        "parsed_document_output",
        "markdown_output",
        "dependency_spec",
        "provider_response",
        "api_key",
        "machine_evidence",
    }:
        assert field in existing_tests
    for marker in _FORBIDDEN_VALUE_MARKERS:
        assert marker not in fixture_strings


def test_production_acceptance_plan_qa_runtime_files_absent() -> None:
    for relative_path in _FORBIDDEN_RUNTIME_FILES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_production_acceptance_plan_qa_root_package_dependency_invariants() -> None:
    root_pyproject = _load_toml(_ROOT_PYPROJECT_PATH)
    package_pyproject = _load_toml(_PACKAGE_PYPROJECT_PATH)
    root_text = _read_text(_ROOT_PYPROJECT_PATH).lower()
    package_text = _read_text(_PACKAGE_PYPROJECT_PATH).lower()
    vlm_lock_block = _uv_lock_zephyr_vlm_block().lower()

    workspace = _as_mapping(_as_mapping(root_pyproject["tool"])["uv"])["workspace"]
    members = _as_sequence(_as_mapping(workspace)["members"])
    assert "packages/*" in members or "packages/zephyr-vlm" in members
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


def test_production_acceptance_plan_qa_vlm_runtime_remains_inert() -> None:
    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    runtime_imports = _import_modules(_RUNTIME_PATH)
    runtime_tree = _runtime_tree()
    constants = _runtime_constants()

    assert runtime_imports <= {"__future__", "typing"}
    assert not any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Call))
        for node in ast.walk(runtime_tree)
    )
    for flag in _RUNTIME_FALSE_FLAGS:
        assert constants.get(flag) is False


def test_production_acceptance_plan_qa_output_boundary_preserved() -> None:
    doc_text = _read_text(_QA_DOC_PATH)
    report = _load_json(_QA_REPORT_PATH)
    plan_report = _load_json(_PLAN_REPORT_PATH)

    assert "PublicElementV1" in doc_text
    assert "elements.jsonl" in doc_text
    doc_text_lower = doc_text.lower()
    assert "no parsed document output" in doc_text_lower
    assert "markdown output" in doc_text_lower
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert plan_report["public_element_canonical_output_preserved"] is True


def test_production_acceptance_plan_qa_report_records_zero_findings() -> None:
    report = _load_json(_QA_REPORT_PATH)
    assert report["phase"] == "P6K-PRODUCTION-ACCEPTANCE-PLAN-QA1"
    assert report["baseline_sha"] == "97f53d670b93cbc9b7c84234091315186209c402"
    assert report["production_acceptance_plan_boundary_audited"] is True
    assert report["acceptance_refs_only_verified"] is True
    assert report["benchmark_refs_only_verified"] is True
    assert report["acceptance_gates_false_only_verified"] is True
    assert report["route_capability_matrix_ref_only_verified"] is True
    assert report["doc_runtime_orchestration_matrix_ref_only_verified"] is True
    finding_keys = [key for key in report if key.endswith("_findings")]
    assert finding_keys
    for key in finding_keys:
        assert report[key] == 0


def test_production_acceptance_plan_qa_existing_plan_tests_cover_boundaries() -> None:
    contract_tests = _read_text(_CONTRACT_TEST_PATH)
    fixture_tests = _read_text(_FIXTURE_TEST_PATH)
    combined = contract_tests + fixture_tests

    for description, marker in _COVERAGE_MARKERS.items():
        assert marker in combined, description
    assert "path_and_url_refs_are_rejected" in combined
    assert "nested_material_metadata_is_rejected" in combined


def test_production_acceptance_plan_qa_no_plat_or_commercial_runtime_markers() -> None:
    scanned_paths = [
        _CONTRACT_PATH,
        _FIXTURE_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _QA_REPORT_PATH,
    ]
    forbidden_phrases = {
        "stripe",
        "checkout",
        "billing runtime",
        "account web",
        "commercial logic",
        "oauth client",
    }
    for path in scanned_paths:
        text = _read_text(path).lower()
        for phrase in forbidden_phrases:
            assert phrase not in text, (path, phrase)
