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
    "packages/zephyr-core/src/zephyr_core/contracts/v2/doc_runtime_orchestration_plan_contracts.py"
)
_FIXTURE_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/doc_runtime_orchestration_plan_fixtures.py"
)
_EXPORT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_orchestration_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_doc_runtime_orchestration_plan_fixtures.py"
)
_QA_DOC_PATH = "docs/p6k/P6K_DOC_RUNTIME_ORCHESTRATION_PLAN_QA1_BOUNDARY_AUDIT.md"
_QA_REPORT_PATH = "validation/p6k_doc_runtime_orchestration_plan_qa1_report.json"
_PLAN_REPORT_PATH = "validation/p6k_doc_runtime_orchestration_plan1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_SYMBOLS = {
    "DOC_RUNTIME_ORCHESTRATION_PLAN_CONTRACT_SCHEMA_VERSION",
    "DocRuntimeOrchestrationStrategyKindV1",
    "DocRuntimeOrchestrationWorkerKindV1",
    "DocRuntimeOrchestrationStageKindV1",
    "DocRuntimeOrchestrationFailureKindV1",
    "DocRuntimeOrchestrationDecisionKindV1",
    "DocRuntimeOrchestrationReviewStatusV1",
    "DocRuntimeOrchestrationPrerequisiteKindV1",
    "DocRuntimeOrchestrationPlanRefV1",
    "DocRuntimeOrchestrationWorkerPlanRefV1",
    "DocRuntimeOrchestrationFallbackRefV1",
    "DocRuntimeOrchestrationRecoveryRefV1",
    "DocRuntimeOrchestrationGateV1",
    "DocRuntimeOrchestrationBoundarySetV1",
    "validate_doc_runtime_orchestration_plan_ref_v1",
    "validate_doc_runtime_orchestration_worker_plan_ref_v1",
    "validate_doc_runtime_orchestration_fallback_ref_v1",
    "validate_doc_runtime_orchestration_recovery_ref_v1",
    "validate_doc_runtime_orchestration_gate_v1",
    "validate_doc_runtime_orchestration_boundary_set_v1",
    "canonical_doc_runtime_orchestration_plan_ref_json_v1",
    "canonical_doc_runtime_orchestration_worker_plan_ref_json_v1",
    "canonical_doc_runtime_orchestration_fallback_ref_json_v1",
    "canonical_doc_runtime_orchestration_recovery_ref_json_v1",
    "canonical_doc_runtime_orchestration_gate_json_v1",
    "canonical_doc_runtime_orchestration_boundary_set_json_v1",
    "sha256_doc_runtime_orchestration_plan_ref_v1",
    "sha256_doc_runtime_orchestration_worker_plan_ref_v1",
    "sha256_doc_runtime_orchestration_fallback_ref_v1",
    "sha256_doc_runtime_orchestration_recovery_ref_v1",
    "sha256_doc_runtime_orchestration_gate_v1",
    "sha256_doc_runtime_orchestration_boundary_set_v1",
}
_REQUIRED_FIXTURE_SYMBOLS = {
    "valid_doc_runtime_orchestration_plan_ref_fixture_v1",
    "valid_doc_runtime_orchestration_worker_plan_ref_fixture_v1",
    "valid_doc_runtime_orchestration_fallback_ref_fixture_v1",
    "valid_doc_runtime_orchestration_recovery_ref_fixture_v1",
    "valid_doc_runtime_orchestration_gate_fixture_v1",
    "valid_doc_runtime_orchestration_boundary_set_fixture_v1",
}
_ALLOWED_CONTRACT_IMPORTS = {"__future__", "hashlib", "json", "re", "collections.abc", "typing"}
_ALLOWED_FIXTURE_IMPORTS = {
    "__future__",
    "typing",
    "zephyr_core.contracts.v2.doc_runtime_orchestration_plan_contracts",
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
_STRATEGY_KINDS = {"fast", "hi_res", "ocr", "vlm", "hybrid", "fallback", "degradation"}
_WORKER_KINDS = {
    "fast_parser_worker_candidate",
    "hi_res_parser_worker_candidate",
    "ocr_worker_candidate",
    "vlm_worker_candidate",
    "hybrid_worker_candidate",
    "fallback_worker_candidate",
}
_STAGE_KINDS = {
    "route_handoff",
    "strategy_preflight",
    "worker_dispatch",
    "artifact_collection",
    "normalization_handoff",
    "failure_classification",
    "fallback_selection",
    "recovery_planning",
}
_FAILURE_KINDS = {
    "route_ineligible",
    "worker_unavailable",
    "dependency_unavailable",
    "model_unavailable",
    "gpu_unavailable",
    "provider_unavailable",
    "timeout_risk",
    "memory_risk",
    "long_document_risk",
    "partial_failure_risk",
    "output_validation_risk",
}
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
    "machine_evidence",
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
_COVERAGE_MARKERS = {
    "valid fixtures": "test_doc_runtime_orchestration_plan_valid_fixtures_validate",
    "duplicate refs": "test_doc_runtime_orchestration_plan_duplicate_refs_are_rejected",
    "missing refs": "test_doc_runtime_orchestration_plan_missing_refs_are_rejected",
    "false gates": "test_doc_runtime_orchestration_plan_false_only_gates_reject_true",
    "unsupported kinds": "test_doc_runtime_orchestration_plan_unsupported_literals_are_rejected",
    "positive decisions": (
        "test_doc_runtime_orchestration_plan_positive_readiness_decisions_are_rejected"
    ),
    "material payloads": "test_doc_runtime_orchestration_plan_material_payload_fields_are_rejected",
    "dependency/root/uv": "root_pyproject_snippet",
    "parsed output": "parsed_document_output",
    "markdown output": "markdown_output",
    "secrets": "api_key",
    "Machine Evidence": "machine_evidence",
    "canonical hash": (
        "test_doc_runtime_orchestration_plan_canonical_json_and_sha256_are_deterministic"
    ),
    "forbidden imports": "test_doc_runtime_orchestration_plan_test_imports_are_boundary_safe",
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
            "zephyr_core.contracts.v2.doc_runtime_orchestration_plan_contracts",
            "zephyr_core.contracts.v2.doc_runtime_orchestration_plan_fixtures",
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


def test_doc_runtime_orchestration_plan_qa_import_purity_and_symbols() -> None:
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


def test_doc_runtime_orchestration_plan_qa_public_exports_are_exact_once() -> None:
    exports = _exported_names()
    required = _REQUIRED_SYMBOLS | _REQUIRED_FIXTURE_SYMBOLS

    for name in required:
        assert exports.count(name) == 1, name
    assert len(exports) == len(set(exports))


def test_doc_runtime_orchestration_plan_qa_strategy_worker_stage_failure_coverage() -> None:
    assert _literal_string_set(_CONTRACT_PATH, "_STRATEGY_KINDS") >= _STRATEGY_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_WORKER_KINDS") >= _WORKER_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_STAGE_KINDS") >= _STAGE_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_FAILURE_KINDS") >= _FAILURE_KINDS

    fixture_text = _read_text(_FIXTURE_PATH)
    assert "long_document_risk" in _read_text(_CONTRACT_PATH)
    assert "partial_failure_risk" in fixture_text
    assert "route_capability_matrix_ref" in fixture_text
    assert "route_execution_payload" not in fixture_text


def test_doc_runtime_orchestration_plan_qa_false_gates_are_guarded() -> None:
    false_keys = _literal_string_set(_CONTRACT_PATH, "_FALSE_ONLY_KEYS")
    contract_text = _read_text(_CONTRACT_PATH)
    existing_tests = _read_text(_CONTRACT_TEST_PATH)

    assert false_keys >= _FALSE_GATE_FIELDS
    assert "prerequisite_satisfied" in contract_text
    assert "prerequisite_satisfied must be false" in contract_text
    assert "test_doc_runtime_orchestration_plan_false_only_gates_reject_true" in existing_tests
    for gate in _FALSE_GATE_FIELDS:
        assert gate in existing_tests


def test_doc_runtime_orchestration_plan_qa_material_fields_are_rejected_or_omitted() -> None:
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
            "machine_evidence",
            "payload",
            "body",
            "data",
            "request",
            "response",
        }
    ) <= material_keys
    assert {"payload", "body", "data", "request", "response"} <= raw_material_keys
    assert {"api_key", "token", "secret", "credential"} <= secret_keys
    assert "machine_evidence" in evidence_keys
    assert (
        "test_doc_runtime_orchestration_plan_material_payload_fields_are_rejected" in existing_tests
    )
    assert not (_MATERIAL_FIELDS & fixture_strings)
    assert not (_FORBIDDEN_VALUE_MARKERS & fixture_strings)


def test_doc_runtime_orchestration_plan_qa_no_runtime_or_worker_files_exist() -> None:
    for relative_path in _FORBIDDEN_RUNTIME_FILES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))


def test_doc_runtime_orchestration_plan_qa_root_lock_package_and_runtime_invariants_hold() -> None:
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
    runtime_imports = _import_modules(_RUNTIME_PATH)
    assert runtime_imports <= _ALLOWED_RUNTIME_IMPORTS
    assert not any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Call))
        for node in ast.walk(_runtime_tree())
    )
    for flag in _RUNTIME_FALSE_FLAGS:
        assert _runtime_constants()[flag] is False


def test_doc_runtime_orchestration_plan_qa_output_boundary_and_reports_are_consistent() -> None:
    doc = _read_text(_QA_DOC_PATH)
    report = _load_json(_QA_REPORT_PATH)
    plan_report = _load_json(_PLAN_REPORT_PATH)

    assert "PublicElementV1" in doc
    assert "elements.jsonl" in doc
    assert report["doc_runtime_orchestration_plan_boundary_audited"] is True
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert plan_report["public_element_canonical_output_preserved"] is True
    assert plan_report["parsed_document_output_added"] is False
    assert plan_report["markdown_output_added"] is False


def test_doc_runtime_orchestration_plan_qa_report_records_zero_findings() -> None:
    report = _load_json(_QA_REPORT_PATH)
    zero_keys = [
        "import_purity_findings",
        "public_export_findings",
        "planning_boundary_findings",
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

    assert report["phase"] == "P6K-DOC-RUNTIME-ORCHESTRATION-PLAN-QA1"
    assert report["baseline_sha"] == "11bd58bd1ae52bea413c9c4aac0a255084d6f709"
    assert report["ideal_kernel_route_health"] == "healthy"
    for key in zero_keys:
        assert report[key] == 0


def test_doc_runtime_orchestration_plan_qa_existing_plan_tests_cover_boundaries() -> None:
    test_text = _read_text(_CONTRACT_TEST_PATH)
    fixture_test_text = _read_text(_FIXTURE_TEST_PATH)
    combined = f"{test_text}\n{fixture_test_text}"

    for label, marker in _COVERAGE_MARKERS.items():
        assert marker in combined, label
    assert "route_handoff_is_ref_only" in combined
    assert "boundary_set_fixture_covers_worker_candidates" in combined
    assert "parsed_output_allowed" in combined
    assert "markdown_output_allowed" in combined
