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
    "packages/zephyr-core/src/zephyr_core/contracts/v2/plat_public_contract_plan_contracts.py"
)
_FIXTURE_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/plat_public_contract_plan_fixtures.py"
)
_EXPORT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_plat_public_contract_plan_fixtures.py"
)
_QA_DOC_PATH = "docs/p6k/P6K_PLAT_PUBLIC_CONTRACT_PLAN_QA1_BOUNDARY_AUDIT.md"
_QA_REPORT_PATH = "validation/p6k_plat_public_contract_plan_qa1_report.json"
_PLAN_DOC_PATH = "docs/p6k/P6K_PLAT_PUBLIC_CONTRACT_PLAN1_BOUNDARY.md"
_PLAN_REPORT_PATH = "validation/p6k_plat_public_contract_plan1_report.json"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_SYMBOLS = {
    "PLAT_PUBLIC_CONTRACT_PLAN_SCHEMA_VERSION",
    "PlatPublicContractSurfaceKindV1",
    "PlatPublicContractViewKindV1",
    "PlatPublicContractEntityKindV1",
    "PlatPublicContractStatusKindV1",
    "PlatPublicContractSyncKindV1",
    "PlatPublicContractReleaseGateKindV1",
    "PlatPublicContractDecisionKindV1",
    "PlatPublicContractReviewStatusV1",
    "PlatPublicContractPrerequisiteKindV1",
    "PlatPublicContractSurfaceRefV1",
    "PlatPublicContractJobViewRefV1",
    "PlatPublicContractArtifactViewRefV1",
    "PlatPublicContractIdentityViewRefV1",
    "PlatPublicContractStatusViewRefV1",
    "PlatPublicContractSyncPlanRefV1",
    "PlatPublicContractReleaseGateRefV1",
    "PlatPublicContractGateV1",
    "PlatPublicContractBoundarySetV1",
    "validate_plat_public_contract_surface_ref_v1",
    "validate_plat_public_contract_job_view_ref_v1",
    "validate_plat_public_contract_artifact_view_ref_v1",
    "validate_plat_public_contract_identity_view_ref_v1",
    "validate_plat_public_contract_status_view_ref_v1",
    "validate_plat_public_contract_sync_plan_ref_v1",
    "validate_plat_public_contract_release_gate_ref_v1",
    "validate_plat_public_contract_gate_v1",
    "validate_plat_public_contract_boundary_set_v1",
    "canonical_plat_public_contract_surface_ref_json_v1",
    "canonical_plat_public_contract_job_view_ref_json_v1",
    "canonical_plat_public_contract_artifact_view_ref_json_v1",
    "canonical_plat_public_contract_identity_view_ref_json_v1",
    "canonical_plat_public_contract_status_view_ref_json_v1",
    "canonical_plat_public_contract_sync_plan_ref_json_v1",
    "canonical_plat_public_contract_release_gate_ref_json_v1",
    "canonical_plat_public_contract_gate_json_v1",
    "canonical_plat_public_contract_boundary_set_json_v1",
    "sha256_plat_public_contract_surface_ref_v1",
    "sha256_plat_public_contract_job_view_ref_v1",
    "sha256_plat_public_contract_artifact_view_ref_v1",
    "sha256_plat_public_contract_identity_view_ref_v1",
    "sha256_plat_public_contract_status_view_ref_v1",
    "sha256_plat_public_contract_sync_plan_ref_v1",
    "sha256_plat_public_contract_release_gate_ref_v1",
    "sha256_plat_public_contract_gate_v1",
    "sha256_plat_public_contract_boundary_set_v1",
}
_REQUIRED_FIXTURE_SYMBOLS = {
    "valid_plat_public_contract_surface_ref_fixture_v1",
    "valid_plat_public_contract_job_view_ref_fixture_v1",
    "valid_plat_public_contract_artifact_view_ref_fixture_v1",
    "valid_plat_public_contract_identity_view_ref_fixture_v1",
    "valid_plat_public_contract_status_view_ref_fixture_v1",
    "valid_plat_public_contract_sync_plan_ref_fixture_v1",
    "valid_plat_public_contract_release_gate_ref_fixture_v1",
    "valid_plat_public_contract_gate_fixture_v1",
    "valid_plat_public_contract_boundary_set_fixture_v1",
}
_ALLOWED_CONTRACT_IMPORTS = {"__future__", "hashlib", "json", "re", "collections.abc", "typing"}
_ALLOWED_FIXTURE_IMPORTS = {
    "__future__",
    "typing",
    "zephyr_core.contracts.v2.plat_public_contract_plan_contracts",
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
    "huggingface_hub",
    "stripe",
}
_SURFACE_KINDS = {
    "public_contract",
    "public_job_view",
    "public_artifact_view",
    "route_capability_view",
    "doc_runtime_orchestration_view",
    "production_acceptance_view",
    "source_destination_identity_view",
    "pipeline_status_view",
    "job_status_view",
    "worker_status_view",
    "cache_status_view",
    "backpressure_status_view",
    "it_stream_structured_sync",
    "contract_versioning",
    "release_gate",
    "qa_ci_release_gate",
}
_VIEW_KINDS = {
    "read_only_public_view",
    "status_summary_view",
    "artifact_manifest_view",
    "identity_mapping_view",
    "matrix_reference_view",
    "structured_sync_view",
    "release_gate_view",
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
_MATERIAL_FIELDS = {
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
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_dataset_payload",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "latency_measurement",
    "memory_measurement",
    "gpu_measurement",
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
    "machine_evidence",
    "Machine Evidence",
    "payload",
    "body",
    "data",
    "request",
    "response",
}
_FORBIDDEN_VALUE_MARKERS = {
    "api_server_payload",
    "http_route_payload",
    "graphql_route_payload",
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
    "benchmark_execution_payload",
    "benchmark_dataset",
    "benchmark_scoring_output",
    "scoring_output",
    "measurement_output",
    "document_bytes",
    "page_image",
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
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "dependency_spec",
    "machine evidence",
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
    "valid fixtures": "test_plat_public_contract_plan_valid_fixtures_validate",
    "duplicate refs": "test_plat_public_contract_plan_duplicate_refs_are_rejected",
    "missing refs": "test_plat_public_contract_plan_missing_refs_are_rejected",
    "false gates": "test_plat_public_contract_plan_false_only_gates_reject_true",
    "unsupported kinds": "test_plat_public_contract_plan_unsupported_literals_are_rejected",
    "positive decisions": "test_plat_public_contract_plan_positive_readiness_decisions_rejected",
    "API/server payloads": "api_server_payload",
    "HTTP payloads": "http_route_payload",
    "GraphQL payloads": "graphql_route_payload",
    "Web/dashboard payloads": "dashboard_payload",
    "account payloads": "account_payload",
    "tenant payloads": "tenant_payload",
    "billing payloads": "billing_payload",
    "commercial payloads": "commercial_payload",
    "auth payloads": "auth_payload",
    "workflow runtime payloads": "workflow_runtime_payload",
    "worker runtime payloads": "worker_runtime_payload",
    "cache runtime payloads": "cache_runtime_payload",
    "backpressure runtime payloads": "backpressure_runtime_payload",
    "IT-stream runtime payloads": "it_stream_runtime_payload",
    "route runtime payloads": "route_execution_payload",
    "orchestration payloads": "orchestration_runtime_config",
    "benchmark payloads": "benchmark_execution_payload",
    "dataset payloads": "benchmark_dataset",
    "scoring": "scoring_output",
    "measurement": "measurement_output",
    "parsed output": "parsed_document_output",
    "markdown output": "markdown_output",
    "dependency/root/uv": "root_pyproject_snippet",
    "OCR/VLM/model/provider": "provider_response",
    "secrets": "api_key",
    "Machine Evidence": "Machine Evidence",
    "canonical hash": "test_plat_public_contract_plan_canonical_json_and_sha256_are_deterministic",
    "forbidden imports": (
        "test_plat_public_contract_plan_tests_do_not_import_runtime_or_external_dependencies"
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
        if isinstance(node, ast.Assign):
            names.update(target.id for target in node.targets if isinstance(target, ast.Name))
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.add(node.target.id)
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


def _imported_export_names() -> list[str]:
    names: list[str] = []
    for node in _tree(_EXPORT_PATH).body:
        if isinstance(node, ast.ImportFrom) and node.module in {
            "zephyr_core.contracts.v2.plat_public_contract_plan_contracts",
            "zephyr_core.contracts.v2.plat_public_contract_plan_fixtures",
        }:
            names.extend(alias.name for alias in node.names)
    return names


def _all_names() -> list[str]:
    for node in _tree(_EXPORT_PATH).body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "__all__":
                    assert isinstance(node.value, ast.List)
                    return [_literal_string_value(item) for item in node.value.elts]
    raise AssertionError("Missing __all__")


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
    for node in _tree(_RUNTIME_PATH).body:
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


def test_plat_public_contract_plan_qa_import_purity_and_symbols() -> None:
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


def test_plat_public_contract_plan_qa_public_exports_are_exact_once() -> None:
    imported_exports = _imported_export_names()
    all_exports = _all_names()
    required = _REQUIRED_SYMBOLS | _REQUIRED_FIXTURE_SYMBOLS

    for name in required:
        assert imported_exports.count(name) == 1, name
        assert all_exports.count(name) == 1, name
    assert len(imported_exports) == len(set(imported_exports))
    assert len(all_exports) == len(set(all_exports))
    assert "ProductionAcceptanceBoundarySetV1" in all_exports
    assert "RouteCapabilityBoundarySetV1" in all_exports


def test_plat_public_contract_plan_qa_planning_literal_coverage() -> None:
    assert _literal_string_set(_CONTRACT_PATH, "_SURFACE_KINDS") >= _SURFACE_KINDS
    assert _literal_string_set(_CONTRACT_PATH, "_VIEW_KINDS") >= _VIEW_KINDS
    assert "public_route_capability_matrix" in _literal_string_set(_CONTRACT_PATH, "_ENTITY_KINDS")
    assert "public_doc_orchestration_matrix" in _literal_string_set(_CONTRACT_PATH, "_ENTITY_KINDS")
    assert "public_production_acceptance_matrix" in _literal_string_set(
        _CONTRACT_PATH, "_ENTITY_KINDS"
    )
    assert "structured_sync_planning" in _literal_string_set(_CONTRACT_PATH, "_SYNC_KINDS")
    assert "qa_review_required" in _literal_string_set(_CONTRACT_PATH, "_RELEASE_GATE_KINDS")
    assert "ci_review_required" in _literal_string_set(_CONTRACT_PATH, "_RELEASE_GATE_KINDS")

    fixture_text = _read_text(_FIXTURE_PATH)
    assert "p6k_route_capability1_matrix_ref" in fixture_text
    assert "p6k_doc_runtime_orchestration1_matrix_ref" in fixture_text
    assert "p6k_production_acceptance1_matrix_ref" in fixture_text
    assert "plat_public_it_stream_structured_sync_plan_ref" in fixture_text


def test_plat_public_contract_plan_qa_false_gates_are_guarded() -> None:
    false_keys = _literal_string_set(_CONTRACT_PATH, "_FALSE_ONLY_KEYS")
    contract_text = _read_text(_CONTRACT_PATH)
    existing_tests = _read_text(_CONTRACT_TEST_PATH)

    assert false_keys >= _FALSE_GATE_FIELDS
    assert "prerequisite_satisfied" in contract_text
    assert "prerequisite_satisfied must be false" in contract_text
    assert "test_plat_public_contract_plan_false_only_gates_reject_true" in existing_tests
    for gate in _FALSE_GATE_FIELDS:
        assert gate in existing_tests


def test_plat_public_contract_plan_qa_material_fields_are_rejected_or_omitted() -> None:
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
    assert {"machine_evidence", "Machine Evidence"} <= evidence_keys
    for description, marker in _COVERAGE_MARKERS.items():
        assert marker in existing_tests, description
    for marker in _FORBIDDEN_VALUE_MARKERS:
        assert marker not in fixture_strings


def test_plat_public_contract_plan_qa_runtime_files_absent() -> None:
    for relative_path in _FORBIDDEN_RUNTIME_FILES:
        assert not os.path.exists(_repo_path(relative_path)), relative_path
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_plat_public_contract_plan_qa_root_package_dependency_invariants() -> None:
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


def test_plat_public_contract_plan_qa_vlm_runtime_remains_inert() -> None:
    runtime_tree = _tree(_RUNTIME_PATH)
    constants = _runtime_constants()

    assert _filtered_vlm_source_files() == _EXPECTED_VLM_SOURCE_FILES
    assert _import_modules(_RUNTIME_PATH) <= {"__future__", "typing"}
    assert not any(
        isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef, ast.Call))
        for node in ast.walk(runtime_tree)
    )
    for flag in _RUNTIME_FALSE_FLAGS:
        assert constants.get(flag) is False


def test_plat_public_contract_plan_qa_output_boundary_preserved() -> None:
    doc_text = _read_text(_QA_DOC_PATH)
    plan_doc_text = _read_text(_PLAN_DOC_PATH)
    report = _load_json(_QA_REPORT_PATH)
    plan_report = _load_json(_PLAN_REPORT_PATH)

    assert "PublicElementV1" in doc_text
    assert "elements.jsonl" in doc_text
    assert "PublicElementV1" in plan_doc_text
    assert "elements.jsonl" in plan_doc_text
    doc_text_lower = doc_text.lower()
    assert "no parsed document output" in doc_text_lower
    assert "markdown output" in doc_text_lower
    assert report["public_element_canonical_output_preserved"] is True
    assert report["parsed_document_output_added"] is False
    assert report["markdown_output_added"] is False
    assert plan_report["public_element_canonical_output_preserved"] is True


def test_plat_public_contract_plan_qa_report_records_zero_findings() -> None:
    report = _load_json(_QA_REPORT_PATH)
    assert report["phase"] == "P6K-PLAT-PUBLIC-CONTRACT-PLAN-QA1"
    assert report["baseline_sha"] == "f5b0879cbd7b5443451fb79ee7fbb081acdd9983"
    assert report["plat_public_contract_plan_boundary_audited"] is True
    assert report["public_contract_refs_only_verified"] is True
    assert report["public_job_view_refs_only_verified"] is True
    assert report["plat_public_gates_false_only_verified"] is True
    assert report["route_capability_matrix_view_ref_only_verified"] is True
    assert report["doc_runtime_orchestration_matrix_view_ref_only_verified"] is True
    assert report["production_acceptance_matrix_view_ref_only_verified"] is True
    finding_keys = [key for key in report if key.endswith("_findings")]
    assert finding_keys
    for key in finding_keys:
        assert report[key] == 0


def test_plat_public_contract_plan_qa_existing_plan_tests_cover_boundaries() -> None:
    contract_tests = _read_text(_CONTRACT_TEST_PATH)
    fixture_tests = _read_text(_FIXTURE_TEST_PATH)
    combined = contract_tests + fixture_tests

    for description, marker in _COVERAGE_MARKERS.items():
        assert marker in combined, description
    assert "path_and_url_refs_are_rejected" in combined
    assert "component_surface_refs_must_be_known" in combined
    assert "nested_material_metadata_is_rejected" in combined


def test_plat_public_contract_plan_qa_no_plat_or_commercial_runtime_markers() -> None:
    scanned_paths = [
        _CONTRACT_PATH,
        _FIXTURE_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _QA_REPORT_PATH,
    ]
    forbidden_phrases = {
        "stripe_runtime",
        "checkout_runtime",
        "billing runtime",
        "account web",
        "commercial runtime",
        "oauth client",
        "tenant model",
    }
    for path in scanned_paths:
        text = _read_text(path).lower()
        for phrase in forbidden_phrases:
            assert phrase not in text, (path, phrase)
