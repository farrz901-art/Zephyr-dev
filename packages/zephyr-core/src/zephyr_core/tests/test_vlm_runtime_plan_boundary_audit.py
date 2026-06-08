from __future__ import annotations

import ast
import os
from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_runtime_plan_contracts import (
    validate_vlm_runtime_plan_boundary_set_v1,
)
from zephyr_core.contracts.v2.vlm_runtime_plan_fixtures import (
    valid_vlm_runtime_plan_boundary_set_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))

_CONTRACT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_runtime_plan_contracts.py"
_FIXTURE_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_runtime_plan_fixtures.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_runtime_plan_contracts.py"
)
_FIXTURE_TEST_PATH = "packages/zephyr-core/src/zephyr_core/tests/test_vlm_runtime_plan_fixtures.py"
_RUNTIME_PLAN1_DOC_PATH = "docs/p6k/P6K_VLM_RUNTIME_PLAN1_BOUNDARY.md"

_REQUIRED_SCAN_PATHS = (
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    _RUNTIME_PLAN1_DOC_PATH,
)
_CONTRACT_AND_FIXTURE_PATHS = (_CONTRACT_PATH, _FIXTURE_PATH)

_FORBIDDEN_IMPORTS = {
    "it_stream",
    "uns_stream",
    "zephyr_ingest",
    "requests",
    "httpx",
    "urllib",
    "socket",
    "aiohttp",
    "fastapi",
    "flask",
    "django",
    "starlette",
    "boto3",
    "botocore",
    "openai",
    "anthropic",
    "google.cloud",
    "azure",
    "kubernetes",
    "pydantic",
    "sqlalchemy",
    "redis",
    "celery",
    "cryptography",
    "keyring",
    "hvac",
    "vault",
    "chroma",
    "qdrant",
    "milvus",
    "faiss",
    "pinecone",
    "weaviate",
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "deepseek",
    "paddleocr",
    "github",
    "huggingface_hub",
    "subprocess",
    "multiprocessing",
    "threading",
    "pathlib.Path",
}

_IMPLEMENTATION_MARKERS = {
    "create_package",
    "install_dependency",
    "pip_install",
    "uv_add",
    "download_model",
    "download_weights",
    "clone_repo",
    "github_api",
    "huggingface_api",
    "run_vlm",
    "vlm_runtime",
    "vlm_worker",
    "worker_pool",
    "queue_runtime",
    "provider_client",
    "model_client",
    "call_provider",
    "live_provider_call",
    "red_team_runtime",
    "safety_eval_runtime",
    "model_evaluation",
    "eval_execution",
    "torch.",
    "paddle.",
    "transformers.pipeline",
    "requests.",
    "httpx.",
}

_MATERIAL_TYPED_DICT_FIELDS = {
    "payload",
    "data",
    "body",
    "request",
    "response",
    "package_source",
    "package_file",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "weights_path",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
    "provider_response",
    "backend_response",
    "model_output",
    "inference_result",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "test_case_body",
    "expected_output",
    "actual_output",
    "eval_result_body",
    "eval_log",
    "document_text",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "safety_conclusion",
    "license_conclusion",
    "approval_result",
    "runtime_readiness_result",
    "resolved_credential",
    "resolved_secret",
}
_FALSE_GATE_FIELDS = {
    "package_created",
    "dependency_added",
    "dependency_install_allowed",
    "model_asset_downloaded",
    "model_download_allowed",
    "gpu_runtime_enabled",
    "network_allowed_by_default",
    "runtime_ready",
    "package_creation_allowed",
    "gpu_runtime_allowed",
    "provider_call_allowed",
    "eval_execution_allowed",
}

_FORBIDDEN_FIXTURE_KEYS = _MATERIAL_TYPED_DICT_FIELDS | {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "github_api_response",
    "huggingface_api_response",
    "backend_request",
    "model_card_markdown",
    "readme_text",
    "policy_bypass_payload",
    "source_document_payload",
    "raw_document_payload",
    "prompt_payload",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "provider_payload",
    "runtime_payload",
    "package_payload",
    "dependency_payload",
    "asset_payload",
    "environment_payload",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
    "api_key=",
    "access_token=",
    "password=",
    "secret=",
    "bearer ",
    "authorization:",
    "packages/zephyr-vlm",
    "packages/zephyr-ocr",
    "package_source",
    "package_file",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "download_url",
    "clone_url",
    "weights_path",
    "local_path",
    "provider_response",
    "github_api_response",
    "huggingface_api_response",
    "red_team_prompt",
    "attack_prompt",
    "eval_result_body",
    "eval_log",
    "document_text",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
    "runtime_object",
    "launch_config",
    "runtime_config",
)

_REQUIRED_GUARD_TOKENS = (
    "_SECRET_KEY_MARKERS",
    "_RUNTIME_MATERIAL_KEYS",
    "_MACHINE_EVIDENCE_KEYS",
    "_UNKNOWN_RAW_MATERIAL_KEYS",
    "_PROHIBITED_POSITIVE_LITERAL_VALUES",
    "package_created must be false",
    "dependency_added must be false",
    "dependency_install_allowed must be false",
    "model_asset_downloaded must be false",
    "model_download_allowed must be false",
    "gpu_runtime_enabled must be false",
    "network_allowed_by_default must be false",
    "runtime_ready",
    "package_creation_allowed",
    "gpu_runtime_allowed",
    "provider_call_allowed",
    "eval_execution_allowed",
    "remote_api environment requires provider_gate_ref",
    "readiness gate runtime_plan_ref must exist in runtime_plans",
    "readiness gate package_plan_ref must exist in package_plans",
    "readiness gate dependency_plan_ref must exist in dependency_plans",
    "readiness gate model_asset_plan_ref must exist in model_asset_plans",
    "readiness gate environment_plan_ref must exist in environment_plans",
)

_POLICY_ALIGNMENT_TOKENS = (
    "Runtime planning does not create runtime readiness",
    "Runtime planning does not create package or dependency approval",
    "Future package creation remains separate",
    "Future dependency, GPU, and model download work remains separate",
    "no packages/zephyr-vlm",
    "no packages/zephyr-ocr",
    "no VLM runtime",
    "no worker implementation",
    "no dependency spec",
    "no model download",
    "no GPU runtime",
    "no provider API calls",
    "no red-team/eval execution",
)
_FIXTURE_ALIGNMENT_TOKENS = (
    "zephyr_vlm_future_package_ref",
    "model_framework_category",
    "model_card_ref",
    "local_cpu",
    "remote_api",
    "requires_runtime_review",
)

_EXISTING_TEST_COVERAGE_TOKENS = (
    "test_valid_vlm_runtime_plan_fixtures_validate",
    "test_package_plan_package_created_must_be_false",
    "test_dependency_plan_dependency_added_must_be_false",
    "test_dependency_plan_dependency_install_allowed_must_be_false",
    "test_model_asset_plan_model_asset_downloaded_must_be_false",
    "test_model_asset_plan_model_download_allowed_must_be_false",
    "test_environment_plan_gpu_runtime_enabled_must_be_false",
    "test_environment_plan_network_allowed_by_default_must_be_false",
    "test_remote_api_environment_requires_provider_gate_ref",
    "test_readiness_gate_false_fields_must_be_false",
    "runtime_ready",
    "package_creation_allowed",
    "dependency_install_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "provider_call_allowed",
    "eval_execution_allowed",
    "test_readiness_gate_rejects_decision_kind_that_implies_readiness_approval_or_execution",
    "test_runtime_plan_rejects_package_source_dependency_spec_and_lockfile_fields",
    "package_source",
    "package_file",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "test_runtime_plan_rejects_model_asset_payload_fields",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
    "test_runtime_plan_rejects_runtime_config_path_and_url_fields",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "weights_path",
    "launch_config",
    "runtime_object",
    "test_runtime_plan_rejects_provider_model_vlm_ocr_and_layout_outputs",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "test_runtime_plan_rejects_raw_prompt_eval_output_and_document_text",
    "red_team_prompt",
    "eval_result_body",
    "eval_log",
    "document_text",
    "test_metadata_rejects_secret_like_material",
    "test_metadata_rejects_embeddings_vectors_and_vector_db_call",
    "test_metadata_rejects_machine_evidence",
    "test_top_level_raw_material_fields_are_rejected",
    "test_sha256_helpers_are_deterministic",
    "test_boundary_set_rejects_empty_runtime_plans",
    "test_boundary_set_rejects_empty_readiness_gates",
    "test_boundary_set_rejects_duplicate_runtime_plan_ref",
    "test_boundary_set_rejects_duplicate_package_plan_ref",
    "test_boundary_set_rejects_duplicate_dependency_plan_ref",
    "test_boundary_set_rejects_duplicate_model_asset_plan_ref",
    "test_boundary_set_rejects_duplicate_environment_plan_ref",
    "test_boundary_set_rejects_duplicate_readiness_gate_ref",
    "test_boundary_set_rejects_readiness_gate_missing_refs",
    "test_boundary_set_rejects_package_created_true",
    "test_boundary_set_rejects_dependency_added_true",
    "test_boundary_set_rejects_model_asset_downloaded_true",
    "test_boundary_set_rejects_gpu_runtime_enabled_true",
    "test_boundary_set_rejects_readiness_gate_boolean_true",
)


def _repo_path(relative_path: str) -> str:
    return os.path.join(_REPO_ROOT, *relative_path.split("/"))


def _read_text(relative_path: str) -> str:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return handle.read()


def _parse(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _finding(path: str, detail: str) -> dict[str, str]:
    return {"path": path, "detail": detail}


def _import_names(tree: ast.Module) -> list[str]:
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            names.append(module)
            names.extend(f"{module}.{alias.name}" for alias in node.names if module)
    return names


def _is_forbidden_import(name: str, forbidden: str) -> bool:
    if forbidden == "pathlib.Path":
        return name == "pathlib.Path" or name == "pathlib"
    return name == forbidden or name.startswith(f"{forbidden}.")


def _callable_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _callable_name(node.value)
        return f"{base}.{node.attr}" if base else node.attr
    return ""


def _typed_dict_field_names(tree: ast.Module) -> dict[str, set[str]]:
    fields_by_class: dict[str, set[str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.ClassDef) or not (
            node.name.startswith("VlmRuntime") or node.name.startswith("VlmModelAsset")
        ):
            continue
        if not any(_callable_name(base).endswith("TypedDict") for base in node.bases):
            continue
        fields: set[str] = set()
        for statement in node.body:
            if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
                fields.add(statement.target.id)
        fields_by_class[node.name] = fields
    return fields_by_class


def _string_constants_from_assignment(tree: ast.Module, target_name: str) -> set[str]:
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(
            isinstance(target, ast.Name) and target.id == target_name for target in node.targets
        ):
            continue
        return {
            item.value
            for item in ast.walk(node.value)
            if isinstance(item, ast.Constant) and isinstance(item.value, str)
        }
    return set()


def _contains_forbidden_fixture_data(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if key_text in _FALSE_GATE_FIELDS:
                if item is not False:
                    return f"{key_text} must be false"
                continue
            if key_text in _FORBIDDEN_FIXTURE_KEYS:
                return key_text
            nested = _contains_forbidden_fixture_data(item)
            if nested is not None:
                return nested
        return None
    if isinstance(value, list):
        for item in cast("list[object]", value):
            nested = _contains_forbidden_fixture_data(item)
            if nested is not None:
                return nested
        return None
    if isinstance(value, str):
        lowered = value.lower()
        for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS:
            if marker in lowered:
                return marker
    return None


def _audit_import_purity() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for path in _CONTRACT_AND_FIXTURE_PATHS:
        imports = _import_names(_parse(path))
        for name in imports:
            for forbidden in _FORBIDDEN_IMPORTS:
                if _is_forbidden_import(name, forbidden):
                    findings.append(_finding(path, f"forbidden import: {name}"))
    return findings


def _audit_runtime_plan_markers() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for path in _CONTRACT_AND_FIXTURE_PATHS:
        tree = _parse(path)
        for node in ast.walk(tree):
            candidates: list[str] = []
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                candidates.append(node.name)
            elif isinstance(node, ast.Call):
                candidates.append(_callable_name(node.func))
            elif isinstance(node, ast.Attribute):
                candidates.append(_callable_name(node))
            for candidate in candidates:
                lowered = candidate.lower()
                for marker in _IMPLEMENTATION_MARKERS:
                    marker_lower = marker.lower()
                    if marker_lower.endswith("."):
                        if lowered.startswith(marker_lower):
                            findings.append(
                                _finding(
                                    path,
                                    f"runtime/package implementation marker: {candidate}",
                                )
                            )
                    elif lowered == marker_lower:
                        findings.append(
                            _finding(path, f"runtime/package implementation marker: {candidate}")
                        )
    return findings


def _audit_typed_dict_material_fields() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    fields_by_class = _typed_dict_field_names(_parse(_CONTRACT_PATH))
    for class_name, fields in fields_by_class.items():
        material_fields = sorted(fields & _MATERIAL_TYPED_DICT_FIELDS)
        for field in material_fields:
            findings.append(
                _finding(_CONTRACT_PATH, f"{class_name} defines material field {field}")
            )
    required_false_gates_by_class = {
        "VlmRuntimePackagePlanRefV1": {"package_created"},
        "VlmRuntimeDependencyPlanRefV1": {
            "dependency_added",
            "dependency_install_allowed",
        },
        "VlmModelAssetPlanRefV1": {"model_asset_downloaded", "model_download_allowed"},
        "VlmRuntimeEnvironmentPlanRefV1": {
            "gpu_runtime_enabled",
            "network_allowed_by_default",
        },
        "VlmRuntimeReadinessGateV1": {
            "runtime_ready",
            "package_creation_allowed",
            "dependency_install_allowed",
            "model_download_allowed",
            "gpu_runtime_allowed",
            "provider_call_allowed",
            "eval_execution_allowed",
        },
    }
    for class_name, required_fields in required_false_gates_by_class.items():
        fields = fields_by_class.get(class_name, set())
        for field in sorted(required_fields - fields):
            findings.append(_finding(_CONTRACT_PATH, f"{class_name} missing false gate {field}"))
    return findings


def _audit_false_gate_guards() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    text = _read_text(_CONTRACT_PATH)
    for token in _REQUIRED_GUARD_TOKENS:
        if token not in text:
            findings.append(_finding(_CONTRACT_PATH, f"missing guard token: {token}"))
    for assignment in (
        "_RUNTIME_PLAN_KINDS",
        "_PACKAGE_PLAN_KINDS",
        "_DEPENDENCY_PLAN_KINDS",
        "_MODEL_ASSET_PLAN_KINDS",
        "_ENVIRONMENT_PLAN_KINDS",
        "_READINESS_DECISION_KINDS",
    ):
        values = _string_constants_from_assignment(_parse(_CONTRACT_PATH), assignment)
        prohibited = sorted(
            value
            for value in values
            if value
            in {
                "ready",
                "approved",
                "enabled",
                "created",
                "downloaded",
                "installed",
                "executed",
                "passed",
                "safe",
                "production_ready",
            }
        )
        if prohibited:
            findings.append(
                _finding(
                    _CONTRACT_PATH,
                    f"{assignment} has positive readiness/approval literal: {prohibited}",
                )
            )
    return findings


def _audit_fixture_safety() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    fixture = valid_vlm_runtime_plan_boundary_set_fixture_v1()
    validate_vlm_runtime_plan_boundary_set_v1(fixture)
    forbidden = _contains_forbidden_fixture_data(fixture)
    if forbidden is not None:
        findings.append(
            _finding(_FIXTURE_PATH, f"fixture contains forbidden material: {forbidden}")
        )
    if not os.path.isdir(_repo_path("packages")):
        findings.append(_finding("packages", "packages directory missing"))
    for path in ("packages/zephyr-vlm", "packages/zephyr-ocr"):
        if os.path.exists(_repo_path(path)):
            findings.append(_finding(path, "forbidden package path exists"))
    if "zephyr_vlm_future_package_ref" not in _read_text(_FIXTURE_PATH):
        findings.append(_finding(_FIXTURE_PATH, "future package ref missing"))
    return findings


def _audit_policy_alignment() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    doc_text = _read_text(_RUNTIME_PLAN1_DOC_PATH)
    fixture_text = _read_text(_FIXTURE_PATH)
    for token in _POLICY_ALIGNMENT_TOKENS:
        if token not in doc_text:
            findings.append(_finding(_RUNTIME_PLAN1_DOC_PATH, f"missing policy token: {token}"))
    for token in _FIXTURE_ALIGNMENT_TOKENS:
        if token not in fixture_text:
            findings.append(_finding(_FIXTURE_PATH, f"missing fixture alignment token: {token}"))
    return findings


def _audit_existing_contract_test_coverage() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    text = _read_text(_CONTRACT_TEST_PATH)
    for token in _EXISTING_TEST_COVERAGE_TOKENS:
        if token not in text:
            findings.append(_finding(_CONTRACT_TEST_PATH, f"missing test coverage token: {token}"))
    return findings


def _audit_vlm_runtime_plan_boundary() -> dict[str, list[dict[str, str]]]:
    return {
        "import_purity_findings": _audit_import_purity(),
        "runtime_plan_marker_findings": _audit_runtime_plan_markers(),
        "public_typed_dict_material_field_findings": _audit_typed_dict_material_fields(),
        "false_gate_guard_findings": _audit_false_gate_guards(),
        "fixture_safety_findings": _audit_fixture_safety(),
        "policy_alignment_findings": _audit_policy_alignment(),
        "existing_contract_test_coverage_findings": _audit_existing_contract_test_coverage(),
    }


def test_vlm_runtime_plan_boundary_audit_has_no_p1_p2_findings() -> None:
    findings = _audit_vlm_runtime_plan_boundary()

    assert findings == {
        "import_purity_findings": [],
        "runtime_plan_marker_findings": [],
        "public_typed_dict_material_field_findings": [],
        "false_gate_guard_findings": [],
        "fixture_safety_findings": [],
        "policy_alignment_findings": [],
        "existing_contract_test_coverage_findings": [],
    }


def test_vlm_runtime_plan_contract_import_purity() -> None:
    assert _audit_import_purity() == []


def test_vlm_runtime_plan_typed_dicts_do_not_define_runtime_material_fields() -> None:
    assert _audit_typed_dict_material_fields() == []


def test_vlm_runtime_plan_contract_has_required_false_gates_and_guards() -> None:
    assert _audit_false_gate_guards() == []


def test_vlm_runtime_plan_fixtures_are_planning_refs_only() -> None:
    assert _audit_fixture_safety() == []


def test_vlm_runtime_plan_policy_alignment_keeps_refs_separate_from_readiness() -> None:
    assert _audit_policy_alignment() == []


def test_vlm_runtime_plan_existing_tests_cover_boundary_regressions() -> None:
    assert _audit_existing_contract_test_coverage() == []


def test_vlm_runtime_plan_boundary_audit_scans_required_files() -> None:
    missing = [path for path in _REQUIRED_SCAN_PATHS if not os.path.isfile(_repo_path(path))]

    assert missing == []
    assert set(_audit_vlm_runtime_plan_boundary()) == {
        "import_purity_findings",
        "runtime_plan_marker_findings",
        "public_typed_dict_material_field_findings",
        "false_gate_guard_findings",
        "fixture_safety_findings",
        "policy_alignment_findings",
        "existing_contract_test_coverage_findings",
    }
