from __future__ import annotations

import ast
import importlib.util
import json
import os
import tomllib
from collections.abc import Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_CONTRACTS_MODULE = "zephyr_core.contracts.v2.vlm_package_runtime_skeleton_plan_contracts"
_FIXTURES_MODULE = "zephyr_core.contracts.v2.vlm_package_runtime_skeleton_plan_fixtures"
_CONTRACT_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "vlm_package_runtime_skeleton_plan_contracts.py"
)
_FIXTURE_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "vlm_package_runtime_skeleton_plan_fixtures.py"
)
_V2_INIT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_runtime_skeleton_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_runtime_skeleton_plan_fixtures.py"
)
_IMPORT_EXPOSURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_boundary.py"
)
_RUNTIME_SKELETON_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_REQUIRED_FILES = (
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _V2_INIT_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    "docs/p6k/P6K_VLM_PACKAGE_RUNTIME_SKELETON_PLAN1_BOUNDARY.md",
    "validation/p6k_vlm_package_runtime_skeleton_plan1_report.json",
    "pyproject.toml",
    "uv.lock",
    "packages/zephyr-vlm/README.md",
    "packages/zephyr-vlm/pyproject.toml",
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    _RUNTIME_SKELETON_PATH,
)
_QA_FILES = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_vlm_package_runtime_skeleton_plan_boundary_audit.py",
    "docs/p6k/P6K_VLM_PACKAGE_RUNTIME_SKELETON_PLAN_QA1_BOUNDARY_AUDIT.md",
    "validation/p6k_vlm_package_runtime_skeleton_plan_qa1_report.json",
)
_CONTRACT_ALLOWED_IMPORTS = {
    "__future__",
    "hashlib",
    "json",
    "re",
    "collections.abc",
    "typing",
}
_FIXTURE_ALLOWED_IMPORTS = {"__future__", _CONTRACTS_MODULE}
_FORBIDDEN_IMPORT_MODULES = {
    "zephyr_vlm",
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
    "pathlib",
}
_REQUIRED_CONTRACT_MARKERS = {
    "VLM_PACKAGE_RUNTIME_SKELETON_PLAN_CONTRACT_SCHEMA_VERSION",
    "VlmPackageRuntimeSkeletonModuleKindV1",
    "VlmPackageRuntimeSkeletonSurfaceKindV1",
    "VlmPackageRuntimeSkeletonDecisionKindV1",
    "VlmPackageRuntimeSkeletonReviewStatusV1",
    "VlmPackageRuntimeSkeletonPrerequisiteKindV1",
    "VlmPackageRuntimeSkeletonPlanRefV1",
    "VlmPackageRuntimeSkeletonPrerequisiteRefV1",
    "VlmPackageRuntimeSkeletonGateV1",
    "VlmPackageRuntimeSkeletonBoundarySetV1",
    "validate_vlm_package_runtime_skeleton_plan_ref_v1",
    "validate_vlm_package_runtime_skeleton_prerequisite_ref_v1",
    "validate_vlm_package_runtime_skeleton_gate_v1",
    "validate_vlm_package_runtime_skeleton_boundary_set_v1",
    "canonical_vlm_package_runtime_skeleton_plan_ref_json_v1",
    "canonical_vlm_package_runtime_skeleton_prerequisite_ref_json_v1",
    "canonical_vlm_package_runtime_skeleton_gate_json_v1",
    "canonical_vlm_package_runtime_skeleton_boundary_set_json_v1",
    "sha256_vlm_package_runtime_skeleton_plan_ref_v1",
    "sha256_vlm_package_runtime_skeleton_prerequisite_ref_v1",
    "sha256_vlm_package_runtime_skeleton_gate_v1",
    "sha256_vlm_package_runtime_skeleton_boundary_set_v1",
}
_CONTRACT_EXPORTS = {
    "VLM_PACKAGE_RUNTIME_SKELETON_PLAN_CONTRACT_SCHEMA_VERSION",
    "VlmPackageRuntimeSkeletonModuleKindV1",
    "VlmPackageRuntimeSkeletonSurfaceKindV1",
    "VlmPackageRuntimeSkeletonDecisionKindV1",
    "VlmPackageRuntimeSkeletonReviewStatusV1",
    "VlmPackageRuntimeSkeletonPrerequisiteKindV1",
    "VlmPackageRuntimeSkeletonPlanRefV1",
    "VlmPackageRuntimeSkeletonPrerequisiteRefV1",
    "VlmPackageRuntimeSkeletonGateV1",
    "VlmPackageRuntimeSkeletonBoundarySetV1",
    "validate_vlm_package_runtime_skeleton_plan_ref_v1",
    "validate_vlm_package_runtime_skeleton_prerequisite_ref_v1",
    "validate_vlm_package_runtime_skeleton_gate_v1",
    "validate_vlm_package_runtime_skeleton_boundary_set_v1",
    "canonical_vlm_package_runtime_skeleton_plan_ref_json_v1",
    "canonical_vlm_package_runtime_skeleton_prerequisite_ref_json_v1",
    "canonical_vlm_package_runtime_skeleton_gate_json_v1",
    "canonical_vlm_package_runtime_skeleton_boundary_set_json_v1",
    "sha256_vlm_package_runtime_skeleton_plan_ref_v1",
    "sha256_vlm_package_runtime_skeleton_prerequisite_ref_v1",
    "sha256_vlm_package_runtime_skeleton_gate_v1",
    "sha256_vlm_package_runtime_skeleton_boundary_set_v1",
}
_FIXTURE_EXPORTS = {
    "valid_vlm_package_runtime_skeleton_plan_ref_fixture_v1",
    "valid_vlm_package_runtime_skeleton_prerequisite_ref_fixture_v1",
    "valid_vlm_package_runtime_skeleton_gate_fixture_v1",
    "valid_vlm_package_runtime_skeleton_boundary_set_fixture_v1",
}
_MATERIAL_FIELDS = {
    "runtime_body",
    "runtime_api_body",
    "worker_body",
    "worker_api_body",
    "provider_adapter_body",
    "model_body",
    "model_api_body",
    "gpu_body",
    "gpu_api_body",
    "module_source",
    "package_source",
    "import_statement",
    "runtime_import",
    "dependency_spec",
    "dependency_group_payload",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "resolved_credential",
    "resolved_secret",
    "approval_result",
    "runtime_readiness_result",
}
_FALSE_GATE_FIELDS = {
    "runtime_module_created",
    "runtime_api_allowed",
    "runtime_behavior_allowed",
    "worker_module_allowed",
    "provider_adapter_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "prerequisite_satisfied",
    "runtime_skeleton_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
}
_FORBIDDEN_FIXTURE_KEYS = _MATERIAL_FIELDS | {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "payload",
    "data",
    "body",
    "request",
    "response",
    "model",
    "weights",
    "endpoint",
    "provider_payload",
    "runtime_payload",
    "package_payload",
    "dependency_payload",
    "runtime_skeleton_payload",
    "worker_payload",
    "model_payload",
    "gpu_payload",
}
_FORBIDDEN_VALUE_MARKERS = (
    "http://",
    "https://",
    "api_key=",
    "access_token=",
    "password=",
    "secret=",
    "bearer ",
    "authorization:",
    "runtime_body",
    "runtime_api_body",
    "worker_body",
    "worker_api_body",
    "provider_adapter_body",
    "model_body",
    "model_api_body",
    "gpu_body",
    "gpu_api_body",
    "module_source",
    "package_source",
    "import_statement",
    "runtime_import",
    "dependency_spec",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
    "vector_db",
    "gpu_runtime",
    "runtime_object",
)
_RUNTIME_FILES = {
    "packages/zephyr-vlm/src/zephyr_vlm/worker.py",
    "packages/zephyr-vlm/src/zephyr_vlm/provider.py",
    "packages/zephyr-vlm/src/zephyr_vlm/adapter.py",
    "packages/zephyr-vlm/src/zephyr_vlm/model.py",
    "packages/zephyr-vlm/src/zephyr_vlm/gpu.py",
    "packages/zephyr-vlm/src/zephyr_vlm/cli.py",
    "packages/zephyr-vlm/src/zephyr_vlm/config.py",
    "packages/zephyr-vlm/src/zephyr_vlm/assets.py",
    "packages/zephyr-vlm/src/zephyr_vlm/eval.py",
    "packages/zephyr-vlm/src/zephyr_vlm/redteam.py",
}
_DRIFT_MARKERS = {
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama_cpp",
    "llama-cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "deepseek",
    "paddleocr",
    "openai",
    "anthropic",
    "google-cloud",
    "requests",
    "httpx",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "provider_response",
    "vlm_output",
    "runtime_config",
    "launch_config",
    "api_key",
    "access_token",
    "secret",
}
_MODEL_GPU_TRUE_MARKERS = {
    "model_connection_added=true",
    "model_connection_allowed=true",
    "model_weights_downloaded=true",
    "model_download_allowed=true",
    "gpu_runtime_enabled=true",
    "gpu_runtime_allowed=true",
}
_PLAT_SHELL_MARKERS = {
    "account",
    "tenant",
    "billing",
    "invoice",
    "subscription",
    "pricing",
    "checkout",
    "stripe",
    "web_app",
    "frontend",
    "login",
    "auth_provider",
    "oauth",
    "commercial_logic",
    "sales",
}
_EXISTING_TEST_MARKERS = {
    "test_valid_vlm_package_runtime_skeleton_plan_fixtures_validate",
    "test_runtime_skeleton_plan_false_fields_must_be_false",
    "test_runtime_skeleton_gate_false_fields_must_be_false",
    "test_runtime_skeleton_gate_rejects_decision_kind_that_implies_positive_state",
    "test_runtime_and_worker_bodies_are_rejected",
    "test_provider_model_and_gpu_bodies_are_rejected",
    "test_module_and_package_source_payloads_are_rejected",
    "test_import_statements_and_runtime_import_payloads_are_rejected",
    "test_dependency_specs_and_dependency_group_payloads_are_rejected",
    "test_root_pyproject_uv_lock_and_tool_uv_sources_payloads_are_rejected",
    "test_provider_model_vlm_ocr_and_layout_outputs_are_rejected",
    "test_eval_prompt_and_document_text_payloads_are_rejected",
    "test_metadata_rejects_machine_evidence",
    "test_boundary_set_rejects_duplicate_refs",
    "test_boundary_set_rejects_gate_missing_runtime_skeleton_plan_ref",
    "test_boundary_set_rejects_gate_missing_prerequisite_refs",
    "test_boundary_set_rejects_prerequisite_missing_runtime_skeleton_plan_ref",
    "test_sha256_helpers_are_deterministic",
    "test_runtime_skeleton_plan_tests_do_not_import_runtime_or_provider_packages",
}


def _repo_root() -> str:
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))


def _repo_path(relative_path: str) -> str:
    return os.path.join(_repo_root(), *relative_path.split("/"))


def _read_text(relative_path: str) -> str:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return handle.read()


def _read_json(relative_path: str) -> dict[str, object]:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return cast("dict[str, object]", json.load(handle))


def _read_toml(relative_path: str) -> dict[str, object]:
    with open(_repo_path(relative_path), "rb") as handle:
        return cast("dict[str, object]", tomllib.load(handle))


def _parse(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _module_matches(imported: str, module_name: str) -> bool:
    return imported == module_name or imported.startswith(f"{module_name}.")


def _imported_modules(relative_path: str) -> list[str]:
    modules: list[str] = []
    for node in ast.walk(_parse(relative_path)):
        if isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            modules.append(node.module or "")
    return modules


def _literal_all(relative_path: str) -> list[str]:
    for node in _parse(relative_path).body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "__all__":
                    value = ast.literal_eval(node.value)
                    if isinstance(value, list):
                        items = cast("list[object]", value)
                        if all(isinstance(item, str) for item in items):
                            return cast("list[str]", items)
    return []


def _public_import_map(relative_path: str) -> dict[str, list[str]]:
    imports: dict[str, list[str]] = {}
    for node in _parse(relative_path).body:
        if isinstance(node, ast.ImportFrom) and node.module is not None:
            for alias in node.names:
                public_name = alias.asname or alias.name
                imports.setdefault(public_name, []).append(node.module)
    return imports


def _python_file_has_actual_zephyr_vlm_import(relative_path: str) -> bool:
    for node in ast.walk(_parse(relative_path)):
        if isinstance(node, ast.Import):
            if any(alias.name == "zephyr_vlm" for alias in node.names):
                return True
        elif isinstance(node, ast.ImportFrom):
            if node.module == "zephyr_vlm":
                return True
        elif isinstance(node, ast.Call):
            if (
                isinstance(node.func, ast.Name)
                and node.func.id == "__import__"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and node.args[0].value == "zephyr_vlm"
            ):
                return True
            if (
                isinstance(node.func, ast.Attribute)
                and node.func.attr == "import_module"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and node.args[0].value == "zephyr_vlm"
            ):
                return True
    return False


def _typed_dict_fields(relative_path: str) -> dict[str, set[str]]:
    fields: dict[str, set[str]] = {}
    for node in _parse(relative_path).body:
        if not isinstance(node, ast.ClassDef) or not node.name.startswith("Vlm"):
            continue
        if not any(isinstance(base, ast.Name) and base.id == "TypedDict" for base in node.bases):
            continue
        class_fields: set[str] = set()
        for statement in node.body:
            if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
                class_fields.add(statement.target.id)
        fields[node.name] = class_fields
    return fields


def _fixture_ast_contains_forbidden_data(value: ast.AST) -> bool:
    if isinstance(value, ast.Dict):
        for key, item in zip(value.keys, value.values, strict=True):
            if key is None:
                return True
            if isinstance(key, ast.Constant) and isinstance(key.value, str):
                key_text = key.value
                if key_text in _FALSE_GATE_FIELDS:
                    if not (isinstance(item, ast.Constant) and item.value is False):
                        return True
                    continue
                if key_text in _FORBIDDEN_FIXTURE_KEYS:
                    return True
            if _fixture_ast_contains_forbidden_data(item):
                return True
        return False
    if isinstance(value, ast.List | ast.Tuple | ast.Set):
        return any(_fixture_ast_contains_forbidden_data(item) for item in value.elts)
    if isinstance(value, ast.Constant) and isinstance(value.value, str):
        lowered = value.value.lower()
        return any(marker in lowered for marker in _FORBIDDEN_VALUE_MARKERS)
    return False


def _fixture_return_dicts(relative_path: str) -> list[ast.Dict]:
    payloads: list[ast.Dict] = []
    for node in ast.walk(_parse(relative_path)):
        if isinstance(node, ast.Return) and isinstance(node.value, ast.Dict):
            payloads.append(node.value)
    return payloads


def _is_generated_package_metadata_path(relative_path: str) -> bool:
    return any(part.endswith(".egg-info") for part in relative_path.replace("\\", "/").split("/"))


def _filtered_zephyr_vlm_source_files() -> list[str]:
    src_root = _repo_path("packages/zephyr-vlm/src")
    files: list[str] = []
    for root, dirs, filenames in os.walk(src_root):
        dirs[:] = [
            dirname
            for dirname in dirs
            if not dirname.endswith(".egg-info") and dirname != "__pycache__"
        ]
        for filename in filenames:
            relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                "\\", "/"
            )
            if not _is_generated_package_metadata_path(relative_path):
                files.append(relative_path)
    return sorted(files)


def _zephyr_vlm_lock_entry() -> Mapping[str, object]:
    lock = _read_toml("uv.lock")
    packages = cast("list[Mapping[str, object]]", lock.get("package", []))
    entries = [package for package in packages if package.get("name") == "zephyr-vlm"]
    assert len(entries) == 1
    return entries[0]


def _scrub_negative_text(text: str) -> str:
    scrubbed = text.lower()
    allowed = {
        "no plat shell/account/web/billing/commercial logic",
        "plat_shell_logic_added",
        "account_web_billing_commercial_logic_added",
        "commercial_logic_added",
        "plat shell/commercial absence",
        "plat_shell_commercial_logic_findings",
        "account/web/billing/commercial",
        "no account system",
        "no web app implementation",
        "no billing",
        "no commercial logic",
    }
    allowed.update(_PLAT_SHELL_MARKERS)
    for fragment in sorted(allowed, key=len, reverse=True):
        scrubbed = scrubbed.replace(fragment, "")
    return scrubbed


def _scrub_model_gpu_allowed_text(text: str) -> str:
    scrubbed = text.lower()
    allowed = {
        "_model_gpu_true_markers",
        "model_download_gpu_runtime_findings",
        "model_connection_download_and_gpu_runtime_remain_deferred",
        "model/download/gpu absence",
        "does not connect models",
        "download weights",
        "enable gpu runtime",
        "future model/download/gpu work",
    }
    allowed.update(_MODEL_GPU_TRUE_MARKERS)
    for fragment in sorted(allowed, key=len, reverse=True):
        scrubbed = scrubbed.replace(fragment, "")
    return scrubbed


def _import_purity_findings() -> list[str]:
    findings: list[str] = []
    target_files = {
        _CONTRACT_PATH: _CONTRACT_ALLOWED_IMPORTS,
        _FIXTURE_PATH: _FIXTURE_ALLOWED_IMPORTS,
    }
    for path, allowed in target_files.items():
        for module in _imported_modules(path):
            if module not in allowed:
                findings.append(f"{path} imports unexpected module {module}")
            for forbidden in _FORBIDDEN_IMPORT_MODULES:
                if _module_matches(module, forbidden):
                    findings.append(f"{path} imports forbidden module {module}")
    return findings


def _runtime_skeleton_marker_findings() -> list[str]:
    contract_text = _read_text(_CONTRACT_PATH)
    return [
        f"missing runtime skeleton contract marker {marker}"
        for marker in sorted(_REQUIRED_CONTRACT_MARKERS)
        if marker not in contract_text
    ]


def _public_export_findings() -> list[str]:
    imports = _public_import_map(_V2_INIT_PATH)
    all_names = _literal_all(_V2_INIT_PATH)
    findings: list[str] = []
    for name in sorted(_CONTRACT_EXPORTS):
        modules = imports.get(name, [])
        if _CONTRACTS_MODULE not in modules:
            findings.append(f"{name} is not exported from runtime skeleton contracts")
        if len(set(modules)) > 1:
            findings.append(f"{name} is imported from multiple modules: {sorted(set(modules))}")
        if all_names.count(name) != 1:
            findings.append(f"{name} must appear exactly once in __all__")
    for name in sorted(_FIXTURE_EXPORTS):
        modules = imports.get(name, [])
        if _FIXTURES_MODULE not in modules:
            findings.append(f"{name} is not exported from runtime skeleton fixtures")
        if len(set(modules)) > 1:
            findings.append(f"{name} is imported from multiple modules: {sorted(set(modules))}")
        if all_names.count(name) != 1:
            findings.append(f"{name} must appear exactly once in __all__")
    for stable_export in (
        "VLM_PACKAGE_API_SURFACE_PLAN_CONTRACT_SCHEMA_VERSION",
        "VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_CONTRACT_SCHEMA_VERSION",
        "VLM_PACKAGE_REGISTRATION_PLAN_CONTRACT_SCHEMA_VERSION",
    ):
        if all_names.count(stable_export) != 1:
            findings.append(f"existing unrelated export missing or duplicated: {stable_export}")
    for module in (_CONTRACTS_MODULE, _FIXTURES_MODULE):
        if importlib.util.find_spec(module) is None:
            findings.append(f"direct module import spec is unavailable for {module}")
    return findings


def _public_typed_dict_material_field_findings() -> list[str]:
    findings: list[str] = []
    for class_name, fields in sorted(_typed_dict_fields(_CONTRACT_PATH).items()):
        material_fields = sorted(fields & _MATERIAL_FIELDS)
        if material_fields:
            findings.append(f"{class_name} exposes material fields: {material_fields}")
    return findings


def _false_gate_guard_findings() -> list[str]:
    contract_text = _read_text(_CONTRACT_PATH)
    contract_test_text = _read_text(_CONTRACT_TEST_PATH)
    findings: list[str] = []
    for field in sorted(_FALSE_GATE_FIELDS):
        if field not in contract_text:
            findings.append(f"{field} is missing from runtime skeleton contracts")
        if field not in contract_test_text:
            findings.append(f"{field} is missing from true-rejection tests")
    if "test_boundary_set_rejects_any_false_gated_field_true" not in contract_test_text:
        findings.append("boundary set false-gate true rejection test is missing")
    return findings


def _fixture_safety_findings() -> list[str]:
    findings: list[str] = []
    if _python_file_has_actual_zephyr_vlm_import(_FIXTURE_PATH):
        findings.append("runtime skeleton fixture file imports zephyr_vlm")
    for payload in _fixture_return_dicts(_FIXTURE_PATH):
        if _fixture_ast_contains_forbidden_data(payload):
            findings.append(
                "fixture payload contains runtime, model, dependency, secret, or evidence data"
            )
    return findings


def _actual_runtime_skeleton_findings() -> list[str]:
    findings: list[str] = []
    findings.extend(_runtime_skeleton_inertness_findings())
    for runtime_path in sorted(_RUNTIME_FILES):
        if os.path.exists(_repo_path(runtime_path)):
            findings.append(f"runtime skeleton file exists: {runtime_path}")
    for path in (
        "packages/zephyr-vlm/README.md",
        "packages/zephyr-vlm/pyproject.toml",
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    ):
        text = _scrub_accepted_metadata_constant_text(_read_text(path).lower())
        for marker in sorted(_MATERIAL_FIELDS):
            if marker in text:
                findings.append(f"{path} contains runtime material marker {marker}")
    report = _read_json("validation/p6k_vlm_package_runtime_skeleton_plan1_report.json")
    for key in (
        "actual_runtime_module_added",
        "runtime_module_created",
        "runtime_api_allowed",
        "runtime_behavior_allowed",
        "worker_module_allowed",
        "provider_adapter_allowed",
        "model_connection_allowed",
        "model_download_allowed",
        "gpu_runtime_allowed",
    ):
        if report.get(key) is not False:
            findings.append(f"runtime skeleton plan report does not keep {key}=false")
    return findings


def _runtime_skeleton_inertness_findings() -> list[str]:
    findings: list[str] = []
    if not os.path.exists(_repo_path(_RUNTIME_SKELETON_PATH)):
        return ["runtime.py skeleton is missing"]
    tree = _parse(_RUNTIME_SKELETON_PATH)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append("runtime.py defines executable runtime symbol")
        if isinstance(node, ast.Import):
            findings.append("runtime.py has forbidden import")
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            if node.module != "typing" or [alias.name for alias in node.names] != ["Final"]:
                findings.append("runtime.py has non-Final import")
    return findings


def _scrub_accepted_metadata_constant_text(text: str) -> str:
    for constant_name in (
        "runtime_available",
        "worker_available",
        "provider_adapter_available",
        "dependencies_declared",
        "model_download_available",
        "gpu_runtime_available",
    ):
        text = text.replace(constant_name, "")
    return text


def _zephyr_vlm_import_drift_findings() -> list[str]:
    findings: list[str] = []
    scan_roots = (
        "packages/zephyr-core/src/zephyr_core",
        "packages/it-stream",
        "packages/uns-stream",
        "packages/zephyr-ingest",
        "tools",
    )
    for scan_root in scan_roots:
        full_root = _repo_path(scan_root)
        if not os.path.exists(full_root):
            continue
        for root, dirs, filenames in os.walk(full_root):
            dirs[:] = [
                dirname
                for dirname in dirs
                if dirname not in {"__pycache__", ".pytest_tmp_artifacts"}
                and not dirname.startswith(".")
            ]
            for filename in filenames:
                if not filename.endswith(".py"):
                    continue
                relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                    "\\", "/"
                )
                if not _python_file_has_actual_zephyr_vlm_import(relative_path):
                    continue
                if relative_path != _IMPORT_EXPOSURE_TEST_PATH:
                    findings.append(f"unexpected executable zephyr_vlm import in {relative_path}")
    return sorted(set(findings))


def _root_lock_skeleton_mutation_findings() -> list[str]:
    root_pyproject = _read_toml("pyproject.toml")
    project = cast("Mapping[str, object]", root_pyproject.get("project", {}))
    dependency_groups = cast("Mapping[str, object]", root_pyproject.get("dependency-groups", {}))
    tool = cast("Mapping[str, object]", root_pyproject.get("tool", {}))
    uv_tool = cast("Mapping[str, object]", tool.get("uv", {}))
    sources = cast("Mapping[str, object]", uv_tool.get("sources", {}))
    vlm_project = cast(
        "Mapping[str, object]",
        _read_toml("packages/zephyr-vlm/pyproject.toml").get("project", {}),
    )
    lock_entry = _zephyr_vlm_lock_entry()
    source = cast("Mapping[str, object]", lock_entry.get("source", {}))
    findings: list[str] = []
    if "zephyr-vlm" in cast("list[object]", project.get("dependencies", [])):
        findings.append("zephyr-vlm is present in root project dependencies")
    if "zephyr-vlm" not in cast("list[object]", dependency_groups.get("dev", [])):
        findings.append("zephyr-vlm is missing from root dev dependency group")
    source_mapping = sources.get("zephyr-vlm")
    if not isinstance(source_mapping, Mapping):
        findings.append("zephyr-vlm workspace source mapping is missing")
    elif cast("Mapping[str, object]", source_mapping).get("workspace") is not True:
        findings.append("zephyr-vlm workspace source mapping is not workspace=true")
    if vlm_project.get("dependencies") != []:
        findings.append("zephyr-vlm package dependencies are not empty")
    for forbidden_key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        if forbidden_key in vlm_project:
            findings.append(f"zephyr-vlm package declares {forbidden_key}")
    if source.get("editable") != "packages/zephyr-vlm":
        findings.append("uv.lock zephyr-vlm source is not editable packages/zephyr-vlm")
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        if edge_key in lock_entry:
            findings.append(f"zephyr-vlm lock entry has dependency edge {edge_key}")
    if _filtered_zephyr_vlm_source_files() != [
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        _RUNTIME_SKELETON_PATH,
    ]:
        findings.append("zephyr-vlm filtered source files are not inert skeleton files only")
    if os.path.exists(_repo_path("packages/zephyr-vlm/tests")):
        findings.append("packages/zephyr-vlm/tests exists")
    if os.path.exists(_repo_path("packages/zephyr-ocr")):
        findings.append("packages/zephyr-ocr exists")
    return findings


def _dependency_runtime_provider_model_gpu_findings() -> list[str]:
    findings: list[str] = []
    text = (
        _read_text("packages/zephyr-vlm/README.md")
        + "\n"
        + _read_text("packages/zephyr-vlm/pyproject.toml")
        + "\n"
        + _read_text("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
        + "\n"
        + str(_zephyr_vlm_lock_entry())
    ).lower()
    text = text.replace("model_download_available", "").replace("gpu_runtime_available", "")
    for marker in sorted(_DRIFT_MARKERS):
        if marker in text:
            findings.append(f"dependency/runtime/provider/model/GPU marker present: {marker}")
    return findings


def _model_download_gpu_runtime_findings() -> list[str]:
    findings: list[str] = []
    report = _read_json("validation/p6k_vlm_package_runtime_skeleton_plan1_report.json")
    for key in (
        "model_connection_added",
        "model_connection_allowed",
        "model_weights_downloaded",
        "model_download_allowed",
        "gpu_runtime_enabled",
        "gpu_runtime_allowed",
    ):
        if report.get(key) is not False:
            findings.append(f"runtime skeleton plan report does not keep {key}=false")
    scan_text = (
        _read_text("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
        + "\n"
        + _read_text("packages/zephyr-vlm/pyproject.toml")
        + "\n"
        + str(_zephyr_vlm_lock_entry())
        + "\n"
        + _scrub_model_gpu_allowed_text(
            _read_text("docs/p6k/P6K_VLM_PACKAGE_RUNTIME_SKELETON_PLAN1_BOUNDARY.md")
        )
    ).lower()
    scan_text = scan_text.replace("model_download_available", "").replace(
        "gpu_runtime_available", ""
    )
    for marker in sorted(
        _MODEL_GPU_TRUE_MARKERS
        | {
            "download_url",
            "model_weights",
            "cuda",
            "gpu_runtime",
            "torch",
            "transformers",
            "vllm",
            "deepseek",
        }
    ):
        if marker in scan_text:
            findings.append(f"model/download/GPU marker present: {marker}")
    return findings


def _plat_shell_commercial_logic_findings() -> list[str]:
    findings: list[str] = []
    for path in (
        "docs/p6k/P6K_VLM_PACKAGE_RUNTIME_SKELETON_PLAN1_BOUNDARY.md",
        "validation/p6k_vlm_package_runtime_skeleton_plan1_report.json",
        *_QA_FILES,
    ):
        if not os.path.exists(_repo_path(path)):
            continue
        scrubbed = _scrub_negative_text(_read_text(path))
        for marker in sorted(_PLAT_SHELL_MARKERS):
            if marker in scrubbed:
                findings.append(f"{path} contains PLAT shell/commercial marker {marker}")
    return findings


def _egg_info_commit_findings() -> list[str]:
    findings: list[str] = []
    for root, dirs, filenames in os.walk(_repo_path("packages/zephyr-vlm/src")):
        dirs[:] = [dirname for dirname in dirs if dirname != "__pycache__"]
        for filename in filenames:
            relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                "\\", "/"
            )
            if ".egg-info/" in relative_path and not _is_generated_package_metadata_path(
                relative_path
            ):
                findings.append(f"unrecognized egg-info path: {relative_path}")
    return findings


def _existing_contract_test_coverage_findings() -> list[str]:
    combined = _read_text(_CONTRACT_TEST_PATH) + "\n" + _read_text(_FIXTURE_TEST_PATH)
    return [
        f"missing runtime skeleton test coverage marker {marker}"
        for marker in sorted(_EXISTING_TEST_MARKERS)
        if marker not in combined
    ]


def _all_findings() -> dict[str, list[str]]:
    return {
        "import_purity_findings": _import_purity_findings(),
        "runtime_skeleton_marker_findings": _runtime_skeleton_marker_findings(),
        "public_export_findings": _public_export_findings(),
        "public_typed_dict_material_field_findings": _public_typed_dict_material_field_findings(),
        "false_gate_guard_findings": _false_gate_guard_findings(),
        "fixture_safety_findings": _fixture_safety_findings(),
        "actual_runtime_skeleton_findings": _actual_runtime_skeleton_findings(),
        "zephyr_vlm_import_drift_findings": _zephyr_vlm_import_drift_findings(),
        "root_lock_skeleton_mutation_findings": _root_lock_skeleton_mutation_findings(),
        "dependency_runtime_provider_model_gpu_findings": (
            _dependency_runtime_provider_model_gpu_findings()
        ),
        "model_download_gpu_runtime_findings": _model_download_gpu_runtime_findings(),
        "plat_shell_commercial_logic_findings": _plat_shell_commercial_logic_findings(),
        "egg_info_commit_findings": _egg_info_commit_findings(),
        "existing_contract_test_coverage_findings": _existing_contract_test_coverage_findings(),
    }


def test_vlm_package_runtime_skeleton_plan_qa_has_no_p1_p2_findings() -> None:
    findings = _all_findings()

    assert {key: value for key, value in findings.items() if value} == {}


def test_vlm_package_runtime_skeleton_plan_contract_import_purity() -> None:
    assert _import_purity_findings() == []


def test_vlm_package_runtime_skeleton_plan_has_required_refs_and_false_gates() -> None:
    assert _runtime_skeleton_marker_findings() == []
    assert _false_gate_guard_findings() == []


def test_vlm_package_runtime_skeleton_plan_public_exports_are_present_and_non_ambiguous() -> None:
    assert _public_export_findings() == []


def test_vlm_package_runtime_skeleton_plan_typed_dicts_do_not_define_runtime_or_model_material_fields() -> (  # noqa: E501
    None
):
    assert _public_typed_dict_material_field_findings() == []


def test_vlm_package_runtime_skeleton_plan_false_gate_guards_exist() -> None:
    assert _false_gate_guard_findings() == []


def test_vlm_package_runtime_skeleton_plan_fixtures_are_refs_only() -> None:
    assert _fixture_safety_findings() == []


def test_vlm_package_runtime_skeleton_plan_no_actual_runtime_skeleton_or_new_imports() -> None:
    assert _actual_runtime_skeleton_findings() == []
    assert _zephyr_vlm_import_drift_findings() == []


def test_vlm_package_runtime_skeleton_plan_root_lock_and_skeleton_are_not_mutated() -> None:
    assert _root_lock_skeleton_mutation_findings() == []
    assert _dependency_runtime_provider_model_gpu_findings() == []
    assert _egg_info_commit_findings() == []


def test_vlm_package_runtime_skeleton_plan_no_model_download_or_gpu_runtime() -> None:
    assert _model_download_gpu_runtime_findings() == []


def test_vlm_package_runtime_skeleton_plan_no_plat_shell_or_commercial_logic() -> None:
    assert _plat_shell_commercial_logic_findings() == []


def test_vlm_package_runtime_skeleton_plan_existing_tests_cover_boundary_regressions() -> None:
    assert _existing_contract_test_coverage_findings() == []


def test_vlm_package_runtime_skeleton_plan_qa_scans_required_files() -> None:
    missing_files = [
        relative_path
        for relative_path in (*_REQUIRED_FILES, *_QA_FILES)
        if not os.path.exists(_repo_path(relative_path))
    ]

    assert missing_files == []
