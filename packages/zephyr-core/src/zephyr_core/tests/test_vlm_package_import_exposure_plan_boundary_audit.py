from __future__ import annotations

import ast
import os
import tomllib
from collections.abc import Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_CONTRACTS_MODULE = "zephyr_core.contracts.v2.vlm_package_import_exposure_plan_contracts"
_FIXTURES_MODULE = "zephyr_core.contracts.v2.vlm_package_import_exposure_plan_fixtures"
_REGISTRATION_MODULE = "zephyr_core.contracts.v2.vlm_package_registration_plan_contracts"
_RUNTIME_SKELETON_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_FILES = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "vlm_package_import_exposure_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "vlm_package_import_exposure_plan_fixtures.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_plan_fixtures.py",
    "docs/p6k/P6K_VLM_PACKAGE_IMPORT_EXPOSURE_PLAN1_BOUNDARY.md",
    "validation/p6k_vlm_package_import_exposure_plan1_report.json",
    "pyproject.toml",
    "uv.lock",
    "packages/zephyr-vlm/README.md",
    "packages/zephyr-vlm/pyproject.toml",
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    _RUNTIME_SKELETON_PATH,
)
_NEW_QA_FILES = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_vlm_package_import_exposure_plan_boundary_audit.py",
    "docs/p6k/P6K_VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_QA1_BOUNDARY_AUDIT.md",
    "validation/p6k_vlm_package_import_exposure_plan_qa1_report.json",
)
_CONTRACT_ALLOWED_IMPORTS = {
    "__future__",
    "hashlib",
    "json",
    "re",
    "collections.abc",
    "typing",
}
_FIXTURE_ALLOWED_IMPORTS = {
    "__future__",
    _CONTRACTS_MODULE,
}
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
    "VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_CONTRACT_SCHEMA_VERSION",
    "VlmPackageImportExposureSurfaceKindV1",
    "VlmPackageImportExposureCallerKindV1",
    "VlmPackageImportExposureDecisionKindV1",
    "VlmPackageImportExposureReviewStatusV1",
    "VlmPackageImportExposurePrerequisiteKindV1",
    "VlmPackageImportExposurePlanRefV1",
    "VlmPackageImportExposurePrerequisiteRefV1",
    "VlmPackageImportExposureGateV1",
    "VlmPackageImportExposureBoundarySetV1",
    "validate_vlm_package_import_exposure_plan_ref_v1",
    "validate_vlm_package_import_exposure_prerequisite_ref_v1",
    "validate_vlm_package_import_exposure_gate_v1",
    "validate_vlm_package_import_exposure_boundary_set_v1",
    "canonical_vlm_package_import_exposure_plan_ref_json_v1",
    "canonical_vlm_package_import_exposure_prerequisite_ref_json_v1",
    "canonical_vlm_package_import_exposure_gate_json_v1",
    "canonical_vlm_package_import_exposure_boundary_set_json_v1",
    "sha256_vlm_package_import_exposure_plan_ref_v1",
    "sha256_vlm_package_import_exposure_prerequisite_ref_v1",
    "sha256_vlm_package_import_exposure_gate_v1",
    "sha256_vlm_package_import_exposure_boundary_set_v1",
}
_DEDICATED_CONTRACT_EXPORTS = {
    "VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_CONTRACT_SCHEMA_VERSION",
    "VlmPackageImportExposureSurfaceKindV1",
    "VlmPackageImportExposureCallerKindV1",
    "VlmPackageImportExposureDecisionKindV1",
    "VlmPackageImportExposureReviewStatusV1",
    "VlmPackageImportExposurePrerequisiteKindV1",
    "VlmPackageImportExposurePlanRefV1",
    "VlmPackageImportExposurePrerequisiteRefV1",
    "VlmPackageImportExposureGateV1",
    "VlmPackageImportExposureBoundarySetV1",
    "validate_vlm_package_import_exposure_plan_ref_v1",
    "validate_vlm_package_import_exposure_prerequisite_ref_v1",
    "validate_vlm_package_import_exposure_gate_v1",
    "validate_vlm_package_import_exposure_boundary_set_v1",
    "canonical_vlm_package_import_exposure_plan_ref_json_v1",
    "canonical_vlm_package_import_exposure_prerequisite_ref_json_v1",
    "canonical_vlm_package_import_exposure_gate_json_v1",
    "canonical_vlm_package_import_exposure_boundary_set_json_v1",
    "sha256_vlm_package_import_exposure_plan_ref_v1",
    "sha256_vlm_package_import_exposure_prerequisite_ref_v1",
    "sha256_vlm_package_import_exposure_gate_v1",
    "sha256_vlm_package_import_exposure_boundary_set_v1",
}
_DEDICATED_FIXTURE_EXPORTS = {
    "valid_vlm_package_import_exposure_plan_ref_fixture_v1",
    "valid_vlm_package_import_exposure_prerequisite_ref_fixture_v1",
    "valid_vlm_package_import_exposure_gate_fixture_v1",
    "valid_vlm_package_import_exposure_boundary_set_fixture_v1",
}
_MATERIAL_FIELDS = {
    "import_statement",
    "runtime_import",
    "module_source",
    "package_source",
    "package_api_body",
    "runtime_api_body",
    "provider_adapter_body",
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
    "import_exposure_approved",
    "runtime_import_allowed",
    "package_api_exposed",
    "prerequisite_satisfied",
    "import_exposure_allowed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
    "provider_call_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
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
    "import_payload",
    "exposure_payload",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "api_key=",
    "access_token=",
    "password=",
    "secret=",
    "bearer ",
    "authorization:",
    "import_statement",
    "runtime_import",
    "module_source",
    "package_source",
    "package_api_body",
    "runtime_api_body",
    "provider_adapter_body",
    "dependency_spec",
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
_RUNTIME_DRIFT_FILES = {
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
_EXISTING_TEST_COVERAGE_MARKERS = {
    "test_valid_vlm_package_import_exposure_plan_fixtures_validate",
    "test_import_exposure_gate_false_fields_must_be_false",
    "test_import_statements_and_runtime_import_payloads_are_rejected",
    "test_module_and_package_source_payloads_are_rejected",
    "test_package_runtime_and_provider_api_bodies_are_rejected",
    "test_dependency_specs_and_dependency_group_payloads_are_rejected",
    "test_root_pyproject_uv_lock_and_tool_uv_sources_payloads_are_rejected",
    "test_provider_model_vlm_ocr_and_layout_outputs_are_rejected",
    "test_eval_prompt_and_document_text_payloads_are_rejected",
    "test_metadata_rejects_machine_evidence",
    "test_boundary_set_rejects_duplicate_refs",
    "test_boundary_set_rejects_gate_missing_import_exposure_plan_ref",
    "test_boundary_set_rejects_gate_missing_prerequisite_refs",
    "test_boundary_set_rejects_prerequisite_missing_import_exposure_plan_ref",
    "test_sha256_helpers_are_deterministic",
    "test_import_exposure_plan_tests_do_not_import_runtime_or_provider_packages",
}


def _repo_root() -> str:
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))


def _repo_path(relative_path: str) -> str:
    return os.path.join(_repo_root(), *relative_path.split("/"))


def _read_text(relative_path: str) -> str:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return handle.read()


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


def _text_has_actual_zephyr_vlm_import(text: str) -> bool:
    forbidden_snippets = (
        "import " + "zephyr_vlm",
        "from " + "zephyr_vlm import",
        'importlib.import_module("' + "zephyr_vlm" + '")',
        '__import__("' + "zephyr_vlm" + '")',
    )
    return any(snippet in text for snippet in forbidden_snippets)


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
        if not isinstance(node, ast.ClassDef):
            continue
        if not node.name.startswith("Vlm"):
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
        return any(marker in lowered for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS)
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
        dirs[:] = [dirname for dirname in dirs if not dirname.endswith(".egg-info")]
        for filename in filenames:
            full_path = os.path.join(root, filename)
            relative_path = os.path.relpath(full_path, _repo_root()).replace("\\", "/")
            if not _is_generated_package_metadata_path(relative_path):
                files.append(relative_path)
    return sorted(files)


def _import_purity_findings() -> list[str]:
    findings: list[str] = []
    target_files = {
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_contracts.py": _CONTRACT_ALLOWED_IMPORTS,
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_fixtures.py": _FIXTURE_ALLOWED_IMPORTS,
    }
    for path, allowed in target_files.items():
        for module in _imported_modules(path):
            if module not in allowed:
                findings.append(f"{path} imports unexpected module {module}")
            for forbidden in _FORBIDDEN_IMPORT_MODULES:
                if _module_matches(module, forbidden):
                    findings.append(f"{path} imports forbidden module {module}")
    return findings


def _actual_zephyr_vlm_import_findings() -> list[str]:
    findings: list[str] = []
    scan_files = tuple(_REQUIRED_FILES[:7]) + _NEW_QA_FILES
    for path in scan_files:
        if path.endswith(".py"):
            if _python_file_has_actual_zephyr_vlm_import(path):
                findings.append(f"{path} contains an executable zephyr_vlm import")
        elif _text_has_actual_zephyr_vlm_import(_read_text(path)):
            findings.append(f"{path} contains an executable zephyr_vlm import marker")
    return findings


def _import_exposure_marker_findings() -> list[str]:
    contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_contracts.py"
    )
    return [
        f"missing import exposure contract marker {marker}"
        for marker in sorted(_REQUIRED_CONTRACT_MARKERS)
        if marker not in contract_text
    ]


def _public_export_collision_findings() -> list[str]:
    path = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
    imports = _public_import_map(path)
    all_names = _literal_all(path)
    findings: list[str] = []
    for name, modules in sorted(imports.items()):
        if len(set(modules)) > 1:
            findings.append(f"{name} is imported from multiple modules: {sorted(set(modules))}")
    for name in sorted(_DEDICATED_CONTRACT_EXPORTS):
        if _CONTRACTS_MODULE not in imports.get(name, []):
            findings.append(f"{name} is not exported from dedicated import exposure contracts")
        if all_names.count(name) != 1:
            findings.append(f"{name} must appear exactly once in __all__")
    for name in sorted(_DEDICATED_FIXTURE_EXPORTS):
        if _FIXTURES_MODULE not in imports.get(name, []):
            findings.append(f"{name} is not exported from dedicated import exposure fixtures")
        if all_names.count(name) != 1:
            findings.append(f"{name} must appear exactly once in __all__")
    if _REGISTRATION_MODULE not in imports.get("VlmPackageImportExposureKindV1", []):
        findings.append("registration import exposure kind literal is not exported")
    registration_exports = {
        name
        for name, modules in imports.items()
        if any(module == _REGISTRATION_MODULE for module in modules)
    }
    registration_shadow_names = registration_exports & _DEDICATED_CONTRACT_EXPORTS
    if registration_shadow_names:
        findings.append(
            "registration exports shadow dedicated import exposure names: "
            f"{sorted(registration_shadow_names)}"
        )
    return findings


def _semantic_overlap_findings() -> list[str]:
    registration_contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_registration_plan_contracts.py"
    )
    dedicated_contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_contracts.py"
    )
    doc_text = _read_text("docs/p6k/P6K_VLM_PACKAGE_IMPORT_EXPOSURE_PLAN_QA1_BOUNDARY_AUDIT.md")
    findings: list[str] = []
    if "VlmPackageImportExposureKindV1" not in registration_contract_text:
        findings.append("registration planning import exposure kind literal is missing")
    if "VlmPackageImportExposurePlanRefV1" not in dedicated_contract_text:
        findings.append("dedicated import exposure plan ref is missing")
    if "semantic overlap" not in doc_text.lower() or "non-blocking" not in doc_text.lower():
        findings.append("semantic overlap is not documented as non-blocking")
    return findings


def _public_typed_dict_material_field_findings() -> list[str]:
    fields_by_class = _typed_dict_fields(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_contracts.py"
    )
    findings: list[str] = []
    for class_name, fields in sorted(fields_by_class.items()):
        material_fields = sorted(fields & _MATERIAL_FIELDS)
        if material_fields:
            findings.append(f"{class_name} exposes material fields: {material_fields}")
    return findings


def _false_gate_guard_findings() -> list[str]:
    contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_contracts.py"
    )
    contract_test_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/tests/"
        "test_vlm_package_import_exposure_plan_contracts.py"
    )
    findings: list[str] = []
    for field in sorted(_FALSE_GATE_FIELDS):
        if field not in contract_text:
            findings.append(f"{field} is missing from contract false gates")
        if field not in contract_test_text:
            findings.append(f"{field} is missing from false-gate regression tests")
    if "test_boundary_set_rejects_any_false_gated_field_true" not in contract_test_text:
        findings.append("boundary set false-gate true rejection test is missing")
    return findings


def _fixture_safety_findings() -> list[str]:
    fixture_path = (
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_fixtures.py"
    )
    findings: list[str] = []
    if _python_file_has_actual_zephyr_vlm_import(fixture_path):
        findings.append("fixture file imports zephyr_vlm")
    for payload in _fixture_return_dicts(fixture_path):
        if _fixture_ast_contains_forbidden_data(payload):
            findings.append(
                "fixture payload contains runtime, dependency, secret, or evidence data"
            )
    return findings


def _root_lock_skeleton_mutation_findings() -> list[str]:
    root_pyproject = _read_toml("pyproject.toml")
    project = cast("Mapping[str, object]", root_pyproject.get("project", {}))
    dependency_groups = cast("Mapping[str, object]", root_pyproject.get("dependency-groups", {}))
    tool = cast("Mapping[str, object]", root_pyproject.get("tool", {}))
    uv_tool = cast("Mapping[str, object]", tool.get("uv", {}))
    sources = cast("Mapping[str, object]", uv_tool.get("sources", {}))
    findings: list[str] = []
    project_dependencies = cast("list[object]", project.get("dependencies", []))
    if any(item == "zephyr-vlm" for item in project_dependencies):
        findings.append("zephyr-vlm is present in root project dependencies")
    dev_dependencies = cast("list[object]", dependency_groups.get("dev", []))
    if "zephyr-vlm" not in dev_dependencies:
        findings.append("zephyr-vlm root dev workspace registration is missing")
    source_mapping = sources.get("zephyr-vlm")
    if not isinstance(source_mapping, Mapping):
        findings.append("zephyr-vlm workspace source mapping is missing")
    else:
        typed_source_mapping = cast("Mapping[str, object]", source_mapping)
        if typed_source_mapping.get("workspace") is not True:
            findings.append("zephyr-vlm workspace source mapping is missing")

    lock = _read_toml("uv.lock")
    manifest = cast("Mapping[str, object]", lock.get("manifest", {}))
    members = cast("list[object]", manifest.get("members", []))
    if "zephyr-vlm" not in members:
        findings.append("uv.lock manifest does not include zephyr-vlm")
    packages = cast("list[Mapping[str, object]]", lock.get("package", []))
    zephyr_vlm_entries = [package for package in packages if package.get("name") == "zephyr-vlm"]
    if len(zephyr_vlm_entries) != 1:
        findings.append("uv.lock must contain exactly one zephyr-vlm package entry")
    elif zephyr_vlm_entries:
        entry = zephyr_vlm_entries[0]
        source = cast("Mapping[str, object]", entry.get("source", {}))
        if source.get("editable") != "packages/zephyr-vlm":
            findings.append("zephyr-vlm uv.lock source is not editable workspace metadata")
        for edge_key in (
            "dependencies",
            "requires-dist",
            "optional-dependencies",
            "dev-dependencies",
        ):
            if edge_key in entry:
                findings.append(f"zephyr-vlm uv.lock entry has dependency edge {edge_key}")

    vlm_pyproject = _read_toml("packages/zephyr-vlm/pyproject.toml")
    vlm_project = cast("Mapping[str, object]", vlm_pyproject.get("project", {}))
    if vlm_project.get("name") != "zephyr-vlm":
        findings.append("zephyr-vlm pyproject name changed")
    if vlm_project.get("dependencies") != []:
        findings.append("zephyr-vlm dependencies are not empty")
    for forbidden_key in ("optional-dependencies", "scripts", "entry-points"):
        if forbidden_key in vlm_project:
            findings.append(f"zephyr-vlm pyproject declares {forbidden_key}")
    for forbidden_top_level in ("dependency-groups", "tool", "build-system"):
        if forbidden_top_level in vlm_pyproject:
            findings.append(f"zephyr-vlm pyproject declares {forbidden_top_level}")

    init_tree = _parse("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
    for node in ast.walk(init_tree):
        if isinstance(node, ast.Import | ast.ImportFrom) and not (
            isinstance(node, ast.ImportFrom) and node.module == "__future__"
        ):
            findings.append("zephyr-vlm __init__.py has a non-future import")
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append("zephyr-vlm __init__.py defines runtime API objects")
    init_text = _read_text("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
    for false_marker in (
        "RUNTIME_AVAILABLE = False",
        "WORKER_AVAILABLE = False",
        "PROVIDER_ADAPTER_AVAILABLE = False",
        "DEPENDENCIES_DECLARED = False",
        "MODEL_DOWNLOAD_AVAILABLE = False",
        "GPU_RUNTIME_AVAILABLE = False",
    ):
        if false_marker not in init_text:
            findings.append(f"zephyr-vlm inert marker missing: {false_marker}")
    if _read_text("packages/zephyr-vlm/src/zephyr_vlm/py.typed") != "":
        findings.append("zephyr-vlm py.typed is not empty")

    allowed_source_files = [
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        _RUNTIME_SKELETON_PATH,
    ]
    if _filtered_zephyr_vlm_source_files() != allowed_source_files:
        findings.append("zephyr-vlm source files drifted beyond inert source files")
    findings.extend(_runtime_skeleton_inertness_findings())
    for path in sorted(_RUNTIME_DRIFT_FILES):
        if os.path.exists(_repo_path(path)):
            findings.append(f"forbidden VLM runtime/source file exists: {path}")
    if os.path.exists(_repo_path("packages/zephyr-vlm/tests")):
        findings.append("packages/zephyr-vlm/tests exists")
    if os.path.exists(_repo_path("packages/zephyr-ocr")):
        findings.append("packages/zephyr-ocr exists")

    readme_text = _read_text("packages/zephyr-vlm/README.md").lower()
    for marker in (
        "inert uv-compatible skeleton",
        "no runtime",
        "no worker",
        "no provider adapter",
        "no model download",
        "no dependencies",
        "no optional dependencies",
        "no scripts or entrypoints",
        "no gpu runtime",
        "no provider calls",
    ):
        if marker not in readme_text:
            findings.append(f"zephyr-vlm README missing inert marker: {marker}")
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


def _egg_info_commit_findings() -> list[str]:
    # Command-level validation uses git ls-files for committed egg-info checks.
    return []


def _existing_contract_test_coverage_findings() -> list[str]:
    contract_test_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/tests/"
        "test_vlm_package_import_exposure_plan_contracts.py"
    )
    fixture_test_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/tests/"
        "test_vlm_package_import_exposure_plan_fixtures.py"
    )
    combined = f"{contract_test_text}\n{fixture_test_text}"
    return [
        f"missing import exposure plan test coverage marker {marker}"
        for marker in sorted(_EXISTING_TEST_COVERAGE_MARKERS)
        if marker not in combined
    ]


def _all_audit_findings() -> dict[str, list[str]]:
    return {
        "import_purity_findings": _import_purity_findings(),
        "actual_zephyr_vlm_import_findings": _actual_zephyr_vlm_import_findings(),
        "import_exposure_marker_findings": _import_exposure_marker_findings(),
        "public_export_collision_findings": _public_export_collision_findings(),
        "semantic_overlap_findings": _semantic_overlap_findings(),
        "public_typed_dict_material_field_findings": (_public_typed_dict_material_field_findings()),
        "false_gate_guard_findings": _false_gate_guard_findings(),
        "fixture_safety_findings": _fixture_safety_findings(),
        "root_lock_skeleton_mutation_findings": _root_lock_skeleton_mutation_findings(),
        "egg_info_commit_findings": _egg_info_commit_findings(),
        "existing_contract_test_coverage_findings": _existing_contract_test_coverage_findings(),
    }


def test_vlm_package_import_exposure_plan_qa_has_no_p1_p2_findings() -> None:
    assert _all_audit_findings() == {
        "import_purity_findings": [],
        "actual_zephyr_vlm_import_findings": [],
        "import_exposure_marker_findings": [],
        "public_export_collision_findings": [],
        "semantic_overlap_findings": [],
        "public_typed_dict_material_field_findings": [],
        "false_gate_guard_findings": [],
        "fixture_safety_findings": [],
        "root_lock_skeleton_mutation_findings": [],
        "egg_info_commit_findings": [],
        "existing_contract_test_coverage_findings": [],
    }


def test_vlm_package_import_exposure_plan_contract_import_purity() -> None:
    assert _import_purity_findings() == []


def test_vlm_package_import_exposure_plan_has_no_actual_zephyr_vlm_import() -> None:
    assert _actual_zephyr_vlm_import_findings() == []


def test_vlm_package_import_exposure_plan_contract_has_required_refs_and_false_gates() -> None:
    assert _import_exposure_marker_findings() == []
    assert _false_gate_guard_findings() == []


def test_vlm_package_import_exposure_plan_public_exports_are_non_ambiguous() -> None:
    assert _public_export_collision_findings() == []


def test_vlm_package_import_exposure_plan_semantic_overlap_is_documented_and_non_blocking() -> None:
    assert _semantic_overlap_findings() == []


def test_vlm_package_import_exposure_plan_typed_dicts_do_not_define_import_runtime_or_payload_material_fields() -> (  # noqa: E501
    None
):
    assert _public_typed_dict_material_field_findings() == []


def test_vlm_package_import_exposure_plan_fixtures_are_refs_only() -> None:
    assert _fixture_safety_findings() == []


def test_vlm_package_import_exposure_plan_root_lock_and_skeleton_are_not_mutated() -> None:
    assert _root_lock_skeleton_mutation_findings() == []
    assert _egg_info_commit_findings() == []


def test_vlm_package_import_exposure_plan_existing_tests_cover_boundary_regressions() -> None:
    assert _existing_contract_test_coverage_findings() == []


def test_vlm_package_import_exposure_plan_qa_scans_required_files() -> None:
    missing = [path for path in _REQUIRED_FILES if not os.path.exists(_repo_path(path))]
    assert missing == []
