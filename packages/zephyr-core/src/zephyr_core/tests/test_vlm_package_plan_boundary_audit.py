from __future__ import annotations

import ast
import os
from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_package_plan_contracts import (
    validate_vlm_package_plan_boundary_set_v1,
)
from zephyr_core.contracts.v2.vlm_package_plan_fixtures import (
    valid_vlm_package_plan_boundary_set_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))

_CONTRACT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_plan_contracts.py"
_FIXTURE_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_plan_fixtures.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_plan_contracts.py"
)
_FIXTURE_TEST_PATH = "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_plan_fixtures.py"
_PACKAGE_PLAN1_DOC_PATH = "docs/p6k/P6K_VLM_PACKAGE_PLAN1_BOUNDARY.md"

_REQUIRED_SCAN_PATHS = (
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    _PACKAGE_PLAN1_DOC_PATH,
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
    "create_module",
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
    "module_source",
    "module_file",
    "package_path",
    "module_path",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "runtime_config",
    "launch_config",
    "import_statement",
    "provider_sdk_import",
    "model_runtime_import",
    "gpu_runtime_import",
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
    "exploit_payload",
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
    "module_created",
    "import_policy_approved",
    "dependency_added",
    "dependency_install_allowed",
    "entrypoint_created",
    "package_creation_allowed",
    "module_creation_allowed",
    "runtime_implementation_allowed",
    "worker_implementation_allowed",
    "provider_sdk_import_allowed",
    "model_download_allowed",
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
    "module_payload",
    "entrypoint_payload",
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
    "module_source",
    "package_path",
    "module_path",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "import_statement",
    "runtime_config",
    "launch_config",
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
)

_REQUIRED_GUARD_TOKENS = (
    "_SECRET_KEY_MARKERS",
    "_RUNTIME_MATERIAL_KEYS",
    "_MACHINE_EVIDENCE_KEYS",
    "_UNKNOWN_RAW_MATERIAL_KEYS",
    "_PROHIBITED_POSITIVE_LITERAL_VALUES",
    "package_created must be false",
    "module_created must be false",
    "import_policy_approved must be false",
    "dependency_added must be false",
    "dependency_install_allowed must be false",
    "entrypoint_created must be false",
    "package_creation_allowed",
    "module_creation_allowed",
    "runtime_implementation_allowed",
    "worker_implementation_allowed",
    "provider_sdk_import_allowed",
    "model_download_allowed",
    "module package_plan_ref must exist in package_plans",
    "import policy package_plan_ref must exist in package_plans",
    "import policy module_plan_ref must exist in module_plans",
    "dependency package_plan_ref must exist in package_plans",
    "entrypoint package_plan_ref must exist in package_plans",
    "entrypoint module_plan_ref must exist in module_plans",
    "gate package_plan_ref must exist in package_plans",
)

_POLICY_ALIGNMENT_TOKENS = (
    "opaque future package ownership planning refs",
    "opaque future module-layout refs",
    "import policy planning refs only",
    "dependency category refs only",
    "future entrypoint planning refs only",
    "Package planning does not create packages/zephyr-vlm",
    "Package planning does not create package implementation readiness",
    "Package planning does not approve dependencies or imports",
    "no packages/zephyr-vlm",
    "no packages/zephyr-ocr",
    "no package source",
    "no module source",
    "no dependency spec",
    "no VLM runtime",
    "no worker implementation",
    "no model download",
    "no GPU runtime",
    "no provider API calls",
    "no red-team/eval execution",
)
_FIXTURE_ALIGNMENT_TOKENS = (
    "zephyr_vlm_future_package_ref",
    "provider_adapter_module",
    "core_contracts_only",
    "dependency_category_ref_only",
    "future_worker_entrypoint",
    "requires_package_review",
)

_EXISTING_TEST_COVERAGE_TOKENS = (
    "test_valid_vlm_package_plan_fixtures_validate",
    "test_package_plan_package_created_must_be_false",
    "test_module_plan_module_created_must_be_false",
    "test_import_policy_import_policy_approved_must_be_false",
    "test_dependency_boundary_dependency_added_must_be_false",
    "test_dependency_boundary_dependency_install_allowed_must_be_false",
    "test_entrypoint_plan_entrypoint_created_must_be_false",
    "test_implementation_gate_false_fields_must_be_false",
    "package_creation_allowed",
    "module_creation_allowed",
    "runtime_implementation_allowed",
    "worker_implementation_allowed",
    "provider_sdk_import_allowed",
    "model_download_allowed",
    "test_implementation_gate_rejects_decision_kind_that_implies_readiness_approval_or_execution",
    "test_package_plan_rejects_package_source_package_file_and_package_path",
    "package_source",
    "package_file",
    "package_path",
    "test_module_plan_rejects_module_source_module_file_and_module_path",
    "module_source",
    "module_file",
    "module_path",
    "test_import_policy_rejects_import_statement_and_runtime_import_payloads",
    "import_statement",
    "provider_sdk_import",
    "model_runtime_import",
    "gpu_runtime_import",
    "test_dependency_boundary_rejects_dependency_specs_and_lockfile_entries",
    "dependency_spec",
    "lockfile_entry",
    "requirements_txt",
    "pyproject_dependency",
    "uv_lock_entry",
    "test_entrypoint_plan_rejects_runtime_config_launch_config_endpoint_and_path",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "local_path",
    "test_package_plan_rejects_model_asset_payload_fields",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
    "test_package_plan_rejects_provider_model_vlm_ocr_and_layout_outputs",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "test_package_plan_rejects_raw_prompt_eval_output_and_document_text",
    "red_team_prompt",
    "eval_result_body",
    "eval_log",
    "document_text",
    "test_metadata_rejects_secret_like_material",
    "test_metadata_rejects_embeddings_vectors_and_vector_db_call",
    "test_metadata_rejects_machine_evidence",
    "test_top_level_raw_material_fields_are_rejected",
    "test_sha256_helpers_are_deterministic",
    "test_boundary_set_rejects_empty_package_plans",
    "test_boundary_set_rejects_empty_implementation_gates",
    "test_boundary_set_rejects_duplicate_package_plan_ref",
    "test_boundary_set_rejects_duplicate_module_plan_ref",
    "test_boundary_set_rejects_duplicate_import_policy_ref",
    "test_boundary_set_rejects_duplicate_dependency_boundary_ref",
    "test_boundary_set_rejects_duplicate_entrypoint_plan_ref",
    "test_boundary_set_rejects_duplicate_implementation_gate_ref",
    "test_boundary_set_rejects_module_missing_package_plan_ref",
    "test_boundary_set_rejects_import_policy_missing_package_plan_ref",
    "test_boundary_set_rejects_import_policy_missing_module_plan_ref",
    "test_boundary_set_rejects_dependency_missing_package_plan_ref",
    "test_boundary_set_rejects_entrypoint_missing_package_plan_ref",
    "test_boundary_set_rejects_entrypoint_missing_module_plan_ref",
    "test_boundary_set_rejects_gate_missing_package_plan_ref",
    "test_boundary_set_rejects_package_created_true",
    "test_boundary_set_rejects_module_created_true",
    "test_boundary_set_rejects_import_policy_approved_true",
    "test_boundary_set_rejects_dependency_added_true",
    "test_boundary_set_rejects_dependency_install_allowed_true",
    "test_boundary_set_rejects_entrypoint_created_true",
    "test_boundary_set_rejects_implementation_gate_boolean_true",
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


def _audit_inert_zephyr_vlm_skeleton() -> list[dict[str, str]]:
    if not os.path.exists(_repo_path("packages/zephyr-vlm")):
        return []

    findings: list[dict[str, str]] = []
    required_files = {
        "packages/zephyr-vlm/README.md",
        "packages/zephyr-vlm/pyproject.toml",
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
    }
    for path in sorted(required_files):
        if not os.path.isfile(_repo_path(path)):
            findings.append(_finding(path, "missing inert skeleton file"))

    forbidden_paths = {
        "packages/zephyr-vlm/tests",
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
    for path in sorted(forbidden_paths):
        if os.path.exists(_repo_path(path)):
            findings.append(_finding(path, "forbidden runtime skeleton drift"))

    source_root = _repo_path("packages/zephyr-vlm/src/zephyr_vlm")
    allowed_source_files = {
        os.path.normpath(_repo_path("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")),
        os.path.normpath(_repo_path("packages/zephyr-vlm/src/zephyr_vlm/py.typed")),
        os.path.normpath(_repo_path("packages/zephyr-vlm/src/zephyr_vlm/runtime.py")),
    }
    if os.path.isdir(source_root):
        for root, _dirs, files in os.walk(source_root):
            for filename in files:
                source_file = os.path.normpath(os.path.join(root, filename))
                if source_file not in allowed_source_files:
                    relative = os.path.relpath(source_file, _REPO_ROOT).replace(os.sep, "/")
                    findings.append(_finding(relative, "forbidden package source file"))
    findings.extend(_audit_runtime_skeleton_inertness())

    pyproject_path = "packages/zephyr-vlm/pyproject.toml"
    if os.path.isfile(_repo_path(pyproject_path)):
        pyproject_text = _read_text(pyproject_path)
        pyproject_lowered = pyproject_text.lower()
        if 'name = "zephyr-vlm"' not in pyproject_text:
            findings.append(_finding(pyproject_path, "missing project name"))
        if "dependencies = []" not in pyproject_text:
            findings.append(_finding(pyproject_path, "dependencies not empty"))
        for marker in (
            "optional-dependencies",
            "[project.scripts]",
            "[project.entry-points]",
            "[project.entry_points]",
            "dependency-groups",
            "[tool.uv.sources]",
            "[tool.uv.workspace]",
            "[build-system]",
            "torch",
            "paddle",
            "transformers",
            "vllm",
            "cuda",
            "deepseek",
            "paddleocr",
            "requests",
            "httpx",
        ):
            if marker in pyproject_lowered:
                findings.append(_finding(pyproject_path, f"forbidden {marker}"))

    init_path = "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
    if os.path.isfile(_repo_path(init_path)):
        tree = _parse(init_path)
        non_future_imports = [
            node
            for node in tree.body
            if isinstance(node, (ast.Import, ast.ImportFrom))
            and not (
                isinstance(node, ast.ImportFrom)
                and node.module == "__future__"
                and [alias.name for alias in node.names] == ["annotations"]
            )
        ]
        if non_future_imports:
            findings.append(_finding(init_path, "non-future import present"))
        if any(
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
            for node in tree.body
        ):
            findings.append(_finding(init_path, "runtime callable/class present"))
        constants = {
            target.id: node.value.value
            for node in tree.body
            if isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance((target := node.targets[0]), ast.Name)
            and isinstance(node.value, ast.Constant)
        }
        expected_false_flags = {
            "RUNTIME_AVAILABLE",
            "WORKER_AVAILABLE",
            "PROVIDER_ADAPTER_AVAILABLE",
            "DEPENDENCIES_DECLARED",
            "MODEL_DOWNLOAD_AVAILABLE",
            "GPU_RUNTIME_AVAILABLE",
        }
        if constants.get("PACKAGE_STATUS") != "skeleton_only":
            findings.append(_finding(init_path, "package status is not inert"))
        for flag in sorted(expected_false_flags):
            if constants.get(flag) is not False:
                findings.append(_finding(init_path, f"{flag} is not false"))
        expected_exports = expected_false_flags | {
            "PACKAGE_NAME",
            "PACKAGE_STATUS",
            "PACKAGE_PHASE",
        }
        exported_symbols: list[str] | None = None
        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            if not any(
                isinstance(target_node, ast.Name) and target_node.id == "__all__"
                for target_node in node.targets
            ):
                continue
            exported = ast.literal_eval(node.value)
            if isinstance(exported, list):
                exported_items = cast("list[object]", exported)
                if all(isinstance(item, str) for item in exported_items):
                    exported_symbols = cast("list[str]", exported_items)
        if exported_symbols is None or set(exported_symbols) != expected_exports:
            findings.append(_finding(init_path, "__all__ exposes non-inert symbol"))

    readme_path = "packages/zephyr-vlm/README.md"
    if os.path.isfile(_repo_path(readme_path)):
        readme = _read_text(readme_path).lower()
        for marker in (
            "inert uv-compatible skeleton only",
            "no runtime",
            "no worker",
            "no provider adapter",
            "no model download",
            "no dependencies",
            "no optional dependencies",
            "no scripts or entrypoints",
            "no gpu runtime",
            "no provider calls",
            "no red-team or eval runtime",
            "no root dependency wiring",
        ):
            if marker not in readme:
                findings.append(_finding(readme_path, f"missing README marker {marker}"))

    for path in required_files:
        if not os.path.isfile(_repo_path(path)):
            continue
        text = _read_text(path).lower()
        for marker in (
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
        ):
            if marker in text:
                findings.append(_finding(path, f"forbidden material {marker}"))
    return findings


def _audit_runtime_skeleton_inertness() -> list[dict[str, str]]:
    runtime_path = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
    if not os.path.exists(_repo_path(runtime_path)):
        return [_finding(runtime_path, "missing runtime skeleton file")]
    findings: list[dict[str, str]] = []
    tree = _parse(runtime_path)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append(_finding(runtime_path, "runtime.py defines executable runtime symbol"))
        if isinstance(node, ast.Import):
            findings.append(_finding(runtime_path, "runtime.py has forbidden import"))
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            if node.module != "typing" or [alias.name for alias in node.names] != ["Final"]:
                findings.append(_finding(runtime_path, "runtime.py has non-Final import"))
    return findings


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
        if not isinstance(node, ast.ClassDef) or not node.name.startswith("VlmPackage"):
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


def _audit_package_plan_markers() -> list[dict[str, str]]:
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
                                _finding(path, f"package implementation marker: {candidate}")
                            )
                    elif lowered == marker_lower:
                        findings.append(
                            _finding(path, f"package implementation marker: {candidate}")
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
        "VlmPackageOwnershipPlanRefV1": {"package_created"},
        "VlmPackageModulePlanRefV1": {"module_created"},
        "VlmPackageImportPolicyRefV1": {"import_policy_approved"},
        "VlmPackageDependencyBoundaryRefV1": {
            "dependency_added",
            "dependency_install_allowed",
        },
        "VlmPackageEntrypointPlanRefV1": {"entrypoint_created"},
        "VlmPackageImplementationGateV1": {
            "package_creation_allowed",
            "module_creation_allowed",
            "dependency_install_allowed",
            "runtime_implementation_allowed",
            "worker_implementation_allowed",
            "provider_sdk_import_allowed",
            "model_download_allowed",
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
    tree = _parse(_CONTRACT_PATH)
    for token in _REQUIRED_GUARD_TOKENS:
        if token not in text:
            findings.append(_finding(_CONTRACT_PATH, f"missing guard token: {token}"))
    for assignment in (
        "_PACKAGE_PLAN_KINDS",
        "_MODULE_KINDS",
        "_IMPORT_POLICY_KINDS",
        "_DEPENDENCY_BOUNDARY_KINDS",
        "_ENTRYPOINT_KINDS",
        "_IMPLEMENTATION_DECISION_KINDS",
    ):
        values = _string_constants_from_assignment(tree, assignment)
        prohibited = sorted(
            value
            for value in values
            if value
            in {
                "created",
                "approved",
                "installed",
                "ready",
                "enabled",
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
    fixture = valid_vlm_package_plan_boundary_set_fixture_v1()
    validate_vlm_package_plan_boundary_set_v1(fixture)
    forbidden_detail = _contains_forbidden_fixture_data(fixture)
    if forbidden_detail is not None:
        findings.append(
            _finding(_FIXTURE_PATH, f"fixture contains forbidden data: {forbidden_detail}")
        )
    fixture_text = _read_text(_FIXTURE_PATH)
    for token in _FIXTURE_ALIGNMENT_TOKENS:
        if token not in fixture_text:
            findings.append(_finding(_FIXTURE_PATH, f"missing fixture alignment token: {token}"))
    findings.extend(_audit_inert_zephyr_vlm_skeleton())
    if os.path.isdir(_repo_path("packages/zephyr-ocr")):
        findings.append(_finding("packages/zephyr-ocr", "package directory must not exist"))
    return findings


def _audit_policy_alignment() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    doc_text = _read_text(_PACKAGE_PLAN1_DOC_PATH)
    fixture_text = _read_text(_FIXTURE_PATH)
    for token in _POLICY_ALIGNMENT_TOKENS:
        if token not in doc_text:
            findings.append(_finding(_PACKAGE_PLAN1_DOC_PATH, f"missing policy token: {token}"))
    for token in _FIXTURE_ALIGNMENT_TOKENS:
        if token not in fixture_text:
            findings.append(_finding(_FIXTURE_PATH, f"missing fixture policy token: {token}"))
    return findings


def _audit_existing_contract_test_coverage() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    contract_test_text = _read_text(_CONTRACT_TEST_PATH)
    for token in _EXISTING_TEST_COVERAGE_TOKENS:
        if token not in contract_test_text:
            findings.append(_finding(_CONTRACT_TEST_PATH, f"missing coverage token: {token}"))
    return findings


def _audit_vlm_package_plan_boundary() -> dict[str, list[dict[str, str]]]:
    return {
        "import_purity_findings": _audit_import_purity(),
        "package_plan_marker_findings": _audit_package_plan_markers(),
        "public_typed_dict_material_field_findings": _audit_typed_dict_material_fields(),
        "false_gate_guard_findings": _audit_false_gate_guards(),
        "fixture_safety_findings": _audit_fixture_safety(),
        "policy_alignment_findings": _audit_policy_alignment(),
        "existing_contract_test_coverage_findings": _audit_existing_contract_test_coverage(),
    }


def test_vlm_package_plan_boundary_audit_has_no_p1_p2_findings() -> None:
    audit = _audit_vlm_package_plan_boundary()

    assert audit == {
        "import_purity_findings": [],
        "package_plan_marker_findings": [],
        "public_typed_dict_material_field_findings": [],
        "false_gate_guard_findings": [],
        "fixture_safety_findings": [],
        "policy_alignment_findings": [],
        "existing_contract_test_coverage_findings": [],
    }


def test_vlm_package_plan_contract_import_purity() -> None:
    assert _audit_import_purity() == []


def test_vlm_package_plan_typed_dicts_do_not_define_runtime_material_fields() -> None:
    assert _audit_typed_dict_material_fields() == []


def test_vlm_package_plan_contract_has_required_false_gates_and_guards() -> None:
    assert _audit_false_gate_guards() == []


def test_vlm_package_plan_fixtures_are_planning_refs_only() -> None:
    assert _audit_fixture_safety() == []


def test_vlm_package_plan_policy_alignment_keeps_refs_separate_from_package_creation() -> None:
    assert _audit_policy_alignment() == []


def test_vlm_package_plan_existing_tests_cover_boundary_regressions() -> None:
    assert _audit_existing_contract_test_coverage() == []


def test_vlm_package_plan_boundary_audit_scans_required_files() -> None:
    missing = [path for path in _REQUIRED_SCAN_PATHS if not os.path.exists(_repo_path(path))]

    assert missing == []
