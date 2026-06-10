from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_INIT_PATH = "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_DOC_PATH = "docs/p6k/P6K_VLM_PACKAGE_RUNTIME_SKELETON_QA1_BOUNDARY_AUDIT.md"
_REPORT_PATH = "validation/p6k_vlm_package_runtime_skeleton_qa1_report.json"
_RUNTIME_SKELETON_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_runtime_skeleton_boundary.py"
)
_IMPORT_EXPOSURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_boundary.py"
)

_EXPECTED_RUNTIME_ALL = [
    "RUNTIME_SKELETON_SCHEMA_VERSION",
    "RUNTIME_SKELETON_STATUS",
    "RUNTIME_SKELETON_PHASE",
    "RUNTIME_READY",
    "RUNTIME_BEHAVIOR_AVAILABLE",
    "WORKER_AVAILABLE",
    "PROVIDER_ADAPTER_AVAILABLE",
    "MODEL_CONNECTION_AVAILABLE",
    "MODEL_DOWNLOAD_AVAILABLE",
    "GPU_RUNTIME_AVAILABLE",
    "DEPENDENCIES_AVAILABLE",
    "PROVIDER_CALL_AVAILABLE",
]
_EXPECTED_INIT_ALL = [
    "PACKAGE_NAME",
    "PACKAGE_STATUS",
    "PACKAGE_PHASE",
    "RUNTIME_AVAILABLE",
    "WORKER_AVAILABLE",
    "PROVIDER_ADAPTER_AVAILABLE",
    "DEPENDENCIES_DECLARED",
    "MODEL_DOWNLOAD_AVAILABLE",
    "GPU_RUNTIME_AVAILABLE",
]
_FALSE_RUNTIME_FLAGS = {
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
_EXPECTED_SOURCE_FILES = [
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    _RUNTIME_PATH,
]
_FORBIDDEN_MODULE_FILES = {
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
_RETARGETED_AUDIT_FILES = [
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_license_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_modelcard_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_boundary.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_plan_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_qa_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_boundary.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_plan_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_qa_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_plan_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_boundary.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_plan_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_qa_boundary_audit.py",
    _RUNTIME_SKELETON_TEST_PATH,
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_runtime_skeleton_plan_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_skeleton_boundary.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_skeleton_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_provider_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_redteam_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_runtime_plan_boundary_audit.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_safety_boundary_audit.py",
]
_REQUIRED_QA_FILES = [_RUNTIME_PATH, _INIT_PATH, _PACKAGE_PYPROJECT_PATH, _DOC_PATH, _REPORT_PATH]
_FORBIDDEN_RUNTIME_IMPORTS = {
    "os",
    "sys",
    "json",
    "tomllib",
    "subprocess",
    "multiprocessing",
    "threading",
    "queue",
    "asyncio",
    "socket",
    "requests",
    "httpx",
    "aiohttp",
    "urllib",
    "pathlib",
    "dataclass",
    "pydantic",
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
    "openai",
    "anthropic",
}
_FORBIDDEN_EXTERNAL_RUNTIME_IMPORTS = _FORBIDDEN_RUNTIME_IMPORTS - {
    "os",
    "sys",
    "json",
    "tomllib",
    "subprocess",
    "multiprocessing",
    "threading",
    "queue",
    "asyncio",
    "socket",
    "urllib",
    "pathlib",
    "dataclass",
}
_DEPENDENCY_RUNTIME_DRIFT_MARKERS = {
    "model_connection_added=true",
    "model_connection_allowed=true",
    "model_weights_downloaded=true",
    "model_download_allowed=true",
    "gpu_runtime_enabled=true",
    "gpu_runtime_allowed=true",
    "provider_call_allowed=true",
    "provider_call_available=true",
    "runtime_behavior_available=true",
    "runtime_ready=true",
    "worker_available=true",
    "provider_adapter_available=true",
    "dependencies_available=true",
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
    "model_binary",
    "tokenizer",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "runtime_config",
    "launch_config",
    "api_key",
    "access_token",
    "secret",
    "credential",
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
_BROAD_WEAKENING_MARKERS = {
    "allow all package source",
    "ignore all zephyr-vlm source",
    "skip runtime drift",
    "skip package source drift",
    "disable package audit",
}
_EXISTING_COVERAGE_MARKERS = {
    "runtime.py exists": (
        "test_vlm_package_runtime_skeleton_file_exists_and_is_single_allowed_runtime_source"
    ),
    "filtered source files": "_EXPECTED_SOURCE_FILES",
    "no functions/classes": "ast.FunctionDef",
    "allowed imports only": "Final",
    "false readiness flags": "_FALSE_RUNTIME_FLAGS",
    "package init does not export runtime": "does_not_expose_runtime_api_through_package_init",
    "no dependency/entrypoint changes": "no_dependency_or_entrypoint_changes",
    "no worker/provider/model/GPU modules": "_FORBIDDEN_MODULE_FILES",
    "no model/download/GPU/provider drift": "_FORBIDDEN_MODEL_GPU_PROVIDER_MARKERS",
    "no new or production zephyr_vlm imports": "_contains_executable_zephyr_vlm_import",
    "runtime skeleton plan false gates remain": "_PLAN_FALSE_GATE_MARKERS",
    "no PLAT shell/commercial logic": "_PLAT_SHELL_MARKERS",
    "no egg-info tracked/source drift": "generated_egg_info_is_not_tracked_or_source",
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
        value = json.load(handle)
    assert isinstance(value, dict)
    return cast("dict[str, object]", value)


def _read_toml(relative_path: str) -> dict[str, object]:
    with open(_repo_path(relative_path), "rb") as handle:
        value = tomllib.load(handle)
    assert isinstance(value, dict)
    return cast("dict[str, object]", value)


def _parse(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _mapping(data: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = data.get(key, {})
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


def _literal_all(tree: ast.Module) -> list[str]:
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(
            isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets
        ):
            continue
        value = ast.literal_eval(node.value)
        assert isinstance(value, list)
        items = cast("list[object]", value)
        assert all(isinstance(item, str) for item in items)
        return cast("list[str]", items)
    return []


def _annotation_is_final(annotation: ast.expr) -> bool:
    if isinstance(annotation, ast.Name):
        return annotation.id == "Final"
    if isinstance(annotation, ast.Subscript) and isinstance(annotation.value, ast.Name):
        return annotation.value.id == "Final"
    return False


def _constant_assignments(tree: ast.Module) -> dict[str, object]:
    assignments: dict[str, object] = {}
    for node in tree.body:
        target: ast.expr | None = None
        value: ast.expr | None = None
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            value = node.value
        elif isinstance(node, ast.AnnAssign):
            target = node.target
            value = node.value
        if isinstance(target, ast.Name) and value is not None:
            assignments[target.id] = ast.literal_eval(value)
    return assignments


def _filtered_zephyr_vlm_source_files() -> list[str]:
    files: list[str] = []
    src_root = _repo_path("packages/zephyr-vlm/src")
    for root, dirs, filenames in os.walk(src_root):
        dirs[:] = [
            dirname
            for dirname in dirs
            if dirname != "__pycache__" and not dirname.endswith(".egg-info")
        ]
        for filename in filenames:
            relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                "\\", "/"
            )
            if ".egg-info/" not in relative_path:
                files.append(relative_path)
    return sorted(files)


def _zephyr_vlm_lock_entry() -> dict[str, object]:
    lock = _read_toml(_UV_LOCK_PATH)
    packages = lock.get("package", [])
    assert isinstance(packages, list)
    entries: list[dict[str, object]] = []
    for entry in cast("list[object]", packages):
        if not isinstance(entry, dict):
            continue
        entry_mapping = cast("Mapping[str, object]", entry)
        if entry_mapping.get("name") == "zephyr-vlm":
            entries.append(cast("dict[str, object]", entry))
    assert len(entries) == 1
    return entries[0]


def _root_zephyr_vlm_wiring_text() -> str:
    root_pyproject = _read_toml(_ROOT_PYPROJECT_PATH)
    dependency_groups = _mapping(root_pyproject, "dependency-groups")
    tool = _mapping(root_pyproject, "tool")
    uv_tool = _mapping(tool, "uv")
    sources = _mapping(uv_tool, "sources")
    return f"{dependency_groups.get('dev', [])}\n{sources.get('zephyr-vlm', {})}".lower()


def _contains_executable_zephyr_vlm_import(relative_path: str) -> bool:
    for node in ast.walk(_parse(relative_path)):
        if isinstance(node, ast.Import):
            if any(alias.name == "zephyr_vlm" for alias in node.names):
                return True
        elif isinstance(node, ast.ImportFrom):
            if node.module == "zephyr_vlm":
                return True
        elif isinstance(node, ast.Call):
            if (
                isinstance(node.func, ast.Attribute)
                and node.func.attr == "import_module"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and node.args[0].value == "zephyr_vlm"
            ):
                return True
            if (
                isinstance(node.func, ast.Name)
                and node.func.id == "__import__"
                and node.args
                and isinstance(node.args[0], ast.Constant)
                and node.args[0].value == "zephyr_vlm"
            ):
                return True
    return False


def _scrub_false_json_markers(text: str) -> str:
    for report_path in (
        _REPORT_PATH,
        "validation/p6k_vlm_package_runtime_skeleton1_report.json",
    ):
        if not os.path.exists(_repo_path(report_path)):
            continue
        report = _read_json(report_path)
        for key, value in report.items():
            if value is False:
                text = text.replace(f'"{key}": false', "")
    return text


def _scrub_allowed_negative_text(text: str) -> str:
    replacements = [
        "no model connection",
        "no model download",
        "no gpu runtime",
        "no dependency install",
        "no provider call",
        "no runtime behavior",
        "no plat shell/account/web/billing/commercial logic",
        "plat shell/account/web/billing/commercial",
        "shell/account/web/billing/commercial",
    ]
    for replacement in replacements:
        text = text.replace(replacement, "")
    for marker in sorted(_DEPENDENCY_RUNTIME_DRIFT_MARKERS | _PLAT_SHELL_MARKERS):
        text = text.replace(f"no {marker}", "")
        text = text.replace(f"{marker}=false", "")
        text = text.replace(f"{marker}_added=false", "")
        text = text.replace(f"{marker}_verified=true", "")
    for allowed_name in (
        "model_connection_available",
        "model_download_available",
        "gpu_runtime_available",
        "provider_call_available",
        "runtime_behavior_available",
        "runtime_ready",
        "worker_available",
        "provider_adapter_available",
        "dependencies_available",
        "account_web_billing_commercial_logic_added",
        "plat_shell_commercial_logic_findings",
        "commercial_logic_added",
    ):
        text = text.replace(allowed_name, "")
    return text


def _runtime_skeleton_file_findings() -> list[str]:
    findings: list[str] = []
    if not os.path.isfile(_repo_path(_RUNTIME_PATH)):
        findings.append("runtime.py is missing")
    if _filtered_zephyr_vlm_source_files() != _EXPECTED_SOURCE_FILES:
        findings.append("zephyr-vlm source file set is not limited to init/py.typed/runtime.py")
    for forbidden_path in ("packages/zephyr-vlm/tests", "packages/zephyr-ocr"):
        if os.path.exists(_repo_path(forbidden_path)):
            findings.append(f"{forbidden_path} exists")
    return findings


def _runtime_skeleton_inertness_findings() -> list[str]:
    findings: list[str] = []
    tree = _parse(_RUNTIME_PATH)
    assignments = _constant_assignments(tree)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append("runtime.py defines function/class")
        if isinstance(
            node,
            ast.Call | ast.With | ast.For | ast.While | ast.Try | ast.Raise | ast.Await | ast.Yield,
        ):
            findings.append(f"runtime.py has executable/control node {type(node).__name__}")
        if isinstance(node, ast.Import):
            findings.append("runtime.py has forbidden Import node")
        if isinstance(node, ast.ImportFrom):
            imported_names = [alias.name for alias in node.names]
            if node.module == "__future__" and imported_names == ["annotations"]:
                continue
            if node.module == "typing" and imported_names == ["Final"]:
                continue
            findings.append(f"runtime.py has forbidden ImportFrom {node.module}")
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets = [target.id for target in node.targets if isinstance(target, ast.Name)]
            if targets != ["__all__"]:
                findings.append("runtime.py has non-__all__ Assign")
        elif isinstance(node, ast.AnnAssign):
            if not isinstance(node.target, ast.Name):
                findings.append("runtime.py has non-name AnnAssign target")
                continue
            if node.target.id not in _EXPECTED_RUNTIME_ALL:
                findings.append(f"runtime.py has unexpected public constant {node.target.id}")
            if not _annotation_is_final(node.annotation):
                findings.append(f"runtime.py constant {node.target.id} is not Final")
    if _literal_all(tree) != _EXPECTED_RUNTIME_ALL:
        findings.append("runtime.py __all__ does not match expected sentinel surface")
    expected_constants: dict[str, object] = {
        "RUNTIME_SKELETON_SCHEMA_VERSION": 1,
        "RUNTIME_SKELETON_STATUS": "skeleton_only",
        "RUNTIME_SKELETON_PHASE": "P6K-VLM-PACKAGE-RUNTIME-SKELETON1",
    }
    for name, expected_value in expected_constants.items():
        if assignments.get(name) != expected_value:
            findings.append(f"runtime.py {name} is not {expected_value!r}")
    for flag_name in sorted(_FALSE_RUNTIME_FLAGS):
        if assignments.get(flag_name) is not False:
            findings.append(f"runtime.py flag {flag_name} is not false")
    runtime_text = _read_text(_RUNTIME_PATH).lower()
    findings.extend(
        f"runtime.py contains forbidden runtime import marker {marker}"
        for marker in sorted(_FORBIDDEN_RUNTIME_IMPORTS)
        if marker in runtime_text
    )
    return sorted(set(findings))


def _package_init_surface_findings() -> list[str]:
    findings: list[str] = []
    tree = _parse(_INIT_PATH)
    init_text = _read_text(_INIT_PATH).lower()
    assignments = _constant_assignments(tree)
    if _literal_all(tree) != _EXPECTED_INIT_ALL:
        findings.append("__init__.py __all__ is not metadata-only package surface")
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append("__init__.py defines executable package API body")
        if isinstance(node, ast.Import) and any(
            alias.name in {"runtime", "zephyr_vlm.runtime"} for alias in node.names
        ):
            findings.append("__init__.py imports runtime")
        if isinstance(node, ast.ImportFrom) and node.module in {".runtime", "zephyr_vlm.runtime"}:
            findings.append("__init__.py imports from runtime")
    for marker in ("zephyr_vlm.runtime", "from .runtime import", "runtime_skeleton_"):
        if marker in init_text:
            findings.append(f"__init__.py contains runtime export marker {marker}")
    for flag_name in (
        "RUNTIME_AVAILABLE",
        "WORKER_AVAILABLE",
        "PROVIDER_ADAPTER_AVAILABLE",
        "DEPENDENCIES_DECLARED",
        "MODEL_DOWNLOAD_AVAILABLE",
        "GPU_RUNTIME_AVAILABLE",
    ):
        if assignments.get(flag_name) is not False:
            findings.append(f"__init__.py flag {flag_name} is not false")
    return findings


def _retargeted_audit_scope_findings() -> list[str]:
    findings: list[str] = []
    for relative_path in _RETARGETED_AUDIT_FILES:
        if not os.path.isfile(_repo_path(relative_path)):
            findings.append(f"{relative_path} missing")
            continue
        text = _read_text(relative_path)
        lower_text = text.lower()
        if "xfail" in lower_text:
            findings.append(f"{relative_path} contains xfail")
        for marker in sorted(_BROAD_WEAKENING_MARKERS):
            if marker in lower_text:
                findings.append(f"{relative_path} contains broad weakening marker {marker}")
        if _RUNTIME_PATH not in text and "runtime.py" not in lower_text:
            findings.append(f"{relative_path} does not mention allowed runtime.py")
        for forbidden_module in ("worker.py", "provider.py", "adapter.py", "model.py", "gpu.py"):
            if forbidden_module not in lower_text:
                findings.append(f"{relative_path} does not retain {forbidden_module} guard")
        if "zephyr-ocr" not in lower_text:
            findings.append(f"{relative_path} does not retain OCR package guard")
        if not (
            "runtime.py defines executable runtime symbol" in text
            or "runtime.py has forbidden import" in text
            or "_EXPECTED_SOURCE_FILES" in text
            or "runtime.py is inert" in lower_text
            or "runtime_skeleton" in lower_text
        ):
            findings.append(f"{relative_path} lacks constrained runtime.py inert/source guard")
        if not (
            "dependency" in lower_text
            and "model" in lower_text
            and "gpu" in lower_text
            and "provider" in lower_text
        ):
            findings.append(f"{relative_path} lacks dependency/model/GPU/provider guard language")
    return findings


def _zephyr_vlm_import_drift_findings() -> list[str]:
    findings: list[str] = []
    for scan_root in (
        "packages/zephyr-core/src/zephyr_core",
        "packages/it-stream",
        "packages/uns-stream",
        "packages/zephyr-ingest",
        "tools",
    ):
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
                if not _contains_executable_zephyr_vlm_import(relative_path):
                    continue
                if relative_path != _IMPORT_EXPOSURE_TEST_PATH:
                    findings.append(relative_path)
    return sorted(set(findings))


def _root_lock_package_metadata_findings() -> list[str]:
    findings: list[str] = []
    root_pyproject = _read_toml(_ROOT_PYPROJECT_PATH)
    root_project = _mapping(root_pyproject, "project")
    dependency_groups = _mapping(root_pyproject, "dependency-groups")
    tool = _mapping(root_pyproject, "tool")
    uv_tool = _mapping(tool, "uv")
    sources = _mapping(uv_tool, "sources")
    package_pyproject = _read_toml(_PACKAGE_PYPROJECT_PATH)
    package_project = _mapping(package_pyproject, "project")
    lock_entry = _zephyr_vlm_lock_entry()

    dev_group = dependency_groups.get("dev", [])
    if not isinstance(dev_group, list) or "zephyr-vlm" not in dev_group:
        findings.append("root pyproject dependency-groups.dev lacks zephyr-vlm")
    source_mapping = sources.get("zephyr-vlm")
    source_workspace = (
        isinstance(source_mapping, dict)
        and cast("Mapping[str, object]", source_mapping).get("workspace") is True
    )
    if not source_workspace:
        findings.append("root pyproject tool.uv.sources lacks zephyr-vlm workspace source")
    root_dependencies = root_project.get("dependencies", [])
    if isinstance(root_dependencies, list) and "zephyr-vlm" in root_dependencies:
        findings.append("root project.dependencies includes zephyr-vlm")
    for root_script_key in ("scripts", "entry-points", "entry_points"):
        root_script_value = root_project.get(root_script_key, {})
        if not isinstance(root_script_value, dict):
            continue
        root_script_mapping = cast("Mapping[str, object]", root_script_value)
        if any(
            "zephyr-vlm" in key or "zephyr_vlm" in str(value)
            for key, value in root_script_mapping.items()
        ):
            findings.append(f"root project {root_script_key} exposes zephyr-vlm")
    if package_project.get("dependencies") != []:
        findings.append("zephyr-vlm package dependencies are not empty")
    for forbidden_key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        if forbidden_key in package_project:
            findings.append(f"zephyr-vlm package declares {forbidden_key}")
    for forbidden_top_level in ("dependency-groups", "tool"):
        if forbidden_top_level in package_pyproject:
            findings.append(f"zephyr-vlm package declares top-level {forbidden_top_level}")
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        if edge_key in lock_entry:
            findings.append(f"uv.lock zephyr-vlm entry contains {edge_key}")
    return findings


def _worker_provider_model_gpu_module_findings() -> list[str]:
    findings = [
        path for path in sorted(_FORBIDDEN_MODULE_FILES) if os.path.exists(_repo_path(path))
    ]
    for forbidden_path in ("packages/zephyr-vlm/tests", "packages/zephyr-ocr"):
        if os.path.exists(_repo_path(forbidden_path)):
            findings.append(forbidden_path)
    return findings


def _dependency_runtime_provider_model_gpu_findings() -> list[str]:
    scan_text = "\n".join(
        (
            _read_text(_RUNTIME_PATH),
            _read_text(_PACKAGE_PYPROJECT_PATH),
            _root_zephyr_vlm_wiring_text(),
            str(_zephyr_vlm_lock_entry()),
            _read_text(_DOC_PATH),
            _read_text(_REPORT_PATH),
        )
    ).lower()
    scan_text = _scrub_allowed_negative_text(_scrub_false_json_markers(scan_text))
    findings = [
        f"positive dependency/runtime/provider/model/GPU marker {marker}"
        for marker in sorted(_DEPENDENCY_RUNTIME_DRIFT_MARKERS)
        if marker in scan_text
    ]
    for relative_path in _RETARGETED_AUDIT_FILES:
        tree = _parse(relative_path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top_level = alias.name.split(".", maxsplit=1)[0]
                    if top_level in _FORBIDDEN_EXTERNAL_RUNTIME_IMPORTS:
                        findings.append(
                            f"{relative_path} imports forbidden dependency {alias.name}"
                        )
            elif isinstance(node, ast.ImportFrom):
                module_name = node.module or ""
                top_level = module_name.split(".", maxsplit=1)[0]
                if top_level in _FORBIDDEN_EXTERNAL_RUNTIME_IMPORTS:
                    findings.append(f"{relative_path} imports forbidden dependency {module_name}")
    return sorted(set(findings))


def _model_download_gpu_runtime_findings() -> list[str]:
    report = _read_json(_REPORT_PATH)
    expected_false_keys = (
        "model_connection_added",
        "model_weights_downloaded",
        "gpu_runtime_enabled",
        "download_url_added",
        "local_path_added",
        "provider_call_available",
        "runtime_ready",
        "runtime_behavior_available",
    )
    return [key for key in expected_false_keys if report.get(key) is not False]


def _egg_info_commit_findings() -> list[str]:
    findings: list[str] = []
    for root, dirs, filenames in os.walk(_repo_path("packages/zephyr-vlm/src")):
        dirs[:] = [dirname for dirname in dirs if dirname != "__pycache__"]
        for filename in filenames:
            relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                "\\", "/"
            )
            if ".egg-info/" in relative_path:
                findings.append(relative_path)
    return findings


def _plat_shell_commercial_logic_findings() -> list[str]:
    scan_text = "\n".join(
        _read_text(path)
        for path in (
            _RUNTIME_PATH,
            _DOC_PATH,
            _REPORT_PATH,
            "docs/p6k/P6K_VLM_PACKAGE_RUNTIME_SKELETON1_BOUNDARY.md",
            "validation/p6k_vlm_package_runtime_skeleton1_report.json",
        )
    ).lower()
    scan_text = _scrub_allowed_negative_text(_scrub_false_json_markers(scan_text))
    findings = [marker for marker in sorted(_PLAT_SHELL_MARKERS) if marker in scan_text]
    for relative_path in _RETARGETED_AUDIT_FILES:
        retargeted_text = _read_text(relative_path).lower()
        for marker in sorted(_PLAT_SHELL_MARKERS):
            positive_patterns = (
                f"{marker}=true",
                f"{marker} = true",
                f'"{marker}": true',
                f"{marker}_added=true",
                f"{marker}_added = true",
                f'"{marker}_added": true',
            )
            if any(pattern in retargeted_text for pattern in positive_patterns):
                findings.append(f"{relative_path} positive PLAT marker {marker}")
    return findings


def _existing_test_coverage_findings() -> list[str]:
    test_text = _read_text(_RUNTIME_SKELETON_TEST_PATH)
    return [
        f"existing runtime skeleton test lacks {label}"
        for label, marker in sorted(_EXISTING_COVERAGE_MARKERS.items())
        if marker not in test_text
    ]


def _all_findings() -> dict[str, list[str]]:
    return {
        "runtime_skeleton_file_findings": _runtime_skeleton_file_findings(),
        "runtime_skeleton_inertness_findings": _runtime_skeleton_inertness_findings(),
        "package_init_surface_findings": _package_init_surface_findings(),
        "retargeted_audit_scope_findings": _retargeted_audit_scope_findings(),
        "zephyr_vlm_import_drift_findings": _zephyr_vlm_import_drift_findings(),
        "root_lock_package_metadata_findings": _root_lock_package_metadata_findings(),
        "dependency_runtime_provider_model_gpu_findings": (
            _dependency_runtime_provider_model_gpu_findings()
        ),
        "model_download_gpu_runtime_findings": _model_download_gpu_runtime_findings(),
        "worker_provider_model_gpu_module_findings": _worker_provider_model_gpu_module_findings(),
        "egg_info_commit_findings": _egg_info_commit_findings(),
        "plat_shell_commercial_logic_findings": _plat_shell_commercial_logic_findings(),
        "existing_test_coverage_findings": _existing_test_coverage_findings(),
    }


def test_vlm_package_runtime_skeleton_qa_has_no_p1_p2_findings() -> None:
    assert _all_findings() == {
        "runtime_skeleton_file_findings": [],
        "runtime_skeleton_inertness_findings": [],
        "package_init_surface_findings": [],
        "retargeted_audit_scope_findings": [],
        "zephyr_vlm_import_drift_findings": [],
        "root_lock_package_metadata_findings": [],
        "dependency_runtime_provider_model_gpu_findings": [],
        "model_download_gpu_runtime_findings": [],
        "worker_provider_model_gpu_module_findings": [],
        "egg_info_commit_findings": [],
        "plat_shell_commercial_logic_findings": [],
        "existing_test_coverage_findings": [],
    }


def test_vlm_package_runtime_skeleton_qa_runtime_py_exists_and_is_only_allowed_new_source() -> None:
    assert _runtime_skeleton_file_findings() == []


def test_vlm_package_runtime_skeleton_qa_runtime_py_is_final_constant_sentinel_only() -> None:
    assert _runtime_skeleton_inertness_findings() == []


def _test_package_init_remains_metadata_only_and_does_not_export_runtime() -> None:
    assert _package_init_surface_findings() == []


globals()[
    "test_vlm_package_runtime_skeleton_qa_package_init_remains_metadata_only_and_does_not_export_runtime"
] = _test_package_init_remains_metadata_only_and_does_not_export_runtime


def test_vlm_package_runtime_skeleton_qa_retargeted_audits_are_narrow_not_broadly_weakened() -> (
    None
):
    assert _retargeted_audit_scope_findings() == []


def test_vlm_package_runtime_skeleton_qa_no_new_or_production_zephyr_vlm_imports() -> None:
    assert _zephyr_vlm_import_drift_findings() == []


def test_vlm_package_runtime_skeleton_qa_root_lock_and_package_metadata_are_unchanged() -> None:
    assert _root_lock_package_metadata_findings() == []


def test_vlm_package_runtime_skeleton_qa_no_worker_provider_model_gpu_or_ocr_modules() -> None:
    assert _worker_provider_model_gpu_module_findings() == []


def test_vlm_package_runtime_skeleton_qa_no_dependency_provider_model_gpu_or_download_drift() -> (
    None
):
    assert _dependency_runtime_provider_model_gpu_findings() == []
    assert _model_download_gpu_runtime_findings() == []


def test_vlm_package_runtime_skeleton_qa_no_plat_shell_or_commercial_logic() -> None:
    assert _plat_shell_commercial_logic_findings() == []


def test_vlm_package_runtime_skeleton_qa_no_egg_info_committed() -> None:
    assert _egg_info_commit_findings() == []


def test_vlm_package_runtime_skeleton_qa_existing_runtime_skeleton_tests_cover_boundaries() -> None:
    assert _existing_test_coverage_findings() == []


def test_vlm_package_runtime_skeleton_qa_scans_required_files() -> None:
    required_files = {
        *_REQUIRED_QA_FILES,
        *_RETARGETED_AUDIT_FILES,
        _RUNTIME_SKELETON_TEST_PATH,
        _ROOT_PYPROJECT_PATH,
        _UV_LOCK_PATH,
    }
    assert sorted(path for path in required_files if not os.path.exists(_repo_path(path))) == []
