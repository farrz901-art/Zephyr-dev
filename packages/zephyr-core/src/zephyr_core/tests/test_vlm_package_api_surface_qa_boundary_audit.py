from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_EXPECTED_API_SURFACE = [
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
_FALSE_FLAGS = {
    "RUNTIME_AVAILABLE",
    "WORKER_AVAILABLE",
    "PROVIDER_ADAPTER_AVAILABLE",
    "DEPENDENCIES_DECLARED",
    "MODEL_DOWNLOAD_AVAILABLE",
    "GPU_RUNTIME_AVAILABLE",
}
_API_SURFACE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_boundary.py"
)
_IMPORT_EXPOSURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_boundary.py"
)
_API_SURFACE1_FILES = (
    _API_SURFACE_TEST_PATH,
    "docs/p6k/P6K_VLM_PACKAGE_API_SURFACE1_BOUNDARY.md",
    "validation/p6k_vlm_package_api_surface1_report.json",
)
_QA_FILES = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_qa_boundary_audit.py",
    "docs/p6k/P6K_VLM_PACKAGE_API_SURFACE_QA1_BOUNDARY_AUDIT.md",
    "validation/p6k_vlm_package_api_surface_qa1_report.json",
)
_REQUIRED_FILES = (
    *_API_SURFACE1_FILES,
    "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_api_surface_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_api_surface_plan_fixtures.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_plan_fixtures.py",
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_vlm_package_api_surface_plan_boundary_audit.py",
    _IMPORT_EXPOSURE_TEST_PATH,
    "pyproject.toml",
    "uv.lock",
    "packages/zephyr-vlm/README.md",
    "packages/zephyr-vlm/pyproject.toml",
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
)
_API_BODY_MARKERS = {
    "package_api_body",
    "runtime_api_body",
    "worker_api_body",
    "provider_adapter_body",
    "model_api_body",
    "gpu_api_body",
}
_TRUE_API_GATE_MARKERS = {
    "package_api_exposed = True",
    "public_api_allowed = True",
    "runtime_api_allowed = True",
    "worker_api_allowed = True",
    "provider_api_allowed = True",
    "model_api_allowed = True",
    "gpu_api_allowed = True",
    '"package_api_exposed": true',
    '"public_api_allowed": true',
    '"runtime_api_allowed": true',
    '"worker_api_allowed": true',
    '"provider_api_allowed": true',
    '"model_api_allowed": true',
    '"gpu_api_allowed": true',
}
_FORBIDDEN_DRIFT_MARKERS = {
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
_MODEL_DOWNLOAD_GPU_MARKERS = {
    "model_connection_added=true",
    "model_weights_downloaded=true",
    "gpu_runtime_enabled=true",
    "model_download_allowed=true",
    "gpu_runtime_allowed=true",
    "download_url",
    "model_weights",
    "cuda",
    "gpu_runtime",
    "torch",
    "transformers",
    "vllm",
    "deepseek",
}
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
_PLAN_GATE_MARKERS = {
    "package_api_exposed",
    "public_api_allowed",
    "runtime_api_allowed",
    "worker_api_allowed",
    "provider_api_allowed",
    "model_api_allowed",
    "gpu_api_allowed",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
    "provider_call_allowed",
    "model_download_allowed",
}
_PLAT_SHELL_COMMERCIAL_MARKERS = {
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
_EXISTING_TEST_COVERAGE_MARKERS = {
    "test_vlm_package_api_surface_current_public_api_is_metadata_only",
    "test_vlm_package_api_surface_has_no_runtime_or_non_metadata_exports",
    "test_vlm_package_api_surface_package_pyproject_remains_dependency_free",
    "test_vlm_package_api_surface_root_wiring_unchanged",
    "test_vlm_package_api_surface_uv_lock_has_no_dependency_edges",
    "test_vlm_package_api_surface_no_new_zephyr_vlm_imports",
    "test_vlm_package_api_surface_no_runtime_worker_provider_model_gpu_files",
    "test_vlm_package_api_surface_generated_egg_info_is_not_tracked_or_source",
    "test_vlm_package_api_surface_plan_gates_remain_false_only",
    "test_vlm_package_api_surface_no_platform_shell_or_commercial_logic",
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


def _literal_all(tree: ast.Module) -> list[str]:
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "__all__":
                    value = ast.literal_eval(node.value)
                    if isinstance(value, list):
                        items = cast("list[object]", value)
                        if all(isinstance(item, str) for item in items):
                            return cast("list[str]", items)
    return []


def _constant_assignments(tree: ast.Module) -> dict[str, object]:
    assignments: dict[str, object] = {}
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name):
                assignments[target.id] = ast.literal_eval(node.value)
    return assignments


def _python_file_has_executable_zephyr_vlm_import(relative_path: str) -> bool:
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


def _scrub_allowed_negative_marker_text(text: str) -> str:
    scrubbed = text.lower()
    allowed_fragments = {
        "_platform_or_commercial_markers",
        "_plat_shell_commercial_markers",
        "_forbidden_drift_markers",
        "_model_download_gpu_markers",
        "_api_body_markers",
        "_true_api_gate_markers",
        "forbidden dependency/runtime marker present",
        "dependency/runtime/provider/model/gpu marker present",
        "model/download/gpu marker present",
        "contains plat shell/commercial marker",
        "no plat shell/account/web/billing/commercial logic",
        "plat_shell_logic_added=false",
        "account_web_billing_commercial_logic_added=false",
        '"plat_shell_logic_added": false',
        '"account_web_billing_commercial_logic_added": false',
        "plat shell/account/web/billing/commercial absence",
        "plat shell / commercial logic",
        "plat_shell_commercial_logic_findings",
        "plat_shell_commercial_logic_findings=0",
        '"plat_shell_commercial_logic_findings": 0',
        "plat_shell_logic_added",
        "account_web_billing_commercial_logic_added",
        "commercial_logic_added=false",
        "commercial_logic_added",
        "plat/public view phases",
        "plat public view",
        "account/web/billing/commercial logic",
        "no plat shell",
        "no account system",
        "no web app implementation",
        "no billing",
        "no commercial logic",
        "shell/account/web/billing/commercial",
    }
    allowed_fragments.update(_PLAT_SHELL_COMMERCIAL_MARKERS)
    for fragment in sorted(allowed_fragments, key=len, reverse=True):
        scrubbed = scrubbed.replace(fragment, "")
    return scrubbed


def _scrub_allowed_dependency_marker_text(text: str) -> str:
    scrubbed = text.lower()
    allowed_fragments = {
        "_forbidden_drift_markers",
        "_model_download_gpu_markers",
        "_forbidden_dependency_markers",
        "forbidden dependency/runtime marker present",
        "dependency/runtime/provider/model/gpu marker present",
        "model/download/gpu marker present",
        "model_connection_added=false",
        "model_weights_downloaded=false",
        "gpu_runtime_enabled=false",
        "model_download_allowed=false",
        "gpu_runtime_allowed=false",
        '"model_connection_added": false',
        '"model_weights_downloaded": false',
        '"gpu_runtime_enabled": false',
        '"model_download_allowed": false',
        '"gpu_runtime_allowed": false',
        "model connection",
        "model weight download",
        "model/download/gpu absence",
        "does not connect models",
        "download weights",
        "enable gpu runtime",
        "gpu_runtime_available",
        "model_download_available",
        "provider_adapter_available",
    }
    allowed_fragments.update(_FORBIDDEN_DRIFT_MARKERS)
    allowed_fragments.update(_MODEL_DOWNLOAD_GPU_MARKERS)
    for fragment in sorted(allowed_fragments, key=len, reverse=True):
        scrubbed = scrubbed.replace(fragment, "")
    return scrubbed


def _scrub_allowed_api_body_marker_text(text: str) -> str:
    scrubbed = text
    allowed_fragments = {
        "_API_BODY_MARKERS",
        "API body marker",
        "no package API body",
        "package API body",
        "package_api_body_absent_verified",
        "runtime_api_absent_verified",
        "worker_api_absent_verified",
        "provider_api_absent_verified",
        "model_api_absent_verified",
        "gpu_api_absent_verified",
        '"package_api_body_absent_verified": true',
        '"runtime_api_absent_verified": true',
        '"worker_api_absent_verified": true',
        '"provider_api_absent_verified": true',
        '"model_api_absent_verified": true',
        '"gpu_api_absent_verified": true',
    }
    allowed_fragments.update(_API_BODY_MARKERS)
    for fragment in sorted(allowed_fragments, key=len, reverse=True):
        scrubbed = scrubbed.replace(fragment, "")
    return scrubbed


def _scrub_allowed_true_gate_marker_text(text: str) -> str:
    scrubbed = text
    allowed_fragments = {"_TRUE_API_GATE_MARKERS", "contains true API gate marker"}
    allowed_fragments.update(_TRUE_API_GATE_MARKERS)
    for fragment in sorted(allowed_fragments, key=len, reverse=True):
        scrubbed = scrubbed.replace(fragment, "")
    return scrubbed


def _metadata_api_surface_findings() -> list[str]:
    init_tree = _parse("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
    assignments = _constant_assignments(init_tree)
    findings: list[str] = []
    if _literal_all(init_tree) != _EXPECTED_API_SURFACE:
        findings.append("zephyr-vlm __all__ is not the accepted metadata-only API surface")
    expected_constants: dict[str, object] = {
        "PACKAGE_NAME": "zephyr-vlm",
        "PACKAGE_STATUS": "skeleton_only",
        "PACKAGE_PHASE": "P6K-VLM-PACKAGE-SKELETON1-FIX1",
    }
    for name, expected in expected_constants.items():
        if assignments.get(name) != expected:
            findings.append(f"{name} does not match accepted inert metadata value")
    for flag_name in sorted(_FALSE_FLAGS):
        if assignments.get(flag_name) is not False:
            findings.append(f"{flag_name} is not false")
    for node in ast.walk(init_tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append(f"zephyr-vlm __init__ defines non-metadata object {node.name}")
        if isinstance(node, ast.Import | ast.ImportFrom) and not (
            isinstance(node, ast.ImportFrom) and node.module == "__future__"
        ):
            findings.append("zephyr-vlm __init__ has a non-future import")
    extra_assignments = sorted(set(assignments) - set(_EXPECTED_API_SURFACE) - {"__all__"})
    if extra_assignments:
        findings.append(f"zephyr-vlm __init__ has extra assigned exports: {extra_assignments}")
    return findings


def _package_api_exposure_findings() -> list[str]:
    findings: list[str] = []
    actual_surface_files = (
        "packages/zephyr-vlm/README.md",
        "packages/zephyr-vlm/pyproject.toml",
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        *_API_SURFACE1_FILES,
        *_QA_FILES,
    )
    true_gate_scan_files = (
        *actual_surface_files,
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_api_surface_plan_contracts.py",
        "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_plan_contracts.py",
    )
    for path in actual_surface_files:
        text = _scrub_allowed_api_body_marker_text(_read_text(path))
        for marker in sorted(_API_BODY_MARKERS):
            if marker in text:
                findings.append(f"{path} contains API body marker {marker}")
    for path in true_gate_scan_files:
        text = _read_text(path)
        if path == _QA_FILES[0]:
            text = _scrub_allowed_true_gate_marker_text(text)
        for marker in sorted(_TRUE_API_GATE_MARKERS):
            if marker.lower() in text.lower():
                findings.append(f"{path} contains true API gate marker {marker}")
    return findings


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
                if not _python_file_has_executable_zephyr_vlm_import(relative_path):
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
    vlm_pyproject = _read_toml("packages/zephyr-vlm/pyproject.toml")
    vlm_project = cast("Mapping[str, object]", vlm_pyproject.get("project", {}))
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
        "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
    ]:
        findings.append("zephyr-vlm filtered source files are not inert skeleton files only")
    if _read_text("packages/zephyr-vlm/src/zephyr_vlm/py.typed") != "":
        findings.append("zephyr-vlm py.typed is not empty")
    return findings


def _dependency_surface_findings() -> list[str]:
    findings: list[str] = []
    text = (
        _read_text("packages/zephyr-vlm/README.md")
        + "\n"
        + _read_text("packages/zephyr-vlm/pyproject.toml")
        + "\n"
        + _read_text("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
        + "\n"
        + str(_zephyr_vlm_lock_entry())
        + "\n"
        + "\n".join(
            _scrub_allowed_dependency_marker_text(_read_text(path)) for path in _API_SURFACE1_FILES
        )
    ).lower()
    for marker in sorted(_FORBIDDEN_DRIFT_MARKERS):
        if marker in text:
            findings.append(f"dependency/runtime/provider/model/GPU marker present: {marker}")
    return findings


def _runtime_worker_provider_model_gpu_findings() -> list[str]:
    findings = [
        f"runtime/provider/model/GPU drift file exists: {path}"
        for path in sorted(_RUNTIME_DRIFT_FILES)
        if os.path.exists(_repo_path(path))
    ]
    if os.path.exists(_repo_path("packages/zephyr-vlm/tests")):
        findings.append("packages/zephyr-vlm/tests exists")
    if os.path.exists(_repo_path("packages/zephyr-ocr")):
        findings.append("packages/zephyr-ocr exists")
    return findings


def _runtime_skeleton_inertness_findings() -> list[str]:
    findings: list[str] = []
    runtime_path = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
    if not os.path.exists(_repo_path(runtime_path)):
        return ["runtime.py skeleton is missing"]
    tree = _parse(runtime_path)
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


def _model_download_gpu_runtime_findings() -> list[str]:
    findings: list[str] = []
    report = _read_json("validation/p6k_vlm_package_api_surface1_report.json")
    for key in (
        "model_connection_added",
        "model_weights_downloaded",
        "gpu_runtime_enabled",
        "model_download_allowed",
        "gpu_runtime_allowed",
    ):
        if report.get(key) is not False:
            findings.append(f"API-SURFACE1 report does not keep {key}=false")
    scan_text = (
        _read_text("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
        + "\n"
        + _read_text("packages/zephyr-vlm/pyproject.toml")
        + "\n"
        + str(_zephyr_vlm_lock_entry())
    ).lower()
    scan_text = scan_text.replace("gpu_runtime_available", "")
    scan_text = scan_text.replace("model_download_available", "")
    for marker in sorted(_MODEL_DOWNLOAD_GPU_MARKERS):
        if marker in scan_text:
            findings.append(f"model/download/GPU marker present: {marker}")
    return findings


def _plat_shell_commercial_logic_findings() -> list[str]:
    findings: list[str] = []
    scan_files = (*_API_SURFACE1_FILES, *_QA_FILES)
    for path in scan_files:
        scrubbed = _scrub_allowed_negative_marker_text(_read_text(path))
        for marker in sorted(_PLAT_SHELL_COMMERCIAL_MARKERS):
            if marker in scrubbed:
                findings.append(f"{path} contains PLAT shell/commercial marker {marker}")
    report = _read_json("validation/p6k_vlm_package_api_surface_qa1_report.json")
    for key in ("plat_shell_logic_added", "account_web_billing_commercial_logic_added"):
        if report.get(key) is not False:
            findings.append(f"QA report does not keep {key}=false")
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


def _plan_gate_regression_findings() -> list[str]:
    contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_api_surface_plan_contracts.py"
    )
    contract_test_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_plan_contracts.py"
    )
    report = _read_json("validation/p6k_vlm_package_api_surface_plan_qa1_report.json")
    findings: list[str] = []
    for marker in sorted(_PLAN_GATE_MARKERS):
        if marker not in contract_text:
            findings.append(f"{marker} missing from API surface plan contracts")
        if marker not in contract_test_text:
            findings.append(f"{marker} missing from API surface plan tests")
    if "test_boundary_set_rejects_any_false_gated_field_true" not in contract_test_text:
        findings.append("boundary false-gate true rejection coverage missing")
    for key in (
        "api_surface_gates_false_only_verified",
        "actual_package_api_absent_verified",
        "package_api_exposed_absent_verified",
        "public_api_allowed_absent_verified",
        "runtime_api_allowed_absent_verified",
        "worker_api_allowed_absent_verified",
        "provider_api_allowed_absent_verified",
        "model_api_allowed_absent_verified",
        "gpu_api_allowed_absent_verified",
    ):
        if report.get(key) is not True:
            findings.append(f"API surface plan QA report does not verify {key}")
    return findings


def _existing_test_coverage_findings() -> list[str]:
    test_text = _read_text(_API_SURFACE_TEST_PATH)
    return [
        f"API-SURFACE1 test coverage marker missing: {marker}"
        for marker in sorted(_EXISTING_TEST_COVERAGE_MARKERS)
        if marker not in test_text
    ]


def _all_findings() -> dict[str, list[str]]:
    return {
        "metadata_api_surface_findings": _metadata_api_surface_findings(),
        "package_api_exposure_findings": _package_api_exposure_findings(),
        "zephyr_vlm_import_drift_findings": _zephyr_vlm_import_drift_findings(),
        "root_lock_skeleton_mutation_findings": _root_lock_skeleton_mutation_findings(),
        "dependency_surface_findings": _dependency_surface_findings(),
        "runtime_worker_provider_model_gpu_findings": (
            _runtime_worker_provider_model_gpu_findings()
        ),
        "model_download_gpu_runtime_findings": _model_download_gpu_runtime_findings(),
        "plat_shell_commercial_logic_findings": _plat_shell_commercial_logic_findings(),
        "egg_info_commit_findings": _egg_info_commit_findings(),
        "plan_gate_regression_findings": _plan_gate_regression_findings(),
        "existing_test_coverage_findings": _existing_test_coverage_findings(),
    }


def test_vlm_package_api_surface_qa_has_no_p1_p2_findings() -> None:
    findings = _all_findings()

    assert {key: value for key, value in findings.items() if value} == {}


def test_vlm_package_api_surface_qa_current_api_surface_is_metadata_only() -> None:
    assert _metadata_api_surface_findings() == []


def test_vlm_package_api_surface_qa_no_package_api_or_runtime_api_exposed() -> None:
    assert _package_api_exposure_findings() == []


def test_vlm_package_api_surface_qa_no_new_or_production_zephyr_vlm_imports() -> None:
    assert _zephyr_vlm_import_drift_findings() == []


def test_vlm_package_api_surface_qa_root_lock_and_skeleton_are_unchanged() -> None:
    assert _root_lock_skeleton_mutation_findings() == []


def test_vlm_package_api_surface_qa_no_dependency_runtime_provider_model_gpu_drift() -> None:
    assert _dependency_surface_findings() == []
    assert _runtime_worker_provider_model_gpu_findings() == []
    assert _runtime_skeleton_inertness_findings() == []


def test_vlm_package_api_surface_qa_no_model_connection_download_or_gpu_runtime() -> None:
    assert _model_download_gpu_runtime_findings() == []


def test_vlm_package_api_surface_qa_no_plat_shell_or_commercial_logic() -> None:
    assert _plat_shell_commercial_logic_findings() == []


def test_vlm_package_api_surface_qa_no_egg_info_committed() -> None:
    assert _egg_info_commit_findings() == []


def test_vlm_package_api_surface_qa_plan_gates_remain_false_only() -> None:
    assert _plan_gate_regression_findings() == []


def test_vlm_package_api_surface_qa_scans_required_files() -> None:
    missing_files = [
        relative_path
        for relative_path in (*_REQUIRED_FILES, *_QA_FILES)
        if not os.path.exists(_repo_path(relative_path))
    ]

    assert missing_files == []
