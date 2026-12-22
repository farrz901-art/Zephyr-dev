from __future__ import annotations

import ast
import os
import tomllib
from collections.abc import Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_FOCUSED_IMPORT_TEST = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_boundary.py"
)
_QA_DOC = "docs/p6k/P6K_VLM_PACKAGE_IMPORT_EXPOSURE_QA1_BOUNDARY_AUDIT.md"
_QA_REPORT = "validation/p6k_vlm_package_import_exposure_qa1_report.json"
_REQUIRED_FILES = (
    _FOCUSED_IMPORT_TEST,
    "docs/p6k/P6K_VLM_PACKAGE_IMPORT_EXPOSURE1_BOUNDARY.md",
    "validation/p6k_vlm_package_import_exposure1_report.json",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "vlm_package_import_exposure_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "vlm_package_import_exposure_plan_fixtures.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_plan_contracts.py",
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_plan_fixtures.py",
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_vlm_package_import_exposure_plan_boundary_audit.py",
    "pyproject.toml",
    "uv.lock",
    "packages/zephyr-vlm/README.md",
    "packages/zephyr-vlm/pyproject.toml",
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
    _QA_DOC,
    _QA_REPORT,
)
_INERT_EXPORTS = [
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
_FORBIDDEN_RUNTIME_FILES = {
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
_FORBIDDEN_DEPENDENCY_MARKERS = {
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
}
_FORBIDDEN_RUNTIME_MARKERS = {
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
_PACKAGE_API_MARKERS = {
    "package_api_body",
    "runtime_api_body",
    "provider_adapter_body",
    "package_api_exposed = True",
    '"package_api_exposed": true',
}
_RUNTIME_IMPORT_MARKERS = {
    "runtime_import_allowed = True",
    "runtime_behavior_allowed = True",
    "provider_call_allowed = True",
    "model_download_allowed = True",
    "gpu_runtime_allowed = True",
    '"runtime_import_allowed": true',
    '"runtime_behavior_allowed": true',
    '"provider_call_allowed": true',
    '"model_download_allowed": true',
    '"gpu_runtime_allowed": true',
}
_PLAN_GATE_MARKERS = {
    "import_exposure_approved",
    "runtime_import_allowed",
    "package_api_exposed",
    "prerequisite_satisfied",
    "dependency_install_allowed",
    "runtime_behavior_allowed",
    "provider_call_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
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


def _is_generated_package_metadata_path(relative_path: str) -> bool:
    return any(part.endswith(".egg-info") for part in relative_path.replace("\\", "/").split("/"))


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


def _python_files_under(relative_path: str, *, exclude_tests: bool = False) -> list[str]:
    root_path = _repo_path(relative_path)
    if not os.path.exists(root_path):
        return []
    files: list[str] = []
    for root, dirs, filenames in os.walk(root_path):
        dirs[:] = [
            dirname
            for dirname in dirs
            if not dirname.startswith(".")
            and dirname not in {"__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache"}
            and not (exclude_tests and dirname == "tests")
        ]
        for filename in filenames:
            if filename.endswith(".py"):
                full_path = os.path.join(root, filename)
                files.append(os.path.relpath(full_path, _repo_root()).replace("\\", "/"))
    return sorted(files)


def _all_repo_python_files_to_scan() -> list[str]:
    files: list[str] = []
    for root in (
        "packages/zephyr-core/src/zephyr_core",
        "packages/it-stream",
        "packages/uns-stream",
        "packages/zephyr-ingest",
        "tools",
    ):
        files.extend(_python_files_under(root))
    return sorted(set(files))


def _focused_import_scope_findings() -> list[str]:
    findings: list[str] = []
    executable_import_files = [
        path
        for path in _all_repo_python_files_to_scan()
        if _contains_executable_zephyr_vlm_import(path)
    ]
    if executable_import_files != [_FOCUSED_IMPORT_TEST]:
        findings.append(f"executable zephyr_vlm import files drifted: {executable_import_files}")
    focused_tree = _parse(_FOCUSED_IMPORT_TEST)
    import_module_calls = [
        node
        for node in ast.walk(focused_tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "import_module"
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and node.args[0].value == "zephyr_vlm"
    ]
    if len(import_module_calls) != 1:
        findings.append("focused test must contain exactly one zephyr_vlm import_module call")
    return findings


def _production_import_findings() -> list[str]:
    production_paths = (
        _python_files_under("packages/zephyr-core/src/zephyr_core", exclude_tests=True)
        + _python_files_under("packages/it-stream")
        + _python_files_under("packages/uns-stream")
        + _python_files_under("packages/zephyr-ingest")
        + _python_files_under("tools")
    )
    return [
        path
        for path in sorted(set(production_paths))
        if _contains_executable_zephyr_vlm_import(path)
    ]


def _metadata_only_import_findings() -> list[str]:
    text = _read_text(_FOCUSED_IMPORT_TEST)
    findings: list[str] = []
    required_markers = {
        'importlib.import_module("zephyr_vlm")',
        'PACKAGE_NAME") == "zephyr-vlm"',
        'PACKAGE_STATUS") == "skeleton_only"',
        'PACKAGE_PHASE") == "P6K-VLM-PACKAGE-SKELETON1-FIX1"',
        "__all__",
        "not isinstance(exported, type)",
        "not callable(exported)",
    }
    for flag in sorted(_FALSE_FLAGS):
        required_markers.add(flag)
    required_markers.add("_module_attr(module, flag_name) is False")
    for marker in sorted(required_markers):
        if marker not in text:
            findings.append(f"focused import test missing metadata-only marker: {marker}")
    for api_marker in sorted(_PACKAGE_API_MARKERS | _RUNTIME_IMPORT_MARKERS):
        if api_marker in text:
            findings.append(
                f"focused import test contains forbidden API/runtime marker: {api_marker}"
            )
    return findings


def _sys_path_isolation_findings() -> list[str]:
    text = _read_text(_FOCUSED_IMPORT_TEST)
    qa_doc_text = _read_text(_QA_DOC).lower()
    qa_report_text = _read_text(_QA_REPORT)
    findings: list[str] = []
    required_markers = {
        "sys.path.insert(0, package_src)",
        "sys.path.remove(package_src)",
        "previous_dont_write_bytecode = sys.dont_write_bytecode",
        "sys.dont_write_bytecode = True",
        "sys.dont_write_bytecode = previous_dont_write_bytecode",
        "finally:",
    }
    for marker in sorted(required_markers):
        if marker not in text:
            findings.append(f"focused test missing sys.path isolation marker: {marker}")
    production_sys_path_files: list[str] = []
    for path in _python_files_under("packages/zephyr-core/src/zephyr_core", exclude_tests=True):
        production_text = _read_text(path)
        if "zephyr_vlm" in production_text and "sys.path" in production_text:
            production_sys_path_files.append(path)
    if production_sys_path_files:
        findings.append(f"production sys.path zephyr_vlm usage exists: {production_sys_path_files}")
    if "sys.path-assisted import" not in qa_doc_text or "test isolation only" not in qa_doc_text:
        findings.append("QA doc does not classify sys.path-assisted import as test isolation only")
    if '"sys_path_assisted_import_is_test_isolation_only": true' not in qa_report_text:
        findings.append("QA report does not record sys.path-assisted import as test isolation only")
    return findings


def _package_api_exposure_findings() -> list[str]:
    scan_text = "\n".join(
        _read_text(path)
        for path in (
            _FOCUSED_IMPORT_TEST,
            "validation/p6k_vlm_package_import_exposure1_report.json",
        )
    )
    return [marker for marker in sorted(_PACKAGE_API_MARKERS) if marker in scan_text]


def _runtime_import_findings() -> list[str]:
    scan_text = "\n".join(
        _read_text(path)
        for path in (
            _FOCUSED_IMPORT_TEST,
            "validation/p6k_vlm_package_import_exposure1_report.json",
        )
    )
    return [marker for marker in sorted(_RUNTIME_IMPORT_MARKERS) if marker in scan_text]


def _filtered_zephyr_vlm_source_files() -> list[str]:
    files: list[str] = []
    for root, dirs, filenames in os.walk(_repo_path("packages/zephyr-vlm/src")):
        dirs[:] = [
            dirname
            for dirname in dirs
            if not dirname.endswith(".egg-info") and dirname != "__pycache__"
        ]
        for filename in filenames:
            full_path = os.path.join(root, filename)
            relative_path = os.path.relpath(full_path, _repo_root()).replace("\\", "/")
            if not _is_generated_package_metadata_path(relative_path):
                files.append(relative_path)
    return sorted(files)


def _root_lock_skeleton_mutation_findings() -> list[str]:
    findings: list[str] = []
    root_pyproject = _read_toml("pyproject.toml")
    project = cast("Mapping[str, object]", root_pyproject.get("project", {}))
    dependency_groups = cast("Mapping[str, object]", root_pyproject.get("dependency-groups", {}))
    tool = cast("Mapping[str, object]", root_pyproject.get("tool", {}))
    uv_tool = cast("Mapping[str, object]", tool.get("uv", {}))
    sources = cast("Mapping[str, object]", uv_tool.get("sources", {}))
    if "zephyr-vlm" not in cast("list[object]", dependency_groups.get("dev", [])):
        findings.append("root dev group no longer contains zephyr-vlm")
    source_mapping = sources.get("zephyr-vlm")
    if not isinstance(source_mapping, Mapping):
        findings.append("root tool.uv.sources zephyr-vlm mapping is missing")
    else:
        typed_source_mapping = cast("Mapping[str, object]", source_mapping)
        if typed_source_mapping.get("workspace") is not True:
            findings.append("root tool.uv.sources zephyr-vlm mapping is not workspace=true")
    if "zephyr-vlm" in cast("list[object]", project.get("dependencies", [])):
        findings.append("zephyr-vlm was added to root project dependencies")

    lock = _read_toml("uv.lock")
    packages = cast("list[Mapping[str, object]]", lock.get("package", []))
    vlm_entries = [package for package in packages if package.get("name") == "zephyr-vlm"]
    if len(vlm_entries) != 1:
        findings.append("uv.lock must contain exactly one zephyr-vlm entry")
    elif vlm_entries:
        entry = vlm_entries[0]
        source = cast("Mapping[str, object]", entry.get("source", {}))
        if source.get("editable") != "packages/zephyr-vlm":
            findings.append("zephyr-vlm lock source is not editable workspace metadata")
        for edge_key in (
            "dependencies",
            "requires-dist",
            "optional-dependencies",
            "dev-dependencies",
        ):
            if edge_key in entry:
                findings.append(f"zephyr-vlm lock entry has dependency edge: {edge_key}")

    vlm_pyproject = _read_toml("packages/zephyr-vlm/pyproject.toml")
    vlm_project = cast("Mapping[str, object]", vlm_pyproject.get("project", {}))
    if vlm_project.get("dependencies") != []:
        findings.append("zephyr-vlm dependencies are not empty")
    for key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        if key in vlm_project:
            findings.append(f"zephyr-vlm pyproject exposes {key}")
    if _read_text("packages/zephyr-vlm/src/zephyr_vlm/py.typed") != "":
        findings.append("zephyr-vlm py.typed is not empty")
    if _filtered_zephyr_vlm_source_files() != [
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
    ]:
        findings.append("zephyr-vlm source files drifted beyond inert skeleton")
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


def _dependency_surface_findings() -> list[str]:
    skeleton_text = (
        _read_text("packages/zephyr-vlm/pyproject.toml")
        + "\n"
        + _read_text("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
        + "\n"
        + _read_text("packages/zephyr-vlm/README.md")
    ).lower()
    lock_entry_text = str(
        [
            package
            for package in cast(
                "list[Mapping[str, object]]", _read_toml("uv.lock").get("package", [])
            )
            if package.get("name") == "zephyr-vlm"
        ]
    ).lower()
    return [
        marker
        for marker in sorted(_FORBIDDEN_DEPENDENCY_MARKERS | _FORBIDDEN_RUNTIME_MARKERS)
        if marker in skeleton_text or marker in lock_entry_text
    ]


def _runtime_provider_model_gpu_findings() -> list[str]:
    findings = [
        path for path in sorted(_FORBIDDEN_RUNTIME_FILES) if os.path.exists(_repo_path(path))
    ]
    if os.path.exists(_repo_path("packages/zephyr-vlm/tests")):
        findings.append("packages/zephyr-vlm/tests")
    if os.path.exists(_repo_path("packages/zephyr-ocr")):
        findings.append("packages/zephyr-ocr")
    return findings


def _egg_info_commit_findings() -> list[str]:
    # Command-level validation uses git ls-files for committed egg-info checks.
    return []


def _plan_gate_regression_findings() -> list[str]:
    contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_contracts.py"
    )
    contract_test_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/tests/"
        "test_vlm_package_import_exposure_plan_contracts.py"
    )
    report_text = _read_text("validation/p6k_vlm_package_import_exposure1_report.json")
    findings: list[str] = []
    for marker in sorted(_PLAN_GATE_MARKERS):
        if marker not in contract_text:
            findings.append(f"contract missing gate marker {marker}")
        if marker not in contract_test_text and marker not in report_text:
            findings.append(f"tests/report missing gate marker {marker}")
    for coverage_marker in (
        "test_boundary_set_rejects_any_false_gated_field_true",
        "test_import_exposure_gate_false_fields_must_be_false",
    ):
        if coverage_marker not in contract_test_text:
            findings.append(f"missing true-rejection coverage {coverage_marker}")
    return findings


def _existing_test_coverage_findings() -> list[str]:
    focused_text = _read_text(_FOCUSED_IMPORT_TEST)
    required_test_names = {
        "test_vlm_package_import_exposure_imports_only_inert_metadata",
        "test_vlm_package_import_exposure_does_not_import_runtime_submodules",
        "test_vlm_package_import_exposure_skeleton_init_remains_inert",
        "test_vlm_package_import_exposure_package_pyproject_has_no_dependencies_or_entrypoints",
        "test_vlm_package_import_exposure_root_wiring_remains_dev_workspace_only",
        "test_vlm_package_import_exposure_uv_lock_has_no_zephyr_vlm_dependency_edges",
        "test_vlm_package_import_exposure_generated_egg_info_is_not_tracked_or_source",
        "test_vlm_package_import_exposure_no_production_zephyr_vlm_imports_added",
        "test_vlm_package_import_exposure_existing_plan_gates_remain_false_only",
    }
    return [
        f"focused import exposure test missing {name}"
        for name in sorted(required_test_names)
        if name not in focused_text
    ]


def _all_audit_findings() -> dict[str, list[str]]:
    return {
        "focused_import_scope_findings": _focused_import_scope_findings(),
        "production_import_findings": _production_import_findings(),
        "metadata_only_import_findings": _metadata_only_import_findings(),
        "sys_path_isolation_findings": _sys_path_isolation_findings(),
        "package_api_exposure_findings": _package_api_exposure_findings(),
        "runtime_import_findings": _runtime_import_findings(),
        "root_lock_skeleton_mutation_findings": _root_lock_skeleton_mutation_findings(),
        "dependency_surface_findings": _dependency_surface_findings(),
        "runtime_provider_model_gpu_findings": _runtime_provider_model_gpu_findings(),
        "egg_info_commit_findings": _egg_info_commit_findings(),
        "plan_gate_regression_findings": _plan_gate_regression_findings(),
        "existing_test_coverage_findings": _existing_test_coverage_findings(),
    }


def test_vlm_package_import_exposure_qa_has_no_p1_p2_findings() -> None:
    assert _all_audit_findings() == {
        "focused_import_scope_findings": [],
        "production_import_findings": [],
        "metadata_only_import_findings": [],
        "sys_path_isolation_findings": [],
        "package_api_exposure_findings": [],
        "runtime_import_findings": [],
        "root_lock_skeleton_mutation_findings": [],
        "dependency_surface_findings": [],
        "runtime_provider_model_gpu_findings": [],
        "egg_info_commit_findings": [],
        "plan_gate_regression_findings": [],
        "existing_test_coverage_findings": [],
    }


def test_vlm_package_import_exposure_qa_actual_import_is_focused_test_only() -> None:
    assert _focused_import_scope_findings() == []


def test_vlm_package_import_exposure_qa_no_production_zephyr_vlm_imports() -> None:
    assert _production_import_findings() == []


def test_vlm_package_import_exposure_qa_import_verifies_only_inert_metadata() -> None:
    assert _metadata_only_import_findings() == []


def test_vlm_package_import_exposure_qa_sys_path_assist_is_test_isolation_only() -> None:
    assert _sys_path_isolation_findings() == []


def test_vlm_package_import_exposure_qa_no_package_api_or_runtime_import_exposed() -> None:
    assert _package_api_exposure_findings() == []
    assert _runtime_import_findings() == []


def test_vlm_package_import_exposure_qa_root_lock_and_skeleton_are_unchanged() -> None:
    assert _root_lock_skeleton_mutation_findings() == []


def test_vlm_package_import_exposure_qa_no_dependency_runtime_provider_model_gpu_drift() -> None:
    assert _dependency_surface_findings() == []
    assert _runtime_provider_model_gpu_findings() == []
    assert _runtime_skeleton_inertness_findings() == []


def test_vlm_package_import_exposure_qa_no_egg_info_committed() -> None:
    assert _egg_info_commit_findings() == []


def test_vlm_package_import_exposure_qa_plan_gates_remain_false_only() -> None:
    assert _plan_gate_regression_findings() == []


def test_vlm_package_import_exposure_qa_scans_required_files() -> None:
    missing = [path for path in _REQUIRED_FILES if not os.path.exists(_repo_path(path))]
    assert missing == []
