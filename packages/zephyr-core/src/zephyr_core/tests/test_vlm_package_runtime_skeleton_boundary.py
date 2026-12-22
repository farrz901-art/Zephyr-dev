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
_DOC_PATH = "docs/p6k/P6K_VLM_PACKAGE_RUNTIME_SKELETON1_BOUNDARY.md"
_REPORT_PATH = "validation/p6k_vlm_package_runtime_skeleton1_report.json"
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
_FORBIDDEN_MODEL_GPU_PROVIDER_MARKERS = {
    "model_connection_added=true",
    "model_connection_allowed=true",
    "model_weights_downloaded=true",
    "model_download_allowed=true",
    "gpu_runtime_enabled=true",
    "gpu_runtime_allowed=true",
    "provider_call_allowed=true",
    "provider_call_available=true",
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
    "model_output",
    "vlm_output",
    "runtime_config",
    "launch_config",
    "api_key",
    "access_token",
    "secret",
}
_PLAN_FALSE_GATE_MARKERS = {
    "runtime_module_created",
    "runtime_api_allowed",
    "runtime_behavior_allowed",
    "worker_module_allowed",
    "provider_adapter_allowed",
    "model_connection_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "runtime_skeleton_allowed",
    "dependency_install_allowed",
    "provider_call_allowed",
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


def _package_mapping(data: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = data.get(key, {})
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


def _zephyr_vlm_lock_entry() -> dict[str, object]:
    lock = _read_toml(_UV_LOCK_PATH)
    packages = lock.get("package", [])
    assert isinstance(packages, list)
    package_entries = cast("list[object]", packages)
    entries: list[dict[str, object]] = []
    for entry in package_entries:
        if not isinstance(entry, dict):
            continue
        entry_mapping = cast("Mapping[str, object]", entry)
        if entry_mapping.get("name") == "zephyr-vlm":
            entries.append(cast("dict[str, object]", entry))
    assert len(entries) == 1
    return entries[0]


def _zephyr_vlm_root_wiring_text() -> str:
    pyproject = _read_toml(_ROOT_PYPROJECT_PATH)
    dependency_groups = _package_mapping(pyproject, "dependency-groups")
    tool = _package_mapping(pyproject, "tool")
    uv_tool = _package_mapping(tool, "uv")
    sources = _package_mapping(uv_tool, "sources")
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
    report = _read_json(_REPORT_PATH)
    for key, value in report.items():
        if value is False:
            text = text.replace(f'"{key}": false', "")
    return text


def _scrub_plat_shell_negative_text(text: str) -> str:
    text = text.replace("plat shell/account/web/billing/commercial", "")
    text = text.replace("shell/account/web/billing/commercial", "")
    for marker in sorted(_PLAT_SHELL_MARKERS):
        text = text.replace(f"no {marker}", "")
        text = text.replace(f"{marker}=false", "")
        text = text.replace(f"{marker}_added=false", "")
    text = text.replace("account_web_billing_commercial_logic_added", "")
    return text


def test_vlm_package_runtime_skeleton_file_exists_and_is_single_allowed_runtime_source() -> None:
    assert os.path.isfile(_repo_path(_RUNTIME_PATH))
    assert _filtered_zephyr_vlm_source_files() == _EXPECTED_SOURCE_FILES
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_vlm_package_runtime_skeleton_is_inert_metadata_only() -> None:
    tree = _parse(_RUNTIME_PATH)
    assignments = _constant_assignments(tree)

    for node in ast.walk(tree):
        assert not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
        if isinstance(node, ast.Import):
            assert False, f"runtime.py has forbidden import: {node.names}"
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            assert node.module == "typing"
            assert [alias.name for alias in node.names] == ["Final"]
    assert _literal_all(tree) == _EXPECTED_RUNTIME_ALL
    assert assignments["RUNTIME_SKELETON_SCHEMA_VERSION"] == 1
    assert assignments["RUNTIME_SKELETON_STATUS"] == "skeleton_only"
    assert assignments["RUNTIME_SKELETON_PHASE"] == "P6K-VLM-PACKAGE-RUNTIME-SKELETON1"
    for flag_name in sorted(_FALSE_RUNTIME_FLAGS):
        assert assignments[flag_name] is False
    runtime_text = _read_text(_RUNTIME_PATH).lower()
    assert [marker for marker in sorted(_FORBIDDEN_RUNTIME_IMPORTS) if marker in runtime_text] == []


def test_vlm_package_runtime_skeleton_does_not_expose_runtime_api_through_package_init() -> None:
    tree = _parse(_INIT_PATH)
    init_text = _read_text(_INIT_PATH).lower()

    assert _literal_all(tree) == _EXPECTED_INIT_ALL
    for node in ast.walk(tree):
        assert not (
            isinstance(node, ast.ImportFrom)
            and (node.module == ".runtime" or node.module == "zephyr_vlm.runtime")
        )
        assert not (
            isinstance(node, ast.Import)
            and any(alias.name in {"runtime", "zephyr_vlm.runtime"} for alias in node.names)
        )
    assert "zephyr_vlm.runtime" not in init_text
    assert "from .runtime import" not in init_text
    assert "runtime.py" not in init_text


def test_vlm_package_runtime_skeleton_no_dependency_or_entrypoint_changes() -> None:
    package_pyproject = _read_toml(_PACKAGE_PYPROJECT_PATH)
    package_project = _package_mapping(package_pyproject, "project")
    root_pyproject = _read_toml(_ROOT_PYPROJECT_PATH)
    root_project = _package_mapping(root_pyproject, "project")
    dependency_groups = _package_mapping(root_pyproject, "dependency-groups")
    tool = _package_mapping(root_pyproject, "tool")
    uv_tool = _package_mapping(tool, "uv")
    sources = _package_mapping(uv_tool, "sources")
    source_mapping = sources.get("zephyr-vlm")
    lock_entry = _zephyr_vlm_lock_entry()

    assert package_project.get("dependencies") == []
    for forbidden_key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        assert forbidden_key not in package_project
    for forbidden_top_level in ("dependency-groups", "tool"):
        assert forbidden_top_level not in package_pyproject
    dev_group = dependency_groups.get("dev", [])
    assert isinstance(dev_group, list)
    assert "zephyr-vlm" in dev_group
    assert isinstance(source_mapping, dict)
    typed_source_mapping = cast("Mapping[str, object]", source_mapping)
    assert typed_source_mapping.get("workspace") is True
    root_dependencies = root_project.get("dependencies", [])
    assert isinstance(root_dependencies, list)
    assert "zephyr-vlm" not in root_dependencies
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        assert edge_key not in lock_entry


def test_vlm_package_runtime_skeleton_no_worker_provider_model_gpu_modules() -> None:
    assert [
        path for path in sorted(_FORBIDDEN_MODULE_FILES) if os.path.exists(_repo_path(path))
    ] == []


def test_vlm_package_runtime_skeleton_no_model_download_gpu_or_provider_markers() -> None:
    report = _read_json(_REPORT_PATH)
    for key in (
        "model_connection_added",
        "model_weights_downloaded",
        "gpu_runtime_enabled",
        "model_download_available",
        "gpu_runtime_available",
        "provider_call_available",
    ):
        assert report.get(key) is False
    scan_text = "\n".join(
        (
            _read_text(_RUNTIME_PATH),
            _read_text(_PACKAGE_PYPROJECT_PATH),
            _zephyr_vlm_root_wiring_text(),
            str(_zephyr_vlm_lock_entry()),
            _read_text(_DOC_PATH),
            _read_text(_REPORT_PATH),
        )
    ).lower()
    scan_text = _scrub_false_json_markers(scan_text)
    for allowed_constant in (
        "model_connection_available",
        "model_download_available",
        "gpu_runtime_available",
        "provider_call_available",
    ):
        scan_text = scan_text.replace(allowed_constant, "")
    assert [
        marker for marker in sorted(_FORBIDDEN_MODEL_GPU_PROVIDER_MARKERS) if marker in scan_text
    ] == []


def test_vlm_package_runtime_skeleton_no_new_or_production_zephyr_vlm_imports() -> None:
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
    assert sorted(set(findings)) == []


def test_vlm_package_runtime_skeleton_retains_plan_false_gates() -> None:
    contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_runtime_skeleton_plan_contracts.py"
    )
    contract_test_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/tests/"
        "test_vlm_package_runtime_skeleton_plan_contracts.py"
    )
    report = _read_json("validation/p6k_vlm_package_runtime_skeleton_plan_qa1_report.json")
    for marker in sorted(_PLAN_FALSE_GATE_MARKERS):
        assert marker in contract_text
        assert marker in contract_test_text
    assert "test_boundary_set_rejects_any_false_gated_field_true" in contract_test_text
    assert report.get("runtime_skeleton_gates_false_only_verified") is True


def test_vlm_package_runtime_skeleton_no_plat_shell_or_commercial_logic() -> None:
    scan_text = "\n".join(
        (
            _read_text(_RUNTIME_PATH),
            _read_text(_DOC_PATH),
            _read_text(_REPORT_PATH),
        )
    ).lower()
    scan_text = _scrub_plat_shell_negative_text(_scrub_false_json_markers(scan_text))
    assert [marker for marker in sorted(_PLAT_SHELL_MARKERS) if marker in scan_text] == []


def test_vlm_package_runtime_skeleton_generated_egg_info_is_not_tracked_or_source() -> None:
    generated_metadata_paths: list[str] = []
    for root, dirs, filenames in os.walk(_repo_path("packages/zephyr-vlm/src")):
        dirs[:] = [dirname for dirname in dirs if dirname != "__pycache__"]
        for filename in filenames:
            relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                "\\", "/"
            )
            if ".egg-info/" in relative_path:
                generated_metadata_paths.append(relative_path)
    assert all(".egg-info/" in path for path in generated_metadata_paths)
    assert _filtered_zephyr_vlm_source_files() == _EXPECTED_SOURCE_FILES
