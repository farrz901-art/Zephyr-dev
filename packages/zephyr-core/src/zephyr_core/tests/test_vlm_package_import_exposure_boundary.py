from __future__ import annotations

import ast
import importlib
import os
import sys
import tomllib
from collections.abc import Mapping
from types import ModuleType
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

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
_EXPECTED_FALSE_FLAGS = {
    "RUNTIME_AVAILABLE",
    "WORKER_AVAILABLE",
    "PROVIDER_ADAPTER_AVAILABLE",
    "DEPENDENCIES_DECLARED",
    "MODEL_DOWNLOAD_AVAILABLE",
    "GPU_RUNTIME_AVAILABLE",
}
_RUNTIME_SKELETON_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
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
_FORBIDDEN_MATERIAL_STRINGS = {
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
_PLAN_GATE_MARKERS = {
    "import_exposure_approved",
    "runtime_import_allowed",
    "package_api_exposed",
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


def _module_attr(module: ModuleType, name: str) -> object:
    return getattr(module, name)


def _import_zephyr_vlm_metadata_module() -> ModuleType:
    package_src = _repo_path("packages/zephyr-vlm/src")
    inserted_path = False
    previous_dont_write_bytecode = sys.dont_write_bytecode
    if package_src not in sys.path:
        sys.path.insert(0, package_src)
        inserted_path = True
    sys.dont_write_bytecode = True
    try:
        return importlib.import_module("zephyr_vlm")
    finally:
        sys.dont_write_bytecode = previous_dont_write_bytecode
        if inserted_path:
            sys.path.remove(package_src)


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
            full_path = os.path.join(root, filename)
            relative_path = os.path.relpath(full_path, _repo_root()).replace("\\", "/")
            if not _is_generated_package_metadata_path(relative_path):
                files.append(relative_path)
    return sorted(files)


def _zephyr_vlm_lock_entry() -> Mapping[str, object]:
    lock = _read_toml("uv.lock")
    packages = cast("list[Mapping[str, object]]", lock.get("package", []))
    entries = [package for package in packages if package.get("name") == "zephyr-vlm"]
    assert len(entries) == 1
    return entries[0]


def _contains_executable_zephyr_vlm_import(relative_path: str) -> bool:
    tree = _parse(relative_path)
    for node in ast.walk(tree):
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


def _runtime_skeleton_is_inert() -> bool:
    tree = _parse(_RUNTIME_SKELETON_PATH)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            return False
        if isinstance(node, ast.Import):
            return False
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            if node.module != "typing" or [alias.name for alias in node.names] != ["Final"]:
                return False
    return True


def test_vlm_package_import_exposure_imports_only_inert_metadata() -> None:
    module = _import_zephyr_vlm_metadata_module()

    assert _module_attr(module, "PACKAGE_NAME") == "zephyr-vlm"
    assert _module_attr(module, "PACKAGE_STATUS") == "skeleton_only"
    assert _module_attr(module, "PACKAGE_PHASE") == "P6K-VLM-PACKAGE-SKELETON1-FIX1"
    for flag_name in sorted(_EXPECTED_FALSE_FLAGS):
        assert _module_attr(module, flag_name) is False
    assert _module_attr(module, "__all__") == _INERT_EXPORTS
    for export_name in _INERT_EXPORTS:
        exported = _module_attr(module, export_name)
        assert not isinstance(exported, type)
        assert not callable(exported)


def test_vlm_package_import_exposure_does_not_import_runtime_submodules() -> None:
    missing_runtime_files = [
        path for path in sorted(_RUNTIME_DRIFT_FILES) if os.path.exists(_repo_path(path))
    ]

    assert missing_runtime_files == []
    assert os.path.exists(_repo_path(_RUNTIME_SKELETON_PATH))
    assert _runtime_skeleton_is_inert()
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_vlm_package_import_exposure_skeleton_init_remains_inert() -> None:
    init_path = "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
    tree = _parse(init_path)
    init_text = _read_text(init_path)

    non_future_imports: list[str] = []
    runtime_defs: list[str] = []
    assignments: dict[str, object] = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import | ast.ImportFrom) and not (
            isinstance(node, ast.ImportFrom) and node.module == "__future__"
        ):
            non_future_imports.append(type(node).__name__)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            runtime_defs.append(node.name)
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    assignments[target.id] = ast.literal_eval(node.value)

    assert non_future_imports == []
    assert runtime_defs == []
    assert assignments["PACKAGE_NAME"] == "zephyr-vlm"
    assert assignments["PACKAGE_STATUS"] == "skeleton_only"
    assert assignments["PACKAGE_PHASE"] == "P6K-VLM-PACKAGE-SKELETON1-FIX1"
    for flag_name in sorted(_EXPECTED_FALSE_FLAGS):
        assert assignments[flag_name] is False
    lowered = init_text.lower()
    assert [marker for marker in sorted(_FORBIDDEN_MATERIAL_STRINGS) if marker in lowered] == []


def test_vlm_package_import_exposure_package_pyproject_has_no_dependencies_or_entrypoints() -> None:
    pyproject = _read_toml("packages/zephyr-vlm/pyproject.toml")
    project = cast("Mapping[str, object]", pyproject.get("project", {}))
    pyproject_text = _read_text("packages/zephyr-vlm/pyproject.toml").lower()

    assert project.get("dependencies") == []
    for forbidden_key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        assert forbidden_key not in project
    for forbidden_top_level in ("dependency-groups", "tool", "build-system"):
        assert forbidden_top_level not in pyproject
    assert [
        marker for marker in sorted(_FORBIDDEN_DEPENDENCY_MARKERS) if marker in pyproject_text
    ] == []


def test_vlm_package_import_exposure_root_wiring_remains_dev_workspace_only() -> None:
    pyproject = _read_toml("pyproject.toml")
    project = cast("Mapping[str, object]", pyproject.get("project", {}))
    dependency_groups = cast("Mapping[str, object]", pyproject.get("dependency-groups", {}))
    tool = cast("Mapping[str, object]", pyproject.get("tool", {}))
    uv_tool = cast("Mapping[str, object]", tool.get("uv", {}))
    sources = cast("Mapping[str, object]", uv_tool.get("sources", {}))

    assert "zephyr-vlm" in cast("list[object]", dependency_groups.get("dev", []))
    source_mapping = sources.get("zephyr-vlm")
    assert isinstance(source_mapping, Mapping)
    typed_source_mapping = cast("Mapping[str, object]", source_mapping)
    assert typed_source_mapping.get("workspace") is True
    assert "zephyr-vlm" not in cast("list[object]", project.get("dependencies", []))
    for group_name in ("lint", "test", "runtime"):
        assert "zephyr-vlm" not in cast("list[object]", dependency_groups.get(group_name, []))
    for project_key in ("scripts", "entry-points", "entry_points"):
        value = project.get(project_key)
        assert not isinstance(value, Mapping) or "zephyr-vlm" not in value


def test_vlm_package_import_exposure_uv_lock_has_no_zephyr_vlm_dependency_edges() -> None:
    entry = _zephyr_vlm_lock_entry()
    source = cast("Mapping[str, object]", entry.get("source", {}))
    entry_text = str(entry).lower()

    assert source.get("editable") == "packages/zephyr-vlm"
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        assert edge_key not in entry
    assert [
        marker
        for marker in sorted(_FORBIDDEN_DEPENDENCY_MARKERS | _FORBIDDEN_MATERIAL_STRINGS)
        if marker in entry_text
    ] == []


def test_vlm_package_import_exposure_generated_egg_info_is_not_tracked_or_source() -> None:
    allowed_source_files = [
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        _RUNTIME_SKELETON_PATH,
    ]
    generated_metadata_files: list[str] = []
    for root, dirs, filenames in os.walk(_repo_path("packages/zephyr-vlm/src")):
        dirs[:] = [dirname for dirname in dirs if dirname != "__pycache__"]
        for filename in filenames:
            full_path = os.path.join(root, filename)
            relative_path = os.path.relpath(full_path, _repo_root()).replace("\\", "/")
            if _is_generated_package_metadata_path(relative_path):
                generated_metadata_files.append(relative_path)

    assert _filtered_zephyr_vlm_source_files() == allowed_source_files
    assert all(_is_generated_package_metadata_path(path) for path in generated_metadata_files)
    for runtime_path in sorted(_RUNTIME_DRIFT_FILES):
        assert not _is_generated_package_metadata_path(runtime_path)


def test_vlm_package_import_exposure_no_production_zephyr_vlm_imports_added() -> None:
    production_root = _repo_path("packages/zephyr-core/src/zephyr_core")
    findings: list[str] = []
    for root, dirs, filenames in os.walk(production_root):
        dirs[:] = [dirname for dirname in dirs if dirname != "tests" and dirname != "__pycache__"]
        for filename in filenames:
            if not filename.endswith(".py"):
                continue
            full_path = os.path.join(root, filename)
            relative_path = os.path.relpath(full_path, _repo_root()).replace("\\", "/")
            if _contains_executable_zephyr_vlm_import(relative_path):
                findings.append(relative_path)

    assert findings == []


def test_vlm_package_import_exposure_existing_plan_gates_remain_false_only() -> None:
    contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_import_exposure_plan_contracts.py"
    )
    contract_test_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/tests/"
        "test_vlm_package_import_exposure_plan_contracts.py"
    )

    for marker in sorted(_PLAN_GATE_MARKERS):
        assert marker in contract_text
        assert marker in contract_test_text
    assert "test_boundary_set_rejects_any_false_gated_field_true" in contract_test_text
    assert "test_import_exposure_gate_false_fields_must_be_false" in contract_test_text
