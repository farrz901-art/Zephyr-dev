from __future__ import annotations

import ast
import os
import tomllib
from collections.abc import Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))
_ROOT_PYPROJECT = "pyproject.toml"
_UV_LOCK = "uv.lock"
_SKELETON_PYPROJECT = "packages/zephyr-vlm/pyproject.toml"
_SKELETON_README = "packages/zephyr-vlm/README.md"
_SKELETON_INIT = "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
_SKELETON_PY_TYPED = "packages/zephyr-vlm/src/zephyr_vlm/py.typed"
_SKELETON_RUNTIME = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_EXISTING_ROOT_PROJECT_DEPENDENCIES = {
    "boto3>=1.42.97",
    "clickhouse-connect>=0.15.1",
    "psycopg>=3.3.3",
    "pymongo>=4.17.0",
}
_FORBIDDEN_VLM_DEPENDENCY_MARKERS = {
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
_FORBIDDEN_SKELETON_STRINGS = {
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "cuda",
    "tensorrt",
    "onnxruntime",
    "deepseek",
    "paddleocr",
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
_FORBIDDEN_RUNTIME_FILES = {
    "worker.py",
    "provider.py",
    "adapter.py",
    "model.py",
    "gpu.py",
    "cli.py",
    "config.py",
    "assets.py",
    "eval.py",
    "redteam.py",
}
_EXPECTED_INIT_CONSTANTS: dict[str, object] = {
    "PACKAGE_NAME": "zephyr-vlm",
    "PACKAGE_STATUS": "skeleton_only",
    "PACKAGE_PHASE": "P6K-VLM-PACKAGE-SKELETON1-FIX1",
    "RUNTIME_AVAILABLE": False,
    "WORKER_AVAILABLE": False,
    "PROVIDER_ADAPTER_AVAILABLE": False,
    "DEPENDENCIES_DECLARED": False,
    "MODEL_DOWNLOAD_AVAILABLE": False,
    "GPU_RUNTIME_AVAILABLE": False,
}


def _repo_path(relative_path: str) -> str:
    return os.path.join(_REPO_ROOT, *relative_path.split("/"))


def _is_generated_package_metadata_path(relative_path: str) -> bool:
    return any(part.endswith(".egg-info") for part in os.path.normpath(relative_path).split(os.sep))


def _read_text(relative_path: str) -> str:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return handle.read()


def _read_toml(relative_path: str) -> dict[str, object]:
    with open(_repo_path(relative_path), "rb") as handle:
        return cast("dict[str, object]", tomllib.load(handle))


def _as_mapping(value: object) -> Mapping[str, object]:
    assert isinstance(value, Mapping)
    return cast("Mapping[str, object]", value)


def _as_string_list(value: object) -> list[str]:
    assert isinstance(value, list)
    return [item for item in cast("list[object]", value) if isinstance(item, str)]


def _uv_lock_package(name: str) -> Mapping[str, object]:
    lock = _read_toml(_UV_LOCK)
    packages = lock.get("package")
    assert isinstance(packages, list)
    matches: list[Mapping[str, object]] = []
    for item in cast("list[object]", packages):
        if isinstance(item, Mapping):
            package = cast("Mapping[str, object]", item)
            if package.get("name") == name:
                matches.append(package)
    assert len(matches) == 1
    return matches[0]


def test_vlm_package_registration_root_pyproject_has_internal_dev_wiring_only() -> None:
    root = _read_toml(_ROOT_PYPROJECT)
    project = _as_mapping(root["project"])
    dependency_groups = _as_mapping(root["dependency-groups"])
    dev_group = _as_string_list(dependency_groups["dev"])
    lint_group = _as_string_list(dependency_groups["lint"])
    test_group = cast("list[object]", dependency_groups["test"])
    tool = _as_mapping(root["tool"])
    uv = _as_mapping(tool["uv"])
    sources = _as_mapping(uv["sources"])

    assert set(_as_string_list(project["dependencies"])) == _EXISTING_ROOT_PROJECT_DEPENDENCIES
    assert "zephyr-vlm" in dev_group
    assert "zephyr-vlm" not in lint_group
    assert "zephyr-vlm" not in test_group
    assert sources["zephyr-vlm"] == {"workspace": True}
    assert "zephyr-vlm = { workspace = true }" in _read_text(_ROOT_PYPROJECT)


def test_vlm_package_registration_root_pyproject_has_no_vlm_runtime_dependencies_or_entrypoints() -> (  # noqa: E501
    None
):
    root = _read_toml(_ROOT_PYPROJECT)
    dependency_groups = _as_mapping(root["dependency-groups"])
    dev_group_text = "\n".join(_as_string_list(dependency_groups["dev"])).lower()
    sources_text = str(_as_mapping(_as_mapping(root["tool"])["uv"])["sources"]).lower()
    project = _as_mapping(root["project"])

    assert not any(marker in dev_group_text for marker in _FORBIDDEN_VLM_DEPENDENCY_MARKERS)
    assert not any(marker in sources_text for marker in _FORBIDDEN_VLM_DEPENDENCY_MARKERS)
    assert "scripts" not in project
    assert "entry-points" not in project
    assert "entry_points" not in project
    assert "optional-dependencies" not in project


def test_vlm_package_registration_uv_lock_internal_workspace_metadata_only() -> None:
    lock = _read_toml(_UV_LOCK)
    manifest = _as_mapping(lock["manifest"])
    members = _as_string_list(manifest["members"])
    root_package = _uv_lock_package("zephyr")
    root_dev = _as_mapping(root_package["dev-dependencies"])
    root_dev_names = {
        str(_as_mapping(item)["name"]) for item in cast("list[object]", root_dev["dev"])
    }
    root_metadata = _as_mapping(root_package["metadata"])
    root_requires_dev = _as_mapping(root_metadata["requires-dev"])
    root_requires_dev_names = {
        str(_as_mapping(item)["name"]) for item in cast("list[object]", root_requires_dev["dev"])
    }
    vlm_package = _uv_lock_package("zephyr-vlm")
    source = _as_mapping(vlm_package["source"])

    assert "zephyr-vlm" in members
    assert "zephyr-vlm" in root_dev_names
    assert "zephyr-vlm" in root_requires_dev_names
    assert source == {"editable": "packages/zephyr-vlm"}
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        assert edge_key not in vlm_package


def test_vlm_package_registration_uv_lock_has_no_new_vlm_third_party_packages() -> None:
    vlm_package = _uv_lock_package("zephyr-vlm")
    source = _as_mapping(vlm_package["source"])
    package_text = str(vlm_package).lower()

    assert source == {"editable": "packages/zephyr-vlm"}
    assert not any(marker in package_text for marker in _FORBIDDEN_VLM_DEPENDENCY_MARKERS)


def test_vlm_package_registration_skeleton_pyproject_remains_inert() -> None:
    pyproject = _read_toml(_SKELETON_PYPROJECT)
    project = _as_mapping(pyproject["project"])

    assert project["name"] == "zephyr-vlm"
    assert project["dependencies"] == []
    assert "optional-dependencies" not in project
    assert "scripts" not in project
    assert "entry-points" not in project
    assert "entry_points" not in project
    assert "dependency-groups" not in pyproject
    assert "tool" not in pyproject
    assert "build-system" not in pyproject


def test_vlm_package_registration_skeleton_init_remains_inert() -> None:
    tree = ast.parse(_read_text(_SKELETON_INIT), filename=_SKELETON_INIT)
    imports = [node for node in tree.body if isinstance(node, (ast.Import, ast.ImportFrom))]
    non_future_imports = [
        node
        for node in imports
        if not (
            isinstance(node, ast.ImportFrom)
            and node.module == "__future__"
            and [alias.name for alias in node.names] == ["annotations"]
        )
    ]
    constants: dict[str, object] = {}
    runtime_symbols: list[str] = []
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name):
                constants[target.id] = ast.literal_eval(node.value)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            runtime_symbols.append(node.name)

    assert non_future_imports == []
    assert runtime_symbols == []
    for key, value in _EXPECTED_INIT_CONSTANTS.items():
        assert constants[key] == value
    assert _read_text(_SKELETON_PY_TYPED) == ""


def test_vlm_package_registration_has_no_runtime_files_or_ocr_package() -> None:
    source_root = _repo_path("packages/zephyr-vlm/src/zephyr_vlm")
    package_src_root = _repo_path("packages/zephyr-vlm/src")
    runtime_files = [
        filename
        for filename in sorted(_FORBIDDEN_RUNTIME_FILES)
        if os.path.exists(os.path.join(source_root, filename))
    ]
    source_files: set[str] = set()
    generated_metadata_files: set[str] = set()
    for root, dirs, files in os.walk(package_src_root):
        dirs[:] = [dirname for dirname in dirs if not dirname.endswith(".egg-info")]
        for filename in files:
            relative = os.path.normpath(os.path.relpath(os.path.join(root, filename), _REPO_ROOT))
            if _is_generated_package_metadata_path(relative):
                generated_metadata_files.add(relative)
                continue
            source_files.add(relative)
    for root, _dirs, files in os.walk(package_src_root):
        for filename in files:
            relative = os.path.normpath(os.path.relpath(os.path.join(root, filename), _REPO_ROOT))
            if _is_generated_package_metadata_path(relative):
                generated_metadata_files.add(relative)

    assert runtime_files == []
    assert source_files == {
        os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm/__init__.py"),
        os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm/py.typed"),
        os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm/runtime.py"),
    }
    assert _runtime_skeleton_is_inert()
    assert all(_is_generated_package_metadata_path(path) for path in generated_metadata_files)
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_vlm_package_registration_generated_egg_info_is_metadata_not_source() -> None:
    assert _is_generated_package_metadata_path(
        os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm.egg-info/PKG-INFO")
    )
    assert _is_generated_package_metadata_path(
        os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm.egg-info/SOURCES.txt")
    )
    assert not _is_generated_package_metadata_path(
        os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm/runtime.py")
    )
    assert not _is_generated_package_metadata_path(
        os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm/provider.py")
    )


def test_vlm_package_registration_skeleton_files_have_no_forbidden_material_strings() -> None:
    skeleton_text = "\n".join(
        [
            _read_text(_SKELETON_README),
            _read_text(_SKELETON_PYPROJECT),
            _read_text(_SKELETON_INIT),
            _read_text(_SKELETON_PY_TYPED),
            _read_text(_SKELETON_RUNTIME),
        ]
    ).lower()

    assert not any(marker in skeleton_text for marker in _FORBIDDEN_SKELETON_STRINGS)


def _runtime_skeleton_is_inert() -> bool:
    tree = ast.parse(_read_text(_SKELETON_RUNTIME), filename=_SKELETON_RUNTIME)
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


def test_vlm_package_registration_retargeted_audits_keep_runtime_denial_checks() -> None:
    audit_paths = [
        "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_skeleton_boundary.py",
        "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_skeleton_boundary_audit.py",
        "packages/zephyr-core/src/zephyr_core/tests/"
        "test_vlm_package_registration_plan_boundary_audit.py",
    ]
    for path in audit_paths:
        text = _read_text(path)
        assert "workspace" in text
        assert "dependencies" in text
        assert "runtime" in text
        assert "zephyr-ocr" in text
