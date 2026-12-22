from __future__ import annotations

import ast
import os
import tomllib
from collections.abc import Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))
_SKELETON_ROOT = "packages/zephyr-vlm"
_README_PATH = "packages/zephyr-vlm/README.md"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_INIT_PATH = "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
_PY_TYPED_PATH = "packages/zephyr-vlm/src/zephyr_vlm/py.typed"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_UV_LOCK_PATH = "uv.lock"

_ALLOWED_SOURCE_FILES = {
    os.path.normpath(_INIT_PATH),
    os.path.normpath(_PY_TYPED_PATH),
    os.path.normpath(_RUNTIME_PATH),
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
_FORBIDDEN_TEST_IMPORTS = {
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
}
_RUNTIME_DEPENDENCY_NAME_MARKERS = {
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama-cpp",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "deepseek",
    "paddleocr",
    "requests",
    "httpx",
    "openai",
    "anthropic",
}
_INERT_FALSE_FLAGS = {
    "RUNTIME_AVAILABLE",
    "WORKER_AVAILABLE",
    "PROVIDER_ADAPTER_AVAILABLE",
    "DEPENDENCIES_DECLARED",
    "MODEL_DOWNLOAD_AVAILABLE",
    "GPU_RUNTIME_AVAILABLE",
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
        return tomllib.load(handle)


def _parse(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _import_names(tree: ast.Module) -> list[str]:
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.append(node.module or "")
    return names


def _is_forbidden_import(name: str, forbidden: str) -> bool:
    return name == forbidden or name.startswith(f"{forbidden}.")


def test_vlm_package_skeleton_files_exist() -> None:
    assert os.path.isdir(_repo_path(_SKELETON_ROOT))
    assert os.path.isfile(_repo_path(_README_PATH))
    assert os.path.isfile(_repo_path(_PACKAGE_PYPROJECT_PATH))
    assert os.path.isfile(_repo_path(_INIT_PATH))
    assert os.path.isfile(_repo_path(_PY_TYPED_PATH))


def test_vlm_package_skeleton_pyproject_is_minimal_and_inert() -> None:
    pyproject = _read_toml(_PACKAGE_PYPROJECT_PATH)
    project = cast("Mapping[str, object]", pyproject["project"])

    assert project["name"] == "zephyr-vlm"
    assert project["version"] == "0.1.0"
    assert project["requires-python"] == ">=3.12"
    assert project["dependencies"] == []
    assert "optional-dependencies" not in project
    assert "scripts" not in project
    assert "entry-points" not in project
    assert "dependency-groups" not in pyproject
    assert "tool" not in pyproject
    assert "build-system" not in pyproject
    assert not any(
        marker in _read_text(_PACKAGE_PYPROJECT_PATH).lower()
        for marker in _RUNTIME_DEPENDENCY_NAME_MARKERS
    )


def test_vlm_package_skeleton_root_project_has_only_internal_zephyr_vlm_wiring() -> None:
    root_pyproject = _read_toml(_ROOT_PYPROJECT_PATH)
    root_text = _read_text(_ROOT_PYPROJECT_PATH)
    project = cast("Mapping[str, object]", root_pyproject["project"])
    dependency_groups = cast("Mapping[str, object]", root_pyproject["dependency-groups"])
    dev_group = cast("list[object]", dependency_groups["dev"])
    lint_group = cast("list[object]", dependency_groups["lint"])
    test_group = cast("list[object]", dependency_groups["test"])
    tool = cast("Mapping[str, object]", root_pyproject["tool"])
    uv = cast("Mapping[str, object]", tool["uv"])
    sources = cast("Mapping[str, object]", uv["sources"])

    assert "zephyr-vlm" not in cast("list[object]", project["dependencies"])
    assert "zephyr-vlm" in dev_group
    assert "zephyr-vlm" not in lint_group
    assert "zephyr-vlm" not in test_group
    assert sources["zephyr-vlm"] == {"workspace": True}
    assert "zephyr-vlm = { workspace = true }" in root_text


def test_vlm_package_skeleton_uv_lock_has_no_new_third_party_dependencies() -> None:
    lock_text = _read_text(_UV_LOCK_PATH).lower()
    if 'name = "zephyr-vlm"' not in lock_text:
        return

    package_sections = lock_text.split("[[package]]")
    zephyr_vlm_sections = [
        section
        for section in package_sections
        if section.lstrip().startswith('name = "zephyr-vlm"')
    ]
    assert len(zephyr_vlm_sections) == 1
    zephyr_vlm_section = zephyr_vlm_sections[0]
    assert 'source = { editable = "packages/zephyr-vlm" }' in zephyr_vlm_section
    assert "dependencies =" not in zephyr_vlm_section
    assert "requires-dist" not in zephyr_vlm_section
    assert not any(marker in zephyr_vlm_section for marker in _RUNTIME_DEPENDENCY_NAME_MARKERS)


def test_vlm_package_skeleton_has_no_source_files_except_inert_init_and_marker() -> None:
    source_files: set[str] = set()
    generated_metadata_files: set[str] = set()
    source_root = _repo_path("packages/zephyr-vlm/src")
    for root, dirs, files in os.walk(source_root):
        dirs[:] = [dirname for dirname in dirs if not dirname.endswith(".egg-info")]
        for filename in files:
            relative = os.path.normpath(os.path.relpath(os.path.join(root, filename), _REPO_ROOT))
            if _is_generated_package_metadata_path(relative):
                generated_metadata_files.add(relative)
                continue
            source_files.add(relative)
    for root, _dirs, files in os.walk(source_root):
        for filename in files:
            relative = os.path.normpath(os.path.relpath(os.path.join(root, filename), _REPO_ROOT))
            if _is_generated_package_metadata_path(relative):
                generated_metadata_files.add(relative)

    assert source_files == _ALLOWED_SOURCE_FILES
    assert all(_is_generated_package_metadata_path(path) for path in generated_metadata_files)
    assert _runtime_skeleton_is_inert()


def test_vlm_package_skeleton_init_has_only_future_import_and_inert_metadata() -> None:
    tree = _parse(_INIT_PATH)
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
    assigned_names = {
        target.id
        for node in tree.body
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    function_defs = [node.name for node in tree.body if isinstance(node, ast.FunctionDef)]
    class_defs = [node.name for node in tree.body if isinstance(node, ast.ClassDef)]

    assert non_future_imports == []
    assert assigned_names == {
        "__all__",
        "PACKAGE_NAME",
        "PACKAGE_STATUS",
        "PACKAGE_PHASE",
        "RUNTIME_AVAILABLE",
        "WORKER_AVAILABLE",
        "PROVIDER_ADAPTER_AVAILABLE",
        "DEPENDENCIES_DECLARED",
        "MODEL_DOWNLOAD_AVAILABLE",
        "GPU_RUNTIME_AVAILABLE",
    }
    assert function_defs == []
    assert class_defs == []


def test_vlm_package_skeleton_init_false_flags_are_static() -> None:
    tree = _parse(_INIT_PATH)
    constants: dict[str, object] = {}
    for node in tree.body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if isinstance(target, ast.Name) and isinstance(node.value, ast.Constant):
            constants[target.id] = node.value.value

    assert constants["PACKAGE_NAME"] == "zephyr-vlm"
    assert constants["PACKAGE_STATUS"] == "skeleton_only"
    assert constants["PACKAGE_PHASE"] == "P6K-VLM-PACKAGE-SKELETON1-FIX1"
    assert {key: constants[key] for key in _INERT_FALSE_FLAGS} == {
        "RUNTIME_AVAILABLE": False,
        "WORKER_AVAILABLE": False,
        "PROVIDER_ADAPTER_AVAILABLE": False,
        "DEPENDENCIES_DECLARED": False,
        "MODEL_DOWNLOAD_AVAILABLE": False,
        "GPU_RUNTIME_AVAILABLE": False,
    }


def test_vlm_package_skeleton_readme_asserts_no_runtime_dependency_or_provider_surface() -> None:
    readme = _read_text(_README_PATH)

    assert "status: inert uv-compatible skeleton only" in readme
    assert 'members = ["packages/*"]' in readme
    assert "There is no root dependency wiring" in readme
    assert "no runtime" in readme
    assert "no worker" in readme
    assert "no provider adapter" in readme
    assert "no model download" in readme
    assert "no dependencies" in readme
    assert "no optional dependencies" in readme
    assert "no scripts or entrypoints" in readme
    assert "no GPU runtime" in readme
    assert "no provider calls" in readme
    assert "no red-team or eval runtime" in readme


def test_vlm_package_skeleton_no_zephyr_ocr_package_exists() -> None:
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_vlm_package_skeleton_has_no_forbidden_runtime_files() -> None:
    forbidden_paths = [
        filename
        for filename in _FORBIDDEN_RUNTIME_FILES
        if os.path.exists(_repo_path(f"packages/zephyr-vlm/src/zephyr_vlm/{filename}"))
    ]

    assert forbidden_paths == []
    assert os.path.exists(_repo_path(_RUNTIME_PATH))
    assert _runtime_skeleton_is_inert()


def _runtime_skeleton_is_inert() -> bool:
    tree = _parse(_RUNTIME_PATH)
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


def test_vlm_package_skeleton_files_contain_no_runtime_or_secret_material() -> None:
    findings: list[str] = []
    for path in (_README_PATH, _PACKAGE_PYPROJECT_PATH, _INIT_PATH, _PY_TYPED_PATH, _RUNTIME_PATH):
        text = _read_text(path).lower()
        for marker in _FORBIDDEN_SKELETON_STRINGS:
            if marker in text:
                findings.append(f"{path}: {marker}")

    assert findings == []


def test_vlm_package_skeleton_boundary_test_imports_no_runtime_packages() -> None:
    findings: list[str] = []
    test_path = "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_skeleton_boundary.py"
    for name in _import_names(_parse(test_path)):
        for forbidden in _FORBIDDEN_TEST_IMPORTS:
            if _is_forbidden_import(name, forbidden):
                findings.append(name)

    assert findings == []
