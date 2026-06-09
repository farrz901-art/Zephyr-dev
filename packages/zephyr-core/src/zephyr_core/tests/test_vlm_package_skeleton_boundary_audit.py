from __future__ import annotations

import ast
import tomllib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_ROOT = Path(__file__).resolve().parents[5]

_SKELETON_ROOT = _ROOT / "packages/zephyr-vlm"
_README_PATH = _ROOT / "packages/zephyr-vlm/README.md"
_PACKAGE_PYPROJECT_PATH = _ROOT / "packages/zephyr-vlm/pyproject.toml"
_INIT_PATH = _ROOT / "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
_PY_TYPED_PATH = _ROOT / "packages/zephyr-vlm/src/zephyr_vlm/py.typed"
_RUNTIME_PATH = _ROOT / "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_ROOT_PYPROJECT_PATH = _ROOT / "pyproject.toml"
_UV_LOCK_PATH = _ROOT / "uv.lock"

_REQUIRED_FILES = (
    _README_PATH,
    _PACKAGE_PYPROJECT_PATH,
    _INIT_PATH,
    _PY_TYPED_PATH,
    _ROOT_PYPROJECT_PATH,
    _UV_LOCK_PATH,
)

_STALE_AUDIT_PATHS = (
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_provider_boundary_audit.py",
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_modelcard_boundary_audit.py",
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_license_boundary_audit.py",
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_safety_boundary_audit.py",
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_redteam_boundary_audit.py",
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_runtime_plan_boundary_audit.py",
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_plan_boundary_audit.py",
)

_FORBIDDEN_RUNTIME_FILES = (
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
)

_ALLOWED_SOURCE_FILES = {
    (_ROOT / "packages/zephyr-vlm/src/zephyr_vlm/__init__.py").as_posix(),
    (_ROOT / "packages/zephyr-vlm/src/zephyr_vlm/py.typed").as_posix(),
    (_ROOT / "packages/zephyr-vlm/src/zephyr_vlm/runtime.py").as_posix(),
}

_FORBIDDEN_MATERIAL_STRINGS = (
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
)

_RUNTIME_DEPENDENCY_MARKERS = (
    "torch",
    "paddle",
    "transformers",
    "vllm",
    "llama",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "deepseek",
    "paddleocr",
    "openai",
    "anthropic",
    "requests",
    "httpx",
)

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

_EXPECTED_INIT_EXPORTS = tuple(_EXPECTED_INIT_CONSTANTS)

_README_REQUIRED_MARKERS = (
    "status: inert uv-compatible skeleton only",
    'members = ["packages/*"]',
    "The package pyproject exists only for workspace compatibility",
    "There is no root dependency wiring",
    "no runtime",
    "no worker",
    "no provider adapter",
    "no model download",
    "no dependencies",
    "no optional dependencies",
    "no scripts or entrypoints",
    "no GPU runtime",
    "no provider calls",
    "no red-team or eval runtime",
)

_RETARGETED_AUDIT_REQUIRED_MARKERS = (
    "_audit_inert_zephyr_vlm_skeleton",
    "forbidden runtime skeleton drift",
    "forbidden package source file",
    "dependencies not empty",
    "__all__ exposes non-inert symbol",
    "forbidden material",
)

_RETARGETED_AUDIT_FORBIDDEN_SNIPPETS = (
    '_finding("packages/zephyr-vlm", "package directory must not exist")',
    '_finding("packages/zephyr-vlm", "forbidden package exists")',
    '_finding(_ROOT / "packages/zephyr-vlm", "zephyr-vlm package exists")',
    'Path("packages/zephyr-vlm"), Path("packages/zephyr-ocr")',
    '("packages/zephyr-vlm", "packages/zephyr-ocr")',
)


def _rel(path: Path) -> str:
    return path.relative_to(_ROOT).as_posix()


def _is_generated_package_metadata_path(path: Path | str) -> bool:
    return any(part.endswith(".egg-info") for part in Path(path).parts)


def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _read_toml(path: Path) -> Mapping[str, object]:
    with path.open("rb") as handle:
        return cast("Mapping[str, object]", tomllib.load(handle))


def _as_mapping(value: object) -> Mapping[str, object]:
    assert isinstance(value, Mapping)
    return cast("Mapping[str, object]", value)


def _as_sequence(value: object) -> Sequence[object]:
    assert isinstance(value, Sequence)
    assert not isinstance(value, str)
    return cast("Sequence[object]", value)


def _section_for_package(lock_text: str, package_name: str) -> str | None:
    marker = f'name = "{package_name}"'
    for section in lock_text.split("[[package]]"):
        if section.lstrip().startswith(marker):
            return section
    return None


def _init_tree() -> ast.Module:
    return ast.parse(_read_text(_INIT_PATH), filename=_rel(_INIT_PATH))


def _import_names(tree: ast.Module) -> list[str]:
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.append(node.module or "")
    return names


def _init_constants() -> dict[str, object]:
    constants: dict[str, object] = {}
    for node in _init_tree().body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if isinstance(target, ast.Name) and isinstance(node.value, ast.Constant):
            constants[target.id] = node.value.value
    return constants


def _init_exports() -> list[str]:
    for node in _init_tree().body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(
            isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets
        ):
            continue
        exported = ast.literal_eval(node.value)
        assert isinstance(exported, list)
        exported_items = cast("list[object]", exported)
        assert all(isinstance(item, str) for item in exported_items)
        return cast("list[str]", exported_items)
    return []


def _runtime_skeleton_is_inert() -> bool:
    tree = ast.parse(_read_text(_RUNTIME_PATH), filename=_rel(_RUNTIME_PATH))
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            return False
        if isinstance(node, ast.Import):
            return False
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            if node.module != "typing" or [alias.name for alias in node.names] != ["Final"]:
                return False
    return True


def _uv_lock_data() -> Mapping[str, object]:
    return _read_toml(_UV_LOCK_PATH)


def _uv_lock_zephyr_vlm_package() -> Mapping[str, object]:
    lock = _uv_lock_data()
    packages = _as_sequence(lock["package"])
    matches = [
        _as_mapping(package)
        for package in packages
        if _as_mapping(package).get("name") == "zephyr-vlm"
    ]
    assert len(matches) == 1
    return matches[0]


def test_vlm_package_skeleton_qa1_has_required_files() -> None:
    assert _SKELETON_ROOT.is_dir()
    assert [path for path in _REQUIRED_FILES if not path.is_file()] == []


def test_vlm_package_skeleton_qa1_pyproject_is_inert() -> None:
    pyproject = _read_toml(_PACKAGE_PYPROJECT_PATH)
    project = _as_mapping(pyproject["project"])
    pyproject_text = _read_text(_PACKAGE_PYPROJECT_PATH).lower()

    assert project["name"] == "zephyr-vlm"
    assert project["version"] == "0.1.0"
    assert project["requires-python"] == ">=3.12"
    assert project["dependencies"] == []
    assert "optional-dependencies" not in project
    assert "scripts" not in project
    assert "entry-points" not in project
    assert "entry_points" not in project
    assert "dependency-groups" not in pyproject
    assert "tool" not in pyproject
    assert "build-system" not in pyproject
    assert not any(marker in pyproject_text for marker in _RUNTIME_DEPENDENCY_MARKERS)


def test_vlm_package_skeleton_qa1_root_pyproject_has_only_internal_zephyr_vlm_wiring() -> None:
    root = _read_toml(_ROOT_PYPROJECT_PATH)
    project = _as_mapping(root["project"])
    dependency_groups = _as_mapping(root["dependency-groups"])
    dev_group = _as_sequence(dependency_groups["dev"])
    lint_group = _as_sequence(dependency_groups["lint"])
    test_group = _as_sequence(dependency_groups["test"])
    sources = _as_mapping(_as_mapping(_as_mapping(root["tool"])["uv"])["sources"])
    root_text = _read_text(_ROOT_PYPROJECT_PATH)

    assert "zephyr-vlm" not in _as_sequence(project["dependencies"])
    assert "zephyr-vlm" in dev_group
    assert "zephyr-vlm" not in lint_group
    assert "zephyr-vlm" not in test_group
    assert sources["zephyr-vlm"] == {"workspace": True}
    assert "zephyr-vlm = { workspace = true }" in root_text


def test_vlm_package_skeleton_qa1_uv_lock_workspace_metadata_only() -> None:
    lock = _uv_lock_data()
    manifest = _as_mapping(lock["manifest"])
    members = {str(member) for member in _as_sequence(manifest["members"])}
    package = _uv_lock_zephyr_vlm_package()
    source = _as_mapping(package["source"])
    lock_text = _read_text(_UV_LOCK_PATH)
    package_section = _section_for_package(lock_text, "zephyr-vlm")

    assert "zephyr-vlm" in members
    assert package["name"] == "zephyr-vlm"
    assert package["version"] == "0.1.0"
    assert source == {"editable": "packages/zephyr-vlm"}
    assert package_section is not None
    assert "dependencies =" not in package_section
    assert "requires-dist" not in package_section
    assert not any(marker in package_section.lower() for marker in _RUNTIME_DEPENDENCY_MARKERS)


def test_vlm_package_skeleton_qa1_init_is_inert_metadata_only() -> None:
    tree = _init_tree()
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
    function_defs = [
        node.name for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    ]
    class_defs = [node.name for node in tree.body if isinstance(node, ast.ClassDef)]

    assert non_future_imports == []
    assert function_defs == []
    assert class_defs == []
    assert _init_constants() == _EXPECTED_INIT_CONSTANTS
    assert _init_exports() == list(_EXPECTED_INIT_EXPORTS)


def test_vlm_package_skeleton_qa1_readme_states_no_runtime_dependency_or_provider() -> None:
    readme = _read_text(_README_PATH)

    assert [marker for marker in _README_REQUIRED_MARKERS if marker not in readme] == []


def test_vlm_package_skeleton_qa1_has_no_forbidden_runtime_files() -> None:
    forbidden_paths = [
        _SKELETON_ROOT / "src/zephyr_vlm" / filename
        for filename in _FORBIDDEN_RUNTIME_FILES
        if (_SKELETON_ROOT / "src/zephyr_vlm" / filename).exists()
    ]
    source_files = {
        path.as_posix()
        for path in (_SKELETON_ROOT / "src").rglob("*")
        if path.is_file() and not _is_generated_package_metadata_path(path)
    }
    generated_metadata_files = {
        path.as_posix()
        for path in (_SKELETON_ROOT / "src").rglob("*")
        if path.is_file() and _is_generated_package_metadata_path(path)
    }

    assert forbidden_paths == []
    assert source_files == _ALLOWED_SOURCE_FILES
    assert _RUNTIME_PATH.is_file()
    assert _runtime_skeleton_is_inert()
    assert all(_is_generated_package_metadata_path(path) for path in generated_metadata_files)
    assert not (_SKELETON_ROOT / "tests").exists()


def test_vlm_package_skeleton_qa1_has_no_forbidden_material_strings() -> None:
    findings: list[str] = []
    for path in (_README_PATH, _PACKAGE_PYPROJECT_PATH, _INIT_PATH, _PY_TYPED_PATH, _RUNTIME_PATH):
        text = _read_text(path).lower()
        for marker in _FORBIDDEN_MATERIAL_STRINGS:
            if marker in text:
                findings.append(f"{_rel(path)}: {marker}")

    assert findings == []


def test_vlm_package_skeleton_qa1_stale_audits_are_retargeted_to_inert_skeleton() -> None:
    findings: list[str] = []
    for path in _STALE_AUDIT_PATHS:
        text = _read_text(path)
        for marker in _RETARGETED_AUDIT_REQUIRED_MARKERS:
            if marker not in text:
                findings.append(f"{_rel(path)} missing {marker}")
        for snippet in _RETARGETED_AUDIT_FORBIDDEN_SNIPPETS:
            if snippet in text:
                findings.append(f"{_rel(path)} still has stale package ban {snippet}")

    assert findings == []


def test_vlm_package_skeleton_qa1_no_zephyr_ocr_package() -> None:
    assert not (_ROOT / "packages/zephyr-ocr").exists()


def test_vlm_package_skeleton_qa1_scans_required_files() -> None:
    missing = [
        _rel(path)
        for path in (
            *_REQUIRED_FILES,
            *_STALE_AUDIT_PATHS,
        )
        if not path.exists()
    ]

    assert missing == []
    imports = _import_names(ast.parse(_read_text(Path(__file__)), filename=__file__))
    assert imports == [
        "__future__",
        "ast",
        "tomllib",
        "collections.abc",
        "pathlib",
        "typing",
        "pytest",
    ]
