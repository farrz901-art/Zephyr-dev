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
_RUNTIME_SKELETON_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_RUNTIME_MARKERS = {
    "runtime",
    "worker",
    "provider",
    "adapter",
    "model",
    "gpu",
    "cli",
    "config",
    "assets",
    "eval",
    "redteam",
}
_ALLOWED_MARKER_TEXT = {
    "runtime_available",
    "worker_available",
    "provider_adapter_available",
    "model_download_available",
    "gpu_runtime_available",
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
_PLATFORM_OR_COMMERCIAL_MARKERS = {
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
_API_SURFACE_FILES = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_boundary.py",
    "docs/p6k/P6K_VLM_PACKAGE_API_SURFACE1_BOUNDARY.md",
    "validation/p6k_vlm_package_api_surface1_report.json",
)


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


def test_vlm_package_api_surface_current_public_api_is_metadata_only() -> None:
    tree = _parse("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
    assignments = _constant_assignments(tree)

    assert _literal_all(tree) == _EXPECTED_API_SURFACE
    assert assignments["PACKAGE_NAME"] == "zephyr-vlm"
    assert assignments["PACKAGE_STATUS"] == "skeleton_only"
    assert assignments["PACKAGE_PHASE"] == "P6K-VLM-PACKAGE-SKELETON1-FIX1"
    for flag_name in sorted(_FALSE_FLAGS):
        assert assignments[flag_name] is False
    for node in ast.walk(tree):
        assert not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
    assert set(_EXPECTED_API_SURFACE) <= assignments.keys()


def test_vlm_package_api_surface_has_no_runtime_or_non_metadata_exports() -> None:
    init_path = "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
    tree = _parse(init_path)
    init_text = _read_text(init_path).lower()
    scrubbed_text = init_text
    for allowed in sorted(_ALLOWED_MARKER_TEXT):
        scrubbed_text = scrubbed_text.replace(allowed, "")

    assert _literal_all(tree) == _EXPECTED_API_SURFACE
    for node in ast.walk(tree):
        assert not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef)
        assert not (
            isinstance(node, ast.Import | ast.ImportFrom)
            and not (isinstance(node, ast.ImportFrom) and node.module == "__future__")
        )
    assert [marker for marker in sorted(_RUNTIME_MARKERS) if marker in scrubbed_text] == []


def test_vlm_package_api_surface_package_pyproject_remains_dependency_free() -> None:
    pyproject = _read_toml("packages/zephyr-vlm/pyproject.toml")
    project = cast("Mapping[str, object]", pyproject.get("project", {}))
    pyproject_text = _read_text("packages/zephyr-vlm/pyproject.toml").lower()

    assert project.get("name") == "zephyr-vlm"
    assert project.get("dependencies") == []
    for forbidden_key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        assert forbidden_key not in project
    for forbidden_top_level in ("dependency-groups", "tool", "build-system"):
        assert forbidden_top_level not in pyproject
    assert [
        marker for marker in sorted(_FORBIDDEN_DEPENDENCY_MARKERS) if marker in pyproject_text
    ] == []


def test_vlm_package_api_surface_root_wiring_unchanged() -> None:
    pyproject = _read_toml("pyproject.toml")
    project = cast("Mapping[str, object]", pyproject.get("project", {}))
    dependency_groups = cast("Mapping[str, object]", pyproject.get("dependency-groups", {}))
    tool = cast("Mapping[str, object]", pyproject.get("tool", {}))
    uv_tool = cast("Mapping[str, object]", tool.get("uv", {}))
    sources = cast("Mapping[str, object]", uv_tool.get("sources", {}))

    assert "zephyr-vlm" in cast("list[object]", dependency_groups.get("dev", []))
    source_mapping = sources.get("zephyr-vlm")
    assert isinstance(source_mapping, Mapping)
    assert cast("Mapping[str, object]", source_mapping).get("workspace") is True
    assert "zephyr-vlm" not in cast("list[object]", project.get("dependencies", []))
    for group_name in ("lint", "test", "runtime"):
        assert "zephyr-vlm" not in cast("list[object]", dependency_groups.get(group_name, []))
    for project_key in ("scripts", "entry-points", "entry_points"):
        value = project.get(project_key)
        assert not isinstance(value, Mapping) or "zephyr-vlm" not in value


def test_vlm_package_api_surface_uv_lock_has_no_dependency_edges() -> None:
    entry = _zephyr_vlm_lock_entry()
    source = cast("Mapping[str, object]", entry.get("source", {}))
    entry_text = str(entry).lower()

    assert source.get("editable") == "packages/zephyr-vlm"
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        assert edge_key not in entry
    assert [
        marker for marker in sorted(_FORBIDDEN_DEPENDENCY_MARKERS) if marker in entry_text
    ] == []


def test_vlm_package_api_surface_no_new_zephyr_vlm_imports() -> None:
    allowed_test_import = (
        "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_import_exposure_boundary.py"
    )
    findings: list[str] = []
    production_roots = (
        "packages/zephyr-core/src/zephyr_core",
        "packages/it-stream",
        "packages/uns-stream",
        "packages/zephyr-ingest",
        "tools",
    )
    for production_root in production_roots:
        full_root = _repo_path(production_root)
        if not os.path.exists(full_root):
            continue
        for root, dirs, filenames in os.walk(full_root):
            dirs[:] = [
                dirname
                for dirname in dirs
                if dirname not in {"__pycache__", ".pytest_tmp_artifacts"}
                and not dirname.startswith(".")
                and not (
                    production_root == "packages/zephyr-core/src/zephyr_core" and dirname == "tests"
                )
            ]
            for filename in filenames:
                if not filename.endswith(".py"):
                    continue
                relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                    "\\", "/"
                )
                if _contains_executable_zephyr_vlm_import(relative_path):
                    findings.append(relative_path)

    test_imports: list[str] = []
    tests_root = _repo_path("packages/zephyr-core/src/zephyr_core/tests")
    for root, dirs, filenames in os.walk(tests_root):
        dirs[:] = [dirname for dirname in dirs if dirname != "__pycache__"]
        for filename in filenames:
            if not filename.endswith(".py"):
                continue
            relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                "\\", "/"
            )
            if _contains_executable_zephyr_vlm_import(relative_path):
                test_imports.append(relative_path)

    assert sorted(set(findings)) == []
    assert sorted(set(test_imports)) == [allowed_test_import]


def test_vlm_package_api_surface_no_runtime_worker_provider_model_gpu_files() -> None:
    assert [path for path in sorted(_RUNTIME_DRIFT_FILES) if os.path.exists(_repo_path(path))] == []
    assert os.path.exists(_repo_path(_RUNTIME_SKELETON_PATH))
    assert _runtime_skeleton_is_inert()
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_vlm_package_api_surface_generated_egg_info_is_not_tracked_or_source() -> None:
    allowed_source_files = [
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        _RUNTIME_SKELETON_PATH,
    ]
    generated_metadata_files: list[str] = []
    for root, dirs, filenames in os.walk(_repo_path("packages/zephyr-vlm/src")):
        dirs[:] = [dirname for dirname in dirs if dirname != "__pycache__"]
        for filename in filenames:
            relative_path = os.path.relpath(os.path.join(root, filename), _repo_root()).replace(
                "\\", "/"
            )
            if _is_generated_package_metadata_path(relative_path):
                generated_metadata_files.append(relative_path)

    assert _filtered_zephyr_vlm_source_files() == allowed_source_files
    assert all(_is_generated_package_metadata_path(path) for path in generated_metadata_files)


def test_vlm_package_api_surface_plan_gates_remain_false_only() -> None:
    contract_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/contracts/v2/"
        "vlm_package_api_surface_plan_contracts.py"
    )
    contract_test_text = _read_text(
        "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_api_surface_plan_contracts.py"
    )
    report = _read_json("validation/p6k_vlm_package_api_surface_plan_qa1_report.json")

    for marker in sorted(_PLAN_GATE_MARKERS):
        assert marker in contract_text
        assert marker in contract_test_text
    assert "test_boundary_set_rejects_any_false_gated_field_true" in contract_test_text
    assert "test_api_surface_gate_false_fields_must_be_false" in contract_test_text
    for marker in sorted(_PLAN_GATE_MARKERS):
        absent_key = f"{marker}_absent_verified"
        if absent_key in report:
            assert report[absent_key] is True


def test_vlm_package_api_surface_no_platform_shell_or_commercial_logic() -> None:
    skeleton_text = (
        _read_text("packages/zephyr-vlm/README.md")
        + "\n"
        + _read_text("packages/zephyr-vlm/pyproject.toml")
        + "\n"
        + _read_text("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
    ).lower()
    report = _read_json("validation/p6k_vlm_package_api_surface1_report.json")

    assert [
        marker for marker in sorted(_PLATFORM_OR_COMMERCIAL_MARKERS) if marker in skeleton_text
    ] == []
    assert report["plat_shell_logic_added"] is False
    assert report["account_web_billing_commercial_logic_added"] is False
    for path in _API_SURFACE_FILES:
        assert os.path.exists(_repo_path(path))
