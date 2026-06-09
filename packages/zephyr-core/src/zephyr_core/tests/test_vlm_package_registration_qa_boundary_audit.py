from __future__ import annotations

import ast
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))

_ROOT_PYPROJECT = "pyproject.toml"
_UV_LOCK = "uv.lock"
_REGISTRATION1_DOC = "docs/p6k/P6K_VLM_PACKAGE_REGISTRATION1_BOUNDARY.md"
_REGISTRATION1_REPORT = "validation/p6k_vlm_package_registration1_report.json"
_SKELETON_README = "packages/zephyr-vlm/README.md"
_SKELETON_PYPROJECT = "packages/zephyr-vlm/pyproject.toml"
_SKELETON_INIT = "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
_SKELETON_PY_TYPED = "packages/zephyr-vlm/src/zephyr_vlm/py.typed"
_SKELETON_RUNTIME = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_REGISTRATION_TEST = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_boundary.py"
)
_REGISTRATION_PLAN_AUDIT_TEST = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_vlm_package_registration_plan_boundary_audit.py"
)
_SKELETON_TEST = "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_skeleton_boundary.py"
_SKELETON_AUDIT_TEST = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_skeleton_boundary_audit.py"
)

_REQUIRED_SCANNED_FILES = {
    _ROOT_PYPROJECT,
    _UV_LOCK,
    _SKELETON_README,
    _SKELETON_PYPROJECT,
    _SKELETON_INIT,
    _SKELETON_PY_TYPED,
    _REGISTRATION1_DOC,
    _REGISTRATION1_REPORT,
    _REGISTRATION_TEST,
    _REGISTRATION_PLAN_AUDIT_TEST,
    _SKELETON_TEST,
    _SKELETON_AUDIT_TEST,
}

_ALLOWED_FILTERED_SOURCE_FILES = {
    os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm/__init__.py"),
    os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm/py.typed"),
    os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm/runtime.py"),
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
_FORBIDDEN_MATERIAL_STRINGS = _FORBIDDEN_VLM_DEPENDENCY_MARKERS | {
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
_README_REQUIRED_MARKERS = (
    "status: inert uv-compatible skeleton only",
    "no runtime",
    "no worker",
    "no provider adapter",
    "no model download",
    "no dependencies",
    "no optional dependencies",
    "no scripts or entrypoints",
    "no GPU runtime",
    "no provider calls",
)
_EXISTING_TEST_MARKERS = {
    "zephyr-vlm root dev wiring": ("zephyr-vlm", "dev_group", "workspace"),
    "tool uv sources workspace mapping": ("zephyr-vlm = { workspace = true }",),
    "uv lock editable workspace metadata": ("editable", "packages/zephyr-vlm"),
    "generated egg info handling": (".egg-info", "_is_generated_package_metadata_path"),
    "filtered inert source files": ("_ALLOWED_SOURCE_FILES", "__init__.py", "py.typed"),
    "runtime source drift denial": ("runtime.py", "provider.py", "worker.py"),
    "dependencies denial": ("dependencies", "requires-dist", "optional-dependencies"),
    "zephyr ocr denial": ("zephyr-ocr",),
}


def _repo_path(relative_path: str) -> str:
    return os.path.join(_REPO_ROOT, *relative_path.split("/"))


def _is_generated_package_metadata_path(relative_path: str) -> bool:
    return any(part.endswith(".egg-info") for part in os.path.normpath(relative_path).split(os.sep))


def _read_text(relative_path: str) -> str:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return handle.read()


def _read_toml(relative_path: str) -> Mapping[str, object]:
    with open(_repo_path(relative_path), "rb") as handle:
        return cast("Mapping[str, object]", tomllib.load(handle))


def _as_mapping(value: object) -> Mapping[str, object]:
    assert isinstance(value, Mapping)
    return cast("Mapping[str, object]", value)


def _as_sequence(value: object) -> Sequence[object]:
    assert isinstance(value, Sequence)
    assert not isinstance(value, str)
    return cast("Sequence[object]", value)


def _as_string_list(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in cast("list[object]", value) if isinstance(item, str)]


def _uv_lock_package(name: str) -> Mapping[str, object]:
    lock = _read_toml(_UV_LOCK)
    packages = _as_sequence(lock["package"])
    matches = [
        _as_mapping(package) for package in packages if _as_mapping(package).get("name") == name
    ]
    assert len(matches) == 1
    return matches[0]


def _uv_lock_package_section(name: str) -> str:
    marker = f'name = "{name}"'
    for section in _read_text(_UV_LOCK).split("[[package]]"):
        if section.lstrip().startswith(marker):
            return section
    return ""


def _init_tree() -> ast.Module:
    return ast.parse(_read_text(_SKELETON_INIT), filename=_SKELETON_INIT)


def _init_constants() -> dict[str, object]:
    constants: dict[str, object] = {}
    for node in _init_tree().body:
        if not isinstance(node, ast.Assign) or len(node.targets) != 1:
            continue
        target = node.targets[0]
        if isinstance(target, ast.Name):
            constants[target.id] = ast.literal_eval(node.value)
    return constants


def _filtered_source_files() -> tuple[set[str], set[str]]:
    source_root = _repo_path("packages/zephyr-vlm/src")
    source_files: set[str] = set()
    generated_metadata_files: set[str] = set()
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
    return source_files, generated_metadata_files


def _root_wiring_findings() -> list[str]:
    findings: list[str] = []
    root = _read_toml(_ROOT_PYPROJECT)
    project = _as_mapping(root["project"])
    dependency_groups = _as_mapping(root["dependency-groups"])
    dev_group = _as_string_list(dependency_groups["dev"])
    lint_group = _as_string_list(dependency_groups["lint"])
    test_group = _as_string_list(dependency_groups["test"])
    sources = _as_mapping(_as_mapping(_as_mapping(root["tool"])["uv"])["sources"])

    project_dependencies = _as_string_list(project["dependencies"])
    if any(dependency == "zephyr-vlm" for dependency in project_dependencies):
        findings.append("zephyr-vlm is listed in root project dependencies")
    if "zephyr-vlm" not in dev_group:
        findings.append("zephyr-vlm missing from root dev dependency group")
    if "zephyr-vlm" in lint_group or "zephyr-vlm" in test_group:
        findings.append("zephyr-vlm is directly wired into lint/test groups")
    if sources.get("zephyr-vlm") != {"workspace": True}:
        findings.append("zephyr-vlm root source mapping is not workspace=true")
    if "scripts" in project or "entry-points" in project or "entry_points" in project:
        findings.append("root project declares scripts or entrypoints")
    return findings


def _uv_lock_registration_findings() -> list[str]:
    findings: list[str] = []
    lock = _read_toml(_UV_LOCK)
    manifest = _as_mapping(lock["manifest"])
    members = {str(member) for member in _as_sequence(manifest["members"])}
    root_package = _uv_lock_package("zephyr")
    root_dev = _as_mapping(root_package["dev-dependencies"])
    root_dev_names = {str(_as_mapping(item)["name"]) for item in _as_sequence(root_dev["dev"])}
    root_metadata = _as_mapping(root_package["metadata"])
    root_requires_dev = _as_mapping(root_metadata["requires-dev"])
    root_requires_dev_names = {
        str(_as_mapping(item)["name"]) for item in _as_sequence(root_requires_dev["dev"])
    }
    vlm_package = _uv_lock_package("zephyr-vlm")
    source = _as_mapping(vlm_package["source"])

    if "zephyr-vlm" not in members:
        findings.append("uv.lock manifest members missing zephyr-vlm")
    if "zephyr-vlm" not in root_dev_names:
        findings.append("root dev lock metadata missing zephyr-vlm")
    if "zephyr-vlm" not in root_requires_dev_names:
        findings.append("root requires-dev lock metadata missing zephyr-vlm")
    if source != {"editable": "packages/zephyr-vlm"}:
        findings.append("zephyr-vlm lock source is not editable packages/zephyr-vlm")
    return findings


def _zephyr_vlm_dependency_edge_findings() -> list[str]:
    findings: list[str] = []
    package = _uv_lock_package("zephyr-vlm")
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        if edge_key in package:
            findings.append(f"zephyr-vlm lock package has dependency edge {edge_key}")
    return findings


def _dependency_surface_findings() -> list[str]:
    findings: list[str] = []
    root = _read_toml(_ROOT_PYPROJECT)
    dependency_groups = _as_mapping(root["dependency-groups"])
    dev_group_text = "\n".join(_as_string_list(dependency_groups["dev"])).lower()
    skeleton_text = _read_text(_SKELETON_PYPROJECT).lower()
    lock_section = _uv_lock_package_section("zephyr-vlm").lower()
    for marker in _FORBIDDEN_VLM_DEPENDENCY_MARKERS:
        if marker in dev_group_text:
            findings.append(f"root dev group contains VLM dependency marker {marker}")
        if marker in skeleton_text:
            findings.append(f"zephyr-vlm pyproject contains VLM dependency marker {marker}")
        if marker in lock_section:
            findings.append(f"zephyr-vlm lock section contains VLM dependency marker {marker}")
    return findings


def _skeleton_inertness_findings() -> list[str]:
    findings: list[str] = []
    pyproject = _read_toml(_SKELETON_PYPROJECT)
    project = _as_mapping(pyproject["project"])
    if project.get("name") != "zephyr-vlm":
        findings.append("skeleton pyproject project.name drifted")
    if project.get("dependencies") != []:
        findings.append("skeleton pyproject dependencies are not empty")
    for forbidden in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        if forbidden in project:
            findings.append(f"skeleton pyproject declares {forbidden}")
    for forbidden in ("dependency-groups", "build-system"):
        if forbidden in pyproject:
            findings.append(f"skeleton pyproject declares {forbidden}")
    if "tool" in pyproject:
        tool = _as_mapping(pyproject["tool"])
        uv = tool.get("uv")
        if isinstance(uv, Mapping):
            uv_mapping = cast("Mapping[str, object]", uv)
            if "sources" in uv_mapping or "workspace" in uv_mapping:
                findings.append("skeleton pyproject declares tool.uv workspace wiring")

    imports = [node for node in _init_tree().body if isinstance(node, (ast.Import, ast.ImportFrom))]
    non_future_imports = [
        node
        for node in imports
        if not (
            isinstance(node, ast.ImportFrom)
            and node.module == "__future__"
            and [alias.name for alias in node.names] == ["annotations"]
        )
    ]
    if non_future_imports:
        findings.append("skeleton __init__ has non-future imports")
    runtime_symbols = [
        node.name
        for node in _init_tree().body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
    ]
    if runtime_symbols:
        findings.append(f"skeleton __init__ defines runtime symbols {runtime_symbols}")
    constants = _init_constants()
    for key, value in _EXPECTED_INIT_CONSTANTS.items():
        if constants.get(key) != value:
            findings.append(f"skeleton __init__ {key} drifted")
    if _read_text(_SKELETON_PY_TYPED) != "":
        findings.append("py.typed is not empty")
    readme = _read_text(_SKELETON_README)
    for marker in _README_REQUIRED_MARKERS:
        if marker not in readme:
            findings.append(f"README missing boundary marker {marker}")
    return findings


def _generated_metadata_handling_findings() -> list[str]:
    findings: list[str] = []
    source_files, generated_metadata_files = _filtered_source_files()
    if source_files != _ALLOWED_FILTERED_SOURCE_FILES:
        findings.append(f"filtered source files drifted: {sorted(source_files)}")
    for metadata_file in generated_metadata_files:
        if not _is_generated_package_metadata_path(metadata_file):
            findings.append(f"generated metadata path is too broad: {metadata_file}")
    for runtime_filename in ("runtime.py", "provider.py", "worker.py", "model.py", "gpu.py"):
        runtime_path = os.path.normpath(f"packages/zephyr-vlm/src/zephyr_vlm/{runtime_filename}")
        if _is_generated_package_metadata_path(runtime_path):
            findings.append(f"runtime path is incorrectly classified as metadata: {runtime_path}")
    if not _is_generated_package_metadata_path(
        os.path.normpath("packages/zephyr-vlm/src/zephyr_vlm.egg-info/PKG-INFO")
    ):
        findings.append("egg-info path is not classified as generated metadata")
    return findings


def _runtime_file_findings() -> list[str]:
    source_root = _repo_path("packages/zephyr-vlm/src/zephyr_vlm")
    findings = [
        filename
        for filename in sorted(_FORBIDDEN_RUNTIME_FILES)
        if os.path.exists(os.path.join(source_root, filename))
    ]
    if os.path.exists(_repo_path("packages/zephyr-vlm/tests")):
        findings.append("packages/zephyr-vlm/tests exists")
    if os.path.exists(_repo_path("packages/zephyr-ocr")):
        findings.append("packages/zephyr-ocr exists")
    return findings


def _source_drift_findings() -> list[str]:
    source_files, _generated_metadata_files = _filtered_source_files()
    if source_files == _ALLOWED_FILTERED_SOURCE_FILES:
        return []
    return [f"unexpected source files {sorted(source_files)}"]


def _runtime_skeleton_inertness_findings() -> list[str]:
    findings: list[str] = []
    if not os.path.exists(_repo_path(_SKELETON_RUNTIME)):
        return ["runtime.py skeleton is missing"]
    tree = ast.parse(_read_text(_SKELETON_RUNTIME), filename=_SKELETON_RUNTIME)
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            findings.append("runtime.py defines executable runtime symbol")
        if isinstance(node, ast.Import):
            findings.append("runtime.py has forbidden import")
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            if node.module != "typing" or [alias.name for alias in node.names] != ["Final"]:
                findings.append("runtime.py has non-Final import")
    return findings


def _provider_model_gpu_findings() -> list[str]:
    findings: list[str] = []
    lock_section = _uv_lock_package_section("zephyr-vlm").lower()
    skeleton_text = "\n".join(
        (
            _read_text(_SKELETON_README),
            _read_text(_SKELETON_PYPROJECT),
            _read_text(_SKELETON_INIT),
            _read_text(_SKELETON_PY_TYPED),
            _read_text(_SKELETON_RUNTIME),
        )
    ).lower()
    for marker in _FORBIDDEN_MATERIAL_STRINGS:
        if marker in skeleton_text:
            findings.append(f"skeleton contains forbidden material marker {marker}")
        if marker in lock_section:
            findings.append(f"zephyr-vlm lock section contains forbidden material marker {marker}")
    return findings


def _egg_info_commit_findings() -> list[str]:
    # Tracked egg-info is verified by the command-level git ls-files validation.
    return []


def _regression_test_coverage_findings() -> list[str]:
    combined = "\n".join(
        _read_text(path)
        for path in (
            _REGISTRATION_TEST,
            _REGISTRATION_PLAN_AUDIT_TEST,
            _SKELETON_TEST,
            _SKELETON_AUDIT_TEST,
        )
    )
    findings: list[str] = []
    for label, markers in _EXISTING_TEST_MARKERS.items():
        for marker in markers:
            if marker not in combined:
                findings.append(f"existing tests missing {label} marker {marker}")
    return findings


def _all_findings() -> dict[str, list[str]]:
    return {
        "root_wiring_findings": _root_wiring_findings(),
        "uv_lock_registration_findings": _uv_lock_registration_findings(),
        "zephyr_vlm_dependency_edge_findings": _zephyr_vlm_dependency_edge_findings(),
        "dependency_surface_findings": _dependency_surface_findings(),
        "skeleton_inertness_findings": _skeleton_inertness_findings(),
        "generated_metadata_handling_findings": _generated_metadata_handling_findings(),
        "runtime_file_findings": _runtime_file_findings(),
        "source_drift_findings": _source_drift_findings(),
        "provider_model_gpu_findings": _provider_model_gpu_findings(),
        "egg_info_commit_findings": _egg_info_commit_findings(),
        "regression_test_coverage_findings": _regression_test_coverage_findings(),
    }


def test_vlm_package_registration_qa_has_no_p1_p2_findings() -> None:
    findings = _all_findings()

    assert findings == {key: [] for key in findings}, findings


def test_vlm_package_registration_qa_root_wiring_is_internal_dev_workspace_only() -> None:
    assert _root_wiring_findings() == []


def test_vlm_package_registration_qa_uv_lock_is_internal_editable_workspace_metadata_only() -> None:
    assert _uv_lock_registration_findings() == []


def test_vlm_package_registration_qa_zephyr_vlm_has_no_dependency_edges() -> None:
    assert _zephyr_vlm_dependency_edge_findings() == []


def test_vlm_package_registration_qa_does_not_add_third_party_vlm_dependencies() -> None:
    assert _dependency_surface_findings() == []


def test_vlm_package_registration_qa_skeleton_remains_inert() -> None:
    assert _skeleton_inertness_findings() == []


def test_vlm_package_registration_qa_generated_egg_info_is_metadata_only() -> None:
    assert _generated_metadata_handling_findings() == []


def test_vlm_package_registration_qa_no_runtime_worker_provider_model_gpu_files() -> None:
    assert _runtime_file_findings() == []
    assert _runtime_skeleton_inertness_findings() == []
    assert _source_drift_findings() == []


def test_vlm_package_registration_qa_no_forbidden_material_strings() -> None:
    assert _provider_model_gpu_findings() == []


def test_vlm_package_registration_qa_existing_registration_and_fix_tests_remain_present() -> None:
    assert _regression_test_coverage_findings() == []


def test_vlm_package_registration_qa_scans_required_files() -> None:
    missing = sorted(
        path for path in _REQUIRED_SCANNED_FILES if not os.path.exists(_repo_path(path))
    )

    assert missing == []
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))
