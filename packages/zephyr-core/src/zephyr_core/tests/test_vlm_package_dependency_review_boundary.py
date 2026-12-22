from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping, Sequence
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_MATRIX_PATH = "validation/p6k_vlm_package_dependency_review1_matrix.json"
_REPORT_PATH = "validation/p6k_vlm_package_dependency_review1_report.json"
_PLAN_QA_REPORT_PATH = "validation/p6k_vlm_package_dependency_review_plan_qa1_report.json"
_DOC_PATH = "docs/p6k/P6K_VLM_PACKAGE_DEPENDENCY_REVIEW1_BOUNDARY.md"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_VLM_SOURCE_ROOT = "packages/zephyr-vlm/src"

_REQUIRED_CANDIDATE_REFS = {
    "deepseek_ocr_dependency_review_candidate_ref",
    "deepseek_ocr_2_dependency_review_candidate_ref",
    "torch_dependency_review_candidate_ref",
    "transformers_dependency_review_candidate_ref",
    "vllm_dependency_review_candidate_ref",
    "llama_cpp_dependency_review_candidate_ref",
    "onnxruntime_dependency_review_candidate_ref",
    "tensorrt_dependency_review_candidate_ref",
    "cuda_dependency_review_candidate_ref",
    "paddleocr_ocr_layout_dependency_review_candidate_ref",
    "provider_sdk_dependency_review_candidate_ref",
}
_FALSE_GATE_FIELDS = {
    "dependency_install_allowed",
    "optional_dependency_allowed",
    "root_pyproject_change_allowed",
    "uv_lock_change_allowed",
    "package_pyproject_change_allowed",
    "provider_sdk_allowed",
    "local_model_runtime_allowed",
    "remote_provider_allowed",
    "model_download_allowed",
    "gpu_runtime_allowed",
    "runtime_behavior_allowed",
    "provider_call_allowed",
}
_ALLOWED_DECISIONS = {
    "review_required",
    "deferred",
    "blocked",
    "requires_license_review",
    "requires_security_review",
    "requires_model_review",
    "requires_gpu_review",
    "requires_provider_review",
    "requires_runtime_review",
    "requires_route_review",
    "other",
}
_FORBIDDEN_DECISIONS = {
    "approved",
    "allowed",
    "enabled",
    "installed",
    "ready",
    "safe",
    "production_ready",
    "dependency_ready",
    "model_ready",
    "gpu_ready",
    "provider_ready",
}
_MATERIAL_FIELDS = {
    "dependency_spec",
    "optional_dependency_spec",
    "version_spec",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "api_key",
    "token",
    "secret",
    "credential",
    "payload",
    "body",
    "request",
    "response",
    "Machine Evidence",
}
_FORBIDDEN_VALUE_MARKERS = {
    "http://",
    "https://",
    "://",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_id",
    "model_weights",
    "tokenizer_bytes",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "api_key",
    "access_token",
    "secret",
    "credential",
    "machine evidence",
}
_CANDIDATE_PACKAGE_NAMES = {
    "deepseek",
    "deepseek-ocr",
    "torch",
    "transformers",
    "vllm",
    "llama-cpp",
    "llama_cpp",
    "onnxruntime",
    "tensorrt",
    "cuda",
    "paddleocr",
    "provider-sdk",
    "provider_sdk",
}
_FORBIDDEN_MODULE_FILES = {
    "packages/zephyr-vlm/src/zephyr_vlm/provider.py",
    "packages/zephyr-vlm/src/zephyr_vlm/adapter.py",
    "packages/zephyr-vlm/src/zephyr_vlm/model.py",
    "packages/zephyr-vlm/src/zephyr_vlm/gpu.py",
    "packages/zephyr-vlm/src/zephyr_vlm/worker.py",
}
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
_RUNTIME_FALSE_FLAGS = {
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
_PLAT_MARKERS = {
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


def _mapping(data: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = data.get(key, {})
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


def _sequence(data: Mapping[str, object], key: str) -> Sequence[object]:
    value = data.get(key, [])
    assert isinstance(value, list)
    return cast("Sequence[object]", value)


def _matrix_candidates() -> list[Mapping[str, object]]:
    candidates = _sequence(_read_json(_MATRIX_PATH), "candidates")
    assert candidates
    assert all(isinstance(candidate, dict) for candidate in candidates)
    return [cast("Mapping[str, object]", candidate) for candidate in candidates]


def _candidate_by_ref(candidate_ref: str) -> Mapping[str, object]:
    for candidate in _matrix_candidates():
        if candidate.get("candidate_ref") == candidate_ref:
            return candidate
    raise AssertionError(f"missing candidate {candidate_ref}")


def _flatten_values(value: object) -> list[str]:
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        list_values: list[str] = []
        for item in cast("list[object]", value):
            list_values.extend(_flatten_values(item))
        return list_values
    if isinstance(value, dict):
        mapping_values: list[str] = []
        for item in cast("Mapping[str, object]", value).values():
            mapping_values.extend(_flatten_values(item))
        return mapping_values
    return []


def _lock_packages() -> list[Mapping[str, object]]:
    packages = _sequence(_read_toml(_UV_LOCK_PATH), "package")
    return [
        cast("Mapping[str, object]", package) for package in packages if isinstance(package, dict)
    ]


def _zephyr_vlm_lock_entry() -> Mapping[str, object]:
    entries = [package for package in _lock_packages() if package.get("name") == "zephyr-vlm"]
    assert len(entries) == 1
    return entries[0]


def _runtime_assignments() -> dict[str, object]:
    tree = ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)
    assignments: dict[str, object] = {}
    for node in tree.body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            assert node.value is not None
            assignments[node.target.id] = ast.literal_eval(node.value)
        elif isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name):
                assignments[target.id] = ast.literal_eval(node.value)
    return assignments


def _runtime_all() -> list[str]:
    value = _runtime_assignments().get("__all__", [])
    assert isinstance(value, list)
    items = cast("list[object]", value)
    assert all(isinstance(item, str) for item in items)
    return cast("list[str]", items)


def _filtered_vlm_source_files() -> set[str]:
    source_root = _repo_path(_VLM_SOURCE_ROOT)
    files: set[str] = set()
    for root, dirs, names in os.walk(source_root):
        dirs[:] = [
            name for name in dirs if not name.endswith(".egg-info") and name != "__pycache__"
        ]
        for name in names:
            absolute_path = os.path.join(root, name)
            relative_path = os.path.relpath(absolute_path, _repo_root()).replace(os.sep, "/")
            files.add(relative_path)
    return files


def _scrub_expected_negative_markers(text: str) -> str:
    text = text.lower()
    replacements = (
        "account_web_billing_commercial_logic_added",
        "account_web_billing_commercial_logic",
        "plat shell/account/web/billing/commercial",
        "shell/account/web/billing/commercial",
        "account/web/billing/commercial",
        "plat_shell_logic_added",
        "commercial_logic_added",
    )
    for marker in replacements:
        text = text.replace(marker, "")
    for marker in _PLAT_MARKERS:
        text = text.replace(f"no {marker}", "")
        text = text.replace(f"{marker}_added", "")
    return text


def test_vlm_package_dependency_review_matrix_json_exists_and_is_valid() -> None:
    matrix = _read_json(_MATRIX_PATH)
    assert matrix["phase"] == "P6K-VLM-PACKAGE-DEPENDENCY-REVIEW1"
    assert matrix["baseline_sha"] == "482faa734fa7825caed08b158839e45050f0b663"
    assert matrix["matrix_type"] == "static_vlm_package_dependency_review_decision_matrix"
    assert matrix["all_candidates_install_deferred"] is True
    assert matrix["root_lock_package_unchanged_required"] is True
    assert _matrix_candidates()


def test_vlm_package_dependency_review_matrix_includes_required_candidates() -> None:
    candidate_refs = {candidate.get("candidate_ref") for candidate in _matrix_candidates()}
    assert candidate_refs == _REQUIRED_CANDIDATE_REFS


def test_vlm_package_dependency_review_candidates_have_false_gates() -> None:
    for candidate in _matrix_candidates():
        for field in sorted(_FALSE_GATE_FIELDS):
            assert candidate.get(field) is False, (candidate["candidate_ref"], field)


def test_vlm_package_dependency_review_decisions_remain_review_required_only() -> None:
    for candidate in _matrix_candidates():
        decision = candidate.get("decision_kind")
        assert decision in _ALLOWED_DECISIONS
        assert decision not in _FORBIDDEN_DECISIONS


def test_vlm_package_dependency_review_matrix_has_no_material_fields_or_payloads() -> None:
    for candidate in _matrix_candidates():
        assert set(candidate) & _MATERIAL_FIELDS == set()
        flattened = "\n".join(_flatten_values(dict(candidate))).lower()
        for marker in sorted(_FORBIDDEN_VALUE_MARKERS):
            assert marker not in flattened, (candidate["candidate_ref"], marker)


def test_vlm_package_dependency_review_deepseek_candidates_are_review_refs_only() -> None:
    for candidate_ref in (
        "deepseek_ocr_dependency_review_candidate_ref",
        "deepseek_ocr_2_dependency_review_candidate_ref",
    ):
        candidate = _candidate_by_ref(candidate_ref)
        assert candidate["route_scope"] == "local_document_vlm_candidate"
        assert "dependency" in _sequence(candidate, "required_future_reviews")
        assert "model" in _sequence(candidate, "required_future_reviews")
        assert candidate["dependency_install_allowed"] is False
        assert candidate["model_download_allowed"] is False
        assert candidate["gpu_runtime_allowed"] is False
        assert candidate["provider_call_allowed"] is False


def test_vlm_package_dependency_review_paddleocr_is_ocr_layout_only() -> None:
    candidate = _candidate_by_ref("paddleocr_ocr_layout_dependency_review_candidate_ref")
    assert candidate["route_scope"] == "ocr_layout_candidate"
    assert candidate["decision_kind"] == "requires_route_review"
    assert "not a VLM provider" in cast("str", candidate["rationale"])
    assert candidate["dependency_install_allowed"] is False
    assert candidate["provider_sdk_allowed"] is False
    assert candidate["provider_call_allowed"] is False


def test_vlm_package_dependency_review_provider_sdk_remains_disabled() -> None:
    candidate = _candidate_by_ref("provider_sdk_dependency_review_candidate_ref")
    assert candidate["route_scope"] == "remote_provider_sdk_candidate"
    assert candidate["provider_sdk_allowed"] is False
    assert candidate["remote_provider_allowed"] is False
    assert candidate["provider_call_allowed"] is False


def test_vlm_package_dependency_review_root_pyproject_has_no_candidate_dependency_drift() -> None:
    root = _read_toml(_ROOT_PYPROJECT_PATH)
    project = _mapping(root, "project")
    dependency_groups = _mapping(root, "dependency-groups")
    sources = _mapping(_mapping(_mapping(root, "tool"), "uv"), "sources")
    root_dependencies = project.get("dependencies", [])
    assert isinstance(root_dependencies, list)
    dependency_names = {str(name) for name in cast("list[object]", root_dependencies)}
    assert "zephyr-vlm" not in dependency_names
    assert not (dependency_names & _CANDIDATE_PACKAGE_NAMES)
    dev_group = dependency_groups.get("dev", [])
    assert isinstance(dev_group, list)
    assert "zephyr-vlm" in dev_group
    assert cast("Mapping[str, object]", sources["zephyr-vlm"]).get("workspace") is True


def test_vlm_package_dependency_review_uv_lock_has_no_zephyr_vlm_or_candidate_drift() -> None:
    lock_entry = _zephyr_vlm_lock_entry()
    assert lock_entry.get("source") == {"editable": "packages/zephyr-vlm"}
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        assert edge_key not in lock_entry
    lock_entry_text = json.dumps(lock_entry, sort_keys=True).lower()
    assert not any(package_name in lock_entry_text for package_name in _CANDIDATE_PACKAGE_NAMES)


def test_vlm_package_dependency_review_package_pyproject_remains_dependency_free() -> None:
    package = _read_toml(_PACKAGE_PYPROJECT_PATH)
    project = _mapping(package, "project")
    assert project.get("dependencies") == []
    for forbidden_key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        assert forbidden_key not in project
    assert "dependency-groups" not in package
    assert "tool" not in package


def test_vlm_package_dependency_review_runtime_remains_inert_sentinel() -> None:
    tree = ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)
    assignments = _runtime_assignments()
    assert _runtime_all() == _EXPECTED_RUNTIME_ALL
    for node in ast.walk(tree):
        assert not isinstance(
            node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.Call
        )
    for flag in sorted(_RUNTIME_FALSE_FLAGS):
        assert assignments.get(flag) is False


def test_vlm_package_dependency_review_no_provider_model_gpu_worker_or_ocr_modules() -> None:
    for relative_path in sorted(_FORBIDDEN_MODULE_FILES):
        assert not os.path.exists(_repo_path(relative_path))
    assert not os.path.exists(_repo_path("packages/zephyr-vlm/tests"))
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))


def test_vlm_package_dependency_review_source_scan_ignores_generated_egg_info() -> None:
    assert _filtered_vlm_source_files() == {
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
    }


def test_vlm_package_dependency_review_no_plat_shell_or_commercial_logic() -> None:
    scan_text = _scrub_expected_negative_markers(
        "\n".join((_read_text(_DOC_PATH), _read_text(_REPORT_PATH)))
    )
    assert [marker for marker in sorted(_PLAT_MARKERS) if marker in scan_text] == []


def test_vlm_package_dependency_review_plan_qa_report_remains_consistent() -> None:
    plan_report = _read_json(_PLAN_QA_REPORT_PATH)
    for key in (
        "dependency_review_refs_only_verified",
        "dependency_prerequisite_refs_only_verified",
        "dependency_gates_false_only_verified",
        "deepseek_candidates_refs_only_verified",
        "paddleocr_ocr_layout_candidate_only_verified",
        "actual_dependency_absent_verified",
        "dependency_drift_absent_verified",
    ):
        assert plan_report[key] is True
    for key in (
        "root_pyproject_changed",
        "uv_lock_changed",
        "package_pyproject_changed",
        "packages_zephyr_vlm_changed",
        "runtime_py_changed",
        "dependency_changed",
        "optional_dependency_added",
        "provider_sdk_added",
        "zephyr_ocr_package_created",
    ):
        assert plan_report[key] is False
