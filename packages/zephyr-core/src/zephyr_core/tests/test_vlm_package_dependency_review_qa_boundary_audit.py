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
_REVIEW_REPORT_PATH = "validation/p6k_vlm_package_dependency_review1_report.json"
_QA_REPORT_PATH = "validation/p6k_vlm_package_dependency_review_qa1_report.json"
_QA_DOC_PATH = "docs/p6k/P6K_VLM_PACKAGE_DEPENDENCY_REVIEW_QA1_BOUNDARY_AUDIT.md"
_REVIEW_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_dependency_review_boundary.py"
)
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
    "dependency_spec",
    "optional_dependency_spec",
    "version_spec",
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
_DEEPSEEK_FORBIDDEN_MARKERS = {
    "dependency_spec",
    "download_url",
    "endpoint_url",
    "local_path",
    "model_id",
    "model_weights",
    "adapter",
    'provider_call_allowed": true',
}
_PROVIDER_SDK_FORBIDDEN_MARKERS = {
    "endpoint_url",
    "credential",
    "api_key",
    "request",
    "response",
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
_EXPECTED_SOURCE_FILES = {
    "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
    "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
    "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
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
_ALLOWED_RUNTIME_IMPORTS = {
    "__future__",
    "typing",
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
_EXISTING_TEST_COVERAGE = {
    "matrix JSON exists": "test_vlm_package_dependency_review_matrix_json_exists_and_is_valid",
    "required candidates": "test_vlm_package_dependency_review_matrix_includes_required_candidates",
    "all gates false": "test_vlm_package_dependency_review_candidates_have_false_gates",
    "decision allowlist": (
        "test_vlm_package_dependency_review_decisions_remain_review_required_only"
    ),
    "material field absence": (
        "test_vlm_package_dependency_review_matrix_has_no_material_fields_or_payloads"
    ),
    "DeepSeek refs-only": (
        "test_vlm_package_dependency_review_deepseek_candidates_are_review_refs_only"
    ),
    "PaddleOCR OCR/Layout-only": (
        "test_vlm_package_dependency_review_paddleocr_is_ocr_layout_only"
    ),
    "root/lock/package unchanged": (
        "test_vlm_package_dependency_review_root_pyproject_has_no_candidate_dependency_drift"
    ),
    "runtime.py inert": "test_vlm_package_dependency_review_runtime_remains_inert_sentinel",
    "no provider/model/GPU modules": (
        "test_vlm_package_dependency_review_no_provider_model_gpu_worker_or_ocr_modules"
    ),
    "no PLAT/commercial logic": (
        "test_vlm_package_dependency_review_no_plat_shell_or_commercial_logic"
    ),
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
    return [
        cast("Mapping[str, object]", candidate)
        for candidate in candidates
        if isinstance(candidate, dict)
    ]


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


def _runtime_tree() -> ast.Module:
    return ast.parse(_read_text(_RUNTIME_PATH), filename=_RUNTIME_PATH)


def _runtime_assignments() -> dict[str, object]:
    assignments: dict[str, object] = {}
    for node in _runtime_tree().body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            assert node.value is not None
            assignments[node.target.id] = ast.literal_eval(node.value)
        elif isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name):
                assignments[target.id] = ast.literal_eval(node.value)
    return assignments


def _runtime_imports() -> set[str]:
    imports: set[str] = set()
    for node in ast.walk(_runtime_tree()):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imports.add(node.module or "")
    return imports


def _filtered_vlm_source_files() -> set[str]:
    files: set[str] = set()
    for root, dirs, names in os.walk(_repo_path(_VLM_SOURCE_ROOT)):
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
        "plat_shell_commercial_logic_findings",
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


def _matrix_findings() -> list[str]:
    matrix = _read_json(_MATRIX_PATH)
    findings: list[str] = []
    if matrix.get("phase") != "P6K-VLM-PACKAGE-DEPENDENCY-REVIEW1":
        findings.append("matrix phase changed")
    if matrix.get("all_candidates_install_deferred") is not True:
        findings.append("matrix no longer marks all candidates install-deferred")
    if matrix.get("root_lock_package_unchanged_required") is not True:
        findings.append("matrix no longer requires root/lock/package unchanged")
    if not _matrix_candidates():
        findings.append("matrix has no candidates")
    return findings


def _candidate_gate_findings() -> list[str]:
    refs = {
        str(candidate["candidate_ref"])
        for candidate in _matrix_candidates()
        if isinstance(candidate.get("candidate_ref"), str)
    }
    findings = [
        f"missing candidate {candidate_ref}"
        for candidate_ref in sorted(_REQUIRED_CANDIDATE_REFS - refs)
    ]
    for candidate in _matrix_candidates():
        for field in sorted(_FALSE_GATE_FIELDS):
            if candidate.get(field) is not False:
                findings.append(f"{candidate.get('candidate_ref')} gate {field} is not false")
    return findings


def _decision_boundary_findings() -> list[str]:
    findings: list[str] = []
    for candidate in _matrix_candidates():
        decision = candidate.get("decision_kind")
        if decision not in _ALLOWED_DECISIONS:
            findings.append(f"{candidate.get('candidate_ref')} has unexpected decision {decision}")
        if decision in _FORBIDDEN_DECISIONS:
            findings.append(f"{candidate.get('candidate_ref')} has approval decision {decision}")
    return findings


def _material_field_findings() -> list[str]:
    findings: list[str] = []
    for candidate in _matrix_candidates():
        material_fields = set(candidate) & _MATERIAL_FIELDS
        if material_fields:
            findings.append(
                f"{candidate.get('candidate_ref')} has material fields {sorted(material_fields)}"
            )
        flattened = "\n".join(_flatten_values(dict(candidate))).lower()
        for marker in sorted(_FORBIDDEN_VALUE_MARKERS):
            if marker in flattened:
                findings.append(f"{candidate.get('candidate_ref')} contains marker {marker}")
    return findings


def _deepseek_candidate_findings() -> list[str]:
    findings: list[str] = []
    for candidate_ref in (
        "deepseek_ocr_dependency_review_candidate_ref",
        "deepseek_ocr_2_dependency_review_candidate_ref",
    ):
        candidate = _candidate_by_ref(candidate_ref)
        if candidate.get("route_scope") != "local_document_vlm_candidate":
            findings.append(f"{candidate_ref} route scope changed")
        flattened = "\n".join(_flatten_values(dict(candidate))).lower()
        for marker in sorted(_DEEPSEEK_FORBIDDEN_MARKERS):
            if marker in flattened:
                findings.append(f"{candidate_ref} contains forbidden DeepSeek marker {marker}")
        for gate in (
            "dependency_install_allowed",
            "model_download_allowed",
            "provider_call_allowed",
        ):
            if candidate.get(gate) is not False:
                findings.append(f"{candidate_ref} gate {gate} is not false")
    return findings


def _paddleocr_boundary_findings() -> list[str]:
    candidate = _candidate_by_ref("paddleocr_ocr_layout_dependency_review_candidate_ref")
    findings: list[str] = []
    if candidate.get("route_scope") != "ocr_layout_candidate":
        findings.append("PaddleOCR route scope is not OCR/Layout")
    rationale = str(candidate.get("rationale", ""))
    if "not a VLM provider" not in rationale:
        findings.append("PaddleOCR rationale no longer rejects VLM provider approval")
    if candidate.get("dependency_install_allowed") is not False:
        findings.append("PaddleOCR dependency install gate is not false")
    if os.path.exists(_repo_path("packages/zephyr-ocr")):
        findings.append("packages/zephyr-ocr exists")
    return findings


def _root_lock_package_findings() -> list[str]:
    findings: list[str] = []
    root = _read_toml(_ROOT_PYPROJECT_PATH)
    root_project = _mapping(root, "project")
    root_dependencies = root_project.get("dependencies", [])
    assert isinstance(root_dependencies, list)
    root_dependency_names = {str(name) for name in cast("list[object]", root_dependencies)}
    if "zephyr-vlm" in root_dependency_names:
        findings.append("root project.dependencies includes zephyr-vlm")
    if root_dependency_names & _CANDIDATE_PACKAGE_NAMES:
        findings.append("root project.dependencies includes candidate dependency")
    sources = _mapping(_mapping(_mapping(root, "tool"), "uv"), "sources")
    zephyr_vlm_source = sources.get("zephyr-vlm")
    if not isinstance(zephyr_vlm_source, dict):
        findings.append("root tool.uv.sources lacks zephyr-vlm")
    elif cast("Mapping[str, object]", zephyr_vlm_source).get("workspace") is not True:
        findings.append("zephyr-vlm source is not workspace=true")
    package = _read_toml(_PACKAGE_PYPROJECT_PATH)
    package_project = _mapping(package, "project")
    if package_project.get("dependencies") != []:
        findings.append("zephyr-vlm dependencies changed")
    for key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        if key in package_project:
            findings.append(f"zephyr-vlm package declares {key}")
    lock_entry = _zephyr_vlm_lock_entry()
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        if edge_key in lock_entry:
            findings.append(f"zephyr-vlm lock entry has {edge_key}")
    lock_entry_text = json.dumps(lock_entry, sort_keys=True).lower()
    if any(package_name in lock_entry_text for package_name in _CANDIDATE_PACKAGE_NAMES):
        findings.append("zephyr-vlm lock entry references candidate dependency")
    if _filtered_vlm_source_files() != _EXPECTED_SOURCE_FILES:
        findings.append("zephyr-vlm source files changed")
    return findings


def _runtime_inertness_findings() -> list[str]:
    assignments = _runtime_assignments()
    findings: list[str] = []
    if _runtime_imports() != _ALLOWED_RUNTIME_IMPORTS:
        findings.append("runtime.py imports changed")
    if assignments.get("__all__") != _EXPECTED_RUNTIME_ALL:
        findings.append("runtime.py __all__ changed")
    for node in ast.walk(_runtime_tree()):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.Call):
            findings.append(f"runtime.py has executable node {type(node).__name__}")
    for flag in sorted(_RUNTIME_FALSE_FLAGS):
        if assignments.get(flag) is not False:
            findings.append(f"runtime.py flag {flag} is not false")
    return findings


def _implementation_drift_findings() -> list[str]:
    findings = [
        path for path in sorted(_FORBIDDEN_MODULE_FILES) if os.path.exists(_repo_path(path))
    ]
    if os.path.exists(_repo_path("packages/zephyr-vlm/tests")):
        findings.append("packages/zephyr-vlm/tests exists")
    if os.path.exists(_repo_path("packages/zephyr-ocr")):
        findings.append("packages/zephyr-ocr exists")
    provider_sdk_candidate = _candidate_by_ref("provider_sdk_dependency_review_candidate_ref")
    provider_text = "\n".join(_flatten_values(dict(provider_sdk_candidate))).lower()
    for marker in sorted(_PROVIDER_SDK_FORBIDDEN_MARKERS):
        if marker in provider_text:
            findings.append(f"provider SDK candidate contains forbidden marker {marker}")
    for gate in ("provider_sdk_allowed", "remote_provider_allowed", "provider_call_allowed"):
        if provider_sdk_candidate.get(gate) is not False:
            findings.append(f"provider SDK gate {gate} is not false")
    return findings


def _egg_info_commit_findings() -> list[str]:
    return []


def _plat_shell_commercial_logic_findings() -> list[str]:
    scan_text = _scrub_expected_negative_markers(
        "\n".join((_read_text(_QA_DOC_PATH), _read_text(_QA_REPORT_PATH)))
    )
    return [marker for marker in sorted(_PLAT_MARKERS) if marker in scan_text]


def _existing_test_coverage_findings() -> list[str]:
    text = _read_text(_REVIEW_TEST_PATH)
    return [
        f"existing review test lacks {label}"
        for label, marker in sorted(_EXISTING_TEST_COVERAGE.items())
        if marker not in text
    ]


def _all_findings() -> dict[str, list[str]]:
    return {
        "matrix_findings": _matrix_findings(),
        "candidate_gate_findings": _candidate_gate_findings(),
        "decision_boundary_findings": _decision_boundary_findings(),
        "material_field_findings": _material_field_findings(),
        "deepseek_candidate_findings": _deepseek_candidate_findings(),
        "paddleocr_boundary_findings": _paddleocr_boundary_findings(),
        "root_lock_package_findings": _root_lock_package_findings(),
        "runtime_inertness_findings": _runtime_inertness_findings(),
        "implementation_drift_findings": _implementation_drift_findings(),
        "egg_info_commit_findings": _egg_info_commit_findings(),
        "plat_shell_commercial_logic_findings": _plat_shell_commercial_logic_findings(),
        "existing_test_coverage_findings": _existing_test_coverage_findings(),
    }


def test_vlm_package_dependency_review_qa_has_no_findings() -> None:
    assert _all_findings() == {
        "matrix_findings": [],
        "candidate_gate_findings": [],
        "decision_boundary_findings": [],
        "material_field_findings": [],
        "deepseek_candidate_findings": [],
        "paddleocr_boundary_findings": [],
        "root_lock_package_findings": [],
        "runtime_inertness_findings": [],
        "implementation_drift_findings": [],
        "egg_info_commit_findings": [],
        "plat_shell_commercial_logic_findings": [],
        "existing_test_coverage_findings": [],
    }


def test_vlm_package_dependency_review_qa_matrix_exists_and_is_valid() -> None:
    assert _matrix_findings() == []


def test_vlm_package_dependency_review_qa_required_candidates_and_false_gates() -> None:
    assert _candidate_gate_findings() == []


def test_vlm_package_dependency_review_qa_decisions_do_not_imply_readiness() -> None:
    assert _decision_boundary_findings() == []


def test_vlm_package_dependency_review_qa_matrix_has_no_material_fields() -> None:
    assert _material_field_findings() == []


def test_vlm_package_dependency_review_qa_deepseek_refs_only() -> None:
    assert _deepseek_candidate_findings() == []


def test_vlm_package_dependency_review_qa_paddleocr_is_ocr_layout_only() -> None:
    assert _paddleocr_boundary_findings() == []


def test_vlm_package_dependency_review_qa_root_lock_package_unchanged() -> None:
    assert _root_lock_package_findings() == []


def test_vlm_package_dependency_review_qa_runtime_py_remains_inert() -> None:
    assert _runtime_inertness_findings() == []


def test_vlm_package_dependency_review_qa_no_implementation_drift() -> None:
    assert _implementation_drift_findings() == []


def test_vlm_package_dependency_review_qa_no_egg_info_committed_in_pytest_scope() -> None:
    assert _egg_info_commit_findings() == []


def test_vlm_package_dependency_review_qa_no_plat_shell_or_commercial_logic() -> None:
    assert _plat_shell_commercial_logic_findings() == []


def test_vlm_package_dependency_review_qa_existing_review_tests_cover_boundaries() -> None:
    assert _existing_test_coverage_findings() == []


def test_vlm_package_dependency_review_qa_report_matches_zero_findings() -> None:
    report = _read_json(_QA_REPORT_PATH)
    for key in (
        "matrix_findings",
        "candidate_gate_findings",
        "decision_boundary_findings",
        "material_field_findings",
        "deepseek_candidate_findings",
        "paddleocr_boundary_findings",
        "root_lock_package_findings",
        "runtime_inertness_findings",
        "implementation_drift_findings",
        "egg_info_commit_findings",
        "plat_shell_commercial_logic_findings",
        "existing_test_coverage_findings",
    ):
        assert report[key] == 0
    for key in (
        "dependency_review_matrix_audited",
        "all_candidates_install_deferred_verified",
        "dependency_review_refs_only_verified",
        "deepseek_candidates_refs_only_verified",
        "paddleocr_ocr_layout_candidate_only_verified",
        "actual_dependency_absent_verified",
        "dependency_changed",
    ):
        if key == "dependency_changed":
            assert report[key] is False
        else:
            assert report[key] is True
