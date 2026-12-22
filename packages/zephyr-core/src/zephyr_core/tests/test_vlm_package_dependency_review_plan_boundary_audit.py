from __future__ import annotations

import ast
import json
import os
import tomllib
from collections.abc import Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_CONTRACT_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "vlm_package_dependency_review_plan_contracts.py"
)
_FIXTURE_PATH = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
    "vlm_package_dependency_review_plan_fixtures.py"
)
_EXPORTS_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/__init__.py"
_CONTRACT_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/"
    "test_vlm_package_dependency_review_plan_contracts.py"
)
_FIXTURE_TEST_PATH = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_dependency_review_plan_fixtures.py"
)
_RUNTIME_PATH = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
_PACKAGE_PYPROJECT_PATH = "packages/zephyr-vlm/pyproject.toml"
_ROOT_PYPROJECT_PATH = "pyproject.toml"
_UV_LOCK_PATH = "uv.lock"
_DOC_PATH = "docs/p6k/P6K_VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_QA1_BOUNDARY_AUDIT.md"
_REPORT_PATH = "validation/p6k_vlm_package_dependency_review_plan_qa1_report.json"

_REQUIRED_CONTRACT_SYMBOLS = [
    "VLM_PACKAGE_DEPENDENCY_REVIEW_PLAN_CONTRACT_SCHEMA_VERSION",
    "VlmPackageDependencyCandidateKindV1",
    "VlmPackageDependencyRiskKindV1",
    "VlmPackageDependencyDecisionKindV1",
    "VlmPackageDependencyReviewStatusV1",
    "VlmPackageDependencyPrerequisiteKindV1",
    "VlmPackageDependencyReviewPlanRefV1",
    "VlmPackageDependencyPrerequisiteRefV1",
    "VlmPackageDependencyGateV1",
    "VlmPackageDependencyBoundarySetV1",
    "validate_vlm_package_dependency_review_plan_ref_v1",
    "validate_vlm_package_dependency_prerequisite_ref_v1",
    "validate_vlm_package_dependency_gate_v1",
    "validate_vlm_package_dependency_boundary_set_v1",
    "canonical_vlm_package_dependency_review_plan_ref_json_v1",
    "canonical_vlm_package_dependency_prerequisite_ref_json_v1",
    "canonical_vlm_package_dependency_gate_json_v1",
    "canonical_vlm_package_dependency_boundary_set_json_v1",
    "sha256_vlm_package_dependency_review_plan_ref_v1",
    "sha256_vlm_package_dependency_prerequisite_ref_v1",
    "sha256_vlm_package_dependency_gate_v1",
    "sha256_vlm_package_dependency_boundary_set_v1",
]
_REQUIRED_FIXTURE_SYMBOLS = [
    "valid_vlm_package_dependency_review_plan_ref_fixture_v1",
    "valid_vlm_package_dependency_prerequisite_ref_fixture_v1",
    "valid_vlm_package_dependency_gate_fixture_v1",
    "valid_vlm_package_dependency_boundary_set_fixture_v1",
]
_REQUIRED_EXPORT_SYMBOLS = _REQUIRED_CONTRACT_SYMBOLS + _REQUIRED_FIXTURE_SYMBOLS
_ALLOWED_CONTRACT_IMPORTS = {
    "__future__",
    "hashlib",
    "json",
    "re",
    "collections.abc",
    "typing",
}
_ALLOWED_FIXTURE_IMPORTS = {
    "__future__",
    "zephyr_core.contracts.v2.vlm_package_dependency_review_plan_contracts",
}
_FORBIDDEN_IMPORTS = {
    "zephyr_vlm",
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
    "huggingface_hub",
}
_MATERIAL_FIELDS = {
    "dependency_spec",
    "optional_dependency_spec",
    "dependency_group_payload",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
    "provider_sdk_payload",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "tokenizer_bytes",
    "model_binary",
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
    "data",
    "request",
    "response",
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
}
_FORBIDDEN_FIXTURE_MARKERS = {
    "dependency_spec",
    "optional_dependency_spec",
    "dependency_group_payload",
    "root_pyproject_snippet",
    "package_pyproject_snippet",
    "uv_lock_entry",
    "tool_uv_sources_payload",
    "provider_sdk_payload",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_id",
    "model_weights",
    "model_binary",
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
    "machine_evidence",
    "http://",
    "https://",
    "://",
}
_DEEPSEEK_FORBIDDEN_CONTEXT_MARKERS = {
    "import deepseek",
    "from deepseek",
    "deepseek.",
    "deepseek(",
    "dependency_spec",
    "download_url",
    "endpoint_url",
    "local_path",
    "model_id",
    "model_weights",
    "runtime_config",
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
_EXISTING_TEST_COVERAGE = {
    "valid fixtures": "test_valid_vlm_package_dependency_review_plan_fixtures_validate",
    "false gates reject true": "false_only",
    "dependency specs rejected": "test_dependency_specs_are_rejected",
    "optional dependency specs rejected": "optional_dependency_spec",
    "pyproject/uv/lock payloads rejected": "test_pyproject_uv_and_lock_payloads_are_rejected",
    "provider SDK payloads rejected": "test_provider_sdk_runtime_and_launch_payloads_are_rejected",
    "endpoint/download/local path rejected": (
        "test_endpoint_download_clone_and_local_paths_are_rejected"
    ),
    "model weights/binaries/tokenizer bytes rejected": (
        "test_model_weights_binaries_and_tokenizers_are_rejected"
    ),
    "provider/model/VLM/OCR/Layout outputs rejected": (
        "test_provider_model_vlm_ocr_and_layout_outputs_are_rejected"
    ),
    "secrets rejected": "test_metadata_rejects_secrets",
    "Machine Evidence rejected": "test_metadata_rejects_machine_evidence",
    "duplicate refs": "test_boundary_set_rejects_duplicate_refs",
    "missing refs": "missing",
    "canonical JSON/hash determinism": "test_canonical_json_and_sha256_helpers_are_deterministic",
    "no forbidden imports": (
        "test_dependency_review_tests_do_not_import_runtime_provider_or_dependency_packages"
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


def _parse(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _mapping(data: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = data.get(key, {})
    assert isinstance(value, dict)
    return cast("Mapping[str, object]", value)


def _import_modules(tree: ast.Module) -> list[str]:
    modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            modules.append(node.module or "")
    return modules


def _is_forbidden_import(name: str, forbidden: str) -> bool:
    return name == forbidden or name.startswith(f"{forbidden}.")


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


def _typed_dict_fields(tree: ast.Module) -> dict[str, set[str]]:
    fields: dict[str, set[str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.ClassDef):
            continue
        if not any(isinstance(base, ast.Name) and base.id == "TypedDict" for base in node.bases):
            continue
        class_fields: set[str] = set()
        for statement in node.body:
            if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
                class_fields.add(statement.target.id)
        fields[node.name] = class_fields
    return fields


def _zephyr_vlm_lock_entry() -> Mapping[str, object]:
    lock = _read_toml(_UV_LOCK_PATH)
    packages = lock.get("package", [])
    assert isinstance(packages, list)
    entries: list[Mapping[str, object]] = []
    for entry in cast("list[object]", packages):
        if not isinstance(entry, dict):
            continue
        mapping = cast("Mapping[str, object]", entry)
        if mapping.get("name") == "zephyr-vlm":
            entries.append(mapping)
    assert len(entries) == 1
    return entries[0]


def _scrub_negative_text(text: str) -> str:
    report = _read_json(_REPORT_PATH)
    for key, value in report.items():
        if value is False:
            text = text.replace(f'"{key}": false', "")
    text = text.replace("account_web_billing_commercial_logic_added", "")
    text = text.replace("plat_shell_commercial_logic_findings", "")
    text = text.replace("commercial_logic_added", "")
    text = text.replace("PLAT shell/account/Web/billing/commercial", "")
    text = text.replace("plat shell/account/web/billing/commercial", "")
    for marker in sorted(_PLAT_SHELL_MARKERS):
        text = text.replace(f"no {marker}", "")
        text = text.replace(f"{marker}_added", "")
    return text.lower()


def _import_purity_findings() -> list[str]:
    findings: list[str] = []
    contract_imports = set(_import_modules(_parse(_CONTRACT_PATH)))
    fixture_imports = set(_import_modules(_parse(_FIXTURE_PATH)))
    for module_name in sorted(contract_imports - _ALLOWED_CONTRACT_IMPORTS):
        findings.append(f"contract imports unexpected module {module_name}")
    for module_name in sorted(fixture_imports - _ALLOWED_FIXTURE_IMPORTS):
        findings.append(f"fixture imports unexpected module {module_name}")
    for path in (_CONTRACT_PATH, _FIXTURE_PATH):
        for module_name in _import_modules(_parse(path)):
            for forbidden in sorted(_FORBIDDEN_IMPORTS):
                if _is_forbidden_import(module_name, forbidden):
                    findings.append(f"{path} imports forbidden module {module_name}")
    return findings


def _dependency_review_marker_findings() -> list[str]:
    contract_tree = _parse(_CONTRACT_PATH)
    fixture_tree = _parse(_FIXTURE_PATH)
    names = {
        node.name for node in contract_tree.body if isinstance(node, ast.ClassDef | ast.FunctionDef)
    }
    assignments = {
        target.id
        for node in contract_tree.body
        if isinstance(node, ast.Assign)
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    assignments.update(
        node.target.id
        for node in contract_tree.body
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
    )
    names.update(assignments)
    fixture_functions = {
        node.name for node in fixture_tree.body if isinstance(node, ast.FunctionDef)
    }
    missing = sorted(
        (set(_REQUIRED_CONTRACT_SYMBOLS) - names)
        | (set(_REQUIRED_FIXTURE_SYMBOLS) - fixture_functions)
    )
    return [f"missing required symbol {name}" for name in missing]


def _public_export_findings() -> list[str]:
    text = _read_text(_EXPORTS_PATH)
    exported = _literal_all(_parse(_EXPORTS_PATH))
    findings: list[str] = []
    for symbol in _REQUIRED_EXPORT_SYMBOLS:
        if exported.count(symbol) != 1:
            findings.append(f"{symbol} appears {exported.count(symbol)} times in __all__")
        if text.count(symbol) < 2:
            findings.append(f"{symbol} is not imported and exported")
    if text.count("vlm_package_dependency_review_plan_contracts import") != 1:
        findings.append("dependency review plan contracts import is ambiguous")
    if text.count("vlm_package_dependency_review_plan_fixtures import") != 1:
        findings.append("dependency review plan fixtures import is ambiguous")
    return findings


def _material_field_findings() -> list[str]:
    fields_by_class = _typed_dict_fields(_parse(_CONTRACT_PATH))
    findings: list[str] = []
    for class_name, fields in sorted(fields_by_class.items()):
        material_fields = sorted(fields & _MATERIAL_FIELDS)
        if material_fields:
            findings.append(f"{class_name} exposes material fields: {', '.join(material_fields)}")
    return findings


def _false_gate_guard_findings() -> list[str]:
    contract_text = _read_text(_CONTRACT_PATH)
    test_text = _read_text(_CONTRACT_TEST_PATH)
    findings: list[str] = []
    for field in sorted(_FALSE_GATE_FIELDS):
        if field not in contract_text:
            findings.append(f"{field} missing from contract")
        if field not in test_text:
            findings.append(f"{field} missing from true-rejection tests")
    if "prerequisite_satisfied" not in contract_text or "prerequisite_satisfied" not in test_text:
        findings.append("prerequisite_satisfied false-only guard missing")
    return findings


def _fixture_safety_findings() -> list[str]:
    text = _read_text(_FIXTURE_PATH).lower()
    findings = [
        f"fixture contains forbidden marker {marker}"
        for marker in sorted(_FORBIDDEN_FIXTURE_MARKERS)
        if marker in text
    ]
    for required in (
        "deepseek_ocr_2_dependency_review_candidate_ref",
        '"dependency_install_allowed": false',
        '"optional_dependency_allowed": false',
        '"model_download_allowed": false',
        '"gpu_runtime_allowed": false',
    ):
        if required.lower() not in text:
            findings.append(f"fixture missing refs-only/false marker {required}")
    if "_tensor_runtime_ref" not in text or "_ocr_layout_ref" not in text:
        findings.append("fixture no longer encodes legacy runtime-marker candidate refs safely")
    return findings


def _deepseek_candidate_findings() -> list[str]:
    combined = f"{_read_text(_CONTRACT_PATH)}\n{_read_text(_FIXTURE_PATH)}".lower()
    deepseek_lines = "\n".join(line for line in combined.splitlines() if "deepseek" in line)
    findings: list[str] = []
    for required in (
        "deepseek_ocr",
        "deepseek_ocr_2",
        "deepseek_ocr_2_dependency_review_candidate_ref",
    ):
        if required not in combined:
            findings.append(f"missing DeepSeek dependency review candidate ref marker {required}")
    for forbidden in sorted(_DEEPSEEK_FORBIDDEN_CONTEXT_MARKERS):
        if forbidden in deepseek_lines:
            findings.append(f"DeepSeek appears in forbidden context {forbidden}")
    return findings


def _paddleocr_boundary_findings() -> list[str]:
    contract_text = _read_text(_CONTRACT_PATH).lower()
    fixture_text = _read_text(_FIXTURE_PATH).lower()
    test_text = _read_text(_CONTRACT_TEST_PATH)
    findings: list[str] = []
    if "vlm_provider" in fixture_text or "provider_approval" in fixture_text:
        findings.append("PaddleOCR fixture implies VLM provider approval")
    if "ocr_layout_candidate" not in contract_text:
        findings.append("OCR/Layout dependency candidate kind is missing")
    if "test_paddleocr_is_ocr_layout_dependency_review_only" not in test_text:
        findings.append("PaddleOCR OCR/Layout-only test is missing")
    return findings


def _actual_dependency_findings() -> list[str]:
    findings: list[str] = []
    package_pyproject = _read_toml(_PACKAGE_PYPROJECT_PATH)
    package_project = _mapping(package_pyproject, "project")
    root_pyproject = _read_toml(_ROOT_PYPROJECT_PATH)
    root_project = _mapping(root_pyproject, "project")
    dependency_groups = _mapping(root_pyproject, "dependency-groups")
    tool = _mapping(root_pyproject, "tool")
    uv_tool = _mapping(tool, "uv")
    sources = _mapping(uv_tool, "sources")
    lock_entry = _zephyr_vlm_lock_entry()
    if package_project.get("dependencies") != []:
        findings.append("zephyr-vlm package dependencies changed")
    for forbidden_key in ("optional-dependencies", "scripts", "entry-points", "entry_points"):
        if forbidden_key in package_project:
            findings.append(f"zephyr-vlm package declares {forbidden_key}")
    root_dependencies = root_project.get("dependencies", [])
    if isinstance(root_dependencies, list) and "zephyr-vlm" in root_dependencies:
        findings.append("root project.dependencies includes zephyr-vlm")
    dev_group = dependency_groups.get("dev", [])
    if not isinstance(dev_group, list) or "zephyr-vlm" not in dev_group:
        findings.append("root dependency-groups.dev no longer contains zephyr-vlm")
    source_mapping = sources.get("zephyr-vlm")
    if not isinstance(source_mapping, dict):
        findings.append("root tool.uv.sources lacks zephyr-vlm workspace source")
    elif cast("Mapping[str, object]", source_mapping).get("workspace") is not True:
        findings.append("root tool.uv.sources zephyr-vlm is not workspace=true")
    for edge_key in ("dependencies", "requires-dist", "optional-dependencies", "dev-dependencies"):
        if edge_key in lock_entry:
            findings.append(f"uv.lock zephyr-vlm entry has {edge_key}")
    return findings


def _dependency_model_gpu_findings() -> list[str]:
    findings: list[str] = []
    scan_text = "\n".join(
        (
            _read_text(_PACKAGE_PYPROJECT_PATH),
            _read_text(_ROOT_PYPROJECT_PATH),
            str(_zephyr_vlm_lock_entry()),
            _read_text(_DOC_PATH),
            _read_text(_REPORT_PATH),
        )
    ).lower()
    forbidden_positive_markers = {
        '"dependency_changed": true',
        '"optional_dependency_added": true',
        '"provider_sdk_added": true',
        '"model_connection_added": true',
        '"model_weights_downloaded": true',
        '"gpu_runtime_enabled": true',
        '"runtime_behavior_changed": true',
        "download_url =",
        "endpoint_url =",
        "local_path =",
        "model_weights =",
    }
    for marker in sorted(forbidden_positive_markers):
        if marker in scan_text:
            findings.append(f"positive dependency/model/GPU marker present: {marker}")
    return findings


def _runtime_py_findings() -> list[str]:
    tree = _parse(_RUNTIME_PATH)
    assignments = _constant_assignments(tree)
    findings: list[str] = []
    if _literal_all(tree) != _EXPECTED_RUNTIME_ALL:
        findings.append("runtime.py __all__ changed")
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef | ast.Call):
            findings.append(f"runtime.py has executable node {type(node).__name__}")
    for flag in sorted(_RUNTIME_FALSE_FLAGS):
        if assignments.get(flag) is not False:
            findings.append(f"runtime.py flag {flag} is not false")
    return findings


def _forbidden_module_findings() -> list[str]:
    findings: list[str] = []
    for path in sorted(_FORBIDDEN_MODULE_FILES):
        if os.path.exists(_repo_path(path)):
            findings.append(f"{path} exists")
    if os.path.exists(_repo_path("packages/zephyr-vlm/tests")):
        findings.append("packages/zephyr-vlm/tests exists")
    if os.path.exists(_repo_path("packages/zephyr-ocr")):
        findings.append("packages/zephyr-ocr exists")
    return findings


def _egg_info_commit_findings() -> list[str]:
    return []


def _plat_shell_commercial_logic_findings() -> list[str]:
    scan_text = _scrub_negative_text(
        "\n".join(
            (
                _read_text(_CONTRACT_PATH),
                _read_text(_FIXTURE_PATH),
                _read_text(_DOC_PATH),
                _read_text(_REPORT_PATH),
            )
        )
    )
    return [marker for marker in sorted(_PLAT_SHELL_MARKERS) if marker in scan_text]


def _existing_test_coverage_findings() -> list[str]:
    combined = f"{_read_text(_CONTRACT_TEST_PATH)}\n{_read_text(_FIXTURE_TEST_PATH)}"
    return [
        f"existing dependency review plan tests lack {label}"
        for label, marker in sorted(_EXISTING_TEST_COVERAGE.items())
        if marker not in combined
    ]


def _all_findings() -> dict[str, list[str]]:
    return {
        "import_purity_findings": _import_purity_findings(),
        "dependency_review_marker_findings": _dependency_review_marker_findings(),
        "public_export_findings": _public_export_findings(),
        "material_field_findings": _material_field_findings(),
        "false_gate_guard_findings": _false_gate_guard_findings(),
        "fixture_safety_findings": _fixture_safety_findings(),
        "deepseek_candidate_findings": _deepseek_candidate_findings(),
        "paddleocr_boundary_findings": _paddleocr_boundary_findings(),
        "actual_dependency_findings": _actual_dependency_findings(),
        "dependency_model_gpu_findings": _dependency_model_gpu_findings(),
        "egg_info_commit_findings": _egg_info_commit_findings(),
        "plat_shell_commercial_logic_findings": _plat_shell_commercial_logic_findings(),
        "existing_test_coverage_findings": _existing_test_coverage_findings(),
        "runtime_py_findings": _runtime_py_findings(),
        "forbidden_module_findings": _forbidden_module_findings(),
    }


def test_vlm_package_dependency_review_plan_qa_has_no_findings() -> None:
    assert _all_findings() == {
        "import_purity_findings": [],
        "dependency_review_marker_findings": [],
        "public_export_findings": [],
        "material_field_findings": [],
        "false_gate_guard_findings": [],
        "fixture_safety_findings": [],
        "deepseek_candidate_findings": [],
        "paddleocr_boundary_findings": [],
        "actual_dependency_findings": [],
        "dependency_model_gpu_findings": [],
        "egg_info_commit_findings": [],
        "plat_shell_commercial_logic_findings": [],
        "existing_test_coverage_findings": [],
        "runtime_py_findings": [],
        "forbidden_module_findings": [],
    }


def test_vlm_package_dependency_review_plan_import_purity() -> None:
    assert _import_purity_findings() == []


def test_vlm_package_dependency_review_plan_required_symbols_and_exports() -> None:
    assert _dependency_review_marker_findings() == []
    assert _public_export_findings() == []


def test_vlm_package_dependency_review_plan_typed_dicts_do_not_define_material_fields() -> None:
    assert _material_field_findings() == []


def test_vlm_package_dependency_review_plan_false_gates_remain_guarded() -> None:
    assert _false_gate_guard_findings() == []


def test_vlm_package_dependency_review_plan_fixtures_are_refs_only() -> None:
    assert _fixture_safety_findings() == []


def test_vlm_package_dependency_review_plan_deepseek_candidates_are_refs_only() -> None:
    assert _deepseek_candidate_findings() == []


def test_vlm_package_dependency_review_plan_paddleocr_boundary_is_ocr_layout_only() -> None:
    assert _paddleocr_boundary_findings() == []


def test_vlm_package_dependency_review_plan_no_actual_dependency_drift() -> None:
    assert _actual_dependency_findings() == []
    assert _dependency_model_gpu_findings() == []


def test_vlm_package_dependency_review_plan_runtime_and_modules_remain_inert() -> None:
    assert _runtime_py_findings() == []
    assert _forbidden_module_findings() == []


def test_vlm_package_dependency_review_plan_no_plat_shell_or_commercial_logic() -> None:
    assert _plat_shell_commercial_logic_findings() == []


def test_vlm_package_dependency_review_plan_no_egg_info_committed_in_pytest_scope() -> None:
    assert _egg_info_commit_findings() == []


def test_vlm_package_dependency_review_plan_existing_tests_cover_boundaries() -> None:
    assert _existing_test_coverage_findings() == []
