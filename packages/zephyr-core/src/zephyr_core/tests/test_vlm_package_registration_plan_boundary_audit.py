from __future__ import annotations

import ast
import os
import tomllib
from collections.abc import Iterable, Mapping
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))

_CONTRACT_FILE = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_registration_plan_contracts.py"
)
_FIXTURE_FILE = (
    "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_package_registration_plan_fixtures.py"
)
_CONTRACT_TEST_FILE = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_plan_contracts.py"
)
_FIXTURE_TEST_FILE = (
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_package_registration_plan_fixtures.py"
)
_PLAN_DOC_FILE = "docs/p6k/P6K_VLM_PACKAGE_REGISTRATION_PLAN1_BOUNDARY.md"
_ROOT_PYPROJECT_FILE = "pyproject.toml"
_UV_LOCK_FILE = "uv.lock"
_SKELETON_README_FILE = "packages/zephyr-vlm/README.md"
_SKELETON_PYPROJECT_FILE = "packages/zephyr-vlm/pyproject.toml"
_SKELETON_INIT_FILE = "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
_SKELETON_PY_TYPED_FILE = "packages/zephyr-vlm/src/zephyr_vlm/py.typed"
_SKELETON_RUNTIME_FILE = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"

_REQUIRED_SCANNED_FILES = {
    _CONTRACT_FILE,
    _FIXTURE_FILE,
    _CONTRACT_TEST_FILE,
    _FIXTURE_TEST_FILE,
    _PLAN_DOC_FILE,
    _ROOT_PYPROJECT_FILE,
    _UV_LOCK_FILE,
    _SKELETON_README_FILE,
    _SKELETON_PYPROJECT_FILE,
    _SKELETON_INIT_FILE,
    _SKELETON_PY_TYPED_FILE,
    _SKELETON_RUNTIME_FILE,
}
_FORBIDDEN_IMPORTS = {
    "it_stream",
    "uns_stream",
    "zephyr_ingest",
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
    "github",
    "huggingface_hub",
    "subprocess",
    "multiprocessing",
    "threading",
    "pathlib.Path",
}
_IMPLEMENTATION_MARKERS = {
    "modify_root_pyproject",
    "update_root_pyproject",
    "add_tool_uv_sources",
    "add_workspace_source",
    "add_root_dependency",
    "add_dependency_group",
    "register_package",
    "package_registered_true",
    "dependency_install",
    "install_dependency",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "dependency_spec",
    "import_statement",
    "runtime_import",
    "provider_sdk_import",
    "run_vlm",
    "vlm_runtime",
    "vlm_worker",
    "provider_client",
    "model_client",
    "call_provider",
    "live_provider_call",
    "torch.",
    "paddle.",
    "transformers.pipeline",
    "requests.",
    "httpx.",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "runtime_config",
    "launch_config",
}
_TYPED_DICT_MATERIAL_FIELDS = {
    "root_pyproject_snippet",
    "uv_lock_entry",
    "dependency_spec",
    "dependency_group_payload",
    "tool_uv_sources_payload",
    "import_statement",
    "runtime_import",
    "provider_sdk_import",
    "package_source",
    "module_source",
    "runtime_config",
    "launch_config",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "resolved_credential",
    "resolved_secret",
    "approval_result",
    "runtime_readiness_result",
}
_FALSE_GATE_FIELDS = {
    "package_registered",
    "root_source_added",
    "root_dependency_added",
    "dependency_group_added",
    "dependency_install_allowed",
    "import_exposure_approved",
    "package_registration_allowed",
    "root_dependency_wiring_allowed",
    "root_source_wiring_allowed",
    "dependency_group_wiring_allowed",
    "import_exposure_allowed",
    "runtime_import_allowed",
}
_FORBIDDEN_FIXTURE_KEYS = _TYPED_DICT_MATERIAL_FIELDS | {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
    "api_key=",
    "access_token=",
    "password=",
    "secret=",
    "bearer ",
    "authorization:",
    "root_pyproject_snippet",
    "uv_lock_entry",
    "dependency_spec",
    "tool_uv_sources_payload",
    "import_statement",
    "runtime_import",
    "package_source",
    "module_source",
    "runtime_config",
    "launch_config",
    "download_url",
    "clone_url",
    "local_path",
    "model_weights",
    "provider_response",
    "model_output",
    "vlm_output",
    "ocr_output",
    "layout_output",
    "eval_result_body",
    "eval_log",
    "prompt_payload",
    "document_text",
    "embedding",
    "vector_db",
    "gpu_runtime",
    "runtime_object",
)
_FORBIDDEN_SKELETON_RUNTIME_FILES = {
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
_REQUIRED_EXISTING_TEST_MARKERS = {
    "test_valid_vlm_package_registration_plan_fixtures_validate",
    "test_registration_gate_false_fields_must_be_false",
    "test_root_pyproject_uv_lock_and_sources_payloads_are_rejected",
    "test_dependency_specs_and_dependency_group_payloads_are_rejected",
    "test_import_statements_and_runtime_import_payloads_are_rejected",
    "test_metadata_rejects_machine_evidence",
    "test_boundary_set_rejects_duplicate_refs",
    "test_boundary_set_rejects_gate_missing_registration_plan_ref",
    "test_boundary_set_rejects_gate_missing_workspace_wiring_plan_ref",
    "test_boundary_set_rejects_gate_missing_dependency_group_plan_ref",
    "test_boundary_set_rejects_gate_missing_import_exposure_plan_ref",
    "test_sha256_helpers_are_deterministic",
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


def _parse(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _import_names(relative_path: str) -> list[str]:
    names: list[str] = []
    for node in ast.walk(_parse(relative_path)):
        if isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            names.append(module)
            if module == "pathlib":
                names.extend(f"pathlib.{alias.name}" for alias in node.names)
    return names


def _is_forbidden_import(imported: str, forbidden: str) -> bool:
    return imported == forbidden or imported.startswith(f"{forbidden}.")


def _literal_dicts(relative_path: str) -> list[dict[object, object]]:
    dicts: list[dict[object, object]] = []
    for node in ast.walk(_parse(relative_path)):
        if isinstance(node, ast.Dict):
            try:
                literal = ast.literal_eval(node)
            except (ValueError, TypeError):
                continue
            if isinstance(literal, dict):
                dicts.append(cast("dict[object, object]", literal))
    return dicts


def _contains_forbidden_fixture_data(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if key_text in _FALSE_GATE_FIELDS:
                if item is not False:
                    return key_text
                continue
            if key_text in _FORBIDDEN_FIXTURE_KEYS:
                return key_text
            nested = _contains_forbidden_fixture_data(item)
            if nested is not None:
                return nested
        return None
    if isinstance(value, list):
        for item in cast("list[object]", value):
            nested = _contains_forbidden_fixture_data(item)
            if nested is not None:
                return nested
    if isinstance(value, str):
        lowered = value.lower()
        for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS:
            if marker in lowered:
                return marker
    return None


def _as_string_list(value: object) -> list[str]:
    if isinstance(value, list):
        return [item for item in cast("list[object]", value) if isinstance(item, str)]
    return []


def _iter_dependency_group_strings(value: object) -> Iterable[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in cast("list[object]", value):
            yield from _iter_dependency_group_strings(item)
    elif isinstance(value, Mapping):
        for item in cast("Mapping[object, object]", value).values():
            yield from _iter_dependency_group_strings(item)


def _uv_lock_zephyr_vlm_package() -> Mapping[str, object]:
    lock = _read_toml(_UV_LOCK_FILE)
    packages = lock.get("package")
    assert isinstance(packages, list)
    package_items = cast("list[object]", packages)
    matches: list[Mapping[str, object]] = []
    for item in package_items:
        if isinstance(item, Mapping):
            package = cast("Mapping[str, object]", item)
            if package.get("name") == "zephyr-vlm":
                matches.append(package)
    assert len(matches) == 1
    return matches[0]


def _import_purity_findings() -> list[str]:
    findings: list[str] = []
    for relative_path in (_CONTRACT_FILE, _FIXTURE_FILE):
        for imported in _import_names(relative_path):
            for forbidden in _FORBIDDEN_IMPORTS:
                if _is_forbidden_import(imported, forbidden):
                    findings.append(f"{relative_path} imports {imported}")
    return findings


def _registration_plan_marker_findings() -> list[str]:
    findings: list[str] = []
    for relative_path in (_CONTRACT_FILE, _FIXTURE_FILE):
        for node in ast.walk(_parse(relative_path)):
            names: list[str] = []
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                names.append(node.name)
            elif isinstance(node, ast.Call):
                names.append(ast.unparse(node.func))
            elif isinstance(node, ast.Attribute):
                names.append(ast.unparse(node))
            for name in names:
                lowered = name.lower()
                for marker in _IMPLEMENTATION_MARKERS:
                    if marker in lowered:
                        findings.append(f"{relative_path} executable marker {name}")
    return findings


def _public_typed_dict_material_field_findings() -> list[str]:
    findings: list[str] = []
    for node in ast.walk(_parse(_CONTRACT_FILE)):
        if not isinstance(node, ast.ClassDef):
            continue
        if "TypedDict" not in {ast.unparse(base).split(".")[-1] for base in node.bases}:
            continue
        if not node.name.startswith("Vlm"):
            continue
        for child in node.body:
            if isinstance(child, ast.AnnAssign) and isinstance(child.target, ast.Name):
                field = child.target.id
                if field in _TYPED_DICT_MATERIAL_FIELDS:
                    findings.append(f"{node.name}.{field}")
    return findings


def _false_gate_guard_findings() -> list[str]:
    contract_text = _read_text(_CONTRACT_FILE)
    test_text = _read_text(_CONTRACT_TEST_FILE)
    fixture_test_text = _read_text(_FIXTURE_TEST_FILE)
    findings: list[str] = []
    for field in sorted(_FALSE_GATE_FIELDS):
        has_explicit_guard = f'mapping.get("{field}") is not False' in contract_text
        has_loop_guard = (
            f'"{field}"' in contract_text and "mapping.get(key) is not False" in contract_text
        )
        if not has_explicit_guard and not has_loop_guard:
            findings.append(f"missing contract false guard for {field}")
        if field not in test_text and field not in fixture_test_text:
            findings.append(f"missing test coverage reference for {field}")
    return findings


def _fixture_safety_findings() -> list[str]:
    findings: list[str] = []
    for literal in _literal_dicts(_FIXTURE_FILE):
        forbidden = _contains_forbidden_fixture_data(literal)
        if forbidden is not None:
            findings.append(f"fixture contains forbidden data marker {forbidden}")
    return findings


def _root_wiring_findings() -> list[str]:
    findings: list[str] = []
    root_pyproject = _read_toml(_ROOT_PYPROJECT_FILE)
    project = root_pyproject.get("project", {})
    if isinstance(project, Mapping):
        project_mapping = cast("Mapping[str, object]", project)
        dependencies = _as_string_list(project_mapping.get("dependencies"))
        if any("zephyr-vlm" in dependency for dependency in dependencies):
            findings.append("root project dependencies include zephyr-vlm")
    dependency_groups = root_pyproject.get("dependency-groups", {})
    dependency_group_mapping: Mapping[str, object] = {}
    if isinstance(dependency_groups, Mapping):
        dependency_group_mapping = cast("Mapping[str, object]", dependency_groups)
    dev_group = _as_string_list(dependency_group_mapping.get("dev"))
    lint_group = _as_string_list(dependency_group_mapping.get("lint"))
    test_group = _as_string_list(dependency_group_mapping.get("test"))
    if "zephyr-vlm" not in dev_group:
        findings.append("root dev group missing internal zephyr-vlm wiring")
    if "zephyr-vlm" in lint_group or "zephyr-vlm" in test_group:
        findings.append("root lint/test groups include direct zephyr-vlm wiring")
    tool = root_pyproject.get("tool", {})
    uv: object = {}
    if isinstance(tool, Mapping):
        uv = cast("Mapping[str, object]", tool).get("uv", {})
    sources: object = {}
    if isinstance(uv, Mapping):
        sources = cast("Mapping[str, object]", uv).get("sources", {})
    if not isinstance(sources, Mapping) or cast("Mapping[str, object]", sources).get(
        "zephyr-vlm"
    ) != {"workspace": True}:
        findings.append("root tool.uv.sources missing internal zephyr-vlm workspace mapping")

    lock = _read_toml(_UV_LOCK_FILE)
    manifest = lock.get("manifest", {})
    members: object = []
    if isinstance(manifest, Mapping):
        members = cast("Mapping[str, object]", manifest).get("members", [])
    if "zephyr-vlm" not in _as_string_list(members):
        findings.append("uv.lock manifest members missing zephyr-vlm")
    vlm_package = _uv_lock_zephyr_vlm_package()
    source = vlm_package.get("source")
    if (
        not isinstance(source, Mapping)
        or cast("Mapping[str, object]", source).get("editable") != "packages/zephyr-vlm"
    ):
        findings.append("uv.lock zephyr-vlm source is not editable packages/zephyr-vlm")
    for edge_key in ("dependencies", "requires-dist", "dev-dependencies", "optional-dependencies"):
        if edge_key in vlm_package:
            findings.append(f"uv.lock zephyr-vlm package has dependency edge {edge_key}")
    return findings


def _skeleton_immutability_findings() -> list[str]:
    findings: list[str] = []
    required_files = {
        _SKELETON_README_FILE,
        _SKELETON_PYPROJECT_FILE,
        _SKELETON_INIT_FILE,
        _SKELETON_PY_TYPED_FILE,
        _SKELETON_RUNTIME_FILE,
    }
    for relative_path in required_files:
        if not os.path.exists(_repo_path(relative_path)):
            findings.append(f"missing skeleton file {relative_path}")

    skeleton_root = _repo_path("packages/zephyr-vlm")
    source_root = _repo_path("packages/zephyr-vlm/src/zephyr_vlm")
    if os.path.exists(_repo_path("packages/zephyr-vlm/tests")):
        findings.append("packages/zephyr-vlm/tests exists")
    for filename in _FORBIDDEN_SKELETON_RUNTIME_FILES:
        if os.path.exists(os.path.join(source_root, filename)):
            findings.append(f"forbidden skeleton runtime file exists: {filename}")
    actual_files: set[str] = set()
    generated_metadata_files: set[str] = set()
    for root, dirs, files in os.walk(skeleton_root):
        dirs[:] = [dirname for dirname in dirs if not dirname.endswith(".egg-info")]
        for filename in files:
            absolute_path = os.path.join(root, filename)
            relative_path = os.path.relpath(absolute_path, _REPO_ROOT).replace(os.sep, "/")
            if _is_generated_package_metadata_path(relative_path):
                generated_metadata_files.add(relative_path)
                continue
            actual_files.add(relative_path)
    for root, _, files in os.walk(skeleton_root):
        for filename in files:
            absolute_path = os.path.join(root, filename)
            relative_path = os.path.relpath(absolute_path, _REPO_ROOT).replace(os.sep, "/")
            if _is_generated_package_metadata_path(relative_path):
                generated_metadata_files.add(relative_path)
    unexpected = actual_files - required_files
    if unexpected:
        findings.append(f"unexpected skeleton files: {sorted(unexpected)}")
    findings.extend(_runtime_skeleton_inertness_findings())
    for metadata_file in generated_metadata_files:
        if not _is_generated_package_metadata_path(metadata_file):
            findings.append(f"unexpected generated metadata path: {metadata_file}")

    skeleton_pyproject = _read_toml(_SKELETON_PYPROJECT_FILE)
    project = skeleton_pyproject.get("project")
    if not isinstance(project, Mapping):
        findings.append("skeleton pyproject missing project table")
    else:
        project_mapping = cast("Mapping[str, object]", project)
        if project_mapping.get("name") != "zephyr-vlm":
            findings.append("skeleton pyproject project.name is not zephyr-vlm")
        if project_mapping.get("dependencies") != []:
            findings.append("skeleton pyproject dependencies are not empty")
        for forbidden in ("optional-dependencies", "scripts", "entry-points"):
            if forbidden in project_mapping:
                findings.append(f"skeleton pyproject has {forbidden}")

    init_tree = _parse(_SKELETON_INIT_FILE)
    imports = _import_names(_SKELETON_INIT_FILE)
    if imports != ["__future__"]:
        findings.append(f"skeleton __init__ imports unexpected modules: {imports}")
    constants: dict[str, object] = {}
    for node in init_tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    constants[target.id] = ast.literal_eval(node.value)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            findings.append(f"skeleton __init__ defines runtime symbol {node.name}")
    for key, value in _EXPECTED_INIT_CONSTANTS.items():
        if constants.get(key) != value:
            findings.append(f"skeleton __init__ {key} drifted")

    if _read_text(_SKELETON_PY_TYPED_FILE) != "":
        findings.append("py.typed is not empty")
    readme = _read_text(_SKELETON_README_FILE).lower()
    for phrase in (
        "inert uv-compatible skeleton only",
        "no root dependency wiring",
        "no runtime",
        "no worker",
        "no provider adapter",
        "no model download",
        "no dependencies",
        "no optional dependencies",
        "no scripts or entrypoints",
        "no gpu runtime",
        "no provider calls",
    ):
        if phrase not in readme:
            findings.append(f"skeleton README missing boundary phrase: {phrase}")
    return findings


def _runtime_skeleton_inertness_findings() -> list[str]:
    findings: list[str] = []
    if not os.path.exists(_repo_path(_SKELETON_RUNTIME_FILE)):
        return ["runtime.py skeleton is missing"]
    tree = ast.parse(_read_text(_SKELETON_RUNTIME_FILE), filename=_SKELETON_RUNTIME_FILE)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append("runtime.py defines executable runtime symbol")
        if isinstance(node, ast.Import):
            findings.append("runtime.py has forbidden import")
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            if node.module != "typing" or [alias.name for alias in node.names] != ["Final"]:
                findings.append("runtime.py has non-Final import")
    return findings


def _policy_alignment_findings() -> list[str]:
    doc_text = _read_text(_PLAN_DOC_FILE)
    contract_text = _read_text(_CONTRACT_FILE)
    findings: list[str] = []
    for phrase in (
        "planning refs only",
        "no root pyproject change",
        "no uv.lock change",
        "no root dependency wiring",
        "no tool.uv.sources wiring",
        "no dependency group wiring",
        "no package registration",
        "no dependencies",
        "no runtime imports",
        "no VLM runtime",
        "no packages/zephyr-ocr",
    ):
        if phrase not in doc_text:
            findings.append(f"PLAN1 doc missing policy phrase: {phrase}")
    for positive_state in ("registered", "wired", "approved", "ready", "enabled", "installed"):
        if positive_state not in contract_text:
            findings.append(f"contract missing positive-state deny marker: {positive_state}")
    return findings


def _existing_contract_test_coverage_findings() -> list[str]:
    contract_tests = _read_text(_CONTRACT_TEST_FILE)
    fixture_tests = _read_text(_FIXTURE_TEST_FILE)
    combined = f"{contract_tests}\n{fixture_tests}"
    findings: list[str] = []
    for marker in _REQUIRED_EXISTING_TEST_MARKERS:
        if marker not in combined:
            findings.append(f"missing existing test marker {marker}")
    for marker in (
        "package_registered",
        "root_source_added",
        "root_dependency_added",
        "dependency_group_added",
        "dependency_install_allowed",
        "import_exposure_approved",
        "runtime_import",
        "machine_evidence",
    ):
        if marker not in combined:
            findings.append(f"missing existing negative coverage for {marker}")
    return findings


def _all_findings() -> dict[str, list[str]]:
    return {
        "import_purity_findings": _import_purity_findings(),
        "registration_plan_marker_findings": _registration_plan_marker_findings(),
        "public_typed_dict_material_field_findings": _public_typed_dict_material_field_findings(),
        "false_gate_guard_findings": _false_gate_guard_findings(),
        "fixture_safety_findings": _fixture_safety_findings(),
        "root_wiring_findings": _root_wiring_findings(),
        "skeleton_immutability_findings": _skeleton_immutability_findings(),
        "policy_alignment_findings": _policy_alignment_findings(),
        "existing_contract_test_coverage_findings": _existing_contract_test_coverage_findings(),
    }


def test_vlm_package_registration_plan_boundary_audit_has_no_p1_p2_findings() -> None:
    findings = _all_findings()

    assert findings == {key: [] for key in findings}, findings


def test_vlm_package_registration_plan_contract_import_purity() -> None:
    assert _import_purity_findings() == []


def test_vlm_package_registration_plan_typed_dicts_do_not_define_root_wiring_or_runtime_material_fields() -> (  # noqa: E501
    None
):
    assert _public_typed_dict_material_field_findings() == []


def test_vlm_package_registration_plan_contract_has_required_false_gates_and_guards() -> None:
    assert _false_gate_guard_findings() == []


def test_vlm_package_registration_plan_fixtures_are_refs_only() -> None:
    assert _fixture_safety_findings() == []


def test_vlm_package_registration_plan_root_wiring_is_absent() -> None:
    assert _root_wiring_findings() == []


def test_vlm_package_registration_plan_skeleton_files_remain_unchanged_and_inert() -> None:
    assert _skeleton_immutability_findings() == []


def test_vlm_package_registration_plan_policy_alignment_keeps_refs_separate_from_registration() -> (
    None
):
    assert _policy_alignment_findings() == []


def test_vlm_package_registration_plan_existing_tests_cover_boundary_regressions() -> None:
    assert _existing_contract_test_coverage_findings() == []


def test_vlm_package_registration_plan_boundary_audit_scans_required_files() -> None:
    missing = sorted(
        path for path in _REQUIRED_SCANNED_FILES if not os.path.exists(_repo_path(path))
    )
    assert missing == []
    assert not os.path.exists(_repo_path("packages/zephyr-ocr"))
