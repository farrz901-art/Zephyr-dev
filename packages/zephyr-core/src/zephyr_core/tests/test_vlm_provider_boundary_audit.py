from __future__ import annotations

import ast
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import cast

import pytest

pytestmark = [pytest.mark.contract]

_ROOT = Path(__file__).resolve().parents[5]
_CONTRACT_PATH = (
    _ROOT / "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_provider_contracts.py"
)
_FIXTURE_PATH = _ROOT / "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_provider_fixtures.py"
_CONTRACT_TEST_PATH = (
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_provider_contracts.py"
)
_FIXTURE_TEST_PATH = (
    _ROOT / "packages/zephyr-core/src/zephyr_core/tests/test_vlm_provider_fixtures.py"
)
_VLM1_DOC_PATH = _ROOT / "docs/p6k/P6K_VLM1_LOCAL_DOCUMENT_VLM_BOUNDARY.md"
_REQUIRED_SCAN_PATHS = (
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    _VLM1_DOC_PATH,
)

_CONTRACT_MODULE_PATHS = (_CONTRACT_PATH, _FIXTURE_PATH)

_FORBIDDEN_IMPORT_ROOTS = {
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
    "subprocess",
    "multiprocessing",
    "threading",
    "pathlib",
}
_FORBIDDEN_IMPORT_SYMBOLS = {"Path"}

_MATERIAL_TYPED_DICT_FIELDS = {
    "payload",
    "data",
    "body",
    "request",
    "response",
    "endpoint_url",
    "download_url",
    "local_path",
    "file_path",
    "weights_path",
    "model_binary",
    "prompt_payload",
    "image_bytes",
    "pdf_bytes",
    "provider_response",
    "backend_response",
    "model_output",
    "inference_result",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "page_understanding_payload",
    "table_understanding_payload",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "resolved_credential",
    "resolved_secret",
}
_RUNTIME_CALL_MARKERS = {
    "download_model",
    "load_model",
    "run_vlm",
    "vlm_runtime",
    "document_vlm_runtime",
    "vlm_client",
    "provider_client",
    "model_client",
    "call_provider",
    "live_provider_call",
    "infer",
    "inference_call",
    "run_document_understanding",
    "deepseek",
    "deepseek_ocr",
    "deepseek-ocr",
    "paddleocr",
    "paddle",
    "torch",
    "transformers.pipeline",
    "requests",
    "httpx",
}
_FORBIDDEN_FIXTURE_KEYS = _MATERIAL_TYPED_DICT_FIELDS | {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "backend_request",
    "model_weights",
    "model_config_payload",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "model",
    "weights",
    "endpoint",
    "provider_payload",
    "runtime_payload",
    "vlm_payload",
    "document_payload",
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
    "deepseek-ai/",
    "deepseek/deepseek",
    "deepseek-ocr-",
    "paddleocr",
    "download_url",
    "weights_path",
    "local_path",
    "provider_response",
    "vlm_output",
    "document_understanding_payload",
    "ocr_output",
    "layout_output",
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
)
_EXACT_MODEL_ID_MARKERS = ("deepseek-ai/", "deepseek/deepseek", "deepseek-ocr-")
_POLICY_DOC_MARKERS = (
    "DeepSeek-OCR family belongs to LocalDocumentVLM/VLMProvider path, not OCRAgent.",
    "PaddleOCR belongs to OCR/Layout/OCR-agent path, not VLM.",
    "Exact model ID verification is deferred",
    "no packages/zephyr-vlm",
    "no packages/zephyr-ocr",
    "no VLM runtime",
    "no DeepSeek dependency",
)
_REQUIRED_GUARD_TEXT = (
    "_SECRET_KEY_MARKERS",
    "_SECRET_VALUE_MARKERS",
    "_RUNTIME_MATERIAL_KEYS",
    "_MACHINE_EVIDENCE_KEYS",
    "_UNKNOWN_RAW_MATERIAL_KEYS",
    "network_allowed_by_default",
    "live_calls_allowed_by_default",
    "default_remote_allowed",
    "remote_api runtime profile requires a provider gate",
    "remote_api runtime profile requires at least one provider gate",
)
_REQUIRED_CONTRACT_TEST_TEXT = (
    "test_remote_api_runtime_profile_requires_provider_gate",
    "network_allowed_by_default",
    "live_calls_allowed_by_default",
    "default_remote_allowed",
    "endpoint_url",
    "download_url",
    "local_path",
    "weights_path",
    "model_binary",
    "prompt_payload",
    "api_key",
    "access_token",
    "provider_response",
    "backend_response",
    "model_output",
    "vlm_output",
    "document_understanding_payload",
    "ocr_output",
    "layout_result",
    "embeddings",
    "vectors",
    "vector_db_call",
    "run_manifest",
    "payload",
    "sha256",
    "size_bytes",
    "duplicate_runtime_profile_ref",
    "capability_provider_mismatch",
    "missing_capability_runtime_profile_ref",
    "remote_api_profile_without_gate",
    "canonical_json_and_sha256_helpers_are_deterministic",
    "contain_no_exact_model_id",
)


def _rel(path: Path) -> str:
    return path.relative_to(_ROOT).as_posix()


def _finding(path: Path, detail: str) -> dict[str, str]:
    return {"path": _rel(path), "detail": detail}


def _skeleton_finding(relative_path: str, detail: str) -> dict[str, str]:
    return _finding(_ROOT / relative_path, detail)


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _tree(path: Path) -> ast.Module:
    return ast.parse(_read(path), filename=_rel(path))


def _audit_inert_zephyr_vlm_skeleton() -> list[dict[str, str]]:
    skeleton_root = _ROOT / "packages/zephyr-vlm"
    if not skeleton_root.exists():
        return []

    findings: list[dict[str, str]] = []
    required_files = {
        "packages/zephyr-vlm/README.md",
        "packages/zephyr-vlm/pyproject.toml",
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
    }
    for relative_path in sorted(required_files):
        if not (_ROOT / relative_path).is_file():
            findings.append(_skeleton_finding(relative_path, "missing inert skeleton file"))

    forbidden_paths = {
        "packages/zephyr-vlm/tests",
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
    for relative_path in sorted(forbidden_paths):
        if (_ROOT / relative_path).exists():
            findings.append(_skeleton_finding(relative_path, "forbidden runtime skeleton drift"))

    source_root = _ROOT / "packages/zephyr-vlm/src/zephyr_vlm"
    allowed_source_files = {
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
    }
    source_files: set[str] = set()
    if source_root.exists():
        source_files = {
            path.relative_to(_ROOT).as_posix() for path in source_root.rglob("*") if path.is_file()
        }
    for relative_path in sorted(source_files - allowed_source_files):
        findings.append(_skeleton_finding(relative_path, "forbidden package source file"))
    findings.extend(_audit_runtime_skeleton_inertness())

    pyproject_path = _ROOT / "packages/zephyr-vlm/pyproject.toml"
    if pyproject_path.is_file():
        pyproject_text = pyproject_path.read_text(encoding="utf-8")
        pyproject_lowered = pyproject_text.lower()
        if 'name = "zephyr-vlm"' not in pyproject_text:
            findings.append(_skeleton_finding(_rel(pyproject_path), "missing project name"))
        if "dependencies = []" not in pyproject_text:
            findings.append(_skeleton_finding(_rel(pyproject_path), "dependencies not empty"))
        for marker in (
            "optional-dependencies",
            "[project.scripts]",
            "[project.entry-points]",
            "[project.entry_points]",
            "dependency-groups",
            "[tool.uv.sources]",
            "[tool.uv.workspace]",
            "[build-system]",
            "torch",
            "paddle",
            "transformers",
            "vllm",
            "cuda",
            "deepseek",
            "paddleocr",
            "requests",
            "httpx",
        ):
            if marker in pyproject_lowered:
                findings.append(_skeleton_finding(_rel(pyproject_path), f"forbidden {marker}"))

    init_path = _ROOT / "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
    if init_path.is_file():
        tree = ast.parse(init_path.read_text(encoding="utf-8"), filename=_rel(init_path))
        non_future_imports = [
            node
            for node in tree.body
            if isinstance(node, (ast.Import, ast.ImportFrom))
            and not (
                isinstance(node, ast.ImportFrom)
                and node.module == "__future__"
                and [alias.name for alias in node.names] == ["annotations"]
            )
        ]
        if non_future_imports:
            findings.append(_skeleton_finding(_rel(init_path), "non-future import present"))
        if any(
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
            for node in tree.body
        ):
            findings.append(_skeleton_finding(_rel(init_path), "runtime callable/class present"))
        constants = {
            target.id: node.value.value
            for node in tree.body
            if isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance((target := node.targets[0]), ast.Name)
            and isinstance(node.value, ast.Constant)
        }
        expected_false_flags = {
            "RUNTIME_AVAILABLE",
            "WORKER_AVAILABLE",
            "PROVIDER_ADAPTER_AVAILABLE",
            "DEPENDENCIES_DECLARED",
            "MODEL_DOWNLOAD_AVAILABLE",
            "GPU_RUNTIME_AVAILABLE",
        }
        if constants.get("PACKAGE_STATUS") != "skeleton_only":
            findings.append(_skeleton_finding(_rel(init_path), "package status is not inert"))
        for flag in sorted(expected_false_flags):
            if constants.get(flag) is not False:
                findings.append(_skeleton_finding(_rel(init_path), f"{flag} is not false"))
        exported_symbols: list[str] | None = None
        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            if not any(
                isinstance(target_node, ast.Name) and target_node.id == "__all__"
                for target_node in node.targets
            ):
                continue
            exported = ast.literal_eval(node.value)
            if isinstance(exported, list):
                exported_items = cast("list[object]", exported)
                if all(isinstance(item, str) for item in exported_items):
                    exported_symbols = cast("list[str]", exported_items)
        expected_exports = expected_false_flags | {
            "PACKAGE_NAME",
            "PACKAGE_STATUS",
            "PACKAGE_PHASE",
        }
        if exported_symbols is None or set(exported_symbols) != expected_exports:
            findings.append(_skeleton_finding(_rel(init_path), "__all__ exposes non-inert symbol"))

    readme_path = _ROOT / "packages/zephyr-vlm/README.md"
    if readme_path.is_file():
        readme = readme_path.read_text(encoding="utf-8").lower()
        for marker in (
            "inert uv-compatible skeleton only",
            "no runtime",
            "no worker",
            "no provider adapter",
            "no model download",
            "no dependencies",
            "no optional dependencies",
            "no scripts or entrypoints",
            "no gpu runtime",
            "no provider calls",
            "no red-team or eval runtime",
            "no root dependency wiring",
        ):
            if marker not in readme:
                findings.append(
                    _skeleton_finding(_rel(readme_path), f"missing README marker {marker}")
                )

    for relative_path in required_files:
        path = _ROOT / relative_path
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8").lower()
        for marker in (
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
        ):
            if marker in text:
                findings.append(_skeleton_finding(relative_path, f"forbidden material {marker}"))
    return findings


def _audit_runtime_skeleton_inertness() -> list[dict[str, str]]:
    runtime_path = "packages/zephyr-vlm/src/zephyr_vlm/runtime.py"
    absolute_runtime_path = _ROOT / runtime_path
    if not absolute_runtime_path.exists():
        return [_skeleton_finding(runtime_path, "missing runtime skeleton file")]
    findings: list[dict[str, str]] = []
    tree = ast.parse(absolute_runtime_path.read_text(encoding="utf-8"), filename=runtime_path)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append(
                _skeleton_finding(runtime_path, "runtime.py defines executable runtime symbol")
            )
        if isinstance(node, ast.Import):
            findings.append(_skeleton_finding(runtime_path, "runtime.py has forbidden import"))
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            if node.module != "typing" or [alias.name for alias in node.names] != ["Final"]:
                findings.append(_skeleton_finding(runtime_path, "runtime.py has non-Final import"))
    return findings


def _import_names(tree: ast.Module) -> Iterable[tuple[str, str]]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield alias.name, alias.name
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            yield module, module
            for alias in node.names:
                yield f"{module}.{alias.name}" if module else alias.name, alias.name


def _is_forbidden_import(import_name: str, symbol: str) -> bool:
    if symbol in _FORBIDDEN_IMPORT_SYMBOLS and import_name.startswith("pathlib."):
        return True
    return any(
        import_name == root or import_name.startswith(f"{root}.")
        for root in _FORBIDDEN_IMPORT_ROOTS
    )


def _call_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _call_name(node.value)
        return f"{parent}.{node.attr}" if parent else node.attr
    return ""


def _is_typed_dict_class(node: ast.ClassDef) -> bool:
    return any(
        isinstance(base, ast.Name)
        and base.id == "TypedDict"
        or isinstance(base, ast.Attribute)
        and base.attr == "TypedDict"
        for base in node.bases
    )


def _literal_eval_or_none(node: ast.AST) -> object | None:
    try:
        return ast.literal_eval(node)
    except (ValueError, SyntaxError):
        return None


def _contains_forbidden_fixture_data(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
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
        return None
    if isinstance(value, str):
        lowered = value.lower()
        for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS:
            if marker in lowered:
                return marker
    return None


def _find_import_purity_findings() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for path in _CONTRACT_MODULE_PATHS:
        for import_name, symbol in _import_names(_tree(path)):
            if _is_forbidden_import(import_name, symbol):
                findings.append(_finding(path, f"forbidden import {import_name}"))
    return findings


def _find_vlm_runtime_marker_findings() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for path in _CONTRACT_MODULE_PATHS:
        tree = _tree(path)
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                name = _call_name(node.func).lower()
                if name.startswith(("validate_", "valid_", "canonical_", "sha256_", "_")):
                    continue
                if any(marker in name for marker in _RUNTIME_CALL_MARKERS):
                    findings.append(_finding(path, f"runtime-like call {name}"))
            elif isinstance(node, ast.Attribute):
                name = _call_name(node).lower()
                if name in {"torch", "paddle", "requests", "httpx"} or name.startswith(
                    ("torch.", "paddle.", "requests.", "httpx.")
                ):
                    findings.append(_finding(path, f"runtime-like attribute {name}"))
    return findings


def _find_public_typed_dict_material_field_findings() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    tree = _tree(_CONTRACT_PATH)
    for node in tree.body:
        if not isinstance(node, ast.ClassDef) or not node.name.startswith("Vlm"):
            continue
        if not _is_typed_dict_class(node):
            continue
        for item in node.body:
            if (
                isinstance(item, ast.AnnAssign)
                and isinstance(item.target, ast.Name)
                and item.target.id in _MATERIAL_TYPED_DICT_FIELDS
            ):
                findings.append(
                    _finding(
                        _CONTRACT_PATH,
                        f"{node.name} defines material field {item.target.id}",
                    )
                )
    return findings


def _find_guard_presence_findings() -> list[dict[str, str]]:
    text = _read(_CONTRACT_PATH)
    return [
        _finding(_CONTRACT_PATH, f"missing guard/default-false marker {marker}")
        for marker in _REQUIRED_GUARD_TEXT
        if marker not in text
    ]


def _find_fixture_safety_findings() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    tree = _tree(_FIXTURE_PATH)
    for node in ast.walk(tree):
        if isinstance(node, ast.Return) and node.value is not None:
            value = _literal_eval_or_none(node.value)
            if value is not None:
                forbidden = _contains_forbidden_fixture_data(value)
                if forbidden is not None:
                    findings.append(_finding(_FIXTURE_PATH, f"fixture contains {forbidden}"))
    return findings


def _find_policy_alignment_findings() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    doc_text = _read(_VLM1_DOC_PATH)
    fixture_text = _read(_FIXTURE_PATH).lower()
    for marker in _POLICY_DOC_MARKERS:
        if marker not in doc_text:
            findings.append(_finding(_VLM1_DOC_PATH, f"missing policy marker {marker}"))
    for marker in _EXACT_MODEL_ID_MARKERS:
        if marker in fixture_text or marker in doc_text.lower():
            findings.append(_finding(_VLM1_DOC_PATH, f"exact model id marker present {marker}"))
    findings.extend(_audit_inert_zephyr_vlm_skeleton())
    if (_ROOT / "packages/zephyr-ocr").exists():
        findings.append(_finding(_ROOT / "packages/zephyr-ocr", "zephyr-ocr package exists"))
    return findings


def _find_existing_contract_test_coverage_findings() -> list[dict[str, str]]:
    text = _read(_CONTRACT_TEST_PATH)
    return [
        _finding(_CONTRACT_TEST_PATH, f"missing VLM1 regression test marker {marker}")
        for marker in _REQUIRED_CONTRACT_TEST_TEXT
        if marker not in text
    ]


def _audit_vlm_provider_boundary() -> dict[str, list[dict[str, str]]]:
    return {
        "import_purity_findings": _find_import_purity_findings(),
        "vlm_runtime_marker_findings": _find_vlm_runtime_marker_findings(),
        "public_typed_dict_material_field_findings": (
            _find_public_typed_dict_material_field_findings()
        ),
        "guard_presence_findings": _find_guard_presence_findings(),
        "fixture_safety_findings": _find_fixture_safety_findings(),
        "policy_alignment_findings": _find_policy_alignment_findings(),
        "existing_contract_test_coverage_findings": (
            _find_existing_contract_test_coverage_findings()
        ),
    }


def test_vlm_provider_boundary_audit_has_no_p1_p2_findings() -> None:
    findings = _audit_vlm_provider_boundary()

    assert findings == {
        "import_purity_findings": [],
        "vlm_runtime_marker_findings": [],
        "public_typed_dict_material_field_findings": [],
        "guard_presence_findings": [],
        "fixture_safety_findings": [],
        "policy_alignment_findings": [],
        "existing_contract_test_coverage_findings": [],
    }


def test_vlm_provider_contract_import_purity() -> None:
    assert _audit_vlm_provider_boundary()["import_purity_findings"] == []


def test_vlm_provider_typed_dicts_do_not_define_runtime_material_fields() -> None:
    assert _audit_vlm_provider_boundary()["public_typed_dict_material_field_findings"] == []


def test_vlm_provider_contract_has_required_boundary_guards() -> None:
    assert _audit_vlm_provider_boundary()["guard_presence_findings"] == []


def test_vlm_provider_fixtures_are_runtime_payload_free() -> None:
    assert _audit_vlm_provider_boundary()["fixture_safety_findings"] == []


def test_vlm_provider_policy_alignment_keeps_vlm_separate_from_ocr() -> None:
    assert _audit_vlm_provider_boundary()["policy_alignment_findings"] == []


def test_vlm_provider_existing_tests_cover_boundary_regressions() -> None:
    assert _audit_vlm_provider_boundary()["existing_contract_test_coverage_findings"] == []


def test_vlm_provider_boundary_audit_scans_required_files() -> None:
    missing = [_rel(path) for path in _REQUIRED_SCAN_PATHS if not path.exists()]

    assert missing == []
    assert _CONTRACT_PATH in _CONTRACT_MODULE_PATHS
    assert _FIXTURE_PATH in _CONTRACT_MODULE_PATHS
