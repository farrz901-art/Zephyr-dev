from __future__ import annotations

import ast
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_license_fixtures import (
    valid_vlm_license_boundary_set_fixture_v1,
    valid_vlm_license_obligation_ref_fixture_v1,
    valid_vlm_license_reference_ref_fixture_v1,
    valid_vlm_license_reference_ref_ocr2_fixture_v1,
    valid_vlm_license_review_gate_fixture_v1,
    valid_vlm_license_risk_note_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_ROOT = Path(__file__).resolve().parents[5]

_CONTRACT_PATH = Path("packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_license_contracts.py")
_FIXTURE_PATH = Path("packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_license_fixtures.py")
_CONTRACT_TEST_PATH = Path(
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_license_contracts.py"
)
_FIXTURE_TEST_PATH = Path("packages/zephyr-core/src/zephyr_core/tests/test_vlm_license_fixtures.py")
_LICENSE1_DOC_PATH = Path("docs/p6k/P6K_VLM_LICENSE1_REVIEW_GATE.md")

_SCANNED_PATHS = (
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    _LICENSE1_DOC_PATH,
)
_CONTRACT_FIXTURE_MODULE_PATHS = (_CONTRACT_PATH, _FIXTURE_PATH)

_FINDING_CATEGORIES = (
    "import_purity_findings",
    "license_runtime_marker_findings",
    "public_typed_dict_material_field_findings",
    "guard_presence_findings",
    "fixture_safety_findings",
    "policy_alignment_findings",
    "existing_contract_test_coverage_findings",
)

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
    "github",
    "huggingface_hub",
    "subprocess",
    "multiprocessing",
    "threading",
}

_FORBIDDEN_CALL_MARKERS = {
    "fetch_license",
    "fetch_repo",
    "clone_repo",
    "git_clone",
    "github_api",
    "huggingface_api",
    "download_model",
    "download_weights",
    "license_approval_runtime",
    "approve_license",
    "approve_commercial_use",
    "legal_opinion_engine",
    "safety_approval_runtime",
    "provider_client",
    "model_client",
    "call_provider",
    "live_provider_call",
    "deepseek",
    "paddleocr",
    "torch",
    "paddle",
    "transformers.pipeline",
    "requests",
    "httpx",
}

_MATERIAL_TYPED_DICT_FIELDS = {
    "payload",
    "data",
    "body",
    "request",
    "response",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "weights_path",
    "license_text",
    "license_file_text",
    "legal_opinion",
    "legal_conclusion",
    "safety_conclusion",
    "approval_result",
    "github_api_response",
    "huggingface_api_response",
    "provider_response",
    "backend_response",
    "model_output",
    "inference_result",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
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
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "resolved_credential",
    "resolved_secret",
}

_FORBIDDEN_FIXTURE_KEYS = {
    *_MATERIAL_TYPED_DICT_FIELDS,
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "backend_request",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "provider_payload",
    "runtime_payload",
    "license_payload",
    "legal_payload",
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
    "download_url",
    "clone_url",
    "weights_path",
    "local_path",
    "provider_response",
    "github_api_response",
    "huggingface_api_response",
    "license_file_text",
    "legal_opinion",
    "legal_conclusion",
    "safety_conclusion",
    "approval_result",
    "model_card_markdown",
    "readme_text",
    "vlm_output",
    "document_understanding_payload",
    "ocr_output",
    "layout_output",
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
    "run_manifest",
)

_REQUIRED_GUARD_MARKERS = (
    "_SECRET_KEY_MARKERS",
    "_SECRET_VALUE_MARKERS",
    "_RUNTIME_MATERIAL_KEYS",
    "_MACHINE_EVIDENCE_KEYS",
    "_UNKNOWN_RAW_MATERIAL_KEYS",
    "_DECISION_KINDS",
    "must not imply approval",
    "license_approved must be false",
    "commercial_use_approved must be false",
    "gate license_ref must exist in license_references",
    "obligation license_ref must exist in license_references",
    "risk note license_ref must exist in license_references",
)

_POLICY_DOC_MARKERS = (
    "license references only, not legal approval",
    "no legal approval",
    "no commercial-use approval",
    "no license conclusion",
    "no full license text embedded",
    "no GitHub/Hugging Face API response",
    "no repo clone",
    "no model download",
    "no VLM runtime",
    "no DeepSeek dependency",
    "License refs do not replace legal review",
    "License refs do not replace safety review",
    "Future runtime/package/dependency work remains separate",
)

_REQUIRED_TEST_COVERAGE_MARKERS = (
    "test_valid_vlm_license_fixtures_validate",
    "test_deepseek_ocr_license_fixture_records_observed_mit_ref",
    "test_deepseek_ocr_2_license_fixture_records_observed_apache_2_0_ref",
    "test_review_gate_license_approved_must_be_false",
    "test_review_gate_commercial_use_approved_must_be_false",
    "test_review_gate_rejects_decision_kind_that_implies_approval",
    "license_text",
    "legal_opinion",
    "legal_conclusion",
    "github_api_response",
    "huggingface_api_response",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "weights_path",
    "api_key",
    "access_token",
    "provider_response",
    "backend_response",
    "vlm_output",
    "document_understanding_payload",
    "ocr_output",
    "layout_result",
    "embeddings",
    "vectors",
    "vector_db_call",
    "run_manifest",
    "payload",
    "test_sha256_helpers_are_deterministic",
    "test_boundary_set_rejects_empty_license_references",
    "test_boundary_set_rejects_empty_review_gates",
    "test_boundary_set_rejects_duplicate_license_ref",
    "test_boundary_set_rejects_duplicate_review_gate_ref",
    "test_boundary_set_rejects_obligation_license_ref_missing",
    "test_boundary_set_rejects_risk_note_license_ref_missing",
    "test_boundary_set_rejects_gate_license_ref_missing",
    "test_boundary_set_rejects_license_approved_true",
    "test_boundary_set_rejects_commercial_use_approved_true",
)


def _read_repo_text(path: Path) -> str:
    return (_ROOT / path).read_text(encoding="utf-8")


def _parse_repo_file(path: Path) -> ast.Module:
    return ast.parse(_read_repo_text(path), filename=path.as_posix())


def _finding(path: Path, detail: str) -> dict[str, str]:
    return {"path": path.as_posix(), "detail": detail}


def _audit_inert_zephyr_vlm_skeleton() -> list[dict[str, str]]:
    skeleton_root = _ROOT / "packages/zephyr-vlm"
    if not skeleton_root.exists():
        return []

    findings: list[dict[str, str]] = []
    required_files = {
        Path("packages/zephyr-vlm/README.md"),
        Path("packages/zephyr-vlm/pyproject.toml"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/__init__.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/py.typed"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/runtime.py"),
    }
    for relative_path in sorted(required_files, key=Path.as_posix):
        if not (_ROOT / relative_path).is_file():
            findings.append(_finding(relative_path, "missing inert skeleton file"))

    forbidden_paths = {
        Path("packages/zephyr-vlm/tests"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/worker.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/provider.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/adapter.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/model.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/gpu.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/cli.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/config.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/assets.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/eval.py"),
        Path("packages/zephyr-vlm/src/zephyr_vlm/redteam.py"),
    }
    for relative_path in sorted(forbidden_paths, key=Path.as_posix):
        if (_ROOT / relative_path).exists():
            findings.append(_finding(relative_path, "forbidden runtime skeleton drift"))

    source_root = _ROOT / "packages/zephyr-vlm/src/zephyr_vlm"
    allowed_source_files = {
        "packages/zephyr-vlm/src/zephyr_vlm/__init__.py",
        "packages/zephyr-vlm/src/zephyr_vlm/py.typed",
        "packages/zephyr-vlm/src/zephyr_vlm/runtime.py",
    }
    if source_root.exists():
        source_files = {
            path.relative_to(_ROOT).as_posix() for path in source_root.rglob("*") if path.is_file()
        }
        for source_relative_path in sorted(source_files - allowed_source_files):
            findings.append(_finding(Path(source_relative_path), "forbidden package source file"))
    findings.extend(_audit_runtime_skeleton_inertness())

    pyproject_path = _ROOT / "packages/zephyr-vlm/pyproject.toml"
    pyproject_relative = Path("packages/zephyr-vlm/pyproject.toml")
    if pyproject_path.is_file():
        pyproject_text = pyproject_path.read_text(encoding="utf-8")
        pyproject_lowered = pyproject_text.lower()
        if 'name = "zephyr-vlm"' not in pyproject_text:
            findings.append(_finding(pyproject_relative, "missing project name"))
        if "dependencies = []" not in pyproject_text:
            findings.append(_finding(pyproject_relative, "dependencies not empty"))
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
                findings.append(_finding(pyproject_relative, f"forbidden {marker}"))

    init_path = _ROOT / "packages/zephyr-vlm/src/zephyr_vlm/__init__.py"
    init_relative = Path("packages/zephyr-vlm/src/zephyr_vlm/__init__.py")
    if init_path.is_file():
        tree = ast.parse(init_path.read_text(encoding="utf-8"), filename=init_relative.as_posix())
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
            findings.append(_finding(init_relative, "non-future import present"))
        if any(
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
            for node in tree.body
        ):
            findings.append(_finding(init_relative, "runtime callable/class present"))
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
            findings.append(_finding(init_relative, "package status is not inert"))
        for flag in sorted(expected_false_flags):
            if constants.get(flag) is not False:
                findings.append(_finding(init_relative, f"{flag} is not false"))
        expected_exports = expected_false_flags | {
            "PACKAGE_NAME",
            "PACKAGE_STATUS",
            "PACKAGE_PHASE",
        }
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
        if exported_symbols is None or set(exported_symbols) != expected_exports:
            findings.append(_finding(init_relative, "__all__ exposes non-inert symbol"))

    readme_path = _ROOT / "packages/zephyr-vlm/README.md"
    readme_relative = Path("packages/zephyr-vlm/README.md")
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
                findings.append(_finding(readme_relative, f"missing README marker {marker}"))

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
                findings.append(_finding(relative_path, f"forbidden material {marker}"))
    return findings


def _audit_runtime_skeleton_inertness() -> list[dict[str, str]]:
    runtime_path = Path("packages/zephyr-vlm/src/zephyr_vlm/runtime.py")
    if not (_ROOT / runtime_path).exists():
        return [_finding(runtime_path, "missing runtime skeleton file")]
    findings: list[dict[str, str]] = []
    tree = _parse_repo_file(runtime_path)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            findings.append(_finding(runtime_path, "runtime.py defines executable runtime symbol"))
        if isinstance(node, ast.Import):
            findings.append(_finding(runtime_path, "runtime.py has forbidden import"))
        if isinstance(node, ast.ImportFrom):
            if node.module == "__future__":
                continue
            if node.module != "typing" or [alias.name for alias in node.names] != ["Final"]:
                findings.append(_finding(runtime_path, "runtime.py has non-Final import"))
    return findings


def _import_names(tree: ast.Module) -> Iterable[str]:
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                yield alias.name
        elif isinstance(node, ast.ImportFrom):
            module_name = node.module or ""
            yield module_name
            if module_name == "pathlib":
                for alias in node.names:
                    yield f"pathlib.{alias.name}"


def _matches_forbidden_root(name: str, roots: set[str]) -> bool:
    return any(name == root or name.startswith(f"{root}.") for root in roots)


def _call_name(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        parent = _call_name(node.value)
        if parent is None:
            return node.attr
        return f"{parent}.{node.attr}"
    return None


def _call_matches_marker(call_name: str, marker: str) -> bool:
    lowered = call_name.lower()
    marker_lowered = marker.lower()
    return lowered == marker_lowered or lowered.endswith(f".{marker_lowered}")


def _is_license_typed_dict_class(node: ast.ClassDef) -> bool:
    return node.name.startswith("VlmLicense") and any(
        isinstance(base, ast.Name) and base.id == "TypedDict" for base in node.bases
    )


def _literal_string_values(node: ast.AST) -> set[str]:
    values: set[str] = set()
    for child in ast.walk(node):
        if isinstance(child, ast.Constant) and isinstance(child.value, str):
            values.add(child.value)
    return values


def _fixture_values() -> list[object]:
    return [
        valid_vlm_license_reference_ref_fixture_v1(),
        valid_vlm_license_reference_ref_ocr2_fixture_v1(),
        valid_vlm_license_obligation_ref_fixture_v1(),
        valid_vlm_license_risk_note_ref_fixture_v1(),
        valid_vlm_license_review_gate_fixture_v1(),
        valid_vlm_license_boundary_set_fixture_v1(),
    ]


def _contains_forbidden_fixture_data(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if key_text in _FORBIDDEN_FIXTURE_KEYS:
                return key_text
            if key_text == "license_approved" and item is not False:
                return "license_approved_not_false"
            if key_text == "commercial_use_approved" and item is not False:
                return "commercial_use_approved_not_false"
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


def _audit_import_purity() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for path in _CONTRACT_FIXTURE_MODULE_PATHS:
        tree = _parse_repo_file(path)
        for imported in _import_names(tree):
            if imported == "pathlib.Path" or _matches_forbidden_root(
                imported, _FORBIDDEN_IMPORT_ROOTS
            ):
                findings.append(_finding(path, f"forbidden import {imported}"))
    return findings


def _audit_runtime_markers() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for path in _CONTRACT_FIXTURE_MODULE_PATHS:
        tree = _parse_repo_file(path)
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            call_name = _call_name(node.func)
            if call_name is None:
                continue
            for marker in _FORBIDDEN_CALL_MARKERS:
                if _call_matches_marker(call_name, marker):
                    findings.append(_finding(path, f"forbidden executable marker {call_name}"))
    return findings


def _audit_typed_dict_material_fields() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    tree = _parse_repo_file(_CONTRACT_PATH)
    review_gate_fields: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.ClassDef) or not _is_license_typed_dict_class(node):
            continue
        for body_node in node.body:
            if not isinstance(body_node, ast.AnnAssign) or not isinstance(
                body_node.target, ast.Name
            ):
                continue
            field_name = body_node.target.id
            if node.name == "VlmLicenseReviewGateV1":
                review_gate_fields.add(field_name)
            if field_name in _MATERIAL_TYPED_DICT_FIELDS:
                findings.append(
                    _finding(_CONTRACT_PATH, f"{node.name} defines material field {field_name}")
                )
    expected_false_fields = {"license_approved", "commercial_use_approved"}
    missing_false_fields = expected_false_fields - review_gate_fields
    for field_name in sorted(missing_false_fields):
        findings.append(_finding(_CONTRACT_PATH, f"missing false-gated field {field_name}"))
    return findings


def _audit_guard_presence() -> list[dict[str, str]]:
    contract_text = _read_repo_text(_CONTRACT_PATH)
    findings = [
        _finding(_CONTRACT_PATH, f"missing guard marker {marker}")
        for marker in _REQUIRED_GUARD_MARKERS
        if marker not in contract_text
    ]
    tree = _parse_repo_file(_CONTRACT_PATH)
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            target_names = [target.id for target in node.targets if isinstance(target, ast.Name)]
            if "_DECISION_KINDS" in target_names:
                decision_values = _literal_string_values(node.value)
                if any("approved" in value.lower() for value in decision_values):
                    findings.append(_finding(_CONTRACT_PATH, "decision literal implies approval"))
    return findings


def _audit_fixture_safety() -> list[dict[str, str]]:
    fixture_text = _read_repo_text(_FIXTURE_PATH)
    findings: list[dict[str, str]] = []
    for marker in ("MIT", "Apache-2.0"):
        if marker not in fixture_text:
            findings.append(_finding(_FIXTURE_PATH, f"missing observed license id {marker}"))
    if '"license_approved": False' not in fixture_text:
        findings.append(_finding(_FIXTURE_PATH, "missing license_approved false fixture gate"))
    if '"commercial_use_approved": False' not in fixture_text:
        findings.append(
            _finding(_FIXTURE_PATH, "missing commercial_use_approved false fixture gate")
        )
    for value in _fixture_values():
        forbidden = _contains_forbidden_fixture_data(value)
        if forbidden is not None:
            findings.append(_finding(_FIXTURE_PATH, f"forbidden fixture material {forbidden}"))
    return findings


def _audit_policy_alignment() -> list[dict[str, str]]:
    doc_text = _read_repo_text(_LICENSE1_DOC_PATH)
    fixture_text = _read_repo_text(_FIXTURE_PATH)
    normalized_doc_text = " ".join(doc_text.split()).lower()
    combined_lowered = f"{doc_text}\n{fixture_text}".lower()
    findings = [
        _finding(_LICENSE1_DOC_PATH, f"missing policy marker {marker}")
        for marker in _POLICY_DOC_MARKERS
        if " ".join(marker.split()).lower() not in normalized_doc_text
    ]
    forbidden_policy_markers = (
        "legal approval granted",
        "commercial-use approval granted",
        "commercial use approved",
        "safety approval granted",
        "runtime ready",
        "runtime readiness granted",
    )
    for marker in forbidden_policy_markers:
        if marker in combined_lowered:
            findings.append(_finding(_LICENSE1_DOC_PATH, f"forbidden policy marker {marker}"))
    findings.extend(_audit_inert_zephyr_vlm_skeleton())
    if (_ROOT / "packages/zephyr-ocr").exists():
        findings.append(
            _finding(Path("packages/zephyr-ocr"), "forbidden deferred runtime package exists")
        )
    return findings


def _audit_existing_contract_test_coverage() -> list[dict[str, str]]:
    test_text = _read_repo_text(_CONTRACT_TEST_PATH)
    return [
        _finding(_CONTRACT_TEST_PATH, f"missing regression coverage marker {marker}")
        for marker in _REQUIRED_TEST_COVERAGE_MARKERS
        if marker not in test_text
    ]


def _audit_vlm_license_boundary() -> dict[str, list[dict[str, str]]]:
    return {
        "import_purity_findings": _audit_import_purity(),
        "license_runtime_marker_findings": _audit_runtime_markers(),
        "public_typed_dict_material_field_findings": _audit_typed_dict_material_fields(),
        "guard_presence_findings": _audit_guard_presence(),
        "fixture_safety_findings": _audit_fixture_safety(),
        "policy_alignment_findings": _audit_policy_alignment(),
        "existing_contract_test_coverage_findings": _audit_existing_contract_test_coverage(),
    }


def _assert_no_findings(categories: Iterable[str]) -> None:
    audit = _audit_vlm_license_boundary()
    selected = {category: audit[category] for category in categories if audit[category]}
    assert selected == {}


def test_vlm_license_boundary_audit_has_no_p1_p2_findings() -> None:
    _assert_no_findings(_FINDING_CATEGORIES)


def test_vlm_license_contract_import_purity() -> None:
    _assert_no_findings(("import_purity_findings", "license_runtime_marker_findings"))


def test_vlm_license_typed_dicts_do_not_define_runtime_or_legal_material_fields() -> None:
    _assert_no_findings(("public_typed_dict_material_field_findings",))


def test_vlm_license_contract_has_required_boundary_guards() -> None:
    _assert_no_findings(("guard_presence_findings",))


def test_vlm_license_fixtures_are_review_refs_only() -> None:
    _assert_no_findings(("fixture_safety_findings",))


def test_vlm_license_policy_alignment_keeps_refs_separate_from_approval_and_runtime() -> None:
    _assert_no_findings(("policy_alignment_findings",))


def test_vlm_license_existing_tests_cover_boundary_regressions() -> None:
    _assert_no_findings(("existing_contract_test_coverage_findings",))


def test_vlm_license_boundary_audit_scans_required_files() -> None:
    missing = [path.as_posix() for path in _SCANNED_PATHS if not (_ROOT / path).is_file()]
    assert missing == []
