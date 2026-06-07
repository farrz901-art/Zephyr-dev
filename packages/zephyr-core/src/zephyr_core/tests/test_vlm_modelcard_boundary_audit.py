from __future__ import annotations

import ast
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_modelcard_fixtures import (
    valid_vlm_model_capability_claim_ref_fixture_v1,
    valid_vlm_model_card_artifact_ref_fixture_v1,
    valid_vlm_model_card_boundary_set_fixture_v1,
    valid_vlm_model_card_ref_fixture_v1,
    valid_vlm_model_card_risk_note_ref_fixture_v1,
    valid_vlm_model_identity_verification_fixture_v1,
    valid_vlm_model_repository_ref_fixture_v1,
    valid_vlm_model_repository_ref_ocr2_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_ROOT = Path(__file__).resolve().parents[5]

_CONTRACT_PATH = Path(
    "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_modelcard_contracts.py"
)
_FIXTURE_PATH = Path("packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_modelcard_fixtures.py")
_CONTRACT_TEST_PATH = Path(
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_modelcard_contracts.py"
)
_FIXTURE_TEST_PATH = Path(
    "packages/zephyr-core/src/zephyr_core/tests/test_vlm_modelcard_fixtures.py"
)
_MODELCARD1_DOC_PATH = Path("docs/p6k/P6K_VLM_MODELCARD1_IDENTITY_VERIFICATION_GATE.md")

_SCANNED_PATHS = (
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    _MODELCARD1_DOC_PATH,
)
_CONTRACT_FIXTURE_MODULE_PATHS = (_CONTRACT_PATH, _FIXTURE_PATH)

_FINDING_CATEGORIES = (
    "import_purity_findings",
    "modelcard_runtime_marker_findings",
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
    "fetch_model_card",
    "fetch_repo",
    "clone_repo",
    "git_clone",
    "download_model",
    "download_weights",
    "load_model",
    "run_vlm",
    "vlm_runtime",
    "provider_client",
    "model_client",
    "github_api",
    "huggingface_api",
    "call_provider",
    "live_provider_call",
    "infer",
    "inference_call",
    "deepseek",
    "deepseek_ocr",
    "deepseek-ocr",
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
    "model_card_markdown",
    "readme_text",
    "github_api_response",
    "huggingface_api_response",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
    "prompt_payload",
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
    "download_url",
    "clone_url",
    "weights_path",
    "local_path",
    "provider_response",
    "github_api_response",
    "huggingface_api_response",
    "model_card_markdown",
    "readme_text",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "model_config_payload",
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

_IDENTITY_REF_MARKERS = (
    "deepseek-ai/DeepSeek-OCR",
    "deepseek-ai/DeepSeek-OCR-2",
    "arxiv_2510_18234",
    "arxiv_2601_20552",
)

_POLICY_DOC_MARKERS = (
    "identity references only, not runtime integration",
    "no packages/zephyr-vlm",
    "no packages/zephyr-ocr",
    "no model download",
    "no DeepSeek dependency",
    "no clone/download/API response",
    "no model card markdown / README body",
    "Future packages/zephyr-vlm remains deferred",
    "License and safety review remain future policy/review tasks",
)

_FORBIDDEN_POLICY_CONCLUSIONS = (
    "license_approved",
    "license approval",
    "license conclusion",
    "safety_approved",
    "safety approval",
    "safety conclusion",
    "runtime_ready",
    "runtime readiness",
)

_REQUIRED_GUARD_MARKERS = (
    "_SECRET_KEY_MARKERS",
    "_SECRET_VALUE_MARKERS",
    "_RUNTIME_MATERIAL_KEYS",
    "_MACHINE_EVIDENCE_KEYS",
    "_UNKNOWN_RAW_MATERIAL_KEYS",
    "_REPO_IDENTITY_PATTERN",
    "_validate_repo_identity",
    "_reject_raw_material_keys",
    "canonical_repo_ref",
    "must not be a URL",
)

_REQUIRED_TEST_COVERAGE_MARKERS = (
    "test_valid_vlm_modelcard_fixtures_validate",
    "test_repository_ref_allows_deepseek_ocr_repo_identity",
    "test_repository_ref_allows_deepseek_ocr_2_repo_identity",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "weights_path",
    "model_card_markdown",
    "readme_text",
    "model_config_payload",
    "model_weights",
    "model_binary",
    "tokenizer_bytes",
    "api_key",
    "access_token",
    "provider_response",
    "backend_response",
    "github_api_response",
    "huggingface_api_response",
    "vlm_output",
    "document_understanding_payload",
    "ocr_output",
    "layout_result",
    "embeddings",
    "vectors",
    "vector_db_call",
    "run_manifest",
    "payload",
    "test_sha256_rejects_uppercase_non_hex_and_wrong_length",
    "test_size_bytes_rejects_negative_and_bool",
    "test_identity_verification_rejects_empty_repositories",
    "test_identity_verification_rejects_empty_capability_claims",
    "test_identity_verification_rejects_duplicate_repository_ref",
    "test_identity_verification_rejects_duplicate_claim_ref",
    "test_identity_verification_rejects_claim_model_card_ref_mismatch",
    "test_identity_verification_rejects_artifact_repository_ref_missing",
    "test_boundary_set_rejects_empty_identity_verifications",
    "test_boundary_set_rejects_duplicate_verification_ref",
    "test_canonical_json_and_sha256_helpers_are_deterministic",
)


def _read_repo_text(path: Path) -> str:
    return (_ROOT / path).read_text(encoding="utf-8")


def _parse_repo_file(path: Path) -> ast.Module:
    return ast.parse(_read_repo_text(path), filename=path.as_posix())


def _finding(path: Path, detail: str) -> dict[str, str]:
    return {"path": path.as_posix(), "detail": detail}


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


def _is_typed_dict_class(node: ast.ClassDef) -> bool:
    return node.name.startswith("VlmModel") and any(
        isinstance(base, ast.Name) and base.id == "TypedDict" for base in node.bases
    )


def _fixture_values() -> list[object]:
    return [
        valid_vlm_model_repository_ref_fixture_v1(),
        valid_vlm_model_repository_ref_ocr2_fixture_v1(),
        valid_vlm_model_card_ref_fixture_v1(),
        valid_vlm_model_capability_claim_ref_fixture_v1(),
        valid_vlm_model_card_risk_note_ref_fixture_v1(),
        valid_vlm_model_card_artifact_ref_fixture_v1(),
        valid_vlm_model_identity_verification_fixture_v1(),
        valid_vlm_model_card_boundary_set_fixture_v1(),
    ]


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
    for node in ast.walk(tree):
        if not isinstance(node, ast.ClassDef) or not _is_typed_dict_class(node):
            continue
        for body_node in node.body:
            if not isinstance(body_node, ast.AnnAssign):
                continue
            if not isinstance(body_node.target, ast.Name):
                continue
            field_name = body_node.target.id
            if field_name in _MATERIAL_TYPED_DICT_FIELDS:
                findings.append(
                    _finding(_CONTRACT_PATH, f"{node.name} defines material field {field_name}")
                )
    return findings


def _audit_guard_presence() -> list[dict[str, str]]:
    contract_text = _read_repo_text(_CONTRACT_PATH)
    return [
        _finding(_CONTRACT_PATH, f"missing guard marker {marker}")
        for marker in _REQUIRED_GUARD_MARKERS
        if marker not in contract_text
    ]


def _audit_fixture_safety() -> list[dict[str, str]]:
    fixture_text = _read_repo_text(_FIXTURE_PATH)
    findings = [
        _finding(_FIXTURE_PATH, f"missing identity ref {marker}")
        for marker in _IDENTITY_REF_MARKERS
        if marker not in fixture_text
    ]
    for value in _fixture_values():
        forbidden = _contains_forbidden_fixture_data(value)
        if forbidden is not None:
            findings.append(_finding(_FIXTURE_PATH, f"forbidden fixture material {forbidden}"))
    return findings


def _audit_policy_alignment() -> list[dict[str, str]]:
    doc_text = _read_repo_text(_MODELCARD1_DOC_PATH)
    fixture_text = _read_repo_text(_FIXTURE_PATH)
    normalized_doc_text = " ".join(doc_text.split()).lower()
    combined_lowered = f"{doc_text}\n{fixture_text}".lower()
    findings = [
        _finding(_MODELCARD1_DOC_PATH, f"missing policy marker {marker}")
        for marker in _POLICY_DOC_MARKERS
        if " ".join(marker.split()).lower() not in normalized_doc_text
    ]
    for marker in _FORBIDDEN_POLICY_CONCLUSIONS:
        if marker in combined_lowered:
            findings.append(_finding(_MODELCARD1_DOC_PATH, f"forbidden conclusion marker {marker}"))
    for package_path in (Path("packages/zephyr-vlm"), Path("packages/zephyr-ocr")):
        if (_ROOT / package_path).exists():
            findings.append(_finding(package_path, "forbidden deferred runtime package exists"))
    return findings


def _audit_existing_contract_test_coverage() -> list[dict[str, str]]:
    test_text = _read_repo_text(_CONTRACT_TEST_PATH)
    return [
        _finding(_CONTRACT_TEST_PATH, f"missing regression coverage marker {marker}")
        for marker in _REQUIRED_TEST_COVERAGE_MARKERS
        if marker not in test_text
    ]


def _audit_vlm_modelcard_boundary() -> dict[str, list[dict[str, str]]]:
    return {
        "import_purity_findings": _audit_import_purity(),
        "modelcard_runtime_marker_findings": _audit_runtime_markers(),
        "public_typed_dict_material_field_findings": _audit_typed_dict_material_fields(),
        "guard_presence_findings": _audit_guard_presence(),
        "fixture_safety_findings": _audit_fixture_safety(),
        "policy_alignment_findings": _audit_policy_alignment(),
        "existing_contract_test_coverage_findings": _audit_existing_contract_test_coverage(),
    }


def _assert_no_findings(categories: Iterable[str]) -> None:
    audit = _audit_vlm_modelcard_boundary()
    selected = {category: audit[category] for category in categories if audit[category]}
    assert selected == {}


def test_vlm_modelcard_boundary_audit_has_no_p1_p2_findings() -> None:
    _assert_no_findings(_FINDING_CATEGORIES)


def test_vlm_modelcard_contract_import_purity() -> None:
    _assert_no_findings(("import_purity_findings", "modelcard_runtime_marker_findings"))


def test_vlm_modelcard_typed_dicts_do_not_define_runtime_material_fields() -> None:
    _assert_no_findings(("public_typed_dict_material_field_findings",))


def test_vlm_modelcard_contract_has_required_boundary_guards() -> None:
    _assert_no_findings(("guard_presence_findings",))


def test_vlm_modelcard_fixtures_are_identity_refs_only() -> None:
    _assert_no_findings(("fixture_safety_findings",))


def test_vlm_modelcard_policy_alignment_keeps_identity_separate_from_license_safety_runtime() -> (
    None
):
    _assert_no_findings(("policy_alignment_findings",))


def test_vlm_modelcard_existing_tests_cover_boundary_regressions() -> None:
    _assert_no_findings(("existing_contract_test_coverage_findings",))


def test_vlm_modelcard_boundary_audit_scans_required_files() -> None:
    missing = [path.as_posix() for path in _SCANNED_PATHS if not (_ROOT / path).is_file()]
    assert missing == []
