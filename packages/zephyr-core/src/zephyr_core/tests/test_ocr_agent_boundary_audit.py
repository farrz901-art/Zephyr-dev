from __future__ import annotations

import ast
import io
import tokenize
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.ocr_agent_contracts import (
    validate_ocr_agent_ref_v1,
    validate_ocr_artifact_ref_v1,
    validate_ocr_boundary_set_v1,
    validate_ocr_capability_ref_v1,
    validate_ocr_execution_policy_ref_v1,
    validate_ocr_provider_gate_v1,
    validate_ocr_runtime_profile_ref_v1,
)
from zephyr_core.contracts.v2.ocr_agent_fixtures import (
    valid_ocr_agent_ref_fixture_v1,
    valid_ocr_artifact_ref_fixture_v1,
    valid_ocr_boundary_set_fixture_v1,
    valid_ocr_capability_ref_fixture_v1,
    valid_ocr_execution_policy_ref_fixture_v1,
    valid_ocr_provider_gate_fixture_v1,
    valid_ocr_remote_runtime_profile_ref_fixture_v1,
    valid_ocr_runtime_profile_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_CONTRACT_PATH = Path("packages/zephyr-core/src/zephyr_core/contracts/v2/ocr_agent_contracts.py")
_FIXTURE_PATH = Path("packages/zephyr-core/src/zephyr_core/contracts/v2/ocr_agent_fixtures.py")
_CONTRACT_TEST_PATH = Path("packages/zephyr-core/src/zephyr_core/tests/test_ocr_agent_contracts.py")
_FIXTURE_TEST_PATH = Path("packages/zephyr-core/src/zephyr_core/tests/test_ocr_agent_fixtures.py")
_OCR1_DOC_PATH = Path("docs/p6k/P6K_OCR1_OCR_AGENT_LAYOUT_BOUNDARY.md")
_ZEPHYR_OCR_PACKAGE_PATH = Path("packages/zephyr-ocr")

_SCANNED_REQUIRED_FILES = {
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    _OCR1_DOC_PATH,
}
_CONTRACT_AND_FIXTURE_FILES = {_CONTRACT_PATH, _FIXTURE_PATH}

_FORBIDDEN_IMPORTS = {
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
    "paddleocr",
    "subprocess",
    "multiprocessing",
    "threading",
    "pathlib.Path",
}

_EXECUTABLE_RUNTIME_MARKERS = {
    "download_model",
    "load_model",
    "run_ocr",
    "layout_runtime",
    "ocr_client",
    "provider_client",
    "call_provider",
    "live_provider_call",
    "extract_text",
    "parse_image",
    "parse_pdf",
    "run_layout",
    "paddleocr",
    "paddle.",
    "torch.",
    "transformers.pipeline",
    "requests.",
    "httpx.",
    "endpoint_url",
    "download_url",
    "local_path",
    "weights_path",
    "image_bytes",
    "pdf_bytes",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
    "resolved_secret",
    "resolved_credential",
}
_UNSAFE_IDENTIFIER_MARKERS = {
    "download_model",
    "load_model",
    "run_ocr",
    "ocr_runtime",
    "layout_runtime",
    "ocr_client",
    "provider_client",
    "call_provider",
    "live_provider_call",
    "extract_text",
    "parse_image",
    "parse_pdf",
    "run_layout",
    "paddleocr",
}

_FORBIDDEN_TYPED_DICT_FIELDS = {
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
    "image_bytes",
    "pdf_bytes",
    "provider_response",
    "backend_response",
    "model_output",
    "inference_result",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
    "page_image_bytes",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "vlm_result",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "resolved_credential",
    "resolved_secret",
}

_OCR_TYPED_DICTS = {
    "OcrAgentRefV1",
    "OcrRuntimeProfileRefV1",
    "OcrCapabilityRefV1",
    "OcrProviderGateV1",
    "OcrExecutionPolicyRefV1",
    "OcrArtifactRefV1",
    "OcrBoundarySetV1",
}

_FORBIDDEN_FIXTURE_KEYS = _FORBIDDEN_TYPED_DICT_FIELDS | {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "model_weights",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "provider_payload",
    "runtime_payload",
    "ocr_payload",
    "layout_payload",
    "weights",
    "endpoint",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
    "endpoint_url",
    "download_url",
    "weights_path",
    "local_path",
    "api_key=",
    "access_token=",
    "password=",
    "secret=",
    "bearer ",
    "authorization:",
    "openai",
    "anthropic",
    "bedrock",
    "vertex",
    "google.cloud",
    "deepseek-ai/",
    "deepseek/deepseek",
    "deepseek-ocr-",
    "paddleocr",
    "provider_response",
    "backend_response",
    "ocr_output",
    "layout_output",
    "model_output",
    "embedding",
    "vector_db",
    "vlm_result",
    "gpu_runtime",
    "image_bytes",
    "pdf_bytes",
)


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _finding(path: Path, detail: str) -> dict[str, str]:
    return {"path": path.as_posix(), "detail": detail}


def _source_without_comments_and_strings(source: str) -> str:
    output: list[str] = []
    reader = io.StringIO(source).readline
    for token in tokenize.generate_tokens(reader):
        if token.type in {tokenize.STRING, tokenize.COMMENT}:
            output.append(" ")
            continue
        output.append(token.string)
    return "".join(output)


def _imported_names(tree: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            names.add(module)
            for alias in node.names:
                names.add(f"{module}.{alias.name}" if module else alias.name)
    return names


def _matches_forbidden_import(import_name: str) -> str | None:
    for forbidden in _FORBIDDEN_IMPORTS:
        if import_name == forbidden or import_name.startswith(f"{forbidden}."):
            return forbidden
    return None


def _is_typed_dict_class(node: ast.ClassDef) -> bool:
    if node.name not in _OCR_TYPED_DICTS:
        return False
    for base in node.bases:
        if isinstance(base, ast.Name) and base.id == "TypedDict":
            return True
        if isinstance(base, ast.Attribute) and base.attr == "TypedDict":
            return True
    return False


def _typed_dict_fields(tree: ast.AST) -> dict[str, set[str]]:
    fields: dict[str, set[str]] = {}
    for node in ast.walk(tree):
        if not isinstance(node, ast.ClassDef) or not _is_typed_dict_class(node):
            continue
        class_fields: set[str] = set()
        for item in node.body:
            if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name):
                class_fields.add(item.target.id)
        fields[node.name] = class_fields
    return fields


def _identifier_names(tree: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Attribute):
            names.add(node.attr)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
    return names


def _iter_fixture_values() -> list[tuple[str, object]]:
    return [
        ("valid_ocr_agent_ref_fixture_v1", valid_ocr_agent_ref_fixture_v1()),
        ("valid_ocr_runtime_profile_ref_fixture_v1", valid_ocr_runtime_profile_ref_fixture_v1()),
        (
            "valid_ocr_remote_runtime_profile_ref_fixture_v1",
            valid_ocr_remote_runtime_profile_ref_fixture_v1(),
        ),
        ("valid_ocr_capability_ref_fixture_v1", valid_ocr_capability_ref_fixture_v1()),
        ("valid_ocr_provider_gate_fixture_v1", valid_ocr_provider_gate_fixture_v1()),
        (
            "valid_ocr_execution_policy_ref_fixture_v1",
            valid_ocr_execution_policy_ref_fixture_v1(),
        ),
        ("valid_ocr_artifact_ref_fixture_v1", valid_ocr_artifact_ref_fixture_v1()),
        ("valid_ocr_boundary_set_fixture_v1", valid_ocr_boundary_set_fixture_v1()),
    ]


def _find_forbidden_fixture_value(value: object, *, path: str = "$") -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if key_text in _FORBIDDEN_FIXTURE_KEYS:
                return f"{path}.{key_text}"
            nested = _find_forbidden_fixture_value(item, path=f"{path}.{key_text}")
            if nested is not None:
                return nested
        return None
    if isinstance(value, list):
        for index, item in enumerate(cast("list[object]", value)):
            nested = _find_forbidden_fixture_value(item, path=f"{path}[{index}]")
            if nested is not None:
                return nested
        return None
    if isinstance(value, str):
        lowered = value.lower()
        for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS:
            if marker in lowered:
                return f"{path} contains {marker}"
    return None


def _audit_ocr_agent_boundary() -> dict[str, list[dict[str, str]]]:
    findings: dict[str, list[dict[str, str]]] = {
        "import_purity_findings": [],
        "ocr_runtime_marker_findings": [],
        "public_typed_dict_material_field_findings": [],
        "guard_presence_findings": [],
        "fixture_safety_findings": [],
        "policy_alignment_findings": [],
        "existing_contract_test_coverage_findings": [],
        "scanned_file_findings": [],
    }

    for path in _SCANNED_REQUIRED_FILES:
        if not path.exists():
            findings["scanned_file_findings"].append(
                _finding(path, "required audit target missing")
            )

    for path in _CONTRACT_AND_FIXTURE_FILES:
        source = _read(path)
        tree = ast.parse(source)
        for import_name in sorted(_imported_names(tree)):
            forbidden = _matches_forbidden_import(import_name)
            if forbidden is not None:
                findings["import_purity_findings"].append(
                    _finding(path, f"forbidden import: {forbidden}")
                )

        executable_source = _source_without_comments_and_strings(source)
        for marker in sorted(_EXECUTABLE_RUNTIME_MARKERS):
            if marker in executable_source:
                findings["ocr_runtime_marker_findings"].append(
                    _finding(path, f"runtime marker in executable code: {marker}")
                )
        identifiers = _identifier_names(tree)
        for marker in sorted(_UNSAFE_IDENTIFIER_MARKERS):
            if marker in identifiers:
                findings["ocr_runtime_marker_findings"].append(
                    _finding(path, f"unsafe runtime identifier: {marker}")
                )

    contract_source = _read(_CONTRACT_PATH)
    contract_tree = ast.parse(contract_source)
    for class_name, fields in sorted(_typed_dict_fields(contract_tree).items()):
        forbidden_fields = sorted(fields & _FORBIDDEN_TYPED_DICT_FIELDS)
        for field in forbidden_fields:
            findings["public_typed_dict_material_field_findings"].append(
                _finding(_CONTRACT_PATH, f"{class_name} defines forbidden field {field}")
            )

    required_contract_tokens = {
        "secret-like guard": "_SECRET_KEY_MARKERS",
        "runtime/material guard": "_RUNTIME_MATERIAL_KEYS",
        "Machine Evidence guard": "_MACHINE_EVIDENCE_KEYS",
        "unknown raw material guard": "_UNKNOWN_RAW_MATERIAL_KEYS",
        "network default false validation": "network_allowed_by_default",
        "live call default false validation": "live_calls_allowed_by_default",
        "remote default false validation": "default_remote_allowed",
        "false validator": "_validate_bool_false",
        "remote_api profile gate validation": "remote_api runtime profile requires",
        "boundary set remote_api gate validation": (
            "remote_api runtime profile requires at least one provider gate"
        ),
    }
    for detail, token in required_contract_tokens.items():
        if token not in contract_source:
            findings["guard_presence_findings"].append(_finding(_CONTRACT_PATH, detail))

    for fixture_name, fixture_value in _iter_fixture_values():
        forbidden_value = _find_forbidden_fixture_value(fixture_value)
        if forbidden_value is not None:
            findings["fixture_safety_findings"].append(
                _finding(_FIXTURE_PATH, f"{fixture_name}: {forbidden_value}")
            )

    agent = valid_ocr_agent_ref_fixture_v1()
    local_profile = valid_ocr_runtime_profile_ref_fixture_v1()
    remote_profile = valid_ocr_remote_runtime_profile_ref_fixture_v1()
    gate = valid_ocr_provider_gate_fixture_v1()
    policy = valid_ocr_execution_policy_ref_fixture_v1()
    validate_ocr_agent_ref_v1(agent)
    validate_ocr_runtime_profile_ref_v1(local_profile)
    validate_ocr_runtime_profile_ref_v1(remote_profile)
    validate_ocr_capability_ref_v1(valid_ocr_capability_ref_fixture_v1())
    validate_ocr_provider_gate_v1(gate)
    validate_ocr_execution_policy_ref_v1(policy)
    validate_ocr_artifact_ref_v1(valid_ocr_artifact_ref_fixture_v1())
    validate_ocr_boundary_set_v1(valid_ocr_boundary_set_fixture_v1())
    if agent["agent_kind"] not in {"mock", "local", "self_hosted", "local_pipeline"}:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "default OCR agent fixture is not local/self-hosted/mock")
        )
    if local_profile["runtime_profile"] != "local_cpu":
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "default OCR runtime profile is not local_cpu")
        )
    if remote_profile["network_allowed_by_default"] is not False:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "remote OCR profile allows network by default")
        )
    if remote_profile["requires_provider_gate"] is not True:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "remote OCR profile does not require provider gate")
        )
    if gate["live_calls_allowed_by_default"] is not False:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "OCR provider gate allows calls by default")
        )
    if policy["default_remote_allowed"] is not False:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "OCR execution policy allows remote by default")
        )
    if _ZEPHYR_OCR_PACKAGE_PATH.exists():
        findings["policy_alignment_findings"].append(
            _finding(_ZEPHYR_OCR_PACKAGE_PATH, "packages/zephyr-ocr exists before runtime phase")
        )

    policy_text = f"{contract_source}\n{_read(_FIXTURE_PATH)}\n{_read(_OCR1_DOC_PATH)}"
    policy_required = {
        "OCR agent line literal": '"ocr_agent"',
        "OCR pipeline line literal": '"ocr_pipeline"',
        "layout analysis literal": '"layout_analysis"',
        "local GPU profile literal": '"local_gpu"',
        "worker GPU profile literal": '"linux_worker_gpu"',
        "container GPU profile literal": '"container_gpu"',
        "remote_api profile literal": '"remote_api"',
        "no package doc": "no packages/zephyr-ocr",
        "no runtime doc": "OCR1 creates no runtime package and no OCR runtime",
        "PaddleOCR route doc": "PaddleOCR belongs to OCR/Layout/OCR-agent path, not VLM",
        "DeepSeek separation doc": (
            "DeepSeek-OCR family belongs to LocalDocumentVLM/VLMProvider planning, not OCRAgent"
        ),
        "future package deferred doc": (
            "Future packages/zephyr-ocr may be introduced in a later OCR runtime/worker phase"
        ),
    }
    for detail, token in policy_required.items():
        if token not in policy_text:
            findings["policy_alignment_findings"].append(_finding(_OCR1_DOC_PATH, detail))
    lowered_policy_text = policy_text.lower()
    for exact_model_marker in ("deepseek-ai/", "deepseek/deepseek", "deepseek-ocr-"):
        if exact_model_marker in lowered_policy_text:
            findings["policy_alignment_findings"].append(
                _finding(
                    _OCR1_DOC_PATH, f"exact DeepSeek model marker present: {exact_model_marker}"
                )
            )

    contract_test_source = _read(_CONTRACT_TEST_PATH)
    required_contract_test_tokens = {
        "remote_api requires provider gate": (
            "test_remote_api_runtime_profile_requires_provider_gate"
        ),
        "network_allowed_by_default false": "network_allowed_by_default",
        "live_calls_allowed_by_default false": "live_calls_allowed_by_default",
        "default_remote_allowed false": "default_remote_allowed",
        "artifact material field rejection": "test_ocr_artifact_ref_rejects_material_fields",
        "metadata secret rejection": "test_ocr_agent_metadata_rejects_secret_like_material",
        "provider/backend/model output rejection": (
            "test_metadata_rejects_provider_backend_and_model_outputs"
        ),
        "OCR/Layout output rejection": "test_metadata_rejects_ocr_output_and_layout_payloads",
        "embedding/vector rejection": "test_metadata_rejects_embedding_vector_material",
        "VLM result rejection": "test_metadata_rejects_vlm_result",
        "Machine Evidence rejection": "test_metadata_rejects_machine_evidence",
        "raw top-level field rejection": "test_top_level_raw_material_fields_are_rejected",
        "sha256 validation": "test_sha256_rejects_uppercase_non_hex_and_wrong_length",
        "size_bytes validation": "test_size_bytes_rejects_negative_and_bool",
        "duplicate refs": "duplicate_runtime_profile_ref",
        "agent mismatch": "capability_agent_mismatch",
        "missing runtime profile ref": "missing_capability_runtime_profile_ref",
        "remote_api without gate": "remote_api_profile_without_gate",
        "canonical deterministic": "test_canonical_json_and_sha256_helpers_are_deterministic",
    }
    for detail, token in required_contract_test_tokens.items():
        if token not in contract_test_source:
            findings["existing_contract_test_coverage_findings"].append(
                _finding(_CONTRACT_TEST_PATH, detail)
            )

    return findings


def _assert_no_findings(category: str) -> None:
    findings = _audit_ocr_agent_boundary()[category]
    assert findings == [], f"{category}: {findings}"


def test_ocr_agent_boundary_audit_has_no_p1_p2_findings() -> None:
    findings = _audit_ocr_agent_boundary()
    p1_p2_findings = {
        category: items
        for category, items in findings.items()
        if category != "scanned_file_findings" and items
    }

    assert findings["scanned_file_findings"] == []
    assert p1_p2_findings == {}


def test_ocr_agent_contract_import_purity() -> None:
    _assert_no_findings("import_purity_findings")


def test_ocr_agent_typed_dicts_do_not_define_runtime_material_fields() -> None:
    _assert_no_findings("public_typed_dict_material_field_findings")


def test_ocr_agent_contract_has_required_boundary_guards() -> None:
    _assert_no_findings("guard_presence_findings")


def test_ocr_agent_fixtures_are_runtime_payload_free() -> None:
    _assert_no_findings("fixture_safety_findings")


def test_ocr_agent_policy_alignment_keeps_ocr_layout_separate_from_vlm() -> None:
    _assert_no_findings("policy_alignment_findings")


def test_ocr_agent_existing_tests_cover_boundary_regressions() -> None:
    _assert_no_findings("existing_contract_test_coverage_findings")


def test_ocr_agent_boundary_audit_scans_required_files() -> None:
    findings = _audit_ocr_agent_boundary()

    assert findings["scanned_file_findings"] == []
    assert {
        _CONTRACT_PATH,
        _FIXTURE_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _OCR1_DOC_PATH,
    } == _SCANNED_REQUIRED_FILES
