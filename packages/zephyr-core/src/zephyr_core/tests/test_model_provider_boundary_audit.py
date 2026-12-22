from __future__ import annotations

import ast
import io
import tokenize
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest

from zephyr_core.contracts.v2.model_provider_contracts import (
    validate_model_artifact_ref_v1,
    validate_model_capability_ref_v1,
    validate_model_invocation_policy_ref_v1,
    validate_model_live_provider_gate_v1,
    validate_model_provider_boundary_set_v1,
    validate_model_provider_ref_v1,
    validate_model_runtime_profile_ref_v1,
)
from zephyr_core.contracts.v2.model_provider_fixtures import (
    valid_model_artifact_ref_fixture_v1,
    valid_model_capability_ref_fixture_v1,
    valid_model_invocation_policy_ref_fixture_v1,
    valid_model_live_provider_gate_fixture_v1,
    valid_model_provider_boundary_set_fixture_v1,
    valid_model_provider_ref_fixture_v1,
    valid_model_remote_runtime_profile_ref_fixture_v1,
    valid_model_runtime_profile_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_CONTRACT_PATH = Path(
    "packages/zephyr-core/src/zephyr_core/contracts/v2/model_provider_contracts.py"
)
_FIXTURE_PATH = Path("packages/zephyr-core/src/zephyr_core/contracts/v2/model_provider_fixtures.py")
_CONTRACT_TEST_PATH = Path(
    "packages/zephyr-core/src/zephyr_core/tests/test_model_provider_contracts.py"
)
_FIXTURE_TEST_PATH = Path(
    "packages/zephyr-core/src/zephyr_core/tests/test_model_provider_fixtures.py"
)
_LEGACY_QA1_TOOL_PATH = Path("tools/p6k_qa1_repository_architecture_debt_audit.py")
_LEGACY_QA1_FIX0_TEST_PATH = Path(
    "packages/zephyr-ingest/src/zephyr_ingest/tests/"
    "test_p6k_model1_fix0_legacy_qa1_model_contract_audit.py"
)
_MODEL1_DOC_PATH = Path("docs/p6k/P6K_MODEL1_PROVIDER_RUNTIME_PROFILE_GATE_BOUNDARY.md")

_SCANNED_REQUIRED_FILES = {
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    _LEGACY_QA1_TOOL_PATH,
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
    "subprocess",
    "multiprocessing",
    "threading",
    "pathlib.Path",
}

_EXECUTABLE_RUNTIME_MARKERS = {
    "download_model",
    "load_model",
    "run_model",
    "infer",
    "inference_call",
    "provider_client",
    "model_client",
    "call_provider",
    "live_provider_call",
    "embedder",
    "generate_embedding",
    "vector_db",
    "upsert_vector",
    "write_vector",
    "ocr_runtime",
    "vlm_runtime",
    "gpu_runtime",
    "cuda_runtime",
    "torch.",
    "paddle.",
    "transformers.pipeline",
    "requests.",
    "httpx.",
    "endpoint_url",
    "download_url",
    "local_path",
    "weights_path",
    "resolved_secret",
    "resolved_credential",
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
    "tokenizer_bytes",
    "model_config_payload",
    "prompt_payload",
    "provider_response",
    "backend_response",
    "model_output",
    "inference_result",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "ocr_result",
    "layout_result",
    "vlm_result",
    "gpu_runtime",
    "cuda_runtime",
    "torch_module",
    "paddle_runtime",
    "transformers_pipeline",
    "resolved_credential",
    "resolved_secret",
}

_MODEL_TYPED_DICTS = {
    "ModelProviderRefV1",
    "ModelRuntimeProfileRefV1",
    "ModelCapabilityRefV1",
    "ModelLiveProviderGateV1",
    "ModelInvocationPolicyRefV1",
    "ModelArtifactRefV1",
    "ModelProviderBoundarySetV1",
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
    "weights",
    "tokenizer",
    "endpoint",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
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
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
    "ocr_result",
    "vlm_result",
)


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _finding(path: Path, detail: str) -> dict[str, str]:
    return {"path": path.as_posix(), "detail": detail}


def _source_without_comments_and_strings(source: str) -> str:
    output: list[str] = []
    reader = io.StringIO(source).readline
    for token in tokenize.generate_tokens(reader):
        token_type = token.type
        token_text = token.string
        if token_type in {tokenize.STRING, tokenize.COMMENT}:
            output.append(" ")
            continue
        output.append(token_text)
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
    if import_name == "pathlib.Path":
        return "pathlib.Path"
    return None


def _is_typed_dict_class(node: ast.ClassDef) -> bool:
    if node.name not in _MODEL_TYPED_DICTS:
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


def _iter_fixture_values() -> list[tuple[str, object]]:
    return [
        ("valid_model_provider_ref_fixture_v1", valid_model_provider_ref_fixture_v1()),
        (
            "valid_model_runtime_profile_ref_fixture_v1",
            valid_model_runtime_profile_ref_fixture_v1(),
        ),
        (
            "valid_model_remote_runtime_profile_ref_fixture_v1",
            valid_model_remote_runtime_profile_ref_fixture_v1(),
        ),
        ("valid_model_capability_ref_fixture_v1", valid_model_capability_ref_fixture_v1()),
        (
            "valid_model_live_provider_gate_fixture_v1",
            valid_model_live_provider_gate_fixture_v1(),
        ),
        (
            "valid_model_invocation_policy_ref_fixture_v1",
            valid_model_invocation_policy_ref_fixture_v1(),
        ),
        ("valid_model_artifact_ref_fixture_v1", valid_model_artifact_ref_fixture_v1()),
        (
            "valid_model_provider_boundary_set_fixture_v1",
            valid_model_provider_boundary_set_fixture_v1(),
        ),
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


def _audit_model_provider_boundary() -> dict[str, list[dict[str, str]]]:
    findings: dict[str, list[dict[str, str]]] = {
        "import_purity_findings": [],
        "model_runtime_marker_findings": [],
        "public_typed_dict_material_field_findings": [],
        "guard_presence_findings": [],
        "fixture_safety_findings": [],
        "policy_alignment_findings": [],
        "existing_contract_test_coverage_findings": [],
        "legacy_qa1_precision_findings": [],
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
                findings["model_runtime_marker_findings"].append(
                    _finding(path, f"runtime marker in executable code: {marker}")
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
            "remote_api runtime profile requires at least one live provider gate"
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

    provider = valid_model_provider_ref_fixture_v1()
    local_profile = valid_model_runtime_profile_ref_fixture_v1()
    remote_profile = valid_model_remote_runtime_profile_ref_fixture_v1()
    gate = valid_model_live_provider_gate_fixture_v1()
    policy = valid_model_invocation_policy_ref_fixture_v1()
    validate_model_provider_ref_v1(provider)
    validate_model_runtime_profile_ref_v1(local_profile)
    validate_model_runtime_profile_ref_v1(remote_profile)
    validate_model_capability_ref_v1(valid_model_capability_ref_fixture_v1())
    validate_model_live_provider_gate_v1(gate)
    validate_model_invocation_policy_ref_v1(policy)
    validate_model_artifact_ref_v1(valid_model_artifact_ref_fixture_v1())
    validate_model_provider_boundary_set_v1(valid_model_provider_boundary_set_fixture_v1())
    if provider["provider_kind"] not in {"mock", "local", "self_hosted"}:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "default provider fixture is not local/self-hosted/mock")
        )
    if local_profile["runtime_profile"] != "local_cpu":
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "default runtime profile is not local_cpu")
        )
    if remote_profile["network_allowed_by_default"] is not False:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "remote profile allows network by default")
        )
    if remote_profile["requires_live_provider_gate"] is not True:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "remote profile does not require live provider gate")
        )
    if gate["live_calls_allowed_by_default"] is not False:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "live provider gate allows calls by default")
        )
    if policy["default_remote_allowed"] is not False:
        findings["policy_alignment_findings"].append(
            _finding(_FIXTURE_PATH, "invocation policy allows remote by default")
        )

    policy_text = f"{contract_source}\n{_read(_FIXTURE_PATH)}\n{_read(_MODEL1_DOC_PATH)}"
    policy_required = {
        "local provider literal": '"local"',
        "self_hosted provider literal": '"self_hosted"',
        "domestic_remote provider literal": '"domestic_remote"',
        "remote_api profile literal": '"remote_api"',
        "local_gpu profile literal": '"local_gpu"',
        "docker_gpu profile literal": '"docker_gpu"',
        "k8s_gpu profile literal": '"k8s_gpu"',
        "ocr_agent line literal": '"ocr_agent"',
        "layout line literal": '"layout"',
        "local_document_vlm line literal": '"local_document_vlm"',
        "vision_language capability literal": '"vision_language"',
        "PaddleOCR separation doc": "PaddleOCR belongs to OCR/Layout/OCR-agent planning, not VLM",
        "DeepSeek separation doc": (
            "DeepSeek-OCR family belongs to LocalDocumentVLM/VLMProvider planning, not OCRAgent"
        ),
        "no exact model IDs doc": "MODEL1 does not verify exact model IDs",
    }
    for detail, token in policy_required.items():
        if token not in policy_text:
            findings["policy_alignment_findings"].append(_finding(_CONTRACT_PATH, detail))
    lowered_policy_text = policy_text.lower()
    for exact_model_marker in ("deepseek-ai/", "deepseek/deepseek", "deepseek-ocr-"):
        if exact_model_marker in lowered_policy_text:
            findings["policy_alignment_findings"].append(
                _finding(
                    _MODEL1_DOC_PATH, f"exact DeepSeek model marker present: {exact_model_marker}"
                )
            )

    contract_test_source = _read(_CONTRACT_TEST_PATH)
    required_contract_test_tokens = {
        "remote_api requires live gate": "test_remote_api_runtime_profile_requires_live_gate",
        "network_allowed_by_default false": "network_allowed_by_default",
        "live_calls_allowed_by_default false": "live_calls_allowed_by_default",
        "default_remote_allowed false": "default_remote_allowed",
        "artifact material field rejection": "test_model_artifact_ref_rejects_material_fields",
        "metadata secret rejection": "test_model_provider_metadata_rejects_secret_like_material",
        "provider/backend/model output rejection": (
            "test_metadata_rejects_provider_backend_and_model_outputs"
        ),
        "embedding/vector rejection": "test_metadata_rejects_embedding_vector_material",
        "OCR/VLM/model runtime rejection": "test_metadata_rejects_ocr_vlm_model_runtime_payloads",
        "Machine Evidence rejection": "test_metadata_rejects_machine_evidence",
        "raw top-level field rejection": "test_top_level_raw_material_fields_are_rejected",
        "sha256 validation": "test_sha256_rejects_uppercase_non_hex_and_wrong_length",
        "size_bytes validation": "test_size_bytes_rejects_negative_and_bool",
        "duplicate refs": "duplicate_runtime_profile_ref",
        "provider mismatch": "capability_provider_mismatch",
        "missing runtime profile ref": "missing_capability_runtime_profile_ref",
        "remote_api without gate": "remote_api_profile_without_gate",
        "canonical deterministic": "test_canonical_json_and_sha256_helpers_are_deterministic",
    }
    for detail, token in required_contract_test_tokens.items():
        if token not in contract_test_source:
            findings["existing_contract_test_coverage_findings"].append(
                _finding(_CONTRACT_TEST_PATH, detail)
            )

    legacy_tool_source = _read(_LEGACY_QA1_TOOL_PATH)
    legacy_fix0_test_source = _read(_LEGACY_QA1_FIX0_TEST_PATH)
    legacy_required = {
        "MODEL1-FIX0 helper": "_is_model_provider_contract_safe_runtime_marker",
        "path-specific handling": "MODEL_PROVIDER_CONTRACT_PATH",
        "safe marker set": "MODEL_PROVIDER_CONTRACT_SAFE_RUNTIME_MARKERS",
        "unsafe runtime patterns": "MODEL_PROVIDER_CONTRACT_UNSAFE_RUNTIME_PATTERNS",
        "unsafe field pattern": "MODEL_PROVIDER_CONTRACT_UNSAFE_FIELD_PATTERN",
    }
    for detail, token in legacy_required.items():
        if token not in legacy_tool_source:
            findings["legacy_qa1_precision_findings"].append(
                _finding(_LEGACY_QA1_TOOL_PATH, detail)
            )
    safe_helper_section = legacy_tool_source.split("SAFE_CORE_HELPER_FILES = {", 1)[1].split(
        "}", 1
    )[0]
    if "model_provider_contracts.py" in safe_helper_section:
        findings["legacy_qa1_precision_findings"].append(
            _finding(_LEGACY_QA1_TOOL_PATH, "model_provider_contracts.py is broadly allowlisted")
        )
    for token in ("import torch", "torch.", "import paddle", "paddle.", "import docker", "docker."):
        if token not in legacy_fix0_test_source:
            findings["legacy_qa1_precision_findings"].append(
                _finding(
                    _LEGACY_QA1_FIX0_TEST_PATH, f"missing synthetic runtime test token {token}"
                )
            )

    return findings


def _assert_no_findings(category: str) -> None:
    findings = _audit_model_provider_boundary()[category]
    assert findings == [], f"{category}: {findings}"


def test_model_provider_boundary_audit_has_no_p1_p2_findings() -> None:
    findings = _audit_model_provider_boundary()
    p1_p2_findings = {
        category: items
        for category, items in findings.items()
        if category != "scanned_file_findings" and items
    }

    assert findings["scanned_file_findings"] == []
    assert p1_p2_findings == {}


def test_model_provider_contract_import_purity() -> None:
    _assert_no_findings("import_purity_findings")


def test_model_provider_typed_dicts_do_not_define_runtime_material_fields() -> None:
    _assert_no_findings("public_typed_dict_material_field_findings")


def test_model_provider_contract_has_required_boundary_guards() -> None:
    _assert_no_findings("guard_presence_findings")


def test_model_provider_fixtures_are_runtime_payload_free() -> None:
    _assert_no_findings("fixture_safety_findings")


def test_model_provider_policy_alignment_is_local_first_and_separated() -> None:
    _assert_no_findings("policy_alignment_findings")


def test_model_provider_existing_tests_cover_boundary_regressions() -> None:
    _assert_no_findings("existing_contract_test_coverage_findings")


def test_model_provider_legacy_qa1_precision_guard_is_present() -> None:
    _assert_no_findings("legacy_qa1_precision_findings")


def test_model_provider_boundary_audit_scans_required_files() -> None:
    findings = _audit_model_provider_boundary()

    assert findings["scanned_file_findings"] == []
    assert {
        _CONTRACT_PATH,
        _FIXTURE_PATH,
        _CONTRACT_TEST_PATH,
        _FIXTURE_TEST_PATH,
        _LEGACY_QA1_TOOL_PATH,
    } == _SCANNED_REQUIRED_FILES
