from __future__ import annotations

import ast
import os
from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_safety_contracts import validate_vlm_safety_boundary_set_v1
from zephyr_core.contracts.v2.vlm_safety_fixtures import (
    valid_vlm_safety_boundary_set_fixture_v1,
)

pytestmark = [pytest.mark.contract]

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "..", ".."))

_CONTRACT_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_safety_contracts.py"
_FIXTURE_PATH = "packages/zephyr-core/src/zephyr_core/contracts/v2/vlm_safety_fixtures.py"
_CONTRACT_TEST_PATH = "packages/zephyr-core/src/zephyr_core/tests/test_vlm_safety_contracts.py"
_FIXTURE_TEST_PATH = "packages/zephyr-core/src/zephyr_core/tests/test_vlm_safety_fixtures.py"
_SAFETY1_DOC_PATH = "docs/p6k/P6K_VLM_SAFETY1_REVIEW_GATE.md"

_REQUIRED_SCAN_PATHS = (
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
    _SAFETY1_DOC_PATH,
)
_CONTRACT_AND_FIXTURE_PATHS = (_CONTRACT_PATH, _FIXTURE_PATH)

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
    "deepseek",
    "paddleocr",
    "github",
    "huggingface_hub",
    "subprocess",
    "multiprocessing",
    "threading",
    "pathlib.Path",
}

_RUNTIME_MARKERS = {
    "red_team_runtime",
    "safety_eval_runtime",
    "run_red_team",
    "run_safety_eval",
    "evaluate_model",
    "run_vlm",
    "vlm_runtime",
    "provider_client",
    "model_client",
    "call_provider",
    "live_provider_call",
    "policy_enforcement",
    "enforce_policy",
    "safety_approval_runtime",
    "approve_safety",
    "approve_runtime",
    "approve_production",
    "github_api",
    "huggingface_api",
    "clone_repo",
    "download_model",
    "download_weights",
    "deepseek",
    "paddleocr",
    "torch.",
    "paddle.",
    "transformers.pipeline",
    "requests.",
    "httpx.",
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
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "document_text",
    "source_document_payload",
    "raw_document_payload",
    "model_card_markdown",
    "readme_text",
    "safety_report_body",
    "red_team_report_body",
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
    "safety_conclusion",
    "approval_result",
    "runtime_readiness_result",
    "resolved_credential",
    "resolved_secret",
}
_ALLOWED_FALSE_GATE_FIELDS = {
    "safety_approved",
    "runtime_use_approved",
    "production_use_approved",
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
    "safety_payload",
    "policy_payload",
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
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "document_text",
    "source_document_payload",
    "raw_document_payload",
    "vlm_output",
    "document_understanding_payload",
    "ocr_output",
    "layout_output",
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
    "safety_conclusion",
    "approval_result",
    "runtime_readiness",
    "production_ready",
)

_REQUIRED_GUARD_TOKENS = (
    "_SECRET_KEY_MARKERS",
    "_RUNTIME_MATERIAL_KEYS",
    "_MACHINE_EVIDENCE_KEYS",
    "_UNKNOWN_RAW_MATERIAL_KEYS",
    "_PROHIBITED_DECISION_MARKERS",
    "safety_approved must be false",
    "runtime_use_approved must be false",
    "production_use_approved must be false",
    "control risk_ref must exist in risks",
)

_POLICY_ALIGNMENT_TOKENS = (
    "Safety refs do not replace safety review",
    "Safety refs do not replace legal or license review",
    "Safety refs do not create runtime readiness",
    "no safety approval",
    "no runtime-use approval",
    "no production-use approval",
    "no VLM runtime",
    "no model download",
    "no packages/zephyr-vlm",
    "no packages/zephyr-ocr",
)

_EXISTING_TEST_COVERAGE_TOKENS = (
    "test_valid_vlm_safety_fixtures_validate",
    "test_safety_review_gate_safety_approved_must_be_false",
    "test_safety_review_gate_runtime_use_approved_must_be_false",
    "test_safety_review_gate_production_use_approved_must_be_false",
    "test_review_gate_rejects_decision_kind_that_implies_approval_or_readiness",
    "test_risk_ref_rejects_safety_conclusion_and_readiness_results",
    "test_risk_ref_rejects_red_team_attack_and_exploit_payloads",
    "test_risk_ref_rejects_document_text_and_payloads",
    "test_evidence_ref_rejects_api_responses_and_report_bodies",
    "test_metadata_rejects_secret_like_material",
    "test_metadata_rejects_provider_and_backend_responses",
    "test_metadata_rejects_vlm_document_ocr_and_layout_outputs",
    "test_metadata_rejects_embeddings_vectors_and_vector_db_call",
    "test_metadata_rejects_machine_evidence",
    "test_top_level_raw_material_fields_are_rejected",
    "test_sha256_helpers_are_deterministic",
    "test_boundary_set_rejects_empty_risks",
    "test_boundary_set_rejects_empty_review_gates",
    "test_boundary_set_rejects_duplicate_risk_ref",
    "test_boundary_set_rejects_duplicate_review_gate_ref",
    "test_boundary_set_rejects_control_risk_ref_missing",
    "test_boundary_set_rejects_safety_approved_true",
    "test_boundary_set_rejects_runtime_use_approved_true",
    "test_boundary_set_rejects_production_use_approved_true",
)


def _repo_path(relative_path: str) -> str:
    return os.path.join(_REPO_ROOT, *relative_path.split("/"))


def _read_text(relative_path: str) -> str:
    with open(_repo_path(relative_path), encoding="utf-8") as handle:
        return handle.read()


def _parse(relative_path: str) -> ast.Module:
    return ast.parse(_read_text(relative_path), filename=relative_path)


def _finding(path: str, detail: str) -> dict[str, str]:
    return {"path": path, "detail": detail}


def _import_names(tree: ast.Module) -> list[str]:
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            names.append(module)
            names.extend(f"{module}.{alias.name}" for alias in node.names if module)
    return names


def _is_forbidden_import(name: str, forbidden: str) -> bool:
    if forbidden == "pathlib.Path":
        return name == "pathlib.Path" or name == "pathlib"
    return name == forbidden or name.startswith(f"{forbidden}.")


def _callable_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        base = _callable_name(node.value)
        return f"{base}.{node.attr}" if base else node.attr
    return ""


def _typed_dict_field_names(tree: ast.Module) -> dict[str, set[str]]:
    fields_by_class: dict[str, set[str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.ClassDef) or not node.name.startswith("VlmSafety"):
            continue
        if not any(_callable_name(base).endswith("TypedDict") for base in node.bases):
            continue
        fields: set[str] = set()
        for statement in node.body:
            if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
                fields.add(statement.target.id)
        fields_by_class[node.name] = fields
    return fields_by_class


def _string_constants_from_assignment(tree: ast.Module, target_name: str) -> set[str]:
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        if not any(
            isinstance(target, ast.Name) and target.id == target_name for target in node.targets
        ):
            continue
        return {
            item.value
            for item in ast.walk(node.value)
            if isinstance(item, ast.Constant) and isinstance(item.value, str)
        }
    return set()


def _contains_forbidden_fixture_data(value: object) -> str | None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if key_text in _ALLOWED_FALSE_GATE_FIELDS:
                if item is not False:
                    return f"{key_text} must be false"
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
        return None
    if isinstance(value, str):
        lowered = value.lower()
        for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS:
            if marker in lowered:
                return marker
    return None


def _audit_import_purity() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for path in _CONTRACT_AND_FIXTURE_PATHS:
        imports = _import_names(_parse(path))
        for name in imports:
            for forbidden in _FORBIDDEN_IMPORTS:
                if _is_forbidden_import(name, forbidden):
                    findings.append(_finding(path, f"forbidden import: {name}"))
    return findings


def _audit_runtime_markers() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    for path in _CONTRACT_AND_FIXTURE_PATHS:
        tree = _parse(path)
        for node in ast.walk(tree):
            candidates: list[str] = []
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                candidates.append(node.name)
            elif isinstance(node, ast.Call):
                candidates.append(_callable_name(node.func))
            elif isinstance(node, ast.Attribute):
                candidates.append(_callable_name(node))
            for candidate in candidates:
                lowered = candidate.lower()
                for marker in _RUNTIME_MARKERS:
                    marker_lower = marker.lower()
                    if marker_lower.endswith("."):
                        if lowered.startswith(marker_lower):
                            findings.append(
                                _finding(path, f"runtime marker in executable code: {candidate}")
                            )
                    elif lowered == marker_lower:
                        findings.append(
                            _finding(path, f"runtime marker in executable code: {candidate}")
                        )
    return findings


def _audit_typed_dict_material_fields() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    fields_by_class = _typed_dict_field_names(_parse(_CONTRACT_PATH))
    for class_name, fields in fields_by_class.items():
        material_fields = sorted(fields & _MATERIAL_TYPED_DICT_FIELDS)
        for field in material_fields:
            findings.append(
                _finding(_CONTRACT_PATH, f"{class_name} defines material field {field}")
            )
        if class_name == "VlmSafetyReviewGateV1":
            missing_false_gates = sorted(_ALLOWED_FALSE_GATE_FIELDS - fields)
            for field in missing_false_gates:
                findings.append(
                    _finding(_CONTRACT_PATH, f"{class_name} missing false gate {field}")
                )
    return findings


def _audit_guard_presence() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    text = _read_text(_CONTRACT_PATH)
    for token in _REQUIRED_GUARD_TOKENS:
        if token not in text:
            findings.append(_finding(_CONTRACT_PATH, f"missing guard token: {token}"))
    decision_values = _string_constants_from_assignment(_parse(_CONTRACT_PATH), "_DECISION_KINDS")
    prohibited = {
        value
        for value in decision_values
        if value in {"approved", "safe", "certified", "production_ready", "runtime_ready"}
        or value.endswith("_safe")
    }
    if prohibited:
        findings.append(
            _finding(_CONTRACT_PATH, f"approval/readiness decision literal: {sorted(prohibited)}")
        )
    return findings


def _audit_fixture_safety() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    fixture = valid_vlm_safety_boundary_set_fixture_v1()
    validate_vlm_safety_boundary_set_v1(fixture)
    forbidden = _contains_forbidden_fixture_data(fixture)
    if forbidden is not None:
        findings.append(
            _finding(_FIXTURE_PATH, f"fixture contains forbidden material: {forbidden}")
        )
    gates = fixture["review_gates"]
    if not gates:
        findings.append(_finding(_FIXTURE_PATH, "fixture missing review gate"))
    for gate in gates:
        if gate.get("safety_approved") is not False:
            findings.append(_finding(_FIXTURE_PATH, "safety_approved is not false"))
        if gate.get("runtime_use_approved") is not False:
            findings.append(_finding(_FIXTURE_PATH, "runtime_use_approved is not false"))
        if gate.get("production_use_approved") is not False:
            findings.append(_finding(_FIXTURE_PATH, "production_use_approved is not false"))
    return findings


def _audit_policy_alignment() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    doc_text = _read_text(_SAFETY1_DOC_PATH)
    fixture_text = _read_text(_FIXTURE_PATH)
    for token in _POLICY_ALIGNMENT_TOKENS:
        if token not in doc_text:
            findings.append(_finding(_SAFETY1_DOC_PATH, f"missing policy token: {token}"))
    for path in ("packages/zephyr-vlm", "packages/zephyr-ocr"):
        if os.path.isdir(_repo_path(path)):
            findings.append(_finding(path, "forbidden package exists"))
    for required in ("requires_safety_review", "human_review_required", "model_card_ref"):
        if required not in fixture_text:
            findings.append(
                _finding(_FIXTURE_PATH, f"missing review/ref fixture token: {required}")
            )
    return findings


def _audit_existing_contract_test_coverage() -> list[dict[str, str]]:
    findings: list[dict[str, str]] = []
    text = _read_text(_CONTRACT_TEST_PATH)
    for token in _EXISTING_TEST_COVERAGE_TOKENS:
        if token not in text:
            findings.append(_finding(_CONTRACT_TEST_PATH, f"missing test coverage token: {token}"))
    return findings


def _audit_vlm_safety_boundary() -> dict[str, list[dict[str, str]]]:
    return {
        "import_purity_findings": _audit_import_purity(),
        "safety_runtime_marker_findings": _audit_runtime_markers(),
        "public_typed_dict_material_field_findings": _audit_typed_dict_material_fields(),
        "guard_presence_findings": _audit_guard_presence(),
        "fixture_safety_findings": _audit_fixture_safety(),
        "policy_alignment_findings": _audit_policy_alignment(),
        "existing_contract_test_coverage_findings": _audit_existing_contract_test_coverage(),
    }


def test_vlm_safety_boundary_audit_has_no_p1_p2_findings() -> None:
    findings = _audit_vlm_safety_boundary()

    assert findings == {
        "import_purity_findings": [],
        "safety_runtime_marker_findings": [],
        "public_typed_dict_material_field_findings": [],
        "guard_presence_findings": [],
        "fixture_safety_findings": [],
        "policy_alignment_findings": [],
        "existing_contract_test_coverage_findings": [],
    }


def test_vlm_safety_contract_import_purity() -> None:
    assert _audit_import_purity() == []


def test_vlm_safety_typed_dicts_do_not_define_runtime_or_safety_material_fields() -> None:
    assert _audit_typed_dict_material_fields() == []


def test_vlm_safety_contract_has_required_boundary_guards() -> None:
    assert _audit_guard_presence() == []


def test_vlm_safety_fixtures_are_review_refs_only() -> None:
    assert _audit_fixture_safety() == []


def test_vlm_safety_policy_alignment_keeps_refs_separate_from_approval_and_runtime() -> None:
    assert _audit_policy_alignment() == []


def test_vlm_safety_existing_tests_cover_boundary_regressions() -> None:
    assert _audit_existing_contract_test_coverage() == []


def test_vlm_safety_boundary_audit_scans_required_files() -> None:
    missing = [path for path in _REQUIRED_SCAN_PATHS if not os.path.isfile(_repo_path(path))]

    assert missing == []
    assert set(_audit_vlm_safety_boundary()) == {
        "import_purity_findings",
        "safety_runtime_marker_findings",
        "public_typed_dict_material_field_findings",
        "guard_presence_findings",
        "fixture_safety_findings",
        "policy_alignment_findings",
        "existing_contract_test_coverage_findings",
    }
