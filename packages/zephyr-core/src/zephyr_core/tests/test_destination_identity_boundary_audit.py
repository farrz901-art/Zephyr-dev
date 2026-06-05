from __future__ import annotations

import ast
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import TypedDict, cast

import pytest

from zephyr_core.contracts.v2.destination_identity_fixtures import (
    valid_destination_idempotency_ref_fixture_v1,
    valid_destination_identity_set_fixture_v1,
    valid_destination_object_ref_fixture_v1,
    valid_destination_system_ref_fixture_v1,
    valid_destination_write_artifact_ref_fixture_v1,
    valid_destination_write_policy_ref_fixture_v1,
)

pytestmark = [pytest.mark.contract]


class DestinationBoundaryFinding(TypedDict):
    category: str
    path: str
    detail: str


class DestinationBoundaryAuditResult(TypedDict):
    import_purity_findings: list[DestinationBoundaryFinding]
    destination_runtime_marker_findings: list[DestinationBoundaryFinding]
    payload_leakage_findings: list[DestinationBoundaryFinding]
    machine_evidence_guard_findings: list[DestinationBoundaryFinding]
    fixture_safety_findings: list[DestinationBoundaryFinding]
    existing_contract_test_coverage_findings: list[DestinationBoundaryFinding]


_REPO_ROOT = Path(__file__).resolve().parents[5]
_CONTRACT_PATH = (
    _REPO_ROOT
    / "packages"
    / "zephyr-core"
    / "src"
    / "zephyr_core"
    / "contracts"
    / "v2"
    / "destination_identity_contracts.py"
)
_FIXTURE_PATH = (
    _REPO_ROOT
    / "packages"
    / "zephyr-core"
    / "src"
    / "zephyr_core"
    / "contracts"
    / "v2"
    / "destination_identity_fixtures.py"
)
_CONTRACT_TEST_PATH = (
    _REPO_ROOT
    / "packages"
    / "zephyr-core"
    / "src"
    / "zephyr_core"
    / "tests"
    / "test_destination_identity_contracts.py"
)
_FIXTURE_TEST_PATH = (
    _REPO_ROOT
    / "packages"
    / "zephyr-core"
    / "src"
    / "zephyr_core"
    / "tests"
    / "test_destination_identity_fixtures.py"
)
_AUDITED_TEXT_PATHS = (
    _CONTRACT_PATH,
    _FIXTURE_PATH,
    _CONTRACT_TEST_PATH,
    _FIXTURE_TEST_PATH,
)
_IMPORT_AUDIT_PATHS = (_CONTRACT_PATH, _FIXTURE_PATH)
_RUNTIME_MARKER_AUDIT_PATHS = (_CONTRACT_PATH, _FIXTURE_PATH)

_FORBIDDEN_IMPORT_MARKERS = {
    "uns_stream",
    "it_stream",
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
    "pathlib.Path",
    "subprocess",
    "multiprocessing",
    "threading",
}
_DESTINATION_RUNTIME_MARKERS = {
    "write_destination",
    "write_to_destination",
    "destination_client",
    "destination_runtime",
    "destination_writer",
    "filesystem_writer",
    "object_store_client",
    "database_client",
    "vector_db",
    "vector_client",
    "upsert_vector",
    "write_file",
    "open_file",
    "read_file",
    "network_call",
    "provider_call",
    "resolve_credential",
    "resolve_secret",
    "authenticate_user",
    "authorize_user",
    "enforce_policy",
    "enforce_write_policy",
    "execute_idempotency",
    "deduplicate",
    "execute_upsert",
    "execute_merge",
}
_PAYLOAD_FIELD_NAMES = {
    "object_payload",
    "row_payload",
    "message_payload",
    "raw_payload",
    "write_payload",
    "write_result",
    "destination_write_result",
    "vectors",
    "vector",
    "embeddings",
    "embedded_text",
    "file_contents",
    "provider_response",
    "network_response",
    "ocr_result",
    "vlm_result",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "backend_request",
    "backend_response",
    "enforcement_result",
    "decision_payload",
    "resolver_result",
    "dedup_execution_result",
    "upsert_result",
}
_FIXTURE_FORBIDDEN_KEYS = _PAYLOAD_FIELD_NAMES | {
    "access_token",
    "api_key",
    "refresh_token",
    "client_secret",
    "password",
    "private_key",
    "secret_value",
    "credential_value",
    "provider",
    "network",
    "cloud",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "diagnostics",
}
_FIXTURE_FORBIDDEN_VALUE_MARKERS = (
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret_value",
    "credential_value",
    "access_token=",
    "refresh_token=",
    "private_key=",
    "provider_call",
    "network_call",
    "cloud_runtime",
    "vector_db",
)
_PUBLIC_TYPED_DICTS = {
    "DestinationSystemRefV1",
    "DestinationObjectRefV1",
    "DestinationIdempotencyRefV1",
    "DestinationWritePolicyRefV1",
    "DestinationWriteArtifactRefV1",
    "DestinationIdentitySetV1",
}
_REQUIRED_TEST_COVERAGE_MARKERS = {
    "metadata rejects nested Machine Evidence": (
        "test_metadata_rejects_nested_machine_evidence_payload_keys"
    ),
    "top-level Machine Evidence rejected": "test_top_level_payloads_reject_machine_evidence_fields",
    "shell-owned fields rejected": "test_top_level_payloads_reject_shell_owned_fields",
    "destination object payload rejected": (
        "test_destination_object_ref_rejects_embedded_object_payload_fields"
    ),
    "destination write artifact payload rejected": (
        "test_destination_write_artifact_ref_rejects_artifact_payload_fields"
    ),
    "write policy enforcement payload rejected": (
        "test_destination_write_policy_ref_rejects_enforcement_payloads"
    ),
    "idempotency execution payload rejected": (
        "test_destination_idempotency_ref_rejects_execution_payloads"
    ),
    "duplicate references rejected": "test_destination_identity_set_rejects_duplicate_object_ref",
    "mismatched references rejected": (
        "test_destination_identity_set_rejects_object_destination_ref_mismatch"
    ),
    "missing references rejected": (
        "test_destination_identity_set_rejects_artifact_object_ref_not_found"
    ),
}


def _repo_path(path: Path) -> str:
    return path.relative_to(_REPO_ROOT).as_posix()


def _finding(category: str, path: Path, detail: str) -> DestinationBoundaryFinding:
    return {"category": category, "path": _repo_path(path), "detail": detail}


def _read_source(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _imported_modules(path: Path) -> list[str]:
    tree = ast.parse(_read_source(path))
    imports: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imports.append(node.module or "")
    return imports


def _audit_import_purity() -> list[DestinationBoundaryFinding]:
    findings: list[DestinationBoundaryFinding] = []
    for path in _IMPORT_AUDIT_PATHS:
        for imported_module in _imported_modules(path):
            for marker in sorted(_FORBIDDEN_IMPORT_MARKERS):
                if imported_module == marker or imported_module.startswith(f"{marker}."):
                    findings.append(
                        _finding("import_purity", path, f"forbidden import: {imported_module}")
                    )
    return findings


def _audit_destination_runtime_markers() -> list[DestinationBoundaryFinding]:
    findings: list[DestinationBoundaryFinding] = []
    for path in _RUNTIME_MARKER_AUDIT_PATHS:
        source = _read_source(path)
        lowered = source.lower()
        for marker in sorted(_DESTINATION_RUNTIME_MARKERS):
            if marker.lower() in lowered:
                findings.append(
                    _finding(
                        "destination_runtime_marker",
                        path,
                        f"runtime marker found: {marker}",
                    )
                )
    return findings


def _typed_dict_field_names(path: Path) -> dict[str, set[str]]:
    tree = ast.parse(_read_source(path))
    fields_by_class: dict[str, set[str]] = {}
    for node in tree.body:
        if not isinstance(node, ast.ClassDef) or node.name not in _PUBLIC_TYPED_DICTS:
            continue
        fields: set[str] = set()
        for statement in node.body:
            if isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
                fields.add(statement.target.id)
        fields_by_class[node.name] = fields
    return fields_by_class


def _audit_payload_leakage() -> list[DestinationBoundaryFinding]:
    findings: list[DestinationBoundaryFinding] = []
    for class_name, field_names in _typed_dict_field_names(_CONTRACT_PATH).items():
        forbidden_fields = sorted(field_names & _PAYLOAD_FIELD_NAMES)
        for field_name in forbidden_fields:
            findings.append(
                _finding(
                    "payload_leakage",
                    _CONTRACT_PATH,
                    f"{class_name} defines forbidden payload field: {field_name}",
                )
            )
    return findings


def _audit_machine_evidence_guards() -> list[DestinationBoundaryFinding]:
    source = _read_source(_CONTRACT_PATH)
    findings: list[DestinationBoundaryFinding] = []
    required_markers = {
        "_MACHINE_EVIDENCE_PAYLOAD_KEYS": "Machine Evidence guard set missing",
        "_contains_machine_evidence_payload_key": "recursive Machine Evidence helper missing",
        "_validate_metadata": "metadata validator missing",
        "must not contain Machine Evidence payload fields": (
            "metadata Machine Evidence rejection missing"
        ),
    }
    for marker, detail in required_markers.items():
        if marker not in source:
            findings.append(_finding("machine_evidence_guard", _CONTRACT_PATH, detail))
    return findings


def _contains_forbidden_fixture_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if str(key).lower() in _FIXTURE_FORBIDDEN_KEYS:
                return True
            if _contains_forbidden_fixture_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_forbidden_fixture_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _FIXTURE_FORBIDDEN_VALUE_MARKERS)
    return False


def _fixture_payloads() -> dict[str, object]:
    fixtures: dict[str, Callable[[], object]] = {
        "valid_destination_system_ref_fixture_v1": valid_destination_system_ref_fixture_v1,
        "valid_destination_object_ref_fixture_v1": valid_destination_object_ref_fixture_v1,
        "valid_destination_idempotency_ref_fixture_v1": (
            valid_destination_idempotency_ref_fixture_v1
        ),
        "valid_destination_write_policy_ref_fixture_v1": (
            valid_destination_write_policy_ref_fixture_v1
        ),
        "valid_destination_write_artifact_ref_fixture_v1": (
            valid_destination_write_artifact_ref_fixture_v1
        ),
        "valid_destination_identity_set_fixture_v1": valid_destination_identity_set_fixture_v1,
    }
    return {name: fixture() for name, fixture in fixtures.items()}


def _audit_fixture_safety() -> list[DestinationBoundaryFinding]:
    findings: list[DestinationBoundaryFinding] = []
    for fixture_name, payload in _fixture_payloads().items():
        if _contains_forbidden_fixture_data(payload):
            findings.append(
                _finding("fixture_safety", _FIXTURE_PATH, f"unsafe fixture data: {fixture_name}")
            )
    return findings


def _audit_existing_contract_test_coverage() -> list[DestinationBoundaryFinding]:
    source = _read_source(_CONTRACT_TEST_PATH)
    findings: list[DestinationBoundaryFinding] = []
    for label, marker in _REQUIRED_TEST_COVERAGE_MARKERS.items():
        if marker not in source:
            findings.append(_finding("existing_contract_test_coverage", _CONTRACT_TEST_PATH, label))
    return findings


def _audit_destination_identity_boundary() -> DestinationBoundaryAuditResult:
    return {
        "import_purity_findings": _audit_import_purity(),
        "destination_runtime_marker_findings": _audit_destination_runtime_markers(),
        "payload_leakage_findings": _audit_payload_leakage(),
        "machine_evidence_guard_findings": _audit_machine_evidence_guards(),
        "fixture_safety_findings": _audit_fixture_safety(),
        "existing_contract_test_coverage_findings": _audit_existing_contract_test_coverage(),
    }


def _all_findings(
    result: DestinationBoundaryAuditResult,
) -> list[DestinationBoundaryFinding]:
    return [
        *result["import_purity_findings"],
        *result["destination_runtime_marker_findings"],
        *result["payload_leakage_findings"],
        *result["machine_evidence_guard_findings"],
        *result["fixture_safety_findings"],
        *result["existing_contract_test_coverage_findings"],
    ]


def _format_findings(findings: list[DestinationBoundaryFinding]) -> str:
    return "\n".join(
        f"{finding['category']} {finding['path']}: {finding['detail']}" for finding in findings
    )


def test_destination_identity_boundary_audit_has_no_findings() -> None:
    findings = _all_findings(_audit_destination_identity_boundary())

    assert findings == [], _format_findings(findings)


def test_destination_identity_contract_import_purity() -> None:
    findings = _audit_import_purity()

    assert findings == [], _format_findings(findings)


def test_destination_identity_typed_dicts_do_not_define_payload_fields() -> None:
    findings = _audit_payload_leakage()

    assert findings == [], _format_findings(findings)


def test_destination_identity_contract_has_machine_evidence_guards() -> None:
    findings = _audit_machine_evidence_guards()

    assert findings == [], _format_findings(findings)


def test_destination_identity_fixtures_are_payload_free() -> None:
    findings = _audit_fixture_safety()

    assert findings == [], _format_findings(findings)


def test_destination_identity_existing_tests_cover_boundary_regressions() -> None:
    findings = _audit_existing_contract_test_coverage()

    assert findings == [], _format_findings(findings)


def test_destination_identity_boundary_audit_scans_required_files() -> None:
    assert all(path.exists() for path in _AUDITED_TEXT_PATHS)
    assert _repo_path(_CONTRACT_PATH) == (
        "packages/zephyr-core/src/zephyr_core/contracts/v2/destination_identity_contracts.py"
    )
    assert _repo_path(_FIXTURE_PATH) == (
        "packages/zephyr-core/src/zephyr_core/contracts/v2/destination_identity_fixtures.py"
    )
