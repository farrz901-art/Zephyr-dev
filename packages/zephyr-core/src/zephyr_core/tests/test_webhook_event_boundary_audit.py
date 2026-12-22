from __future__ import annotations

import ast
import io
import tokenize
from collections.abc import Mapping
from pathlib import Path
from typing import TypedDict, cast

import pytest

from zephyr_core.contracts.v2.webhook_event_fixtures import (
    valid_public_event_batch_fixture_v1,
    valid_public_event_delivery_ref_fixture_v1,
    valid_public_event_envelope_fixture_v1,
)

pytestmark = [pytest.mark.contract]


class AuditFinding(TypedDict):
    category: str
    path: str
    detail: str


class WebhookBoundaryAuditResult(TypedDict):
    import_purity_findings: list[AuditFinding]
    webhook_runtime_marker_findings: list[AuditFinding]
    public_payload_leakage_findings: list[AuditFinding]
    guard_presence_findings: list[AuditFinding]
    fixture_safety_findings: list[AuditFinding]
    existing_contract_test_coverage_findings: list[AuditFinding]
    ref_profile_findings: list[AuditFinding]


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
    "azure",
    "kubernetes",
    "pydantic",
    "sqlalchemy",
    "redis",
    "celery",
    "cryptography",
    "hmac",
    "secrets",
    "keyring",
    "hvac",
    "vault",
    "chroma",
    "qdrant",
    "milvus",
    "faiss",
    "pinecone",
    "weaviate",
    "subprocess",
    "multiprocessing",
    "threading",
}
_FORBIDDEN_IMPORT_NAMES = {"google.cloud", "pathlib.Path"}
_WEBHOOK_RUNTIME_MARKERS = {
    "send_webhook",
    "deliver_webhook",
    "webhook_client",
    "webhook_runtime",
    "event_bus",
    "route_handler",
    "endpoint_registry",
    "delivery_queue",
    "retry_worker",
    "http_post",
    "requests.post",
    "httpx.post",
    "sign_payload",
    "verify_signature",
    "compute_hmac",
    "resolve_secret",
    "resolve_credential",
    "load_secret",
    "read_env",
    "authenticate_user",
    "authorize_user",
    "enforce_policy",
}
_FORBIDDEN_PUBLIC_TYPED_DICT_FIELDS = {
    "payload",
    "data",
    "body",
    "text",
    "full_text",
    "projected_text",
    "handoff_text",
    "handoff_item_text",
    "records",
    "items",
    "handoff_items",
    "record_payload",
    "raw_payload",
    "document_text",
    "normalized_text",
    "elements",
    "chunks",
    "embeddings",
    "vectors",
    "provider_response",
    "network_response",
    "ocr_result",
    "vlm_result",
    "model_output",
    "destination_write_result",
    "backend_request",
    "backend_response",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "signature_value",
    "hmac",
    "digest",
    "signed_payload",
    "endpoint_url",
    "http_request",
    "http_response",
    "delivery_attempts",
    "request_body",
    "response_body",
}
_PUBLIC_EVENT_TYPED_DICTS = {
    "PublicEventSubjectRefV1",
    "PublicEventArtifactRefV1",
    "PublicEventPayloadSummaryV1",
    "PublicEventSignatureRefV1",
    "PublicEventDeliveryRefV1",
    "PublicEventEnvelopeV1",
    "PublicEventBatchV1",
}
_REQUIRED_GUARDS = {
    "secret-like guard": ("_SECRET_KEY_MARKERS", "_contains_secret_like_data"),
    "Machine Evidence guard": ("_MACHINE_EVIDENCE_PAYLOAD_KEYS",),
    "public payload forbidden guard": ("_PUBLIC_EVENT_FORBIDDEN_PAYLOAD_KEYS",),
    "signature material guard": ("_SIGNATURE_VALUE_KEYS",),
    "delivery runtime guard": ("_DELIVERY_RUNTIME_KEYS",),
    "unknown raw payload guard": ("_UNKNOWN_RAW_PAYLOAD_KEYS",),
}
_FORBIDDEN_FIXTURE_KEYS = {
    *_FORBIDDEN_PUBLIC_TYPED_DICT_FIELDS,
    "secret_value",
    "credential_value",
    "access_token",
    "refresh_token",
    "client_secret",
    "api_key",
    "password",
    "private_key",
    "provider",
    "network",
    "cloud",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
    "?",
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
)
_COVERAGE_PATTERNS = {
    "full text / projected text / handoff text rejection": (
        "full_text",
        "projected_text",
        "handoff_text",
    ),
    "embeddings / vectors rejection": ("embeddings", "vectors"),
    "provider_response rejection": ("provider_response",),
    "destination_write_result rejection": ("destination_write_result",),
    "raw envelope payload fields rejection": ("payload", "data", "body", "handoff_items"),
    "Machine Evidence rejection": ("run_manifest", "pipeline_result", "backend_response"),
    "duplicate artifact_refs rejection": ("unique artifact_ref",),
    "signature material rejection": ("signature_value", "hmac", "signed_payload"),
    "endpoint_url / HTTP payload rejection": ("endpoint_url", "http_request", "http_response"),
    "metadata secret rejection": ("access_token", "api_key"),
    "metadata Machine Evidence rejection": ("metadata_rejects_nested_machine_evidence",),
    "batch duplicate event_id rejection": ("unique event_id",),
    "empty batch rejection": ("must not be empty",),
    "canonical JSON / sha256 deterministic": (
        "canonical_json_and_sha256_helpers_are_deterministic",
    ),
}


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[5]


def _to_repo_path(path: Path) -> str:
    return path.relative_to(_repo_root()).as_posix()


def _required_files() -> dict[str, Path]:
    root = _repo_root()
    return {
        "contracts": root
        / "packages"
        / "zephyr-core"
        / "src"
        / "zephyr_core"
        / "contracts"
        / "v2"
        / "webhook_event_contracts.py",
        "fixtures": root
        / "packages"
        / "zephyr-core"
        / "src"
        / "zephyr_core"
        / "contracts"
        / "v2"
        / "webhook_event_fixtures.py",
        "contract_tests": root
        / "packages"
        / "zephyr-core"
        / "src"
        / "zephyr_core"
        / "tests"
        / "test_webhook_event_contracts.py",
        "fixture_tests": root
        / "packages"
        / "zephyr-core"
        / "src"
        / "zephyr_core"
        / "tests"
        / "test_webhook_event_fixtures.py",
    }


def _source_without_comments_and_strings(source: str) -> str:
    tokens: list[str] = []
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type in {tokenize.STRING, tokenize.COMMENT}:
            continue
        tokens.append(token.string)
    return " ".join(tokens)


def _finding(category: str, path: Path, detail: str) -> AuditFinding:
    return {"category": category, "path": _to_repo_path(path), "detail": detail}


def _imported_modules(tree: ast.Module) -> list[str]:
    imports: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            imports.append(node.module or "")
            for alias in node.names:
                imports.append(f"{node.module}.{alias.name}" if node.module else alias.name)
    return imports


def _audit_import_purity(paths: list[Path]) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    for path in paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for imported_module in _imported_modules(tree):
            import_root = imported_module.split(".", maxsplit=1)[0]
            if import_root in _FORBIDDEN_IMPORT_ROOTS or imported_module in _FORBIDDEN_IMPORT_NAMES:
                findings.append(
                    _finding(
                        "import_purity",
                        path,
                        f"forbidden import: {imported_module}",
                    )
                )
    return findings


def _audit_runtime_markers(paths: list[Path]) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    for path in paths:
        code_source = _source_without_comments_and_strings(path.read_text(encoding="utf-8")).lower()
        for marker in sorted(_WEBHOOK_RUNTIME_MARKERS):
            if marker.lower() in code_source:
                findings.append(
                    _finding("webhook_runtime_marker", path, f"runtime marker: {marker}")
                )
    return findings


def _is_typed_dict_class(node: ast.ClassDef) -> bool:
    return any(
        (isinstance(base, ast.Name) and base.id == "TypedDict")
        or (isinstance(base, ast.Attribute) and base.attr == "TypedDict")
        for base in node.bases
    )


def _typed_dict_field_names(node: ast.ClassDef) -> set[str]:
    fields: set[str] = set()
    for item in node.body:
        if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name):
            fields.add(item.target.id)
    return fields


def _audit_public_typed_dict_fields(path: Path) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if not isinstance(node, ast.ClassDef):
            continue
        if node.name not in _PUBLIC_EVENT_TYPED_DICTS or not _is_typed_dict_class(node):
            continue
        forbidden_fields = sorted(
            _typed_dict_field_names(node).intersection(_FORBIDDEN_PUBLIC_TYPED_DICT_FIELDS)
        )
        if forbidden_fields:
            findings.append(
                _finding(
                    "public_payload_leakage",
                    path,
                    f"{node.name} defines forbidden fields: {', '.join(forbidden_fields)}",
                )
            )
    return findings


def _audit_guard_presence(path: Path) -> list[AuditFinding]:
    source = path.read_text(encoding="utf-8")
    findings: list[AuditFinding] = []
    for guard_name, markers in _REQUIRED_GUARDS.items():
        if not all(marker in source for marker in markers):
            findings.append(_finding("guard_presence", path, f"missing {guard_name}"))
    return findings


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


def _audit_fixture_safety(path: Path) -> list[AuditFinding]:
    fixtures = [
        valid_public_event_envelope_fixture_v1(),
        valid_public_event_batch_fixture_v1(),
        valid_public_event_delivery_ref_fixture_v1(),
    ]
    findings: list[AuditFinding] = []
    for fixture in fixtures:
        forbidden = _contains_forbidden_fixture_data(fixture)
        if forbidden is not None:
            findings.append(
                _finding("fixture_safety", path, f"fixture contains forbidden data: {forbidden}")
            )
    return findings


def _audit_existing_test_coverage(path: Path) -> list[AuditFinding]:
    source = path.read_text(encoding="utf-8")
    findings: list[AuditFinding] = []
    for coverage_name, patterns in _COVERAGE_PATTERNS.items():
        missing = [pattern for pattern in patterns if pattern not in source]
        if missing:
            findings.append(
                _finding(
                    "existing_contract_test_coverage",
                    path,
                    f"missing coverage for {coverage_name}: {', '.join(missing)}",
                )
            )
    return findings


def _url_like(value: str) -> bool:
    return (
        "http://" in value or "https://" in value or "://" in value or "/" in value or "?" in value
    )


def _audit_ref_profile(paths: dict[str, Path]) -> list[AuditFinding]:
    findings: list[AuditFinding] = []
    delivery = valid_public_event_delivery_ref_fixture_v1()
    for key in ("endpoint_ref", "delivery_ref"):
        value = delivery.get(key)
        if not isinstance(value, str):
            findings.append(_finding("ref_profile", paths["fixtures"], f"{key} fixture missing"))
            continue
        if _url_like(value):
            findings.append(
                _finding("ref_profile", paths["fixtures"], f"{key} fixture is URL-like: {value}")
            )
    contract_source = paths["contracts"].read_text(encoding="utf-8")
    if '"endpoint_url"' not in contract_source or "_DELIVERY_RUNTIME_KEYS" not in contract_source:
        findings.append(
            _finding("ref_profile", paths["contracts"], "endpoint_url rejection guard missing")
        )
    return findings


def _audit_webhook_event_boundary() -> WebhookBoundaryAuditResult:
    paths = _required_files()
    contract_fixture_paths = [paths["contracts"], paths["fixtures"]]
    return {
        "import_purity_findings": _audit_import_purity(contract_fixture_paths),
        "webhook_runtime_marker_findings": _audit_runtime_markers(contract_fixture_paths),
        "public_payload_leakage_findings": _audit_public_typed_dict_fields(paths["contracts"]),
        "guard_presence_findings": _audit_guard_presence(paths["contracts"]),
        "fixture_safety_findings": _audit_fixture_safety(paths["fixtures"]),
        "existing_contract_test_coverage_findings": _audit_existing_test_coverage(
            paths["contract_tests"]
        ),
        "ref_profile_findings": _audit_ref_profile(paths),
    }


def test_webhook_event_boundary_audit_has_no_p1_p2_findings() -> None:
    result = _audit_webhook_event_boundary()

    assert result["import_purity_findings"] == []
    assert result["webhook_runtime_marker_findings"] == []
    assert result["public_payload_leakage_findings"] == []
    assert result["guard_presence_findings"] == []
    assert result["fixture_safety_findings"] == []
    assert result["existing_contract_test_coverage_findings"] == []
    assert result["ref_profile_findings"] == []


def test_webhook_event_contract_import_purity() -> None:
    result = _audit_webhook_event_boundary()

    assert result["import_purity_findings"] == []


def test_webhook_event_typed_dicts_do_not_define_public_payload_fields() -> None:
    result = _audit_webhook_event_boundary()

    assert result["public_payload_leakage_findings"] == []


def test_webhook_event_contract_has_required_boundary_guards() -> None:
    result = _audit_webhook_event_boundary()

    assert result["guard_presence_findings"] == []


def test_webhook_event_fixtures_are_payload_free() -> None:
    result = _audit_webhook_event_boundary()

    assert result["fixture_safety_findings"] == []


def test_webhook_event_existing_tests_cover_boundary_regressions() -> None:
    result = _audit_webhook_event_boundary()

    assert result["existing_contract_test_coverage_findings"] == []


def test_webhook_event_ref_profile_endpoint_refs_are_not_urls() -> None:
    result = _audit_webhook_event_boundary()

    assert result["ref_profile_findings"] == []


def test_webhook_event_boundary_audit_scans_required_files() -> None:
    paths = _required_files()

    for path in paths.values():
        assert path.is_file()
    assert {_to_repo_path(path) for path in paths.values()} == {
        "packages/zephyr-core/src/zephyr_core/contracts/v2/webhook_event_contracts.py",
        "packages/zephyr-core/src/zephyr_core/contracts/v2/webhook_event_fixtures.py",
        "packages/zephyr-core/src/zephyr_core/tests/test_webhook_event_contracts.py",
        "packages/zephyr-core/src/zephyr_core/tests/test_webhook_event_fixtures.py",
    }
