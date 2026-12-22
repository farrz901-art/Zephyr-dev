from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.source_identity_contracts import (
    validate_source_artifact_ref_v1,
    validate_source_identity_set_v1,
    validate_source_permissions_snapshot_v1,
    validate_source_record_ref_v1,
    validate_source_record_version_v1,
    validate_source_system_ref_v1,
)
from zephyr_core.contracts.v2.source_identity_fixtures import (
    valid_source_artifact_ref_fixture_v1,
    valid_source_identity_set_fixture_v1,
    valid_source_permissions_snapshot_fixture_v1,
    valid_source_record_ref_fixture_v1,
    valid_source_record_version_fixture_v1,
    valid_source_system_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FORBIDDEN_FIXTURE_KEYS = {
    "user",
    "account",
    "session",
    "auth",
    "rbac",
    "membership",
    "subscription",
    "billing",
    "quota",
    "license",
    "hwid",
    "entitlement",
    "secret_value",
    "credential_value",
    "resolved_secret",
    "resolved_credential",
    "access_token",
    "refresh_token",
    "client_secret",
    "api_key",
    "password",
    "bearer_token",
    "file_contents",
    "record_payload",
    "raw_payload",
    "document_text",
    "normalized_text",
    "elements",
    "chunks",
    "embeddings",
    "vectors",
    "destination_write_result",
    "provider_response",
    "ocr_result",
    "vlm_result",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "diagnostics",
    "backend_request",
    "backend_response",
    "provider",
    "network",
    "cloud",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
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


def _contains_forbidden_fixture_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if str(key).lower() in _FORBIDDEN_FIXTURE_KEYS:
                return True
            if _contains_forbidden_fixture_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_forbidden_fixture_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS)
    return False


def test_source_system_ref_fixture_validates_and_uses_refs_only() -> None:
    fixture = valid_source_system_ref_fixture_v1()

    validated = validate_source_system_ref_v1(fixture)

    assert validated["source_ref"] == "source_ref_http_json_demo"
    assert validated["flow_kind"] == "it"
    assert not _contains_forbidden_fixture_data(fixture)


def test_source_record_version_fixture_validates_without_payload() -> None:
    fixture = valid_source_record_version_fixture_v1()

    validated = validate_source_record_version_v1(fixture)

    assert validated["version_kind"] == "content_hash"
    assert validated["version_ref"] == "version_ref_customer_001_hash"
    assert not _contains_forbidden_fixture_data(fixture)


def test_source_permissions_snapshot_fixture_validates_without_enforcement() -> None:
    fixture = valid_source_permissions_snapshot_fixture_v1()

    validated = validate_source_permissions_snapshot_v1(fixture)

    assert validated["snapshot_ref"] == "permissions_snapshot_ref_customer_001"
    assert "enforcement_result" not in fixture
    assert "decision_payload" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_source_record_ref_fixture_validates_without_record_payload() -> None:
    fixture = valid_source_record_ref_fixture_v1()

    validated = validate_source_record_ref_v1(fixture)

    assert validated["record_id"] == "record_id_customer_001"
    assert "record_payload" not in fixture
    assert "document_text" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_source_artifact_ref_fixture_validates_without_artifact_payload() -> None:
    fixture = valid_source_artifact_ref_fixture_v1()

    validated = validate_source_artifact_ref_v1(fixture)

    assert validated["artifact_kind"] == "raw_record_ref"
    assert "file_contents" not in fixture
    assert "raw_payload" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_source_identity_set_fixture_validates_and_contains_refs_only() -> None:
    fixture = valid_source_identity_set_fixture_v1()

    validated = validate_source_identity_set_v1(fixture)

    assert validated["source"]["source_ref"] == "source_ref_http_json_demo"
    assert len(validated["records"]) == 1
    assert len(validated.get("artifacts", [])) == 1
    assert len(validated.get("permissions_snapshots", [])) == 1
    assert not _contains_forbidden_fixture_data(fixture)
