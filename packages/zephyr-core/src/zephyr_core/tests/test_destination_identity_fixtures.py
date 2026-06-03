from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.destination_identity_contracts import (
    validate_destination_idempotency_ref_v1,
    validate_destination_identity_set_v1,
    validate_destination_object_ref_v1,
    validate_destination_system_ref_v1,
    validate_destination_write_artifact_ref_v1,
    validate_destination_write_policy_ref_v1,
)
from zephyr_core.contracts.v2.destination_identity_fixtures import (
    valid_destination_idempotency_ref_fixture_v1,
    valid_destination_identity_set_fixture_v1,
    valid_destination_object_ref_fixture_v1,
    valid_destination_system_ref_fixture_v1,
    valid_destination_write_artifact_ref_fixture_v1,
    valid_destination_write_policy_ref_fixture_v1,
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
    "object_payload",
    "row_payload",
    "message_payload",
    "raw_payload",
    "write_payload",
    "write_result",
    "destination_write_result",
    "vector",
    "vectors",
    "embeddings",
    "embedded_text",
    "provider_response",
    "network_response",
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


def test_destination_system_ref_fixture_validates_and_uses_refs_only() -> None:
    fixture = valid_destination_system_ref_fixture_v1()

    validated = validate_destination_system_ref_v1(fixture)

    assert validated["destination_ref"] == "destination_ref_local_filesystem_demo"
    assert validated["flow_kind"] == "it"
    assert not _contains_forbidden_fixture_data(fixture)


def test_destination_object_ref_fixture_validates_without_object_payload() -> None:
    fixture = valid_destination_object_ref_fixture_v1()

    validated = validate_destination_object_ref_v1(fixture)

    assert validated["object_ref"] == "destination_object_ref_records_jsonl"
    assert "object_payload" not in fixture
    assert "row_payload" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_destination_idempotency_ref_fixture_validates_without_execution() -> None:
    fixture = valid_destination_idempotency_ref_fixture_v1()

    validated = validate_destination_idempotency_ref_v1(fixture)

    assert validated["idempotency_ref"] == "destination_idempotency_ref_customer_001_version"
    assert "dedup_execution_result" not in fixture
    assert "upsert_result" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_destination_write_policy_ref_fixture_validates_without_enforcement() -> None:
    fixture = valid_destination_write_policy_ref_fixture_v1()

    validated = validate_destination_write_policy_ref_v1(fixture)

    assert validated["write_policy_ref"] == "destination_write_policy_ref_append_records"
    assert "enforcement_result" not in fixture
    assert "decision_payload" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_destination_write_artifact_ref_fixture_validates_without_write_payload() -> None:
    fixture = valid_destination_write_artifact_ref_fixture_v1()

    validated = validate_destination_write_artifact_ref_v1(fixture)

    assert validated["artifact_kind"] == "write_plan_ref"
    assert "file_contents" not in fixture
    assert "write_result" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_destination_identity_set_fixture_validates_and_contains_refs_only() -> None:
    fixture = valid_destination_identity_set_fixture_v1()

    validated = validate_destination_identity_set_v1(fixture)

    assert validated["destination"]["destination_ref"] == "destination_ref_local_filesystem_demo"
    assert len(validated["objects"]) == 1
    assert len(validated.get("write_policies", [])) == 1
    assert len(validated.get("artifacts", [])) == 1
    assert not _contains_forbidden_fixture_data(fixture)
