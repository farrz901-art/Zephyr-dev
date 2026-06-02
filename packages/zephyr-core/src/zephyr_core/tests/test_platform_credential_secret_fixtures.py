from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    valid_plat_credential_binding_ref_fixture_v1,
    valid_plat_credential_ref_fixture_v1,
    valid_plat_credential_reference_set_fixture_v1,
    valid_plat_credential_requirement_ref_fixture_v1,
    valid_plat_secret_ref_fixture_v1,
    validate_plat_credential_binding_ref_v1,
    validate_plat_credential_ref_v1,
    validate_plat_credential_reference_set_v1,
    validate_plat_credential_requirement_ref_v1,
    validate_plat_secret_ref_v1,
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
    "decrypted_value",
    "plaintext",
    "ciphertext",
    "private_key",
    "key_material",
    "token_value",
    "access_token",
    "refresh_token",
    "client_secret",
    "api_key",
    "password",
    "bearer_token",
    "file_contents",
    "env_value",
    "vault_payload",
    "secret_manager_payload",
    "credential_store_payload",
    "resolver_result",
    "validation_result",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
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


def test_secret_ref_fixture_validates_and_contains_no_secret_material() -> None:
    fixture = valid_plat_secret_ref_fixture_v1()

    validated = validate_plat_secret_ref_v1(fixture)

    assert validated["secret_ref"] == "secret_ref_source_demo_001"
    assert validated["resolution_boundary"] == "not_resolved_by_kernel"
    assert "secret_value" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_credential_ref_fixture_validates_and_contains_no_credential_material() -> None:
    fixture = valid_plat_credential_ref_fixture_v1()

    validated = validate_plat_credential_ref_v1(fixture)

    assert validated["credential_ref"] == "credential_ref_source_demo_001"
    assert validated.get("secret_refs") == ["secret_ref_source_demo_001"]
    assert "credential_value" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_credential_binding_ref_fixture_validates_and_binds_refs_only() -> None:
    fixture = valid_plat_credential_binding_ref_fixture_v1()

    validated = validate_plat_credential_binding_ref_v1(fixture)

    assert validated["target_ref"] == "source_ref_demo_001"
    assert validated["credential_ref"] == "credential_ref_source_demo_001"
    assert "resolver_result" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_credential_requirement_ref_fixture_validates_without_resolved_payload() -> None:
    fixture = valid_plat_credential_requirement_ref_fixture_v1()

    validated = validate_plat_credential_requirement_ref_v1(fixture)

    assert validated["requirement_kind"] == "credential_required"
    assert validated.get("secret_ref") == "secret_ref_source_demo_001"
    assert "resolved_secret" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_credential_reference_set_fixture_validates_and_contains_refs_only() -> None:
    fixture = valid_plat_credential_reference_set_fixture_v1()

    validated = validate_plat_credential_reference_set_v1(fixture)

    assert len(validated["credentials"]) == 1
    assert len(validated["secrets"]) == 1
    bindings = validated.get("bindings")
    requirements = validated.get("requirements")
    assert bindings is not None
    assert requirements is not None
    assert len(bindings) == 1
    assert len(requirements) == 1
    assert not _contains_forbidden_fixture_data(fixture)
