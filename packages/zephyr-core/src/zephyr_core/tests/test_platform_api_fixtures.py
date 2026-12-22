from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    valid_plat_opaque_ref_fixture_v1,
    valid_plat_pagination_fixture_v1,
    valid_plat_public_api_envelope_fixture_v1,
    valid_plat_public_api_error_fixture_v1,
    valid_plat_public_api_result_fixture_v1,
    valid_plat_request_context_fixture_v1,
    validate_plat_opaque_ref_v1,
    validate_plat_pagination_v1,
    validate_plat_public_api_envelope_v1,
    validate_plat_public_api_error_v1,
    validate_plat_public_api_result_v1,
    validate_plat_request_context_v1,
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
    "api_key",
    "password",
    "bearer",
    "authorization",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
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


def test_plat_opaque_ref_fixture_validates_and_stays_reference_only() -> None:
    fixture = valid_plat_opaque_ref_fixture_v1()

    validated = validate_plat_opaque_ref_v1(fixture)

    assert validated["ref_kind"] == "actor"
    assert validated["ref_id"] == "actor_ref_local_operator"
    assert not _contains_forbidden_fixture_data(fixture)


def test_plat_request_context_fixture_validates_and_contains_no_shell_payloads() -> None:
    fixture = valid_plat_request_context_fixture_v1()

    validate_plat_request_context_v1(fixture)

    assert fixture.get("external_secret_ref") == "external_secret_ref_demo"
    assert "user" not in fixture
    assert "account" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_plat_pagination_fixture_validates() -> None:
    fixture = valid_plat_pagination_fixture_v1()

    validate_plat_pagination_v1(fixture)

    assert fixture.get("limit") == 25


def test_plat_public_api_error_fixture_validates_and_contains_no_secret_values() -> None:
    fixture = valid_plat_public_api_error_fixture_v1()

    validate_plat_public_api_error_v1(fixture)

    assert not _contains_forbidden_fixture_data(fixture)


def test_plat_public_api_envelope_fixture_validates_and_uses_public_object_ref() -> None:
    fixture = valid_plat_public_api_envelope_fixture_v1()

    validate_plat_public_api_envelope_v1(fixture)

    assert fixture["object_kind"] == "public_element"
    assert fixture["object_ref"] == "public_element_ref_demo_001"
    assert "run_manifest" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_plat_public_api_result_fixture_validates_and_contains_no_runtime_payloads() -> None:
    fixture = valid_plat_public_api_result_fixture_v1()

    validate_plat_public_api_result_v1(fixture)

    assert fixture["status"] == "success"
    assert not _contains_forbidden_fixture_data(fixture)
