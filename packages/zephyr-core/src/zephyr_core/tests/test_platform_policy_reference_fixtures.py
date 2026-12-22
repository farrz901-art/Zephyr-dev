from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    valid_plat_policy_bound_object_ref_fixture_v1,
    valid_plat_policy_decision_ref_fixture_v1,
    valid_plat_policy_reference_set_fixture_v1,
    valid_plat_policy_requirement_ref_fixture_v1,
    valid_plat_shell_policy_ref_fixture_v1,
    validate_plat_policy_bound_object_ref_v1,
    validate_plat_policy_decision_ref_v1,
    validate_plat_policy_reference_set_v1,
    validate_plat_policy_requirement_ref_v1,
    validate_plat_shell_policy_ref_v1,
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
    "run_lineage",
    "failure_classification",
    "retry_decision",
    "retry_plan",
    "destination_write_manifest",
    "destination_write_result",
    "diagnostics",
    "backend_request",
    "backend_response",
    "policy_document",
    "policy_expression",
    "policy_rule",
    "decision_payload",
    "enforcement_result",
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


def test_shell_policy_ref_fixture_validates_and_is_ref_only() -> None:
    fixture = valid_plat_shell_policy_ref_fixture_v1()

    validated = validate_plat_shell_policy_ref_v1(fixture)

    assert validated["policy_ref"] == "policy_ref_access_demo_001"
    assert "policy_document" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_policy_bound_object_ref_fixture_validates_and_targets_public_object_ref() -> None:
    fixture = valid_plat_policy_bound_object_ref_fixture_v1()

    validated = validate_plat_policy_bound_object_ref_v1(fixture)

    assert validated["object_kind"] == "job"
    assert validated["object_ref"] == "job_ref_demo_001"
    assert not _contains_forbidden_fixture_data(fixture)


def test_policy_requirement_ref_fixture_validates_and_uses_opaque_refs() -> None:
    fixture = valid_plat_policy_requirement_ref_fixture_v1()

    validated = validate_plat_policy_requirement_ref_v1(fixture)

    assert validated["policy_ref"] == "policy_ref_access_demo_001"
    assert validated.get("actor_ref") == "actor_ref_local_operator"
    assert "account" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_policy_decision_ref_fixture_validates_without_enforcement_payload() -> None:
    fixture = valid_plat_policy_decision_ref_fixture_v1()

    validated = validate_plat_policy_decision_ref_v1(fixture)

    assert validated["status"] == "referenced"
    assert "decision_payload" not in fixture
    assert "enforcement_result" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_policy_reference_set_fixture_validates_and_contains_refs_only() -> None:
    fixture = valid_plat_policy_reference_set_fixture_v1()

    validated = validate_plat_policy_reference_set_v1(fixture)

    assert len(validated["policies"]) == 1
    assert len(validated["requirements"]) == 1
    decisions = validated.get("decisions")
    assert decisions is not None
    assert len(decisions) == 1
    assert not _contains_forbidden_fixture_data(fixture)
