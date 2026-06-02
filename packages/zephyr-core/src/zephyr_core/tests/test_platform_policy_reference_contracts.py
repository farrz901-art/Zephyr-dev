from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from zephyr_core.contracts.v2 import (
    canonical_plat_policy_decision_ref_json_v1,
    canonical_plat_policy_reference_set_json_v1,
    canonical_plat_policy_requirement_ref_json_v1,
    canonical_plat_shell_policy_ref_json_v1,
    sha256_plat_policy_decision_ref_v1,
    sha256_plat_policy_reference_set_v1,
    sha256_plat_policy_requirement_ref_v1,
    sha256_plat_shell_policy_ref_v1,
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

pytestmark = [pytest.mark.contract]


def _policy_payload() -> dict[str, Any]:
    return dict(valid_plat_shell_policy_ref_fixture_v1())


def _target_payload() -> dict[str, Any]:
    return dict(valid_plat_policy_bound_object_ref_fixture_v1())


def _requirement_payload() -> dict[str, Any]:
    return dict(valid_plat_policy_requirement_ref_fixture_v1())


def _decision_payload() -> dict[str, Any]:
    return dict(valid_plat_policy_decision_ref_fixture_v1())


def _reference_set_payload() -> dict[str, Any]:
    return dict(valid_plat_policy_reference_set_fixture_v1())


def test_valid_policy_reference_fixtures_validate() -> None:
    assert validate_plat_shell_policy_ref_v1(_policy_payload())["policy_kind"] == "access_policy"
    assert validate_plat_policy_bound_object_ref_v1(_target_payload())["object_kind"] == "job"
    assert (
        validate_plat_policy_requirement_ref_v1(_requirement_payload())["requirement_kind"]
        == "preflight_required"
    )
    assert validate_plat_policy_decision_ref_v1(_decision_payload())["status"] == "referenced"
    assert (
        validate_plat_policy_reference_set_v1(_reference_set_payload())["reference_set_id"]
        == "policy_reference_set_demo_001"
    )


@pytest.mark.parametrize("field", ["policy_document", "policy_expression", "policy_rule"])
def test_shell_policy_ref_rejects_embedded_policy_payloads(field: str) -> None:
    payload = _policy_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="enforcement-owned"):
        validate_plat_shell_policy_ref_v1(payload)


@pytest.mark.parametrize("field", ["decision_payload", "enforcement_result"])
def test_requirement_ref_rejects_decision_and_enforcement_payloads(field: str) -> None:
    payload = _requirement_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="enforcement-owned"):
        validate_plat_policy_requirement_ref_v1(payload)


@pytest.mark.parametrize("field", ["allow", "deny", "decision_payload", "enforcement_result"])
def test_decision_ref_rejects_allow_deny_payload_fields(field: str) -> None:
    payload = _decision_payload()
    payload[field] = True

    with pytest.raises(ValueError, match="enforcement-owned"):
        validate_plat_policy_decision_ref_v1(payload)


def test_policy_metadata_rejects_machine_evidence_key() -> None:
    payload = _policy_payload()
    payload["metadata"] = {"diagnostics": {"status": "internal"}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_shell_policy_ref_v1(payload)


def test_requirement_metadata_rejects_nested_machine_evidence_key() -> None:
    payload = _requirement_payload()
    payload["metadata"] = {"nested": {"pipeline_result": {"ok": True}}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_policy_requirement_ref_v1(payload)


def test_decision_metadata_rejects_machine_evidence_key() -> None:
    payload = _decision_payload()
    payload["metadata"] = {"backend_request": {"url": "internal"}}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_policy_decision_ref_v1(payload)


@pytest.mark.parametrize("field", ["run_manifest", "artifact_registry", "backend_response"])
def test_policy_refs_reject_raw_machine_evidence_top_level_fields(field: str) -> None:
    payload = _policy_payload()
    payload[field] = {"internal": True}

    with pytest.raises(ValueError, match="Machine Evidence"):
        validate_plat_shell_policy_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["user", "account", "session", "auth", "rbac", "billing", "quota", "license", "hwid"],
)
def test_policy_requirement_rejects_shell_owned_fields(field: str) -> None:
    payload = _requirement_payload()
    payload[field] = {"id": f"{field}_demo"}

    with pytest.raises(ValueError, match="shell-owned"):
        validate_plat_policy_requirement_ref_v1(payload)


def test_reference_set_rejects_duplicate_policy_ref() -> None:
    payload = _reference_set_payload()
    duplicate = deepcopy(payload["policies"][0])
    payload["policies"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate policy_ref"):
        validate_plat_policy_reference_set_v1(payload)


def test_reference_set_rejects_duplicate_requirement_id() -> None:
    payload = _reference_set_payload()
    duplicate = deepcopy(payload["requirements"][0])
    payload["requirements"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate requirement_id"):
        validate_plat_policy_reference_set_v1(payload)


def test_reference_set_rejects_duplicate_decision_ref() -> None:
    payload = _reference_set_payload()
    duplicate = deepcopy(payload["decisions"][0])
    payload["decisions"].append(duplicate)

    with pytest.raises(ValueError, match="duplicate decision_ref"):
        validate_plat_policy_reference_set_v1(payload)


def test_reference_set_rejects_decision_requirement_ref_not_present() -> None:
    payload = _reference_set_payload()
    payload["decisions"][0]["requirement_ref"] = "policy_requirement_ref_missing"

    with pytest.raises(ValueError, match="requirement_ref values must exist"):
        validate_plat_policy_reference_set_v1(payload)


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    policy = _policy_payload()
    requirement = _requirement_payload()
    decision = _decision_payload()
    reference_set = _reference_set_payload()

    assert canonical_plat_shell_policy_ref_json_v1(policy) == (
        canonical_plat_shell_policy_ref_json_v1(deepcopy(policy))
    )
    assert canonical_plat_policy_requirement_ref_json_v1(requirement) == (
        canonical_plat_policy_requirement_ref_json_v1(deepcopy(requirement))
    )
    assert canonical_plat_policy_decision_ref_json_v1(decision) == (
        canonical_plat_policy_decision_ref_json_v1(deepcopy(decision))
    )
    assert canonical_plat_policy_reference_set_json_v1(reference_set) == (
        canonical_plat_policy_reference_set_json_v1(deepcopy(reference_set))
    )
    assert sha256_plat_shell_policy_ref_v1(policy) == (
        sha256_plat_shell_policy_ref_v1(deepcopy(policy))
    )
    assert sha256_plat_policy_requirement_ref_v1(requirement) == (
        sha256_plat_policy_requirement_ref_v1(deepcopy(requirement))
    )
    assert sha256_plat_policy_decision_ref_v1(decision) == (
        sha256_plat_policy_decision_ref_v1(deepcopy(decision))
    )
    assert sha256_plat_policy_reference_set_v1(reference_set) == (
        sha256_plat_policy_reference_set_v1(deepcopy(reference_set))
    )


def test_policy_decision_status_is_reference_status_only() -> None:
    decision = validate_plat_policy_decision_ref_v1(_decision_payload())

    assert decision["status"] == "referenced"
    assert "allow" not in decision
    assert "deny" not in decision
    assert "enforcement_result" not in decision
