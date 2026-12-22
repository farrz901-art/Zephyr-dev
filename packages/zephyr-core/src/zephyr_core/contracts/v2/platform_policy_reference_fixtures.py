from __future__ import annotations

from zephyr_core.contracts.v2.platform_policy_reference_contracts import (
    PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
    PlatPolicyBoundObjectRefV1,
    PlatPolicyDecisionRefV1,
    PlatPolicyReferenceSetV1,
    PlatPolicyRequirementRefV1,
    PlatShellPolicyRefV1,
)


def valid_plat_shell_policy_ref_fixture_v1() -> PlatShellPolicyRefV1:
    return {
        "schema_version": PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
        "policy_ref": "policy_ref_access_demo_001",
        "policy_kind": "access_policy",
        "display_name": "Access policy reference",
        "version_ref": "policy_version_ref_demo_001",
        "owner_ref": "workspace_ref_local",
        "surface": "sdk",
        "metadata": {"fixture": "plat_shell_policy_ref_v1"},
    }


def valid_plat_policy_bound_object_ref_fixture_v1() -> PlatPolicyBoundObjectRefV1:
    return {
        "object_kind": "job",
        "object_ref": "job_ref_demo_001",
        "display_name": "Public job policy target",
        "metadata": {"fixture": "plat_policy_bound_object_ref_v1"},
    }


def valid_plat_policy_requirement_ref_fixture_v1() -> PlatPolicyRequirementRefV1:
    return {
        "schema_version": PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
        "requirement_id": "policy_requirement_ref_demo_001",
        "requirement_kind": "preflight_required",
        "target": valid_plat_policy_bound_object_ref_fixture_v1(),
        "policy_ref": "policy_ref_access_demo_001",
        "policy_context_ref": "policy_context_ref_local",
        "actor_ref": "actor_ref_local_operator",
        "workspace_ref": "workspace_ref_local",
        "credential_ref": "credential_ref_demo",
        "external_secret_ref": "external_secret_ref_demo",
        "reason": "Public shell policy reference fixture",
        "metadata": {"fixture": "plat_policy_requirement_ref_v1"},
    }


def valid_plat_policy_decision_ref_fixture_v1() -> PlatPolicyDecisionRefV1:
    return {
        "schema_version": PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
        "decision_ref": "policy_decision_ref_demo_001",
        "status": "referenced",
        "requirement_ref": "policy_requirement_ref_demo_001",
        "policy_ref": "policy_ref_access_demo_001",
        "policy_context_ref": "policy_context_ref_local",
        "decided_at_utc": "2026-02-01T00:00:00Z",
        "expires_at_utc": "2026-02-02T00:00:00Z",
        "metadata": {"fixture": "plat_policy_decision_ref_v1"},
    }


def valid_plat_policy_reference_set_fixture_v1() -> PlatPolicyReferenceSetV1:
    return {
        "schema_version": PLATFORM_POLICY_REFERENCE_CONTRACT_SCHEMA_VERSION,
        "reference_set_id": "policy_reference_set_demo_001",
        "policies": [valid_plat_shell_policy_ref_fixture_v1()],
        "requirements": [valid_plat_policy_requirement_ref_fixture_v1()],
        "decisions": [valid_plat_policy_decision_ref_fixture_v1()],
        "metadata": {"fixture": "plat_policy_reference_set_v1"},
    }
