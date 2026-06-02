from __future__ import annotations

from zephyr_core.contracts.v2.platform_credential_secret_contracts import (
    PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
    PlatCredentialBindingRefV1,
    PlatCredentialReferenceSetV1,
    PlatCredentialRefV1,
    PlatCredentialRequirementRefV1,
    PlatSecretRefV1,
)


def valid_plat_secret_ref_fixture_v1() -> PlatSecretRefV1:
    return {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "secret_ref": "secret_ref_source_demo_001",
        "secret_ref_kind": "external_secret_ref",
        "resolution_boundary": "not_resolved_by_kernel",
        "display_name": "Source secret reference",
        "owner_ref": "workspace_ref_local",
        "workspace_ref": "workspace_ref_local",
        "external_secret_ref": "external_secret_ref_source_demo_001",
        "rotation_ref": "rotation_ref_source_demo_001",
        "surface": "sdk",
        "metadata": {"fixture": "plat_secret_ref_v1"},
    }


def valid_plat_credential_ref_fixture_v1() -> PlatCredentialRefV1:
    return {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "credential_ref": "credential_ref_source_demo_001",
        "credential_kind": "source_credential",
        "usage": "source_read",
        "status": "referenced",
        "display_name": "Source credential reference",
        "owner_ref": "workspace_ref_local",
        "workspace_ref": "workspace_ref_local",
        "policy_context_ref": "policy_context_ref_local",
        "secret_refs": ["secret_ref_source_demo_001"],
        "surface": "sdk",
        "metadata": {"fixture": "plat_credential_ref_v1"},
    }


def valid_plat_credential_binding_ref_fixture_v1() -> PlatCredentialBindingRefV1:
    return {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "binding_id": "credential_binding_ref_demo_001",
        "target_kind": "source",
        "target_ref": "source_ref_demo_001",
        "credential_ref": "credential_ref_source_demo_001",
        "usage": "source_read",
        "policy_requirement_ref": "policy_requirement_ref_demo_001",
        "workspace_ref": "workspace_ref_local",
        "actor_ref": "actor_ref_local_operator",
        "metadata": {"fixture": "plat_credential_binding_ref_v1"},
    }


def valid_plat_credential_requirement_ref_fixture_v1() -> PlatCredentialRequirementRefV1:
    return {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "requirement_id": "credential_requirement_ref_demo_001",
        "requirement_kind": "credential_required",
        "target_kind": "source",
        "target_ref": "source_ref_demo_001",
        "credential_ref": "credential_ref_source_demo_001",
        "secret_ref": "secret_ref_source_demo_001",
        "policy_requirement_ref": "policy_requirement_ref_demo_001",
        "policy_context_ref": "policy_context_ref_local",
        "actor_ref": "actor_ref_local_operator",
        "workspace_ref": "workspace_ref_local",
        "reason": "Public credential reference fixture",
        "metadata": {"fixture": "plat_credential_requirement_ref_v1"},
    }


def valid_plat_credential_reference_set_fixture_v1() -> PlatCredentialReferenceSetV1:
    return {
        "schema_version": PLATFORM_CREDENTIAL_SECRET_CONTRACT_SCHEMA_VERSION,
        "reference_set_id": "credential_reference_set_demo_001",
        "credentials": [valid_plat_credential_ref_fixture_v1()],
        "secrets": [valid_plat_secret_ref_fixture_v1()],
        "bindings": [valid_plat_credential_binding_ref_fixture_v1()],
        "requirements": [valid_plat_credential_requirement_ref_fixture_v1()],
        "metadata": {"fixture": "plat_credential_reference_set_v1"},
    }
