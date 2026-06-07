from __future__ import annotations

from zephyr_core.contracts.v2.vlm_provider_contracts import (
    VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
    VlmArtifactRefV1,
    VlmBoundarySetV1,
    VlmCapabilityRefV1,
    VlmInvocationPolicyRefV1,
    VlmProviderGateV1,
    VlmProviderRefV1,
    VlmRuntimeProfileRefV1,
)


def valid_vlm_provider_ref_fixture_v1() -> VlmProviderRefV1:
    return {
        "schema_version": VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "vlm_provider_ref": "vlm_provider_ref_local_mock",
        "provider_kind": "mock",
        "provider_line": "local_document_vlm",
        "status": "planned",
        "display_name": "Local mock document VLM boundary",
        "provider_family_ref": "vlm_provider_family_local_mock",
        "default_runtime_profile_ref": "vlm_runtime_profile_local_cpu",
        "credential_ref": "credential_ref_not_required",
        "policy_context_ref": "policy_context_ref_vlm_local_first",
        "workspace_ref": "workspace_ref_local",
        "actor_ref": "actor_ref_operator",
        "metadata": {"fixture": "vlm_provider_ref_v1"},
    }


def valid_vlm_runtime_profile_ref_fixture_v1() -> VlmRuntimeProfileRefV1:
    return {
        "schema_version": VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "runtime_profile_ref": "vlm_runtime_profile_local_cpu",
        "runtime_profile": "local_cpu",
        "network_allowed_by_default": False,
        "requires_provider_gate": False,
        "resource_profile_ref": "resource_profile_ref_local_cpu_boundary",
        "metadata": {"fixture": "vlm_runtime_profile_ref_v1"},
    }


def valid_vlm_remote_runtime_profile_ref_fixture_v1() -> VlmRuntimeProfileRefV1:
    return {
        "schema_version": VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "runtime_profile_ref": "vlm_runtime_profile_remote_api_disabled",
        "runtime_profile": "remote_api",
        "network_allowed_by_default": False,
        "requires_provider_gate": True,
        "worker_profile_ref": "worker_profile_ref_remote_disabled_boundary",
        "metadata": {"fixture": "vlm_remote_runtime_profile_ref_v1"},
    }


def valid_vlm_capability_ref_fixture_v1() -> VlmCapabilityRefV1:
    return {
        "schema_version": VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "capability_ref": "vlm_capability_document_understanding_mock",
        "vlm_provider_ref": "vlm_provider_ref_local_mock",
        "capability_kind": "document_understanding",
        "input_surfaces": ["document_ref", "page_image_ref", "ocr_result_ref"],
        "output_surfaces": ["document_understanding_ref", "vlm_result_ref", "artifact_ref"],
        "runtime_profile_refs": ["vlm_runtime_profile_local_cpu"],
        "model_ref": "vlm_model_ref_local_mock_boundary",
        "artifact_refs": ["vlm_artifact_provider_manifest_mock"],
        "metadata": {"fixture": "vlm_capability_ref_v1"},
    }


def valid_vlm_provider_gate_fixture_v1() -> VlmProviderGateV1:
    return {
        "schema_version": VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "gate_ref": "vlm_provider_gate_remote_disabled",
        "vlm_provider_ref": "vlm_provider_ref_local_mock",
        "gate_mode": "explicit_enable_required",
        "live_calls_allowed_by_default": False,
        "runtime_profile_ref": "vlm_runtime_profile_remote_api_disabled",
        "credential_ref": "credential_ref_remote_disabled_boundary",
        "policy_context_ref": "policy_context_ref_no_default_remote",
        "approval_ref": "approval_ref_required_for_live_vlm_provider",
        "metadata": {"fixture": "vlm_provider_gate_v1"},
    }


def valid_vlm_invocation_policy_ref_fixture_v1() -> VlmInvocationPolicyRefV1:
    return {
        "schema_version": VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "invocation_policy_ref": "vlm_invocation_policy_no_default_remote",
        "policy_kind": "explicit_live_gate_required",
        "default_remote_allowed": False,
        "provider_gate_ref": "vlm_provider_gate_remote_disabled",
        "runtime_profile_ref": "vlm_runtime_profile_remote_api_disabled",
        "credential_ref": "credential_ref_remote_disabled_boundary",
        "policy_context_ref": "policy_context_ref_no_default_remote",
        "metadata": {"fixture": "vlm_invocation_policy_ref_v1"},
    }


def valid_vlm_artifact_ref_fixture_v1() -> VlmArtifactRefV1:
    return {
        "schema_version": VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": "vlm_artifact_provider_manifest_mock",
        "artifact_kind": "vlm_provider_manifest_ref",
        "vlm_provider_ref": "vlm_provider_ref_local_mock",
        "model_ref": "vlm_model_ref_local_mock_boundary",
        "runtime_profile_ref": "vlm_runtime_profile_local_cpu",
        "sha256": "d" * 64,
        "size_bytes": 512,
        "metadata": {"fixture": "vlm_artifact_ref_v1"},
    }


def valid_vlm_boundary_set_fixture_v1() -> VlmBoundarySetV1:
    return {
        "schema_version": VLM_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider": valid_vlm_provider_ref_fixture_v1(),
        "runtime_profiles": [
            valid_vlm_runtime_profile_ref_fixture_v1(),
            valid_vlm_remote_runtime_profile_ref_fixture_v1(),
        ],
        "capabilities": [valid_vlm_capability_ref_fixture_v1()],
        "provider_gates": [valid_vlm_provider_gate_fixture_v1()],
        "invocation_policies": [valid_vlm_invocation_policy_ref_fixture_v1()],
        "artifacts": [valid_vlm_artifact_ref_fixture_v1()],
        "metadata": {"fixture": "vlm_boundary_set_v1"},
    }
