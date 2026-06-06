from __future__ import annotations

from zephyr_core.contracts.v2.model_provider_contracts import (
    MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
    ModelArtifactRefV1,
    ModelCapabilityRefV1,
    ModelInvocationPolicyRefV1,
    ModelLiveProviderGateV1,
    ModelProviderBoundarySetV1,
    ModelProviderRefV1,
    ModelRuntimeProfileRefV1,
)


def valid_model_provider_ref_fixture_v1() -> ModelProviderRefV1:
    return {
        "schema_version": MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider_ref": "model_provider_ref_local_mock",
        "provider_kind": "mock",
        "provider_line": "model",
        "status": "planned",
        "display_name": "Local mock model provider boundary",
        "provider_family_ref": "model_provider_family_local_mock",
        "default_runtime_profile_ref": "model_runtime_profile_local_cpu",
        "credential_ref": "credential_ref_not_required",
        "policy_context_ref": "policy_context_ref_model_local_first",
        "workspace_ref": "workspace_ref_local",
        "actor_ref": "actor_ref_operator",
        "metadata": {"fixture": "model_provider_ref_v1"},
    }


def valid_model_runtime_profile_ref_fixture_v1() -> ModelRuntimeProfileRefV1:
    return {
        "schema_version": MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "runtime_profile_ref": "model_runtime_profile_local_cpu",
        "runtime_profile": "local_cpu",
        "network_allowed_by_default": False,
        "requires_live_provider_gate": False,
        "resource_profile_ref": "resource_profile_ref_local_cpu_boundary",
        "metadata": {"fixture": "model_runtime_profile_ref_v1"},
    }


def valid_model_remote_runtime_profile_ref_fixture_v1() -> ModelRuntimeProfileRefV1:
    return {
        "schema_version": MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "runtime_profile_ref": "model_runtime_profile_remote_api_disabled",
        "runtime_profile": "remote_api",
        "network_allowed_by_default": False,
        "requires_live_provider_gate": True,
        "remote_profile_ref": "remote_profile_ref_disabled_boundary",
        "metadata": {"fixture": "model_remote_runtime_profile_ref_v1"},
    }


def valid_model_capability_ref_fixture_v1() -> ModelCapabilityRefV1:
    return {
        "schema_version": MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "capability_ref": "model_capability_text_generation_mock",
        "provider_ref": "model_provider_ref_local_mock",
        "capability_kind": "text_generation",
        "input_surfaces": ["text", "it_vector_handoff_ref"],
        "output_surfaces": ["text", "artifact_ref"],
        "runtime_profile_refs": ["model_runtime_profile_local_cpu"],
        "model_ref": "model_ref_local_mock_boundary",
        "model_family_ref": "model_family_ref_local_mock_boundary",
        "artifact_refs": ["model_artifact_provider_manifest_mock"],
        "metadata": {"fixture": "model_capability_ref_v1"},
    }


def valid_model_live_provider_gate_fixture_v1() -> ModelLiveProviderGateV1:
    return {
        "schema_version": MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "gate_ref": "model_live_gate_remote_disabled",
        "provider_ref": "model_provider_ref_local_mock",
        "gate_mode": "explicit_enable_required",
        "live_calls_allowed_by_default": False,
        "runtime_profile_ref": "model_runtime_profile_remote_api_disabled",
        "credential_ref": "credential_ref_remote_disabled_boundary",
        "policy_context_ref": "policy_context_ref_no_default_remote",
        "approval_ref": "approval_ref_required_for_live_provider",
        "metadata": {"fixture": "model_live_provider_gate_v1"},
    }


def valid_model_invocation_policy_ref_fixture_v1() -> ModelInvocationPolicyRefV1:
    return {
        "schema_version": MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "invocation_policy_ref": "model_invocation_policy_no_default_remote",
        "policy_kind": "explicit_live_gate_required",
        "default_remote_allowed": False,
        "live_provider_gate_ref": "model_live_gate_remote_disabled",
        "runtime_profile_ref": "model_runtime_profile_remote_api_disabled",
        "credential_ref": "credential_ref_remote_disabled_boundary",
        "policy_context_ref": "policy_context_ref_no_default_remote",
        "metadata": {"fixture": "model_invocation_policy_ref_v1"},
    }


def valid_model_artifact_ref_fixture_v1() -> ModelArtifactRefV1:
    return {
        "schema_version": MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": "model_artifact_provider_manifest_mock",
        "artifact_kind": "provider_manifest_ref",
        "provider_ref": "model_provider_ref_local_mock",
        "model_ref": "model_ref_local_mock_boundary",
        "runtime_profile_ref": "model_runtime_profile_local_cpu",
        "sha256": "b" * 64,
        "size_bytes": 512,
        "metadata": {"fixture": "model_artifact_ref_v1"},
    }


def valid_model_provider_boundary_set_fixture_v1() -> ModelProviderBoundarySetV1:
    return {
        "schema_version": MODEL_PROVIDER_CONTRACT_SCHEMA_VERSION,
        "provider": valid_model_provider_ref_fixture_v1(),
        "runtime_profiles": [
            valid_model_runtime_profile_ref_fixture_v1(),
            valid_model_remote_runtime_profile_ref_fixture_v1(),
        ],
        "capabilities": [valid_model_capability_ref_fixture_v1()],
        "live_provider_gates": [valid_model_live_provider_gate_fixture_v1()],
        "invocation_policies": [valid_model_invocation_policy_ref_fixture_v1()],
        "artifacts": [valid_model_artifact_ref_fixture_v1()],
        "metadata": {"fixture": "model_provider_boundary_set_v1"},
    }
