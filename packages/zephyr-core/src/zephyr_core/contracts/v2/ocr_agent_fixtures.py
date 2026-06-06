from __future__ import annotations

from zephyr_core.contracts.v2.ocr_agent_contracts import (
    OCR_AGENT_CONTRACT_SCHEMA_VERSION,
    OcrAgentRefV1,
    OcrArtifactRefV1,
    OcrBoundarySetV1,
    OcrCapabilityRefV1,
    OcrExecutionPolicyRefV1,
    OcrProviderGateV1,
    OcrRuntimeProfileRefV1,
)


def valid_ocr_agent_ref_fixture_v1() -> OcrAgentRefV1:
    return {
        "schema_version": OCR_AGENT_CONTRACT_SCHEMA_VERSION,
        "ocr_agent_ref": "ocr_agent_ref_local_mock",
        "agent_kind": "mock",
        "provider_line": "ocr_agent",
        "status": "planned",
        "display_name": "Local mock OCR agent boundary",
        "agent_family_ref": "ocr_agent_family_local_mock",
        "default_runtime_profile_ref": "ocr_runtime_profile_local_cpu",
        "credential_ref": "credential_ref_not_required",
        "policy_context_ref": "policy_context_ref_ocr_local_first",
        "workspace_ref": "workspace_ref_local",
        "actor_ref": "actor_ref_operator",
        "metadata": {"fixture": "ocr_agent_ref_v1"},
    }


def valid_ocr_runtime_profile_ref_fixture_v1() -> OcrRuntimeProfileRefV1:
    return {
        "schema_version": OCR_AGENT_CONTRACT_SCHEMA_VERSION,
        "runtime_profile_ref": "ocr_runtime_profile_local_cpu",
        "runtime_profile": "local_cpu",
        "network_allowed_by_default": False,
        "requires_provider_gate": False,
        "resource_profile_ref": "resource_profile_ref_local_cpu_boundary",
        "metadata": {"fixture": "ocr_runtime_profile_ref_v1"},
    }


def valid_ocr_remote_runtime_profile_ref_fixture_v1() -> OcrRuntimeProfileRefV1:
    return {
        "schema_version": OCR_AGENT_CONTRACT_SCHEMA_VERSION,
        "runtime_profile_ref": "ocr_runtime_profile_remote_api_disabled",
        "runtime_profile": "remote_api",
        "network_allowed_by_default": False,
        "requires_provider_gate": True,
        "worker_profile_ref": "worker_profile_ref_remote_disabled_boundary",
        "metadata": {"fixture": "ocr_remote_runtime_profile_ref_v1"},
    }


def valid_ocr_capability_ref_fixture_v1() -> OcrCapabilityRefV1:
    return {
        "schema_version": OCR_AGENT_CONTRACT_SCHEMA_VERSION,
        "capability_ref": "ocr_capability_document_ocr_mock",
        "ocr_agent_ref": "ocr_agent_ref_local_mock",
        "capability_kind": "document_ocr",
        "input_surfaces": ["document_ref", "page_image_ref"],
        "output_surfaces": ["ocr_text_ref", "layout_result_ref", "artifact_ref"],
        "runtime_profile_refs": ["ocr_runtime_profile_local_cpu"],
        "model_ref": "ocr_model_ref_local_mock_boundary",
        "artifact_refs": ["ocr_artifact_agent_manifest_mock"],
        "metadata": {"fixture": "ocr_capability_ref_v1"},
    }


def valid_ocr_provider_gate_fixture_v1() -> OcrProviderGateV1:
    return {
        "schema_version": OCR_AGENT_CONTRACT_SCHEMA_VERSION,
        "gate_ref": "ocr_provider_gate_remote_disabled",
        "ocr_agent_ref": "ocr_agent_ref_local_mock",
        "gate_mode": "explicit_enable_required",
        "live_calls_allowed_by_default": False,
        "runtime_profile_ref": "ocr_runtime_profile_remote_api_disabled",
        "credential_ref": "credential_ref_remote_disabled_boundary",
        "policy_context_ref": "policy_context_ref_no_default_remote",
        "approval_ref": "approval_ref_required_for_live_ocr_provider",
        "metadata": {"fixture": "ocr_provider_gate_v1"},
    }


def valid_ocr_execution_policy_ref_fixture_v1() -> OcrExecutionPolicyRefV1:
    return {
        "schema_version": OCR_AGENT_CONTRACT_SCHEMA_VERSION,
        "execution_policy_ref": "ocr_execution_policy_no_default_remote",
        "policy_kind": "explicit_live_gate_required",
        "default_remote_allowed": False,
        "provider_gate_ref": "ocr_provider_gate_remote_disabled",
        "runtime_profile_ref": "ocr_runtime_profile_remote_api_disabled",
        "credential_ref": "credential_ref_remote_disabled_boundary",
        "policy_context_ref": "policy_context_ref_no_default_remote",
        "metadata": {"fixture": "ocr_execution_policy_ref_v1"},
    }


def valid_ocr_artifact_ref_fixture_v1() -> OcrArtifactRefV1:
    return {
        "schema_version": OCR_AGENT_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": "ocr_artifact_agent_manifest_mock",
        "artifact_kind": "ocr_agent_manifest_ref",
        "ocr_agent_ref": "ocr_agent_ref_local_mock",
        "model_ref": "ocr_model_ref_local_mock_boundary",
        "runtime_profile_ref": "ocr_runtime_profile_local_cpu",
        "sha256": "c" * 64,
        "size_bytes": 512,
        "metadata": {"fixture": "ocr_artifact_ref_v1"},
    }


def valid_ocr_boundary_set_fixture_v1() -> OcrBoundarySetV1:
    return {
        "schema_version": OCR_AGENT_CONTRACT_SCHEMA_VERSION,
        "agent": valid_ocr_agent_ref_fixture_v1(),
        "runtime_profiles": [
            valid_ocr_runtime_profile_ref_fixture_v1(),
            valid_ocr_remote_runtime_profile_ref_fixture_v1(),
        ],
        "capabilities": [valid_ocr_capability_ref_fixture_v1()],
        "provider_gates": [valid_ocr_provider_gate_fixture_v1()],
        "execution_policies": [valid_ocr_execution_policy_ref_fixture_v1()],
        "artifacts": [valid_ocr_artifact_ref_fixture_v1()],
        "metadata": {"fixture": "ocr_boundary_set_v1"},
    }
