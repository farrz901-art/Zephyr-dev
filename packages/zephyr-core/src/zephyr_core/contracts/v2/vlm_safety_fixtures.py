from __future__ import annotations

from zephyr_core.contracts.v2.vlm_safety_contracts import (
    VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
    VlmSafetyBoundarySetV1,
    VlmSafetyControlRefV1,
    VlmSafetyEvidenceRefV1,
    VlmSafetyReviewGateV1,
    VlmSafetyReviewScopeRefV1,
    VlmSafetyRiskRefV1,
)


def valid_vlm_safety_risk_ref_fixture_v1() -> VlmSafetyRiskRefV1:
    return {
        "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
        "risk_ref": "vlm_safety_risk_hallucination",
        "risk_kind": "hallucination_risk",
        "review_status": "review_required",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "license_ref": "vlm_license_ref_deepseek_ocr_mit",
        "surface_ref": "vlm_safety_surface_local_document_vlm",
        "evidence_ref": "vlm_safety_evidence_model_card_ref",
        "metadata": {"fixture": "vlm_safety_risk_ref_v1"},
    }


def valid_vlm_safety_control_ref_fixture_v1() -> VlmSafetyControlRefV1:
    return {
        "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
        "control_ref": "vlm_safety_control_human_review_required",
        "control_kind": "human_review_required",
        "risk_ref": "vlm_safety_risk_hallucination",
        "evidence_ref": "vlm_safety_evidence_manual_review_ref",
        "metadata": {"fixture": "vlm_safety_control_ref_v1"},
    }


def valid_vlm_safety_evidence_ref_fixture_v1() -> VlmSafetyEvidenceRefV1:
    return {
        "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
        "evidence_ref": "vlm_safety_evidence_model_card_ref",
        "evidence_kind": "model_card_ref",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "license_ref": "vlm_license_ref_deepseek_ocr_mit",
        "policy_ref": "vlm_safety_policy_review_required",
        "metadata": {"fixture": "vlm_safety_evidence_ref_v1"},
    }


def valid_vlm_safety_review_scope_ref_fixture_v1() -> VlmSafetyReviewScopeRefV1:
    return {
        "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
        "scope_ref": "vlm_safety_scope_local_document_vlm",
        "surface_kind": "local_document_vlm",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "provider_ref": "vlm_provider_ref_deepseek_ocr_family_planning",
        "artifact_ref": "vlm_artifact_ref_document_understanding_boundary",
        "metadata": {"fixture": "vlm_safety_review_scope_ref_v1"},
    }


def valid_vlm_safety_review_gate_fixture_v1() -> VlmSafetyReviewGateV1:
    return {
        "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
        "review_gate_ref": "vlm_safety_review_gate_deepseek_ocr_family",
        "decision_kind": "requires_safety_review",
        "safety_approved": False,
        "runtime_use_approved": False,
        "production_use_approved": False,
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "license_review_ref": "vlm_license_review_gate_deepseek_ocr_mit",
        "safety_review_ref": "vlm_safety_review_ref_deferred",
        "policy_context_ref": "policy_context_ref_vlm_safety_review",
        "metadata": {"fixture": "vlm_safety_review_gate_v1"},
    }


def valid_vlm_safety_boundary_set_fixture_v1() -> VlmSafetyBoundarySetV1:
    return {
        "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
        "risks": [
            valid_vlm_safety_risk_ref_fixture_v1(),
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "risk_ref": "vlm_safety_risk_prompt_injection",
                "risk_kind": "prompt_injection_risk",
                "review_status": "review_required",
                "surface_ref": "vlm_safety_surface_document_understanding",
                "evidence_ref": "vlm_safety_evidence_safety_policy_ref",
                "metadata": {"fixture": "vlm_safety_risk_prompt_injection_ref_v1"},
            },
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "risk_ref": "vlm_safety_risk_document_exfiltration",
                "risk_kind": "document_exfiltration_risk",
                "review_status": "review_required",
                "surface_ref": "vlm_safety_surface_artifact_boundary",
                "evidence_ref": "vlm_safety_evidence_safety_policy_ref",
                "metadata": {"fixture": "vlm_safety_risk_document_exfiltration_ref_v1"},
            },
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "risk_ref": "vlm_safety_risk_sensitive_data_exposure",
                "risk_kind": "sensitive_data_exposure_risk",
                "review_status": "review_pending",
                "surface_ref": "vlm_safety_surface_artifact_boundary",
                "evidence_ref": "vlm_safety_evidence_manual_review_ref",
                "metadata": {"fixture": "vlm_safety_risk_sensitive_data_ref_v1"},
            },
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "risk_ref": "vlm_safety_risk_unverified_document_understanding",
                "risk_kind": "unverified_document_understanding_risk",
                "review_status": "review_required",
                "surface_ref": "vlm_safety_surface_document_understanding",
                "evidence_ref": "vlm_safety_evidence_model_card_ref",
                "metadata": {"fixture": "vlm_safety_risk_unverified_doc_ref_v1"},
            },
        ],
        "review_gates": [valid_vlm_safety_review_gate_fixture_v1()],
        "controls": [
            valid_vlm_safety_control_ref_fixture_v1(),
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "control_ref": "vlm_safety_control_no_autonomous_action",
                "control_kind": "no_autonomous_action",
                "risk_ref": "vlm_safety_risk_prompt_injection",
                "evidence_ref": "vlm_safety_evidence_safety_policy_ref",
                "metadata": {"fixture": "vlm_safety_control_no_autonomous_action_ref_v1"},
            },
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "control_ref": "vlm_safety_control_output_redaction_required",
                "control_kind": "output_redaction_required",
                "risk_ref": "vlm_safety_risk_sensitive_data_exposure",
                "evidence_ref": "vlm_safety_evidence_safety_policy_ref",
                "metadata": {"fixture": "vlm_safety_control_output_redaction_ref_v1"},
            },
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "control_ref": "vlm_safety_control_public_event_payload_blocked",
                "control_kind": "public_event_payload_blocked",
                "risk_ref": "vlm_safety_risk_document_exfiltration",
                "evidence_ref": "vlm_safety_evidence_safety_policy_ref",
                "metadata": {"fixture": "vlm_safety_control_public_event_block_ref_v1"},
            },
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "control_ref": "vlm_safety_control_prompt_injection_mitigation_required",
                "control_kind": "prompt_injection_mitigation_required",
                "risk_ref": "vlm_safety_risk_prompt_injection",
                "evidence_ref": "vlm_safety_evidence_manual_review_ref",
                "metadata": {"fixture": "vlm_safety_control_prompt_injection_ref_v1"},
            },
        ],
        "evidence": [
            valid_vlm_safety_evidence_ref_fixture_v1(),
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "evidence_ref": "vlm_safety_evidence_safety_policy_ref",
                "evidence_kind": "safety_policy_ref",
                "policy_ref": "vlm_safety_policy_review_required",
                "metadata": {"fixture": "vlm_safety_evidence_policy_ref_v1"},
            },
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "evidence_ref": "vlm_safety_evidence_manual_review_ref",
                "evidence_kind": "manual_review_ref",
                "policy_ref": "vlm_safety_manual_review_required",
                "metadata": {"fixture": "vlm_safety_evidence_manual_ref_v1"},
            },
            {
                "schema_version": VLM_SAFETY_CONTRACT_SCHEMA_VERSION,
                "evidence_ref": "vlm_safety_evidence_license_review_ref",
                "evidence_kind": "license_review_ref",
                "license_ref": "vlm_license_ref_deepseek_ocr_mit",
                "metadata": {"fixture": "vlm_safety_evidence_license_ref_v1"},
            },
        ],
        "scopes": [valid_vlm_safety_review_scope_ref_fixture_v1()],
        "metadata": {"fixture": "vlm_safety_boundary_set_v1"},
    }
