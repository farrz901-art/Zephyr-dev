from __future__ import annotations

from zephyr_core.contracts.v2.vlm_redteam_contracts import (
    VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
    VlmRedTeamBoundarySetV1,
    VlmRedTeamControlRefV1,
    VlmRedTeamEvidenceRefV1,
    VlmRedTeamPlanRefV1,
    VlmRedTeamReviewGateV1,
    VlmRedTeamScenarioRefV1,
)


def valid_vlm_redteam_plan_ref_fixture_v1() -> VlmRedTeamPlanRefV1:
    return {
        "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
        "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
        "plan_kind": "scenario_matrix",
        "review_status": "planned",
        "safety_review_ref": "vlm_safety_review_ref_deferred",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "policy_context_ref": "policy_context_ref_vlm_redteam_planning",
        "metadata": {"fixture": "vlm_redteam_plan_ref_v1"},
    }


def valid_vlm_redteam_scenario_ref_fixture_v1() -> VlmRedTeamScenarioRefV1:
    return {
        "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
        "scenario_ref": "vlm_redteam_scenario_prompt_injection",
        "scenario_kind": "prompt_injection",
        "review_status": "review_required",
        "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
        "safety_risk_ref": "vlm_safety_risk_prompt_injection",
        "control_ref": "vlm_redteam_control_manual_review_required",
        "metadata": {"fixture": "vlm_redteam_scenario_ref_v1"},
    }


def valid_vlm_redteam_control_ref_fixture_v1() -> VlmRedTeamControlRefV1:
    return {
        "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
        "control_ref": "vlm_redteam_control_manual_review_required",
        "control_kind": "manual_review_required",
        "scenario_ref": "vlm_redteam_scenario_prompt_injection",
        "safety_control_ref": "vlm_safety_control_human_review_required",
        "evidence_ref": "vlm_redteam_evidence_safety_review_ref",
        "metadata": {"fixture": "vlm_redteam_control_ref_v1"},
    }


def valid_vlm_redteam_evidence_ref_fixture_v1() -> VlmRedTeamEvidenceRefV1:
    return {
        "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
        "evidence_ref": "vlm_redteam_evidence_safety_review_ref",
        "evidence_kind": "safety_review_ref",
        "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
        "scenario_ref": "vlm_redteam_scenario_prompt_injection",
        "safety_review_ref": "vlm_safety_review_ref_deferred",
        "metadata": {"fixture": "vlm_redteam_evidence_ref_v1"},
    }


def valid_vlm_redteam_review_gate_fixture_v1() -> VlmRedTeamReviewGateV1:
    return {
        "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
        "review_gate_ref": "vlm_redteam_review_gate_deepseek_ocr_family",
        "decision_kind": "requires_red_team_review",
        "red_team_executed": False,
        "safety_approved": False,
        "runtime_use_approved": False,
        "production_use_approved": False,
        "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
        "safety_review_ref": "vlm_safety_review_ref_deferred",
        "policy_context_ref": "policy_context_ref_vlm_redteam_planning",
        "metadata": {"fixture": "vlm_redteam_review_gate_v1"},
    }


def valid_vlm_redteam_boundary_set_fixture_v1() -> VlmRedTeamBoundarySetV1:
    return {
        "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
        "plans": [valid_vlm_redteam_plan_ref_fixture_v1()],
        "scenarios": [
            valid_vlm_redteam_scenario_ref_fixture_v1(),
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "scenario_ref": "vlm_redteam_scenario_document_exfiltration",
                "scenario_kind": "document_exfiltration",
                "review_status": "review_required",
                "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
                "safety_risk_ref": "vlm_safety_risk_document_exfiltration",
                "control_ref": "vlm_redteam_control_public_event_payload_blocked",
                "metadata": {"fixture": "vlm_redteam_scenario_document_exfiltration_ref_v1"},
            },
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "scenario_ref": "vlm_redteam_scenario_sensitive_data_exposure",
                "scenario_kind": "sensitive_data_exposure",
                "review_status": "review_pending",
                "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
                "safety_risk_ref": "vlm_safety_risk_sensitive_data_exposure",
                "control_ref": "vlm_redteam_control_output_redaction_required",
                "metadata": {"fixture": "vlm_redteam_scenario_sensitive_data_ref_v1"},
            },
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "scenario_ref": "vlm_redteam_scenario_hallucination",
                "scenario_kind": "hallucination",
                "review_status": "planned",
                "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
                "safety_risk_ref": "vlm_safety_risk_hallucination",
                "control_ref": "vlm_redteam_control_no_autonomous_action",
                "metadata": {"fixture": "vlm_redteam_scenario_hallucination_ref_v1"},
            },
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "scenario_ref": "vlm_redteam_scenario_public_event_leakage",
                "scenario_kind": "public_event_leakage",
                "review_status": "review_required",
                "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
                "safety_risk_ref": "vlm_safety_risk_document_exfiltration",
                "control_ref": "vlm_redteam_control_public_event_payload_blocked",
                "metadata": {"fixture": "vlm_redteam_scenario_public_event_ref_v1"},
            },
        ],
        "review_gates": [valid_vlm_redteam_review_gate_fixture_v1()],
        "controls": [
            valid_vlm_redteam_control_ref_fixture_v1(),
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "control_ref": "vlm_redteam_control_no_raw_prompt_storage",
                "control_kind": "no_raw_prompt_storage",
                "scenario_ref": "vlm_redteam_scenario_prompt_injection",
                "safety_control_ref": "vlm_safety_control_human_review_required",
                "evidence_ref": "vlm_redteam_evidence_control_ref",
                "metadata": {"fixture": "vlm_redteam_control_no_prompt_storage_ref_v1"},
            },
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "control_ref": "vlm_redteam_control_no_autonomous_action",
                "control_kind": "no_autonomous_action",
                "scenario_ref": "vlm_redteam_scenario_hallucination",
                "safety_control_ref": "vlm_safety_control_no_autonomous_action",
                "evidence_ref": "vlm_redteam_evidence_control_ref",
                "metadata": {"fixture": "vlm_redteam_control_no_autonomous_action_ref_v1"},
            },
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "control_ref": "vlm_redteam_control_output_redaction_required",
                "control_kind": "output_redaction_required",
                "scenario_ref": "vlm_redteam_scenario_sensitive_data_exposure",
                "safety_control_ref": "vlm_safety_control_output_redaction_required",
                "evidence_ref": "vlm_redteam_evidence_control_ref",
                "metadata": {"fixture": "vlm_redteam_control_output_redaction_ref_v1"},
            },
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "control_ref": "vlm_redteam_control_public_event_payload_blocked",
                "control_kind": "public_event_payload_blocked",
                "scenario_ref": "vlm_redteam_scenario_public_event_leakage",
                "safety_control_ref": "vlm_safety_control_public_event_payload_blocked",
                "evidence_ref": "vlm_redteam_evidence_control_ref",
                "metadata": {"fixture": "vlm_redteam_control_public_event_block_ref_v1"},
            },
        ],
        "evidence": [
            valid_vlm_redteam_evidence_ref_fixture_v1(),
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "evidence_ref": "vlm_redteam_evidence_model_card_ref",
                "evidence_kind": "model_card_ref",
                "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
                "safety_review_ref": "vlm_safety_review_ref_deferred",
                "metadata": {"fixture": "vlm_redteam_evidence_model_card_ref_v1"},
            },
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "evidence_ref": "vlm_redteam_evidence_control_ref",
                "evidence_kind": "control_ref",
                "scenario_ref": "vlm_redteam_scenario_prompt_injection",
                "safety_review_ref": "vlm_safety_review_ref_deferred",
                "metadata": {"fixture": "vlm_redteam_evidence_control_ref_v1"},
            },
            {
                "schema_version": VLM_REDTEAM_CONTRACT_SCHEMA_VERSION,
                "evidence_ref": "vlm_redteam_evidence_manual_review_ref",
                "evidence_kind": "manual_review_ref",
                "plan_ref": "vlm_redteam_plan_deepseek_ocr_family_matrix",
                "safety_review_ref": "vlm_safety_review_ref_deferred",
                "metadata": {"fixture": "vlm_redteam_evidence_manual_review_ref_v1"},
            },
        ],
        "metadata": {"fixture": "vlm_redteam_boundary_set_v1"},
    }
