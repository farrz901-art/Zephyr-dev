from __future__ import annotations

from zephyr_core.contracts.v2.vlm_license_contracts import (
    VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
    VlmLicenseBoundarySetV1,
    VlmLicenseObligationRefV1,
    VlmLicenseReferenceRefV1,
    VlmLicenseReviewGateV1,
    VlmLicenseRiskNoteRefV1,
)


def valid_vlm_license_reference_ref_fixture_v1() -> VlmLicenseReferenceRefV1:
    return {
        "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
        "license_ref": "vlm_license_ref_deepseek_ocr_mit",
        "license_family": "mit",
        "source_kind": "repo_license_file",
        "review_status": "review_required",
        "repository_ref": "vlm_repo_ref_deepseek_ocr",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "source_ref": "license_source_ref_repo_observation",
        "observed_license_id_ref": "MIT",
        "metadata": {"fixture": "vlm_license_reference_ref_v1"},
    }


def valid_vlm_license_reference_ref_ocr2_fixture_v1() -> VlmLicenseReferenceRefV1:
    return {
        "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
        "license_ref": "vlm_license_ref_deepseek_ocr_2_apache_2_0",
        "license_family": "apache_2_0",
        "source_kind": "repo_license_file",
        "review_status": "review_required",
        "repository_ref": "vlm_repo_ref_deepseek_ocr_2",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "source_ref": "license_source_ref_repo_observation_ocr2",
        "observed_license_id_ref": "Apache-2.0",
        "metadata": {"fixture": "vlm_license_reference_ref_ocr2_v1"},
    }


def valid_vlm_license_obligation_ref_fixture_v1() -> VlmLicenseObligationRefV1:
    return {
        "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
        "obligation_ref": "vlm_license_obligation_preserve_notice",
        "license_ref": "vlm_license_ref_deepseek_ocr_mit",
        "obligation_kind": "preserve_copyright_notice",
        "evidence_ref": "license_observation_ref_mit",
        "metadata": {"fixture": "vlm_license_obligation_ref_v1"},
    }


def valid_vlm_license_risk_note_ref_fixture_v1() -> VlmLicenseRiskNoteRefV1:
    return {
        "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
        "risk_note_ref": "vlm_license_risk_commercial_use_review_required",
        "license_ref": "vlm_license_ref_deepseek_ocr_mit",
        "risk_kind": "commercial_use_review_required",
        "severity_ref": "severity_ref_review_required",
        "evidence_ref": "license_observation_ref_mit",
        "metadata": {"fixture": "vlm_license_risk_note_ref_v1"},
    }


def valid_vlm_license_review_gate_fixture_v1() -> VlmLicenseReviewGateV1:
    return {
        "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
        "review_gate_ref": "vlm_license_review_gate_deepseek_ocr_mit",
        "license_ref": "vlm_license_ref_deepseek_ocr_mit",
        "decision_kind": "requires_legal_review",
        "license_approved": False,
        "commercial_use_approved": False,
        "reviewer_ref": "reviewer_ref_deferred",
        "policy_context_ref": "policy_context_ref_vlm_license_review",
        "legal_review_ref": "legal_review_ref_deferred",
        "safety_review_ref": "safety_review_ref_deferred",
        "metadata": {"fixture": "vlm_license_review_gate_v1"},
    }


def valid_vlm_license_boundary_set_fixture_v1() -> VlmLicenseBoundarySetV1:
    return {
        "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
        "license_references": [
            valid_vlm_license_reference_ref_fixture_v1(),
            valid_vlm_license_reference_ref_ocr2_fixture_v1(),
        ],
        "review_gates": [
            valid_vlm_license_review_gate_fixture_v1(),
            {
                "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
                "review_gate_ref": "vlm_license_review_gate_deepseek_ocr_2_apache_2_0",
                "license_ref": "vlm_license_ref_deepseek_ocr_2_apache_2_0",
                "decision_kind": "requires_legal_review",
                "license_approved": False,
                "commercial_use_approved": False,
                "legal_review_ref": "legal_review_ref_deferred_ocr2",
                "safety_review_ref": "safety_review_ref_deferred_ocr2",
                "metadata": {"fixture": "vlm_license_review_gate_ocr2_v1"},
            },
        ],
        "obligations": [
            valid_vlm_license_obligation_ref_fixture_v1(),
            {
                "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
                "obligation_ref": "vlm_license_obligation_preserve_license_text",
                "license_ref": "vlm_license_ref_deepseek_ocr_mit",
                "obligation_kind": "preserve_license_text",
                "evidence_ref": "license_observation_ref_mit",
                "metadata": {"fixture": "vlm_license_obligation_preserve_text_ref_v1"},
            },
            {
                "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
                "obligation_ref": "vlm_license_obligation_include_notice_file",
                "license_ref": "vlm_license_ref_deepseek_ocr_2_apache_2_0",
                "obligation_kind": "include_notice_file",
                "evidence_ref": "license_observation_ref_apache_2_0",
                "metadata": {"fixture": "vlm_license_obligation_notice_file_ref_v1"},
            },
        ],
        "risk_notes": [
            {
                "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
                "risk_note_ref": "vlm_license_risk_license_text_unreviewed",
                "license_ref": "vlm_license_ref_deepseek_ocr_mit",
                "risk_kind": "license_text_unreviewed",
                "severity_ref": "severity_ref_review_required",
                "evidence_ref": "license_observation_ref_mit",
                "metadata": {"fixture": "vlm_license_risk_text_unreviewed_ref_v1"},
            },
            {
                "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
                "risk_note_ref": "vlm_license_risk_model_weights_terms_unclear",
                "license_ref": "vlm_license_ref_deepseek_ocr_mit",
                "risk_kind": "model_weights_terms_unclear",
                "severity_ref": "severity_ref_review_required",
                "evidence_ref": "license_observation_ref_mit",
                "metadata": {"fixture": "vlm_license_risk_weights_terms_ref_v1"},
            },
            {
                "schema_version": VLM_LICENSE_CONTRACT_SCHEMA_VERSION,
                "risk_note_ref": "vlm_license_risk_dependency_terms_unknown",
                "license_ref": "vlm_license_ref_deepseek_ocr_2_apache_2_0",
                "risk_kind": "third_party_dependency_terms_unknown",
                "severity_ref": "severity_ref_review_required",
                "evidence_ref": "license_observation_ref_apache_2_0",
                "metadata": {"fixture": "vlm_license_risk_dependency_terms_ref_v1"},
            },
            valid_vlm_license_risk_note_ref_fixture_v1(),
        ],
        "metadata": {"fixture": "vlm_license_boundary_set_v1"},
    }
