from __future__ import annotations

from zephyr_core.contracts.v2.vlm_modelcard_contracts import (
    VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
    VlmModelCapabilityClaimRefV1,
    VlmModelCardArtifactRefV1,
    VlmModelCardBoundarySetV1,
    VlmModelCardRefV1,
    VlmModelCardRiskNoteRefV1,
    VlmModelIdentityVerificationV1,
    VlmModelRepositoryRefV1,
)


def valid_vlm_model_repository_ref_fixture_v1() -> VlmModelRepositoryRefV1:
    return {
        "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
        "repository_ref": "vlm_repo_ref_deepseek_ocr",
        "provider_family": "deepseek_ocr_family",
        "source_kind": "github_repo",
        "verification_status": "verified_reference",
        "owner_ref": "repo_owner_ref_deepseek_ai",
        "repo_name_ref": "repo_name_ref_deepseek_ocr",
        "canonical_repo_ref": "deepseek-ai/DeepSeek-OCR",
        "paper_ref": "arxiv_2510_18234",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "metadata": {"fixture": "vlm_model_repository_ref_v1"},
    }


def valid_vlm_model_repository_ref_ocr2_fixture_v1() -> VlmModelRepositoryRefV1:
    return {
        "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
        "repository_ref": "vlm_repo_ref_deepseek_ocr_2",
        "provider_family": "deepseek_ocr_family",
        "source_kind": "github_repo",
        "verification_status": "verified_reference",
        "owner_ref": "repo_owner_ref_deepseek_ai",
        "repo_name_ref": "repo_name_ref_deepseek_ocr_2",
        "canonical_repo_ref": "deepseek-ai/DeepSeek-OCR-2",
        "paper_ref": "arxiv_2601_20552",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "metadata": {"fixture": "vlm_model_repository_ref_ocr2_v1"},
    }


def valid_vlm_model_card_ref_fixture_v1() -> VlmModelCardRefV1:
    return {
        "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "provider_family": "deepseek_ocr_family",
        "verification_status": "verified_reference",
        "display_name": "DeepSeek OCR family identity reference",
        "repository_ref": "vlm_repo_ref_deepseek_ocr",
        "paper_ref": "arxiv_2510_18234",
        "arxiv_ref": "arxiv_2510_18234",
        "model_family_ref": "vlm_model_family_deepseek_ocr",
        "metadata": {"fixture": "vlm_model_card_ref_v1"},
    }


def valid_vlm_model_capability_claim_ref_fixture_v1() -> VlmModelCapabilityClaimRefV1:
    return {
        "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
        "claim_ref": "vlm_capability_claim_local_document_vlm",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "capability_claim": "local_document_vlm",
        "evidence_ref": "arxiv_2510_18234",
        "metric_ref": "metric_ref_deferred_runtime_benchmark",
        "metadata": {"fixture": "vlm_model_capability_claim_ref_v1"},
    }


def valid_vlm_model_card_risk_note_ref_fixture_v1() -> VlmModelCardRiskNoteRefV1:
    return {
        "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
        "risk_note_ref": "vlm_risk_note_license_review_required",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "risk_kind": "license_review_required",
        "severity_ref": "severity_ref_review_required",
        "evidence_ref": "arxiv_2510_18234",
        "metadata": {"fixture": "vlm_model_card_risk_note_ref_v1"},
    }


def valid_vlm_model_card_artifact_ref_fixture_v1() -> VlmModelCardArtifactRefV1:
    return {
        "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": "vlm_artifact_ref_repo_identity",
        "artifact_kind": "repo_ref",
        "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
        "repository_ref": "vlm_repo_ref_deepseek_ocr",
        "sha256": "e" * 64,
        "size_bytes": 512,
        "metadata": {"fixture": "vlm_model_card_artifact_ref_v1"},
    }


def valid_vlm_model_identity_verification_fixture_v1() -> VlmModelIdentityVerificationV1:
    return {
        "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
        "verification_ref": "vlm_identity_verification_deepseek_ocr_family",
        "model_card": valid_vlm_model_card_ref_fixture_v1(),
        "repositories": [
            valid_vlm_model_repository_ref_fixture_v1(),
            valid_vlm_model_repository_ref_ocr2_fixture_v1(),
        ],
        "capability_claims": [
            valid_vlm_model_capability_claim_ref_fixture_v1(),
            {
                "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
                "claim_ref": "vlm_capability_claim_document_understanding",
                "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
                "capability_claim": "document_understanding",
                "evidence_ref": "arxiv_2510_18234",
                "metadata": {"fixture": "vlm_capability_document_understanding_ref_v1"},
            },
            {
                "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
                "claim_ref": "vlm_capability_claim_visual_token_compression",
                "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
                "capability_claim": "visual_token_compression",
                "evidence_ref": "arxiv_2510_18234",
                "metadata": {"fixture": "vlm_capability_visual_token_compression_ref_v1"},
            },
        ],
        "risk_notes": [
            {
                "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
                "risk_note_ref": "vlm_risk_note_hallucination_risk",
                "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
                "risk_kind": "hallucination_risk",
                "severity_ref": "severity_ref_review_required",
                "evidence_ref": "arxiv_2510_18234",
                "metadata": {"fixture": "vlm_risk_hallucination_ref_v1"},
            },
            valid_vlm_model_card_risk_note_ref_fixture_v1(),
            {
                "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
                "risk_note_ref": "vlm_risk_note_hardware_requirement_unknown",
                "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
                "risk_kind": "hardware_requirement_unknown",
                "severity_ref": "severity_ref_review_required",
                "evidence_ref": "arxiv_2601_20552",
                "metadata": {"fixture": "vlm_risk_hardware_requirement_ref_v1"},
            },
            {
                "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
                "risk_note_ref": "vlm_risk_note_runtime_dependency_unknown",
                "model_card_ref": "vlm_model_card_ref_deepseek_ocr_family",
                "risk_kind": "runtime_dependency_unknown",
                "severity_ref": "severity_ref_review_required",
                "evidence_ref": "arxiv_2601_20552",
                "metadata": {"fixture": "vlm_risk_runtime_dependency_ref_v1"},
            },
        ],
        "artifacts": [valid_vlm_model_card_artifact_ref_fixture_v1()],
        "metadata": {"fixture": "vlm_model_identity_verification_v1"},
    }


def valid_vlm_model_card_boundary_set_fixture_v1() -> VlmModelCardBoundarySetV1:
    return {
        "schema_version": VLM_MODELCARD_CONTRACT_SCHEMA_VERSION,
        "identity_verifications": [valid_vlm_model_identity_verification_fixture_v1()],
        "metadata": {"fixture": "vlm_model_card_boundary_set_v1"},
    }
