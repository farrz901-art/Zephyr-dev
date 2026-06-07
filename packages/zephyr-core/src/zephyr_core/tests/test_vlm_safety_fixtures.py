from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_safety_contracts import (
    validate_vlm_safety_boundary_set_v1,
    validate_vlm_safety_control_ref_v1,
    validate_vlm_safety_evidence_ref_v1,
    validate_vlm_safety_review_gate_v1,
    validate_vlm_safety_review_scope_ref_v1,
    validate_vlm_safety_risk_ref_v1,
)
from zephyr_core.contracts.v2.vlm_safety_fixtures import (
    valid_vlm_safety_boundary_set_fixture_v1,
    valid_vlm_safety_control_ref_fixture_v1,
    valid_vlm_safety_evidence_ref_fixture_v1,
    valid_vlm_safety_review_gate_fixture_v1,
    valid_vlm_safety_review_scope_ref_fixture_v1,
    valid_vlm_safety_risk_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FORBIDDEN_FIXTURE_KEYS = {
    "api_key",
    "access_token",
    "refresh_token",
    "client_secret",
    "secret_value",
    "credential_value",
    "password",
    "private_key",
    "provider_response",
    "backend_request",
    "backend_response",
    "github_api_response",
    "huggingface_api_response",
    "model_card_markdown",
    "readme_text",
    "safety_report_body",
    "red_team_report_body",
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "document_text",
    "source_document_payload",
    "raw_document_payload",
    "model_output",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "inference_result",
    "prompt_payload",
    "embedding",
    "embeddings",
    "vector",
    "vectors",
    "vector_db_call",
    "destination_write_result",
    "gpu_runtime",
    "cuda_runtime",
    "runtime_object",
    "endpoint_url",
    "download_url",
    "clone_url",
    "local_path",
    "file_path",
    "weights_path",
    "resolved_credential",
    "resolved_secret",
    "safety_conclusion",
    "approval_result",
    "runtime_readiness_result",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "run_lineage",
    "diagnostics",
    "payload",
    "data",
    "body",
    "request",
    "response",
    "model",
    "weights",
    "endpoint",
    "provider_payload",
    "runtime_payload",
    "safety_payload",
    "policy_payload",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "http://",
    "https://",
    "://",
    "api_key=",
    "access_token=",
    "password=",
    "secret=",
    "bearer ",
    "authorization:",
    "download_url",
    "clone_url",
    "weights_path",
    "local_path",
    "provider_response",
    "github_api_response",
    "huggingface_api_response",
    "safety_report_body",
    "red_team_report_body",
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "document_text",
    "source_document_payload",
    "raw_document_payload",
    "vlm_output",
    "document_understanding_payload",
    "ocr_output",
    "layout_output",
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
    "safety_conclusion",
    "approval_result",
    "runtime_readiness",
)


def _contains_forbidden_fixture_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            if str(key).lower() in _FORBIDDEN_FIXTURE_KEYS:
                return True
            if _contains_forbidden_fixture_data(item):
                return True
        return False
    if isinstance(value, list):
        return any(_contains_forbidden_fixture_data(item) for item in cast("list[object]", value))
    if isinstance(value, str):
        lowered = value.lower()
        return any(marker in lowered for marker in _FORBIDDEN_FIXTURE_VALUE_MARKERS)
    return False


def test_vlm_safety_risk_fixture_is_review_ref_only() -> None:
    fixture = valid_vlm_safety_risk_ref_fixture_v1()

    validated = validate_vlm_safety_risk_ref_v1(fixture)

    assert validated["risk_kind"] == "hallucination_risk"
    assert validated["review_status"] == "review_required"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_safety_control_fixture_is_review_cue_only() -> None:
    fixture = valid_vlm_safety_control_ref_fixture_v1()

    validated = validate_vlm_safety_control_ref_v1(fixture)

    assert validated["control_kind"] == "human_review_required"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_safety_evidence_fixture_is_ref_only() -> None:
    fixture = valid_vlm_safety_evidence_ref_fixture_v1()

    validated = validate_vlm_safety_evidence_ref_v1(fixture)

    assert validated["evidence_kind"] == "model_card_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_safety_scope_fixture_is_review_scope_only() -> None:
    fixture = valid_vlm_safety_review_scope_ref_fixture_v1()

    validated = validate_vlm_safety_review_scope_ref_v1(fixture)

    assert validated["surface_kind"] == "local_document_vlm"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_safety_review_gate_fixture_is_not_approval() -> None:
    fixture = valid_vlm_safety_review_gate_fixture_v1()

    validated = validate_vlm_safety_review_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_safety_review"
    assert validated["safety_approved"] is False
    assert validated["runtime_use_approved"] is False
    assert validated["production_use_approved"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_safety_boundary_set_fixture_validates_and_remains_review_only() -> None:
    fixture = valid_vlm_safety_boundary_set_fixture_v1()

    validated = validate_vlm_safety_boundary_set_v1(fixture)

    risk_kinds = {risk["risk_kind"] for risk in validated["risks"]}
    control_kinds = {control["control_kind"] for control in validated.get("controls", [])}
    assert {
        "hallucination_risk",
        "prompt_injection_risk",
        "document_exfiltration_risk",
        "sensitive_data_exposure_risk",
        "unverified_document_understanding_risk",
    } <= risk_kinds
    assert {
        "human_review_required",
        "no_autonomous_action",
        "output_redaction_required",
        "public_event_payload_blocked",
        "prompt_injection_mitigation_required",
    } <= control_kinds
    assert all(gate["safety_approved"] is False for gate in validated["review_gates"])
    assert all(gate["runtime_use_approved"] is False for gate in validated["review_gates"])
    assert all(gate["production_use_approved"] is False for gate in validated["review_gates"])
    assert not _contains_forbidden_fixture_data(fixture)
