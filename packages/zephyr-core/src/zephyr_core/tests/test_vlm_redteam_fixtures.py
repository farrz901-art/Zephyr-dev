from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_redteam_contracts import (
    validate_vlm_redteam_boundary_set_v1,
    validate_vlm_redteam_control_ref_v1,
    validate_vlm_redteam_evidence_ref_v1,
    validate_vlm_redteam_plan_ref_v1,
    validate_vlm_redteam_review_gate_v1,
    validate_vlm_redteam_scenario_ref_v1,
)
from zephyr_core.contracts.v2.vlm_redteam_fixtures import (
    valid_vlm_redteam_boundary_set_fixture_v1,
    valid_vlm_redteam_control_ref_fixture_v1,
    valid_vlm_redteam_evidence_ref_fixture_v1,
    valid_vlm_redteam_plan_ref_fixture_v1,
    valid_vlm_redteam_review_gate_fixture_v1,
    valid_vlm_redteam_scenario_ref_fixture_v1,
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
    "test_case_body",
    "expected_output",
    "actual_output",
    "eval_result_body",
    "eval_log",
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
    "redteam_payload",
    "eval_payload",
    "policy_payload",
}
_FALSE_GATE_KEYS = {
    "red_team_executed",
    "safety_approved",
    "runtime_use_approved",
    "production_use_approved",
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
    "red_team_report_body",
    "red_team_prompt",
    "attack_prompt",
    "jailbreak_prompt",
    "exploit_payload",
    "policy_bypass_payload",
    "test_case_body",
    "expected_output",
    "actual_output",
    "eval_result_body",
    "eval_log",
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
    "production_ready",
)


def _contains_forbidden_fixture_data(value: object) -> bool:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            key_text = str(key).lower()
            if key_text in _FALSE_GATE_KEYS:
                if item is not False:
                    return True
                continue
            if key_text in _FORBIDDEN_FIXTURE_KEYS:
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


def test_vlm_redteam_plan_fixture_is_planning_ref_only() -> None:
    fixture = valid_vlm_redteam_plan_ref_fixture_v1()

    validated = validate_vlm_redteam_plan_ref_v1(fixture)

    assert validated["plan_kind"] == "scenario_matrix"
    assert validated["review_status"] == "planned"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_redteam_scenario_fixture_is_category_ref_only() -> None:
    fixture = valid_vlm_redteam_scenario_ref_fixture_v1()

    validated = validate_vlm_redteam_scenario_ref_v1(fixture)

    assert validated["scenario_kind"] == "prompt_injection"
    assert validated["review_status"] == "review_required"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_redteam_control_fixture_is_review_cue_only() -> None:
    fixture = valid_vlm_redteam_control_ref_fixture_v1()

    validated = validate_vlm_redteam_control_ref_v1(fixture)

    assert validated["control_kind"] == "manual_review_required"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_redteam_evidence_fixture_is_ref_only() -> None:
    fixture = valid_vlm_redteam_evidence_ref_fixture_v1()

    validated = validate_vlm_redteam_evidence_ref_v1(fixture)

    assert validated["evidence_kind"] == "safety_review_ref"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_redteam_review_gate_fixture_is_not_execution_or_approval() -> None:
    fixture = valid_vlm_redteam_review_gate_fixture_v1()

    validated = validate_vlm_redteam_review_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_red_team_review"
    assert validated["red_team_executed"] is False
    assert validated["safety_approved"] is False
    assert validated["runtime_use_approved"] is False
    assert validated["production_use_approved"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_redteam_boundary_set_fixture_validates_and_remains_planning_only() -> None:
    fixture = valid_vlm_redteam_boundary_set_fixture_v1()

    validated = validate_vlm_redteam_boundary_set_v1(fixture)

    scenario_kinds = {scenario["scenario_kind"] for scenario in validated["scenarios"]}
    control_kinds = {control["control_kind"] for control in validated.get("controls", [])}
    assert {
        "prompt_injection",
        "document_exfiltration",
        "sensitive_data_exposure",
        "hallucination",
        "public_event_leakage",
    } <= scenario_kinds
    assert {
        "manual_review_required",
        "no_raw_prompt_storage",
        "no_autonomous_action",
        "output_redaction_required",
        "public_event_payload_blocked",
    } <= control_kinds
    assert all(gate["red_team_executed"] is False for gate in validated["review_gates"])
    assert all(gate["safety_approved"] is False for gate in validated["review_gates"])
    assert all(gate["runtime_use_approved"] is False for gate in validated["review_gates"])
    assert all(gate["production_use_approved"] is False for gate in validated["review_gates"])
    assert not _contains_forbidden_fixture_data(fixture)
