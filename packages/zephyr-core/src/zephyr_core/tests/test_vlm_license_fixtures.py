from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_license_contracts import (
    validate_vlm_license_boundary_set_v1,
    validate_vlm_license_obligation_ref_v1,
    validate_vlm_license_reference_ref_v1,
    validate_vlm_license_review_gate_v1,
    validate_vlm_license_risk_note_ref_v1,
)
from zephyr_core.contracts.v2.vlm_license_fixtures import (
    valid_vlm_license_boundary_set_fixture_v1,
    valid_vlm_license_obligation_ref_fixture_v1,
    valid_vlm_license_reference_ref_fixture_v1,
    valid_vlm_license_reference_ref_ocr2_fixture_v1,
    valid_vlm_license_review_gate_fixture_v1,
    valid_vlm_license_risk_note_ref_fixture_v1,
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
    "license_text",
    "license_file_text",
    "legal_opinion",
    "legal_conclusion",
    "safety_conclusion",
    "approval_result",
    "model_card_markdown",
    "readme_text",
    "model_output",
    "model_weights",
    "model_binary",
    "model_config_payload",
    "tokenizer_bytes",
    "inference_result",
    "prompt_payload",
    "vlm_output",
    "vlm_result",
    "document_understanding_payload",
    "ocr_output",
    "ocr_text",
    "layout_output",
    "layout_result",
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
    "license_payload",
    "legal_payload",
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
    "license_file_text",
    "legal_opinion",
    "legal_conclusion",
    "safety_conclusion",
    "approval_result",
    "model_card_markdown",
    "readme_text",
    "vlm_output",
    "document_understanding_payload",
    "ocr_output",
    "layout_output",
    "model_output",
    "embedding",
    "vector_db",
    "gpu_runtime",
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


def test_vlm_license_reference_fixture_records_mit_ref_only() -> None:
    fixture = valid_vlm_license_reference_ref_fixture_v1()

    validated = validate_vlm_license_reference_ref_v1(fixture)

    assert validated["license_family"] == "mit"
    assert validated.get("observed_license_id_ref") == "MIT"
    assert validated["review_status"] == "review_required"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_license_reference_ocr2_fixture_records_apache_ref_only() -> None:
    fixture = valid_vlm_license_reference_ref_ocr2_fixture_v1()

    validated = validate_vlm_license_reference_ref_v1(fixture)

    assert validated["license_family"] == "apache_2_0"
    assert validated.get("observed_license_id_ref") == "Apache-2.0"
    assert validated["review_status"] == "review_required"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_license_obligation_fixture_is_review_cue_only() -> None:
    fixture = valid_vlm_license_obligation_ref_fixture_v1()

    validated = validate_vlm_license_obligation_ref_v1(fixture)

    assert validated["obligation_kind"] == "preserve_copyright_notice"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_license_risk_note_fixture_is_review_cue_only() -> None:
    fixture = valid_vlm_license_risk_note_ref_fixture_v1()

    validated = validate_vlm_license_risk_note_ref_v1(fixture)

    assert validated["risk_kind"] == "commercial_use_review_required"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_license_review_gate_fixture_is_not_approval() -> None:
    fixture = valid_vlm_license_review_gate_fixture_v1()

    validated = validate_vlm_license_review_gate_v1(fixture)

    assert validated["decision_kind"] == "requires_legal_review"
    assert validated["license_approved"] is False
    assert validated["commercial_use_approved"] is False
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_license_boundary_set_fixture_validates_and_remains_review_only() -> None:
    fixture = valid_vlm_license_boundary_set_fixture_v1()

    validated = validate_vlm_license_boundary_set_v1(fixture)

    observed = {ref.get("observed_license_id_ref") for ref in validated["license_references"]}
    risk_kinds = {risk["risk_kind"] for risk in validated.get("risk_notes", [])}
    assert observed == {"MIT", "Apache-2.0"}
    assert {
        "license_text_unreviewed",
        "model_weights_terms_unclear",
        "third_party_dependency_terms_unknown",
        "commercial_use_review_required",
    } <= risk_kinds
    assert all(gate["license_approved"] is False for gate in validated["review_gates"])
    assert all(gate["commercial_use_approved"] is False for gate in validated["review_gates"])
    assert not _contains_forbidden_fixture_data(fixture)
