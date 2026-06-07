from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.vlm_modelcard_contracts import (
    validate_vlm_model_capability_claim_ref_v1,
    validate_vlm_model_card_artifact_ref_v1,
    validate_vlm_model_card_boundary_set_v1,
    validate_vlm_model_card_ref_v1,
    validate_vlm_model_card_risk_note_ref_v1,
    validate_vlm_model_identity_verification_v1,
    validate_vlm_model_repository_ref_v1,
)
from zephyr_core.contracts.v2.vlm_modelcard_fixtures import (
    valid_vlm_model_capability_claim_ref_fixture_v1,
    valid_vlm_model_card_artifact_ref_fixture_v1,
    valid_vlm_model_card_boundary_set_fixture_v1,
    valid_vlm_model_card_ref_fixture_v1,
    valid_vlm_model_card_risk_note_ref_fixture_v1,
    valid_vlm_model_identity_verification_fixture_v1,
    valid_vlm_model_repository_ref_fixture_v1,
    valid_vlm_model_repository_ref_ocr2_fixture_v1,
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
    "vlm_payload",
    "document_payload",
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


def test_vlm_model_repository_ref_fixture_records_deepseek_ocr_identity_only() -> None:
    fixture = valid_vlm_model_repository_ref_fixture_v1()

    validated = validate_vlm_model_repository_ref_v1(fixture)

    assert validated.get("canonical_repo_ref") == "deepseek-ai/DeepSeek-OCR"
    assert validated.get("paper_ref") == "arxiv_2510_18234"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_model_repository_ref_ocr2_fixture_records_identity_only() -> None:
    fixture = valid_vlm_model_repository_ref_ocr2_fixture_v1()

    validated = validate_vlm_model_repository_ref_v1(fixture)

    assert validated.get("canonical_repo_ref") == "deepseek-ai/DeepSeek-OCR-2"
    assert validated.get("paper_ref") == "arxiv_2601_20552"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_model_card_ref_fixture_validates_as_identity_ref() -> None:
    fixture = valid_vlm_model_card_ref_fixture_v1()

    validated = validate_vlm_model_card_ref_v1(fixture)

    assert validated["provider_family"] == "deepseek_ocr_family"
    assert validated.get("arxiv_ref") == "arxiv_2510_18234"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_model_capability_claim_fixture_is_planning_ref_only() -> None:
    fixture = valid_vlm_model_capability_claim_ref_fixture_v1()

    validated = validate_vlm_model_capability_claim_ref_v1(fixture)

    assert validated["capability_claim"] == "local_document_vlm"
    assert validated.get("evidence_ref") == "arxiv_2510_18234"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_model_card_risk_note_fixture_is_planning_ref_only() -> None:
    fixture = valid_vlm_model_card_risk_note_ref_fixture_v1()

    validated = validate_vlm_model_card_risk_note_ref_v1(fixture)

    assert validated["risk_kind"] == "license_review_required"
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_model_card_artifact_ref_fixture_is_ref_only() -> None:
    fixture = valid_vlm_model_card_artifact_ref_fixture_v1()

    validated = validate_vlm_model_card_artifact_ref_v1(fixture)

    assert validated["artifact_kind"] == "repo_ref"
    assert "download_url" not in fixture
    assert "clone_url" not in fixture
    assert "local_path" not in fixture
    assert "weights_path" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_model_identity_verification_fixture_validates_graph() -> None:
    fixture = valid_vlm_model_identity_verification_fixture_v1()

    validated = validate_vlm_model_identity_verification_v1(fixture)

    repo_ids = {repo.get("canonical_repo_ref") for repo in validated["repositories"]}
    claim_kinds = {claim["capability_claim"] for claim in validated["capability_claims"]}
    risk_kinds = {risk["risk_kind"] for risk in validated.get("risk_notes", [])}
    assert repo_ids == {"deepseek-ai/DeepSeek-OCR", "deepseek-ai/DeepSeek-OCR-2"}
    assert {"local_document_vlm", "document_understanding", "visual_token_compression"} <= (
        claim_kinds
    )
    assert {
        "hallucination_risk",
        "license_review_required",
        "hardware_requirement_unknown",
        "runtime_dependency_unknown",
    } <= risk_kinds
    assert not _contains_forbidden_fixture_data(fixture)


def test_vlm_model_card_boundary_set_fixture_validates_and_remains_ref_only() -> None:
    fixture = valid_vlm_model_card_boundary_set_fixture_v1()

    validated = validate_vlm_model_card_boundary_set_v1(fixture)

    assert validated["identity_verifications"][0]["verification_ref"]
    assert not _contains_forbidden_fixture_data(fixture)
