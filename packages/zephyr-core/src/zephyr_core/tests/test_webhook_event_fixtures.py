from __future__ import annotations

from collections.abc import Mapping
from typing import cast

import pytest

from zephyr_core.contracts.v2.webhook_event_contracts import (
    validate_public_event_artifact_ref_v1,
    validate_public_event_batch_v1,
    validate_public_event_delivery_ref_v1,
    validate_public_event_envelope_v1,
    validate_public_event_payload_summary_v1,
    validate_public_event_signature_ref_v1,
    validate_public_event_subject_ref_v1,
)
from zephyr_core.contracts.v2.webhook_event_fixtures import (
    valid_public_event_artifact_ref_fixture_v1,
    valid_public_event_batch_fixture_v1,
    valid_public_event_delivery_ref_fixture_v1,
    valid_public_event_envelope_fixture_v1,
    valid_public_event_payload_summary_fixture_v1,
    valid_public_event_signature_ref_fixture_v1,
    valid_public_event_subject_ref_fixture_v1,
)

pytestmark = [pytest.mark.fixture]

_FORBIDDEN_FIXTURE_KEYS = {
    "payload",
    "data",
    "body",
    "text",
    "full_text",
    "projected_text",
    "handoff_text",
    "handoff_item_text",
    "records",
    "items",
    "handoff_items",
    "record_payload",
    "raw_payload",
    "document_text",
    "normalized_text",
    "elements",
    "chunks",
    "embeddings",
    "vectors",
    "provider_response",
    "network_response",
    "ocr_result",
    "vlm_result",
    "model_output",
    "destination_write_result",
    "backend_request",
    "backend_response",
    "run_manifest",
    "pipeline_result",
    "artifact_registry",
    "signature_value",
    "hmac",
    "digest",
    "signed_payload",
    "endpoint_url",
    "http_request",
    "http_response",
    "delivery_attempts",
    "secret_value",
    "credential_value",
    "access_token",
    "api_key",
    "password",
    "provider",
    "network",
    "cloud",
}
_FORBIDDEN_FIXTURE_VALUE_MARKERS = (
    "bearer ",
    "authorization:",
    "api_key=",
    "password=",
    "secret_value",
    "credential_value",
    "access_token=",
    "refresh_token=",
    "private_key=",
    "provider_call",
    "network_call",
    "cloud_runtime",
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


def test_public_event_subject_ref_fixture_validates_and_uses_refs_only() -> None:
    fixture = valid_public_event_subject_ref_fixture_v1()

    validated = validate_public_event_subject_ref_v1(fixture)

    assert validated["subject_kind"] == "it_vector_handoff"
    assert validated["subject_ref"] == "it_vector_handoff_demo"
    assert not _contains_forbidden_fixture_data(fixture)


def test_public_event_artifact_ref_fixture_validates_without_payload() -> None:
    fixture = valid_public_event_artifact_ref_fixture_v1()

    validated = validate_public_event_artifact_ref_v1(fixture)

    assert validated["artifact_kind"] == "it_vector_handoff_artifact_ref"
    assert "endpoint_url" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_public_event_payload_summary_fixture_validates_without_full_text() -> None:
    fixture = valid_public_event_payload_summary_fixture_v1()

    validated = validate_public_event_payload_summary_v1(fixture)

    assert validated.get("handoff_ref") == "it_vector_handoff_demo"
    assert validated.get("item_count") == 2
    assert "text" not in fixture
    assert "handoff_item_text" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_public_event_signature_ref_fixture_validates_without_signature_value() -> None:
    fixture = valid_public_event_signature_ref_fixture_v1()

    validated = validate_public_event_signature_ref_v1(fixture)

    assert validated["signature_kind"] == "signature_ref"
    assert "signature_value" not in fixture
    assert "hmac" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_public_event_delivery_ref_fixture_validates_without_endpoint_url() -> None:
    fixture = valid_public_event_delivery_ref_fixture_v1()

    validated = validate_public_event_delivery_ref_v1(fixture)

    assert validated["delivery_kind"] == "webhook_delivery_ref"
    assert "endpoint_ref" in validated
    assert "endpoint_url" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_public_event_envelope_fixture_validates_without_raw_payload() -> None:
    fixture = valid_public_event_envelope_fixture_v1()

    validated = validate_public_event_envelope_v1(fixture)

    assert validated["event_type"] == "it.vector_handoff.ready"
    assert len(validated.get("artifact_refs", [])) == 1
    assert "payload" not in fixture
    assert "data" not in fixture
    assert not _contains_forbidden_fixture_data(fixture)


def test_public_event_batch_fixture_validates_and_contains_refs_only() -> None:
    fixture = valid_public_event_batch_fixture_v1()

    validated = validate_public_event_batch_v1(fixture)

    assert validated["batch_ref"] == "public_event_batch_ref_demo"
    assert len(validated["events"]) == 1
    assert not _contains_forbidden_fixture_data(fixture)
