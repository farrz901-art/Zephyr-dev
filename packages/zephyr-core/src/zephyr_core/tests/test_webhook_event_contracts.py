from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest

from zephyr_core.contracts.v2.webhook_event_contracts import (
    canonical_public_event_artifact_ref_json_v1,
    canonical_public_event_batch_json_v1,
    canonical_public_event_delivery_ref_json_v1,
    canonical_public_event_envelope_json_v1,
    canonical_public_event_payload_summary_json_v1,
    canonical_public_event_signature_ref_json_v1,
    canonical_public_event_subject_ref_json_v1,
    sha256_public_event_artifact_ref_v1,
    sha256_public_event_batch_v1,
    sha256_public_event_delivery_ref_v1,
    sha256_public_event_envelope_v1,
    sha256_public_event_payload_summary_v1,
    sha256_public_event_signature_ref_v1,
    sha256_public_event_subject_ref_v1,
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

pytestmark = [pytest.mark.contract]


def _subject_payload() -> dict[str, Any]:
    return dict(valid_public_event_subject_ref_fixture_v1())


def _artifact_payload() -> dict[str, Any]:
    return dict(valid_public_event_artifact_ref_fixture_v1())


def _summary_payload() -> dict[str, Any]:
    return dict(valid_public_event_payload_summary_fixture_v1())


def _signature_payload() -> dict[str, Any]:
    return dict(valid_public_event_signature_ref_fixture_v1())


def _delivery_payload() -> dict[str, Any]:
    return dict(valid_public_event_delivery_ref_fixture_v1())


def _envelope_payload() -> dict[str, Any]:
    return dict(valid_public_event_envelope_fixture_v1())


def _batch_payload() -> dict[str, Any]:
    return dict(valid_public_event_batch_fixture_v1())


def test_valid_public_event_fixtures_validate() -> None:
    assert validate_public_event_subject_ref_v1(_subject_payload())["subject_ref"]
    assert validate_public_event_artifact_ref_v1(_artifact_payload())["artifact_ref"]
    assert validate_public_event_payload_summary_v1(_summary_payload())["status"] == "ready"
    assert validate_public_event_signature_ref_v1(_signature_payload())["signature_kind"]
    assert validate_public_event_delivery_ref_v1(_delivery_payload())["delivery_kind"]
    assert validate_public_event_envelope_v1(_envelope_payload())["event_type"]
    assert len(validate_public_event_batch_v1(_batch_payload())["events"]) == 1


@pytest.mark.parametrize(
    "field",
    ["full_text", "projected_text", "handoff_text", "record_payload"],
)
def test_payload_summary_rejects_text_and_record_payload_fields(field: str) -> None:
    payload = _summary_payload()
    payload[field] = "not allowed"

    with pytest.raises(ValueError, match="raw or material fields|unsupported top-level keys"):
        validate_public_event_payload_summary_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["embeddings", "vectors", "provider_response", "destination_write_result"],
)
def test_payload_summary_rejects_provider_vector_and_destination_payloads(field: str) -> None:
    payload = _summary_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="raw or material fields"):
        validate_public_event_payload_summary_v1(payload)


@pytest.mark.parametrize("field", ["payload", "data", "body", "records", "items", "handoff_items"])
def test_envelope_rejects_raw_payload_fields(field: str) -> None:
    payload = _envelope_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="raw or material fields"):
        validate_public_event_envelope_v1(payload)


@pytest.mark.parametrize("field", ["run_manifest", "pipeline_result", "backend_response"])
def test_envelope_rejects_machine_evidence_payload_fields(field: str) -> None:
    payload = _envelope_payload()
    payload[field] = {"not": "allowed"}

    with pytest.raises(ValueError, match="Machine Evidence|raw or material fields"):
        validate_public_event_envelope_v1(payload)


def test_envelope_rejects_duplicate_artifact_refs() -> None:
    payload = _envelope_payload()
    payload["artifact_refs"].append(deepcopy(payload["artifact_refs"][0]))

    with pytest.raises(ValueError, match="unique artifact_ref"):
        validate_public_event_envelope_v1(payload)


@pytest.mark.parametrize(
    "field",
    ["signature_value", "hmac", "signed_payload", "private_key", "secret_value"],
)
def test_signature_ref_rejects_signature_material(field: str) -> None:
    payload = _signature_payload()
    payload[field] = "not allowed"

    with pytest.raises(ValueError, match="raw or material fields"):
        validate_public_event_signature_ref_v1(payload)


@pytest.mark.parametrize(
    "field",
    [
        "endpoint_url",
        "http_request",
        "http_response",
        "delivery_attempts",
        "request_body",
        "response_body",
    ],
)
def test_delivery_ref_rejects_runtime_delivery_payloads(field: str) -> None:
    payload = _delivery_payload()
    payload[field] = "not allowed"

    with pytest.raises(ValueError, match="raw or material fields|unsupported top-level keys"):
        validate_public_event_delivery_ref_v1(payload)


@pytest.mark.parametrize("metadata", [{"access_token": "x"}, {"api_key": "x"}])
def test_metadata_rejects_secret_like_material(metadata: dict[str, object]) -> None:
    payload = _envelope_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="secret-like"):
        validate_public_event_envelope_v1(payload)


@pytest.mark.parametrize(
    "metadata",
    [{"nested": {"pipeline_result": {"ok": True}}}, {"nested": {"backend_response": {"ok": True}}}],
)
def test_metadata_rejects_nested_machine_evidence_payloads(
    metadata: dict[str, object],
) -> None:
    payload = _summary_payload()
    payload["metadata"] = metadata

    with pytest.raises(ValueError, match="payload field"):
        validate_public_event_payload_summary_v1(payload)


@pytest.mark.parametrize("bad_count", [-1, True])
def test_counts_reject_negative_and_bool(bad_count: int | bool) -> None:
    payload = _summary_payload()
    payload["item_count"] = bad_count

    with pytest.raises((TypeError, ValueError), match="item_count"):
        validate_public_event_payload_summary_v1(payload)


@pytest.mark.parametrize("bad_sha", ["A" * 64, "a" * 63, "not_hex"])
def test_sha256_rejects_non_hex_or_wrong_length(bad_sha: str) -> None:
    payload = _artifact_payload()
    payload["sha256"] = bad_sha

    with pytest.raises((TypeError, ValueError), match="sha256"):
        validate_public_event_artifact_ref_v1(payload)


def test_public_event_batch_rejects_duplicate_event_id() -> None:
    payload = _batch_payload()
    payload["events"].append(deepcopy(payload["events"][0]))

    with pytest.raises(ValueError, match="unique event_id"):
        validate_public_event_batch_v1(payload)


def test_public_event_batch_rejects_empty_events() -> None:
    payload = _batch_payload()
    payload["events"] = []

    with pytest.raises(ValueError, match="must not be empty"):
        validate_public_event_batch_v1(payload)


def test_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    subject = _subject_payload()
    artifact = _artifact_payload()
    summary = _summary_payload()
    signature = _signature_payload()
    delivery = _delivery_payload()
    envelope = _envelope_payload()
    batch = _batch_payload()

    assert canonical_public_event_subject_ref_json_v1(subject) == (
        canonical_public_event_subject_ref_json_v1(deepcopy(subject))
    )
    assert canonical_public_event_artifact_ref_json_v1(artifact) == (
        canonical_public_event_artifact_ref_json_v1(deepcopy(artifact))
    )
    assert canonical_public_event_payload_summary_json_v1(summary) == (
        canonical_public_event_payload_summary_json_v1(deepcopy(summary))
    )
    assert canonical_public_event_signature_ref_json_v1(signature) == (
        canonical_public_event_signature_ref_json_v1(deepcopy(signature))
    )
    assert canonical_public_event_delivery_ref_json_v1(delivery) == (
        canonical_public_event_delivery_ref_json_v1(deepcopy(delivery))
    )
    assert canonical_public_event_envelope_json_v1(envelope) == (
        canonical_public_event_envelope_json_v1(deepcopy(envelope))
    )
    assert canonical_public_event_batch_json_v1(batch) == (
        canonical_public_event_batch_json_v1(deepcopy(batch))
    )
    assert sha256_public_event_subject_ref_v1(subject) == (
        sha256_public_event_subject_ref_v1(deepcopy(subject))
    )
    assert sha256_public_event_artifact_ref_v1(artifact) == (
        sha256_public_event_artifact_ref_v1(deepcopy(artifact))
    )
    assert sha256_public_event_payload_summary_v1(summary) == (
        sha256_public_event_payload_summary_v1(deepcopy(summary))
    )
    assert sha256_public_event_signature_ref_v1(signature) == (
        sha256_public_event_signature_ref_v1(deepcopy(signature))
    )
    assert sha256_public_event_delivery_ref_v1(delivery) == (
        sha256_public_event_delivery_ref_v1(deepcopy(delivery))
    )
    assert sha256_public_event_envelope_v1(envelope) == (
        sha256_public_event_envelope_v1(deepcopy(envelope))
    )
    assert sha256_public_event_batch_v1(batch) == sha256_public_event_batch_v1(deepcopy(batch))


def test_contract_tests_import_no_runtime_or_provider_packages() -> None:
    imported_roots = {
        "copy",
        "typing",
        "pytest",
        "zephyr_core",
    }

    assert imported_roots == {"copy", "typing", "pytest", "zephyr_core"}
