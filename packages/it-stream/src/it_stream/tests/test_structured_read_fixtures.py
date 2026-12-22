from __future__ import annotations

import json

import pytest

from it_stream.structured_read_contracts import (
    sha256_it_read_batch_v1,
    sha256_it_read_request_v1,
    sha256_it_read_result_v1,
    sha256_it_record_envelope_v1,
    sha256_it_state_checkpoint_v1,
    validate_it_read_batch_v1,
    validate_it_read_request_v1,
    validate_it_read_result_v1,
    validate_it_record_envelope_v1,
    validate_it_state_checkpoint_v1,
)
from it_stream.structured_read_fixtures import (
    valid_it_read_batch_fixture_v1,
    valid_it_read_request_fixture_v1,
    valid_it_read_result_fixture_v1,
    valid_it_record_envelope_fixture_v1,
    valid_it_state_checkpoint_fixture_v1,
)

pytestmark = [pytest.mark.it, pytest.mark.fixture]


def _payload_text(payload: object) -> str:
    return json.dumps(payload, ensure_ascii=False, sort_keys=True).lower()


def test_it2_fixture_helpers_validate() -> None:
    record = valid_it_record_envelope_fixture_v1()
    checkpoint = valid_it_state_checkpoint_fixture_v1()
    request = valid_it_read_request_fixture_v1()
    batch = valid_it_read_batch_fixture_v1()
    result = valid_it_read_result_fixture_v1()

    assert validate_it_record_envelope_v1(record) == record
    assert validate_it_state_checkpoint_v1(checkpoint) == checkpoint
    assert validate_it_read_request_v1(request) == request
    assert validate_it_read_batch_v1(batch) == batch
    assert validate_it_read_result_v1(result) == result


def test_it2_fixtures_cover_incremental_read_checkpoint_shape() -> None:
    record = valid_it_record_envelope_fixture_v1()
    checkpoint = valid_it_state_checkpoint_fixture_v1()
    request = valid_it_read_request_fixture_v1()
    batch = valid_it_read_batch_fixture_v1()
    result = valid_it_read_result_fixture_v1()

    assert record["stream_id"] == "customers"
    assert record.get("operation") == "snapshot"
    assert record.get("primary_key_values") == {"customer_id": "cust_001"}
    assert record.get("cursor_values") == {"updated_at": "2026-06-02T00:00:00Z"}
    assert checkpoint["checkpoint_kind"] == "cursor"
    assert checkpoint["record_count"] == 1
    assert request["sync_mode"] == "incremental"
    assert request.get("credential_ref") == "credential_ref_customers"
    batch_checkpoint = batch.get("checkpoint")
    assert batch_checkpoint is not None
    assert batch_checkpoint["checkpoint_id"] == "checkpoint_customers_cursor_001"
    final_checkpoint = result.get("final_checkpoint")
    assert final_checkpoint is not None
    assert final_checkpoint["stream_id"] == "customers"


def test_it2_fixtures_have_deterministic_hashes() -> None:
    assert sha256_it_record_envelope_v1(valid_it_record_envelope_fixture_v1()) == (
        sha256_it_record_envelope_v1(valid_it_record_envelope_fixture_v1())
    )
    assert sha256_it_state_checkpoint_v1(valid_it_state_checkpoint_fixture_v1()) == (
        sha256_it_state_checkpoint_v1(valid_it_state_checkpoint_fixture_v1())
    )
    assert sha256_it_read_request_v1(valid_it_read_request_fixture_v1()) == (
        sha256_it_read_request_v1(valid_it_read_request_fixture_v1())
    )
    assert sha256_it_read_batch_v1(valid_it_read_batch_fixture_v1()) == (
        sha256_it_read_batch_v1(valid_it_read_batch_fixture_v1())
    )
    assert sha256_it_read_result_v1(valid_it_read_result_fixture_v1()) == (
        sha256_it_read_result_v1(valid_it_read_result_fixture_v1())
    )


def test_it2_fixtures_do_not_include_secret_runtime_or_projection_fields() -> None:
    combined = _payload_text(
        {
            "record": valid_it_record_envelope_fixture_v1(),
            "checkpoint": valid_it_state_checkpoint_fixture_v1(),
            "request": valid_it_read_request_fixture_v1(),
            "batch": valid_it_read_batch_fixture_v1(),
            "result": valid_it_read_result_fixture_v1(),
        }
    )

    assert "api_key" not in combined
    assert "password" not in combined
    assert "bearer" not in combined
    assert "authorization" not in combined
    assert "partition" not in combined
    assert "ocr" not in combined
    assert "vlm" not in combined
    assert "embedding" not in combined
    assert "vector_db" not in combined
    assert "text_documents" not in combined
    assert "chunks" not in combined
    assert "projection" not in combined
    assert "network" not in combined
    assert "connector_runtime" not in combined
