from __future__ import annotations

from copy import deepcopy
from typing import Any, cast

import pytest

from it_stream.structured_read_contracts import (
    canonical_it_read_batch_json_v1,
    canonical_it_read_request_json_v1,
    canonical_it_read_result_json_v1,
    canonical_it_record_envelope_json_v1,
    canonical_it_state_checkpoint_json_v1,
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

pytestmark = [pytest.mark.it, pytest.mark.contract]


def _mutable(payload: object) -> dict[str, Any]:
    return deepcopy(cast("dict[str, Any]", payload))


def test_it2_valid_contract_fixtures_validate() -> None:
    assert (
        validate_it_record_envelope_v1(valid_it_record_envelope_fixture_v1())["record_id"]
        == "record_customers_001"
    )
    assert (
        validate_it_state_checkpoint_v1(valid_it_state_checkpoint_fixture_v1())["checkpoint_kind"]
        == "cursor"
    )
    assert (
        validate_it_read_request_v1(valid_it_read_request_fixture_v1())["sync_mode"]
        == "incremental"
    )
    assert validate_it_read_batch_v1(valid_it_read_batch_fixture_v1())["stream_id"] == "customers"
    assert validate_it_read_result_v1(valid_it_read_result_fixture_v1())["status"] == "success"


@pytest.mark.parametrize(
    "field_name",
    ["vector_destination", "embedding", "partition_result", "ocr_result", "vlm_result"],
)
def test_it2_record_envelope_rejects_runtime_responsibility_fields(field_name: str) -> None:
    record = _mutable(valid_it_record_envelope_fixture_v1())
    record[field_name] = {"forbidden": True}

    with pytest.raises(ValueError, match="unknown keys"):
        validate_it_record_envelope_v1(record)


def test_it2_record_envelope_rejects_invalid_operation() -> None:
    record = _mutable(valid_it_record_envelope_fixture_v1())
    record["operation"] = "merge"

    with pytest.raises(ValueError, match="operation"):
        validate_it_record_envelope_v1(record)


def test_it2_record_envelope_rejects_non_mapping_data() -> None:
    record = _mutable(valid_it_record_envelope_fixture_v1())
    record["data"] = ["not", "mapping"]

    with pytest.raises(ValueError, match="data"):
        validate_it_record_envelope_v1(record)


@pytest.mark.parametrize(
    "key",
    ["api_key", "token", "secret", "password", "bearer", "authorization"],
)
def test_it2_record_envelope_rejects_explicit_credential_data_keys(key: str) -> None:
    record = _mutable(valid_it_record_envelope_fixture_v1())
    record["data"] = {key: "credential-like"}

    with pytest.raises(ValueError, match="credential-like"):
        validate_it_record_envelope_v1(record)


def test_it2_state_checkpoint_rejects_negative_and_bool_record_count() -> None:
    checkpoint = _mutable(valid_it_state_checkpoint_fixture_v1())
    checkpoint["record_count"] = -1
    with pytest.raises(ValueError, match="record_count"):
        validate_it_state_checkpoint_v1(checkpoint)

    checkpoint["record_count"] = True
    with pytest.raises(ValueError, match="record_count"):
        validate_it_state_checkpoint_v1(checkpoint)


def test_it2_state_checkpoint_rejects_secret_like_state() -> None:
    checkpoint = _mutable(valid_it_state_checkpoint_fixture_v1())
    checkpoint["state"] = {"token": "secret token"}

    with pytest.raises(ValueError, match="secret-like"):
        validate_it_state_checkpoint_v1(checkpoint)


def test_it2_read_request_rejects_unsupported_sync_mode() -> None:
    request = _mutable(valid_it_read_request_fixture_v1())
    request["sync_mode"] = "cdc"

    with pytest.raises(ValueError, match="sync_mode"):
        validate_it_read_request_v1(request)


def test_it2_read_request_rejects_bool_or_non_positive_limit() -> None:
    request = _mutable(valid_it_read_request_fixture_v1())
    request["limit"] = True
    with pytest.raises(ValueError, match="limit"):
        validate_it_read_request_v1(request)

    request["limit"] = 0
    with pytest.raises(ValueError, match="limit"):
        validate_it_read_request_v1(request)


def test_it2_read_batch_rejects_record_stream_mismatch() -> None:
    batch = _mutable(valid_it_read_batch_fixture_v1())
    record = _mutable(batch["records"][0])
    record["stream_id"] = "orders"
    batch["records"] = [record]

    with pytest.raises(ValueError, match="record stream_id"):
        validate_it_read_batch_v1(batch)


def test_it2_read_batch_rejects_request_stream_mismatch() -> None:
    batch = _mutable(valid_it_read_batch_fixture_v1())
    request = _mutable(batch["request"])
    request["stream_id"] = "orders"
    batch["request"] = request

    with pytest.raises(ValueError, match="request.stream_id"):
        validate_it_read_batch_v1(batch)


def test_it2_read_batch_rejects_checkpoint_stream_mismatch() -> None:
    batch = _mutable(valid_it_read_batch_fixture_v1())
    checkpoint = _mutable(batch["checkpoint"])
    checkpoint["stream_id"] = "orders"
    batch["checkpoint"] = checkpoint

    with pytest.raises(ValueError, match="checkpoint stream_id"):
        validate_it_read_batch_v1(batch)


def test_it2_read_result_success_requires_batch_or_checkpoint() -> None:
    result = _mutable(valid_it_read_result_fixture_v1())
    result["batches"] = []
    result.pop("final_checkpoint")

    with pytest.raises(ValueError, match="requires batches"):
        validate_it_read_result_v1(result)


def test_it2_read_result_failed_requires_errors() -> None:
    result = _mutable(valid_it_read_result_fixture_v1())
    result["status"] = "failed"
    result["batches"] = []
    result.pop("final_checkpoint")
    result.pop("errors", None)

    with pytest.raises(ValueError, match="requires errors"):
        validate_it_read_result_v1(result)


def test_it2_read_result_rejects_final_checkpoint_stream_mismatch() -> None:
    result = _mutable(valid_it_read_result_fixture_v1())
    checkpoint = _mutable(result["final_checkpoint"])
    checkpoint["stream_id"] = "orders"
    result["final_checkpoint"] = checkpoint

    with pytest.raises(ValueError, match="final_checkpoint stream_id"):
        validate_it_read_result_v1(result)


def test_it2_metadata_and_errors_reject_secret_like_data() -> None:
    request = _mutable(valid_it_read_request_fixture_v1())
    request["metadata"] = {"authorization": "bearer token"}
    with pytest.raises(ValueError, match="secret-like"):
        validate_it_read_request_v1(request)

    result = _mutable(valid_it_read_result_fixture_v1())
    result["errors"] = [{"message": "secret token leaked"}]
    with pytest.raises(ValueError, match="secret-like"):
        validate_it_read_result_v1(result)


def test_it2_opaque_refs_are_accepted_without_resolution() -> None:
    request = validate_it_read_request_v1(
        {
            "schema_version": 1,
            "request_id": "read_request_opaque_refs",
            "connector_ref": "connector_ref_customers",
            "stream_id": "customers",
            "sync_mode": "incremental",
            "actor_ref": "actor_ref_123",
            "workspace_ref": "workspace_ref_abc",
            "credential_ref": "credential_ref_789",
            "policy_context_ref": "policy_context_ref_local",
            "checkpoint_ref": "checkpoint_ref_cursor_001",
        }
    )

    assert request.get("credential_ref") == "credential_ref_789"
    assert request.get("checkpoint_ref") == "checkpoint_ref_cursor_001"


def test_it2_canonical_json_and_sha256_helpers_are_deterministic() -> None:
    record = valid_it_record_envelope_fixture_v1()
    checkpoint = valid_it_state_checkpoint_fixture_v1()
    request = valid_it_read_request_fixture_v1()
    batch = valid_it_read_batch_fixture_v1()
    result = valid_it_read_result_fixture_v1()

    assert canonical_it_record_envelope_json_v1(record) == canonical_it_record_envelope_json_v1(
        deepcopy(record)
    )
    assert canonical_it_state_checkpoint_json_v1(checkpoint) == (
        canonical_it_state_checkpoint_json_v1(deepcopy(checkpoint))
    )
    assert canonical_it_read_request_json_v1(request) == canonical_it_read_request_json_v1(
        deepcopy(request)
    )
    assert canonical_it_read_batch_json_v1(batch) == canonical_it_read_batch_json_v1(
        deepcopy(batch)
    )
    assert canonical_it_read_result_json_v1(result) == canonical_it_read_result_json_v1(
        deepcopy(result)
    )
    assert sha256_it_record_envelope_v1(record) == sha256_it_record_envelope_v1(deepcopy(record))
    assert sha256_it_state_checkpoint_v1(checkpoint) == sha256_it_state_checkpoint_v1(
        deepcopy(checkpoint)
    )
    assert sha256_it_read_request_v1(request) == sha256_it_read_request_v1(deepcopy(request))
    assert sha256_it_read_batch_v1(batch) == sha256_it_read_batch_v1(deepcopy(batch))
    assert sha256_it_read_result_v1(result) == sha256_it_read_result_v1(deepcopy(result))
