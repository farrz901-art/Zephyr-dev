from __future__ import annotations

from it_stream.structured_read_contracts import (
    IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
    ItReadBatchV1,
    ItReadRequestV1,
    ItReadResultV1,
    ItRecordEnvelopeV1,
    ItStateCheckpointV1,
    validate_it_read_batch_v1,
    validate_it_read_request_v1,
    validate_it_read_result_v1,
    validate_it_record_envelope_v1,
    validate_it_state_checkpoint_v1,
)


def valid_it_record_envelope_fixture_v1() -> ItRecordEnvelopeV1:
    return validate_it_record_envelope_v1(
        {
            "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
            "record_id": "record_customers_001",
            "stream_id": "customers",
            "namespace": "public",
            "operation": "snapshot",
            "emitted_at_utc": "2026-06-02T00:00:00Z",
            "data": {
                "customer_id": "cust_001",
                "updated_at": "2026-06-02T00:00:00Z",
                "order_count": 3,
                "lifetime_value": 42.5,
                "active": True,
                "profile": {"tier": "local"},
            },
            "primary_key_values": {"customer_id": "cust_001"},
            "cursor_values": {"updated_at": "2026-06-02T00:00:00Z"},
            "metadata": {"fixture": "it_record_envelope_v1_customers"},
        }
    )


def valid_it_state_checkpoint_fixture_v1() -> ItStateCheckpointV1:
    return validate_it_state_checkpoint_v1(
        {
            "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
            "checkpoint_id": "checkpoint_customers_cursor_001",
            "connector_ref": "connector_ref_customers",
            "stream_id": "customers",
            "namespace": "public",
            "checkpoint_kind": "cursor",
            "state": {"cursor": {"updated_at": "2026-06-02T00:00:00Z"}},
            "record_count": 1,
            "emitted_at_utc": "2026-06-02T00:00:00Z",
            "metadata": {"fixture": "it_state_checkpoint_v1_customers"},
        }
    )


def valid_it_read_request_fixture_v1() -> ItReadRequestV1:
    return validate_it_read_request_v1(
        {
            "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
            "request_id": "read_request_customers_001",
            "connector_ref": "connector_ref_customers",
            "stream_id": "customers",
            "namespace": "public",
            "sync_mode": "incremental",
            "catalog_id": "catalog_it_customers_v1",
            "actor_ref": "actor_ref_local_operator",
            "workspace_ref": "workspace_ref_local",
            "credential_ref": "credential_ref_customers",
            "policy_context_ref": "policy_context_ref_local",
            "checkpoint_ref": "checkpoint_customers_cursor_000",
            "limit": 100,
            "metadata": {"fixture": "it_read_request_v1_customers"},
        }
    )


def valid_it_read_batch_fixture_v1() -> ItReadBatchV1:
    return validate_it_read_batch_v1(
        {
            "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
            "batch_id": "read_batch_customers_001",
            "request": valid_it_read_request_fixture_v1(),
            "stream_id": "customers",
            "records": [valid_it_record_envelope_fixture_v1()],
            "is_final": True,
            "checkpoint": valid_it_state_checkpoint_fixture_v1(),
            "batch_kind": "records",
            "metadata": {"fixture": "it_read_batch_v1_customers"},
        }
    )


def valid_it_read_result_fixture_v1() -> ItReadResultV1:
    return validate_it_read_result_v1(
        {
            "schema_version": IT_STRUCTURED_READ_CONTRACT_SCHEMA_VERSION,
            "request": valid_it_read_request_fixture_v1(),
            "status": "success",
            "batches": [valid_it_read_batch_fixture_v1()],
            "final_checkpoint": valid_it_state_checkpoint_fixture_v1(),
            "warnings": [],
            "metadata": {"fixture": "it_read_result_v1_customers"},
        }
    )


__all__ = [
    "valid_it_read_batch_fixture_v1",
    "valid_it_read_request_fixture_v1",
    "valid_it_read_result_fixture_v1",
    "valid_it_record_envelope_fixture_v1",
    "valid_it_state_checkpoint_fixture_v1",
]
