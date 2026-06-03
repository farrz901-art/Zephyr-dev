from __future__ import annotations

from zephyr_core.contracts.v2.destination_identity_contracts import (
    DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
    DestinationIdempotencyRefV1,
    DestinationIdentitySetV1,
    DestinationObjectRefV1,
    DestinationSystemRefV1,
    DestinationWriteArtifactRefV1,
    DestinationWritePolicyRefV1,
)


def valid_destination_system_ref_fixture_v1() -> DestinationSystemRefV1:
    return {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "destination_ref": "destination_ref_local_filesystem_demo",
        "destination_system_kind": "filesystem",
        "flow_kind": "it",
        "destination_contract_id": "destination_contract_filesystem_records_v1",
        "destination_spec_id": "destination_spec_filesystem_demo",
        "display_name": "Local filesystem structured destination",
        "workspace_ref": "workspace_ref_local",
        "actor_ref": "actor_ref_operator",
        "credential_ref": "credential_ref_destination_demo",
        "policy_context_ref": "policy_context_ref_destination_demo",
        "surface": "sdk",
        "metadata": {"fixture": "destination_system_ref_v1"},
    }


def valid_destination_object_ref_fixture_v1() -> DestinationObjectRefV1:
    return {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "destination_ref": "destination_ref_local_filesystem_demo",
        "object_ref": "destination_object_ref_records_jsonl",
        "object_kind": "file",
        "collection_ref": "destination_collection_ref_it_records",
        "source_ref": "source_ref_http_json_demo",
        "record_ref": "record_id_customer_001",
        "source_artifact_ref": "source_artifact_ref_customer_001_raw_record",
        "display_name": "records.jsonl destination object",
        "destination_uri": "file://destination.example.invalid/records.jsonl",
        "destination_path": "it_records/records.jsonl",
        "created_at_utc": "2026-06-03T00:00:00Z",
        "updated_at_utc": "2026-06-03T00:00:00Z",
        "metadata": {"fixture": "destination_object_ref_v1"},
    }


def valid_destination_idempotency_ref_fixture_v1() -> DestinationIdempotencyRefV1:
    return {
        "idempotency_mode": "source_record_version",
        "idempotency_ref": "destination_idempotency_ref_customer_001_version",
        "source_ref": "source_ref_http_json_demo",
        "record_ref": "record_id_customer_001",
        "version_ref": "version_ref_customer_001_hash",
        "content_sha256": "sha256_customer_001",
        "write_key_ref": "write_key_ref_customer_001",
        "metadata": {"fixture": "destination_idempotency_ref_v1"},
    }


def valid_destination_write_policy_ref_fixture_v1() -> DestinationWritePolicyRefV1:
    return {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "write_policy_ref": "destination_write_policy_ref_append_records",
        "policy_kind": "write_mode",
        "write_mode": "append",
        "idempotency": valid_destination_idempotency_ref_fixture_v1(),
        "policy_context_ref": "policy_context_ref_destination_demo",
        "credential_ref": "credential_ref_destination_demo",
        "operator_review_ref": "operator_review_ref_not_required",
        "retention_policy_ref": "retention_policy_ref_default",
        "schema_policy_ref": "schema_policy_ref_records_jsonl",
        "reason": "Reference append policy for structured records",
        "metadata": {"fixture": "destination_write_policy_ref_v1"},
    }


def valid_destination_write_artifact_ref_fixture_v1() -> DestinationWriteArtifactRefV1:
    return {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": "destination_write_artifact_ref_customer_001_plan",
        "artifact_kind": "write_plan_ref",
        "destination_ref": "destination_ref_local_filesystem_demo",
        "object_ref": "destination_object_ref_records_jsonl",
        "source_ref": "source_ref_http_json_demo",
        "record_ref": "record_id_customer_001",
        "source_artifact_ref": "source_artifact_ref_customer_001_raw_record",
        "write_policy_ref": "destination_write_policy_ref_append_records",
        "idempotency_ref": "destination_idempotency_ref_customer_001_version",
        "content_type": "application/json",
        "size_bytes": 256,
        "created_at_utc": "2026-06-03T00:00:00Z",
        "metadata": {"fixture": "destination_write_artifact_ref_v1"},
    }


def valid_destination_identity_set_fixture_v1() -> DestinationIdentitySetV1:
    return {
        "schema_version": DESTINATION_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "destination": valid_destination_system_ref_fixture_v1(),
        "objects": [valid_destination_object_ref_fixture_v1()],
        "write_policies": [valid_destination_write_policy_ref_fixture_v1()],
        "artifacts": [valid_destination_write_artifact_ref_fixture_v1()],
        "metadata": {"fixture": "destination_identity_set_v1"},
    }
