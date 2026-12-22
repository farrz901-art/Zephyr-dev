from __future__ import annotations

from zephyr_core.contracts.v2.source_identity_contracts import (
    SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
    SourceArtifactRefV1,
    SourceIdentitySetV1,
    SourcePermissionsSnapshotV1,
    SourceRecordRefV1,
    SourceRecordVersionV1,
    SourceSystemRefV1,
)


def valid_source_system_ref_fixture_v1() -> SourceSystemRefV1:
    return {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "source_ref": "source_ref_http_json_demo",
        "source_system_kind": "http",
        "flow_kind": "it",
        "source_contract_id": "source_contract_http_json_cursor_v1",
        "source_spec_id": "source_spec_http_json_demo",
        "display_name": "HTTP JSON customer source",
        "workspace_ref": "workspace_ref_local",
        "actor_ref": "actor_ref_operator",
        "credential_ref": "credential_ref_source_demo",
        "policy_context_ref": "policy_context_ref_source_demo",
        "surface": "sdk",
        "metadata": {"fixture": "source_system_ref_v1"},
    }


def valid_source_record_version_fixture_v1() -> SourceRecordVersionV1:
    return {
        "version_kind": "content_hash",
        "version_ref": "version_ref_customer_001_hash",
        "content_sha256": "sha256_customer_001",
        "observed_at_utc": "2026-06-03T00:00:00Z",
        "cursor_ref": "cursor_ref_page_001",
        "metadata": {"fixture": "source_record_version_v1"},
    }


def valid_source_permissions_snapshot_fixture_v1() -> SourcePermissionsSnapshotV1:
    return {
        "snapshot_kind": "principal_refs",
        "snapshot_ref": "permissions_snapshot_ref_customer_001",
        "captured_at_utc": "2026-06-03T00:00:00Z",
        "principal_refs": ["principal_ref_operator", "principal_ref_workspace"],
        "policy_ref": "policy_ref_source_read",
        "workspace_ref": "workspace_ref_local",
        "metadata": {"fixture": "source_permissions_snapshot_v1"},
    }


def valid_source_record_ref_fixture_v1() -> SourceRecordRefV1:
    return {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "source_ref": "source_ref_http_json_demo",
        "record_id": "record_id_customer_001",
        "record_kind": "structured_record",
        "record_version": valid_source_record_version_fixture_v1(),
        "permissions_snapshot": valid_source_permissions_snapshot_fixture_v1(),
        "source_uri": "https://source.example.invalid/customers",
        "source_path": "customers/001",
        "display_name": "Customer 001 source record",
        "discovered_at_utc": "2026-06-03T00:00:00Z",
        "updated_at_utc": "2026-06-03T00:00:00Z",
        "metadata": {"fixture": "source_record_ref_v1"},
    }


def valid_source_artifact_ref_fixture_v1() -> SourceArtifactRefV1:
    return {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "artifact_ref": "source_artifact_ref_customer_001_raw_record",
        "artifact_kind": "raw_record_ref",
        "source_ref": "source_ref_http_json_demo",
        "record_ref": "record_id_customer_001",
        "version_ref": "version_ref_customer_001_hash",
        "permissions_snapshot_ref": "permissions_snapshot_ref_customer_001",
        "content_type": "application/json",
        "size_bytes": 128,
        "created_at_utc": "2026-06-03T00:00:00Z",
        "metadata": {"fixture": "source_artifact_ref_v1"},
    }


def valid_source_identity_set_fixture_v1() -> SourceIdentitySetV1:
    return {
        "schema_version": SOURCE_IDENTITY_CONTRACT_SCHEMA_VERSION,
        "source": valid_source_system_ref_fixture_v1(),
        "records": [valid_source_record_ref_fixture_v1()],
        "artifacts": [valid_source_artifact_ref_fixture_v1()],
        "permissions_snapshots": [valid_source_permissions_snapshot_fixture_v1()],
        "metadata": {"fixture": "source_identity_set_v1"},
    }
