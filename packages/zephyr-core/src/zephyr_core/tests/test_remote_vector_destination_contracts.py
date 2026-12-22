from __future__ import annotations

import hashlib
import json
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
    RemoteVectorDestinationBatchRequestV1,
    RemoteVectorDestinationConfigV1,
    RemoteVectorDestinationContractV1,
    RemoteVectorDestinationManifestV1,
    RemoteVectorDestinationReadinessV1,
    RemoteVectorDestinationWriteResultV1,
    validate_remote_vector_destination_batch_request_v1,
    validate_remote_vector_destination_config_v1,
    validate_remote_vector_destination_contract_v1,
    validate_remote_vector_destination_manifest_v1,
    validate_remote_vector_destination_readiness_v1,
    validate_remote_vector_destination_write_result_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _vector(values: list[float]) -> tuple[list[float], str]:
    return (
        values,
        _sha256_text(
            json.dumps(
                {"dimensions": len(values), "values": values},
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        ),
    )


def _contract() -> RemoteVectorDestinationContractV1:
    return {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": "fake_remote_vector",
        "display_name": "Fake Remote Vector Destination Adapter",
        "currently_implemented": True,
        "runtime_ready_by_default": True,
        "accepts_artifact_kinds": ["vector_payload"],
        "preferred_artifact_kind": "vector_payload",
        "requires_network": False,
        "requires_credentials": False,
        "dependency_free": True,
        "deterministic": True,
        "live_write_supported": False,
        "default_batch_size": 64,
    }


def _config() -> RemoteVectorDestinationConfigV1:
    return {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": "fake_remote_vector",
        "collection_name": "demo",
        "endpoint_url": None,
        "api_key_env_var": None,
        "api_key_ref": None,
        "live_enabled": False,
        "batch_size": 2,
        "timeout_seconds": None,
        "idempotency_mode": "upsert",
        "vector_field_name": "vector",
        "text_field_name": "text",
        "metadata_field_name": "metadata",
        "source_field_name": "source",
        "metadata_mode": "preserve",
        "create_collection_if_missing": False,
        "dry_run": True,
    }


def _readiness() -> RemoteVectorDestinationReadinessV1:
    return {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": "fake_remote_vector",
        "contract_known": True,
        "currently_implemented": True,
        "runtime_ready": True,
        "live_enabled": False,
        "requires_network": False,
        "requires_credentials": False,
        "credentials_ready": True,
        "dependency_ready": True,
        "endpoint_ready": True,
        "collection_ready": True,
        "missing_reason": None,
        "warnings": [],
        "errors": [],
    }


def _batch_request() -> RemoteVectorDestinationBatchRequestV1:
    values, vector_sha256 = _vector([0.0, 1.0])
    payload = {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": "fake_remote_vector",
        "collection_name": "demo",
        "records": [
            {
                "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
                "point_id": "point_v1_demo",
                "vector_payload_id": "vecpayload_v1_demo",
                "collection_name": "demo",
                "properties": {"text": "alpha"},
                "vector": values,
                "vector_sha256": vector_sha256,
                "metadata": {"vector_dimensions": 2},
            }
        ],
    }
    return cast(RemoteVectorDestinationBatchRequestV1, payload)


def _manifest() -> RemoteVectorDestinationManifestV1:
    return {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": "fake_remote_vector",
        "collection_name": "demo",
        "attempted_count": 1,
        "accepted_count": 1,
        "skipped_count": 0,
        "failed_count": 0,
        "request_sha256": "a" * 64,
        "response_sha256": "b" * 64,
        "config_sha256": "c" * 64,
        "source_artifact_kind": "vector_payload",
        "source_artifact_id": "vector_payload_demo",
        "run_id": "run_vec2",
        "workflow_plan_id": "wfplan_v1_vec2",
        "compile_id": "wfcompile_v1_vec2",
        "live_enabled": False,
        "dry_run": True,
    }


def _write_result() -> RemoteVectorDestinationWriteResultV1:
    return {
        "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_id": "fake_remote_vector",
        "status": "success",
        "collection_name": "demo",
        "attempted_count": 1,
        "accepted_count": 1,
        "skipped_count": 0,
        "failed_count": 0,
        "response_records": [
            {
                "schema_version": REMOTE_VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
                "point_id": "point_v1_demo",
                "vector_payload_id": "vecpayload_v1_demo",
                "status": "accepted",
                "remote_id": "fake_remote::point_v1_demo",
                "error_code": None,
                "error_message": None,
            }
        ],
        "manifest_path": "/tmp/remote_vector_destination_manifest.json",
        "artifact_descriptors": [
            {
                "schema_version": 1,
                "artifact_kind": "remote_vector_destination_manifest",
                "artifact_id": "remote_vector_manifest_v1_demo",
                "path": "/tmp/remote_vector_destination_manifest.json",
                "sha256": "a" * 64,
                "size_bytes": 10,
                "media_type": "application/json",
            }
        ],
        "error_code": None,
        "error_message": None,
    }


def test_remote_vector_destination_contract_round_trips() -> None:
    payload = _contract()
    restored = validate_remote_vector_destination_contract_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_remote_vector_destination_config_round_trips() -> None:
    payload = _config()
    assert validate_remote_vector_destination_config_v1(json.loads(json.dumps(payload))) == payload


def test_remote_vector_destination_readiness_round_trips() -> None:
    payload = _readiness()
    restored = validate_remote_vector_destination_readiness_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_remote_vector_destination_batch_request_round_trips() -> None:
    payload = _batch_request()
    restored = validate_remote_vector_destination_batch_request_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_remote_vector_destination_manifest_round_trips() -> None:
    payload = _manifest()
    restored = validate_remote_vector_destination_manifest_v1(json.loads(json.dumps(payload)))
    assert restored == payload


def test_remote_vector_destination_write_result_round_trips() -> None:
    payload = _write_result()
    restored = validate_remote_vector_destination_write_result_v1(json.loads(json.dumps(payload)))
    assert restored == payload


@pytest.mark.parametrize(
    "payload",
    [
        {**_config(), "destination_id": "unknown"},
        {**_config(), "collection_name": ""},
        {**_config(), "collection_name": "bad/name"},
        {**_config(), "endpoint_url": "ftp://example.invalid"},
        {**_config(), "endpoint_url": "https://user:pass@example.invalid"},
        {**_config(), "api_key_env_var": "sk-secret"},
        {**_config(), "batch_size": 0},
        {**_config(), "batch_size": 4096},
        {**_config(), "timeout_seconds": 0.0},
        {**_config(), "metadata": {"api_key": "sk-test"}},
    ],
)
def test_invalid_remote_vector_destination_config_is_rejected(
    payload: dict[str, object],
) -> None:
    with pytest.raises((TypeError, ValueError)):
        validate_remote_vector_destination_config_v1(payload)


def test_batch_request_rejects_invalid_vector_hash() -> None:
    payload = _batch_request()
    payload["records"][0]["vector_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="vector_sha256 must match canonical vector hash"):
        validate_remote_vector_destination_batch_request_v1(payload)


def test_write_result_rejects_inconsistent_counts() -> None:
    payload = _write_result()
    payload["attempted_count"] = 2
    with pytest.raises(ValueError, match="must sum to attempted_count"):
        validate_remote_vector_destination_write_result_v1(payload)
