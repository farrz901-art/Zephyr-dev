from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
    validate_local_vector_destination_config_v1,
    validate_local_vector_destination_manifest_v1,
    validate_local_vector_destination_write_result_v1,
    validate_local_vector_index_record_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _vector_payload_vector() -> dict[str, object]:
    return {
        "schema_version": 1,
        "dimensions": 2,
        "values": [0.0, 1.0],
        "vector_sha256": "37415482d63fa3bccc4ff5f8b66d0bd184b942cfa76546c752bf119d56871bb9",
    }


def _source() -> dict[str, object]:
    return {
        "schema_version": 1,
        "embedded_chunk_id": "embchunk_v1_demo",
        "chunk_id": "chunk_v1_demo",
        "chunk_index": 0,
        "text_sha256": "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8",
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "artifact_demo",
        "source_element_ids": ["el_1"],
        "page_number": 1,
    }


def _record() -> dict[str, object]:
    return {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "collection_name": "demo",
        "point_id": "point_v1_demo",
        "vector_payload_id": "vecpayload_v1_demo",
        "text": "alpha",
        "text_sha256": "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8",
        "vector": _vector_payload_vector(),
        "metadata": {"embedded_chunk_id": "embchunk_v1_demo"},
        "source": _source(),
    }


def _manifest() -> dict[str, object]:
    return {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "collection_name": "demo",
        "index_format": "local_vector_index_jsonl_v1",
        "write_count": 1,
        "upsert_count": 1,
        "skipped_count": 0,
        "vector_dimensions": 2,
        "local_index_sha256": "f" * 64,
        "local_index_path": "E:/demo/local_vector_index.jsonl",
        "config_sha256": "e" * 64,
        "source_artifact_kind": "vector_payload",
        "source_artifact_id": "vector_payload_demo",
        "run_id": "run_demo",
        "workflow_plan_id": "wfplan_v1_demo",
        "compile_id": "wfcompile_v1_demo",
    }


def test_local_vector_destination_config_round_trips() -> None:
    payload = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "collection_name": "demo",
        "idempotency_mode": "upsert",
        "index_format": "local_vector_index_jsonl_v1",
        "metadata_mode": "preserve",
        "allow_overwrite": True,
    }

    restored = validate_local_vector_destination_config_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )

    assert restored["collection_name"] == "demo"


def test_local_vector_index_record_round_trips() -> None:
    restored = validate_local_vector_index_record_v1(
        json.loads(json.dumps(_record(), ensure_ascii=False)),
    )

    assert restored["destination_kind"] == "local_vector"
    assert restored["point_id"] == "point_v1_demo"


def test_local_vector_destination_manifest_round_trips() -> None:
    restored = validate_local_vector_destination_manifest_v1(
        json.loads(json.dumps(_manifest(), ensure_ascii=False)),
    )

    assert restored["destination_kind"] == "local_vector"
    assert restored["index_format"] == "local_vector_index_jsonl_v1"


def test_local_vector_destination_write_result_round_trips() -> None:
    payload = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "status": "success",
        "write_count": 1,
        "upsert_count": 1,
        "skipped_count": 0,
        "manifest": _manifest(),
        "artifact_descriptors": [
            {
                "schema_version": 1,
                "artifact_kind": "local_vector_index",
                "artifact_id": "local_vector_index_v1_demo",
                "path": "E:/demo/local_vector_index.jsonl",
                "sha256": "f" * 64,
                "size_bytes": 10,
                "media_type": "application/jsonl",
            }
        ],
        "error_code": None,
        "error_message": None,
    }

    restored = validate_local_vector_destination_write_result_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )

    assert restored["status"] == "success"
    assert restored["manifest"]["write_count"] == 1


@pytest.mark.parametrize(
    "payload",
    [
        {
            "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "destination_kind": "local_vector",
            "collection_name": "",
            "idempotency_mode": "upsert",
            "index_format": "local_vector_index_jsonl_v1",
            "metadata_mode": "preserve",
            "allow_overwrite": True,
        },
        {
            "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
            "destination_kind": "local_vector",
            "collection_name": "bad/name",
            "idempotency_mode": "upsert",
            "index_format": "local_vector_index_jsonl_v1",
            "metadata_mode": "preserve",
            "allow_overwrite": True,
        },
    ],
)
def test_invalid_collection_name_is_rejected(payload: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        validate_local_vector_destination_config_v1(payload)


def test_secret_like_metadata_is_rejected() -> None:
    payload = {
        "schema_version": VECTOR_DESTINATION_CONTRACT_SCHEMA_VERSION,
        "destination_kind": "local_vector",
        "collection_name": "demo",
        "idempotency_mode": "upsert",
        "index_format": "local_vector_index_jsonl_v1",
        "metadata_mode": "preserve",
        "allow_overwrite": True,
        "metadata": {"api_key": "sk-test"},
    }

    with pytest.raises(ValueError):
        validate_local_vector_destination_config_v1(payload)
