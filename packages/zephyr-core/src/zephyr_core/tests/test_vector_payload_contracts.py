from __future__ import annotations

import hashlib
import json

import pytest

from zephyr_core.contracts.v2 import (
    validate_vector_payload_config_v1,
    validate_vector_payload_manifest_v1,
    validate_vector_payload_record_v1,
    validate_vector_payload_result_v1,
    validate_vector_payload_source_ref_v1,
    validate_vector_payload_vector_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _vector_payload(dimensions: int = 3) -> dict[str, object]:
    values = [0.1, -0.2, 0.3][:dimensions]
    return {
        "schema_version": 1,
        "dimensions": dimensions,
        "values": values,
        "vector_sha256": _sha256_text(
            json.dumps(
                {"dimensions": dimensions, "values": values},
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
        ),
    }


def _source_payload() -> dict[str, object]:
    return {
        "schema_version": 1,
        "embedded_chunk_id": "embchunk_v1_demo",
        "chunk_id": "chunk_v1_demo",
        "chunk_index": 0,
        "text_sha256": _sha256_text("Alpha text"),
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "artifact_partition",
        "source_element_ids": ["el_1"],
        "page_number": 1,
        "metadata": {"filename": "alpha.pdf"},
    }


def _record_payload() -> dict[str, object]:
    return {
        "schema_version": 1,
        "vector_payload_id": "vecpayload_v1_demo",
        "point_id": "point_v1_demo",
        "text": "Alpha text",
        "text_sha256": _sha256_text("Alpha text"),
        "vector": _vector_payload(),
        "metadata": {
            "chunk_id": "chunk_v1_demo",
            "embedded_chunk_id": "embchunk_v1_demo",
            "embedding_provider": "deterministic_local",
            "embedding_model": "deterministic-hash-v1",
            "dimensions": 3,
        },
        "source": _source_payload(),
    }


def _manifest_payload() -> dict[str, object]:
    return {
        "schema_version": 1,
        "module_id": "vector_stager",
        "payload_format": "generic_vector_payload_v1",
        "vector_count": 1,
        "dimensions": 3,
        "vector_payload_sha256": "a" * 64,
        "vector_payload_path": "/tmp/vector_payload.jsonl",
        "config_sha256": "b" * 64,
        "source_artifact_kind": "embedded_chunks",
        "source_artifact_id": "embedded_chunks_v1_demo",
        "run_id": "run_demo",
        "workflow_plan_id": "wfplan_v1_demo",
        "compile_id": "wfcompile_v1_demo",
    }


def _result_payload() -> dict[str, object]:
    return {
        "schema_version": 1,
        "records": [_record_payload()],
        "manifest": _manifest_payload(),
        "receipt": {
            "schema_version": 1,
            "module_id": "vector_stager",
            "status": "success",
            "runtime_ready": True,
            "side_effect_free": True,
            "started_at_utc": None,
            "finished_at_utc": None,
            "duration_ms": None,
            "input": {
                "schema_version": 1,
                "module_id": "vector_stager",
                "input_artifact_kind": "embedded_chunks",
                "input_ref": {
                    "schema_version": 1,
                    "artifact_kind": "embedded_chunks",
                    "artifact_id": "embedded_chunks_v1_demo",
                    "path": None,
                    "sha256": "c" * 64,
                    "size_bytes": 123,
                    "media_type": "application/json",
                },
                "context": {
                    "schema_version": 1,
                    "run_id": "run_demo",
                    "workflow_id": "wf_demo",
                    "workflow_plan_id": "wfplan_v1_demo",
                    "compile_id": "wfcompile_v1_demo",
                    "lane_id": "lane_vector",
                    "node_id": "node_vector_stager",
                    "module_id": "vector_stager",
                    "pipeline_version": "uns2-s4",
                },
                "parameters": {
                    "schema_version": 1,
                    "payload_format": "generic_vector_payload_v1",
                    "id_namespace": "default",
                    "include_text": True,
                    "include_source": True,
                    "metadata_mode": "preserve",
                },
            },
            "output": {
                "schema_version": 1,
                "module_id": "vector_stager",
                "output_artifact_kind": "vector_payload",
                "output_ref": {
                    "schema_version": 1,
                    "artifact_kind": "vector_payload",
                    "artifact_id": "vector_payload_v1_demo",
                    "path": "/tmp/vector_payload.jsonl",
                    "sha256": "d" * 64,
                    "size_bytes": 456,
                    "media_type": "application/jsonl",
                },
            },
            "error_code": None,
            "error_message": None,
            "retryable": None,
            "artifact_descriptors": [],
        },
    }


def test_vector_payload_contract_round_trips() -> None:
    assert validate_vector_payload_vector_v1(_vector_payload())["dimensions"] == 3
    assert validate_vector_payload_source_ref_v1(_source_payload())["chunk_id"] == "chunk_v1_demo"
    assert validate_vector_payload_record_v1(_record_payload())["point_id"] == "point_v1_demo"
    assert (
        validate_vector_payload_config_v1(
            {
                "schema_version": 1,
                "payload_format": "generic_vector_payload_v1",
                "id_namespace": "default",
                "include_text": True,
                "include_source": True,
                "metadata_mode": "preserve",
            }
        )["payload_format"]
        == "generic_vector_payload_v1"
    )
    assert validate_vector_payload_manifest_v1(_manifest_payload())["module_id"] == "vector_stager"
    assert validate_vector_payload_result_v1(_result_payload())["manifest"]["vector_count"] == 1


def test_vector_payload_secret_like_metadata_rejected() -> None:
    payload = _record_payload()
    payload["metadata"] = {"api_key": "secret"}
    with pytest.raises(ValueError, match="secret-like"):
        validate_vector_payload_record_v1(payload)


def test_vector_payload_text_sha_enforced_when_text_present() -> None:
    payload = _record_payload()
    payload["text_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="text_sha256"):
        validate_vector_payload_record_v1(payload)


def test_vector_payload_vector_len_must_match_dimensions() -> None:
    payload = _vector_payload()
    payload["values"] = [0.1]
    with pytest.raises(ValueError, match="len\\(values\\)"):
        validate_vector_payload_vector_v1(payload)
