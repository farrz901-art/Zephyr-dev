from __future__ import annotations

from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    SourceArtifactReadResultV1,
    source_artifact_read_result_to_pipeline_input_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_TEXT_SHA = "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"
_VECTOR_SHA = "f6bb1294da2f78cd935b01c7656280df5eaa0439e9d97bc03775825a41a508e4"


def _manifest(
    *,
    source_kind: str,
    output_artifact_kind: str,
    artifact_id: str,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_kind": source_kind,
        "source_id": f"{source_kind}_demo",
        "output_artifact_kind": output_artifact_kind,
        "output_artifact_id": artifact_id,
        "artifact_count": 1,
        "source_ref": {
            "schema_version": 1,
            "source_kind": source_kind,
            "source_id": f"{source_kind}_demo",
            "source_uri": f"inline://{source_kind}/{source_kind}_demo",
            "source_sha256": _TEXT_SHA,
            "content_sha256": _TEXT_SHA,
            "size_bytes": 64,
        },
        "payload_sha256": _TEXT_SHA,
        "config_sha256": _TEXT_SHA,
        "artifact_path": "source_artifact_payload.json",
        "manifest_path": "source_artifact_manifest.json",
        "run_id": None,
        "workflow_plan_id": None,
        "compile_id": None,
    }


def _result(
    *,
    source_kind: str,
    output_artifact_kind: str,
    payload: object,
) -> SourceArtifactReadResultV1:
    artifact_id = f"{output_artifact_kind}_v1_demo"
    return cast(
        "SourceArtifactReadResultV1",
        {
            "schema_version": 1,
            "source_kind": source_kind,
            "source_id": f"{source_kind}_demo",
            "output_artifact_kind": output_artifact_kind,
            "output_artifact_id": artifact_id,
            "payload": payload,
            "manifest": _manifest(
                source_kind=source_kind,
                output_artifact_kind=output_artifact_kind,
                artifact_id=artifact_id,
            ),
            "artifact_descriptors": [
                {
                    "schema_version": 1,
                    "artifact_kind": "source_artifact_payload",
                    "artifact_id": "source_artifact_payload_v1_demo",
                    "path": "source_artifact_payload.json",
                    "sha256": _TEXT_SHA,
                    "size_bytes": 64,
                    "media_type": "application/json",
                }
            ],
            "error_code": None,
            "error_message": None,
        },
    )


def test_source_artifact_pipeline_maps_text_documents() -> None:
    mapping = source_artifact_read_result_to_pipeline_input_v1(
        result=_result(
            source_kind="inline_text_documents",
            output_artifact_kind="text_documents",
            payload=cast(
                "object",
                {
                    "text_documents": [
                        {
                            "document_id": "doc_1",
                            "text": "alpha",
                            "text_sha256": _TEXT_SHA,
                            "metadata": {},
                            "source": None,
                        }
                    ]
                },
            ),
        )
    )

    assert mapping["ok"] is True
    assert mapping["pipeline_input_artifact"] is not None
    assert mapping["pipeline_input_artifact"]["artifact_kind"] == "text_documents"
    assert "documents" in mapping["pipeline_input_artifact"]["payload"]


def test_source_artifact_pipeline_maps_partition_elements_and_chunks() -> None:
    partition_mapping = source_artifact_read_result_to_pipeline_input_v1(
        result=_result(
            source_kind="inline_partition_elements",
            output_artifact_kind="partition_elements",
            payload=cast(
                "object",
                {"elements": [{"element_id": "el_1", "text": "alpha", "metadata": {}}]},
            ),
        )
    )
    chunk_mapping = source_artifact_read_result_to_pipeline_input_v1(
        result=_result(
            source_kind="inline_chunks",
            output_artifact_kind="chunks",
            payload={
                "chunks": [
                    {
                        "schema_version": 1,
                        "chunk_id": "chunk_v1_demo",
                        "chunk_index": 0,
                        "strategy": "by_character",
                        "text": "alpha",
                        "text_sha256": _TEXT_SHA,
                        "char_start": 0,
                        "char_end": 5,
                        "source": {
                            "schema_version": 1,
                            "source_artifact_kind": "partition_elements",
                            "source_artifact_id": "part_demo",
                            "source_element_ids": ["el_1"],
                            "source_sha256": None,
                            "page_number": 1,
                        },
                        "metadata": {},
                    }
                ]
            },
        )
    )

    assert partition_mapping["ok"] is True
    assert partition_mapping["pipeline_input_artifact"] is not None
    assert partition_mapping["pipeline_input_artifact"]["artifact_kind"] == "partition_elements"
    assert chunk_mapping["ok"] is True
    assert chunk_mapping["pipeline_input_artifact"] is not None
    assert chunk_mapping["pipeline_input_artifact"]["artifact_kind"] == "chunks"


def test_source_artifact_pipeline_defers_existing_vector_mapping() -> None:
    mapping = source_artifact_read_result_to_pipeline_input_v1(
        result=_result(
            source_kind="existing_vector_records",
            output_artifact_kind="existing_vector",
            payload={
                "existing_vectors": [
                    {
                        "record_id": "vec_1",
                        "text": "alpha",
                        "text_sha256": _TEXT_SHA,
                        "vector": [0.1, 0.2],
                        "vector_sha256": _VECTOR_SHA,
                        "metadata": {},
                        "source": {"source_artifact_kind": "existing_vector"},
                    }
                ]
            },
        )
    )

    assert mapping["ok"] is False
    assert mapping["reason_code"] == "existing_vector_pipeline_mapping_deferred"
    assert mapping["pipeline_input_artifact"] is None


def test_source_artifact_pipeline_rejects_unsupported_output_kind_without_exception() -> None:
    mapping = source_artifact_read_result_to_pipeline_input_v1(
        result=_result(
            source_kind="existing_vector_records",
            output_artifact_kind="vector_payload",
            payload={"records": []},
        )
    )

    assert mapping["ok"] is False
    assert mapping["reason_code"] == "unsupported_source_artifact_kind"
