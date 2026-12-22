from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import cast

import pytest

from it_stream.projection import (
    ItProjectionResultV1,
    build_it_projection_plan_v1,
    build_it_projection_ref_v1,
    build_it_projection_result_v1,
)
from it_stream.service import ItProcessResultV1, ItRecordV1
from it_stream.sync_runtime import run_it_sync_from_process_result_v1
from it_stream.vector_handoff import (
    ItVectorHandoffResultV1,
    ItVectorHandoffRuntimeError,
    build_it_vector_handoff_plan_v1,
    build_it_vector_handoff_ref_v1,
    build_it_vector_handoff_result_v1,
    write_it_vector_handoff_artifacts_v1,
)

pytestmark = [pytest.mark.contract]


def _process_result() -> ItProcessResultV1:
    return ItProcessResultV1(
        filename="customers.json",
        sha256="d" * 64,
        size_bytes=128,
        backend="airbyte-message-json",
        stream="customers",
        records=[
            ItRecordV1(
                data={"customer_id": "001", "updated_at": "2026-06-01T00:00:00Z", "name": "Ada"},
                emitted_at="2026-06-01T00:00:00Z",
            ),
            ItRecordV1(
                data={"customer_id": "002", "updated_at": "2026-06-02T00:00:00Z", "name": "Bob"},
                emitted_at="2026-06-02T00:00:00Z",
            ),
        ],
        states=[],
        logs=[],
        warnings=[],
    )


def _projection_result() -> ItProjectionResultV1:
    read_result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_handoff_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=2,
    )
    projection_ref = build_it_projection_ref_v1(
        read_result=read_result,
        projection_mode="selected_fields_text",
        selected_fields=("customer_id", "name"),
    )
    plan = build_it_projection_plan_v1(
        projection_ref=projection_ref,
        projection_mode="selected_fields_text",
        selected_fields=("customer_id", "name"),
    )
    return build_it_projection_result_v1(read_result=read_result, plan=plan)


def _handoff_result() -> ItVectorHandoffResultV1:
    projection_result = _projection_result()
    handoff_ref = build_it_vector_handoff_ref_v1(projection_result=projection_result)
    plan = build_it_vector_handoff_plan_v1(
        handoff_ref=handoff_ref,
        projection_ref=projection_result["projection_ref"],
    )
    return build_it_vector_handoff_result_v1(projection_result=projection_result, plan=plan)


def _jsonl_rows(path: Path) -> list[object]:
    text = path.read_text(encoding="utf-8")
    if not text:
        return []
    return [json.loads(line) for line in text.splitlines()]


def test_handoff_builds_one_item_per_projection_chunk() -> None:
    projection_result = _projection_result()
    result = _handoff_result()

    assert len(result["items"]) == len(projection_result["chunks"])


def test_handoff_item_preserves_projection_linkage() -> None:
    projection_result = _projection_result()
    result = _handoff_result()
    item = result["items"][0]
    chunk = projection_result["chunks"][0]

    assert item["chunk_id"] == chunk["chunk_id"]
    assert item["text_document_id"] == chunk["text_document_id"]
    assert item["stream_id"] == chunk["stream_id"]
    assert item["record_id"] == chunk["record_id"]
    assert item["chunk_index"] == chunk["chunk_index"]
    assert item["text"] == chunk["text"]


def test_handoff_item_text_sha256_matches_text() -> None:
    item = _handoff_result()["items"][0]

    assert item["text_sha256"] == hashlib.sha256(item["text"].encode("utf-8")).hexdigest()


def test_handoff_ref_and_item_id_are_deterministic() -> None:
    first = _handoff_result()
    second = _handoff_result()

    assert first["handoff_ref"] == second["handoff_ref"]
    assert first["items"][0]["item_id"] == second["items"][0]["item_id"]


def test_handoff_summary_counts_items_and_text_bytes() -> None:
    result = _handoff_result()
    summary = result["summary"]
    expected_bytes = sum(len(item["text"].encode("utf-8")) for item in result["items"])

    assert summary["item_count"] == len(result["items"])
    assert summary["total_text_bytes"] == expected_bytes
    assert summary["gate_status"] == "ready"


def test_empty_projection_chunks_produce_safe_warning() -> None:
    projection_result = dict(_projection_result())
    projection_result["chunks"] = []
    projection_result["text_documents"] = []
    handoff_ref = build_it_vector_handoff_ref_v1(
        projection_result=cast("ItProjectionResultV1", projection_result)
    )
    plan = build_it_vector_handoff_plan_v1(
        handoff_ref=handoff_ref,
        projection_ref=cast("str", projection_result["projection_ref"]),
    )

    result = build_it_vector_handoff_result_v1(
        projection_result=cast("ItProjectionResultV1", projection_result),
        plan=plan,
    )

    assert result["items"] == []
    assert result["summary"]["item_count"] == 0
    assert result["summary"]["warnings"] == [
        "handoff produced zero items because projection result has zero chunks"
    ]


def test_empty_chunk_text_raises() -> None:
    projection_result = dict(_projection_result())
    chunks = [dict(chunk) for chunk in cast("list[dict[str, object]]", projection_result["chunks"])]
    chunks[0]["text"] = ""
    projection_result["chunks"] = chunks
    handoff_ref = "it_vector_handoff_demo"
    plan = build_it_vector_handoff_plan_v1(
        handoff_ref=handoff_ref,
        projection_ref=cast("str", projection_result["projection_ref"]),
    )

    with pytest.raises(ItVectorHandoffRuntimeError, match="non-empty"):
        build_it_vector_handoff_result_v1(
            projection_result=cast("ItProjectionResultV1", projection_result),
            plan=plan,
        )


@pytest.mark.parametrize(
    "metadata",
    [
        {"api_key": "x"},
        {"nested": {"pipeline_result": {"ok": True}}},
        {"nested": {"destination_write_result": {"ok": True}}},
        {"nested": {"provider_response": {"ok": True}}},
        {"nested": {"vector_db": {"ok": True}}},
    ],
)
def test_metadata_rejects_forbidden_boundary_keys(metadata: dict[str, object]) -> None:
    with pytest.raises(ItVectorHandoffRuntimeError, match="forbidden"):
        build_it_vector_handoff_plan_v1(
            handoff_ref="it_vector_handoff_demo",
            projection_ref="it_projection_demo",
            metadata=metadata,
        )


def test_handoff_result_contains_no_forbidden_payload_keys() -> None:
    result_text = json.dumps(_handoff_result(), sort_keys=True)

    assert "embeddings" not in result_text
    assert "vectors" not in result_text
    assert "provider_response" not in result_text
    assert "destination_write_result" not in result_text
    assert "pipeline_result" not in result_text


def test_gate_status_ready_does_not_execute_external_work(tmp_path: Path) -> None:
    result = _handoff_result()
    written = write_it_vector_handoff_artifacts_v1(
        handoff_result=result,
        handoff_dir=tmp_path,
    )

    assert result["plan"]["gate_status"] == "ready"
    assert written["summary"]["gate_status"] == "ready"
    assert len(list((tmp_path / written["handoff_ref"]).iterdir())) == 3


def test_writer_writes_handoff_artifacts(tmp_path: Path) -> None:
    result = _handoff_result()
    written = write_it_vector_handoff_artifacts_v1(
        handoff_result=result,
        handoff_dir=tmp_path,
    )
    output_dir = tmp_path / written["handoff_ref"]

    assert (output_dir / "handoff_items.jsonl").is_file()
    assert (output_dir / "handoff_manifest.json").is_file()
    assert (output_dir / "handoff_summary.json").is_file()
    assert _jsonl_rows(output_dir / "handoff_items.jsonl") == result["items"]


def test_writer_does_not_write_forbidden_outputs(tmp_path: Path) -> None:
    result = _handoff_result()
    written = write_it_vector_handoff_artifacts_v1(
        handoff_result=result,
        handoff_dir=tmp_path,
    )
    output_names = {path.name for path in (tmp_path / written["handoff_ref"]).iterdir()}

    assert "embeddings.jsonl" not in output_names
    assert "vectors.jsonl" not in output_names
    assert "destination_write_result.json" not in output_names
    assert "provider_response.json" not in output_names
    assert "elements.json" not in output_names
    assert "normalized.txt" not in output_names


def test_writer_sha256_and_size_match_written_files(tmp_path: Path) -> None:
    result = _handoff_result()
    written = write_it_vector_handoff_artifacts_v1(
        handoff_result=result,
        handoff_dir=tmp_path,
    )

    for artifact_ref in written["artifact_refs"]:
        path = tmp_path / artifact_ref["path"]
        data = path.read_bytes()

        assert len(data) == artifact_ref["size_bytes"]
        assert hashlib.sha256(data).hexdigest() == artifact_ref["sha256"]


def test_writer_overwrite_guard_and_rewrite(tmp_path: Path) -> None:
    result = _handoff_result()
    first = write_it_vector_handoff_artifacts_v1(
        handoff_result=result,
        handoff_dir=tmp_path,
    )

    with pytest.raises(ItVectorHandoffRuntimeError, match="already exists"):
        write_it_vector_handoff_artifacts_v1(
            handoff_result=result,
            handoff_dir=tmp_path,
        )

    second = write_it_vector_handoff_artifacts_v1(
        handoff_result=result,
        handoff_dir=tmp_path,
        overwrite=True,
    )
    assert first == second


def test_vector_handoff_module_source_contains_no_partition_markers() -> None:
    source = Path("packages/it-stream/src/it_stream/vector_handoff.py").read_text(encoding="utf-8")

    assert "PartitionResult" not in source
    assert "PartitionStrategy" not in source
    assert "ZephyrElement" not in source
    assert "partition_input_document" not in source


def test_vector_handoff_module_source_contains_no_forbidden_runtime_markers() -> None:
    source = Path("packages/it-stream/src/it_stream/vector_handoff.py").read_text(encoding="utf-8")
    forbidden_markers = (
        "embedding",
        "embedder",
        "vector_db",
        "vector_stager",
        "vector_destination",
        "ocr",
        "vlm",
        "model_provider",
        "write_to_destination",
        "destination_client",
        "destination_write",
        "provider_response",
    )

    assert not any(marker in source.lower() for marker in forbidden_markers)
