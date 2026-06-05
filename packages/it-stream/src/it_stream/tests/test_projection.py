from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import cast

import pytest

from it_stream.projection import (
    ItProjectionPlanV1,
    ItProjectionRuntimeError,
    build_it_projection_plan_v1,
    build_it_projection_ref_v1,
    build_it_projection_result_v1,
    project_it_text_document_to_chunk_v1,
    write_it_projection_artifacts_v1,
)
from it_stream.service import ItProcessResultV1, ItRecordV1
from it_stream.structured_read_contracts import ItReadResultV1
from it_stream.sync_runtime import run_it_sync_from_process_result_v1

pytestmark = [pytest.mark.contract]


def _process_result() -> ItProcessResultV1:
    return ItProcessResultV1(
        filename="customers.json",
        sha256="c" * 64,
        size_bytes=128,
        backend="airbyte-message-json",
        stream="customers",
        records=[
            ItRecordV1(
                data={
                    "customer_id": "001",
                    "updated_at": "2026-06-01T00:00:00Z",
                    "name": "Ada",
                    "profile": {"tier": "gold"},
                },
                emitted_at="2026-06-01T00:00:00Z",
            ),
            ItRecordV1(
                data={"customer_id": "002", "updated_at": "2026-06-02T00:00:00Z", "name": "Bob"},
                emitted_at="2026-06-02T00:00:00Z",
            ),
            ItRecordV1(
                data={"customer_id": "003", "updated_at": "2026-06-03T00:00:00Z"},
                emitted_at="2026-06-03T00:00:00Z",
            ),
        ],
        states=[],
        logs=[],
        warnings=[],
    )


def _read_result() -> ItReadResultV1:
    return run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_projection_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=2,
    )


def _plan(
    read_result: ItReadResultV1,
    *,
    selected_fields: tuple[str, ...] = ("customer_id", "name"),
    include_field_names: bool = True,
) -> ItProjectionPlanV1:
    projection_ref = build_it_projection_ref_v1(
        read_result=read_result,
        projection_mode="selected_fields_text",
        selected_fields=selected_fields,
        include_field_names=include_field_names,
    )
    return build_it_projection_plan_v1(
        projection_ref=projection_ref,
        projection_mode="selected_fields_text",
        selected_fields=selected_fields,
        include_field_names=include_field_names,
    )


def _jsonl_rows(path: Path) -> list[object]:
    text = path.read_text(encoding="utf-8")
    if not text:
        return []
    return [json.loads(line) for line in text.splitlines()]


def test_selected_fields_text_projects_selected_fields_into_text_documents() -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )

    assert len(result["text_documents"]) == 3
    assert result["text_documents"][0]["text"] == "customer_id: 001\nname: Ada"


def test_selected_fields_text_include_field_names_true_includes_names() -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result, include_field_names=True),
    )

    assert "customer_id: 001" in result["text_documents"][0]["text"]
    assert "name: Ada" in result["text_documents"][0]["text"]


def test_selected_fields_text_include_field_names_false_includes_values_only() -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result, selected_fields=("customer_id", "name"), include_field_names=False),
    )

    assert result["text_documents"][0]["text"] == "001\nAda"


def test_canonical_record_json_projection_is_deterministic() -> None:
    read_result = _read_result()
    projection_ref = build_it_projection_ref_v1(
        read_result=read_result,
        projection_mode="canonical_record_json",
    )
    plan = build_it_projection_plan_v1(
        projection_ref=projection_ref,
        projection_mode="canonical_record_json",
    )

    first = build_it_projection_result_v1(read_result=read_result, plan=plan)
    second = build_it_projection_result_v1(read_result=read_result, plan=plan)

    assert first["text_documents"][0]["text"] == (
        '{"customer_id":"001","name":"Ada","profile":{"tier":"gold"},'
        '"updated_at":"2026-06-01T00:00:00Z"}'
    )
    assert first == second


def test_missing_selected_fields_skip_record_and_add_safe_warning() -> None:
    read_result = _read_result()
    plan = _plan(read_result, selected_fields=("missing_field",))

    result = build_it_projection_result_v1(read_result=read_result, plan=plan)

    assert result["text_documents"] == []
    assert result["chunks"] == []
    assert len(result["summary"]["warnings"]) == 3
    assert all("selected fields" in warning for warning in result["summary"]["warnings"])


def test_text_document_id_and_chunk_id_are_deterministic() -> None:
    read_result = _read_result()
    plan = _plan(read_result)

    first = build_it_projection_result_v1(read_result=read_result, plan=plan)
    second = build_it_projection_result_v1(read_result=read_result, plan=plan)

    assert (
        first["text_documents"][0]["text_document_id"]
        == (second["text_documents"][0]["text_document_id"])
    )
    assert first["chunks"][0]["chunk_id"] == second["chunks"][0]["chunk_id"]


def test_one_chunk_per_text_document_and_linkage_by_default() -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )

    assert len(result["chunks"]) == len(result["text_documents"])
    for text_document, chunk in zip(result["text_documents"], result["chunks"], strict=True):
        assert chunk["text_document_id"] == text_document["text_document_id"]
        assert chunk["record_id"] == text_document["record_id"]
        assert chunk["text"] == text_document["text"]


def test_projection_summary_counts_are_correct() -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )

    assert result["summary"]["source_record_count"] == 3
    assert result["summary"]["text_document_count"] == 3
    assert result["summary"]["chunk_count"] == 3


def test_projection_validates_read_result_before_projecting() -> None:
    read_result = dict(_read_result())
    read_result["status"] = "not-supported"
    plan = build_it_projection_plan_v1(
        projection_ref="it_projection_demo",
        projection_mode="canonical_record_json",
    )

    with pytest.raises(ValueError, match="status"):
        build_it_projection_result_v1(
            read_result=cast("ItReadResultV1", read_result),
            plan=plan,
        )


def test_projection_rejects_invalid_selected_fields_plan() -> None:
    with pytest.raises(ItProjectionRuntimeError, match="selected_fields"):
        build_it_projection_plan_v1(
            projection_ref="it_projection_demo",
            projection_mode="selected_fields_text",
        )


@pytest.mark.parametrize(
    "metadata",
    [
        {"api_key": "x"},
        {"nested": {"pipeline_result": {"ok": True}}},
        {"nested": {"destination_write_result": {"ok": True}}},
    ],
)
def test_projection_metadata_rejects_secret_like_and_machine_evidence_keys(
    metadata: dict[str, object],
) -> None:
    with pytest.raises(ItProjectionRuntimeError, match="forbidden"):
        build_it_projection_plan_v1(
            projection_ref="it_projection_demo",
            projection_mode="canonical_record_json",
            metadata=metadata,
        )


def test_projection_result_does_not_include_forbidden_payload_keys() -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )
    text = json.dumps(result, sort_keys=True)

    assert "embeddings" not in text
    assert "vectors" not in text
    assert "provider_response" not in text
    assert "destination_write_result" not in text


def test_generated_chunks_preserve_record_and_document_linkage() -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )
    chunk = project_it_text_document_to_chunk_v1(text_document=result["text_documents"][0])

    assert chunk["record_id"] == result["text_documents"][0]["record_id"]
    assert chunk["text_document_id"] == result["text_documents"][0]["text_document_id"]


def test_writer_writes_projection_artifacts(tmp_path: Path) -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )
    written = write_it_projection_artifacts_v1(projection_result=result, projection_dir=tmp_path)
    output_dir = tmp_path / written["projection_ref"]

    assert (output_dir / "text_documents.jsonl").is_file()
    assert (output_dir / "chunks.jsonl").is_file()
    assert (output_dir / "projection_manifest.json").is_file()
    assert (output_dir / "projection_summary.json").is_file()
    assert _jsonl_rows(output_dir / "text_documents.jsonl") == result["text_documents"]
    assert _jsonl_rows(output_dir / "chunks.jsonl") == result["chunks"]


def test_writer_does_not_write_forbidden_outputs(tmp_path: Path) -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )
    written = write_it_projection_artifacts_v1(projection_result=result, projection_dir=tmp_path)
    output_names = {path.name for path in (tmp_path / written["projection_ref"]).iterdir()}

    assert "elements.json" not in output_names
    assert "normalized.txt" not in output_names
    assert "records.jsonl" not in output_names
    assert "batches.jsonl" not in output_names
    assert "embeddings.jsonl" not in output_names
    assert "vectors.jsonl" not in output_names
    assert "destination_write_result.json" not in output_names


def test_writer_sha256_and_size_match_written_files(tmp_path: Path) -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )
    written = write_it_projection_artifacts_v1(projection_result=result, projection_dir=tmp_path)

    for artifact_ref in written["artifact_refs"]:
        path = tmp_path / artifact_ref["path"]
        data = path.read_bytes()

        assert len(data) == artifact_ref["size_bytes"]
        assert hashlib.sha256(data).hexdigest() == artifact_ref["sha256"]


def test_writer_overwrite_guard_and_rewrite(tmp_path: Path) -> None:
    read_result = _read_result()
    result = build_it_projection_result_v1(
        read_result=read_result,
        plan=_plan(read_result),
    )
    first = write_it_projection_artifacts_v1(projection_result=result, projection_dir=tmp_path)

    with pytest.raises(ItProjectionRuntimeError, match="already exists"):
        write_it_projection_artifacts_v1(projection_result=result, projection_dir=tmp_path)

    second = write_it_projection_artifacts_v1(
        projection_result=result,
        projection_dir=tmp_path,
        overwrite=True,
    )
    assert first == second


def test_projection_module_source_contains_no_partition_markers() -> None:
    source = Path("packages/it-stream/src/it_stream/projection.py").read_text(encoding="utf-8")

    assert "PartitionResult" not in source
    assert "PartitionStrategy" not in source
    assert "ZephyrElement" not in source
    assert "partition_input_document" not in source


def test_projection_module_source_contains_no_runtime_handoff_markers() -> None:
    source = Path("packages/it-stream/src/it_stream/projection.py").read_text(encoding="utf-8")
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
    )

    assert not any(marker in source.lower() for marker in forbidden_markers)
