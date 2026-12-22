from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import cast

import pytest

from it_stream.service import ItProcessResultV1, ItRecordV1
from it_stream.staging import (
    ItStagingRuntimeError,
    build_it_staging_ref_v1,
    write_it_read_result_staging_v1,
)
from it_stream.structured_read_contracts import (
    ItReadResultV1,
    validate_it_read_result_v1,
)
from it_stream.sync_runtime import run_it_sync_from_process_result_v1

pytestmark = [pytest.mark.contract]


def _process_result() -> ItProcessResultV1:
    return ItProcessResultV1(
        filename="customers.json",
        sha256="b" * 64,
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
            ItRecordV1(
                data={"customer_id": "003", "updated_at": "2026-06-03T00:00:00Z", "name": "Cy"},
                emitted_at="2026-06-03T00:00:00Z",
            ),
        ],
        states=[],
        logs=[],
        warnings=["safe warning"],
    )


def _read_result() -> ItReadResultV1:
    return run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_stage_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=2,
    )


def _jsonl_rows(path: Path) -> list[object]:
    text = path.read_text(encoding="utf-8")
    if not text:
        return []
    return [json.loads(line) for line in text.splitlines()]


def _artifact_path(tmp_path: Path, relative_path: str) -> Path:
    return tmp_path / relative_path


def test_staging_validates_read_result_before_writing(tmp_path: Path) -> None:
    payload = dict(_read_result())
    payload["status"] = "not-supported"

    with pytest.raises(ValueError, match="status"):
        write_it_read_result_staging_v1(
            read_result=cast("ItReadResultV1", payload),
            staging_dir=tmp_path,
        )

    assert list(tmp_path.iterdir()) == []


def test_staging_writes_required_artifacts(tmp_path: Path) -> None:
    staged = write_it_read_result_staging_v1(read_result=_read_result(), staging_dir=tmp_path)
    output_dir = tmp_path / staged["staging_ref"]

    assert (output_dir / "records.jsonl").is_file()
    assert (output_dir / "batches.jsonl").is_file()
    assert (output_dir / "checkpoints.jsonl").is_file()
    assert (output_dir / "final_checkpoint.json").is_file()
    assert (output_dir / "manifest.json").is_file()
    assert (output_dir / "summary.json").is_file()


def test_records_jsonl_contains_all_record_envelopes(tmp_path: Path) -> None:
    read_result = _read_result()
    staged = write_it_read_result_staging_v1(read_result=read_result, staging_dir=tmp_path)
    records = _jsonl_rows(tmp_path / staged["staging_ref"] / "records.jsonl")

    assert len(records) == 3
    assert records == [record for batch in read_result["batches"] for record in batch["records"]]


def test_final_checkpoint_and_summary_are_preserved(tmp_path: Path) -> None:
    read_result = _read_result()
    staged = write_it_read_result_staging_v1(read_result=read_result, staging_dir=tmp_path)
    output_dir = tmp_path / staged["staging_ref"]
    final_checkpoint = json.loads((output_dir / "final_checkpoint.json").read_text("utf-8"))
    summary = json.loads((output_dir / "summary.json").read_text("utf-8"))

    assert final_checkpoint == read_result.get("final_checkpoint")
    assert summary == staged["summary"]
    assert summary["final_cursor"] == "2026-06-03T00:00:00Z"
    assert staged["summary"]["warnings"] == ["safe warning"]


def test_batches_and_checkpoints_jsonl_are_valid_contract_objects(tmp_path: Path) -> None:
    read_result = _read_result()
    staged = write_it_read_result_staging_v1(read_result=read_result, staging_dir=tmp_path)
    output_dir = tmp_path / staged["staging_ref"]
    batches = _jsonl_rows(output_dir / "batches.jsonl")
    checkpoints = _jsonl_rows(output_dir / "checkpoints.jsonl")
    final_checkpoint = read_result.get("final_checkpoint")

    assert final_checkpoint is not None
    assert batches == read_result["batches"]
    assert checkpoints == [final_checkpoint]
    validate_it_read_result_v1(read_result)


def test_manifest_and_result_artifact_refs_cover_expected_kinds(tmp_path: Path) -> None:
    staged = write_it_read_result_staging_v1(read_result=_read_result(), staging_dir=tmp_path)
    manifest_path = tmp_path / staged["staging_ref"] / "manifest.json"
    manifest = json.loads(manifest_path.read_text("utf-8"))

    assert manifest == staged["manifest"]
    assert {ref["artifact_kind"] for ref in manifest["artifact_refs"]} == {
        "records_jsonl",
        "batches_jsonl",
        "checkpoints_jsonl",
        "final_checkpoint_json",
        "summary_json",
    }
    assert {ref["artifact_kind"] for ref in staged["artifact_refs"]} == {
        "records_jsonl",
        "batches_jsonl",
        "checkpoints_jsonl",
        "final_checkpoint_json",
        "manifest_json",
        "summary_json",
    }


def test_artifact_sha256_and_size_match_written_files(tmp_path: Path) -> None:
    staged = write_it_read_result_staging_v1(read_result=_read_result(), staging_dir=tmp_path)

    for artifact_ref in staged["artifact_refs"]:
        path = _artifact_path(tmp_path, artifact_ref["path"])
        data = path.read_bytes()

        assert len(data) == artifact_ref["size_bytes"]
        assert hashlib.sha256(data).hexdigest() == artifact_ref["sha256"]


def test_staging_ref_is_deterministic(tmp_path: Path) -> None:
    read_result = _read_result()

    first = write_it_read_result_staging_v1(read_result=read_result, staging_dir=tmp_path)
    second = write_it_read_result_staging_v1(
        read_result=read_result,
        staging_dir=tmp_path,
        overwrite=True,
    )

    assert build_it_staging_ref_v1(read_result) == first["staging_ref"] == second["staging_ref"]
    assert first["artifact_refs"] == second["artifact_refs"]


def test_overwrite_false_rejects_existing_output(tmp_path: Path) -> None:
    read_result = _read_result()
    write_it_read_result_staging_v1(read_result=read_result, staging_dir=tmp_path)

    with pytest.raises(ItStagingRuntimeError, match="already exists"):
        write_it_read_result_staging_v1(read_result=read_result, staging_dir=tmp_path)


def test_staging_output_does_not_include_forbidden_files(tmp_path: Path) -> None:
    staged = write_it_read_result_staging_v1(read_result=_read_result(), staging_dir=tmp_path)
    output_names = {path.name for path in (tmp_path / staged["staging_ref"]).iterdir()}

    assert "elements.json" not in output_names
    assert "normalized.txt" not in output_names
    assert "text_documents.jsonl" not in output_names
    assert "chunks.jsonl" not in output_names
    assert "embeddings.jsonl" not in output_names
    assert "vectors.jsonl" not in output_names


def test_staging_module_source_contains_no_partition_markers() -> None:
    source = Path("packages/it-stream/src/it_stream/staging.py").read_text(encoding="utf-8")

    assert "PartitionResult" not in source
    assert "PartitionStrategy" not in source
    assert "ZephyrElement" not in source
    assert "partition_input_document" not in source


def test_staging_module_source_contains_no_runtime_handoff_markers() -> None:
    source = Path("packages/it-stream/src/it_stream/staging.py").read_text(encoding="utf-8")
    forbidden_markers = (
        "embedding",
        "embedder",
        "vector_db",
        "vector_destination",
        "ocr",
        "vlm",
        "model_provider",
        "write_to_destination",
        "destination_client",
        "destination_write",
    )

    assert not any(marker in source.lower() for marker in forbidden_markers)
