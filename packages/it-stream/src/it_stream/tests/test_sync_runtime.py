from __future__ import annotations

from pathlib import Path

import pytest

from it_stream.service import ItProcessResultV1, ItRecordV1
from it_stream.structured_read_contracts import (
    canonical_it_read_result_json_v1,
    validate_it_read_batch_v1,
    validate_it_read_request_v1,
    validate_it_read_result_v1,
    validate_it_record_envelope_v1,
    validate_it_state_checkpoint_v1,
)
from it_stream.sync_runtime import (
    ItSyncRuntimeError,
    build_it_record_envelope_v1,
    run_it_sync_from_process_result_v1,
)

pytestmark = [pytest.mark.contract]


def _process_result() -> ItProcessResultV1:
    return ItProcessResultV1(
        filename="customers.json",
        sha256="a" * 64,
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
        warnings=[],
    )


def _result_without_emitted_at() -> ItProcessResultV1:
    result = _process_result()
    return ItProcessResultV1(
        filename=result.filename,
        sha256=result.sha256,
        size_bytes=result.size_bytes,
        backend=result.backend,
        stream=result.stream,
        records=[ItRecordV1(data={"customer_id": "001"})],
        states=[],
        logs=[],
        warnings=[],
    )


def test_full_refresh_sync_includes_all_records() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=2,
    )

    records = [record for batch in result["batches"] for record in batch["records"]]

    assert len(records) == 3
    assert result["request"]["sync_mode"] == "full_refresh"


def test_full_refresh_creates_snapshot_operation_envelopes() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
    )

    operations = [
        record.get("operation") for batch in result["batches"] for record in batch["records"]
    ]

    assert operations == ["snapshot", "snapshot", "snapshot"]


def test_incremental_sync_with_previous_cursor_filters_exclusively() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="incremental",
        previous_cursor="2026-06-01T00:00:00Z",
        cursor_field="updated_at",
    )

    records = [record for batch in result["batches"] for record in batch["records"]]

    assert [record["data"]["customer_id"] for record in records] == ["002", "003"]


def test_incremental_sync_creates_update_operation_envelopes() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="incremental",
        previous_cursor="2026-06-01T00:00:00Z",
        cursor_field="updated_at",
    )

    operations = [
        record.get("operation") for batch in result["batches"] for record in batch["records"]
    ]

    assert operations == ["update", "update"]


def test_cursor_field_in_record_data_is_used_when_supplied() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
    )
    first_record = result["batches"][0]["records"][0]

    assert first_record.get("cursor_values") == {"updated_at": "2026-06-01T00:00:00Z"}


def test_emitted_at_is_used_as_cursor_when_cursor_field_is_absent() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
    )
    first_record = result["batches"][0]["records"][0]

    assert first_record.get("cursor_values") == {"emitted_at": "2026-06-01T00:00:00Z"}


def test_missing_cursor_in_incremental_mode_with_previous_cursor_raises() -> None:
    with pytest.raises(ItSyncRuntimeError, match="comparable cursor"):
        run_it_sync_from_process_result_v1(
            result=_result_without_emitted_at(),
            request_id="request_it_sync_demo",
            connector_ref="connector_ref_http_json_demo",
            sync_mode="incremental",
            previous_cursor="2026-06-01T00:00:00Z",
        )


def test_primary_key_fields_produce_deterministic_record_id() -> None:
    record = _process_result().records[0]

    first = build_it_record_envelope_v1(
        record=record,
        stream_id="customers",
        record_index=0,
        primary_key_fields=("customer_id",),
    )
    second = build_it_record_envelope_v1(
        record=record,
        stream_id="customers",
        record_index=99,
        primary_key_fields=("customer_id",),
    )

    assert first["record_id"] == second["record_id"]
    assert first.get("primary_key_values") == {"customer_id": "001"}


def test_no_primary_key_falls_back_to_record_index_and_data_hash() -> None:
    record = _process_result().records[0]

    first = build_it_record_envelope_v1(record=record, stream_id="customers", record_index=0)
    second = build_it_record_envelope_v1(record=record, stream_id="customers", record_index=1)

    assert first["record_id"] != second["record_id"]
    assert first.get("record_hash") == second.get("record_hash")


def test_record_hash_is_deterministic() -> None:
    record = _process_result().records[0]

    first = build_it_record_envelope_v1(record=record, stream_id="customers", record_index=0)
    second = build_it_record_envelope_v1(record=record, stream_id="customers", record_index=0)

    assert first.get("record_hash") == second.get("record_hash")


def test_batch_size_splits_records_deterministically() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        batch_size=2,
    )

    assert [len(batch["records"]) for batch in result["batches"]] == [2, 1]
    assert [batch["batch_id"] for batch in result["batches"]] == [
        batch["batch_id"]
        for batch in run_it_sync_from_process_result_v1(
            result=_process_result(),
            request_id="request_it_sync_demo",
            connector_ref="connector_ref_http_json_demo",
            sync_mode="full_refresh",
            cursor_field="updated_at",
            batch_size=2,
        )["batches"]
    ]


def test_final_batch_has_checkpoint() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        batch_size=2,
    )

    assert "checkpoint" not in result["batches"][0]
    assert result["batches"][-1].get("checkpoint") == result.get("final_checkpoint")


def test_no_included_records_returns_checkpoint_only_final_batch() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="incremental",
        previous_cursor="2026-06-04T00:00:00Z",
        cursor_field="updated_at",
        batch_size=2,
    )

    assert len(result["batches"]) == 1
    assert result["batches"][0]["records"] == []
    assert result["batches"][0].get("batch_kind") == "checkpoint_only"
    assert result["batches"][0]["is_final"] is True


def test_incremental_empty_batch_preserves_previous_cursor_checkpoint() -> None:
    previous_cursor = "2026-06-04T00:00:00Z"

    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="incremental",
        previous_cursor=previous_cursor,
        cursor_field="updated_at",
        batch_size=2,
    )
    final_checkpoint = result.get("final_checkpoint")

    assert final_checkpoint is not None
    assert len(result["batches"]) == 1
    assert result["batches"][0].get("batch_kind") == "checkpoint_only"
    assert final_checkpoint["checkpoint_kind"] == "cursor"
    assert final_checkpoint["state"] == {"cursor": previous_cursor}
    assert result["batches"][0].get("checkpoint") == final_checkpoint


def test_incremental_with_new_records_advances_beyond_previous_cursor() -> None:
    previous_cursor = "2026-06-01T00:00:00Z"

    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="incremental",
        previous_cursor=previous_cursor,
        cursor_field="updated_at",
    )
    final_checkpoint = result.get("final_checkpoint")

    assert final_checkpoint is not None
    assert final_checkpoint["state"] == {"cursor": "2026-06-03T00:00:00Z"}
    assert final_checkpoint["state"] != {"cursor": previous_cursor}


def test_checkpoint_state_includes_final_cursor() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
    )

    final_checkpoint = result.get("final_checkpoint")
    assert final_checkpoint is not None
    assert final_checkpoint["checkpoint_kind"] == "cursor"
    assert final_checkpoint["state"] == {"cursor": "2026-06-03T00:00:00Z"}


def test_final_checkpoint_equals_final_batch_checkpoint() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        batch_size=2,
    )

    assert result.get("final_checkpoint") == result["batches"][-1].get("checkpoint")


def test_generated_objects_validate_with_it2_validators() -> None:
    result = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        batch_size=2,
    )

    validate_it_read_request_v1(result["request"])
    final_checkpoint = result.get("final_checkpoint")
    assert final_checkpoint is not None
    validate_it_state_checkpoint_v1(final_checkpoint)
    for batch in result["batches"]:
        validate_it_read_batch_v1(batch)
        for record in batch["records"]:
            validate_it_record_envelope_v1(record)
    validate_it_read_result_v1(result)


def test_canonical_output_is_deterministic_across_repeated_runs() -> None:
    first = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        batch_size=2,
    )
    second = run_it_sync_from_process_result_v1(
        result=_process_result(),
        request_id="request_it_sync_demo",
        connector_ref="connector_ref_http_json_demo",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        batch_size=2,
    )

    assert canonical_it_read_result_json_v1(first) == canonical_it_read_result_json_v1(second)


def test_sync_runtime_source_contains_no_partition_markers() -> None:
    source = Path("packages/it-stream/src/it_stream/sync_runtime.py").read_text(encoding="utf-8")

    assert "PartitionResult" not in source
    assert "PartitionStrategy" not in source
    assert "ZephyrElement" not in source
    assert "partition_input_document" not in source


def test_sync_runtime_source_contains_no_embed_model_or_destination_runtime_markers() -> None:
    source = Path("packages/it-stream/src/it_stream/sync_runtime.py").read_text(encoding="utf-8")

    forbidden_markers = (
        "embedding",
        "embedder",
        "vector_db",
        "ocr",
        "vlm",
        "model_provider",
        "write_to_destination",
        "destination_client",
        "dump_it_artifacts",
    )

    assert not any(marker in source.lower() for marker in forbidden_markers)
