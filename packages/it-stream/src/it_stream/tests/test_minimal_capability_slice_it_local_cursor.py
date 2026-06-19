from __future__ import annotations

import hashlib
import json
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import NoReturn, cast

import pytest

from it_stream import service
from it_stream.service import ItProcessResultV1, process_file
from it_stream.structured_read_contracts import (
    ItReadBatchV1,
    ItReadResultV1,
    ItStateCheckpointV1,
    canonical_it_read_result_json_v1,
    validate_it_read_batch_v1,
    validate_it_read_request_v1,
    validate_it_read_result_v1,
    validate_it_record_envelope_v1,
    validate_it_state_checkpoint_v1,
)
from it_stream.sync_runtime import run_it_sync_from_process_result_v1

_FORBIDDEN_IMPORTS = {
    "zephyr_vlm",
    "zephyr_ingest",
    "uns_stream",
    "zephyr_api",
    "it_stream.vector_handoff",
}
_NEGATIVE_OUTPUT_NAMES = {
    "public_sync_api.json",
    "product_status_dashboard.json",
    "vector_handoff.json",
    "vector_runtime_output.json",
    "api_response.json",
    "benchmark_score.json",
    "delivery_receipt.json",
    "provider_model_output.json",
    "ocr_output.json",
    "vlm_output.json",
}
_FORBIDDEN_CLAIM_MARKERS = (
    "distributed_sync",
    "exactly_once",
    "global_idempotency",
    "hosted_connector",
    "hosted_catalog",
    "public_sync_api",
    "vector_runtime",
    "vector_handoff",
    "api_response",
    "provider_model",
    "ocr_output",
    "vlm_output",
)


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _write_fixture(path: Path, payload: Mapping[str, object]) -> tuple[str, int]:
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    path.write_text(text, encoding="utf-8", newline="\n")
    raw = path.read_bytes()
    return _sha256_bytes(raw), len(raw)


def _process_fixture(path: Path, payload: Mapping[str, object]) -> ItProcessResultV1:
    sha256, size_bytes = _write_fixture(path, payload)
    return process_file(filename=str(path), sha256=sha256, size_bytes=size_bytes)


def _customer_payload(records: list[dict[str, object]]) -> dict[str, object]:
    return {"stream": "customers", "records": records}


def _record(customer_id: str, updated_at: str, name: str) -> dict[str, object]:
    return {
        "data": {"customer_id": customer_id, "updated_at": updated_at, "name": name},
        "emitted_at": updated_at,
    }


def _records(result: ItReadResultV1) -> list[dict[str, object]]:
    return [
        dict(cast("Mapping[str, object]", record))
        for batch in result["batches"]
        for record in batch["records"]
    ]


def _record_data(record: Mapping[str, object]) -> Mapping[str, object]:
    data = record.get("data")
    assert isinstance(data, Mapping)
    return cast("Mapping[str, object]", data)


def _final_checkpoint(result: ItReadResultV1) -> ItStateCheckpointV1:
    checkpoint = result.get("final_checkpoint")
    assert checkpoint is not None
    return checkpoint


def _batch_kind(batch: ItReadBatchV1) -> str:
    batch_kind = batch.get("batch_kind")
    assert isinstance(batch_kind, str)
    return batch_kind


def _assert_valid_read_result(result: ItReadResultV1) -> None:
    validate_it_read_request_v1(result["request"])
    final_checkpoint = result.get("final_checkpoint")
    assert final_checkpoint is not None
    validate_it_state_checkpoint_v1(final_checkpoint)
    for batch in result["batches"]:
        validate_it_read_batch_v1(batch)
        for record in batch["records"]:
            validate_it_record_envelope_v1(record)
    validate_it_read_result_v1(result)


def _assert_no_negative_outputs(path: Path) -> None:
    produced_names = {item.name for item in path.rglob("*") if item.is_file()}
    assert produced_names.isdisjoint(_NEGATIVE_OUTPUT_NAMES)


def _assert_no_forbidden_claims(value: object) -> None:
    if isinstance(value, Mapping):
        for key, item in cast("Mapping[object, object]", value).items():
            lowered_key = str(key).lower()
            assert not any(marker in lowered_key for marker in _FORBIDDEN_CLAIM_MARKERS)
            _assert_no_forbidden_claims(item)
    elif isinstance(value, list):
        for item in cast("list[object]", value):
            _assert_no_forbidden_claims(item)
    elif isinstance(value, str):
        lowered_value = value.lower()
        assert not any(marker in lowered_value for marker in _FORBIDDEN_CLAIM_MARKERS)


def _fail_fetch(*_args: object, **_kwargs: object) -> NoReturn:
    raise AssertionError("remote source fetch path must not run for local cursor capability")


def test_local_fixture_full_refresh_proves_deterministic_cursor_capability(
    tmp_path: Path,
) -> None:
    payload = _customer_payload(
        [
            _record("001", "2026-06-01T00:00:00Z", "Ada"),
            _record("002", "2026-06-02T00:00:00Z", "Bob"),
        ]
    )
    process_result = _process_fixture(tmp_path / "customers.json", payload)

    first = run_it_sync_from_process_result_v1(
        result=process_result,
        request_id="request_it_local_cursor_slice",
        connector_ref="connector_local_json_fixture",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=1,
    )
    second = run_it_sync_from_process_result_v1(
        result=_process_fixture(tmp_path / "customers_repeat.json", payload),
        request_id="request_it_local_cursor_slice",
        connector_ref="connector_local_json_fixture",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=1,
    )

    _assert_valid_read_result(first)
    _assert_valid_read_result(second)
    records = _records(first)
    repeated_records = _records(second)
    final_checkpoint = _final_checkpoint(first)

    assert len(records) == 2
    assert [_record_data(record)["customer_id"] for record in records] == ["001", "002"]
    assert first["request"]["sync_mode"] == "full_refresh"
    assert final_checkpoint["checkpoint_kind"] == "cursor"
    assert final_checkpoint["state"] == {"cursor": "2026-06-02T00:00:00Z"}
    assert first["batches"][-1].get("checkpoint") == final_checkpoint
    assert canonical_it_read_result_json_v1(first) == canonical_it_read_result_json_v1(second)
    assert [record["record_id"] for record in records] == [
        record["record_id"] for record in repeated_records
    ]
    assert [_batch_kind(batch) for batch in first["batches"]] == ["records", "records"]
    _assert_no_negative_outputs(tmp_path)
    _assert_no_forbidden_claims(first)


def test_incremental_run_filters_exclusively_beyond_previous_cursor(tmp_path: Path) -> None:
    payload = _customer_payload(
        [
            _record("001", "2026-06-01T00:00:00Z", "Ada"),
            _record("002", "2026-06-02T00:00:00Z", "Bob"),
            _record("003", "2026-06-03T00:00:00Z", "Cy"),
        ]
    )
    process_result = _process_fixture(tmp_path / "customers_incremental.json", payload)

    result = run_it_sync_from_process_result_v1(
        result=process_result,
        request_id="request_it_local_cursor_slice_incremental",
        connector_ref="connector_local_json_fixture",
        sync_mode="incremental",
        previous_cursor="2026-06-02T00:00:00Z",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        checkpoint_ref="checkpoint_local_cursor_parent",
        batch_size=2,
    )

    _assert_valid_read_result(result)
    records = _records(result)
    final_checkpoint = _final_checkpoint(result)

    assert [_record_data(record)["customer_id"] for record in records] == ["003"]
    assert [record.get("operation") for record in records] == ["update"]
    assert final_checkpoint["state"] == {"cursor": "2026-06-03T00:00:00Z"}
    assert final_checkpoint.get("parent_checkpoint_ref") == "checkpoint_local_cursor_parent"
    assert result["batches"][-1].get("checkpoint") == final_checkpoint
    _assert_no_forbidden_claims(result)
    _assert_no_negative_outputs(tmp_path)


def test_empty_incremental_preserves_previous_cursor_as_checkpoint_only_result(
    tmp_path: Path,
) -> None:
    previous_cursor = "2026-06-04T00:00:00Z"
    payload = _customer_payload(
        [
            _record("001", "2026-06-01T00:00:00Z", "Ada"),
            _record("002", "2026-06-02T00:00:00Z", "Bob"),
            _record("003", "2026-06-03T00:00:00Z", "Cy"),
        ]
    )
    process_result = _process_fixture(tmp_path / "customers_empty_incremental.json", payload)

    result = run_it_sync_from_process_result_v1(
        result=process_result,
        request_id="request_it_local_cursor_slice_empty_incremental",
        connector_ref="connector_local_json_fixture",
        sync_mode="incremental",
        previous_cursor=previous_cursor,
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
        batch_size=2,
    )

    _assert_valid_read_result(result)
    final_checkpoint = _final_checkpoint(result)

    assert _records(result) == []
    assert len(result["batches"]) == 1
    assert _batch_kind(result["batches"][0]) == "checkpoint_only"
    assert result["batches"][0]["is_final"] is True
    assert result["batches"][0].get("checkpoint") == final_checkpoint
    assert final_checkpoint["checkpoint_kind"] == "cursor"
    assert final_checkpoint["state"] == {"cursor": previous_cursor}
    assert final_checkpoint["record_count"] == 0
    _assert_no_forbidden_claims(result)
    _assert_no_negative_outputs(tmp_path)


def test_local_cursor_slice_uses_legacy_local_json_not_remote_fetch_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fail_fetch: Callable[..., NoReturn] = _fail_fetch
    for name in (
        "fetch_http_json_cursor_source",
        "fetch_kafka_partition_source",
        "fetch_mongodb_incremental_source",
        "fetch_clickhouse_incremental_source",
        "fetch_postgresql_incremental_source",
    ):
        monkeypatch.setattr(service, name, fail_fetch)
    payload = _customer_payload([_record("001", "2026-06-01T00:00:00Z", "Ada")])
    before_modules = set(sys.modules)

    process_result = _process_fixture(tmp_path / "customers_local_only.json", payload)
    result = run_it_sync_from_process_result_v1(
        result=process_result,
        request_id="request_it_local_cursor_slice_local_only",
        connector_ref="connector_local_json_fixture",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
    )
    new_modules = set(sys.modules) - before_modules

    assert process_result.backend == "airbyte-message-json"
    assert process_result.stream == "customers"
    assert result["request"]["connector_ref"] == "connector_local_json_fixture"
    assert not (_FORBIDDEN_IMPORTS & new_modules)
    assert "source_kind" not in payload
    assert "source" not in payload
    _assert_no_forbidden_claims(result)


def test_local_cursor_slice_has_no_negative_output_side_effects(tmp_path: Path) -> None:
    payload = _customer_payload([_record("001", "2026-06-01T00:00:00Z", "Ada")])
    process_result = _process_fixture(tmp_path / "customers_outputs.json", payload)

    result = run_it_sync_from_process_result_v1(
        result=process_result,
        request_id="request_it_local_cursor_slice_outputs",
        connector_ref="connector_local_json_fixture",
        sync_mode="full_refresh",
        cursor_field="updated_at",
        primary_key_fields=("customer_id",),
    )

    assert {path.name for path in tmp_path.iterdir()} == {"customers_outputs.json"}
    assert _records(result)
    _assert_no_negative_outputs(tmp_path)
