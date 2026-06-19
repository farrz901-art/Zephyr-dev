from __future__ import annotations

import hashlib
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import cast

from zephyr_core import DocumentRef, PartitionStrategy, RunContext
from zephyr_core.contracts.v1.enums import RunOutcome
from zephyr_ingest.destinations.filesystem import FilesystemDestination
from zephyr_ingest.flow_processor import build_processor_for_flow_kind
from zephyr_ingest.runner import DocProcessResult, RetryConfig, RunnerConfig, process_task
from zephyr_ingest.task_v1 import (
    TaskDocumentInputV1,
    TaskExecutionV1,
    TaskIdentityV1,
    TaskInputsV1,
    TaskV1,
)
from zephyr_ingest.usage_record import USAGE_RECORD_FILENAME

JsonObject = dict[str, object]

_PIPELINE_VERSION = "p-ingest-local-delivery-slice"
_TIMESTAMP_UTC = "2026-06-19T00:00:00Z"
_NEGATIVE_OUTPUT_NAMES = {
    "public_job_status.json",
    "public_sync_api.json",
    "product_status_dashboard.json",
    "fanout_receipt.json",
    "transaction_log.json",
    "compensation_plan.json",
    "exactly_once_claim.json",
    "vector_runtime_output.json",
    "provider_model_output.json",
    "ocr_output.json",
    "vlm_output.json",
    "api_response.json",
    "benchmark_score.json",
}


@dataclass(frozen=True, slots=True)
class LocalDeliveryRun:
    sha256: str
    out_root: Path
    out_dir: Path
    result: DocProcessResult


def _write_local_it_fixture(path: Path) -> tuple[str, int]:
    payload: JsonObject = {
        "stream": "customers",
        "records": [
            {
                "data": {
                    "customer_id": "001",
                    "updated_at": "2026-06-01T00:00:00Z",
                    "name": "Ada",
                },
                "emitted_at": "2026-06-01T00:00:00Z",
            },
            {
                "data": {
                    "customer_id": "002",
                    "updated_at": "2026-06-02T00:00:00Z",
                    "name": "Bob",
                },
                "emitted_at": "2026-06-02T00:00:00Z",
            },
        ],
    }
    content = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return hashlib.sha256(content.encode("utf-8")).hexdigest(), len(content.encode("utf-8"))


def _build_it_task(*, fixture_path: Path, sha256: str, size_bytes: int) -> TaskV1:
    doc = DocumentRef(
        uri=str(fixture_path),
        source="local_file",
        discovered_at_utc=_TIMESTAMP_UTC,
        filename=fixture_path.name,
        extension=fixture_path.suffix.lower(),
        size_bytes=size_bytes,
    )
    return TaskV1(
        task_id=f"task-{sha256}",
        kind="it",
        inputs=TaskInputsV1(document=TaskDocumentInputV1.from_document_ref(doc)),
        execution=TaskExecutionV1(strategy=PartitionStrategy.AUTO, unique_element_ids=True),
        identity=TaskIdentityV1(pipeline_version=_PIPELINE_VERSION, sha256=sha256),
    )


def _run_local_it_delivery(*, tmp_path: Path, out_name: str, run_id: str) -> LocalDeliveryRun:
    fixture_path = tmp_path / f"{out_name}_input" / "customers.json"
    sha256, size_bytes = _write_local_it_fixture(fixture_path)
    out_root = tmp_path / out_name
    destination = FilesystemDestination()
    cfg = RunnerConfig(
        out_root=out_root,
        strategy=PartitionStrategy.AUTO,
        retry=RetryConfig(enabled=False, max_attempts=1),
        destination=destination,
        skip_existing=False,
        force=True,
    )
    ctx = RunContext.new(
        pipeline_version=_PIPELINE_VERSION,
        run_id=run_id,
        timestamp_utc=_TIMESTAMP_UTC,
    )
    result = process_task(
        task=_build_it_task(fixture_path=fixture_path, sha256=sha256, size_bytes=size_bytes),
        cfg=cfg,
        ctx=ctx,
        processor=build_processor_for_flow_kind(flow_kind="it"),
        destination=destination,
        out_root=out_root,
        hash_ms=0,
        execution_mode="batch",
    )
    return LocalDeliveryRun(
        sha256=sha256,
        out_root=out_root,
        out_dir=out_root.resolve() / sha256,
        result=result,
    )


def _read_json_object(path: Path) -> JsonObject:
    raw: object = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    return cast(JsonObject, raw)


def _read_jsonl_objects(path: Path) -> tuple[JsonObject, ...]:
    text = path.read_text(encoding="utf-8")
    if not text:
        return ()
    rows: list[JsonObject] = []
    for line in text.splitlines():
        raw: object = json.loads(line)
        assert isinstance(raw, dict)
        rows.append(cast(JsonObject, raw))
    return tuple(rows)


def _as_object(value: object) -> JsonObject:
    assert isinstance(value, dict)
    return cast(JsonObject, value)


def _assert_negative_outputs_absent(root: Path) -> None:
    produced_file_names = {path.name for path in root.rglob("*") if path.is_file()}
    assert not (_NEGATIVE_OUTPUT_NAMES & produced_file_names)


def test_local_it_fixture_delivers_through_filesystem_destination(tmp_path: Path) -> None:
    run = _run_local_it_delivery(
        tmp_path=tmp_path,
        out_name="out_success",
        run_id="run_ingest_local_delivery_slice_success",
    )

    assert run.result.outcome is RunOutcome.SUCCESS
    assert run.result.delivery_retryable is None
    assert run.result.dlq_written is False
    assert run.result.skipped_existing is False

    receipt = run.result.delivery_receipt
    assert receipt is not None
    assert receipt.ok is True
    assert receipt.destination == "filesystem"
    assert receipt.shared_summary == {
        "delivery_outcome": "delivered",
        "failure_retryability": "not_failed",
        "failure_kind": "not_failed",
        "error_code": "not_failed",
        "attempt_count": 1,
        "payload_count": 1,
    }

    receipt_path = run.out_dir / "delivery_receipt.json"
    assert receipt_path.exists()
    receipt_json = _read_json_object(receipt_path)
    assert receipt_json["ok"] is True
    assert receipt_json["destination"] == "filesystem"
    summary = _as_object(receipt_json["summary"])
    assert summary["delivery_outcome"] == "delivered"
    assert summary["payload_count"] == 1
    details = _as_object(receipt_json["details"])
    assert details["out_dir"] == str(run.out_dir)

    run_meta = _read_json_object(run.out_dir / "run_meta.json")
    assert run_meta["outcome"] == "success"
    assert _as_object(run_meta["engine"]) == {
        "name": "it-stream",
        "backend": "airbyte-message-json",
        "version": "0",
        "strategy": "structured",
    }

    usage = _read_json_object(run.out_dir / USAGE_RECORD_FILENAME)
    assert usage["record_kind"] == "raw_technical_usage_fact_v1"
    assert _as_object(usage["result"])["status"] == "succeeded"
    source = _as_object(usage["source"])
    assert source["task_document_source"] == "local_file"
    assert source["source_contract_id"] is None
    assert source["source_contract_status"] == "flow_family_only"

    records = _read_jsonl_objects(run.out_dir / "records.jsonl")
    assert [record["record_index"] for record in records] == [0, 1]
    assert [record["stream"] for record in records] == ["customers", "customers"]
    assert [_as_object(record["data"])["customer_id"] for record in records] == ["001", "002"]
    assert (run.out_dir / "logs.jsonl").exists()
    checkpoint = _read_json_object(run.out_dir / "checkpoint.json")
    assert checkpoint["flow_kind"] == "it"
    assert checkpoint["stream"] == "customers"

    assert not (run.out_dir / "elements.json").exists()
    assert not (run.out_dir / "normalized.txt").exists()
    assert not (run.out_dir / "package_manifest.json").exists()
    assert not (run.out_root / "_dlq").exists()
    _assert_negative_outputs_absent(run.out_root)


def test_repeated_local_delivery_keeps_stable_operator_artifact_fields(tmp_path: Path) -> None:
    first = _run_local_it_delivery(
        tmp_path=tmp_path,
        out_name="out_first",
        run_id="run_ingest_local_delivery_slice_first",
    )
    second = _run_local_it_delivery(
        tmp_path=tmp_path,
        out_name="out_second",
        run_id="run_ingest_local_delivery_slice_second",
    )

    assert first.sha256 == second.sha256
    assert first.result.outcome is second.result.outcome is RunOutcome.SUCCESS

    first_receipt = first.result.delivery_receipt
    second_receipt = second.result.delivery_receipt
    assert first_receipt is not None
    assert second_receipt is not None
    assert first_receipt.destination == second_receipt.destination == "filesystem"
    assert first_receipt.shared_summary == second_receipt.shared_summary

    first_records = _read_jsonl_objects(first.out_dir / "records.jsonl")
    second_records = _read_jsonl_objects(second.out_dir / "records.jsonl")
    assert first_records == second_records
    assert len(first_records) == 2

    first_checkpoint = _read_json_object(first.out_dir / "checkpoint.json")
    second_checkpoint = _read_json_object(second.out_dir / "checkpoint.json")
    assert first_checkpoint["flow_kind"] == second_checkpoint["flow_kind"] == "it"
    assert first_checkpoint["stream"] == second_checkpoint["stream"] == "customers"
    assert _as_object(first_checkpoint["provenance"])["execution_mode"] == "batch"
    assert _as_object(second_checkpoint["provenance"])["execution_mode"] == "batch"

    first_run_meta = _read_json_object(first.out_dir / "run_meta.json")
    second_run_meta = _read_json_object(second.out_dir / "run_meta.json")
    assert _as_object(first_run_meta["document"])["sha256"] == first.sha256
    assert _as_object(second_run_meta["document"])["sha256"] == second.sha256
    assert _as_object(first_run_meta["metrics"])["elements_count"] == 2
    assert _as_object(second_run_meta["metrics"])["elements_count"] == 2
    _assert_negative_outputs_absent(first.out_root)
    _assert_negative_outputs_absent(second.out_root)


def test_ingest_local_delivery_slice_does_not_produce_forbidden_behavior(
    tmp_path: Path,
) -> None:
    modules_before = set(sys.modules)

    run = _run_local_it_delivery(
        tmp_path=tmp_path,
        out_name="out_forbidden_guard",
        run_id="run_ingest_local_delivery_slice_forbidden_guard",
    )

    modules_added = set(sys.modules) - modules_before
    forbidden_runtime_modules = {
        "zephyr_api",
        "zephyr_vlm",
        "uns_stream",
        "it_stream.vector_handoff",
        "zephyr_ingest.worker_runtime",
        "zephyr_ingest.queue_backend",
        "zephyr_ingest.replay_delivery",
        "zephyr_ingest.delivery_idempotency",
        "zephyr_ingest.destinations.fanout",
    }
    assert not (modules_added & forbidden_runtime_modules)
    assert run.result.delivery_receipt is not None
    assert run.result.delivery_receipt.ok is True
    assert not (run.out_root / "_dlq").exists()
    _assert_negative_outputs_absent(run.out_root)
