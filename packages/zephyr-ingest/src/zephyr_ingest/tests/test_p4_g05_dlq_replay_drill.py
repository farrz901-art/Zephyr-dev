from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core import DocumentRef, ErrorCode, RunContext
from zephyr_core.contracts.v1.enums import PartitionStrategy
from zephyr_core.contracts.v1.models import (
    DocumentMetadata,
    EngineInfo,
    PartitionResult,
    ZephyrElement,
)
from zephyr_core.contracts.v1.run_meta import (
    ErrorInfoV1,
    MetricsV1,
    RunMetaV1,
    RunProvenanceV1,
)
from zephyr_core.contracts.v2.delivery_payload import DeliveryPayloadV1
from zephyr_core.versioning import RUN_META_SCHEMA_VERSION
from zephyr_ingest._internal.delivery_dlq import write_delivery_dlq
from zephyr_ingest._internal.p4_g05_dlq_replay_drill import (
    P4G05DlqReplayDrillValidationError,
    validate_p4_g05_dlq_entry_v1,
    write_p4_g05_dlq_replay_drill_v1,
)
from zephyr_ingest.destinations.base import DeliveryReceipt
from zephyr_ingest.runner import RunnerConfig, run_documents


class CapturingReplaySink:
    def __init__(self) -> None:
        self.payloads: list[DeliveryPayloadV1] = []
        self.idempotency_keys: list[str] = []

    @property
    def name(self) -> str:
        return "p4-g05-capture"

    def send(self, *, payload: DeliveryPayloadV1, idempotency_key: str) -> DeliveryReceipt:
        self.payloads.append(payload)
        self.idempotency_keys.append(idempotency_key)
        return DeliveryReceipt(
            destination=self.name,
            ok=True,
            details={"attempts": 1, "retryable": False},
        )


def _read_json(path: Path) -> dict[str, Any]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return cast("dict[str, Any]", payload)


def _write_replay_material(
    *,
    out_root: Path,
    sha256: str,
    text: str,
    meta: RunMetaV1,
) -> None:
    out_dir = out_root / sha256
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "run_meta.json").write_text(
        json.dumps(meta.to_dict(), ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    (out_dir / "normalized.txt").write_text(text, encoding="utf-8")
    (out_dir / "elements.json").write_text(
        json.dumps([{"element_id": f"{sha256}-e1", "text": text}], ensure_ascii=False),
        encoding="utf-8",
    )


def _run_meta(*, run_id: str, sha256: str, task_id: str) -> RunMetaV1:
    return RunMetaV1(
        run_id=run_id,
        pipeline_version="p4-g05",
        timestamp_utc="2026-07-10T00:00:00Z",
        schema_version=RUN_META_SCHEMA_VERSION,
        document=DocumentMetadata(
            filename=f"{sha256}.txt",
            mime_type="text/plain",
            sha256=sha256,
            size_bytes=12,
            created_at_utc="2026-07-10T00:00:00Z",
        ),
        metrics=MetricsV1(duration_ms=10, attempts=1),
        error=ErrorInfoV1(
            code=str(ErrorCode.DELIVERY_FAILED),
            message="delivery failed",
            details={"retryable": True},
        ),
        provenance=RunProvenanceV1(
            run_origin="intake",
            delivery_origin="primary",
            execution_mode="batch",
            task_id=task_id,
            task_identity_key=f"{task_id}:identity",
        ),
    )


def _write_failed_dlq(
    *,
    out_root: Path,
    sha256: str,
    run_id: str,
    task_id: str,
    retryable: bool,
) -> Path:
    meta = _run_meta(run_id=run_id, sha256=sha256, task_id=task_id)
    _write_replay_material(
        out_root=out_root,
        sha256=sha256,
        text=f"body for {sha256}",
        meta=meta,
    )
    failure_kind = "server_error" if retryable else "client_error"
    error_code = str(ErrorCode.DELIVERY_HTTP_FAILED)
    receipt = DeliveryReceipt(
        destination="webhook",
        ok=False,
        details={
            "retryable": retryable,
            "failure_kind": failure_kind,
            "error_code": error_code,
            "attempts": 1,
            "status_code": 503 if retryable else 400,
        },
    )
    return write_delivery_dlq(
        out_root=out_root,
        sha256=sha256,
        meta=meta,
        receipt=receipt,
    )


def _doc(tmp_path: Path) -> DocumentRef:
    path = tmp_path / "runner_exception.txt"
    path.write_text("runner exception fixture\n", encoding="utf-8")
    return DocumentRef(
        uri=str(path),
        source="local_file",
        discovered_at_utc="2026-07-10T00:00:00Z",
        filename=path.name,
        extension=".txt",
        size_bytes=path.stat().st_size,
    )


def _ok_partition(**kwargs: Any) -> PartitionResult:
    sha256 = kwargs.get("sha256")
    assert isinstance(sha256, str)
    size_bytes = kwargs.get("size_bytes")
    assert isinstance(size_bytes, int)
    return PartitionResult(
        document=DocumentMetadata(
            filename="runner_exception.txt",
            mime_type="text/plain",
            sha256=sha256,
            size_bytes=size_bytes,
            created_at_utc="2026-07-10T00:00:00Z",
        ),
        engine=EngineInfo(
            name="unstructured",
            backend="local",
            version="0.0.0",
            strategy=PartitionStrategy.AUTO,
        ),
        elements=[ZephyrElement(element_id="e1", type="NarrativeText", text="Hello", metadata={})],
        normalized_text="Hello",
        warnings=[],
    )


class RaisingDestination:
    @property
    def name(self) -> str:
        return "webhook"

    def __call__(
        self,
        *,
        out_root: Path,
        sha256: str,
        meta: RunMetaV1,
        result: PartitionResult | None = None,
    ) -> DeliveryReceipt:
        del out_root, sha256, meta, result
        raise RuntimeError("delivery exploded before retryability classification")


def test_p4_g05_retryable_and_non_retryable_dlq_entries_replay_with_provenance(
    tmp_path: Path,
) -> None:
    out_root = tmp_path / "out"
    retryable_path = _write_failed_dlq(
        out_root=out_root,
        sha256="sha-retryable",
        run_id="run-retryable",
        task_id="task-retryable",
        retryable=True,
    )
    non_retryable_path = _write_failed_dlq(
        out_root=out_root,
        sha256="sha-non-retryable",
        run_id="run-non-retryable",
        task_id="task-non-retryable",
        retryable=False,
    )

    sink = CapturingReplaySink()
    result = write_p4_g05_dlq_replay_drill_v1(out_root=out_root, sink=sink)

    assert result.replay_stats.total == 2
    assert result.replay_stats.succeeded == 2
    assert result.replay_stats.failed == 0
    assert result.replay_stats.moved_to_done == 2
    assert len(sink.payloads) == 2
    retryability_values = cast("list[str]", result.evidence["retryability_values"])
    assert set(retryability_values) == {"retryable", "non_retryable"}
    assert result.evidence["replay_path"] == "zephyr_ingest.replay_delivery.replay_delivery_dlq"
    assert result.evidence["backend_native_replay_bypass"] is False
    evidence_entries = cast("list[dict[str, Any]]", result.evidence["dlq_entries"])
    evidence_by_task = {entry["task_id"]: entry for entry in evidence_entries}

    captured_by_task = {
        payload["run_meta"]["provenance"]["task_id"]: payload for payload in sink.payloads
    }
    retryable_payload = captured_by_task["task-retryable"]
    assert retryable_payload["run_meta"]["provenance"]["delivery_origin"] == "replay"
    assert retryable_payload["run_meta"]["provenance"]["task_identity_key"] == (
        "task-retryable:identity"
    )
    assert set(retryable_payload["artifacts"]) >= {
        "out_dir",
        "run_meta_path",
        "elements_path",
        "normalized_path",
    }
    retryable_entry = evidence_by_task["task-retryable"]
    artifact_refs = cast("list[dict[str, str]]", retryable_entry["artifact_refs"])
    evidence_artifact_paths = {ref["artifact_key"]: ref["relative_path"] for ref in artifact_refs}
    replay_artifact_paths = {
        artifact_key: Path(path_value).resolve().relative_to(out_root.resolve()).as_posix()
        for artifact_key, path_value in retryable_payload["artifacts"].items()
        if isinstance(path_value, str)
    }
    assert evidence_artifact_paths == replay_artifact_paths
    for ref in artifact_refs:
        assert ref["path_kind"] in {"directory", "file"}
        assert (out_root / ref["relative_path"]).exists()

    done_dir = out_root / "_dlq" / "delivery_done"
    assert (done_dir / retryable_path.name).exists()
    assert (done_dir / non_retryable_path.name).exists()
    assert _read_json(done_dir / retryable_path.name)["destination_receipt"]["ok"] is False
    assert _read_json(done_dir / non_retryable_path.name)["destination_receipt"]["ok"] is False

    evidence = _read_json(result.evidence_path)
    assert evidence["false_success_policy"] == {
        "original_receipt_rewritten": False,
        "replay_success_is_recovery_event_only": True,
    }
    assert "exactly_once" in evidence["not_claimed"]
    assert "backend_native_replay" in evidence["not_claimed"]


def test_p4_g05_dlq_entry_validation_rejects_tampered_sha256(tmp_path: Path) -> None:
    out_root = tmp_path / "out"
    dlq_path = _write_failed_dlq(
        out_root=out_root,
        sha256="sha-original",
        run_id="run-original",
        task_id="task-original",
        retryable=True,
    )
    payload = _read_json(dlq_path)
    payload["sha256"] = "sha-tampered"
    dlq_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    with pytest.raises(P4G05DlqReplayDrillValidationError, match="sha256 must match"):
        validate_p4_g05_dlq_entry_v1(out_root=out_root, dlq_path=dlq_path)


def test_p4_g05_drill_rejects_tampered_successful_dlq_receipt_before_replay(
    tmp_path: Path,
) -> None:
    out_root = tmp_path / "out"
    dlq_path = _write_failed_dlq(
        out_root=out_root,
        sha256="sha-success-tamper",
        run_id="run-success-tamper",
        task_id="task-success-tamper",
        retryable=True,
    )
    payload = _read_json(dlq_path)
    payload["destination_receipt"]["ok"] = True
    dlq_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    sink = CapturingReplaySink()
    with pytest.raises(P4G05DlqReplayDrillValidationError, match="successful receipt"):
        write_p4_g05_dlq_replay_drill_v1(out_root=out_root, sink=sink)
    assert sink.payloads == []
    assert dlq_path.exists()
    assert not (out_root / "_dlq" / "delivery_done" / dlq_path.name).exists()


def test_p4_g05_drill_rejects_missing_retryability_classification(tmp_path: Path) -> None:
    out_root = tmp_path / "out"
    dlq_path = _write_failed_dlq(
        out_root=out_root,
        sha256="sha-unclassified",
        run_id="run-unclassified",
        task_id="task-unclassified",
        retryable=True,
    )
    payload = _read_json(dlq_path)
    del payload["destination_receipt"]["details"]["retryable"]
    dlq_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    with pytest.raises(P4G05DlqReplayDrillValidationError, match="retryable or non_retryable"):
        write_p4_g05_dlq_replay_drill_v1(out_root=out_root, sink=CapturingReplaySink())


def test_p4_g05_runner_exception_dlq_is_rejected_as_unclassified_boundary(
    tmp_path: Path,
) -> None:
    out_root = tmp_path / "out"
    destination = RaisingDestination()
    cfg = RunnerConfig(
        out_root=out_root,
        strategy=PartitionStrategy.AUTO,
        workers=1,
        destination=destination,
    )
    ctx = RunContext.new(
        pipeline_version="p4-g05",
        run_id="run-runner-exception",
        timestamp_utc="2026-07-10T00:00:00Z",
    )

    stats = run_documents(
        docs=[_doc(tmp_path)],
        cfg=cfg,
        ctx=ctx,
        partition_fn=_ok_partition,
        destination=destination,
    )

    assert stats.total == 1
    dlq_files = list((out_root / "_dlq" / "delivery").glob("*.json"))
    assert len(dlq_files) == 1
    dlq_entry = _read_json(dlq_files[0])
    assert "retryable" not in dlq_entry["destination_receipt"]["details"]

    sink = CapturingReplaySink()
    with pytest.raises(P4G05DlqReplayDrillValidationError, match="retryable or non_retryable"):
        write_p4_g05_dlq_replay_drill_v1(out_root=out_root, sink=sink)
    assert sink.payloads == []
    assert dlq_files[0].exists()


def test_p4_g05_drill_evidence_is_stable_across_repeated_local_runs(tmp_path: Path) -> None:
    evidence_payloads: list[dict[str, Any]] = []
    for run_index in range(2):
        out_root = tmp_path / f"out-{run_index}"
        _write_failed_dlq(
            out_root=out_root,
            sha256="sha-stable",
            run_id="run-stable",
            task_id="task-stable",
            retryable=True,
        )
        result = write_p4_g05_dlq_replay_drill_v1(out_root=out_root, sink=CapturingReplaySink())
        evidence_payloads.append(_read_json(result.evidence_path))

    assert evidence_payloads[0] == evidence_payloads[1]
