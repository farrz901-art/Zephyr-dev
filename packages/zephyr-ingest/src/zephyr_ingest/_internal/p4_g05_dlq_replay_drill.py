from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

from zephyr_ingest._internal.delivery_payload import build_artifacts_paths_for_run_meta_v1
from zephyr_ingest.destinations.base import DeliveryReceipt
from zephyr_ingest.replay_delivery import ReplaySink, ReplayStats, replay_delivery_dlq

P4_G05_DLQ_REPLAY_DRILL_FILENAME = "p4_g05_dlq_replay_drill.json"
P4_G05_RECORD_KIND = "p4_g05_dlq_replay_local_recovery_drill_v1"
P4_G05_REPLAY_PATH = "zephyr_ingest.replay_delivery.replay_delivery_dlq"

P4G05RetryabilityV1 = Literal["retryable", "non_retryable"]
P4G05ArtifactPathKindV1 = Literal["directory", "file"]

_NONCLAIMS: tuple[str, ...] = (
    "exactly_once",
    "global_idempotency",
    "transaction_semantics",
    "compensation_semantics",
    "backend_native_replay",
    "public_API",
    "production_scheduler",
    "distributed_queue",
    "worker_fleet",
    "production_readiness",
)


class P4G05DlqReplayDrillValidationError(ValueError):
    """Raised when a DLQ entry is unsafe for the P4-G05 local recovery drill."""


@dataclass(frozen=True, slots=True)
class P4G05ArtifactPathRefV1:
    artifact_key: str
    relative_path: str
    path_kind: P4G05ArtifactPathKindV1

    def to_dict(self) -> dict[str, object]:
        return {
            "artifact_key": self.artifact_key,
            "relative_path": self.relative_path,
            "path_kind": self.path_kind,
        }


@dataclass(frozen=True, slots=True)
class P4G05DlqEntryEvidenceV1:
    relative_path: str
    sha256: str
    run_id: str
    task_id: str
    source_ref: str
    artifact_refs: tuple[P4G05ArtifactPathRefV1, ...]
    destination: str
    failure_retryability: P4G05RetryabilityV1
    failure_kind: str
    error_code: str
    original_delivery_outcome: Literal["failed"]
    original_delivery_origin: Literal["primary"]

    def to_dict(self) -> dict[str, object]:
        return {
            "relative_path": self.relative_path,
            "sha256": self.sha256,
            "run_id": self.run_id,
            "task_id": self.task_id,
            "source_ref": self.source_ref,
            "artifact_refs": [artifact_ref.to_dict() for artifact_ref in self.artifact_refs],
            "destination": self.destination,
            "failure_retryability": self.failure_retryability,
            "failure_kind": self.failure_kind,
            "error_code": self.error_code,
            "original_delivery_outcome": self.original_delivery_outcome,
            "original_delivery_origin": self.original_delivery_origin,
        }


@dataclass(frozen=True, slots=True)
class P4G05DlqReplayDrillResultV1:
    evidence_path: Path
    entries: tuple[P4G05DlqEntryEvidenceV1, ...]
    replay_stats: ReplayStats
    evidence: Mapping[str, object]


def _read_json_object(path: Path) -> dict[str, object]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise P4G05DlqReplayDrillValidationError(
            f"DLQ entry is not valid JSON: {path.name}"
        ) from exc
    if not isinstance(payload, dict):
        raise P4G05DlqReplayDrillValidationError(f"DLQ entry must be a JSON object: {path.name}")
    return cast("dict[str, object]", payload)


def _mapping_field(
    payload: Mapping[str, object],
    field_name: str,
    *,
    context: str,
) -> Mapping[str, object]:
    value = payload.get(field_name)
    if not isinstance(value, Mapping):
        raise P4G05DlqReplayDrillValidationError(f"{context}.{field_name} must be a JSON object")
    return cast("Mapping[str, object]", value)


def _string_field(payload: Mapping[str, object], field_name: str, *, context: str) -> str:
    value = payload.get(field_name)
    if not isinstance(value, str) or value == "":
        raise P4G05DlqReplayDrillValidationError(
            f"{context}.{field_name} must be a non-empty string"
        )
    return value


def _relative_path(*, out_root: Path, path: Path) -> str:
    try:
        return path.resolve().relative_to(out_root.resolve()).as_posix()
    except ValueError:
        raise P4G05DlqReplayDrillValidationError(f"DLQ entry is outside out_root: {path}") from None


def _original_delivery_origin(*, run_meta: Mapping[str, object]) -> Literal["primary"]:
    provenance = _mapping_field(run_meta, "provenance", context="run_meta")
    delivery_origin = provenance.get("delivery_origin")
    if delivery_origin != "primary":
        raise P4G05DlqReplayDrillValidationError(
            "run_meta.provenance.delivery_origin must be primary before replay"
        )
    return "primary"


def _task_id(*, run_meta: Mapping[str, object]) -> str:
    provenance = _mapping_field(run_meta, "provenance", context="run_meta")
    task_id = provenance.get("task_id")
    if not isinstance(task_id, str) or task_id == "":
        raise P4G05DlqReplayDrillValidationError(
            "run_meta.provenance.task_id must be a non-empty string"
        )
    return task_id


def _source_ref(*, sha256: str, run_meta: Mapping[str, object]) -> str:
    document = _mapping_field(run_meta, "document", context="run_meta")
    document_sha256 = document.get("sha256")
    if document_sha256 != sha256:
        raise P4G05DlqReplayDrillValidationError(
            "DLQ sha256 must match run_meta.document.sha256 for replay provenance"
        )
    return f"document_sha256:{sha256}"


def _receipt(*, payload: Mapping[str, object]) -> DeliveryReceipt:
    receipt_payload = _mapping_field(payload, "destination_receipt", context="dlq_entry")
    destination = _string_field(receipt_payload, "destination", context="destination_receipt")
    ok = receipt_payload.get("ok")
    if not isinstance(ok, bool):
        raise P4G05DlqReplayDrillValidationError("destination_receipt.ok must be a boolean")
    details_value = receipt_payload.get("details")
    if details_value is not None and not isinstance(details_value, dict):
        raise P4G05DlqReplayDrillValidationError(
            "destination_receipt.details must be an object or null"
        )
    details = None if details_value is None else cast("dict[str, object]", details_value)
    return DeliveryReceipt(destination=destination, ok=ok, details=details)


def _retryability(receipt: DeliveryReceipt) -> P4G05RetryabilityV1:
    retryability = receipt.failure_retryability
    if retryability == "retryable" or retryability == "non_retryable":
        return retryability
    raise P4G05DlqReplayDrillValidationError(
        "destination_receipt must classify failure as retryable or non_retryable"
    )


def _artifact_path_kind(path: Path) -> P4G05ArtifactPathKindV1:
    if path.is_dir():
        return "directory"
    if path.is_file():
        return "file"
    raise P4G05DlqReplayDrillValidationError(
        f"artifact path ref must exist as a file or directory: {path}"
    )


def _artifact_path_ref(
    *,
    out_root: Path,
    artifact_key: str,
    path_value: object,
) -> P4G05ArtifactPathRefV1:
    if not isinstance(path_value, str) or path_value == "":
        raise P4G05DlqReplayDrillValidationError(
            f"artifact path ref {artifact_key!r} must be a non-empty string"
        )
    artifact_path = Path(path_value).expanduser().resolve()
    return P4G05ArtifactPathRefV1(
        artifact_key=artifact_key,
        relative_path=_relative_path(out_root=out_root, path=artifact_path),
        path_kind=_artifact_path_kind(artifact_path),
    )


def _artifact_refs(
    *, out_root: Path, sha256: str, run_meta: Mapping[str, object]
) -> tuple[P4G05ArtifactPathRefV1, ...]:
    artifacts = build_artifacts_paths_for_run_meta_v1(
        out_root=out_root,
        sha256=sha256,
        run_meta=dict(run_meta),
    )
    artifact_mapping = cast("Mapping[str, object]", artifacts)
    return tuple(
        _artifact_path_ref(
            out_root=out_root,
            artifact_key=artifact_key,
            path_value=artifact_mapping[artifact_key],
        )
        for artifact_key in sorted(artifact_mapping)
    )


def validate_p4_g05_dlq_entry_v1(
    *,
    out_root: Path,
    dlq_path: Path,
) -> P4G05DlqEntryEvidenceV1:
    resolved_out_root = out_root.expanduser().resolve()
    payload = _read_json_object(dlq_path)
    sha256 = _string_field(payload, "sha256", context="dlq_entry")
    run_id = _string_field(payload, "run_id", context="dlq_entry")
    run_meta = _mapping_field(payload, "run_meta", context="dlq_entry")
    run_meta_run_id = _string_field(run_meta, "run_id", context="run_meta")
    if run_meta_run_id != run_id:
        raise P4G05DlqReplayDrillValidationError("DLQ run_id must match run_meta.run_id")

    receipt = _receipt(payload=payload)
    if receipt.ok:
        raise P4G05DlqReplayDrillValidationError("DLQ entry cannot contain a successful receipt")

    return P4G05DlqEntryEvidenceV1(
        relative_path=_relative_path(out_root=resolved_out_root, path=dlq_path),
        sha256=sha256,
        run_id=run_id,
        task_id=_task_id(run_meta=run_meta),
        source_ref=_source_ref(sha256=sha256, run_meta=run_meta),
        artifact_refs=_artifact_refs(out_root=resolved_out_root, sha256=sha256, run_meta=run_meta),
        destination=receipt.destination,
        failure_retryability=_retryability(receipt),
        failure_kind=receipt.shared_failure_kind,
        error_code=receipt.shared_error_code,
        original_delivery_outcome="failed",
        original_delivery_origin=_original_delivery_origin(run_meta=run_meta),
    )


def _iter_dlq_paths(out_root: Path) -> tuple[Path, ...]:
    dlq_dir = out_root / "_dlq" / "delivery"
    if not dlq_dir.exists():
        return ()
    return tuple(sorted(path for path in dlq_dir.glob("*.json") if path.is_file()))


def validate_p4_g05_dlq_entries_v1(*, out_root: Path) -> tuple[P4G05DlqEntryEvidenceV1, ...]:
    resolved_out_root = out_root.expanduser().resolve()
    return tuple(
        validate_p4_g05_dlq_entry_v1(out_root=resolved_out_root, dlq_path=path)
        for path in _iter_dlq_paths(resolved_out_root)
    )


def _stats_payload(stats: ReplayStats) -> dict[str, int]:
    return {
        "total": stats.total,
        "attempted": stats.attempted,
        "succeeded": stats.succeeded,
        "failed": stats.failed,
        "moved_to_done": stats.moved_to_done,
    }


def _evidence_payload(
    *,
    entries: tuple[P4G05DlqEntryEvidenceV1, ...],
    replay_stats: ReplayStats,
    dry_run: bool,
    move_done: bool,
) -> dict[str, object]:
    retryability_values = sorted({entry.failure_retryability for entry in entries})
    return {
        "schema_version": 1,
        "record_kind": P4_G05_RECORD_KIND,
        "scope": "local_operator_recovery",
        "replay_path": P4_G05_REPLAY_PATH,
        "backend_native_replay_bypass": False,
        "dry_run": dry_run,
        "move_done": move_done,
        "dlq_entries": [entry.to_dict() for entry in entries],
        "retryability_values": retryability_values,
        "replay_stats": _stats_payload(replay_stats),
        "provenance_preservation": {
            "task_id": "validated",
            "source_ref": "validated",
            "artifact_refs": "validated",
            "delivery_origin_transition": "primary_to_replay",
        },
        "false_success_policy": {
            "original_receipt_rewritten": False,
            "replay_success_is_recovery_event_only": True,
        },
        "not_claimed": list(_NONCLAIMS),
    }


def write_p4_g05_dlq_replay_drill_v1(
    *,
    out_root: Path,
    sink: ReplaySink,
    evidence_path: Path | None = None,
    limit: int | None = None,
    dry_run: bool = False,
    move_done: bool = True,
) -> P4G05DlqReplayDrillResultV1:
    resolved_out_root = out_root.expanduser().resolve()
    entries = validate_p4_g05_dlq_entries_v1(out_root=resolved_out_root)
    if limit is not None:
        entries = entries[:limit]
    if not entries:
        raise P4G05DlqReplayDrillValidationError("P4-G05 drill requires at least one DLQ entry")

    replay_stats = replay_delivery_dlq(
        out_root=resolved_out_root,
        sink=sink,
        limit=limit,
        dry_run=dry_run,
        move_done=move_done,
    )
    if replay_stats.total != len(entries) or replay_stats.attempted != len(entries):
        raise P4G05DlqReplayDrillValidationError(
            "P4-G05 replay stats must match validated DLQ entry count"
        )
    if not dry_run and (replay_stats.failed != 0 or replay_stats.succeeded != len(entries)):
        raise P4G05DlqReplayDrillValidationError(
            "P4-G05 replay drill requires every validated DLQ entry to replay successfully"
        )
    evidence = _evidence_payload(
        entries=entries,
        replay_stats=replay_stats,
        dry_run=dry_run,
        move_done=move_done,
    )
    target_path = evidence_path or (resolved_out_root / P4_G05_DLQ_REPLAY_DRILL_FILENAME)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    target_path.write_text(
        json.dumps(evidence, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return P4G05DlqReplayDrillResultV1(
        evidence_path=target_path,
        entries=entries,
        replay_stats=replay_stats,
        evidence=evidence,
    )


__all__ = [
    "P4_G05_DLQ_REPLAY_DRILL_FILENAME",
    "P4G05ArtifactPathRefV1",
    "P4G05DlqEntryEvidenceV1",
    "P4G05DlqReplayDrillResultV1",
    "P4G05DlqReplayDrillValidationError",
    "validate_p4_g05_dlq_entries_v1",
    "validate_p4_g05_dlq_entry_v1",
    "write_p4_g05_dlq_replay_drill_v1",
]
