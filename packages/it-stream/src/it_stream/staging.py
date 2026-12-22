from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Literal, NotRequired, TypedDict, cast

from it_stream.structured_read_contracts import (
    ItReadResultV1,
    ItRecordEnvelopeV1,
    ItStateCheckpointV1,
    canonical_it_read_result_json_v1,
    validate_it_read_batch_v1,
    validate_it_read_result_v1,
    validate_it_record_envelope_v1,
    validate_it_state_checkpoint_v1,
)

IT_STRUCTURED_STAGING_SCHEMA_VERSION: Literal[1] = 1

ItStagingArtifactKindV1 = Literal[
    "records_jsonl",
    "batches_jsonl",
    "checkpoints_jsonl",
    "final_checkpoint_json",
    "manifest_json",
    "summary_json",
]


class ItStagingArtifactRefV1(TypedDict):
    schema_version: Literal[1]
    artifact_ref: str
    artifact_kind: ItStagingArtifactKindV1
    path: str
    sha256: str
    size_bytes: int
    record_count: NotRequired[int | None]
    batch_count: NotRequired[int | None]
    checkpoint_count: NotRequired[int | None]


class ItStagingManifestV1(TypedDict):
    schema_version: Literal[1]
    staging_ref: str
    request_id: str
    connector_ref: str
    stream_id: str
    sync_mode: str
    status: str
    artifact_refs: list[ItStagingArtifactRefV1]
    record_count: int
    batch_count: int
    checkpoint_count: int
    final_checkpoint_ref: str | None
    read_result_sha256: str


class ItStagingSummaryV1(TypedDict):
    schema_version: Literal[1]
    staging_ref: str
    status: str
    record_count: int
    batch_count: int
    checkpoint_count: int
    final_cursor: str | None
    warnings: list[str]


class ItStagingResultV1(TypedDict):
    staging_ref: str
    manifest: ItStagingManifestV1
    summary: ItStagingSummaryV1
    artifact_refs: list[ItStagingArtifactRefV1]


class ItStagingRuntimeError(ValueError):
    """Raised when structured staging cannot be written safely."""


_ARTIFACT_FILENAMES: dict[ItStagingArtifactKindV1, str] = {
    "records_jsonl": "records.jsonl",
    "batches_jsonl": "batches.jsonl",
    "checkpoints_jsonl": "checkpoints.jsonl",
    "final_checkpoint_json": "final_checkpoint.json",
    "manifest_json": "manifest.json",
    "summary_json": "summary.json",
}


def _canonical_json_text(payload: object) -> str:
    try:
        return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    except TypeError as exc:
        raise ItStagingRuntimeError(f"IT staging payload is not JSON-serializable: {exc}") from exc


def _pretty_json_text(payload: object) -> str:
    try:
        return f"{json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)}\n"
    except TypeError as exc:
        raise ItStagingRuntimeError(f"IT staging payload is not JSON-serializable: {exc}") from exc


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _safe_mkdir(path: Path) -> None:
    try:
        path.mkdir(parents=True, exist_ok=False)
    except FileExistsError as exc:
        raise ItStagingRuntimeError(f"staging output already exists: {path}") from exc


def _ensure_output_dir(staging_dir: Path | str, staging_ref: str, *, overwrite: bool) -> Path:
    base_dir = Path(staging_dir)
    output_dir = base_dir / staging_ref
    if output_dir.exists() and not overwrite:
        raise ItStagingRuntimeError(f"staging output already exists: {output_dir}")
    if not output_dir.exists():
        _safe_mkdir(output_dir)
    if not output_dir.is_dir():
        raise ItStagingRuntimeError(f"staging output path is not a directory: {output_dir}")
    try:
        resolved_base = base_dir.resolve()
        resolved_output = output_dir.resolve()
    except OSError as exc:
        raise ItStagingRuntimeError(f"staging output path cannot be resolved: {exc}") from exc
    if resolved_base != resolved_output and resolved_base not in resolved_output.parents:
        raise ItStagingRuntimeError("staging output escaped the requested staging directory")
    return output_dir


def _write_text(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")


def _jsonl_text(rows: list[object]) -> str:
    if not rows:
        return ""
    return "".join(f"{_canonical_json_text(row)}\n" for row in rows)


def _artifact_ref(
    *,
    staging_ref: str,
    artifact_kind: ItStagingArtifactKindV1,
    output_dir: Path,
    root_dir: Path,
    record_count: int | None = None,
    batch_count: int | None = None,
    checkpoint_count: int | None = None,
) -> ItStagingArtifactRefV1:
    path = output_dir / _ARTIFACT_FILENAMES[artifact_kind]
    data = path.read_bytes()
    file_sha = _sha256_bytes(data)
    artifact_ref = _sha256_text(f"{staging_ref}:{artifact_kind}:{file_sha}")
    ref: ItStagingArtifactRefV1 = {
        "schema_version": IT_STRUCTURED_STAGING_SCHEMA_VERSION,
        "artifact_ref": f"it_staging_artifact_{artifact_ref}",
        "artifact_kind": artifact_kind,
        "path": path.relative_to(root_dir).as_posix(),
        "sha256": file_sha,
        "size_bytes": len(data),
    }
    if record_count is not None:
        ref["record_count"] = record_count
    if batch_count is not None:
        ref["batch_count"] = batch_count
    if checkpoint_count is not None:
        ref["checkpoint_count"] = checkpoint_count
    return ref


def _records_from_batches(read_result: ItReadResultV1) -> list[ItRecordEnvelopeV1]:
    records: list[ItRecordEnvelopeV1] = []
    for batch in read_result["batches"]:
        checked_batch = validate_it_read_batch_v1(batch)
        for record in checked_batch["records"]:
            records.append(validate_it_record_envelope_v1(record))
    return records


def _checkpoints_from_result(read_result: ItReadResultV1) -> list[ItStateCheckpointV1]:
    checkpoints: list[ItStateCheckpointV1] = []
    seen: set[str] = set()
    for batch in read_result["batches"]:
        checkpoint = validate_it_read_batch_v1(batch).get("checkpoint")
        if checkpoint is None:
            continue
        checked = validate_it_state_checkpoint_v1(checkpoint)
        checkpoint_id = checked["checkpoint_id"]
        if checkpoint_id not in seen:
            checkpoints.append(checked)
            seen.add(checkpoint_id)
    final_checkpoint = read_result.get("final_checkpoint")
    if final_checkpoint is not None:
        checked_final = validate_it_state_checkpoint_v1(final_checkpoint)
        checkpoint_id = checked_final["checkpoint_id"]
        if checkpoint_id not in seen:
            checkpoints.append(checked_final)
    return checkpoints


def _final_cursor(final_checkpoint: ItStateCheckpointV1 | None) -> str | None:
    if final_checkpoint is None:
        return None
    cursor = final_checkpoint.get("state", {}).get("cursor")
    if isinstance(cursor, str):
        return cursor
    return None


def build_it_staging_ref_v1(read_result: ItReadResultV1) -> str:
    checked = validate_it_read_result_v1(read_result)
    return f"it_staging_{_sha256_text(canonical_it_read_result_json_v1(checked))}"


def build_it_staging_summary_v1(
    *,
    read_result: ItReadResultV1,
    staging_ref: str,
) -> ItStagingSummaryV1:
    checked = validate_it_read_result_v1(read_result)
    final_checkpoint = checked.get("final_checkpoint")
    if final_checkpoint is not None:
        final_checkpoint = validate_it_state_checkpoint_v1(final_checkpoint)
    checkpoints = _checkpoints_from_result(checked)
    return {
        "schema_version": IT_STRUCTURED_STAGING_SCHEMA_VERSION,
        "staging_ref": staging_ref,
        "status": checked["status"],
        "record_count": len(_records_from_batches(checked)),
        "batch_count": len(checked["batches"]),
        "checkpoint_count": len(checkpoints),
        "final_cursor": _final_cursor(final_checkpoint),
        "warnings": list(checked.get("warnings", [])),
    }


def build_it_staging_manifest_v1(
    *,
    read_result: ItReadResultV1,
    staging_ref: str,
    artifact_refs: list[ItStagingArtifactRefV1],
) -> ItStagingManifestV1:
    checked = validate_it_read_result_v1(read_result)
    final_checkpoint = checked.get("final_checkpoint")
    final_checkpoint_ref = None
    if final_checkpoint is not None:
        final_checkpoint_ref = validate_it_state_checkpoint_v1(final_checkpoint)["checkpoint_id"]
    return {
        "schema_version": IT_STRUCTURED_STAGING_SCHEMA_VERSION,
        "staging_ref": staging_ref,
        "request_id": checked["request"]["request_id"],
        "connector_ref": checked["request"]["connector_ref"],
        "stream_id": checked["request"]["stream_id"],
        "sync_mode": checked["request"]["sync_mode"],
        "status": checked["status"],
        "artifact_refs": list(artifact_refs),
        "record_count": len(_records_from_batches(checked)),
        "batch_count": len(checked["batches"]),
        "checkpoint_count": len(_checkpoints_from_result(checked)),
        "final_checkpoint_ref": final_checkpoint_ref,
        "read_result_sha256": _sha256_text(canonical_it_read_result_json_v1(checked)),
    }


def write_it_read_result_staging_v1(
    *,
    read_result: ItReadResultV1,
    staging_dir: Path | str,
    overwrite: bool = False,
) -> ItStagingResultV1:
    checked = validate_it_read_result_v1(read_result)
    staging_ref = build_it_staging_ref_v1(checked)
    output_dir = _ensure_output_dir(staging_dir, staging_ref, overwrite=overwrite)
    root_dir = Path(staging_dir)

    records = _records_from_batches(checked)
    batches = [validate_it_read_batch_v1(batch) for batch in checked["batches"]]
    checkpoints = _checkpoints_from_result(checked)
    final_checkpoint = checked.get("final_checkpoint")
    if final_checkpoint is not None:
        final_checkpoint = validate_it_state_checkpoint_v1(final_checkpoint)

    _write_text(output_dir / "records.jsonl", _jsonl_text(cast("list[object]", records)))
    records_ref = _artifact_ref(
        staging_ref=staging_ref,
        artifact_kind="records_jsonl",
        output_dir=output_dir,
        root_dir=root_dir,
        record_count=len(records),
    )

    _write_text(output_dir / "batches.jsonl", _jsonl_text(cast("list[object]", batches)))
    batches_ref = _artifact_ref(
        staging_ref=staging_ref,
        artifact_kind="batches_jsonl",
        output_dir=output_dir,
        root_dir=root_dir,
        batch_count=len(batches),
    )

    _write_text(output_dir / "checkpoints.jsonl", _jsonl_text(cast("list[object]", checkpoints)))
    checkpoints_ref = _artifact_ref(
        staging_ref=staging_ref,
        artifact_kind="checkpoints_jsonl",
        output_dir=output_dir,
        root_dir=root_dir,
        checkpoint_count=len(checkpoints),
    )

    _write_text(output_dir / "final_checkpoint.json", _pretty_json_text(final_checkpoint))
    final_checkpoint_ref = _artifact_ref(
        staging_ref=staging_ref,
        artifact_kind="final_checkpoint_json",
        output_dir=output_dir,
        root_dir=root_dir,
        checkpoint_count=1 if final_checkpoint is not None else 0,
    )

    summary = build_it_staging_summary_v1(read_result=checked, staging_ref=staging_ref)
    _write_text(output_dir / "summary.json", _pretty_json_text(summary))
    summary_ref = _artifact_ref(
        staging_ref=staging_ref,
        artifact_kind="summary_json",
        output_dir=output_dir,
        root_dir=root_dir,
    )

    manifest_payload_refs = [
        records_ref,
        batches_ref,
        checkpoints_ref,
        final_checkpoint_ref,
        summary_ref,
    ]
    manifest = build_it_staging_manifest_v1(
        read_result=checked,
        staging_ref=staging_ref,
        artifact_refs=manifest_payload_refs,
    )
    _write_text(output_dir / "manifest.json", _pretty_json_text(manifest))
    manifest_ref = _artifact_ref(
        staging_ref=staging_ref,
        artifact_kind="manifest_json",
        output_dir=output_dir,
        root_dir=root_dir,
    )

    return {
        "staging_ref": staging_ref,
        "manifest": manifest,
        "summary": summary,
        "artifact_refs": [*manifest_payload_refs, manifest_ref],
    }


__all__ = [
    "IT_STRUCTURED_STAGING_SCHEMA_VERSION",
    "ItStagingArtifactKindV1",
    "ItStagingArtifactRefV1",
    "ItStagingManifestV1",
    "ItStagingResultV1",
    "ItStagingRuntimeError",
    "ItStagingSummaryV1",
    "build_it_staging_manifest_v1",
    "build_it_staging_ref_v1",
    "build_it_staging_summary_v1",
    "write_it_read_result_staging_v1",
]
