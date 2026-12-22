from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

from it_stream import ItProcessResultV1
from zephyr_core import PartitionResult
from zephyr_core.contracts.v1.run_meta import RunMetaV1
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactHashStatusV1,
    MinimalArtifactManifestV1,
    MinimalArtifactProfileV1,
    MinimalArtifactSourceRefV1,
    MinimalArtifactVisibilityV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MINIMAL_ARTIFACT_MANIFEST_FILENAME,
    MinimalArtifactManifestBuildSpecV1,
    find_unregistered_output_paths_v1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import MINIMAL_WORKFLOW_RUN_FILENAME
from zephyr_ingest._internal.source_identity import (
    build_minimal_artifact_source_ref_from_source_identity_set_v1,
    build_source_identity_set_from_task_document_v1,
)
from zephyr_ingest.destinations.base import DeliveryReceipt
from zephyr_ingest.task_v1 import TaskV1

P4A_RUNNER_TASK_REF_FILENAME = "runner_task_ref.json"
P4A_RUNNER_FLOW_STATUS_FILENAME = "runner_flow_status.json"
P4A_RUNNER_STEP_EVIDENCE_FILENAME = "runner_step_evidence.json"
P4A_UNREGISTERED_OUTPUT_REPORT_FILENAME = "p4a_unregistered_outputs.json"
P4A_HELPER_ID = "p4a_runner_manifest"

_STANDARD_OUTPUT_SPECS: Mapping[
    str,
    tuple[str, MinimalArtifactVisibilityV1, str, str],
] = {
    "run_meta.json": ("run_meta", "internal", "zephyr-ingest", "application/json"),
    "elements.jsonl": ("uns_elements_jsonl", "public", "uns-stream", "application/x-ndjson"),
    "elements.json": ("uns_elements", "internal", "uns-stream", "application/json"),
    "normalized.txt": ("uns_normalized_text", "internal", "uns-stream", "text/plain"),
    "records.jsonl": ("it_records", "operator", "it-stream", "application/x-ndjson"),
    "checkpoint.json": ("it_checkpoint", "internal", "it-stream", "application/json"),
    "logs.jsonl": ("it_logs", "internal", "it-stream", "application/x-ndjson"),
    "delivery_receipt.json": (
        "delivery_receipt",
        "evidence",
        "zephyr-ingest",
        "application/json",
    ),
    "usage_record.json": ("usage_record", "evidence", "zephyr-ingest", "application/json"),
    "runtime_status.json": ("runtime_status", "evidence", "zephyr-ingest", "application/json"),
    "package_manifest.json": (
        "package_manifest",
        "internal",
        "zephyr-ingest",
        "application/json",
    ),
    "route_decision.min.json": (
        "route_decision",
        "operator",
        "zephyr-ingest",
        "application/json",
    ),
    "failure_fixture.json": (
        "failure_fixture",
        "evidence",
        "zephyr-ingest",
        "application/json",
    ),
    MINIMAL_WORKFLOW_RUN_FILENAME: (
        "workflow_run",
        "operator",
        "zephyr-ingest",
        "application/json",
    ),
}

_P4A_OUTPUT_SPECS: Mapping[
    str,
    tuple[str, MinimalArtifactVisibilityV1, str, str],
] = {
    P4A_RUNNER_TASK_REF_FILENAME: (
        "runner_task_ref",
        "internal",
        "zephyr-ingest",
        "application/json",
    ),
    P4A_RUNNER_FLOW_STATUS_FILENAME: (
        "runner_flow_status",
        "evidence",
        "zephyr-ingest",
        "application/json",
    ),
    P4A_RUNNER_STEP_EVIDENCE_FILENAME: (
        "runner_step_evidence",
        "evidence",
        "zephyr-ingest",
        "application/json",
    ),
    P4A_UNREGISTERED_OUTPUT_REPORT_FILENAME: (
        "unregistered_output_detector_result",
        "evidence",
        "zephyr-ingest",
        "application/json",
    ),
}

_NONCLAIMS: tuple[str, ...] = (
    "Phase4_complete",
    "production_scheduler",
    "distributed_queue",
    "worker_fleet",
    "exactly_once",
    "global_idempotency",
    "transaction_semantics",
    "compensation_semantics",
    "public_API",
    "public_delivery_schema_from_DeliveryReceipt_details",
    "destination_write_runtime_beyond_local_filesystem_scope",
    "process_task_auto_P2R_artifact_emission",
    "OCR_VLM_provider_runtime",
    "provider_model_GPU_runtime",
    "vector_DB_runtime",
    "production_readiness",
)


@dataclass(frozen=True, slots=True)
class P4ARunnerManifestWriteResultV1:
    artifact_manifest_path: Path
    runner_task_ref_path: Path
    runner_flow_status_path: Path
    runner_step_evidence_path: Path
    unregistered_output_report_path: Path
    artifact_kinds: tuple[str, ...]
    unregistered_output_paths: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _ManifestSeed:
    run_id: str
    task_id: str
    profile: MinimalArtifactProfileV1
    source_ref: MinimalArtifactSourceRefV1
    created_at_utc: str


def _write_json(path: Path, payload: Mapping[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _read_json_mapping(path: Path) -> Mapping[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object at {path}")
    return cast("Mapping[str, object]", payload)


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _normalize_flow_kind(value: str) -> Literal["uns", "it"]:
    if value == "uns":
        return "uns"
    if value == "it":
        return "it"
    raise ValueError(f"P4A runner manifest supports only uns/it flow_kind, got {value!r}")


def ensure_p4a_run_meta_artifact_v1(*, out_dir: Path, run_meta: RunMetaV1) -> Path:
    path = out_dir / "run_meta.json"
    if not path.exists():
        _write_json(path, run_meta.to_dict())
    return path


def _task_ref_payload(
    *,
    task: TaskV1,
    flow_kind: Literal["uns", "it"],
    sha256: str,
    run_meta: RunMetaV1,
) -> dict[str, object]:
    document = task.inputs.document
    source_contract_id = document.source_contract_id
    return {
        "schema_version": 1,
        "record_kind": "p4a_runner_task_ref_v1",
        "task_id": task.task_id,
        "run_id": run_meta.run_id,
        "task_kind": task.kind,
        "flow_kind": flow_kind,
        "sha256": sha256,
        "pipeline_version": run_meta.pipeline_version,
        "document_ref_policy": {
            "raw_uri_recorded": False,
            "raw_filename_recorded": False,
            "raw_source_recorded": False,
            "uri_hash": _sha256_text(document.uri),
            "filename_hash": _sha256_text(document.filename),
            "source_hash": _sha256_text(document.source),
            "source_contract_id_hash": None
            if source_contract_id is None
            else _sha256_text(source_contract_id),
            "extension": document.extension,
            "size_bytes": document.size_bytes,
        },
        "not_claimed": list(_NONCLAIMS),
    }


def _result_kind(result: PartitionResult | ItProcessResultV1 | None) -> str:
    if isinstance(result, PartitionResult):
        return "PartitionResult"
    if isinstance(result, ItProcessResultV1):
        return "ItProcessResultV1"
    return "none"


def _flow_status_payload(
    *,
    task: TaskV1,
    flow_kind: Literal["uns", "it"],
    sha256: str,
    run_meta: RunMetaV1,
    result: PartitionResult | ItProcessResultV1 | None,
    receipt: DeliveryReceipt,
    runtime_branch: str,
    runtime_outcome: str,
    dlq_written: bool,
) -> dict[str, object]:
    delivery_status = "succeeded" if receipt.ok else "failed"
    flow_status = "succeeded" if runtime_branch == "success" else "failed"
    return {
        "schema_version": 1,
        "record_kind": "p4a_runner_flow_status_v1",
        "task_id": task.task_id,
        "run_id": run_meta.run_id,
        "task_kind": task.kind,
        "flow_kind": flow_kind,
        "sha256": sha256,
        "runtime_branch": runtime_branch,
        "runtime_outcome": runtime_outcome,
        "flow_status": flow_status,
        "result_kind": _result_kind(result),
        "delivery": {
            "destination": receipt.destination,
            "delivery_status": delivery_status,
            "delivery_receipt_ok": receipt.ok,
            "failure_retryability": receipt.failure_retryability,
            "failure_kind": receipt.shared_failure_kind,
            "error_code": receipt.shared_error_code,
            "dlq_written": dlq_written,
            "dlq_manifest_policy": "out_root_non_integrated_exclusion" if dlq_written else "none",
        },
        "not_claimed": list(_NONCLAIMS),
    }


def _runner_step_status(runtime_branch: str, receipt: DeliveryReceipt) -> str:
    if runtime_branch != "success":
        return "failed"
    if not receipt.ok:
        return "failed"
    return "succeeded"


def _runner_step_payload(
    *,
    task: TaskV1,
    flow_kind: Literal["uns", "it"],
    run_meta: RunMetaV1,
    runtime_branch: str,
    runtime_outcome: str,
    receipt: DeliveryReceipt,
    dlq_written: bool,
) -> dict[str, object]:
    errors: list[str] = []
    if runtime_branch != "success":
        error = run_meta.error
        errors.append("runtime_flow_failure" if error is None else error.code)
    if not receipt.ok:
        errors.append("delivery_receipt_ok_false")
    warnings = ["delivery_dlq_outside_run_dir"] if dlq_written else []
    return {
        "schema_version": 1,
        "record_kind": "p4a_runner_step_evidence_v1",
        "task_id": task.task_id,
        "run_id": run_meta.run_id,
        "flow_kind": flow_kind,
        "step_kind": "runner_local_process_task",
        "status": _runner_step_status(runtime_branch, receipt),
        "runtime_branch": runtime_branch,
        "runtime_outcome": runtime_outcome,
        "output_refs": ["runner_task_ref", "runner_flow_status"],
        "artifact_refs": [
            "run_meta",
            "delivery_receipt",
            "usage_record",
            "runtime_status",
            "artifact_manifest",
        ],
        "evidence_refs_or_empty": [
            "delivery_receipt",
            "usage_record",
            "runtime_status",
            "unregistered_output_detector_result",
        ],
        "warnings": warnings,
        "errors": errors,
        "not_claimed": list(_NONCLAIMS),
    }


def _existing_manifest(path: Path) -> MinimalArtifactManifestV1:
    return validate_minimal_artifact_manifest_v1(_read_json_mapping(path))


def _seed_from_existing_manifest(manifest: MinimalArtifactManifestV1) -> _ManifestSeed:
    return _ManifestSeed(
        run_id=manifest["run_id"],
        task_id=manifest["task_id"],
        profile=manifest["profile"],
        source_ref=manifest["source_ref"],
        created_at_utc=manifest["created_at_utc"],
    )


def _seed_from_task(
    *,
    task: TaskV1,
    flow_kind: Literal["uns", "it"],
    run_meta: RunMetaV1,
) -> _ManifestSeed:
    source_identity = build_source_identity_set_from_task_document_v1(
        task_kind=flow_kind,
        document=task.inputs.document,
    )
    return _ManifestSeed(
        run_id=run_meta.run_id,
        task_id=task.task_id,
        profile="minimal",
        source_ref=build_minimal_artifact_source_ref_from_source_identity_set_v1(source_identity),
        created_at_utc=run_meta.timestamp_utc,
    )


def _metadata_from_artifact(artifact: Mapping[str, object]) -> dict[str, object] | None:
    metadata = artifact.get("metadata")
    if metadata is None:
        return None
    if not isinstance(metadata, Mapping):
        raise ValueError("Minimal artifact metadata must be a JSON object")
    return dict(cast("Mapping[str, object]", metadata))


def _spec_from_artifact(
    *,
    out_dir: Path,
    artifact: Mapping[str, object],
) -> MinimalArtifactManifestBuildSpecV1:
    hash_status = cast("MinimalArtifactHashStatusV1", artifact["hash_status"])
    return MinimalArtifactManifestBuildSpecV1(
        path=out_dir / str(artifact["relative_path"]),
        artifact_kind=str(artifact["artifact_kind"]),
        visibility=cast("MinimalArtifactVisibilityV1", artifact["visibility"]),
        producer=str(artifact["producer"]),
        required=bool(artifact["required"]),
        media_type=cast("str | None", artifact.get("media_type")),
        hash_status=hash_status if hash_status == "not_hashed" else None,
        metadata=_metadata_from_artifact(artifact),
    )


def _spec_from_known_file(
    *,
    out_dir: Path,
    filename: str,
    known_specs: Mapping[str, tuple[str, MinimalArtifactVisibilityV1, str, str]],
) -> MinimalArtifactManifestBuildSpecV1:
    artifact_kind, visibility, producer, media_type = known_specs[filename]
    return MinimalArtifactManifestBuildSpecV1(
        path=out_dir / filename,
        artifact_kind=artifact_kind,
        visibility=visibility,
        producer=producer,
        required=True,
        media_type=media_type,
        metadata={"helper": P4A_HELPER_ID},
    )


def _artifact_specs(
    *,
    out_dir: Path,
    existing_manifest: MinimalArtifactManifestV1 | None,
) -> tuple[MinimalArtifactManifestBuildSpecV1, ...]:
    specs: list[MinimalArtifactManifestBuildSpecV1] = []
    registered_paths: set[str] = set()
    if existing_manifest is not None:
        for artifact in existing_manifest["artifacts"]:
            relative_path = artifact["relative_path"]
            if relative_path == MINIMAL_ARTIFACT_MANIFEST_FILENAME:
                continue
            specs.append(_spec_from_artifact(out_dir=out_dir, artifact=artifact))
            registered_paths.add(relative_path)

    for filename, known_specs in (
        *[(filename, _STANDARD_OUTPUT_SPECS) for filename in _STANDARD_OUTPUT_SPECS],
        *[(filename, _P4A_OUTPUT_SPECS) for filename in _P4A_OUTPUT_SPECS],
    ):
        if filename not in registered_paths and (out_dir / filename).exists():
            specs.append(
                _spec_from_known_file(
                    out_dir=out_dir,
                    filename=filename,
                    known_specs=known_specs,
                )
            )
            registered_paths.add(filename)
    return tuple(specs)


def _artifact_kinds(manifest: MinimalArtifactManifestV1) -> tuple[str, ...]:
    return tuple(sorted({artifact["artifact_kind"] for artifact in manifest["artifacts"]}))


def _write_manifest(
    *,
    out_dir: Path,
    seed: _ManifestSeed,
    specs: Sequence[MinimalArtifactManifestBuildSpecV1],
    flow_kind: Literal["uns", "it"],
) -> tuple[Path, MinimalArtifactManifestV1]:
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=seed.run_id,
        task_id=seed.task_id,
        profile=seed.profile,
        source_ref=seed.source_ref,
        artifacts=tuple(specs),
        flow_kind=flow_kind,
        created_at_utc=seed.created_at_utc,
        metadata={
            "helper": P4A_HELPER_ID,
            "local_runner_only": True,
            "filesystem_destination_scope": True,
            "process_task_auto_P2R_artifact_emission": "not_claimed",
        },
    )
    return manifest_path, _existing_manifest(manifest_path)


def _unregistered_report_payload(
    *,
    task: TaskV1,
    flow_kind: Literal["uns", "it"],
    run_meta: RunMetaV1,
    unregistered: Sequence[Path],
    dlq_written: bool,
) -> dict[str, object]:
    documented_exclusions: list[dict[str, object]] = []
    if dlq_written:
        documented_exclusions.append(
            {
                "artifact_kind": "delivery_dlq",
                "path_scope": "out_root/_dlq/delivery",
                "reason": "DLQ is intentionally outside the per-run out_dir manifest scope",
                "integration_claim": "not_claimed",
            }
        )
    return {
        "schema_version": 1,
        "record_kind": "p4a_unregistered_output_detector_v1",
        "task_id": task.task_id,
        "run_id": run_meta.run_id,
        "flow_kind": flow_kind,
        "scope": "per_run_out_dir",
        "unexpected_output_paths": [path.name for path in unregistered],
        "unexpected_output_count": len(unregistered),
        "documented_exclusions": documented_exclusions,
        "missing_required_artifacts": [],
        "detector_status": "clean" if not unregistered else "failed",
        "not_claimed": list(_NONCLAIMS),
    }


def write_p4a_runner_manifest_for_task_v1(
    *,
    out_dir: Path,
    task: TaskV1,
    flow_kind: str,
    sha256: str,
    run_meta: RunMetaV1,
    result: PartitionResult | ItProcessResultV1 | None,
    receipt: DeliveryReceipt,
    runtime_branch: str,
    runtime_outcome: str,
    dlq_written: bool,
    artifact_manifest_path: Path | None = None,
) -> P4ARunnerManifestWriteResultV1:
    normalized_flow_kind = _normalize_flow_kind(flow_kind)
    ensure_p4a_run_meta_artifact_v1(out_dir=out_dir, run_meta=run_meta)

    task_ref_path = out_dir / P4A_RUNNER_TASK_REF_FILENAME
    flow_status_path = out_dir / P4A_RUNNER_FLOW_STATUS_FILENAME
    step_evidence_path = out_dir / P4A_RUNNER_STEP_EVIDENCE_FILENAME
    report_path = out_dir / P4A_UNREGISTERED_OUTPUT_REPORT_FILENAME

    _write_json(
        task_ref_path,
        _task_ref_payload(
            task=task,
            flow_kind=normalized_flow_kind,
            sha256=sha256,
            run_meta=run_meta,
        ),
    )
    _write_json(
        flow_status_path,
        _flow_status_payload(
            task=task,
            flow_kind=normalized_flow_kind,
            sha256=sha256,
            run_meta=run_meta,
            result=result,
            receipt=receipt,
            runtime_branch=runtime_branch,
            runtime_outcome=runtime_outcome,
            dlq_written=dlq_written,
        ),
    )
    _write_json(
        step_evidence_path,
        _runner_step_payload(
            task=task,
            flow_kind=normalized_flow_kind,
            run_meta=run_meta,
            runtime_branch=runtime_branch,
            runtime_outcome=runtime_outcome,
            receipt=receipt,
            dlq_written=dlq_written,
        ),
    )
    _write_json(
        report_path,
        {
            "schema_version": 1,
            "record_kind": "p4a_unregistered_output_detector_v1",
            "detector_status": "pending_manifest_validation",
            "unexpected_output_paths": [],
            "unexpected_output_count": 0,
        },
    )

    manifest_path = artifact_manifest_path or (out_dir / MINIMAL_ARTIFACT_MANIFEST_FILENAME)
    existing_manifest = _existing_manifest(manifest_path) if manifest_path.exists() else None
    seed = (
        _seed_from_existing_manifest(existing_manifest)
        if existing_manifest is not None
        else _seed_from_task(task=task, flow_kind=normalized_flow_kind, run_meta=run_meta)
    )
    specs = _artifact_specs(out_dir=out_dir, existing_manifest=existing_manifest)
    manifest_path, manifest = _write_manifest(
        out_dir=out_dir,
        seed=seed,
        specs=specs,
        flow_kind=normalized_flow_kind,
    )
    unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    _write_json(
        report_path,
        _unregistered_report_payload(
            task=task,
            flow_kind=normalized_flow_kind,
            run_meta=run_meta,
            unregistered=unregistered,
            dlq_written=dlq_written,
        ),
    )

    existing_manifest = _existing_manifest(manifest_path)
    specs = _artifact_specs(out_dir=out_dir, existing_manifest=existing_manifest)
    manifest_path, manifest = _write_manifest(
        out_dir=out_dir,
        seed=seed,
        specs=specs,
        flow_kind=normalized_flow_kind,
    )
    final_unregistered = find_unregistered_output_paths_v1(out_dir=out_dir, manifest=manifest)
    if final_unregistered:
        names = ", ".join(path.name for path in final_unregistered)
        raise ValueError(f"P4A runner manifest has unregistered output paths: {names}")

    return P4ARunnerManifestWriteResultV1(
        artifact_manifest_path=manifest_path,
        runner_task_ref_path=task_ref_path,
        runner_flow_status_path=flow_status_path,
        runner_step_evidence_path=step_evidence_path,
        unregistered_output_report_path=report_path,
        artifact_kinds=_artifact_kinds(manifest),
        unregistered_output_paths=tuple(path.name for path in final_unregistered),
    )


__all__ = [
    "P4A_HELPER_ID",
    "P4A_RUNNER_FLOW_STATUS_FILENAME",
    "P4A_RUNNER_STEP_EVIDENCE_FILENAME",
    "P4A_RUNNER_TASK_REF_FILENAME",
    "P4A_UNREGISTERED_OUTPUT_REPORT_FILENAME",
    "P4ARunnerManifestWriteResultV1",
    "ensure_p4a_run_meta_artifact_v1",
    "write_p4a_runner_manifest_for_task_v1",
]
