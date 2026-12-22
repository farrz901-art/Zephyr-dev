from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

from it_stream import ItProcessResultV1
from zephyr_core import PartitionResult, RunContext
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    validate_minimal_workflow_run_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MinimalArtifactManifestBuildSpecV1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.delivery_local_spine import (
    IngestLocalDeliveryEvidenceSpecV1,
    build_ingest_local_delivery_artifact_specs_v1,
)
from zephyr_ingest._internal.failure_local_spine import (
    LOCAL_SPINE_FAILURE_FIXTURE_FILENAME,
    LocalSpineFailureFixtureSpecV1,
    build_local_spine_failed_step_result_v1,
    write_local_spine_failure_fixture_v1,
)
from zephyr_ingest._internal.it_local_spine import (
    ItLocalSpineBuildSpecV1,
    write_it_local_cursor_manifest_for_local_spine_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MINIMAL_WORKFLOW_RUN_FILENAME,
    write_minimal_workflow_run_for_local_spine_v1,
)
from zephyr_ingest._internal.runtime_status_seam import RUNTIME_STATUS_ARTIFACT_FILENAME
from zephyr_ingest._internal.source_identity import (
    LOCAL_JSON_FILE_SOURCE_CONTRACT_ID,
    LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID,
    build_minimal_artifact_source_ref_from_source_identity_set_v1,
    build_source_identity_set_from_task_document_v1,
)
from zephyr_ingest._internal.uns_local_spine import (
    UnsLocalSpineBuildSpecV1,
    write_uns_local_slice_manifest_for_local_spine_v1,
)
from zephyr_ingest.flow_processor import FlowKind
from zephyr_ingest.source_contracts import normalize_source_contract_id
from zephyr_ingest.task_v1 import TaskV1

PHASE1_RUNTIME_SPINE_WORKFLOW_ID = "workflow-p1-local"
PHASE1_RUNTIME_SPINE_HELPER = "phase1_runtime_spine"

_LOCAL_FLOW_CONTRACTS: dict[Literal["uns", "it"], str] = {
    "uns": LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID,
    "it": LOCAL_JSON_FILE_SOURCE_CONTRACT_ID,
}


@dataclass(frozen=True, slots=True)
class Phase1RuntimeSpineWriteResultV1:
    flow_kind: Literal["uns", "it"] | None
    emitted: bool
    artifact_manifest_path: Path | None
    workflow_run_path: Path | None
    failure_fixture_path: Path | None = None


def _read_json_mapping(path: Path) -> Mapping[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object at {path}")
    return cast("Mapping[str, object]", payload)


def _artifact_ids_by_kind(manifest: Mapping[str, object]) -> dict[str, str]:
    return {
        str(artifact["artifact_kind"]): str(artifact["artifact_id"])
        for artifact in cast("list[Mapping[str, object]]", manifest["artifacts"])
    }


def _normalize_flow_kind(flow_kind: FlowKind | str) -> Literal["uns", "it"] | None:
    if flow_kind == "uns":
        return "uns"
    if flow_kind == "it":
        return "it"
    return None


def _local_source_contract_id(*, task: TaskV1, flow_kind: Literal["uns", "it"]) -> str | None:
    document = task.inputs.document
    if document.source_contract_id is not None:
        return document.source_contract_id.strip().lower()
    return normalize_source_contract_id(
        task_kind=flow_kind,
        task_document_source=document.source,
    )


def _source_refs_for_local_runtime(
    *,
    task: TaskV1,
    flow_kind: Literal["uns", "it"],
) -> tuple[Mapping[str, object], Mapping[str, object]]:
    source_identity = build_source_identity_set_from_task_document_v1(
        task_kind=flow_kind,
        document=task.inputs.document,
    )
    source_ref = build_minimal_artifact_source_ref_from_source_identity_set_v1(source_identity)
    return source_identity, source_ref


def _runtime_status_artifact_spec(out_dir: Path) -> MinimalArtifactManifestBuildSpecV1:
    return MinimalArtifactManifestBuildSpecV1(
        path=out_dir / RUNTIME_STATUS_ARTIFACT_FILENAME,
        artifact_kind="runtime_status",
        visibility="evidence",
        producer="zephyr-ingest",
        required=False,
        media_type="application/json",
        metadata={"helper": PHASE1_RUNTIME_SPINE_HELPER},
    )


def _workflow_artifact_spec(out_dir: Path) -> MinimalArtifactManifestBuildSpecV1:
    return MinimalArtifactManifestBuildSpecV1(
        path=out_dir / MINIMAL_WORKFLOW_RUN_FILENAME,
        artifact_kind="workflow_run",
        visibility="operator",
        producer="zephyr-ingest",
        required=False,
        media_type="application/json",
        metadata={"helper": PHASE1_RUNTIME_SPINE_HELPER},
    )


def _skipped_result() -> Phase1RuntimeSpineWriteResultV1:
    return Phase1RuntimeSpineWriteResultV1(
        flow_kind=None,
        emitted=False,
        artifact_manifest_path=None,
        workflow_run_path=None,
    )


def write_phase1_success_runtime_spine_for_task_v1(
    *,
    out_dir: Path,
    ctx: RunContext,
    task: TaskV1,
    flow_kind: FlowKind | str,
    result: object,
) -> Phase1RuntimeSpineWriteResultV1:
    normalized_flow_kind = _normalize_flow_kind(flow_kind)
    if normalized_flow_kind is None:
        return _skipped_result()
    contract_id = _local_source_contract_id(task=task, flow_kind=normalized_flow_kind)
    if contract_id != _LOCAL_FLOW_CONTRACTS[normalized_flow_kind]:
        return _skipped_result()
    source_identity, source_ref = _source_refs_for_local_runtime(
        task=task,
        flow_kind=normalized_flow_kind,
    )

    if normalized_flow_kind == "uns" and isinstance(result, PartitionResult):
        uns_result = write_uns_local_slice_manifest_for_local_spine_v1(
            UnsLocalSpineBuildSpecV1(
                out_dir=out_dir,
                run_id=ctx.run_id,
                task_id=task.task_id,
                workflow_id=PHASE1_RUNTIME_SPINE_WORKFLOW_ID,
                workflow_run_id=ctx.run_id,
                source_ref=source_ref,
                source_identity=source_identity,
                created_at_utc=ctx.timestamp_utc,
                completed_at_utc=ctx.timestamp_utc,
            )
        )
        return Phase1RuntimeSpineWriteResultV1(
            flow_kind="uns",
            emitted=True,
            artifact_manifest_path=uns_result.artifact_manifest_path,
            workflow_run_path=uns_result.workflow_run_path,
        )

    if normalized_flow_kind == "it" and isinstance(result, ItProcessResultV1):
        it_result = write_it_local_cursor_manifest_for_local_spine_v1(
            ItLocalSpineBuildSpecV1(
                out_dir=out_dir,
                run_id=ctx.run_id,
                task_id=task.task_id,
                workflow_id=PHASE1_RUNTIME_SPINE_WORKFLOW_ID,
                workflow_run_id=ctx.run_id,
                source_ref=source_ref,
                source_identity=source_identity,
                created_at_utc=ctx.timestamp_utc,
                completed_at_utc=ctx.timestamp_utc,
            )
        )
        return Phase1RuntimeSpineWriteResultV1(
            flow_kind="it",
            emitted=True,
            artifact_manifest_path=it_result.artifact_manifest_path,
            workflow_run_path=it_result.workflow_run_path,
        )

    return _skipped_result()


def _write_failure_manifest(
    *,
    out_dir: Path,
    ctx: RunContext,
    task: TaskV1,
    flow_kind: Literal["uns", "it"],
    source_ref: Mapping[str, object],
    failure_fixture_artifacts: tuple[MinimalArtifactManifestBuildSpecV1, ...],
) -> tuple[Path, MinimalArtifactManifestV1]:
    delivery_specs = tuple(
        spec
        for spec in build_ingest_local_delivery_artifact_specs_v1(
            IngestLocalDeliveryEvidenceSpecV1(
                out_dir=out_dir,
                upstream_step_id="failure",
                require_run_meta=True,
                created_at_utc=ctx.timestamp_utc,
            )
        )
        if spec.artifact_kind != "run_meta"
    )
    artifact_specs = [
        *failure_fixture_artifacts,
        *delivery_specs,
        _runtime_status_artifact_spec(out_dir),
        _workflow_artifact_spec(out_dir),
    ]
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=out_dir,
        run_id=ctx.run_id,
        task_id=task.task_id,
        profile="minimal",
        source_ref=source_ref,
        artifacts=tuple(artifact_specs),
        flow_kind=flow_kind,
        created_at_utc=ctx.timestamp_utc,
        metadata={"helper": PHASE1_RUNTIME_SPINE_HELPER, "runtime_branch": "ZephyrError"},
    )
    return manifest_path, validate_minimal_artifact_manifest_v1(_read_json_mapping(manifest_path))


def write_phase1_failure_runtime_spine_for_task_v1(
    *,
    out_dir: Path,
    ctx: RunContext,
    task: TaskV1,
    flow_kind: FlowKind | str,
    error_code: str,
) -> Phase1RuntimeSpineWriteResultV1:
    normalized_flow_kind = _normalize_flow_kind(flow_kind)
    if normalized_flow_kind is None:
        return _skipped_result()
    contract_id = _local_source_contract_id(task=task, flow_kind=normalized_flow_kind)
    if contract_id != _LOCAL_FLOW_CONTRACTS[normalized_flow_kind]:
        return _skipped_result()
    _, source_ref = _source_refs_for_local_runtime(
        task=task,
        flow_kind=normalized_flow_kind,
    )

    failure_spec = LocalSpineFailureFixtureSpecV1(
        out_dir=out_dir,
        run_id=ctx.run_id,
        task_id=task.task_id,
        failure_kind="failed_workflow_step",
        failed_step_id="failure",
        upstream_step_id=None,
        error_code=error_code,
        created_at_utc=ctx.timestamp_utc,
    )
    failure_result = write_local_spine_failure_fixture_v1(failure_spec)
    manifest_path, manifest = _write_failure_manifest(
        out_dir=out_dir,
        ctx=ctx,
        task=task,
        flow_kind=normalized_flow_kind,
        source_ref=source_ref,
        failure_fixture_artifacts=failure_result.artifact_specs,
    )
    artifact_ids = _artifact_ids_by_kind(manifest)
    workflow_path = write_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id=PHASE1_RUNTIME_SPINE_WORKFLOW_ID,
        workflow_run_id=ctx.run_id,
        task_id=task.task_id,
        status="failed",
        profile="minimal",
        artifact_manifest_path=manifest_path,
        artifact_manifest=manifest,
        steps=(
            build_local_spine_failed_step_result_v1(
                spec=failure_spec,
                failure_fixture_artifact_ref=artifact_ids["failure_fixture"],
            ),
        ),
        created_at_utc=ctx.timestamp_utc,
        completed_at_utc=ctx.timestamp_utc,
        metadata={"helper": PHASE1_RUNTIME_SPINE_HELPER},
    )
    validate_minimal_workflow_run_v1(_read_json_mapping(workflow_path))
    manifest_path, _ = _write_failure_manifest(
        out_dir=out_dir,
        ctx=ctx,
        task=task,
        flow_kind=normalized_flow_kind,
        source_ref=source_ref,
        failure_fixture_artifacts=failure_result.artifact_specs,
    )
    return Phase1RuntimeSpineWriteResultV1(
        flow_kind=normalized_flow_kind,
        emitted=True,
        artifact_manifest_path=manifest_path,
        workflow_run_path=workflow_path,
        failure_fixture_path=out_dir / LOCAL_SPINE_FAILURE_FIXTURE_FILENAME,
    )


__all__ = [
    "PHASE1_RUNTIME_SPINE_HELPER",
    "PHASE1_RUNTIME_SPINE_WORKFLOW_ID",
    "Phase1RuntimeSpineWriteResultV1",
    "write_phase1_failure_runtime_spine_for_task_v1",
    "write_phase1_success_runtime_spine_for_task_v1",
]
