from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    MinimalArtifactProfileV1,
    validate_minimal_artifact_manifest_v1,
)
from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    MINIMAL_WORKFLOW_RUN_KIND,
    MINIMAL_WORKFLOW_RUNTIME_SCHEMA_VERSION,
    MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION,
    ROUTE_UNAVAILABLE_WARNING,
    MinimalWorkflowFlowKindV1,
    MinimalWorkflowRunStatusV1,
    MinimalWorkflowRunV1,
    MinimalWorkflowStepKindV1,
    MinimalWorkflowStepResultV1,
    MinimalWorkflowStepStatusV1,
    canonical_minimal_workflow_run_json_v1,
    compute_minimal_workflow_run_sha256_v1,
    validate_minimal_workflow_run_v1,
    validate_minimal_workflow_step_result_v1,
)

MINIMAL_WORKFLOW_RUN_FILENAME = "workflow_run.min.json"


@dataclass(frozen=True, slots=True)
class MinimalWorkflowStepResultBuildSpecV1:
    step_id: str
    step_kind: MinimalWorkflowStepKindV1
    status: MinimalWorkflowStepStatusV1 = "succeeded"
    flow_kind: MinimalWorkflowFlowKindV1 | None = None
    depends_on: tuple[str, ...] = ()
    input_refs: tuple[str, ...] = ()
    output_refs: tuple[str, ...] = ()
    artifact_refs: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()
    output_policy: str | None = None
    failure_policy: str | None = None
    warnings: tuple[str, ...] = ()
    errors: tuple[str, ...] = ()
    metadata: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class MinimalWorkflowSpecV1:
    out_dir: Path
    workflow_id: str
    workflow_run_id: str
    task_id: str
    status: MinimalWorkflowRunStatusV1
    profile: MinimalArtifactProfileV1
    artifact_manifest_path: Path
    artifact_manifest: Mapping[str, object]
    steps: tuple[MinimalWorkflowStepResultBuildSpecV1, ...]
    created_at_utc: str = "unknown"
    completed_at_utc: str | None = None
    evidence_graph_ref: str | None = None
    metadata: dict[str, Any] | None = None


def _normalize_relative_path(*, out_dir: Path, path: Path) -> str:
    resolved_out_dir = out_dir.resolve()
    resolved_path = path.resolve()
    try:
        return resolved_path.relative_to(resolved_out_dir).as_posix()
    except ValueError as exc:
        raise ValueError(f"Minimal workflow path must be under out_dir: {resolved_path}") from exc


def _artifact_ids(manifest: MinimalArtifactManifestV1) -> set[str]:
    return {artifact["artifact_id"] for artifact in manifest["artifacts"]}


def _route_available(metadata: dict[str, Any] | None) -> bool:
    return metadata is not None and metadata.get("route_runtime_available") is True


def build_minimal_workflow_step_result_v1(
    spec: MinimalWorkflowStepResultBuildSpecV1,
) -> MinimalWorkflowStepResultV1:
    status = spec.status
    warnings = list(spec.warnings)
    if (
        spec.step_kind == "route"
        and spec.status == "succeeded"
        and not _route_available(spec.metadata)
    ):
        status = "skipped"
        if ROUTE_UNAVAILABLE_WARNING not in warnings:
            warnings.append(ROUTE_UNAVAILABLE_WARNING)
    payload: MinimalWorkflowStepResultV1 = {
        "schema_version": MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION,
        "step_id": spec.step_id,
        "step_kind": spec.step_kind,
        "flow_kind": spec.flow_kind,
        "status": status,
        "depends_on": list(spec.depends_on),
        "input_refs": list(spec.input_refs),
        "output_refs": list(spec.output_refs),
        "artifact_refs": list(spec.artifact_refs),
        "evidence_refs": list(spec.evidence_refs),
        "output_policy": spec.output_policy,
        "failure_policy": spec.failure_policy,
        "warnings": warnings,
        "errors": list(spec.errors),
    }
    if spec.metadata is not None:
        payload["metadata"] = dict(spec.metadata)
    return validate_minimal_workflow_step_result_v1(payload)


def build_minimal_workflow_run_for_local_spine_v1(
    *,
    out_dir: Path,
    workflow_id: str,
    workflow_run_id: str,
    task_id: str,
    status: MinimalWorkflowRunStatusV1,
    profile: MinimalArtifactProfileV1,
    artifact_manifest_path: Path,
    artifact_manifest: Mapping[str, object],
    steps: Sequence[MinimalWorkflowStepResultBuildSpecV1],
    created_at_utc: str = "unknown",
    completed_at_utc: str | None = None,
    evidence_graph_ref: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> MinimalWorkflowRunV1:
    validated_manifest = validate_minimal_artifact_manifest_v1(artifact_manifest)
    if validated_manifest["run_id"] != workflow_run_id:
        raise ValueError("Minimal workflow run_id must match artifact manifest run_id")
    if validated_manifest["task_id"] != task_id:
        raise ValueError("Minimal workflow task_id must match artifact manifest task_id")
    if validated_manifest["profile"] != profile:
        raise ValueError("Minimal workflow profile must match artifact manifest profile")

    registered_artifact_ids = _artifact_ids(validated_manifest)
    step_results = [build_minimal_workflow_step_result_v1(spec) for spec in steps]
    for step in step_results:
        unknown_artifact_refs = set(step["artifact_refs"]) - registered_artifact_ids
        if unknown_artifact_refs:
            raise ValueError("Minimal workflow artifact_refs must exist in artifact_manifest")
        unknown_evidence_refs = set(step["evidence_refs"]) - registered_artifact_ids
        if unknown_evidence_refs:
            raise ValueError("Minimal workflow evidence_refs must exist in artifact_manifest")

    run: MinimalWorkflowRunV1 = {
        "schema_version": MINIMAL_WORKFLOW_RUNTIME_SCHEMA_VERSION,
        "run_kind": MINIMAL_WORKFLOW_RUN_KIND,
        "workflow_id": workflow_id,
        "workflow_run_id": workflow_run_id,
        "task_id": task_id,
        "status": status,
        "profile": profile,
        "artifact_manifest_ref": _normalize_relative_path(
            out_dir=out_dir,
            path=artifact_manifest_path,
        ),
        "evidence_graph_ref": evidence_graph_ref,
        "steps": step_results,
        "workflow_run_sha256": None,
        "created_at_utc": created_at_utc,
        "completed_at_utc": completed_at_utc,
    }
    if metadata is not None:
        run["metadata"] = dict(metadata)
    run["workflow_run_sha256"] = compute_minimal_workflow_run_sha256_v1(run)
    return validate_minimal_workflow_run_v1(run)


def build_minimal_workflow_run_from_spec_v1(
    spec: MinimalWorkflowSpecV1,
) -> MinimalWorkflowRunV1:
    return build_minimal_workflow_run_for_local_spine_v1(
        out_dir=spec.out_dir,
        workflow_id=spec.workflow_id,
        workflow_run_id=spec.workflow_run_id,
        task_id=spec.task_id,
        status=spec.status,
        profile=spec.profile,
        artifact_manifest_path=spec.artifact_manifest_path,
        artifact_manifest=spec.artifact_manifest,
        steps=spec.steps,
        created_at_utc=spec.created_at_utc,
        completed_at_utc=spec.completed_at_utc,
        evidence_graph_ref=spec.evidence_graph_ref,
        metadata=spec.metadata,
    )


def write_minimal_workflow_run_for_local_spine_v1(
    *,
    out_dir: Path,
    workflow_id: str,
    workflow_run_id: str,
    task_id: str,
    status: MinimalWorkflowRunStatusV1,
    profile: MinimalArtifactProfileV1,
    artifact_manifest_path: Path,
    artifact_manifest: Mapping[str, object],
    steps: Sequence[MinimalWorkflowStepResultBuildSpecV1],
    created_at_utc: str = "unknown",
    completed_at_utc: str | None = None,
    evidence_graph_ref: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> Path:
    run = build_minimal_workflow_run_for_local_spine_v1(
        out_dir=out_dir,
        workflow_id=workflow_id,
        workflow_run_id=workflow_run_id,
        task_id=task_id,
        status=status,
        profile=profile,
        artifact_manifest_path=artifact_manifest_path,
        artifact_manifest=artifact_manifest,
        steps=steps,
        created_at_utc=created_at_utc,
        completed_at_utc=completed_at_utc,
        evidence_graph_ref=evidence_graph_ref,
        metadata=metadata,
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / MINIMAL_WORKFLOW_RUN_FILENAME
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(
        canonical_minimal_workflow_run_json_v1(
            cast("Mapping[str, object]", run),
            pretty=True,
        ),
        encoding="utf-8",
    )
    tmp_path.replace(path)
    return path


def write_minimal_workflow_run_from_spec_v1(spec: MinimalWorkflowSpecV1) -> Path:
    return write_minimal_workflow_run_for_local_spine_v1(
        out_dir=spec.out_dir,
        workflow_id=spec.workflow_id,
        workflow_run_id=spec.workflow_run_id,
        task_id=spec.task_id,
        status=spec.status,
        profile=spec.profile,
        artifact_manifest_path=spec.artifact_manifest_path,
        artifact_manifest=spec.artifact_manifest,
        steps=spec.steps,
        created_at_utc=spec.created_at_utc,
        completed_at_utc=spec.completed_at_utc,
        evidence_graph_ref=spec.evidence_graph_ref,
        metadata=spec.metadata,
    )


__all__ = [
    "MINIMAL_WORKFLOW_RUN_FILENAME",
    "MinimalWorkflowSpecV1",
    "MinimalWorkflowStepResultBuildSpecV1",
    "build_minimal_workflow_run_from_spec_v1",
    "build_minimal_workflow_run_for_local_spine_v1",
    "build_minimal_workflow_step_result_v1",
    "write_minimal_workflow_run_from_spec_v1",
    "write_minimal_workflow_run_for_local_spine_v1",
]
