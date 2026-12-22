from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from it_stream.artifacts import load_it_checkpoint
from zephyr_core.contracts.v2.artifact_manifest import (
    MinimalArtifactManifestV1,
    MinimalArtifactSourceRefV1,
    validate_minimal_artifact_manifest_v1,
    validate_minimal_artifact_source_ref_v1,
)
from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    MinimalWorkflowRunV1,
    validate_minimal_workflow_run_v1,
)
from zephyr_core.contracts.v2.route_decision import (
    MinimalRouteDecisionV1,
    canonical_minimal_route_decision_json_v1,
    validate_minimal_route_decision_v1,
)
from zephyr_ingest._internal.artifact_manifest import (
    MINIMAL_ARTIFACT_MANIFEST_FILENAME,
    MinimalArtifactManifestBuildSpecV1,
    write_minimal_artifact_manifest_for_local_run_v1,
)
from zephyr_ingest._internal.delivery_local_spine import (
    IngestLocalDeliveryEvidenceSpecV1,
    build_ingest_local_deliver_step_result_v1,
    build_ingest_local_delivery_artifact_specs_v1,
    inspect_ingest_local_delivery_evidence_v1,
)
from zephyr_ingest._internal.minimal_workflow_runtime import (
    MINIMAL_WORKFLOW_RUN_FILENAME,
    MinimalWorkflowStepResultBuildSpecV1,
    write_minimal_workflow_run_for_local_spine_v1,
)
from zephyr_ingest._internal.route_decision import (
    MINIMAL_ROUTE_DECISION_FILENAME,
    MinimalRouteDecisionBuildSpecV1,
    MinimalRouteDecisionSourceIdentityBuildSpecV1,
    build_minimal_route_decision_from_source_identity_v1,
    build_route_step_result_for_minimal_route_decision_v1,
    write_minimal_route_decision_for_local_spine_v1,
)

IT_LOCAL_SPINE_ARTIFACT_KINDS: tuple[str, ...] = (
    "route_decision",
    "it_records",
    "it_checkpoint",
    "run_meta",
    "it_logs",
    "delivery_receipt",
    "usage_record",
    "runtime_status",
    "workflow_run",
)

_FORBIDDEN_IT_LOCAL_SPINE_OUTPUTS: tuple[str, ...] = (
    "elements.json",
    "normalized.txt",
    "package_manifest.json",
)


@dataclass(frozen=True, slots=True)
class ItLocalSpineBuildSpecV1:
    out_dir: Path
    run_id: str
    task_id: str
    workflow_id: str
    workflow_run_id: str
    source_ref: Mapping[str, object]
    source_identity: Mapping[str, object] | None = None
    source_identity_ref: str | None = None
    source_identity_sha256: str | None = None
    created_at_utc: str = "unknown"
    completed_at_utc: str | None = None
    include_workflow_run: bool = True
    validate_checkpoint: bool = True


@dataclass(frozen=True, slots=True)
class ItLocalSpineBuildResultV1:
    route_decision_path: Path
    artifact_manifest_path: Path
    workflow_run_path: Path | None
    route_decision: MinimalRouteDecisionV1
    artifact_manifest: MinimalArtifactManifestV1
    workflow_run: MinimalWorkflowRunV1 | None
    artifact_id_by_kind: dict[str, str]
    checkpoint_validation_status: str


def _read_json_mapping(path: Path) -> Mapping[str, object]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object at {path}")
    return cast("Mapping[str, object]", payload)


def _artifact_ids_by_kind(manifest: MinimalArtifactManifestV1) -> dict[str, str]:
    return {
        artifact["artifact_kind"]: artifact["artifact_id"] for artifact in manifest["artifacts"]
    }


def _source_ref_id(source_ref: MinimalArtifactSourceRefV1) -> str:
    source_id = source_ref["source_id"]
    if not isinstance(source_id, str) or source_id.strip() == "":
        raise ValueError("IT local spine source_id must be non-empty")
    return source_id


def _write_route_decision_payload(*, out_dir: Path, decision: MinimalRouteDecisionV1) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / MINIMAL_ROUTE_DECISION_FILENAME
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(
        canonical_minimal_route_decision_json_v1(
            cast("Mapping[str, object]", decision),
            pretty=True,
        ),
        encoding="utf-8",
    )
    tmp_path.replace(path)
    return path


def _route_input_refs(
    *,
    source_id: str,
    source_identity_ref: str | None,
) -> tuple[str, ...]:
    if source_identity_ref is not None and source_identity_ref.strip() != "":
        return (source_identity_ref,)
    return (source_id,)


def _step_result_to_build_spec(
    step: Mapping[str, object],
) -> MinimalWorkflowStepResultBuildSpecV1:
    return MinimalWorkflowStepResultBuildSpecV1(
        step_id=cast("str", step["step_id"]),
        step_kind=cast("Any", step["step_kind"]),
        status=cast("Any", step["status"]),
        flow_kind=cast("Any", step["flow_kind"]),
        depends_on=tuple(cast("list[str]", step["depends_on"])),
        input_refs=tuple(cast("list[str]", step["input_refs"])),
        output_refs=tuple(cast("list[str]", step["output_refs"])),
        artifact_refs=tuple(cast("list[str]", step["artifact_refs"])),
        evidence_refs=tuple(cast("list[str]", step["evidence_refs"])),
        output_policy=cast("str | None", step["output_policy"]),
        failure_policy=cast("str | None", step["failure_policy"]),
        warnings=tuple(cast("list[str]", step["warnings"])),
        errors=tuple(cast("list[str]", step["errors"])),
        metadata=cast("dict[str, Any] | None", step.get("metadata")),
    )


def _validate_spec_compatibility(spec: ItLocalSpineBuildSpecV1) -> None:
    if spec.include_workflow_run and spec.run_id != spec.workflow_run_id:
        raise ValueError("IT local spine run_id must match workflow_run_id")


def _reject_contaminating_outputs(out_dir: Path) -> None:
    for filename in _FORBIDDEN_IT_LOCAL_SPINE_OUTPUTS:
        if (out_dir / filename).exists():
            raise ValueError(f"IT local spine contamination detected: forbidden output {filename}")


def _validate_checkpoint_artifact(spec: ItLocalSpineBuildSpecV1) -> str:
    if not spec.validate_checkpoint:
        return "skipped"
    checkpoint = load_it_checkpoint(path=spec.out_dir / "checkpoint.json")
    if checkpoint.flow_kind != "it":
        raise ValueError("IT local spine checkpoint flow_kind must be it")
    return "supported"


def build_it_local_cursor_artifact_specs_v1(
    spec: ItLocalSpineBuildSpecV1,
) -> tuple[MinimalArtifactManifestBuildSpecV1, ...]:
    out_dir = spec.out_dir
    artifact_specs = [
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / MINIMAL_ROUTE_DECISION_FILENAME,
            artifact_kind="route_decision",
            visibility="operator",
            producer="zephyr-ingest",
            media_type="application/json",
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / "records.jsonl",
            artifact_kind="it_records",
            visibility="operator",
            producer="it-stream",
            media_type="application/x-ndjson",
        ),
        MinimalArtifactManifestBuildSpecV1(
            path=out_dir / "checkpoint.json",
            artifact_kind="it_checkpoint",
            visibility="internal",
            producer="it-stream",
            media_type="application/json",
        ),
    ]
    optional_specs = (("logs.jsonl", "it_logs", "internal", "application/x-ndjson"),)
    for filename, artifact_kind, visibility, media_type in optional_specs:
        path = out_dir / filename
        if path.exists():
            artifact_specs.append(
                MinimalArtifactManifestBuildSpecV1(
                    path=path,
                    artifact_kind=artifact_kind,
                    visibility=cast("Any", visibility),
                    producer="zephyr-ingest" if artifact_kind != "it_logs" else "it-stream",
                    required=False,
                    media_type=media_type,
                )
            )
    runtime_status_path = out_dir / "runtime_status.json"
    if runtime_status_path.exists():
        artifact_specs.append(
            MinimalArtifactManifestBuildSpecV1(
                path=runtime_status_path,
                artifact_kind="runtime_status",
                visibility="evidence",
                producer="zephyr-ingest",
                required=False,
                media_type="application/json",
            )
        )
    artifact_specs.extend(
        build_ingest_local_delivery_artifact_specs_v1(
            IngestLocalDeliveryEvidenceSpecV1(
                out_dir=out_dir,
                upstream_step_id="it",
                require_run_meta=True,
                created_at_utc=spec.created_at_utc,
            )
        )
    )
    if spec.include_workflow_run:
        artifact_specs.append(
            MinimalArtifactManifestBuildSpecV1(
                path=out_dir / MINIMAL_WORKFLOW_RUN_FILENAME,
                artifact_kind="workflow_run",
                visibility="operator",
                producer="zephyr-ingest",
                required=False,
                media_type="application/json",
            )
        )
    return tuple(artifact_specs)


def _write_route_decision(spec: ItLocalSpineBuildSpecV1) -> tuple[Path, MinimalRouteDecisionV1]:
    source_ref = validate_minimal_artifact_source_ref_v1(spec.source_ref)
    source_id = _source_ref_id(source_ref)
    if spec.source_identity is not None:
        decision = build_minimal_route_decision_from_source_identity_v1(
            MinimalRouteDecisionSourceIdentityBuildSpecV1(
                run_id=spec.run_id,
                task_id=spec.task_id,
                workflow_id=spec.workflow_id,
                workflow_run_id=spec.workflow_run_id,
                source_identity=spec.source_identity,
                artifact_manifest_ref=MINIMAL_ARTIFACT_MANIFEST_FILENAME,
                created_at_utc=spec.created_at_utc,
                metadata={"profile": "minimal", "helper": "it_local_spine"},
            )
        )
        route_path = _write_route_decision_payload(out_dir=spec.out_dir, decision=decision)
        return route_path, validate_minimal_route_decision_v1(_read_json_mapping(route_path))

    route_path = write_minimal_route_decision_for_local_spine_v1(
        out_dir=spec.out_dir,
        spec=MinimalRouteDecisionBuildSpecV1(
            run_id=spec.run_id,
            task_id=spec.task_id,
            workflow_id=spec.workflow_id,
            workflow_run_id=spec.workflow_run_id,
            decision_status="selected",
            selected_flow_kind="it",
            candidate_flow_kinds=("it", "uns"),
            decision_reason="local source contract selected IT local cursor slice",
            route_runtime_available=True,
            source_ref=source_id,
            source_identity_ref=spec.source_identity_ref,
            source_identity_sha256=spec.source_identity_sha256,
            artifact_manifest_ref=MINIMAL_ARTIFACT_MANIFEST_FILENAME,
            input_refs=_route_input_refs(
                source_id=source_id,
                source_identity_ref=spec.source_identity_ref,
            ),
            evidence_refs=(MINIMAL_ARTIFACT_MANIFEST_FILENAME,),
            created_at_utc=spec.created_at_utc,
            metadata={"profile": "minimal", "helper": "it_local_spine"},
        ),
    )
    decision = validate_minimal_route_decision_v1(_read_json_mapping(route_path))
    return route_path, decision


def _write_manifest(
    spec: ItLocalSpineBuildSpecV1,
) -> tuple[Path, MinimalArtifactManifestV1]:
    manifest_path = write_minimal_artifact_manifest_for_local_run_v1(
        out_dir=spec.out_dir,
        run_id=spec.run_id,
        task_id=spec.task_id,
        profile="minimal",
        source_ref=spec.source_ref,
        artifacts=build_it_local_cursor_artifact_specs_v1(spec),
        flow_kind="it",
        created_at_utc=spec.created_at_utc,
        metadata={"helper": "it_local_spine"},
    )
    manifest = validate_minimal_artifact_manifest_v1(_read_json_mapping(manifest_path))
    return manifest_path, manifest


def write_it_local_cursor_workflow_run_for_local_spine_v1(
    *,
    spec: ItLocalSpineBuildSpecV1,
    route_decision: Mapping[str, object],
    artifact_manifest_path: Path,
    artifact_manifest: Mapping[str, object],
) -> tuple[Path, MinimalWorkflowRunV1]:
    manifest = validate_minimal_artifact_manifest_v1(artifact_manifest)
    artifact_id_by_kind = _artifact_ids_by_kind(manifest)
    route_step = build_route_step_result_for_minimal_route_decision_v1(
        route_decision=route_decision,
        route_decision_artifact_ref=artifact_id_by_kind["route_decision"],
    )
    route_step_payload = dict(route_step)
    route_step_payload["evidence_refs"] = []
    source_ref = validate_minimal_artifact_source_ref_v1(spec.source_ref)
    steps = [
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="source",
            step_kind="source",
            status="succeeded",
            output_refs=tuple(
                _route_input_refs(
                    source_id=_source_ref_id(source_ref),
                    source_identity_ref=spec.source_identity_ref,
                )
            ),
            artifact_refs=(artifact_id_by_kind["run_meta"],),
            output_policy="minimal",
        ),
        _step_result_to_build_spec(route_step_payload),
        MinimalWorkflowStepResultBuildSpecV1(
            step_id="it",
            step_kind="it",
            status="succeeded",
            flow_kind="it",
            depends_on=("route",),
            artifact_refs=(
                artifact_id_by_kind["it_records"],
                artifact_id_by_kind["it_checkpoint"],
            ),
            evidence_refs=(
                (artifact_id_by_kind["it_logs"],) if "it_logs" in artifact_id_by_kind else ()
            ),
            output_policy="minimal",
        ),
    ]
    delivery_evidence_spec = IngestLocalDeliveryEvidenceSpecV1(
        out_dir=spec.out_dir,
        upstream_step_id="it",
        require_run_meta=True,
        created_at_utc=spec.created_at_utc,
    )
    deliver_step = build_ingest_local_deliver_step_result_v1(
        spec=delivery_evidence_spec,
        evidence=inspect_ingest_local_delivery_evidence_v1(delivery_evidence_spec),
        artifact_id_by_kind=artifact_id_by_kind,
    )
    if deliver_step is not None:
        steps.append(deliver_step)

    workflow_path = write_minimal_workflow_run_for_local_spine_v1(
        out_dir=spec.out_dir,
        workflow_id=spec.workflow_id,
        workflow_run_id=spec.workflow_run_id,
        task_id=spec.task_id,
        status="succeeded",
        profile="minimal",
        artifact_manifest_path=artifact_manifest_path,
        artifact_manifest=manifest,
        steps=tuple(steps),
        created_at_utc=spec.created_at_utc,
        completed_at_utc=spec.completed_at_utc,
        metadata={"helper": "it_local_spine"},
    )
    return workflow_path, validate_minimal_workflow_run_v1(_read_json_mapping(workflow_path))


def write_it_local_cursor_manifest_for_local_spine_v1(
    spec: ItLocalSpineBuildSpecV1,
) -> ItLocalSpineBuildResultV1:
    _validate_spec_compatibility(spec)
    _reject_contaminating_outputs(spec.out_dir)
    checkpoint_validation_status = _validate_checkpoint_artifact(spec)
    route_path, route_decision = _write_route_decision(spec)
    manifest_path, manifest = _write_manifest(spec)
    workflow_path: Path | None = None
    workflow_run: MinimalWorkflowRunV1 | None = None
    if spec.include_workflow_run:
        workflow_path, workflow_run = write_it_local_cursor_workflow_run_for_local_spine_v1(
            spec=spec,
            route_decision=route_decision,
            artifact_manifest_path=manifest_path,
            artifact_manifest=manifest,
        )
        manifest_path, manifest = _write_manifest(spec)
    return ItLocalSpineBuildResultV1(
        route_decision_path=route_path,
        artifact_manifest_path=manifest_path,
        workflow_run_path=workflow_path,
        route_decision=route_decision,
        artifact_manifest=manifest,
        workflow_run=workflow_run,
        artifact_id_by_kind=_artifact_ids_by_kind(manifest),
        checkpoint_validation_status=checkpoint_validation_status,
    )


__all__ = [
    "IT_LOCAL_SPINE_ARTIFACT_KINDS",
    "ItLocalSpineBuildResultV1",
    "ItLocalSpineBuildSpecV1",
    "build_it_local_cursor_artifact_specs_v1",
    "write_it_local_cursor_manifest_for_local_spine_v1",
    "write_it_local_cursor_workflow_run_for_local_spine_v1",
]
