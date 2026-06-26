from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2.minimal_workflow_runtime import (
    MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION,
    MinimalWorkflowStepResultV1,
    validate_minimal_workflow_step_result_v1,
)
from zephyr_core.contracts.v2.route_decision import (
    MINIMAL_ROUTE_DECISION_KIND,
    MINIMAL_ROUTE_DECISION_SCHEMA_VERSION,
    MinimalRouteDecisionFlowKindV1,
    MinimalRouteDecisionPolicyV1,
    MinimalRouteDecisionStatusV1,
    MinimalRouteDecisionV1,
    canonical_minimal_route_decision_json_v1,
    compute_minimal_route_decision_sha256_v1,
    validate_minimal_route_decision_v1,
)

MINIMAL_ROUTE_DECISION_FILENAME = "route_decision.min.json"


@dataclass(frozen=True, slots=True)
class MinimalRouteDecisionBuildSpecV1:
    run_id: str
    task_id: str
    decision_status: MinimalRouteDecisionStatusV1
    selected_flow_kind: MinimalRouteDecisionFlowKindV1 | None
    candidate_flow_kinds: tuple[MinimalRouteDecisionFlowKindV1, ...]
    decision_reason: str
    route_runtime_available: bool
    created_at_utc: str
    workflow_id: str | None = None
    workflow_run_id: str | None = None
    route_decision_id: str | None = None
    route_policy: MinimalRouteDecisionPolicyV1 = "local_source_contract_v1"
    source_ref: str | None = None
    source_identity_ref: str | None = None
    source_identity_sha256: str | None = None
    artifact_manifest_ref: str | None = None
    input_refs: tuple[str, ...] = ()
    evidence_refs: tuple[str, ...] = ()
    metadata: dict[str, Any] | None = None


def _stable_route_decision_id(spec: MinimalRouteDecisionBuildSpecV1) -> str:
    material = {
        "artifact_manifest_ref": spec.artifact_manifest_ref,
        "candidate_flow_kinds": list(spec.candidate_flow_kinds),
        "decision_status": spec.decision_status,
        "route_policy": spec.route_policy,
        "run_id": spec.run_id,
        "selected_flow_kind": spec.selected_flow_kind,
        "source_identity_ref": spec.source_identity_ref,
        "source_identity_sha256": spec.source_identity_sha256,
        "source_ref": spec.source_ref,
        "task_id": spec.task_id,
        "workflow_id": spec.workflow_id,
        "workflow_run_id": spec.workflow_run_id,
    }
    body = json.dumps(material, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return f"route_decision_v1_{hashlib.sha256(body.encode('utf-8')).hexdigest()[:16]}"


def build_minimal_route_decision_for_local_spine_v1(
    spec: MinimalRouteDecisionBuildSpecV1,
) -> MinimalRouteDecisionV1:
    decision: MinimalRouteDecisionV1 = {
        "schema_version": MINIMAL_ROUTE_DECISION_SCHEMA_VERSION,
        "decision_kind": MINIMAL_ROUTE_DECISION_KIND,
        "route_decision_id": spec.route_decision_id or _stable_route_decision_id(spec),
        "run_id": spec.run_id,
        "task_id": spec.task_id,
        "workflow_id": spec.workflow_id,
        "workflow_run_id": spec.workflow_run_id,
        "decision_status": spec.decision_status,
        "selected_flow_kind": spec.selected_flow_kind,
        "candidate_flow_kinds": list(spec.candidate_flow_kinds),
        "decision_reason": spec.decision_reason,
        "route_policy": spec.route_policy,
        "route_runtime_available": spec.route_runtime_available,
        "source_ref": spec.source_ref,
        "source_identity_ref": spec.source_identity_ref,
        "source_identity_sha256": spec.source_identity_sha256,
        "artifact_manifest_ref": spec.artifact_manifest_ref,
        "input_refs": list(spec.input_refs),
        "evidence_refs": list(spec.evidence_refs),
        "created_at_utc": spec.created_at_utc,
        "route_decision_sha256": None,
    }
    if spec.metadata is not None:
        decision["metadata"] = dict(spec.metadata)
    decision["route_decision_sha256"] = compute_minimal_route_decision_sha256_v1(decision)
    return validate_minimal_route_decision_v1(decision)


def write_minimal_route_decision_for_local_spine_v1(
    *,
    out_dir: Path,
    spec: MinimalRouteDecisionBuildSpecV1,
) -> Path:
    decision = build_minimal_route_decision_for_local_spine_v1(spec)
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


def build_route_step_result_for_minimal_route_decision_v1(
    *,
    route_decision: Mapping[str, object],
    route_decision_artifact_ref: str,
    step_id: str = "route",
    depends_on: tuple[str, ...] = ("source",),
) -> MinimalWorkflowStepResultV1:
    if route_decision_artifact_ref == "":
        raise ValueError("Route decision artifact ref must be non-empty")
    decision = validate_minimal_route_decision_v1(route_decision)
    if decision["decision_status"] != "selected" or not decision["route_runtime_available"]:
        raise ValueError("Succeeded route step requires a selected available route decision")

    step_payload: dict[str, object] = {
        "schema_version": MINIMAL_WORKFLOW_STEP_RESULT_SCHEMA_VERSION,
        "step_id": step_id,
        "step_kind": "route",
        "flow_kind": None,
        "status": "succeeded",
        "depends_on": list(depends_on),
        "input_refs": list(decision["input_refs"]),
        "output_refs": [f"selected_flow:{decision['selected_flow_kind']}"],
        "artifact_refs": [route_decision_artifact_ref],
        "evidence_refs": list(decision["evidence_refs"]),
        "output_policy": "minimal",
        "failure_policy": None,
        "warnings": [],
        "errors": [],
        "metadata": {
            "route_runtime_available": True,
            "route_decision_id": decision["route_decision_id"],
            "route_decision_ref": route_decision_artifact_ref,
        },
    }
    return validate_minimal_workflow_step_result_v1(step_payload)


__all__ = [
    "MINIMAL_ROUTE_DECISION_FILENAME",
    "MinimalRouteDecisionBuildSpecV1",
    "build_minimal_route_decision_for_local_spine_v1",
    "build_route_step_result_for_minimal_route_decision_v1",
    "write_minimal_route_decision_for_local_spine_v1",
]
