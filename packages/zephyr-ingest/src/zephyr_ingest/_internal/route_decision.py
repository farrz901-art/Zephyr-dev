from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, cast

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
from zephyr_core.contracts.v2.source_identity_contracts import (
    SourceIdentitySetV1,
    sha256_source_identity_set_v1,
    validate_source_identity_set_v1,
)
from zephyr_ingest.source_contracts import (
    LOCAL_JSON_FILE_SOURCE_CONTRACT_ID,
    LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID,
)

MINIMAL_ROUTE_DECISION_FILENAME = "route_decision.min.json"
_CANDIDATE_FLOW_KINDS: Final[tuple[MinimalRouteDecisionFlowKindV1, ...]] = ("it", "uns")


@dataclass(frozen=True, slots=True)
class _LocalRouteSelection:
    flow_kind: MinimalRouteDecisionFlowKindV1
    selected_step_kind: str
    decision_reason: str


_LOCAL_ROUTE_SELECTION_BY_CONTRACT: Final[dict[str, _LocalRouteSelection]] = {
    LOCAL_TEXT_FILE_SOURCE_CONTRACT_ID: _LocalRouteSelection(
        flow_kind="uns",
        selected_step_kind="uns_local_document_partition",
        decision_reason="local text or markdown source contract selected UNS local document step",
    ),
    LOCAL_JSON_FILE_SOURCE_CONTRACT_ID: _LocalRouteSelection(
        flow_kind="it",
        selected_step_kind="it_local_cursor_read",
        decision_reason="local JSON source contract selected IT local structured step",
    ),
}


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


@dataclass(frozen=True, slots=True)
class MinimalRouteDecisionSourceIdentityBuildSpecV1:
    run_id: str
    task_id: str
    source_identity: Mapping[str, object]
    created_at_utc: str
    workflow_id: str | None = None
    workflow_run_id: str | None = None
    route_decision_id: str | None = None
    artifact_manifest_ref: str | None = None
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


def _source_identity_ref(identity: SourceIdentitySetV1, identity_sha256: str) -> str:
    return f"source_identity:{identity['source']['source_ref']}:{identity_sha256[:16]}"


def _local_route_selection(identity: SourceIdentitySetV1) -> _LocalRouteSelection:
    source = identity["source"]
    if source["source_system_kind"] != "filesystem":
        raise ValueError("P1-G04 route decision supports only local filesystem source identity")
    source_contract_id = source.get("source_contract_id")
    if not isinstance(source_contract_id, str):
        raise ValueError("P1-G04 route decision requires a local source contract id")
    selection = _LOCAL_ROUTE_SELECTION_BY_CONTRACT.get(source_contract_id)
    if selection is None:
        raise ValueError(
            "P1-G04 route decision supports only local text/markdown and local JSON contracts"
        )
    if source["flow_kind"] != selection.flow_kind:
        raise ValueError("P1-G04 route decision source flow kind must match local contract")
    return selection


def _rejected_high_risk_routes(
    *, selected_flow_kind: MinimalRouteDecisionFlowKindV1
) -> list[dict[str, str]]:
    opposite_local_route = (
        "it_local_structured_step" if selected_flow_kind == "uns" else "uns_local_document_step"
    )
    return [
        {
            "route_key": opposite_local_route,
            "reason": "local source contract selects the other local flow",
            "status": "rejected",
        },
        {
            "route_key": "ocr_vlm_provider_enrichment",
            "reason": "P1-G04 forbids provider, OCR, and VLM route selection",
            "status": "rejected",
        },
        {
            "route_key": "scheduler_api_or_external_connector",
            "reason": "P1-G04 is helper-level route evidence, not scheduler or connector work",
            "status": "rejected",
        },
    ]


def _route_metadata_for_source_identity(
    *,
    selection: _LocalRouteSelection,
    identity: SourceIdentitySetV1,
    extra_metadata: dict[str, Any] | None,
) -> dict[str, Any]:
    source = identity["source"]
    metadata: dict[str, Any] = {
        "route_evidence_scope": "operator_internal_manifest_compatible",
        "selected_step_kind": selection.selected_step_kind,
        "source_contract_id": source.get("source_contract_id"),
        "source_spec_id": source.get("source_spec_id"),
        "rejected_routes": _rejected_high_risk_routes(
            selected_flow_kind=selection.flow_kind,
        ),
        "delivery_boundary": "ingest_delivery_after_route",
    }
    if extra_metadata is not None:
        metadata.update(extra_metadata)
    return metadata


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


def build_minimal_route_decision_from_source_identity_v1(
    spec: MinimalRouteDecisionSourceIdentityBuildSpecV1,
) -> MinimalRouteDecisionV1:
    identity = validate_source_identity_set_v1(spec.source_identity)
    identity_sha256 = sha256_source_identity_set_v1(cast("Mapping[str, object]", identity))
    source_ref = identity["source"]["source_ref"]
    source_identity_ref = _source_identity_ref(identity, identity_sha256)
    selection = _local_route_selection(identity)
    evidence_refs = (
        (spec.artifact_manifest_ref,) if spec.artifact_manifest_ref is not None else ()
    ) + spec.evidence_refs
    return build_minimal_route_decision_for_local_spine_v1(
        MinimalRouteDecisionBuildSpecV1(
            run_id=spec.run_id,
            task_id=spec.task_id,
            workflow_id=spec.workflow_id,
            workflow_run_id=spec.workflow_run_id,
            route_decision_id=spec.route_decision_id,
            decision_status="selected",
            selected_flow_kind=selection.flow_kind,
            candidate_flow_kinds=_CANDIDATE_FLOW_KINDS,
            decision_reason=selection.decision_reason,
            route_runtime_available=True,
            source_ref=source_ref,
            source_identity_ref=source_identity_ref,
            source_identity_sha256=identity_sha256,
            artifact_manifest_ref=spec.artifact_manifest_ref,
            input_refs=(source_ref, source_identity_ref),
            evidence_refs=evidence_refs,
            created_at_utc=spec.created_at_utc,
            metadata=_route_metadata_for_source_identity(
                selection=selection,
                identity=identity,
                extra_metadata=spec.metadata,
            ),
        )
    )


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
    "MinimalRouteDecisionSourceIdentityBuildSpecV1",
    "build_minimal_route_decision_from_source_identity_v1",
    "build_minimal_route_decision_for_local_spine_v1",
    "build_route_step_result_for_minimal_route_decision_v1",
    "write_minimal_route_decision_for_local_spine_v1",
]
