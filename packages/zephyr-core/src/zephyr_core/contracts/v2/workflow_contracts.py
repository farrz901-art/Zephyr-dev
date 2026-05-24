from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal, NotRequired, TypedDict, TypeGuard, cast

from zephyr_core.contracts.v2.planning_contracts import (
    PlanningDiagnosticV1,
    validate_planning_diagnostic_v1,
)
from zephyr_core.contracts.v2.runtime_readiness_contracts import (
    RuntimeReadinessSummaryV1,
    validate_runtime_readiness_summary_v1,
)

WORKFLOW_CONTRACT_SCHEMA_VERSION: Literal[1] = 1
WorkflowNodeTypeV1 = Literal["source", "module", "destination"]
WorkflowLaneKindV1 = Literal["uns", "it", "vector", "custom"]
WorkflowSeverityV1 = Literal["info", "warning", "error"]


class WorkflowNodeV1(TypedDict):
    schema_version: Literal[1]
    node_id: str
    node_type: WorkflowNodeTypeV1
    lane_id: str
    ref: str
    display_name: str | None
    metadata: NotRequired[dict[str, Any]]


class WorkflowEdgeV1(TypedDict):
    schema_version: Literal[1]
    edge_id: str
    from_node_id: str
    to_node_id: str
    lane_id: str
    metadata: NotRequired[dict[str, Any]]


class WorkflowLaneV1(TypedDict):
    schema_version: Literal[1]
    lane_id: str
    lane_kind: WorkflowLaneKindV1
    display_name: str | None
    required: bool
    allow_auto_insert: bool
    allow_future_modules: bool
    nodes: list[WorkflowNodeV1]
    edges: list[WorkflowEdgeV1]
    metadata: NotRequired[dict[str, Any]]


class WorkflowPlanInputV1(TypedDict):
    schema_version: Literal[1]
    workflow_id: str
    lanes: list[WorkflowLaneV1]
    metadata: NotRequired[dict[str, Any]]


class WorkflowLaneDiagnosticV1(TypedDict):
    schema_version: Literal[1]
    lane_id: str
    lane_kind: str
    required: bool
    source_artifact_kind: str | None
    selected_modules: list[str]
    destination_id: str | None
    planning_diagnostic: PlanningDiagnosticV1 | None
    graph_errors: list[str]
    ok: bool
    contract_path_reachable: bool
    module_runtime_ready: NotRequired[bool]
    destination_runtime_ready: NotRequired[bool]
    runtime_ready: bool
    destination_accepted: bool
    final_output: str | None
    future_modules_required: list[str]
    unimplemented_modules: list[str]
    runtime_ready_modules: list[str]
    not_runtime_ready_modules: list[str]
    missing_runtime_contracts: list[str]
    runtime_readiness: RuntimeReadinessSummaryV1
    message: str
    severity: WorkflowSeverityV1


class WorkflowPlanDiagnosticV1(TypedDict):
    schema_version: Literal[1]
    workflow_id: str
    ok: bool
    workflow_contract_path_reachable: bool
    module_runtime_ready: NotRequired[bool]
    destination_runtime_ready: NotRequired[bool]
    workflow_runtime_ready: bool
    required_lane_count: int
    optional_lane_count: int
    lane_diagnostics: list[WorkflowLaneDiagnosticV1]
    runtime_readiness_summary: RuntimeReadinessSummaryV1
    graph_errors: list[str]
    hidden_compensation_allowed: bool
    message: str
    severity: WorkflowSeverityV1
    notes: NotRequired[dict[str, Any]]


def _require_str(payload: Mapping[str, object], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str):
        raise TypeError(f"Workflow contract field '{key}' must be a string")
    return value


def _require_bool(payload: Mapping[str, object], key: str) -> bool:
    value = payload.get(key)
    if not isinstance(value, bool):
        raise TypeError(f"Workflow contract field '{key}' must be a boolean")
    return value


def _require_optional_str(payload: Mapping[str, object], key: str) -> str | None:
    value = payload.get(key)
    if value is not None and not isinstance(value, str):
        raise TypeError(f"Workflow contract field '{key}' must be a string or null")
    return value


def _require_int(payload: Mapping[str, object], key: str) -> int:
    value = payload.get(key)
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"Workflow contract field '{key}' must be an integer")
    return value


def _require_str_list(payload: Mapping[str, object], key: str) -> list[str]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Workflow contract field '{key}' must be a list")
    values: list[str] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, str):
            raise TypeError(f"Workflow contract field '{key}' entries must be strings")
        values.append(item)
    return values


def _require_mapping_list(payload: Mapping[str, object], key: str) -> list[Mapping[str, object]]:
    raw_value = payload.get(key)
    if not isinstance(raw_value, list):
        raise TypeError(f"Workflow contract field '{key}' must be a list")
    values: list[Mapping[str, object]] = []
    for item in cast("list[object]", raw_value):
        if not isinstance(item, Mapping):
            raise TypeError(f"Workflow contract field '{key}' entries must be objects")
        values.append(cast("Mapping[str, object]", item))
    return values


def _is_workflow_node_type_v1(value: object) -> TypeGuard[WorkflowNodeTypeV1]:
    return value in ("source", "module", "destination")


def _is_workflow_lane_kind_v1(value: object) -> TypeGuard[WorkflowLaneKindV1]:
    return value in ("uns", "it", "vector", "custom")


def _is_workflow_severity_v1(value: object) -> TypeGuard[WorkflowSeverityV1]:
    return value in ("info", "warning", "error")


def validate_workflow_node_v1(payload: Mapping[str, object]) -> WorkflowNodeV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow node schema_version must be 1")
    node_type = payload.get("node_type")
    if not _is_workflow_node_type_v1(node_type):
        raise ValueError("Workflow node_type must be source, module, or destination")
    node: WorkflowNodeV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "node_id": _require_str(payload, "node_id"),
        "node_type": node_type,
        "lane_id": _require_str(payload, "lane_id"),
        "ref": _require_str(payload, "ref"),
        "display_name": _require_optional_str(payload, "display_name"),
    }
    metadata = payload.get("metadata")
    if metadata is not None:
        if not isinstance(metadata, Mapping):
            raise TypeError("Workflow node metadata must be an object")
        node["metadata"] = dict(cast("Mapping[str, Any]", metadata))
    return node


def validate_workflow_edge_v1(payload: Mapping[str, object]) -> WorkflowEdgeV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow edge schema_version must be 1")
    edge: WorkflowEdgeV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "edge_id": _require_str(payload, "edge_id"),
        "from_node_id": _require_str(payload, "from_node_id"),
        "to_node_id": _require_str(payload, "to_node_id"),
        "lane_id": _require_str(payload, "lane_id"),
    }
    metadata = payload.get("metadata")
    if metadata is not None:
        if not isinstance(metadata, Mapping):
            raise TypeError("Workflow edge metadata must be an object")
        edge["metadata"] = dict(cast("Mapping[str, Any]", metadata))
    return edge


def validate_workflow_lane_v1(payload: Mapping[str, object]) -> WorkflowLaneV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow lane schema_version must be 1")
    lane_kind = payload.get("lane_kind")
    if not _is_workflow_lane_kind_v1(lane_kind):
        raise ValueError("Workflow lane_kind must be uns, it, vector, or custom")

    lane_id = _require_str(payload, "lane_id")
    nodes = [
        validate_workflow_node_v1(node_payload)
        for node_payload in _require_mapping_list(payload, "nodes")
    ]
    edges = [
        validate_workflow_edge_v1(edge_payload)
        for edge_payload in _require_mapping_list(payload, "edges")
    ]

    node_ids = [node["node_id"] for node in nodes]
    if len(node_ids) != len(set(node_ids)):
        raise ValueError(f"Workflow lane '{lane_id}' has duplicate node_id values")
    edge_ids = [edge["edge_id"] for edge in edges]
    if len(edge_ids) != len(set(edge_ids)):
        raise ValueError(f"Workflow lane '{lane_id}' has duplicate edge_id values")
    if any(node["lane_id"] != lane_id for node in nodes):
        raise ValueError(f"Workflow lane '{lane_id}' contains a node with mismatched lane_id")
    if any(edge["lane_id"] != lane_id for edge in edges):
        raise ValueError(f"Workflow lane '{lane_id}' contains an edge with mismatched lane_id")

    lane: WorkflowLaneV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "lane_id": lane_id,
        "lane_kind": lane_kind,
        "display_name": _require_optional_str(payload, "display_name"),
        "required": _require_bool(payload, "required"),
        "allow_auto_insert": _require_bool(payload, "allow_auto_insert"),
        "allow_future_modules": _require_bool(payload, "allow_future_modules"),
        "nodes": nodes,
        "edges": edges,
    }
    metadata = payload.get("metadata")
    if metadata is not None:
        if not isinstance(metadata, Mapping):
            raise TypeError("Workflow lane metadata must be an object")
        lane["metadata"] = dict(cast("Mapping[str, Any]", metadata))
    return lane


def validate_workflow_plan_input_v1(payload: Mapping[str, object]) -> WorkflowPlanInputV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow plan input schema_version must be 1")
    lanes = [
        validate_workflow_lane_v1(lane_payload)
        for lane_payload in _require_mapping_list(payload, "lanes")
    ]
    lane_ids = [lane["lane_id"] for lane in lanes]
    if len(lane_ids) != len(set(lane_ids)):
        raise ValueError("Workflow plan input must use unique lane_id values")

    workflow: WorkflowPlanInputV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "workflow_id": _require_str(payload, "workflow_id"),
        "lanes": lanes,
    }
    metadata = payload.get("metadata")
    if metadata is not None:
        if not isinstance(metadata, Mapping):
            raise TypeError("Workflow plan metadata must be an object")
        workflow["metadata"] = dict(cast("Mapping[str, Any]", metadata))
    return workflow


def validate_workflow_lane_diagnostic_v1(
    payload: Mapping[str, object],
) -> WorkflowLaneDiagnosticV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow lane diagnostic schema_version must be 1")
    severity = payload.get("severity")
    if not _is_workflow_severity_v1(severity):
        raise ValueError("Workflow lane diagnostic severity must be info, warning, or error")

    planning_payload = payload.get("planning_diagnostic")
    planning_diagnostic: PlanningDiagnosticV1 | None
    if planning_payload is None:
        planning_diagnostic = None
    else:
        if not isinstance(planning_payload, Mapping):
            raise TypeError(
                "Workflow lane diagnostic planning_diagnostic must be an object or null",
            )
        planning_diagnostic = validate_planning_diagnostic_v1(
            cast("Mapping[str, object]", planning_payload),
        )

    diagnostic: WorkflowLaneDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "lane_id": _require_str(payload, "lane_id"),
        "lane_kind": _require_str(payload, "lane_kind"),
        "required": _require_bool(payload, "required"),
        "source_artifact_kind": _require_optional_str(payload, "source_artifact_kind"),
        "selected_modules": _require_str_list(payload, "selected_modules"),
        "destination_id": _require_optional_str(payload, "destination_id"),
        "planning_diagnostic": planning_diagnostic,
        "graph_errors": _require_str_list(payload, "graph_errors"),
        "ok": _require_bool(payload, "ok"),
        "contract_path_reachable": _require_bool(payload, "contract_path_reachable"),
        "runtime_ready": _require_bool(payload, "runtime_ready"),
        "destination_accepted": _require_bool(payload, "destination_accepted"),
        "final_output": _require_optional_str(payload, "final_output"),
        "future_modules_required": _require_str_list(payload, "future_modules_required"),
        "unimplemented_modules": _require_str_list(payload, "unimplemented_modules"),
        "runtime_ready_modules": _require_str_list(payload, "runtime_ready_modules"),
        "not_runtime_ready_modules": _require_str_list(payload, "not_runtime_ready_modules"),
        "missing_runtime_contracts": _require_str_list(payload, "missing_runtime_contracts"),
        "runtime_readiness": validate_runtime_readiness_summary_v1(
            _require_mapping(payload, "runtime_readiness")
        ),
        "message": _require_str(payload, "message"),
        "severity": severity,
    }
    module_runtime_ready = payload.get("module_runtime_ready")
    if module_runtime_ready is not None:
        if not isinstance(module_runtime_ready, bool):
            raise TypeError("Workflow lane diagnostic module_runtime_ready must be a boolean")
        diagnostic["module_runtime_ready"] = module_runtime_ready
    destination_runtime_ready = payload.get("destination_runtime_ready")
    if destination_runtime_ready is not None:
        if not isinstance(destination_runtime_ready, bool):
            raise TypeError("Workflow lane diagnostic destination_runtime_ready must be a boolean")
        diagnostic["destination_runtime_ready"] = destination_runtime_ready
    if diagnostic["ok"] and (
        not diagnostic["contract_path_reachable"]
        or not diagnostic["runtime_ready"]
        or not diagnostic["destination_accepted"]
    ):
        raise ValueError(
            "Workflow lane diagnostic ok=true requires contract_path_reachable=true, "
            "runtime_ready=true, and destination_accepted=true"
        )
    return diagnostic


def validate_workflow_plan_diagnostic_v1(
    payload: Mapping[str, object],
) -> WorkflowPlanDiagnosticV1:
    schema_version = payload.get("schema_version")
    if schema_version != WORKFLOW_CONTRACT_SCHEMA_VERSION:
        raise ValueError("Workflow plan diagnostic schema_version must be 1")
    severity = payload.get("severity")
    if not _is_workflow_severity_v1(severity):
        raise ValueError("Workflow plan diagnostic severity must be info, warning, or error")

    lane_diagnostics = [
        validate_workflow_lane_diagnostic_v1(lane_payload)
        for lane_payload in _require_mapping_list(payload, "lane_diagnostics")
    ]
    diagnostic: WorkflowPlanDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "workflow_id": _require_str(payload, "workflow_id"),
        "ok": _require_bool(payload, "ok"),
        "workflow_contract_path_reachable": _require_bool(
            payload,
            "workflow_contract_path_reachable",
        ),
        "workflow_runtime_ready": _require_bool(payload, "workflow_runtime_ready"),
        "required_lane_count": _require_int(payload, "required_lane_count"),
        "optional_lane_count": _require_int(payload, "optional_lane_count"),
        "lane_diagnostics": lane_diagnostics,
        "runtime_readiness_summary": validate_runtime_readiness_summary_v1(
            _require_mapping(payload, "runtime_readiness_summary")
        ),
        "graph_errors": _require_str_list(payload, "graph_errors"),
        "hidden_compensation_allowed": _require_bool(payload, "hidden_compensation_allowed"),
        "message": _require_str(payload, "message"),
        "severity": severity,
    }
    module_runtime_ready = payload.get("module_runtime_ready")
    if module_runtime_ready is not None:
        if not isinstance(module_runtime_ready, bool):
            raise TypeError("Workflow plan diagnostic module_runtime_ready must be a boolean")
        diagnostic["module_runtime_ready"] = module_runtime_ready
    destination_runtime_ready = payload.get("destination_runtime_ready")
    if destination_runtime_ready is not None:
        if not isinstance(destination_runtime_ready, bool):
            raise TypeError("Workflow plan diagnostic destination_runtime_ready must be a boolean")
        diagnostic["destination_runtime_ready"] = destination_runtime_ready
    if diagnostic["required_lane_count"] < 0 or diagnostic["optional_lane_count"] < 0:
        raise ValueError("Workflow plan diagnostic lane counts must be non-negative integers")
    notes = payload.get("notes")
    if notes is not None:
        if not isinstance(notes, Mapping):
            raise TypeError("Workflow plan diagnostic notes must be an object")
        diagnostic["notes"] = dict(cast("Mapping[str, Any]", notes))
    if diagnostic["ok"] and (
        not diagnostic["workflow_contract_path_reachable"]
        or not diagnostic["workflow_runtime_ready"]
    ):
        raise ValueError(
            "Workflow plan diagnostic ok=true requires workflow_contract_path_reachable=true "
            "and workflow_runtime_ready=true"
        )
    return diagnostic


def _require_mapping(payload: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = payload.get(key)
    if not isinstance(value, Mapping):
        raise TypeError(f"Workflow contract field '{key}' must be an object")
    return cast("Mapping[str, object]", value)
