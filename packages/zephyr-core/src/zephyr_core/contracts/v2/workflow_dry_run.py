from __future__ import annotations

from collections.abc import Mapping

from zephyr_core.contracts.v2.artifact_contracts import (
    ArtifactContractV1,
    default_artifact_contract_registry_v1,
)
from zephyr_core.contracts.v2.destination_contracts import (
    DestinationInputContractV1,
    default_destination_input_contract_registry_v1,
)
from zephyr_core.contracts.v2.destination_runtime_contracts import (
    DestinationRuntimeContractV1,
    default_destination_runtime_contract_registry_v1,
)
from zephyr_core.contracts.v2.module_contracts import (
    ModuleIOContractV1,
    default_module_contract_registry_v1,
)
from zephyr_core.contracts.v2.planning_dry_run import dry_run_plan_v1
from zephyr_core.contracts.v2.runtime_readiness_contracts import (
    RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
    ModuleRuntimeReadinessV1,
    RuntimeReadinessSummaryV1,
)
from zephyr_core.contracts.v2.workflow_contracts import (
    WORKFLOW_CONTRACT_SCHEMA_VERSION,
    WorkflowLaneDiagnosticV1,
    WorkflowLaneV1,
    WorkflowPlanDiagnosticV1,
    WorkflowPlanInputV1,
    WorkflowSeverityV1,
    validate_workflow_lane_diagnostic_v1,
    validate_workflow_plan_diagnostic_v1,
    validate_workflow_plan_input_v1,
)


def _artifact_registry(
    registry: Mapping[str, ArtifactContractV1] | None,
) -> dict[str, ArtifactContractV1]:
    return default_artifact_contract_registry_v1() if registry is None else dict(registry)


def _destination_registry(
    registry: Mapping[str, DestinationInputContractV1] | None,
) -> dict[str, DestinationInputContractV1]:
    return default_destination_input_contract_registry_v1() if registry is None else dict(registry)


def _module_registry(
    registry: Mapping[str, ModuleIOContractV1] | None,
) -> dict[str, ModuleIOContractV1]:
    return default_module_contract_registry_v1() if registry is None else dict(registry)


def _destination_runtime_registry(
    registry: Mapping[str, DestinationRuntimeContractV1] | None,
) -> dict[str, DestinationRuntimeContractV1]:
    if registry is None:
        return default_destination_runtime_contract_registry_v1()
    return dict(registry)


def _empty_lane_diagnostic(lane: WorkflowLaneV1) -> WorkflowLaneDiagnosticV1:
    empty_runtime_readiness: RuntimeReadinessSummaryV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": False,
        "contract_path_reachable": False,
        "runtime_ready": False,
        "required_modules": [],
        "runtime_ready_modules": [],
        "unimplemented_modules": [],
        "not_runtime_ready_modules": [],
        "future_modules_required": [],
        "missing_runtime_contracts": [],
        "module_readiness": [],
        "warnings": [],
        "errors": [],
    }
    return {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "lane_id": lane["lane_id"],
        "lane_kind": lane["lane_kind"],
        "required": lane["required"],
        "source_artifact_kind": None,
        "selected_modules": [],
        "destination_id": None,
        "planning_diagnostic": None,
        "graph_errors": [],
        "ok": False,
        "contract_path_reachable": False,
        "runtime_ready": False,
        "destination_accepted": False,
        "final_output": None,
        "future_modules_required": [],
        "unimplemented_modules": [],
        "runtime_ready_modules": [],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": empty_runtime_readiness,
        "message": "",
        "severity": "error",
    }


def _empty_workflow_diagnostic(workflow_id: str) -> WorkflowPlanDiagnosticV1:
    empty_runtime_readiness: RuntimeReadinessSummaryV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": False,
        "contract_path_reachable": False,
        "runtime_ready": False,
        "required_modules": [],
        "runtime_ready_modules": [],
        "unimplemented_modules": [],
        "not_runtime_ready_modules": [],
        "future_modules_required": [],
        "missing_runtime_contracts": [],
        "module_readiness": [],
        "warnings": [],
        "errors": [],
    }
    return {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "workflow_id": workflow_id,
        "ok": False,
        "workflow_contract_path_reachable": False,
        "module_runtime_ready": False,
        "destination_runtime_ready": False,
        "workflow_runtime_ready": False,
        "required_lane_count": 0,
        "optional_lane_count": 0,
        "lane_diagnostics": [],
        "runtime_readiness_summary": empty_runtime_readiness,
        "graph_errors": [],
        "hidden_compensation_allowed": False,
        "message": "",
        "severity": "error",
    }


def _lane_diagnostic_from_graph_errors(
    lane: WorkflowLaneV1,
    *,
    source_artifact_kind: str | None,
    selected_modules: list[str],
    destination_id: str | None,
    graph_errors: list[str],
) -> WorkflowLaneDiagnosticV1:
    diagnostic = _empty_lane_diagnostic(lane)
    diagnostic["source_artifact_kind"] = source_artifact_kind
    diagnostic["selected_modules"] = list(selected_modules)
    diagnostic["destination_id"] = destination_id
    diagnostic["graph_errors"] = list(graph_errors)
    diagnostic["message"] = "; ".join(graph_errors)
    diagnostic["runtime_readiness"]["errors"] = sorted(set(graph_errors))
    return validate_workflow_lane_diagnostic_v1(diagnostic)


def _lane_diagnostic_from_planning(
    lane: WorkflowLaneV1,
    *,
    source_artifact_kind: str,
    selected_modules: list[str],
    destination_id: str,
    module_registry: Mapping[str, ModuleIOContractV1],
    destination_registry: Mapping[str, DestinationInputContractV1],
    artifact_registry: Mapping[str, ArtifactContractV1],
    destination_runtime_registry: Mapping[str, DestinationRuntimeContractV1],
) -> WorkflowLaneDiagnosticV1:
    planning = dry_run_plan_v1(
        source_artifact_kind=source_artifact_kind,
        selected_modules=selected_modules,
        destination_id=destination_id,
        allow_auto_insert=lane["allow_auto_insert"],
        allow_future_modules=lane["allow_future_modules"],
        module_registry=module_registry,
        destination_registry=destination_registry,
        destination_runtime_registry=destination_runtime_registry,
        artifact_registry=artifact_registry,
    )
    diagnostic: WorkflowLaneDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "lane_id": lane["lane_id"],
        "lane_kind": lane["lane_kind"],
        "required": lane["required"],
        "source_artifact_kind": source_artifact_kind,
        "selected_modules": list(selected_modules),
        "destination_id": destination_id,
        "planning_diagnostic": planning,
        "graph_errors": [],
        "ok": planning["ok"],
        "contract_path_reachable": planning["contract_path_reachable"],
        "module_runtime_ready": planning.get("module_runtime_ready", False),
        "destination_runtime_ready": planning.get("destination_runtime_ready", False),
        "runtime_ready": planning["runtime_ready"],
        "destination_accepted": planning["destination_accepted"],
        "final_output": planning["final_output"],
        "future_modules_required": list(planning["future_modules_required"]),
        "unimplemented_modules": list(planning["unimplemented_modules"]),
        "runtime_ready_modules": list(planning["runtime_ready_modules"]),
        "not_runtime_ready_modules": list(planning["not_runtime_ready_modules"]),
        "missing_runtime_contracts": list(planning["missing_runtime_contracts"]),
        "runtime_readiness": planning["runtime_readiness"],
        "message": planning["message"],
        "severity": planning["severity"],
    }
    return validate_workflow_lane_diagnostic_v1(diagnostic)


def _linearize_lane(
    lane: WorkflowLaneV1,
) -> tuple[str | None, list[str], str | None, list[str]]:
    errors: list[str] = []
    nodes_by_id = {node["node_id"]: node for node in lane["nodes"]}
    sources = [node for node in lane["nodes"] if node["node_type"] == "source"]
    destinations = [node for node in lane["nodes"] if node["node_type"] == "destination"]
    if len(sources) != 1:
        errors.append(f"Lane '{lane['lane_id']}' must contain exactly one source node.")
    if len(destinations) != 1:
        errors.append(f"Lane '{lane['lane_id']}' must contain exactly one destination node.")

    incoming: dict[str, list[str]] = {node_id: [] for node_id in nodes_by_id}
    outgoing: dict[str, list[str]] = {node_id: [] for node_id in nodes_by_id}
    for edge in lane["edges"]:
        if edge["from_node_id"] not in nodes_by_id:
            errors.append(
                f"Lane '{lane['lane_id']}' edge '{edge['edge_id']}' references missing "
                f"from_node_id '{edge['from_node_id']}'."
            )
            continue
        if edge["to_node_id"] not in nodes_by_id:
            errors.append(
                f"Lane '{lane['lane_id']}' edge '{edge['edge_id']}' references missing "
                f"to_node_id '{edge['to_node_id']}'."
            )
            continue
        outgoing[edge["from_node_id"]].append(edge["to_node_id"])
        incoming[edge["to_node_id"]].append(edge["from_node_id"])

    for node in lane["nodes"]:
        node_incoming = incoming[node["node_id"]]
        node_outgoing = outgoing[node["node_id"]]
        if len(node_incoming) > 1 or len(node_outgoing) > 1:
            errors.append("WF1 supports linear lane planning only.")
            break

    source_node = sources[0] if len(sources) == 1 else None
    destination_node = destinations[0] if len(destinations) == 1 else None
    if source_node is not None and incoming[source_node["node_id"]]:
        errors.append(
            f"Lane '{lane['lane_id']}' source node '{source_node['node_id']}' must have no "
            "incoming edges."
        )
    if destination_node is not None and outgoing[destination_node["node_id"]]:
        errors.append(
            f"Lane '{lane['lane_id']}' destination node '{destination_node['node_id']}' must have "
            "no outgoing edges."
        )

    if errors or source_node is None or destination_node is None:
        return (
            source_node["ref"] if source_node is not None else None,
            [],
            destination_node["ref"] if destination_node is not None else None,
            errors,
        )

    path_node_ids: list[str] = []
    visited: set[str] = set()
    current_node_id = source_node["node_id"]
    while True:
        if current_node_id in visited:
            errors.append(f"Lane '{lane['lane_id']}' contains a cycle.")
            break
        visited.add(current_node_id)
        path_node_ids.append(current_node_id)
        next_nodes = outgoing[current_node_id]
        if not next_nodes:
            break
        current_node_id = next_nodes[0]

    if not errors and path_node_ids[-1] != destination_node["node_id"]:
        errors.append(
            f"Lane '{lane['lane_id']}' must terminate at destination node "
            f"'{destination_node['node_id']}'."
        )
    if len(visited) != len(lane["nodes"]):
        errors.append(f"Lane '{lane['lane_id']}' contains disconnected or branched nodes.")

    ordered_modules: list[str] = []
    if not errors:
        for node_id in path_node_ids[1:-1]:
            node = nodes_by_id[node_id]
            if node["node_type"] != "module":
                errors.append("WF1 supports linear lane planning only.")
                break
            ordered_modules.append(node["ref"])

    if errors:
        return source_node["ref"], ordered_modules, destination_node["ref"], errors
    return source_node["ref"], ordered_modules, destination_node["ref"], []


def _build_workflow_message(
    *,
    graph_errors: list[str],
    required_lanes: list[WorkflowLaneDiagnosticV1],
    optional_lanes: list[WorkflowLaneDiagnosticV1],
) -> tuple[WorkflowSeverityV1, str, dict[str, object] | None]:
    if graph_errors:
        return "error", "Workflow graph validation failed.", None

    required_unreachable = [lane for lane in required_lanes if not lane["contract_path_reachable"]]
    if required_unreachable:
        lane_ids = ", ".join(lane["lane_id"] for lane in required_unreachable)
        return (
            "error",
            f"At least one required lane is not contractually reachable: {lane_ids}.",
            None,
        )

    required_not_ready = [
        lane
        for lane in required_lanes
        if lane["contract_path_reachable"] and not lane["runtime_ready"]
    ]
    if required_not_ready:
        lane_ids = ", ".join(lane["lane_id"] for lane in required_not_ready)
        return (
            "warning",
            f"At least one required lane is future-reachable but runtime not ready: {lane_ids}.",
            None,
        )

    optional_problem_lanes = [lane for lane in optional_lanes if not lane["ok"]]
    if optional_problem_lanes:
        optional_lane_ids = [lane["lane_id"] for lane in optional_problem_lanes]
        return (
            "warning",
            "All required lanes are runtime-ready; optional lanes did not block workflow ok: "
            f"{', '.join(optional_lane_ids)}.",
            {
                "optional_lanes_non_blocking": True,
                "optional_lane_ids_with_warnings": optional_lane_ids,
            },
        )

    return (
        "info",
        "All required lanes are contractually reachable and runtime-ready.",
        None,
    )


def _aggregate_workflow_runtime_readiness(
    *,
    required_lanes: list[WorkflowLaneDiagnosticV1],
    workflow_contract_path_reachable: bool,
    workflow_runtime_ready: bool,
    module_runtime_ready: bool,
    destination_runtime_ready: bool,
    graph_errors: list[str],
    optional_lanes: list[WorkflowLaneDiagnosticV1],
) -> RuntimeReadinessSummaryV1:
    required_modules = sorted(
        {
            module_id
            for lane in required_lanes
            for module_id in lane["runtime_readiness"]["required_modules"]
        }
    )
    runtime_ready_modules = sorted(
        {
            module_id
            for lane in required_lanes
            for module_id in lane["runtime_readiness"]["runtime_ready_modules"]
        }
    )
    unimplemented_modules = sorted(
        {
            module_id
            for lane in required_lanes
            for module_id in lane["runtime_readiness"]["unimplemented_modules"]
        }
    )
    not_runtime_ready_modules = sorted(
        {
            module_id
            for lane in required_lanes
            for module_id in lane["runtime_readiness"]["not_runtime_ready_modules"]
        }
    )
    future_modules_required = sorted(
        {
            module_id
            for lane in required_lanes
            for module_id in lane["runtime_readiness"]["future_modules_required"]
        }
    )
    missing_runtime_contracts = sorted(
        {
            module_id
            for lane in required_lanes
            for module_id in lane["runtime_readiness"]["missing_runtime_contracts"]
        }
    )
    module_readiness: dict[str, ModuleRuntimeReadinessV1] = {}
    for lane in required_lanes:
        for readiness in lane["runtime_readiness"]["module_readiness"]:
            module_readiness[readiness["module_id"]] = readiness

    warnings = sorted(
        {
            *graph_errors,
            *(
                warning
                for lane in required_lanes
                for warning in lane["runtime_readiness"]["warnings"]
            ),
            *(
                f"optional lane not runtime-ready: {lane['lane_id']}"
                for lane in optional_lanes
                if not lane["runtime_ready"]
            ),
        }
    )
    errors = sorted(
        {
            *graph_errors,
            *(error for lane in required_lanes for error in lane["runtime_readiness"]["errors"]),
        }
    )
    summary: RuntimeReadinessSummaryV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": workflow_contract_path_reachable
        and workflow_runtime_ready
        and module_runtime_ready
        and destination_runtime_ready,
        "contract_path_reachable": workflow_contract_path_reachable,
        "runtime_ready": workflow_runtime_ready,
        "required_modules": required_modules,
        "runtime_ready_modules": runtime_ready_modules,
        "unimplemented_modules": unimplemented_modules,
        "not_runtime_ready_modules": not_runtime_ready_modules,
        "future_modules_required": future_modules_required,
        "missing_runtime_contracts": missing_runtime_contracts,
        "module_readiness": list(module_readiness.values()),
        "warnings": warnings,
        "errors": errors,
    }
    return summary


def dry_run_workflow_plan_v1(
    *,
    workflow: WorkflowPlanInputV1,
    module_registry: Mapping[str, ModuleIOContractV1] | None = None,
    destination_registry: Mapping[str, DestinationInputContractV1] | None = None,
    destination_runtime_registry: Mapping[str, DestinationRuntimeContractV1] | None = None,
    artifact_registry: Mapping[str, ArtifactContractV1] | None = None,
) -> WorkflowPlanDiagnosticV1:
    workflow_id = workflow.get("workflow_id", "<unknown>")
    diagnostic = _empty_workflow_diagnostic(str(workflow_id))

    modules = _module_registry(module_registry)
    destinations = _destination_registry(destination_registry)
    destination_runtimes = _destination_runtime_registry(destination_runtime_registry)
    artifacts = _artifact_registry(artifact_registry)

    try:
        validated_workflow = validate_workflow_plan_input_v1(workflow)
    except (TypeError, ValueError) as exc:
        diagnostic["graph_errors"] = [str(exc)]
        diagnostic["message"] = str(exc)
        return validate_workflow_plan_diagnostic_v1(diagnostic)

    lane_diagnostics: list[WorkflowLaneDiagnosticV1] = []
    graph_errors: list[str] = []
    required_lane_count = 0
    optional_lane_count = 0

    for lane in validated_workflow["lanes"]:
        if lane["required"]:
            required_lane_count += 1
        else:
            optional_lane_count += 1

        source_artifact_kind, selected_modules, destination_id, lane_graph_errors = _linearize_lane(
            lane,
        )
        if lane_graph_errors:
            lane_diagnostics.append(
                _lane_diagnostic_from_graph_errors(
                    lane,
                    source_artifact_kind=source_artifact_kind,
                    selected_modules=selected_modules,
                    destination_id=destination_id,
                    graph_errors=lane_graph_errors,
                )
            )
            graph_errors.extend(lane_graph_errors)
            continue

        lane_diagnostics.append(
            _lane_diagnostic_from_planning(
                lane,
                source_artifact_kind=source_artifact_kind or "",
                selected_modules=selected_modules,
                destination_id=destination_id or "",
                module_registry=modules,
                destination_registry=destinations,
                destination_runtime_registry=destination_runtimes,
                artifact_registry=artifacts,
            )
        )

    required_lanes = [lane for lane in lane_diagnostics if lane["required"]]
    optional_lanes = [lane for lane in lane_diagnostics if not lane["required"]]
    hidden_compensation_allowed = any(
        lane["planning_diagnostic"] is not None
        and lane["planning_diagnostic"]["hidden_compensation_allowed"]
        for lane in lane_diagnostics
    )

    workflow_contract_path_reachable = not graph_errors and all(
        lane["contract_path_reachable"] for lane in required_lanes
    )
    module_runtime_ready = not graph_errors and all(
        lane.get("module_runtime_ready", False) for lane in required_lanes
    )
    destination_runtime_ready = not graph_errors and all(
        lane.get("destination_runtime_ready", False) for lane in required_lanes
    )
    workflow_runtime_ready = not graph_errors and all(
        lane["runtime_ready"] for lane in required_lanes
    )
    ok = (
        not graph_errors
        and not hidden_compensation_allowed
        and all(lane["ok"] for lane in required_lanes)
    )
    severity, message, notes = _build_workflow_message(
        graph_errors=graph_errors,
        required_lanes=required_lanes,
        optional_lanes=optional_lanes,
    )
    if hidden_compensation_allowed:
        severity = "error"
        message = "Hidden compensation is forbidden, but a lane required it."
        ok = False
        workflow_contract_path_reachable = False
        workflow_runtime_ready = False

    runtime_readiness_summary = _aggregate_workflow_runtime_readiness(
        required_lanes=required_lanes,
        workflow_contract_path_reachable=workflow_contract_path_reachable,
        workflow_runtime_ready=workflow_runtime_ready,
        module_runtime_ready=module_runtime_ready,
        destination_runtime_ready=destination_runtime_ready,
        graph_errors=graph_errors,
        optional_lanes=optional_lanes,
    )

    workflow_diagnostic: WorkflowPlanDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "workflow_id": validated_workflow["workflow_id"],
        "ok": ok,
        "workflow_contract_path_reachable": workflow_contract_path_reachable,
        "module_runtime_ready": module_runtime_ready,
        "destination_runtime_ready": destination_runtime_ready,
        "workflow_runtime_ready": workflow_runtime_ready,
        "required_lane_count": required_lane_count,
        "optional_lane_count": optional_lane_count,
        "lane_diagnostics": lane_diagnostics,
        "runtime_readiness_summary": runtime_readiness_summary,
        "graph_errors": graph_errors,
        "hidden_compensation_allowed": hidden_compensation_allowed,
        "message": message,
        "severity": severity,
    }
    if notes is not None:
        workflow_diagnostic["notes"] = notes

    return validate_workflow_plan_diagnostic_v1(workflow_diagnostic)
