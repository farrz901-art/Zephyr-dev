from __future__ import annotations

import json

import pytest

from zephyr_core.contracts.v2 import (
    PLANNING_CONTRACT_SCHEMA_VERSION,
    WORKFLOW_CONTRACT_SCHEMA_VERSION,
    PlanningDiagnosticV1,
    WorkflowEdgeV1,
    WorkflowLaneDiagnosticV1,
    WorkflowLaneV1,
    WorkflowNodeV1,
    WorkflowPlanDiagnosticV1,
    WorkflowPlanInputV1,
    validate_workflow_edge_v1,
    validate_workflow_lane_diagnostic_v1,
    validate_workflow_lane_v1,
    validate_workflow_node_v1,
    validate_workflow_plan_diagnostic_v1,
    validate_workflow_plan_input_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _planning_payload() -> PlanningDiagnosticV1:
    return {
        "schema_version": PLANNING_CONTRACT_SCHEMA_VERSION,
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "source_artifact_kind": "file_artifact",
        "destination_id": "kafka",
        "selected_modules": ["uns_partitioner", "package_event_builder"],
        "steps": [],
        "final_output": "package_event",
        "destination_accepted": True,
        "accepted_outputs": ["package_event", "evidence_event"],
        "preferred_outputs": ["package_event"],
        "missing_modules": [],
        "future_modules_required": [],
        "unimplemented_modules": [],
        "missing_artifact_kinds": [],
        "hidden_compensation_allowed": False,
        "message": "ready",
        "severity": "info",
    }


def test_workflow_node_round_trips() -> None:
    payload: WorkflowNodeV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "node_id": "src",
        "node_type": "source",
        "lane_id": "lane_uns",
        "ref": "file_artifact",
        "display_name": "File Source",
    }
    restored = validate_workflow_node_v1(json.loads(json.dumps(payload, ensure_ascii=False)))
    assert restored == payload


def test_workflow_edge_round_trips() -> None:
    payload: WorkflowEdgeV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "edge_id": "e1",
        "from_node_id": "src",
        "to_node_id": "part",
        "lane_id": "lane_uns",
    }
    restored = validate_workflow_edge_v1(json.loads(json.dumps(payload, ensure_ascii=False)))
    assert restored == payload


def test_workflow_lane_round_trips() -> None:
    payload: WorkflowLaneV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "lane_id": "lane_uns",
        "lane_kind": "uns",
        "display_name": "UNS Lane",
        "required": True,
        "allow_auto_insert": False,
        "allow_future_modules": False,
        "nodes": [
            {
                "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
                "node_id": "src",
                "node_type": "source",
                "lane_id": "lane_uns",
                "ref": "file_artifact",
                "display_name": "Source",
            },
            {
                "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
                "node_id": "dest",
                "node_type": "destination",
                "lane_id": "lane_uns",
                "ref": "kafka",
                "display_name": "Kafka",
            },
        ],
        "edges": [
            {
                "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
                "edge_id": "e1",
                "from_node_id": "src",
                "to_node_id": "dest",
                "lane_id": "lane_uns",
            },
        ],
    }
    restored = validate_workflow_lane_v1(json.loads(json.dumps(payload, ensure_ascii=False)))
    assert restored == payload


def test_workflow_plan_input_round_trips() -> None:
    payload: WorkflowPlanInputV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "workflow_id": "wf1_a",
        "lanes": [
            {
                "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
                "lane_id": "lane_uns",
                "lane_kind": "uns",
                "display_name": "UNS Lane",
                "required": True,
                "allow_auto_insert": False,
                "allow_future_modules": False,
                "nodes": [
                    {
                        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_uns",
                        "ref": "file_artifact",
                        "display_name": "Source",
                    },
                    {
                        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_uns",
                        "ref": "kafka",
                        "display_name": "Kafka",
                    },
                ],
                "edges": [
                    {
                        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
                        "edge_id": "e1",
                        "from_node_id": "src",
                        "to_node_id": "dest",
                        "lane_id": "lane_uns",
                    },
                ],
            },
        ],
    }
    restored = validate_workflow_plan_input_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_workflow_lane_diagnostic_round_trips() -> None:
    payload: WorkflowLaneDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "lane_id": "lane_uns",
        "lane_kind": "uns",
        "required": True,
        "source_artifact_kind": "file_artifact",
        "selected_modules": ["uns_partitioner", "package_event_builder"],
        "destination_id": "kafka",
        "planning_diagnostic": _planning_payload(),
        "graph_errors": [],
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "destination_accepted": True,
        "final_output": "package_event",
        "future_modules_required": [],
        "unimplemented_modules": [],
        "message": "ready",
        "severity": "info",
    }
    restored = validate_workflow_lane_diagnostic_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_workflow_plan_diagnostic_round_trips() -> None:
    lane_payload: WorkflowLaneDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "lane_id": "lane_uns",
        "lane_kind": "uns",
        "required": True,
        "source_artifact_kind": "file_artifact",
        "selected_modules": ["uns_partitioner", "package_event_builder"],
        "destination_id": "kafka",
        "planning_diagnostic": _planning_payload(),
        "graph_errors": [],
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "destination_accepted": True,
        "final_output": "package_event",
        "future_modules_required": [],
        "unimplemented_modules": [],
        "message": "ready",
        "severity": "info",
    }
    payload: WorkflowPlanDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "workflow_id": "wf1_a",
        "ok": True,
        "workflow_contract_path_reachable": True,
        "workflow_runtime_ready": True,
        "required_lane_count": 1,
        "optional_lane_count": 0,
        "lane_diagnostics": [lane_payload],
        "graph_errors": [],
        "hidden_compensation_allowed": False,
        "message": "ready",
        "severity": "info",
    }
    restored = validate_workflow_plan_diagnostic_v1(
        json.loads(json.dumps(payload, ensure_ascii=False)),
    )
    assert restored == payload


def test_workflow_plan_ok_guard_is_enforced() -> None:
    payload: WorkflowPlanDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "workflow_id": "wf1_bad",
        "ok": True,
        "workflow_contract_path_reachable": True,
        "workflow_runtime_ready": False,
        "required_lane_count": 1,
        "optional_lane_count": 0,
        "lane_diagnostics": [],
        "graph_errors": [],
        "hidden_compensation_allowed": False,
        "message": "not ready",
        "severity": "warning",
    }
    with pytest.raises(ValueError, match="ok=true requires"):
        validate_workflow_plan_diagnostic_v1(payload)


def test_workflow_lane_ok_guard_is_enforced() -> None:
    payload: WorkflowLaneDiagnosticV1 = {
        "schema_version": WORKFLOW_CONTRACT_SCHEMA_VERSION,
        "lane_id": "lane_uns",
        "lane_kind": "uns",
        "required": True,
        "source_artifact_kind": "file_artifact",
        "selected_modules": [],
        "destination_id": "kafka",
        "planning_diagnostic": None,
        "graph_errors": [],
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": False,
        "destination_accepted": True,
        "final_output": "package_event",
        "future_modules_required": [],
        "unimplemented_modules": ["chunker"],
        "message": "not ready",
        "severity": "warning",
    }
    with pytest.raises(ValueError, match="ok=true requires"):
        validate_workflow_lane_diagnostic_v1(payload)
