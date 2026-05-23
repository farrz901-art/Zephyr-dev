from __future__ import annotations

import json
from typing import cast

import pytest

from zephyr_core.contracts.v2 import (
    PLANNING_CONTRACT_SCHEMA_VERSION,
    RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
    WORKFLOW_CONTRACT_SCHEMA_VERSION,
    ModuleRuntimeReadinessV1,
    PlanningDiagnosticV1,
    RuntimeReadinessSummaryV1,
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


def _runtime_readiness_payload() -> RuntimeReadinessSummaryV1:
    module_payload: ModuleRuntimeReadinessV1 = {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "module_id": "uns_partitioner",
        "module_family": "partition",
        "selected": True,
        "inserted_by_planner": False,
        "required": True,
        "contract_known": True,
        "currently_implemented": True,
        "runtime_ready": True,
        "side_effect_free": True,
        "requires_model": False,
        "requires_network": False,
        "requires_external_service": False,
        "requires_credentials": False,
        "deterministic": True,
        "readiness_source": "module_runtime_registry",
        "missing_reason": None,
    }
    return {
        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
        "ok": True,
        "contract_path_reachable": True,
        "runtime_ready": True,
        "required_modules": ["uns_partitioner"],
        "runtime_ready_modules": ["uns_partitioner"],
        "unimplemented_modules": [],
        "not_runtime_ready_modules": [],
        "future_modules_required": [],
        "missing_runtime_contracts": [],
        "module_readiness": [module_payload],
        "warnings": [],
        "errors": [],
    }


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
        "runtime_ready_modules": ["uns_partitioner"],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": _runtime_readiness_payload(),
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
        "runtime_ready_modules": ["uns_partitioner"],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": _runtime_readiness_payload(),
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
        "runtime_ready_modules": ["uns_partitioner"],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": _runtime_readiness_payload(),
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
        "runtime_readiness_summary": _runtime_readiness_payload(),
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
        "runtime_readiness_summary": cast(
            "RuntimeReadinessSummaryV1",
            {
                **_runtime_readiness_payload(),
                "ok": False,
                "runtime_ready": False,
                "required_modules": [],
                "runtime_ready_modules": [],
                "module_readiness": [],
            },
        ),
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
        "runtime_ready_modules": [],
        "not_runtime_ready_modules": [],
        "missing_runtime_contracts": [],
        "runtime_readiness": cast(
            "RuntimeReadinessSummaryV1",
            {
                **_runtime_readiness_payload(),
                "ok": False,
                "runtime_ready": False,
                "required_modules": ["chunker"],
                "runtime_ready_modules": [],
                "unimplemented_modules": ["chunker"],
                "module_readiness": [
                    {
                        "schema_version": RUNTIME_READINESS_CONTRACT_SCHEMA_VERSION,
                        "module_id": "chunker",
                        "module_family": "chunk",
                        "selected": True,
                        "inserted_by_planner": False,
                        "required": True,
                        "contract_known": True,
                        "currently_implemented": False,
                        "runtime_ready": False,
                        "side_effect_free": True,
                        "requires_model": False,
                        "requires_network": False,
                        "requires_external_service": False,
                        "requires_credentials": False,
                        "deterministic": True,
                        "readiness_source": "module_runtime_registry",
                        "missing_reason": "module is declared but not implemented",
                    },
                ],
                "warnings": ["unimplemented modules: chunker"],
            },
        ),
        "message": "not ready",
        "severity": "warning",
    }
    with pytest.raises(ValueError, match="ok=true requires"):
        validate_workflow_lane_diagnostic_v1(payload)
