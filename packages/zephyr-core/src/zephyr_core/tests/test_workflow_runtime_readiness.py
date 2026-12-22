from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    WorkflowEdgeV1,
    WorkflowLaneKindV1,
    WorkflowLaneV1,
    WorkflowNodeTypeV1,
    WorkflowNodeV1,
    WorkflowPlanInputV1,
    dry_run_workflow_plan_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _node(lane_id: str, node_id: str, node_type: WorkflowNodeTypeV1, ref: str) -> WorkflowNodeV1:
    return {
        "schema_version": 1,
        "node_id": node_id,
        "node_type": node_type,
        "lane_id": lane_id,
        "ref": ref,
        "display_name": node_id,
    }


def _edge(lane_id: str, edge_id: str, from_node_id: str, to_node_id: str) -> WorkflowEdgeV1:
    return {
        "schema_version": 1,
        "edge_id": edge_id,
        "from_node_id": from_node_id,
        "to_node_id": to_node_id,
        "lane_id": lane_id,
    }


def _lane(
    *,
    lane_id: str,
    lane_kind: WorkflowLaneKindV1,
    source_ref: str,
    module_refs: list[str],
    destination_ref: str,
    required: bool,
    allow_auto_insert: bool,
    allow_future_modules: bool,
) -> WorkflowLaneV1:
    nodes: list[WorkflowNodeV1] = [_node(lane_id, "src", "source", source_ref)]
    edges: list[WorkflowEdgeV1] = []
    previous_node_id = "src"
    for index, module_ref in enumerate(module_refs, start=1):
        node_id = f"mod_{index}"
        nodes.append(_node(lane_id, node_id, "module", module_ref))
        edges.append(_edge(lane_id, f"e_{index}", previous_node_id, node_id))
        previous_node_id = node_id
    nodes.append(_node(lane_id, "dest", "destination", destination_ref))
    edges.append(_edge(lane_id, f"e_{len(edges) + 1}", previous_node_id, "dest"))
    return {
        "schema_version": 1,
        "lane_id": lane_id,
        "lane_kind": lane_kind,
        "display_name": lane_id,
        "required": required,
        "allow_auto_insert": allow_auto_insert,
        "allow_future_modules": allow_future_modules,
        "nodes": nodes,
        "edges": edges,
    }


def _workflow(workflow_id: str, lanes: list[WorkflowLaneV1]) -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": workflow_id,
        "lanes": lanes,
    }


def test_optional_future_lane_is_non_blocking() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf3_optional",
            [
                _lane(
                    lane_id="lane_uns",
                    lane_kind="uns",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner", "package_event_builder"],
                    destination_ref="kafka",
                    required=True,
                    allow_auto_insert=False,
                    allow_future_modules=False,
                ),
                _lane(
                    lane_id="lane_vector",
                    lane_kind="vector",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner"],
                    destination_ref="weaviate",
                    required=False,
                    allow_auto_insert=True,
                    allow_future_modules=True,
                ),
            ],
        ),
    )

    assert result["ok"] is True
    assert result["workflow_runtime_ready"] is True
    assert result["severity"] == "warning"
    assert result["lane_diagnostics"][1]["runtime_ready"] is False
    assert result["lane_diagnostics"][1].get("module_runtime_ready") is True
    assert result["lane_diagnostics"][1].get("destination_runtime_ready") is False
    assert result["runtime_readiness_summary"]["future_modules_required"] == []


def test_required_remote_vector_lane_is_not_live_ready_after_vec1() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf3_required",
            [
                _lane(
                    lane_id="lane_vector",
                    lane_kind="vector",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner"],
                    destination_ref="weaviate",
                    required=True,
                    allow_auto_insert=True,
                    allow_future_modules=True,
                ),
            ],
        ),
    )

    lane = result["lane_diagnostics"][0]
    assert result["ok"] is False
    assert result["workflow_contract_path_reachable"] is True
    assert result.get("module_runtime_ready") is True
    assert result.get("destination_runtime_ready") is False
    assert result["workflow_runtime_ready"] is False
    assert lane.get("module_runtime_ready") is True
    assert lane.get("destination_runtime_ready") is False
    assert lane["runtime_ready"] is False
    assert lane["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]


def test_lane_runtime_readiness_is_exposed() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf3_lane",
            [
                _lane(
                    lane_id="lane_uns",
                    lane_kind="uns",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner", "package_event_builder"],
                    destination_ref="kafka",
                    required=True,
                    allow_auto_insert=False,
                    allow_future_modules=False,
                ),
            ],
        ),
    )

    lane = result["lane_diagnostics"][0]
    assert lane["runtime_readiness"]["runtime_ready"] is True
    assert lane["runtime_readiness"]["runtime_ready_modules"] == [
        "package_event_builder",
        "uns_partitioner",
    ]
