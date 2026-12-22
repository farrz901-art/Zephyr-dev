from __future__ import annotations

import pytest

from zephyr_core.contracts.v2 import (
    DeliveryPayloadV1,
    PackageManifestV1,
    RunIndexV1,
    WorkflowEdgeV1,
    WorkflowLaneKindV1,
    WorkflowLaneV1,
    WorkflowNodeTypeV1,
    WorkflowNodeV1,
    WorkflowPlanInputV1,
    dry_run_plan_v1,
    dry_run_workflow_plan_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _node(
    lane_id: str,
    node_id: str,
    node_type: WorkflowNodeTypeV1,
    ref: str,
) -> WorkflowNodeV1:
    return {
        "schema_version": 1,
        "node_id": node_id,
        "node_type": node_type,
        "lane_id": lane_id,
        "ref": ref,
        "display_name": node_id,
    }


def _edge(
    lane_id: str,
    edge_id: str,
    from_node_id: str,
    to_node_id: str,
) -> WorkflowEdgeV1:
    return {
        "schema_version": 1,
        "edge_id": edge_id,
        "from_node_id": from_node_id,
        "to_node_id": to_node_id,
        "lane_id": lane_id,
    }


def _linear_lane(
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
        module_node_id = f"mod_{index}"
        nodes.append(_node(lane_id, module_node_id, "module", module_ref))
        edges.append(_edge(lane_id, f"e_{index}", previous_node_id, module_node_id))
        previous_node_id = module_node_id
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


def _lane_with(
    lane: WorkflowLaneV1,
    *,
    nodes: list[WorkflowNodeV1] | None = None,
    edges: list[WorkflowEdgeV1] | None = None,
) -> WorkflowLaneV1:
    return {
        "schema_version": lane["schema_version"],
        "lane_id": lane["lane_id"],
        "lane_kind": lane["lane_kind"],
        "display_name": lane["display_name"],
        "required": lane["required"],
        "allow_auto_insert": lane["allow_auto_insert"],
        "allow_future_modules": lane["allow_future_modules"],
        "nodes": lane["nodes"] if nodes is None else nodes,
        "edges": lane["edges"] if edges is None else edges,
    }


def test_scenario_wf1_a_uns_to_kafka_runtime_ready() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf1_a",
            [
                _linear_lane(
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
    assert lane["ok"] is True
    assert lane["contract_path_reachable"] is True
    assert lane["runtime_ready"] is True
    assert lane["final_output"] == "package_event"
    assert result["ok"] is True
    assert result["workflow_contract_path_reachable"] is True
    assert result["workflow_runtime_ready"] is True


def test_scenario_wf1_b_it_to_clickhouse_runtime_ready() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf1_b",
            [
                _linear_lane(
                    lane_id="lane_it",
                    lane_kind="it",
                    source_ref="structured_record",
                    module_refs=["it_record_reader"],
                    destination_ref="clickhouse",
                    required=True,
                    allow_auto_insert=False,
                    allow_future_modules=False,
                ),
            ],
        ),
    )

    lane = result["lane_diagnostics"][0]
    assert lane["ok"] is True
    assert lane["runtime_ready"] is True
    assert lane["final_output"] == "structured_record"
    assert result["ok"] is True


def test_scenario_wf1_c_vector_auto_path_is_module_ready_but_remote_destination_not_ready() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf1_c",
            [
                _linear_lane(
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
    assert lane["contract_path_reachable"] is True
    assert lane.get("module_runtime_ready") is True
    assert lane.get("destination_runtime_ready") is False
    assert lane["runtime_ready"] is False
    assert lane["ok"] is False
    assert result["workflow_contract_path_reachable"] is True
    assert result.get("module_runtime_ready") is True
    assert result.get("destination_runtime_ready") is False
    assert result["workflow_runtime_ready"] is False
    assert result["ok"] is False
    assert lane["future_modules_required"] == []
    assert lane["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert lane["unimplemented_modules"] == []
    assert lane["runtime_readiness"]["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert lane["runtime_readiness"]["future_modules_required"] == []


def test_scenario_wf1_d_multilane_required_remote_vector_lane_is_not_live_ready() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf1_d",
            [
                _linear_lane(
                    lane_id="lane_uns",
                    lane_kind="uns",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner", "package_event_builder"],
                    destination_ref="kafka",
                    required=True,
                    allow_auto_insert=False,
                    allow_future_modules=False,
                ),
                _linear_lane(
                    lane_id="lane_it",
                    lane_kind="it",
                    source_ref="structured_record",
                    module_refs=["it_record_reader"],
                    destination_ref="clickhouse",
                    required=True,
                    allow_auto_insert=False,
                    allow_future_modules=False,
                ),
                _linear_lane(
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

    assert result["required_lane_count"] == 3
    assert result["workflow_contract_path_reachable"] is True
    assert result.get("module_runtime_ready") is True
    assert result.get("destination_runtime_ready") is False
    assert result["workflow_runtime_ready"] is False
    assert result["ok"] is False
    assert result["severity"] == "warning"


def test_scenario_wf1_e_optional_future_lane_does_not_block_workflow_ok() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf1_e",
            [
                _linear_lane(
                    lane_id="lane_uns",
                    lane_kind="uns",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner", "package_event_builder"],
                    destination_ref="kafka",
                    required=True,
                    allow_auto_insert=False,
                    allow_future_modules=False,
                ),
                _linear_lane(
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
    assert result["workflow_contract_path_reachable"] is True
    assert result["workflow_runtime_ready"] is True
    assert result["severity"] == "warning"
    assert result["runtime_readiness_summary"]["runtime_ready"] is True
    assert result["runtime_readiness_summary"]["runtime_ready_modules"] == [
        "package_event_builder",
        "uns_partitioner",
    ]
    assert result["runtime_readiness_summary"]["future_modules_required"] == []
    assert result["lane_diagnostics"][1]["runtime_ready"] is False


def test_scenario_wf1_f_webhook_without_builder_is_rejected() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf1_f",
            [
                _linear_lane(
                    lane_id="lane_uns",
                    lane_kind="uns",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner"],
                    destination_ref="webhook",
                    required=True,
                    allow_auto_insert=False,
                    allow_future_modules=False,
                ),
            ],
        ),
    )

    lane = result["lane_diagnostics"][0]
    assert lane["ok"] is False
    assert lane["contract_path_reachable"] is False
    assert lane["planning_diagnostic"] is not None
    assert lane["planning_diagnostic"]["missing_modules"] == ["package_event_builder"]
    assert result["ok"] is False


def test_scenario_wf1_g_webhook_with_dry_run_auto_insert_is_ok() -> None:
    result = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf1_g",
            [
                _linear_lane(
                    lane_id="lane_uns",
                    lane_kind="uns",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner"],
                    destination_ref="webhook",
                    required=True,
                    allow_auto_insert=True,
                    allow_future_modules=False,
                ),
            ],
        ),
    )

    lane = result["lane_diagnostics"][0]
    assert lane["ok"] is True
    assert lane["runtime_ready"] is True
    assert lane["final_output"] == "package_event"
    assert lane["planning_diagnostic"] is not None
    inserted_steps = [
        step
        for step in lane["planning_diagnostic"]["steps"]
        if step["module_id"] == "package_event_builder"
    ]
    assert len(inserted_steps) == 1
    assert inserted_steps[0]["inserted_by_planner"] is True
    assert result["ok"] is True


@pytest.mark.parametrize(
    ("workflow", "expected"),
    [
        (
            _workflow(
                "wf1_h_dup",
                [
                    _lane_with(
                        _linear_lane(
                            lane_id="lane_dup",
                            lane_kind="uns",
                            source_ref="file_artifact",
                            module_refs=[],
                            destination_ref="kafka",
                            required=True,
                            allow_auto_insert=False,
                            allow_future_modules=False,
                        ),
                        nodes=[
                            _node("lane_dup", "src", "source", "file_artifact"),
                            _node("lane_dup", "src", "destination", "kafka"),
                        ],
                    ),
                ],
            ),
            "duplicate node_id",
        ),
        (
            _workflow(
                "wf1_h_missing_edge",
                [
                    _lane_with(
                        _linear_lane(
                            lane_id="lane_missing",
                            lane_kind="uns",
                            source_ref="file_artifact",
                            module_refs=[],
                            destination_ref="kafka",
                            required=True,
                            allow_auto_insert=False,
                            allow_future_modules=False,
                        ),
                        edges=[_edge("lane_missing", "e1", "src", "ghost")],
                    ),
                ],
            ),
            "missing to_node_id",
        ),
        (
            _workflow(
                "wf1_h_dest_out",
                [
                    _lane_with(
                        _linear_lane(
                            lane_id="lane_dest",
                            lane_kind="uns",
                            source_ref="file_artifact",
                            module_refs=[],
                            destination_ref="kafka",
                            required=True,
                            allow_auto_insert=False,
                            allow_future_modules=False,
                        ),
                        nodes=[
                            _node("lane_dest", "src", "source", "file_artifact"),
                            _node("lane_dest", "dest", "destination", "kafka"),
                            _node("lane_dest", "mod_1", "module", "package_event_builder"),
                        ],
                        edges=[
                            _edge("lane_dest", "e1", "src", "dest"),
                            _edge("lane_dest", "e2", "dest", "mod_1"),
                        ],
                    ),
                ],
            ),
            "must have no outgoing edges",
        ),
        (
            _workflow(
                "wf1_h_src_in",
                [
                    _lane_with(
                        _linear_lane(
                            lane_id="lane_src",
                            lane_kind="uns",
                            source_ref="file_artifact",
                            module_refs=[],
                            destination_ref="kafka",
                            required=True,
                            allow_auto_insert=False,
                            allow_future_modules=False,
                        ),
                        nodes=[
                            _node("lane_src", "src", "source", "file_artifact"),
                            _node("lane_src", "dest", "destination", "kafka"),
                            _node("lane_src", "mod_1", "module", "uns_partitioner"),
                        ],
                        edges=[
                            _edge("lane_src", "e1", "mod_1", "src"),
                            _edge("lane_src", "e2", "src", "dest"),
                        ],
                    ),
                ],
            ),
            "must have no incoming edges",
        ),
        (
            _workflow(
                "wf1_h_two_dest",
                [
                    _lane_with(
                        _linear_lane(
                            lane_id="lane_two_dest",
                            lane_kind="uns",
                            source_ref="file_artifact",
                            module_refs=[],
                            destination_ref="kafka",
                            required=True,
                            allow_auto_insert=False,
                            allow_future_modules=False,
                        ),
                        nodes=[
                            _node("lane_two_dest", "src", "source", "file_artifact"),
                            _node("lane_two_dest", "dest1", "destination", "kafka"),
                            _node("lane_two_dest", "dest2", "destination", "webhook"),
                        ],
                        edges=[_edge("lane_two_dest", "e1", "src", "dest1")],
                    ),
                ],
            ),
            "exactly one destination node",
        ),
        (
            _workflow(
                "wf1_h_branch",
                [
                    _lane_with(
                        _linear_lane(
                            lane_id="lane_branch",
                            lane_kind="uns",
                            source_ref="file_artifact",
                            module_refs=[],
                            destination_ref="kafka",
                            required=True,
                            allow_auto_insert=False,
                            allow_future_modules=False,
                        ),
                        nodes=[
                            _node("lane_branch", "src", "source", "file_artifact"),
                            _node("lane_branch", "mod_1", "module", "uns_partitioner"),
                            _node("lane_branch", "dest1", "destination", "kafka"),
                            _node("lane_branch", "dest2", "destination", "webhook"),
                        ],
                        edges=[
                            _edge("lane_branch", "e1", "src", "mod_1"),
                            _edge("lane_branch", "e2", "mod_1", "dest1"),
                            _edge("lane_branch", "e3", "mod_1", "dest2"),
                        ],
                    ),
                ],
            ),
            "WF1 supports linear lane planning only.",
        ),
    ],
)
def test_scenario_wf1_h_graph_validation_errors(
    workflow: WorkflowPlanInputV1,
    expected: str,
) -> None:
    result = dry_run_workflow_plan_v1(workflow=workflow)

    assert result["ok"] is False
    assert result["workflow_contract_path_reachable"] is False
    assert result["workflow_runtime_ready"] is False
    assert result["severity"] == "error"
    assert expected in " ".join(result["graph_errors"] + [result["message"]])


@pytest.mark.parametrize(
    ("workflow", "expected"),
    [
        (
            _workflow(
                "wf1_i_module",
                [
                    _linear_lane(
                        lane_id="lane_mod",
                        lane_kind="uns",
                        source_ref="file_artifact",
                        module_refs=["missing_module"],
                        destination_ref="kafka",
                        required=True,
                        allow_auto_insert=False,
                        allow_future_modules=False,
                    ),
                ],
            ),
            "Unknown module 'missing_module'",
        ),
        (
            _workflow(
                "wf1_i_source",
                [
                    _linear_lane(
                        lane_id="lane_src",
                        lane_kind="uns",
                        source_ref="missing_artifact",
                        module_refs=["uns_partitioner"],
                        destination_ref="kafka",
                        required=True,
                        allow_auto_insert=False,
                        allow_future_modules=False,
                    ),
                ],
            ),
            "Unknown source artifact kind 'missing_artifact'",
        ),
        (
            _workflow(
                "wf1_i_dest",
                [
                    _linear_lane(
                        lane_id="lane_dest",
                        lane_kind="uns",
                        source_ref="file_artifact",
                        module_refs=["uns_partitioner"],
                        destination_ref="missing_destination",
                        required=True,
                        allow_auto_insert=False,
                        allow_future_modules=False,
                    ),
                ],
            ),
            "Unknown destination contract 'missing_destination'",
        ),
    ],
)
def test_scenario_wf1_i_unknown_contract_inputs(
    workflow: WorkflowPlanInputV1,
    expected: str,
) -> None:
    result = dry_run_workflow_plan_v1(workflow=workflow)

    assert result["ok"] is False
    assert expected in result["lane_diagnostics"][0]["message"]


def test_non_goal_runtime_is_not_executed() -> None:
    lane = _linear_lane(
        lane_id="lane_uns",
        lane_kind="uns",
        source_ref="file_artifact",
        module_refs=["uns_partitioner", "package_event_builder"],
        destination_ref="kafka",
        required=True,
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    workflow_result = dry_run_workflow_plan_v1(workflow=_workflow("wf1_non_goal", [lane]))
    planning_result = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "package_event_builder"],
        destination_id="kafka",
    )

    assert workflow_result["lane_diagnostics"][0]["planning_diagnostic"] == planning_result


def test_m2_m3_m4_m5_imports_remain_available_under_wf1() -> None:
    manifest_contract: type[PackageManifestV1] = PackageManifestV1
    run_index_contract: type[RunIndexV1] = RunIndexV1
    delivery_payload_contract: type[DeliveryPayloadV1] = DeliveryPayloadV1

    assert manifest_contract is PackageManifestV1
    assert run_index_contract is RunIndexV1
    assert delivery_payload_contract is DeliveryPayloadV1
