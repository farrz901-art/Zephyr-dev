from __future__ import annotations

import json
from pathlib import Path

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
    build_compile_sha256_v1,
    build_workflow_plan_id_v1,
    build_workflow_plan_sha256_v1,
    canonical_workflow_plan_json_v1,
    compile_workflow_plan_v1,
    dry_run_workflow_plan_v1,
    read_compiled_workflow_plan_v1,
    read_workflow_plan_artifact_v1,
    write_compiled_workflow_plan_v1,
    write_workflow_plan_artifact_v1,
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


def test_workflow_plan_identity_is_deterministic() -> None:
    plan = _workflow(
        "wf2_identity",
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
    )

    assert canonical_workflow_plan_json_v1(plan) == canonical_workflow_plan_json_v1(plan)
    assert build_workflow_plan_sha256_v1(plan) == build_workflow_plan_sha256_v1(plan)
    assert build_workflow_plan_id_v1(plan) == build_workflow_plan_id_v1(plan)


def test_different_destination_changes_workflow_plan_identity() -> None:
    plan_a = _workflow(
        "wf2_a",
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
    )
    plan_b = _workflow(
        "wf2_b",
        [
            _linear_lane(
                lane_id="lane_uns",
                lane_kind="uns",
                source_ref="file_artifact",
                module_refs=["uns_partitioner", "package_event_builder"],
                destination_ref="webhook",
                required=True,
                allow_auto_insert=False,
                allow_future_modules=False,
            ),
        ],
    )
    assert build_workflow_plan_sha256_v1(plan_a) != build_workflow_plan_sha256_v1(plan_b)


def test_different_module_changes_workflow_plan_identity() -> None:
    plan_a = _workflow(
        "wf2_a",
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
    )
    plan_b = _workflow(
        "wf2_b",
        [
            _linear_lane(
                lane_id="lane_uns",
                lane_kind="uns",
                source_ref="file_artifact",
                module_refs=["uns_partitioner"],
                destination_ref="kafka",
                required=True,
                allow_auto_insert=True,
                allow_future_modules=False,
            ),
        ],
    )
    assert build_workflow_plan_sha256_v1(plan_a) != build_workflow_plan_sha256_v1(plan_b)


def test_created_at_utc_does_not_change_identity_or_compile_sha() -> None:
    plan = _workflow(
        "wf2_time",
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
    )
    result_a = compile_workflow_plan_v1(plan=plan, created_at_utc="2026-05-22T00:00:00Z")
    result_b = compile_workflow_plan_v1(plan=plan, created_at_utc="2026-05-22T10:00:00Z")

    assert (
        result_a["workflow_plan_artifact"]["workflow_plan_sha256"]
        == result_b["workflow_plan_artifact"]["workflow_plan_sha256"]
    )
    assert (
        result_a["workflow_plan_artifact"]["workflow_plan_id"]
        == result_b["workflow_plan_artifact"]["workflow_plan_id"]
    )
    assert (
        result_a["compiled_plan"]["compile_sha256"] == result_b["compiled_plan"]["compile_sha256"]
    )


def test_scenario_wf2_a_uns_to_kafka_compile_runtime_ready(tmp_path: Path) -> None:
    plan = _workflow(
        "wf2_a",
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
    )
    result = compile_workflow_plan_v1(plan=plan)

    assert result["ok"] is True
    assert result["compiled_plan"]["ok"] is True
    assert result["compiled_plan"]["runtime_ready"] is True
    assert result["compiled_plan"]["contract_path_reachable"] is True
    assert result["compiled_plan"]["executable"] is False
    assert result["compiled_plan"]["workflow_plan_id"].startswith("wfplan_v1_")
    assert result["compiled_plan"]["compile_id"].startswith("wfcompile_v1_")

    artifact_path = tmp_path / "workflow_plan.json"
    compiled_path = tmp_path / "compiled_workflow_plan.json"
    write_workflow_plan_artifact_v1(artifact_path, result["workflow_plan_artifact"])
    write_compiled_workflow_plan_v1(compiled_path, result["compiled_plan"])
    assert read_workflow_plan_artifact_v1(artifact_path) == result["workflow_plan_artifact"]
    assert read_compiled_workflow_plan_v1(compiled_path) == result["compiled_plan"]


def test_scenario_wf2_b_it_to_clickhouse_compile_runtime_ready() -> None:
    plan = _workflow(
        "wf2_b",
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
    )
    result = compile_workflow_plan_v1(plan=plan)

    assert result["ok"] is True
    assert result["compiled_plan"]["runtime_ready"] is True
    assert result["compiled_plan"]["lane_compile_results"][0]["final_output"] == "structured_record"


def test_scenario_wf2_c_remote_vector_path_is_module_ready_but_not_live_ready() -> None:
    plan = _workflow(
        "wf2_c",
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
    )
    result = compile_workflow_plan_v1(plan=plan)
    compiled = result["compiled_plan"]

    assert result["ok"] is False
    assert compiled["ok"] is False
    assert compiled["contract_path_reachable"] is True
    assert compiled.get("module_runtime_ready") is True
    assert compiled.get("destination_runtime_ready") is False
    assert compiled["runtime_ready"] is False
    assert compiled["executable"] is False
    assert compiled["future_modules_required"] == []
    assert compiled["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert compiled["unimplemented_modules"] == []
    assert compiled["runtime_readiness"]["runtime_ready_modules"] == [
        "chunker",
        "embedder",
        "uns_partitioner",
        "vector_stager",
    ]
    assert compiled["runtime_readiness"]["future_modules_required"] == []
    assert compiled["lane_compile_results"][0]["final_output"] == "vector_payload"
    assert result["severity"] == "warning"


def test_scenario_wf2_d_multilane_required_remote_vector_lane_is_not_live_ready() -> None:
    plan = _workflow(
        "wf2_d",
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
    )
    result = compile_workflow_plan_v1(plan=plan)
    assert result["compiled_plan"]["contract_path_reachable"] is True
    assert result["compiled_plan"].get("module_runtime_ready") is True
    assert result["compiled_plan"].get("destination_runtime_ready") is False
    assert result["compiled_plan"]["runtime_ready"] is False
    assert result["compiled_plan"]["ok"] is False
    assert result["severity"] == "warning"


def test_scenario_wf2_e_optional_future_lane_non_blocking() -> None:
    plan = _workflow(
        "wf2_e",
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
    )
    result = compile_workflow_plan_v1(plan=plan)
    compiled = result["compiled_plan"]

    assert compiled["ok"] is True
    assert compiled["runtime_ready"] is True
    assert result["severity"] == "warning"
    assert compiled["lane_compile_results"][1]["ok"] is False
    assert compiled["runtime_readiness"]["runtime_ready"] is True
    assert compiled["runtime_readiness"]["future_modules_required"] == []


def test_scenario_wf2_f_invalid_graph_compile_fails_clearly() -> None:
    plan = _workflow(
        "wf2_f",
        [
            {
                **_linear_lane(
                    lane_id="lane_bad",
                    lane_kind="uns",
                    source_ref="file_artifact",
                    module_refs=[],
                    destination_ref="kafka",
                    required=True,
                    allow_auto_insert=False,
                    allow_future_modules=False,
                ),
                "edges": [_edge("lane_bad", "e1", "src", "ghost")],
            },
        ],
    )
    result = compile_workflow_plan_v1(plan=plan)

    assert result["ok"] is False
    assert result["compiled_plan"]["ok"] is False
    assert result["compiled_plan"]["contract_path_reachable"] is False
    assert result["compiled_plan"]["runtime_ready"] is False
    assert len(result["compiled_plan"]["diagnostic"]["graph_errors"]) > 0


def test_compile_uses_wf1_dry_run_diagnostic_exactly() -> None:
    plan = _workflow(
        "wf2_diag",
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
    )
    wf1_result = dry_run_workflow_plan_v1(workflow=plan)
    wf2_result = compile_workflow_plan_v1(plan=plan)
    assert wf2_result["compiled_plan"]["diagnostic"] == wf1_result


def test_persistence_round_trip_and_tamper_detection(tmp_path: Path) -> None:
    plan = _workflow(
        "wf2_persist",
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
    )
    result = compile_workflow_plan_v1(plan=plan)

    artifact_path = tmp_path / "workflow_plan.json"
    compiled_path = tmp_path / "compiled_workflow_plan.json"
    write_workflow_plan_artifact_v1(artifact_path, result["workflow_plan_artifact"])
    write_compiled_workflow_plan_v1(compiled_path, result["compiled_plan"])

    assert read_workflow_plan_artifact_v1(artifact_path) == result["workflow_plan_artifact"]
    assert read_compiled_workflow_plan_v1(compiled_path) == result["compiled_plan"]

    artifact_payload = json.loads(artifact_path.read_text(encoding="utf-8"))
    artifact_payload["workflow_plan_sha256"] = "0" * 64
    artifact_path.write_text(json.dumps(artifact_payload), encoding="utf-8")
    with pytest.raises(ValueError, match="workflow_plan_sha256 mismatch"):
        read_workflow_plan_artifact_v1(artifact_path)

    compiled_payload = json.loads(compiled_path.read_text(encoding="utf-8"))
    compiled_payload["compile_sha256"] = "1" * 64
    compiled_path.write_text(json.dumps(compiled_payload), encoding="utf-8")
    with pytest.raises(ValueError, match="compile_sha256 mismatch"):
        read_compiled_workflow_plan_v1(compiled_path)


def test_corrupted_json_is_rejected(tmp_path: Path) -> None:
    artifact_path = tmp_path / "workflow_plan.json"
    artifact_path.write_text("{", encoding="utf-8")
    with pytest.raises(ValueError, match="Corrupted workflow plan artifact JSON"):
        read_workflow_plan_artifact_v1(artifact_path)

    compiled_path = tmp_path / "compiled_workflow_plan.json"
    compiled_path.write_text("{", encoding="utf-8")
    with pytest.raises(ValueError, match="Corrupted compiled workflow plan JSON"):
        read_compiled_workflow_plan_v1(compiled_path)


def test_compiled_plan_sha_is_deterministic() -> None:
    plan = _workflow(
        "wf2_sha",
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
    )
    compiled_a = compile_workflow_plan_v1(plan=plan, created_at_utc="2026-05-22T00:00:00Z")[
        "compiled_plan"
    ]
    compiled_b = compile_workflow_plan_v1(plan=plan, created_at_utc="2026-05-22T10:00:00Z")[
        "compiled_plan"
    ]
    assert build_compile_sha256_v1(compiled_a) == build_compile_sha256_v1(compiled_b)


def test_non_goal_runtime_is_not_executed() -> None:
    plan = _workflow(
        "wf2_non_goal",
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
    )
    result = compile_workflow_plan_v1(plan=plan)
    assert result["compiled_plan"]["compile_mode"] == "dry_run_static"
    assert result["compiled_plan"]["executable"] is False


def test_wf1_and_prior_imports_remain_available_under_wf2() -> None:
    manifest_contract: type[PackageManifestV1] = PackageManifestV1
    run_index_contract: type[RunIndexV1] = RunIndexV1
    delivery_payload_contract: type[DeliveryPayloadV1] = DeliveryPayloadV1

    assert manifest_contract is PackageManifestV1
    assert run_index_contract is RunIndexV1
    assert delivery_payload_contract is DeliveryPayloadV1
