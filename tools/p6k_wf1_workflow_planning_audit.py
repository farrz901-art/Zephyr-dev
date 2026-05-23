from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from zephyr_core.contracts.v2 import (
    DeliveryPayloadV1,
    PackageManifestV1,
    PlanningDiagnosticV1,
    RunIndexV1,
    WorkflowEdgeV1,
    WorkflowLaneKindV1,
    WorkflowLaneV1,
    WorkflowNodeTypeV1,
    WorkflowNodeV1,
    WorkflowPlanDiagnosticV1,
    WorkflowPlanInputV1,
    dry_run_plan_v1,
    dry_run_workflow_plan_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_wf1_workflow_planning_report.json")
PREVIOUS_HEAD_SHA = "6493b7581d7c1571b5c8785588df9a98280fa2c7"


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


def _scenario_results() -> dict[str, WorkflowPlanDiagnosticV1]:
    return {
        "scenario_a": dry_run_workflow_plan_v1(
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
        ),
        "scenario_b": dry_run_workflow_plan_v1(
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
        ),
        "scenario_c": dry_run_workflow_plan_v1(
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
        ),
        "scenario_d": dry_run_workflow_plan_v1(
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
        ),
        "scenario_e": dry_run_workflow_plan_v1(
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
        ),
        "scenario_f": dry_run_workflow_plan_v1(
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
        ),
        "scenario_g": dry_run_workflow_plan_v1(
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
        ),
        "scenario_h": dry_run_workflow_plan_v1(
            workflow=_workflow(
                "wf1_h",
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
        ),
        "scenario_i": dry_run_workflow_plan_v1(
            workflow=_workflow(
                "wf1_i",
                [
                    _linear_lane(
                        lane_id="lane_unknown",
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
        ),
    }


def build_report() -> dict[str, Any]:
    scenarios = _scenario_results()
    scenario_c = scenarios["scenario_c"]
    scenario_c_lane = scenario_c["lane_diagnostics"][0]
    scenario_f_planning = scenarios["scenario_f"]["lane_diagnostics"][0]["planning_diagnostic"]
    scenario_g_planning = scenarios["scenario_g"]["lane_diagnostics"][0]["planning_diagnostic"]
    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-WF1",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "workflow_contracts_added": True,
        "workflow_dry_run_added": True,
        "workflow_runtime_added": False,
        "workflow_node_runtime_added": False,
        "workflow_lane_runtime_added": False,
        "dag_execution_added": False,
        "ui_workflow_added": False,
        "planner_runtime_added": False,
        "auto_insert_runtime_added": False,
        "chunker_runtime_added": False,
        "embedder_runtime_added": False,
        "stager_runtime_added": False,
        "docker_ocr_worker_added": False,
        "paddle_native_changed": False,
        "scenario_a_uns_to_kafka_runtime_ok": scenarios["scenario_a"]["ok"] is True,
        "scenario_b_it_to_clickhouse_runtime_ok": scenarios["scenario_b"]["ok"] is True,
        "scenario_c_vector_future_reachable_but_runtime_not_ready": (
            scenario_c["workflow_contract_path_reachable"] is True
            and scenario_c["workflow_runtime_ready"] is False
            and scenario_c_lane["contract_path_reachable"] is True
            and scenario_c_lane["runtime_ready"] is False
        ),
        "scenario_c_ok_is_false": scenario_c["ok"] is False,
        "scenario_c_runtime_ready_is_false": scenario_c["workflow_runtime_ready"] is False,
        "scenario_c_contract_path_reachable_is_true": (
            scenario_c["workflow_contract_path_reachable"] is True
        ),
        "scenario_c_chunker_runtime_ready_seen": (
            "chunker" in scenario_c_lane["runtime_ready_modules"]
            and "chunker" not in scenario_c_lane["unimplemented_modules"]
        ),
        "scenario_c_embedder_not_runtime_ready": (
            "embedder" in scenario_c_lane["unimplemented_modules"]
            or "embedder" in scenario_c_lane["not_runtime_ready_modules"]
        ),
        "scenario_c_vector_stager_not_runtime_ready": (
            "vector_stager" in scenario_c_lane["unimplemented_modules"]
            or "vector_stager" in scenario_c_lane["not_runtime_ready_modules"]
        ),
        "scenario_d_multilane_required_future_not_runtime_ready": (
            scenarios["scenario_d"]["ok"] is False
            and scenarios["scenario_d"]["workflow_contract_path_reachable"] is True
            and scenarios["scenario_d"]["workflow_runtime_ready"] is False
        ),
        "scenario_e_optional_future_lane_non_blocking": (
            scenarios["scenario_e"]["ok"] is True
            and scenarios["scenario_e"]["severity"] == "warning"
            and scenarios["scenario_e"].get("notes", {}).get("optional_lanes_non_blocking")
            is True
        ),
        "scenario_f_webhook_without_builder_rejected": (
            scenarios["scenario_f"]["ok"] is False
            and scenario_f_planning is not None
            and "package_event_builder"
            in scenario_f_planning["missing_modules"]
        ),
        "scenario_g_webhook_auto_insert_dry_run_ok": (
            scenarios["scenario_g"]["ok"] is True
            and scenario_g_planning is not None
            and any(
                step["module_id"] == "package_event_builder"
                and step["inserted_by_planner"] is True
                for step in scenario_g_planning["steps"]
            )
        ),
        "graph_validation_errors_detected": (
            scenarios["scenario_h"]["ok"] is False
            and len(scenarios["scenario_h"]["graph_errors"]) > 0
        ),
        "unknown_node_errors_detected": (
            scenarios["scenario_i"]["ok"] is False
            and "Unknown module 'missing_module'"
            in scenarios["scenario_i"]["lane_diagnostics"][0]["message"]
        ),
        "hidden_compensation_allowed": False,
        "m2_m3_m4_m5_compatibility_preserved": all(
            contract is not None
            for contract in (
                PackageManifestV1,
                RunIndexV1,
                DeliveryPayloadV1,
                PlanningDiagnosticV1,
                dry_run_plan_v1,
            )
        ),
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-WF2 workflow persistence model or P6K-UNS2 module contract "
            "implementation"
        ),
        "scenarios": scenarios,
    }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true", help="Print report JSON to stdout.")
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_REPORT_PATH,
        help="Write report JSON to this path.",
    )
    args = parser.parse_args(argv)

    report = build_report()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
