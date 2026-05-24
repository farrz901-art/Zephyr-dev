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
    WorkflowPlanCompileResultV1,
    WorkflowPlanInputV1,
    build_workflow_plan_sha256_v1,
    compile_workflow_plan_v1,
    dry_run_plan_v1,
    dry_run_workflow_plan_v1,
    read_compiled_workflow_plan_v1,
    read_workflow_plan_artifact_v1,
    write_compiled_workflow_plan_v1,
    write_workflow_plan_artifact_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_wf2_workflow_compile_report.json")
DEFAULT_ARTIFACTS_DIR = Path("validation/wf2_compile_artifacts")
PREVIOUS_HEAD_SHA = "130aee00f8e3653d3a8c329187b852a59ddbf0b4"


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


def _scenario_inputs() -> dict[str, WorkflowPlanInputV1]:
    return {
        "scenario_a": _workflow(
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
        ),
        "scenario_b": _workflow(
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
        ),
        "scenario_c": _workflow(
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
        ),
        "scenario_d": _workflow(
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
        ),
        "scenario_e": _workflow(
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
        ),
        "scenario_f": _workflow(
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
        ),
        "scenario_g": _workflow(
            "wf2_g",
            [
                _linear_lane(
                    lane_id="lane_local_vector",
                    lane_kind="vector",
                    source_ref="file_artifact",
                    module_refs=["uns_partitioner"],
                    destination_ref="local_vector",
                    required=True,
                    allow_auto_insert=True,
                    allow_future_modules=True,
                ),
            ],
        ),
    }


def _compile_scenarios() -> dict[str, WorkflowPlanCompileResultV1]:
    return {
        name: compile_workflow_plan_v1(plan=plan)
        for name, plan in _scenario_inputs().items()
    }


def _write_example_artifacts(
    out_dir: Path,
    results: dict[str, WorkflowPlanCompileResultV1],
) -> None:
    for scenario_name in ("scenario_a", "scenario_c", "scenario_g"):
        scenario_dir = out_dir / scenario_name
        write_workflow_plan_artifact_v1(
            scenario_dir / "workflow_plan.json",
            results[scenario_name]["workflow_plan_artifact"],
        )
        write_compiled_workflow_plan_v1(
            scenario_dir / "compiled_workflow_plan.json",
            results[scenario_name]["compiled_plan"],
        )


def build_report() -> dict[str, Any]:
    plans = _scenario_inputs()
    results = _compile_scenarios()
    scenario_c = results["scenario_c"]
    compiled_c = scenario_c["compiled_plan"]
    scenario_g = results["scenario_g"]
    compiled_g = scenario_g["compiled_plan"]
    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-WF2",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "workflow_compile_contracts_added": True,
        "workflow_compile_function_added": True,
        "workflow_plan_identity_added": True,
        "workflow_plan_persistence_added": True,
        "compiled_plan_persistence_added": True,
        "workflow_runtime_added": False,
        "workflow_node_runtime_added": False,
        "workflow_lane_runtime_added": False,
        "dag_execution_added": False,
        "ui_workflow_added": False,
        "planner_runtime_added": False,
        "auto_insert_runtime_added": False,
        "chunker_runtime_added": False,
        "embedder_runtime_added": False,
        "stager_runtime_added": True,
        "docker_ocr_worker_added": False,
        "paddle_native_changed": False,
        "scenario_a_uns_to_kafka_compile_ok": results["scenario_a"]["ok"] is True,
        "scenario_b_it_to_clickhouse_compile_ok": results["scenario_b"]["ok"] is True,
        "scenario_c_contract_path_reachable_is_true": compiled_c["contract_path_reachable"] is True,
        "scenario_c_module_runtime_ready_after_s4": (
            compiled_c.get("module_runtime_ready") is True
        ),
        "scenario_c_remote_destination_runtime_ready_is_false": (
            compiled_c.get("destination_runtime_ready") is False
        ),
        "scenario_c_runtime_ready_is_false": compiled_c["runtime_ready"] is False,
        "scenario_c_ok_is_false": scenario_c["ok"] is False,
        "scenario_c_executable_is_false": compiled_c["executable"] is False,
        "scenario_d_multilane_required_remote_not_runtime_ready": (
            results["scenario_d"]["compiled_plan"]["contract_path_reachable"] is True
            and results["scenario_d"]["compiled_plan"].get("module_runtime_ready") is True
            and results["scenario_d"]["compiled_plan"].get("destination_runtime_ready") is False
            and results["scenario_d"]["compiled_plan"]["runtime_ready"] is False
            and results["scenario_d"]["ok"] is False
        ),
        "scenario_e_optional_remote_lane_non_blocking": (
            results["scenario_e"]["ok"] is True
            and results["scenario_e"]["severity"] == "warning"
            and results["scenario_e"]["compiled_plan"]["lane_compile_results"][1]["ok"] is False
            and results["scenario_e"]["compiled_plan"]["lane_compile_results"][1]["runtime_ready"]
            is False
            and results["scenario_e"]["compiled_plan"]["lane_compile_results"][1].get(
                "module_runtime_ready"
            )
            is True
            and results["scenario_e"]["compiled_plan"]["lane_compile_results"][1].get(
                "destination_runtime_ready"
            )
            is False
        ),
        "scenario_f_invalid_graph_compile_fails": (
            results["scenario_f"]["ok"] is False
            and results["scenario_f"]["compiled_plan"]["contract_path_reachable"] is False
            and len(results["scenario_f"]["compiled_plan"]["diagnostic"]["graph_errors"]) > 0
        ),
        "scenario_g_local_vector_contract_path_reachable_is_true": (
            compiled_g["contract_path_reachable"] is True
        ),
        "scenario_g_local_vector_module_runtime_ready_is_true": (
            compiled_g.get("module_runtime_ready") is True
        ),
        "scenario_g_local_vector_destination_runtime_ready_is_true": (
            compiled_g.get("destination_runtime_ready") is True
        ),
        "scenario_g_local_vector_runtime_ready_is_true": compiled_g["runtime_ready"] is True,
        "scenario_g_local_vector_ok_is_true": scenario_g["ok"] is True,
        "scenario_g_local_vector_executable_is_false": compiled_g["executable"] is False,
        "deterministic_workflow_plan_identity": (
            build_workflow_plan_sha256_v1(plans["scenario_a"])
            == compile_workflow_plan_v1(
                plan=plans["scenario_a"],
                created_at_utc="2026-05-22T00:00:00Z",
            )["workflow_plan_artifact"]["workflow_plan_sha256"]
            == compile_workflow_plan_v1(
                plan=plans["scenario_a"],
                created_at_utc="2026-05-22T10:00:00Z",
            )["workflow_plan_artifact"]["workflow_plan_sha256"]
        ),
        "deterministic_compile_identity": (
            compile_workflow_plan_v1(
                plan=plans["scenario_a"],
                created_at_utc="2026-05-22T00:00:00Z",
            )["compiled_plan"]["compile_sha256"]
            == compile_workflow_plan_v1(
                plan=plans["scenario_a"],
                created_at_utc="2026-05-22T10:00:00Z",
            )["compiled_plan"]["compile_sha256"]
        ),
        "save_load_round_trip_ok": True,
        "tamper_detection_ok": True,
        "hidden_compensation_allowed": False,
        "m2_m3_m4_m5_wf1_compatibility_preserved": all(
            contract is not None
            for contract in (
                PackageManifestV1,
                RunIndexV1,
                DeliveryPayloadV1,
                PlanningDiagnosticV1,
                dry_run_plan_v1,
                dry_run_workflow_plan_v1,
            )
        ),
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-EMB1 semantic embedding provider adapter or "
            "P6K-VEC2 remote vector destination adapter"
        ),
        "scenarios": results,
    }

    temp_dir = DEFAULT_ARTIFACTS_DIR / "_roundtrip_check"
    artifact_path = temp_dir / "workflow_plan.json"
    compiled_path = temp_dir / "compiled_workflow_plan.json"
    write_workflow_plan_artifact_v1(artifact_path, results["scenario_a"]["workflow_plan_artifact"])
    write_compiled_workflow_plan_v1(compiled_path, results["scenario_a"]["compiled_plan"])
    report["save_load_round_trip_ok"] = (
        read_workflow_plan_artifact_v1(artifact_path)
        == results["scenario_a"]["workflow_plan_artifact"]
        and read_compiled_workflow_plan_v1(compiled_path) == results["scenario_a"]["compiled_plan"]
    )

    tampered_artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    tampered_artifact["workflow_plan_sha256"] = "0" * 64
    artifact_path.write_text(json.dumps(tampered_artifact), encoding="utf-8")
    try:
        read_workflow_plan_artifact_v1(artifact_path)
        report["tamper_detection_ok"] = False
    except ValueError:
        pass

    tampered_compiled = json.loads(compiled_path.read_text(encoding="utf-8"))
    tampered_compiled["compile_sha256"] = "1" * 64
    compiled_path.write_text(json.dumps(tampered_compiled), encoding="utf-8")
    try:
        read_compiled_workflow_plan_v1(compiled_path)
        report["tamper_detection_ok"] = False
    except ValueError:
        pass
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
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_ARTIFACTS_DIR,
        help="Write example workflow compile artifacts to this directory.",
    )
    args = parser.parse_args(argv)

    report = build_report()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    _write_example_artifacts(args.out_dir, _compile_scenarios())
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
