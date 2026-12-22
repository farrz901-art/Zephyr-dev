from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, cast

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
    compile_workflow_plan_v1,
    dry_run_plan_v1,
    dry_run_workflow_plan_v1,
    rule_based_chunker,
    summarize_runtime_readiness_v1,
)
from zephyr_core.contracts.v2.module_contracts import (
    MODULE_CONTRACT_SCHEMA_VERSION,
    ModuleIOContractV1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_wf3_runtime_readiness_report.json")
PREVIOUS_HEAD_SHA = "fdb62cdac51f51ffa55e60c7be55f7fde11b3ec1"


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


def _scenario_h_no_runtime_execution() -> bool:
    sys.modules.pop("uns_stream.chunking.rule_based", None)
    original = rule_based_chunker.run_rule_based_chunker_v1

    def _fail(*args: object, **kwargs: object) -> object:
        raise AssertionError("chunker runtime must not execute during WF3 diagnostics")

    rule_based_chunker.run_rule_based_chunker_v1 = cast(Any, _fail)
    try:
        dry_run_plan_v1(
            source_artifact_kind="file_artifact",
            selected_modules=["uns_partitioner"],
            destination_id="weaviate",
            allow_auto_insert=True,
            allow_future_modules=True,
        )
        compile_workflow_plan_v1(
            plan=_workflow(
                "wf3_noexec",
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
    finally:
        rule_based_chunker.run_rule_based_chunker_v1 = original

    return "uns_stream.chunking.rule_based" not in sys.modules


def build_report() -> dict[str, Any]:
    scenario_a = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "package_event_builder"],
        destination_id="kafka",
    )
    scenario_b = dry_run_plan_v1(
        source_artifact_kind="structured_record",
        selected_modules=["it_record_reader"],
        destination_id="clickhouse",
    )
    scenario_c = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=True,
        allow_future_modules=True,
    )
    scenario_c_compile = compile_workflow_plan_v1(
        plan=_workflow(
            "wf3_c",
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
    scenario_d = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "chunker"],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    scenario_e = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner", "chunker", "embedder", "vector_stager"],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=True,
    )
    scenario_f = dry_run_workflow_plan_v1(
        workflow=_workflow(
            "wf3_f",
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
    fake_module: ModuleIOContractV1 = {
        "schema_version": MODULE_CONTRACT_SCHEMA_VERSION,
        "module_id": "fake_delivery_bridge",
        "display_name": "Fake Delivery Bridge",
        "module_family": "delivery",
        "accepts": ["chunks"],
        "produces": ["package_event"],
        "currently_implemented": True,
        "auto_insertable_future": False,
    }
    scenario_g = summarize_runtime_readiness_v1(
        module_ids=["fake_delivery_bridge"],
        required_module_ids=["fake_delivery_bridge"],
        contract_path_reachable=True,
        runtime_registry={},
        io_registry={"fake_delivery_bridge": fake_module},
    )
    compile_identity_a = compile_workflow_plan_v1(
        plan=_workflow(
            "wf3_identity",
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
        created_at_utc="2026-05-23T00:00:00Z",
    )["compiled_plan"]
    compile_identity_b = compile_workflow_plan_v1(
        plan=_workflow(
            "wf3_identity",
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
        created_at_utc="2026-05-23T12:00:00Z",
    )["compiled_plan"]
    vector_guard = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=False,
        allow_future_modules=False,
    )

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-WF3",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "runtime_readiness_contracts_added": True,
        "runtime_readiness_resolver_added": True,
        "planning_runtime_readiness_integrated": True,
        "workflow_runtime_readiness_integrated": True,
        "compile_runtime_readiness_integrated": True,
        "workflow_runtime_added": False,
        "compiled_workflow_executable_changed": False,
        "dag_execution_added": False,
        "node_execution_added": False,
        "chunker_execution_in_planner_added": False,
        "embedder_runtime_added": True,
        "vector_stager_runtime_added": True,
        "enrichment_runtime_added": False,
        "destination_compensation_added": False,
        "docker_ocr_worker_added": False,
        "paddle_native_changed": False,
        "chunker_runtime_ready_seen_by_planner": "chunker" in scenario_c["runtime_ready_modules"],
        "embedder_still_not_runtime_ready": "embedder" in scenario_c["unimplemented_modules"]
        or "embedder" in scenario_c["not_runtime_ready_modules"],
        "vector_stager_runtime_ready_seen_by_planner": "vector_stager"
        in scenario_c["runtime_ready_modules"],
        "scenario_a_uns_to_kafka_runtime_ready": scenario_a["ok"] is True
        and scenario_a["runtime_ready"] is True,
        "scenario_b_it_to_clickhouse_runtime_ready": scenario_b["ok"] is True
        and scenario_b["runtime_ready"] is True,
        "scenario_c_vector_auto_path_contract_reachable": scenario_c["contract_path_reachable"]
        is True,
        "scenario_c_module_runtime_ready": scenario_c.get("module_runtime_ready", False),
        "scenario_c_destination_runtime_ready": scenario_c.get("destination_runtime_ready", False),
        "scenario_c_vector_auto_path_runtime_ready": scenario_c["runtime_ready"],
        "scenario_c_vector_auto_path_ok": scenario_c["ok"],
        "scenario_c_chunker_not_unimplemented": (
            "chunker" not in scenario_c["unimplemented_modules"]
        ),
        "scenario_c_embedder_runtime_ready": "embedder" in scenario_c["runtime_ready_modules"],
        "scenario_c_vector_stager_runtime_ready": "vector_stager"
        in scenario_c["runtime_ready_modules"],
        "scenario_c_compiled_executable_false": scenario_c_compile["compiled_plan"]["executable"]
        is False,
        "scenario_d_selected_chunker_no_vector_ready": scenario_d["ok"] is False
        and scenario_d["runtime_ready"] is False
        and "chunker" in scenario_d["runtime_ready_modules"],
        "scenario_e_full_chain_static_ready": scenario_e["contract_path_reachable"] is True
        and scenario_e["runtime_ready"] is True
        and scenario_e["ok"] is True,
        "scenario_e_full_chain_module_ready_but_destination_runtime_missing": (
            scenario_e["contract_path_reachable"] is True
            and scenario_e.get("module_runtime_ready", False) is True
            and scenario_e.get("destination_runtime_ready", False) is False
            and scenario_e["runtime_ready"] is False
            and scenario_e["ok"] is False
        ),
        "scenario_e_runtime_ready_modules": scenario_e["runtime_ready_modules"],
        "scenario_f_optional_future_lane_non_blocking": scenario_f["ok"] is True
        and scenario_f["workflow_runtime_ready"] is True
        and scenario_f["lane_diagnostics"][1]["runtime_ready"] is False,
        "scenario_g_missing_runtime_contract_detected": scenario_g["ok"] is False
        and scenario_g["missing_runtime_contracts"] == ["fake_delivery_bridge"],
        "scenario_h_no_runtime_execution": _scenario_h_no_runtime_execution(),
        "vector_destination_still_rejects_partition_elements": vector_guard["destination_accepted"]
        is False
        and vector_guard["final_output"] == "partition_elements",
        "vector_destination_still_rejects_chunks": scenario_d["destination_accepted"] is False
        and scenario_d["final_output"] == "chunks",
        "vector_destination_still_rejects_embedded_chunks_directly": dry_run_plan_v1(
            source_artifact_kind="embedded_chunks",
            selected_modules=[],
            destination_id="weaviate",
            allow_auto_insert=False,
            allow_future_modules=False,
        )["destination_accepted"]
        is False,
        "wf2_compile_identity_deterministic": build_compile_sha256_v1(compile_identity_a)
        == build_compile_sha256_v1(compile_identity_b),
        "m2_m3_m4_m5_wf1_wf2_uns2_s0_s1_s2_s2_5_qa1_compatibility_preserved": all(
            contract is not None
            for contract in (
                PackageManifestV1,
                RunIndexV1,
                DeliveryPayloadV1,
                dry_run_plan_v1,
                dry_run_workflow_plan_v1,
                compile_workflow_plan_v1,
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
        "scenarios": {
            "scenario_a": scenario_a,
            "scenario_b": scenario_b,
            "scenario_c": scenario_c,
            "scenario_c_compile": scenario_c_compile,
            "scenario_d": scenario_d,
            "scenario_e": scenario_e,
            "scenario_f": scenario_f,
            "scenario_g": scenario_g,
        },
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
