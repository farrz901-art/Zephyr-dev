from __future__ import annotations

import argparse
import importlib
import json
import shutil
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import (
    WorkflowPlanInputV1,
    bridge_static_plan_to_pipeline_spec_v1,
    build_pipeline_bridge_input_from_compiled_workflow_v1,
    build_pipeline_bridge_input_from_planning_diagnostic_v1,
    canonical_pipeline_json_v1,
    compile_workflow_plan_v1,
    dry_run_plan_v1,
)
from zephyr_ingest.pipeline.local_executor import run_local_pipeline_v1


def _import_audit_module(module_name: str) -> Any:
    if __package__ in {None, ""}:
        return importlib.import_module(module_name)
    return importlib.import_module(f"tools.{module_name}")


emb1_audit = _import_audit_module("p6k_emb1_semantic_embedding_provider_adapter_audit")
pipe1_audit = _import_audit_module("p6k_pipe1_local_pipeline_execution_audit")
vec2_audit = _import_audit_module("p6k_vec2_remote_vector_destination_adapter_audit")

DEFAULT_REPORT_PATH = Path("validation/p6k_pipe2_plan_to_pipeline_bridge_report.json")
DEFAULT_OUT_DIR = Path("validation/pipe2_plan_to_pipeline_artifacts")
PREVIOUS_HEAD_SHA = "ba9bdf87227c7f18ff27202af9b841d8ba75e5a0"
_CHUNK_ID_0 = "chunk_v1_2e4347dc4f86eb17cbf6b35fbf8941f8ff7acb98264dd72d01a6ceadbd26b100"
_CHUNK_ID_1 = "chunk_v1_0b2dbaf0ee03f8543fe89054df6d79c6747c3272b804b89fb61f1d44f17bfdfd"
_TEXT_SHA_ALPHA = "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
_TEXT_SHA_BETA = "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3"


def _chunk_source(page_number: int | None = 1) -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "part_demo",
        "source_element_ids": ["el_1"],
        "source_sha256": None,
        "page_number": page_number,
    }


def _chunks_input() -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": "chunks",
        "artifact_id": "chunks_v1_demo",
        "payload": {
            "chunks": [
                {
                    "schema_version": 1,
                    "chunk_id": _CHUNK_ID_0,
                    "chunk_index": 0,
                    "strategy": "by_character",
                    "text": "Alpha growth held steady.",
                    "text_sha256": _TEXT_SHA_ALPHA,
                    "char_start": 0,
                    "char_end": 25,
                    "source": _chunk_source(1),
                    "metadata": {"section": "alpha"},
                },
                {
                    "schema_version": 1,
                    "chunk_id": _CHUNK_ID_1,
                    "chunk_index": 1,
                    "strategy": "by_character",
                    "text": "Beta demand remained stable.",
                    "text_sha256": _TEXT_SHA_BETA,
                    "char_start": 26,
                    "char_end": 54,
                    "source": _chunk_source(2),
                    "metadata": {"section": "beta"},
                },
            ]
        },
    }


def _partition_input() -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": "partition_elements",
        "artifact_id": "partition_elements_v1_demo",
        "payload": {
            "elements": [
                {
                    "element_id": "el_1",
                    "type": "Title",
                    "text": "Quarterly Report",
                    "metadata": {"page_number": 1},
                },
                {
                    "element_id": "el_2",
                    "type": "NarrativeText",
                    "text": "Revenue grew steadily across all segments.",
                    "metadata": {"page_number": 1},
                },
                {
                    "element_id": "el_3",
                    "type": "NarrativeText",
                    "text": "Asia Pacific led growth while EMEA remained stable.",
                    "metadata": {"page_number": 2},
                },
            ]
        },
    }


def _workflow(
    workflow_id: str,
    *,
    source_ref: str,
    module_refs: list[str],
    destination_ref: str,
) -> WorkflowPlanInputV1:
    nodes: list[dict[str, object]] = [
        {
            "schema_version": 1,
            "node_id": "src",
            "node_type": "source",
            "lane_id": "lane_vector",
            "ref": source_ref,
            "display_name": "src",
        }
    ]
    edges: list[dict[str, object]] = []
    previous_node_id = "src"
    for index, module_ref in enumerate(module_refs, start=1):
        node_id = f"mod_{index}"
        nodes.append(
            {
                "schema_version": 1,
                "node_id": node_id,
                "node_type": "module",
                "lane_id": "lane_vector",
                "ref": module_ref,
                "display_name": node_id,
            }
        )
        edges.append(
            {
                "schema_version": 1,
                "edge_id": f"e_{index}",
                "from_node_id": previous_node_id,
                "to_node_id": node_id,
                "lane_id": "lane_vector",
            }
        )
        previous_node_id = node_id
    nodes.append(
        {
            "schema_version": 1,
            "node_id": "dest",
            "node_type": "destination",
            "lane_id": "lane_vector",
            "ref": destination_ref,
            "display_name": "dest",
        }
    )
    edges.append(
        {
            "schema_version": 1,
            "edge_id": f"e_{len(edges) + 1}",
            "from_node_id": previous_node_id,
            "to_node_id": "dest",
            "lane_id": "lane_vector",
        }
    )
    return cast(
        "WorkflowPlanInputV1",
        {
            "schema_version": 1,
            "workflow_id": workflow_id,
            "lanes": [
                {
                    "schema_version": 1,
                    "lane_id": "lane_vector",
                    "lane_kind": "uns",
                    "display_name": "lane_vector",
                    "required": True,
                    "allow_auto_insert": False,
                    "allow_future_modules": False,
                    "nodes": nodes,
                    "edges": edges,
                }
            ],
        },
    )


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(canonical_pipeline_json_v1(payload, pretty=True), encoding="utf-8")


def _run_generated_spec(
    *,
    bridge_result: Mapping[str, Any],
    scenario_dir: Path,
) -> dict[str, Any]:
    pipeline_spec = cast("dict[str, Any] | None", bridge_result["pipeline_spec"])
    if pipeline_spec is None:
        raise ValueError("Expected pipeline_spec for execution scenario")
    _write_json(scenario_dir / "pipeline_spec.json", pipeline_spec)
    return cast("dict[str, Any]", run_local_pipeline_v1(spec=cast("Any", pipeline_spec)))


def _scenario_a(out_dir: Path) -> dict[str, Any]:
    planning = dry_run_plan_v1(
        source_artifact_kind="chunks",
        selected_modules=["embedder", "vector_stager"],
        destination_id="local_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_a",
        input_artifact=cast("Any", _chunks_input()),
        planning_diagnostic=planning,
        metadata={"collection_name": "pipe2a"},
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_a",
        pipeline_id="pipe2_a",
        output_dir=out_dir,
    )
    execution = _run_generated_spec(bridge_result=bridge_result, scenario_dir=out_dir)
    return {
        "planning_diagnostic": planning,
        "bridge_input": bridge_input,
        "bridge_result": bridge_result,
        "pipeline_result": execution,
    }


def _scenario_b(out_dir: Path) -> dict[str, Any]:
    planning = dry_run_plan_v1(
        source_artifact_kind="chunks",
        selected_modules=["embedder", "vector_stager"],
        destination_id="fake_remote_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_b",
        input_artifact=cast("Any", _chunks_input()),
        planning_diagnostic=planning,
        provider_mode="fake_semantic",
        metadata={"collection_name": "pipe2b"},
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_b",
        pipeline_id="pipe2_b",
        output_dir=out_dir,
    )
    execution = _run_generated_spec(bridge_result=bridge_result, scenario_dir=out_dir)
    return {
        "planning_diagnostic": planning,
        "bridge_input": bridge_input,
        "bridge_result": bridge_result,
        "pipeline_result": execution,
    }


def _scenario_c(out_dir: Path) -> dict[str, Any]:
    planning = dry_run_plan_v1(
        source_artifact_kind="partition_elements",
        selected_modules=["chunker", "embedder", "vector_stager"],
        destination_id="local_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_c",
        input_artifact=cast("Any", _partition_input()),
        planning_diagnostic=planning,
        metadata={"collection_name": "pipe2c"},
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_c",
        pipeline_id="pipe2_c",
        output_dir=out_dir,
    )
    execution = _run_generated_spec(bridge_result=bridge_result, scenario_dir=out_dir)
    return {
        "planning_diagnostic": planning,
        "bridge_input": bridge_input,
        "bridge_result": bridge_result,
        "pipeline_result": execution,
    }


def _scenario_d() -> dict[str, Any]:
    bridge_input = {
        "schema_version": 1,
        "bridge_id": "bridge_d",
        "source_kind": "manual_static_lane",
        "lane_id": None,
        "input_artifact": {
            "schema_version": 1,
            "artifact_kind": "raw_file",
            "artifact_id": "raw_file_v1_demo",
            "payload": {"path": "report.pdf"},
        },
        "selected_modules": ["uns_partitioner"],
        "destination_id": "local_vector",
        "final_output": "vector_payload",
        "contract_path_reachable": True,
        "module_runtime_ready": True,
        "destination_runtime_ready": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
        "provider_mode": "deterministic_local",
    }
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=cast("Any", bridge_input),
        run_id="run_pipe2_d",
        pipeline_id="pipe2_d",
        output_dir="unused",
    )
    return {"bridge_input": bridge_input, "bridge_result": bridge_result}


def _scenario_e() -> dict[str, Any]:
    bridge_input = {
        "schema_version": 1,
        "bridge_id": "bridge_e",
        "source_kind": "manual_static_lane",
        "lane_id": None,
        "input_artifact": _chunks_input(),
        "selected_modules": ["embedder", "vector_stager"],
        "destination_id": "weaviate_compatible",
        "final_output": "vector_payload",
        "contract_path_reachable": True,
        "module_runtime_ready": True,
        "destination_runtime_ready": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
        "provider_mode": "deterministic_local",
    }
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=cast("Any", bridge_input),
        run_id="run_pipe2_e",
        pipeline_id="pipe2_e",
        output_dir="unused",
    )
    return {"bridge_input": bridge_input, "bridge_result": bridge_result}


def _scenario_f() -> dict[str, Any]:
    planning = dry_run_plan_v1(
        source_artifact_kind="chunks",
        selected_modules=["embedder", "vector_stager"],
        destination_id="local_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_f",
        input_artifact=cast("Any", _chunks_input()),
        planning_diagnostic=planning,
    )
    bridge_input["destination_runtime_ready"] = False
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_f",
        pipeline_id="pipe2_f",
        output_dir="unused",
    )
    return {"bridge_input": bridge_input, "bridge_result": bridge_result}


def _scenario_g() -> dict[str, Any]:
    bridge_input = {
        "schema_version": 1,
        "bridge_id": "bridge_g",
        "source_kind": "manual_static_lane",
        "lane_id": None,
        "input_artifact": _chunks_input(),
        "selected_modules": ["vector_stager"],
        "destination_id": "local_vector",
        "final_output": "vector_payload",
        "contract_path_reachable": True,
        "module_runtime_ready": True,
        "destination_runtime_ready": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
        "provider_mode": "deterministic_local",
    }
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=cast("Any", bridge_input),
        run_id="run_pipe2_g",
        pipeline_id="pipe2_g",
        output_dir="unused",
    )
    return {"bridge_input": bridge_input, "bridge_result": bridge_result}


def _scenario_h() -> dict[str, Any]:
    bridge_input = {
        "schema_version": 1,
        "bridge_id": "bridge_h",
        "source_kind": "manual_static_lane",
        "lane_id": None,
        "input_artifact": _chunks_input(),
        "selected_modules": ["embedder", "vector_stager"],
        "destination_id": "local_vector",
        "final_output": "embedded_chunks",
        "contract_path_reachable": True,
        "module_runtime_ready": True,
        "destination_runtime_ready": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
        "provider_mode": "deterministic_local",
    }
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=cast("Any", bridge_input),
        run_id="run_pipe2_h",
        pipeline_id="pipe2_h",
        output_dir="unused",
    )
    return {"bridge_input": bridge_input, "bridge_result": bridge_result}


def _scenario_i(tmp_path: Path) -> dict[str, Any]:
    planning = dry_run_plan_v1(
        source_artifact_kind="chunks",
        selected_modules=["embedder", "vector_stager"],
        destination_id="local_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_i",
        input_artifact=cast("Any", _chunks_input()),
        planning_diagnostic=planning,
        metadata={"collection_name": "pipe2i"},
    )
    left = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_i",
        pipeline_id="pipe2_i",
        output_dir=tmp_path / "pipe2_i",
    )
    right = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_i",
        pipeline_id="pipe2_i",
        output_dir=tmp_path / "pipe2_i",
    )
    return {
        "bridge_input": bridge_input,
        "left": left,
        "right": right,
    }


def _scenario_j() -> dict[str, Any]:
    workflow = _workflow(
        "wf_pipe2_j",
        source_ref="chunks",
        module_refs=["embedder", "vector_stager"],
        destination_ref="local_vector",
    )
    compiled = compile_workflow_plan_v1(plan=workflow)["compiled_plan"]
    bridge_input = build_pipeline_bridge_input_from_compiled_workflow_v1(
        bridge_id="bridge_j",
        input_artifact=cast("Any", _chunks_input()),
        compiled_workflow=compiled,
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_j",
        pipeline_id="pipe2_j",
        output_dir="unused",
    )
    return {
        "compiled_plan": compiled,
        "bridge_input": bridge_input,
        "bridge_result": bridge_result,
    }


def build_report(*, out_dir: Path | None = None) -> dict[str, Any]:
    artifact_root = DEFAULT_OUT_DIR if out_dir is None else out_dir
    if artifact_root.exists():
        shutil.rmtree(artifact_root)
    artifact_root.mkdir(parents=True, exist_ok=True)

    scenario_a = _scenario_a(artifact_root / "generated_chunks_to_local_vector")
    scenario_b = _scenario_b(artifact_root / "generated_chunks_to_fake_remote_vector")
    scenario_c = _scenario_c(artifact_root / "generated_partition_elements_to_local_vector")
    scenario_d = _scenario_d()
    scenario_e = _scenario_e()
    scenario_f = _scenario_f()
    scenario_g = _scenario_g()
    scenario_h = _scenario_h()
    scenario_i = _scenario_i(artifact_root)
    scenario_j = _scenario_j()

    pipe1_report = pipe1_audit.build_report(out_dir=artifact_root / "_pipe1_compat")
    vec2_report = vec2_audit.build_report(out_dir=artifact_root / "_vec2_compat")
    emb1_report = emb1_audit.build_report(out_dir=artifact_root / "_emb1_compat")

    scenario_a_result = cast("dict[str, Any]", scenario_a["pipeline_result"])
    scenario_b_result = cast("dict[str, Any]", scenario_b["pipeline_result"])
    scenario_c_result = cast("dict[str, Any]", scenario_c["pipeline_result"])
    scenario_a_bridge = cast("dict[str, Any]", scenario_a["bridge_result"])
    scenario_b_bridge = cast("dict[str, Any]", scenario_b["bridge_result"])
    scenario_c_bridge = cast("dict[str, Any]", scenario_c["bridge_result"])
    scenario_d_bridge = cast("dict[str, Any]", scenario_d["bridge_result"])
    scenario_e_bridge = cast("dict[str, Any]", scenario_e["bridge_result"])
    scenario_f_bridge = cast("dict[str, Any]", scenario_f["bridge_result"])
    scenario_g_bridge = cast("dict[str, Any]", scenario_g["bridge_result"])
    scenario_h_bridge = cast("dict[str, Any]", scenario_h["bridge_result"])
    scenario_j_compiled = cast("dict[str, Any]", scenario_j["compiled_plan"])
    scenario_j_bridge = cast("dict[str, Any]", scenario_j["bridge_result"])
    deterministic_left = cast("dict[str, Any]", scenario_i["left"])
    deterministic_right = cast("dict[str, Any]", scenario_i["right"])
    scenario_a_step_ids = [step["step_id"] for step in scenario_a_bridge["pipeline_spec"]["steps"]]
    scenario_b_write_runtime = scenario_b_bridge["pipeline_spec"]["steps"][-1]["runtime_id"]
    scenario_c_step_ids = [step["step_id"] for step in scenario_c_bridge["pipeline_spec"]["steps"]]
    chunks_spec_path = artifact_root / "generated_chunks_to_local_vector" / "pipeline_spec.json"
    remote_spec_path = (
        artifact_root / "generated_chunks_to_fake_remote_vector" / "pipeline_spec.json"
    )
    partition_spec_path = (
        artifact_root / "generated_partition_elements_to_local_vector" / "pipeline_spec.json"
    )
    chunks_manifest_path = (
        artifact_root / "generated_chunks_to_local_vector" / "pipeline_manifest.json"
    )
    remote_manifest_path = (
        artifact_root / "generated_chunks_to_fake_remote_vector" / "pipeline_manifest.json"
    )
    partition_manifest_path = (
        artifact_root / "generated_partition_elements_to_local_vector" / "pipeline_manifest.json"
    )
    chunks_result_path = artifact_root / "generated_chunks_to_local_vector" / "pipeline_result.json"
    remote_result_path = (
        artifact_root / "generated_chunks_to_fake_remote_vector" / "pipeline_result.json"
    )
    partition_result_path = (
        artifact_root / "generated_partition_elements_to_local_vector" / "pipeline_result.json"
    )

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-PIPE2",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "pipeline_bridge_contracts_added": True,
        "plan_to_pipeline_bridge_added": True,
        "workflow_runtime_added": False,
        "dag_execution_added": False,
        "source_execution_added": False,
        "unstructured_partition_execution_added": False,
        "compiled_workflow_executable_changed": False,
        "network_call_in_ordinary_tests": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "bridge_a_chunks_to_local_vector_spec_ok": (
            scenario_a_bridge["ok"] is True and scenario_a_step_ids == ["embed", "stage", "write"]
        ),
        "bridge_b_chunks_to_fake_remote_vector_spec_ok": (
            scenario_b_bridge["ok"] is True and scenario_b_write_runtime == "fake_remote_vector"
        ),
        "bridge_c_partition_elements_to_local_vector_spec_ok": (
            scenario_c_bridge["ok"] is True
            and scenario_c_step_ids == ["chunk", "embed", "stage", "write"]
        ),
        "bridge_d_source_partition_requirement_rejected": (
            scenario_d_bridge["ok"] is False
            and scenario_d_bridge["decision"]["reason_code"]
            == "source_or_partition_runtime_not_allowed"
        ),
        "bridge_e_live_provider_destination_rejected": (
            scenario_e_bridge["ok"] is False
            and scenario_e_bridge["decision"]["reason_code"]
            == "live_provider_or_destination_not_allowed"
        ),
        "bridge_f_not_runtime_ready_destination_rejected": (
            scenario_f_bridge["ok"] is False
            and scenario_f_bridge["decision"]["reason_code"] == "destination_runtime_not_ready"
        ),
        "bridge_g_invalid_module_chain_rejected": (
            scenario_g_bridge["ok"] is False
            and scenario_g_bridge["decision"]["reason_code"] == "invalid_module_chain"
        ),
        "bridge_h_hidden_compensation_rejected": (
            scenario_h_bridge["ok"] is False
            and scenario_h_bridge["decision"]["reason_code"] == "hidden_compensation_not_allowed"
        ),
        "bridge_i_deterministic_spec_ok": (
            deterministic_left["ok"] is True
            and deterministic_right["ok"] is True
            and canonical_pipeline_json_v1(deterministic_left["pipeline_spec"])
            == canonical_pipeline_json_v1(deterministic_right["pipeline_spec"])
        ),
        "bridge_j_compiled_workflow_non_executable": (
            scenario_j_compiled["executable"] is False and scenario_j_bridge["ok"] is True
        ),
        "bridge_k_generated_spec_execution_ok": (
            scenario_a_result["status"] == "success"
            and scenario_b_result["status"] == "success"
            and scenario_c_result["status"] == "success"
        ),
        "pipeline_spec_written": (
            chunks_spec_path.exists() and remote_spec_path.exists() and partition_spec_path.exists()
        ),
        "pipeline_manifest_written": (
            chunks_manifest_path.exists()
            and remote_manifest_path.exists()
            and partition_manifest_path.exists()
        ),
        "pipeline_result_written": (
            chunks_result_path.exists()
            and remote_result_path.exists()
            and partition_result_path.exists()
        ),
        "pipe1_executor_compatibility": (
            pipe1_report["pipeline_a_deterministic_local_to_local_vector_ok"] is True
            and pipe1_report["pipeline_b_fake_semantic_to_fake_remote_vector_ok"] is True
        ),
        "vec2_compatibility": vec2_report["fake_remote_vector_write_ok"] is True,
        "emb1_compatibility": emb1_report["fake_semantic_adapter_ok"] is True,
        "s2_s3_s4_vec1_compatibility": (
            pipe1_report["s2_chunker_compatibility"] is True
            and pipe1_report["s3_embedder_compatibility"] is True
            and pipe1_report["s4_vector_stager_compatibility"] is True
            and pipe1_report["vec1_local_vector_compatibility"] is True
        ),
        "m2_m3_m4_m5_wf1_wf2_wf3_qa1_compatibility_preserved": pipe1_report[
            "m2_m3_m4_m5_wf1_wf2_wf3_qa1_compatibility_preserved"
        ]
        is True,
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-SRC1 source artifact runtime boundary or P6K-VEC3 live Weaviate hardening"
        ),
        "scenarios": {
            "scenario_a": scenario_a,
            "scenario_b": scenario_b,
            "scenario_c": scenario_c,
            "scenario_d": scenario_d,
            "scenario_e": scenario_e,
            "scenario_f": scenario_f,
            "scenario_g": scenario_g,
            "scenario_h": scenario_h,
            "scenario_i": scenario_i,
            "scenario_j": scenario_j,
        },
    }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--json", action="store_true", help="Print the JSON report to stdout")
    parser.add_argument("--out", type=Path, default=None, help="Optional path to write the report")
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=None,
        help="Optional directory to write example pipeline artifacts",
    )
    args = parser.parse_args(argv)

    report = build_report(out_dir=args.out_dir)
    report_json = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n"

    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(report_json, encoding="utf-8")
    if args.json or args.out is None:
        print(report_json, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
