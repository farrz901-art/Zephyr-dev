from __future__ import annotations

import copy
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    WorkflowPlanInputV1,
    bridge_static_plan_to_pipeline_spec_v1,
    build_pipeline_bridge_input_from_compiled_workflow_v1,
    build_pipeline_bridge_input_from_planning_diagnostic_v1,
    canonical_pipeline_json_v1,
    compile_workflow_plan_v1,
    dry_run_plan_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_CHUNK_ID_0 = "chunk_v1_2e4347dc4f86eb17cbf6b35fbf8941f8ff7acb98264dd72d01a6ceadbd26b100"
_TEXT_SHA_ALPHA = "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"


def _chunk_source() -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "part_demo",
        "source_element_ids": ["el_1"],
        "source_sha256": None,
        "page_number": 1,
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
                    "source": _chunk_source(),
                }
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


def test_bridge_builds_chunks_to_local_vector_spec(tmp_path: Path) -> None:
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
    )
    result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_a",
        pipeline_id="pipe2_a",
        output_dir=tmp_path / "pipe2_a",
    )

    assert result["ok"] is True
    assert result["pipeline_spec"] is not None
    assert [step["step_id"] for step in result["pipeline_spec"]["steps"]] == [
        "embed",
        "stage",
        "write",
    ]
    assert result["pipeline_spec"]["steps"][-1]["runtime_id"] == "local_vector"


def test_bridge_builds_compiled_workflow_lane_without_mutation(tmp_path: Path) -> None:
    workflow = _workflow(
        "wf_pipe2_compiled",
        source_ref="chunks",
        module_refs=["embedder", "vector_stager"],
        destination_ref="fake_remote_vector",
    )
    compiled = compile_workflow_plan_v1(plan=workflow)["compiled_plan"]
    compiled_before = copy.deepcopy(compiled)

    bridge_input = build_pipeline_bridge_input_from_compiled_workflow_v1(
        bridge_id="bridge_compiled",
        input_artifact=cast("Any", _chunks_input()),
        compiled_workflow=compiled,
        provider_mode="fake_semantic",
    )
    result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_b",
        pipeline_id="pipe2_b",
        output_dir=tmp_path / "pipe2_b",
    )

    assert compiled["executable"] is False
    assert compiled == compiled_before
    assert result["ok"] is True
    assert result["pipeline_spec"] is not None
    assert result["pipeline_spec"]["steps"][-1]["runtime_id"] == "fake_remote_vector"
    assert result["compile_id"] == compiled["compile_id"]
    assert result["workflow_plan_id"] == compiled["workflow_plan_id"]


def test_bridge_rejects_source_runtime_and_live_destination(tmp_path: Path) -> None:
    source_runtime_input = {
        "schema_version": 1,
        "bridge_id": "bridge_bad_source",
        "source_kind": "manual_static_lane",
        "lane_id": None,
        "input_artifact": {
            "schema_version": 1,
            "artifact_kind": "raw_file",
            "artifact_id": "raw_file_v1_demo",
            "payload": {"path": "demo.txt"},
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
    live_destination_input = {
        "schema_version": 1,
        "bridge_id": "bridge_bad_live",
        "source_kind": "manual_static_lane",
        "lane_id": None,
        "input_artifact": _chunks_input(),
        "selected_modules": ["embedder", "vector_stager"],
        "destination_id": "weaviate_compatible",
        "final_output": "vector_payload",
        "contract_path_reachable": True,
        "module_runtime_ready": True,
        "destination_runtime_ready": False,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
        "provider_mode": "deterministic_local",
    }

    source_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=cast("Any", source_runtime_input),
        run_id="run_bad_source",
        pipeline_id="pipe2_bad_source",
        output_dir=tmp_path / "bad_source",
    )
    live_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=cast("Any", live_destination_input),
        run_id="run_bad_live",
        pipeline_id="pipe2_bad_live",
        output_dir=tmp_path / "bad_live",
    )

    assert source_result["ok"] is False
    assert source_result["decision"]["reason_code"] == "source_or_partition_runtime_not_allowed"
    assert live_result["ok"] is False
    assert live_result["decision"]["reason_code"] in {
        "live_provider_or_destination_not_allowed",
        "destination_runtime_not_ready",
    }


def test_bridge_rejects_invalid_module_chain_and_hidden_compensation(tmp_path: Path) -> None:
    invalid_chain_input = {
        "schema_version": 1,
        "bridge_id": "bridge_invalid_chain",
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
    hidden_comp_input = {
        "schema_version": 1,
        "bridge_id": "bridge_hidden_comp",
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

    invalid_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=cast("Any", invalid_chain_input),
        run_id="run_invalid_chain",
        pipeline_id="pipe2_invalid_chain",
        output_dir=tmp_path / "invalid_chain",
    )
    hidden_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=cast("Any", hidden_comp_input),
        run_id="run_hidden_comp",
        pipeline_id="pipe2_hidden_comp",
        output_dir=tmp_path / "hidden_comp",
    )

    assert invalid_result["ok"] is False
    assert invalid_result["decision"]["reason_code"] == "invalid_module_chain"
    assert invalid_result["decision"]["missing_runtime_ids"] == ["embedder"]
    assert hidden_result["ok"] is False
    assert hidden_result["decision"]["reason_code"] == "hidden_compensation_not_allowed"


def test_bridge_partition_path_and_deterministic_spec(tmp_path: Path) -> None:
    planning = dry_run_plan_v1(
        source_artifact_kind="partition_elements",
        selected_modules=["chunker", "embedder", "vector_stager"],
        destination_id="local_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_partition",
        input_artifact=cast("Any", _partition_input()),
        planning_diagnostic=planning,
        metadata={"collection_name": "pipe2c"},
    )

    left = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_c",
        pipeline_id="pipe2_c",
        output_dir=tmp_path / "left",
    )
    right = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_c",
        pipeline_id="pipe2_c",
        output_dir=tmp_path / "left",
    )

    assert left["ok"] is True
    assert left["pipeline_spec"] is not None
    assert [step["step_id"] for step in left["pipeline_spec"]["steps"]] == [
        "chunk",
        "embed",
        "stage",
        "write",
    ]
    assert right["pipeline_spec"] is not None
    assert canonical_pipeline_json_v1(left["pipeline_spec"]) == canonical_pipeline_json_v1(
        right["pipeline_spec"]
    )
