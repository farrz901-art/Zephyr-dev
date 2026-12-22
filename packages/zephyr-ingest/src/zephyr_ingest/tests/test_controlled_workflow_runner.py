from __future__ import annotations

import copy
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import WorkflowPlanInputV1, compile_workflow_plan_v1
from zephyr_ingest.workflow.controlled_runner import (
    default_controlled_workflow_run_spec_v1,
    run_controlled_workflow_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_TEXT_SHA_ALPHA = "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
_TEXT_SHA_BETA = "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3"


def _chunk_source(page_number: int = 1) -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "part_demo",
        "source_element_ids": [f"el_{page_number}"],
        "source_sha256": None,
        "page_number": page_number,
    }


def _pipeline_input_chunks() -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": "chunks",
        "artifact_id": "chunks_v1_demo",
        "payload": {
            "chunks": [
                {
                    "schema_version": 1,
                    "chunk_id": "chunk_v1_alpha",
                    "chunk_index": 0,
                    "strategy": "by_character",
                    "text": "Alpha growth held steady.",
                    "text_sha256": _TEXT_SHA_ALPHA,
                    "char_start": 0,
                    "char_end": 25,
                    "source": _chunk_source(1),
                },
                {
                    "schema_version": 1,
                    "chunk_id": "chunk_v1_beta",
                    "chunk_index": 1,
                    "strategy": "by_character",
                    "text": "Beta demand remained stable.",
                    "text_sha256": _TEXT_SHA_BETA,
                    "char_start": 26,
                    "char_end": 54,
                    "source": _chunk_source(2),
                },
            ]
        },
    }


def _inline_chunks_payload() -> dict[str, object]:
    return cast("dict[str, object]", _pipeline_input_chunks()["payload"])


def _inline_partition_payload() -> dict[str, object]:
    return {
        "elements": [
            {"element_id": "el_1", "type": "Title", "text": "Quarterly Report"},
            {
                "element_id": "el_2",
                "type": "NarrativeText",
                "text": "Revenue grew steadily across all segments.",
            },
        ]
    }


def _lane(
    *,
    selected_modules: list[str],
    destination_id: str,
    provider_mode: str,
    source_kind: str = "manual_static_lane",
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "lane_id": "lane_vector",
        "source_kind": source_kind,
        "selected_modules": selected_modules,
        "destination_id": destination_id,
        "final_output": "vector_payload",
        "provider_mode": provider_mode,
        "contract_path_reachable": True,
        "module_runtime_ready": True,
        "destination_runtime_ready": True,
        "metadata": {"collection_name": "pipe3_collection"},
    }


def _input(
    *,
    input_kind: str,
    source_id: str,
    payload: object | None = None,
    path: str | None = None,
    artifact_id: str | None = None,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "input_kind": input_kind,
        "source_id": source_id,
        "payload": payload,
        "path": path,
        "artifact_id": artifact_id,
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


def test_controlled_runner_direct_and_inline_paths(tmp_path: Path) -> None:
    direct_spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_direct",
        workflow_id="wf_direct",
        input=cast(
            "Any",
            _input(
                input_kind="pipeline_input_artifact",
                source_id="src_direct",
                payload=_pipeline_input_chunks(),
                artifact_id="chunks_v1_demo",
            ),
        ),
        lane=cast(
            "Any",
            _lane(
                selected_modules=["embedder", "vector_stager"],
                destination_id="local_vector",
                provider_mode="deterministic_local",
            ),
        ),
        output_dir=tmp_path / "direct",
    )
    direct_result = run_controlled_workflow_v1(spec=cast("Any", direct_spec))
    assert direct_result["status"] == "success"
    assert direct_result["final_artifact_kind"] == "local_vector_destination_write_result"
    assert (tmp_path / "direct" / "controlled_workflow_run_spec.json").exists()
    assert (tmp_path / "direct" / "controlled_workflow_manifest.json").exists()
    assert (tmp_path / "direct" / "pipeline" / "pipeline_manifest.json").exists()

    inline_spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_inline",
        workflow_id="wf_inline",
        input=cast(
            "Any",
            _input(
                input_kind="src1_inline_chunks",
                source_id="src_inline",
                payload=_inline_chunks_payload(),
            ),
        ),
        lane=cast(
            "Any",
            _lane(
                selected_modules=["embedder", "vector_stager"],
                destination_id="fake_remote_vector",
                provider_mode="fake_semantic",
            ),
        ),
        output_dir=tmp_path / "inline",
    )
    inline_result = run_controlled_workflow_v1(spec=cast("Any", inline_spec))
    assert inline_result["status"] == "success"
    assert inline_result["final_artifact_kind"] == "remote_vector_destination_write_result"


def test_controlled_runner_partition_and_local_file_paths(tmp_path: Path) -> None:
    partition_spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_partition",
        workflow_id="wf_partition",
        input=cast(
            "Any",
            _input(
                input_kind="src1_inline_partition_elements",
                source_id="src_partition",
                payload=_inline_partition_payload(),
            ),
        ),
        lane=cast(
            "Any",
            _lane(
                selected_modules=["chunker", "embedder", "vector_stager"],
                destination_id="local_vector",
                provider_mode="deterministic_local",
            ),
        ),
        output_dir=tmp_path / "partition",
    )
    partition_result = run_controlled_workflow_v1(spec=cast("Any", partition_spec))
    assert partition_result["status"] == "success"

    txt_path = tmp_path / "demo.txt"
    txt_path.write_text("alpha paragraph\n\nbeta paragraph\n", encoding="utf-8")
    txt_spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_txt",
        workflow_id="wf_txt",
        input=cast(
            "Any",
            _input(
                input_kind="src2_local_text_file_partition",
                source_id="src_txt",
                path=str(txt_path),
            ),
        ),
        lane=cast(
            "Any",
            _lane(
                selected_modules=["chunker", "embedder", "vector_stager"],
                destination_id="local_vector",
                provider_mode="deterministic_local",
            ),
        ),
        output_dir=tmp_path / "txt",
    )
    txt_result = run_controlled_workflow_v1(spec=cast("Any", txt_spec))
    assert txt_result["status"] == "success"
    assert txt_result["final_artifact_kind"] == "local_vector_destination_write_result"

    md_path = tmp_path / "demo.md"
    md_path.write_text("# Demo\n\n- first\n\nalpha beta\n", encoding="utf-8")
    md_spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_md",
        workflow_id="wf_md",
        input=cast(
            "Any",
            _input(
                input_kind="src2_local_markdown_file_partition",
                source_id="src_md",
                path=str(md_path),
            ),
        ),
        lane=cast(
            "Any",
            _lane(
                selected_modules=["chunker", "embedder", "vector_stager"],
                destination_id="fake_remote_vector",
                provider_mode="fake_semantic",
            ),
        ),
        output_dir=tmp_path / "md",
    )
    md_result = run_controlled_workflow_v1(spec=cast("Any", md_spec))
    assert md_result["status"] == "success"
    assert md_result["final_artifact_kind"] == "remote_vector_destination_write_result"


def test_controlled_runner_rejects_invalid_inputs_and_flags(tmp_path: Path) -> None:
    pdf_path = tmp_path / "demo.pdf"
    pdf_path.write_bytes(b"unsupported")
    pdf_spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_pdf",
        workflow_id="wf_pdf",
        input=cast(
            "Any",
            _input(
                input_kind="src2_local_text_file_partition",
                source_id="src_pdf",
                path=str(pdf_path),
            ),
        ),
        lane=cast(
            "Any",
            _lane(
                selected_modules=["chunker", "embedder", "vector_stager"],
                destination_id="local_vector",
                provider_mode="deterministic_local",
            ),
        ),
        output_dir=tmp_path / "pdf",
    )
    pdf_result = run_controlled_workflow_v1(spec=cast("Any", pdf_spec))
    assert pdf_result["status"] == "failed"
    assert (tmp_path / "pdf" / "pipeline" / "pipeline_manifest.json").exists() is False

    invalid_chain: dict[str, Any] = copy.deepcopy(cast("dict[str, Any]", pdf_spec))
    invalid_chain["input"] = _input(
        input_kind="src1_inline_chunks",
        source_id="src_inline_invalid",
        payload=_inline_chunks_payload(),
    )
    invalid_chain["lane"] = _lane(
        selected_modules=["vector_stager"],
        destination_id="local_vector",
        provider_mode="deterministic_local",
    )
    invalid_result = run_controlled_workflow_v1(spec=cast("Any", invalid_chain))
    assert invalid_result["status"] == "failed"

    existing_vector: dict[str, Any] = copy.deepcopy(invalid_chain)
    existing_vector["input"] = _input(
        input_kind="pipeline_input_artifact",
        source_id="src_vector",
        payload={
            "schema_version": 1,
            "artifact_kind": "existing_vector",
            "artifact_id": "existing_vector_v1_demo",
            "payload": {"existing_vectors": []},
        },
        artifact_id="existing_vector_v1_demo",
    )
    existing_vector["lane"] = _lane(
        selected_modules=["embedder", "vector_stager"],
        destination_id="local_vector",
        provider_mode="deterministic_local",
    )
    vector_result = run_controlled_workflow_v1(spec=cast("Any", existing_vector))
    assert vector_result["status"] == "failed"

    live_flags: dict[str, Any] = copy.deepcopy(invalid_chain)
    live_flags["allow_network"] = True
    flags_result = run_controlled_workflow_v1(spec=cast("Any", live_flags))
    assert flags_result["status"] == "failed"


def test_controlled_runner_deterministic_repeat_and_compiled_workflow_invariant(
    tmp_path: Path,
) -> None:
    chunks_payload = _pipeline_input_chunks()
    left_spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_repeat",
        workflow_id="wf_repeat",
        input=cast(
            "Any",
            _input(
                input_kind="pipeline_input_artifact",
                source_id="src_repeat",
                payload=chunks_payload,
                artifact_id="chunks_v1_demo",
            ),
        ),
        lane=cast(
            "Any",
            _lane(
                selected_modules=["embedder", "vector_stager"],
                destination_id="local_vector",
                provider_mode="deterministic_local",
                source_kind="compiled_workflow",
            ),
        ),
        output_dir=tmp_path / "left",
    )
    right_spec = copy.deepcopy(left_spec)
    right_spec["output_dir"] = str(tmp_path / "right")

    left_result = run_controlled_workflow_v1(spec=cast("Any", left_spec))
    right_result = run_controlled_workflow_v1(spec=cast("Any", right_spec))
    assert (
        left_result["manifest"]["stage_result_sha256"]
        == right_result["manifest"]["stage_result_sha256"]
    )
    assert left_result["manifest"]["result_sha256"] == right_result["manifest"]["result_sha256"]

    workflow = _workflow(
        "wf_pipe3_compiled_guard",
        source_ref="chunks",
        module_refs=["embedder", "vector_stager"],
        destination_ref="local_vector",
    )
    compiled = compile_workflow_plan_v1(plan=workflow)["compiled_plan"]
    assert compiled["executable"] is False
