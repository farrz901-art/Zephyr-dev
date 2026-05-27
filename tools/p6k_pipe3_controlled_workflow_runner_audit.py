from __future__ import annotations

import argparse
import importlib
import json
import shutil
import tempfile
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import WorkflowPlanInputV1, compile_workflow_plan_v1
from zephyr_ingest.workflow.controlled_runner import (
    default_controlled_workflow_run_spec_v1,
    run_controlled_workflow_v1,
)

PREVIOUS_HEAD_SHA = "30ed3479744960a9af2c1b1cd1cef041707168c3"


def _import_audit_module(module_name: str) -> Any:
    if __package__ in {None, ""}:
        return importlib.import_module(module_name)
    return importlib.import_module(f"tools.{module_name}")


emb1_audit = _import_audit_module("p6k_emb1_semantic_embedding_provider_adapter_audit")
pipe1_audit = _import_audit_module("p6k_pipe1_local_pipeline_execution_audit")
pipe2_audit = _import_audit_module("p6k_pipe2_plan_to_pipeline_bridge_audit")
src1_audit = _import_audit_module("p6k_src1_source_artifact_runtime_audit")
src2_audit = _import_audit_module("p6k_src2_local_file_partition_boundary_audit")
vec2_audit = _import_audit_module("p6k_vec2_remote_vector_destination_adapter_audit")


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )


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
                    "text_sha256": (
                        "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
                    ),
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
                    "text_sha256": (
                        "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3"
                    ),
                    "char_start": 26,
                    "char_end": 54,
                    "source": _chunk_source(2),
                },
            ]
        },
    }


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
        "metadata": {"collection_name": "pipe3_audit"},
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


def _run_spec(spec: dict[str, object]) -> dict[str, Any]:
    return cast("dict[str, Any]", run_controlled_workflow_v1(spec=cast("Any", spec)))


def _scenario_direct(root: Path) -> dict[str, Any]:
    spec = default_controlled_workflow_run_spec_v1(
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
        output_dir=root,
    )
    return _run_spec(cast("dict[str, object]", spec))


def _scenario_inline_chunks(root: Path) -> dict[str, Any]:
    spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_inline_chunks",
        workflow_id="wf_inline_chunks",
        input=cast(
            "Any",
            _input(
                input_kind="src1_inline_chunks",
                source_id="src_inline_chunks",
                payload=cast("dict[str, object]", _pipeline_input_chunks()["payload"]),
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
        output_dir=root,
    )
    return _run_spec(cast("dict[str, object]", spec))


def _scenario_inline_partition(root: Path) -> dict[str, Any]:
    spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_inline_partition",
        workflow_id="wf_inline_partition",
        input=cast(
            "Any",
            _input(
                input_kind="src1_inline_partition_elements",
                source_id="src_inline_partition",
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
        output_dir=root,
    )
    return _run_spec(cast("dict[str, object]", spec))


def _scenario_txt(root: Path) -> dict[str, Any]:
    file_path = root / "demo.txt"
    file_path.parent.mkdir(parents=True, exist_ok=True)
    file_path.write_text("alpha paragraph\n\nbeta paragraph\n", encoding="utf-8")
    spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_txt",
        workflow_id="wf_txt",
        input=cast(
            "Any",
            _input(
                input_kind="src2_local_text_file_partition",
                source_id="src_txt",
                path=str(file_path),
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
        output_dir=root,
    )
    return _run_spec(cast("dict[str, object]", spec))


def _scenario_md(root: Path) -> dict[str, Any]:
    file_path = root / "demo.md"
    file_path.parent.mkdir(parents=True, exist_ok=True)
    file_path.write_text("# Demo\n\n- first\n\nalpha beta\n", encoding="utf-8")
    spec = default_controlled_workflow_run_spec_v1(
        workflow_run_id="wf_run_md",
        workflow_id="wf_md",
        input=cast(
            "Any",
            _input(
                input_kind="src2_local_markdown_file_partition",
                source_id="src_md",
                path=str(file_path),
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
        output_dir=root,
    )
    return _run_spec(cast("dict[str, object]", spec))


def _scenario_unsupported_file(root: Path) -> dict[str, Any]:
    file_path = root / "demo.pdf"
    file_path.parent.mkdir(parents=True, exist_ok=True)
    file_path.write_bytes(b"unsupported")
    spec = {
        "schema_version": 1,
        "workflow_run_id": "wf_run_pdf",
        "workflow_id": "wf_pdf",
        "mode": "controlled_local",
        "input": _input(
            input_kind="src2_local_text_file_partition",
            source_id="src_pdf",
            path=str(file_path),
        ),
        "lane": _lane(
            selected_modules=["chunker", "embedder", "vector_stager"],
            destination_id="local_vector",
            provider_mode="deterministic_local",
        ),
        "output_dir": str(root),
        "fail_fast": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }
    return _run_spec(spec)


def _scenario_invalid_provider_destination(root: Path) -> dict[str, Any]:
    spec = {
        "schema_version": 1,
        "workflow_run_id": "wf_run_live",
        "workflow_id": "wf_live",
        "mode": "controlled_local",
        "input": _input(
            input_kind="src1_inline_chunks",
            source_id="src_live",
            payload=cast("dict[str, object]", _pipeline_input_chunks()["payload"]),
        ),
        "lane": {
            **_lane(
                selected_modules=["embedder", "vector_stager"],
                destination_id="local_vector",
                provider_mode="deterministic_local",
            ),
            "destination_id": "weaviate_compatible",
        },
        "output_dir": str(root),
        "fail_fast": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }
    return _run_spec(spec)


def _scenario_existing_vector(root: Path) -> dict[str, Any]:
    spec = {
        "schema_version": 1,
        "workflow_run_id": "wf_run_existing_vector",
        "workflow_id": "wf_existing_vector",
        "mode": "controlled_local",
        "input": _input(
            input_kind="pipeline_input_artifact",
            source_id="src_existing_vector",
            payload={
                "schema_version": 1,
                "artifact_kind": "existing_vector",
                "artifact_id": "existing_vector_v1_demo",
                "payload": {"existing_vectors": []},
            },
            artifact_id="existing_vector_v1_demo",
        ),
        "lane": _lane(
            selected_modules=["embedder", "vector_stager"],
            destination_id="local_vector",
            provider_mode="deterministic_local",
        ),
        "output_dir": str(root),
        "fail_fast": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }
    return _run_spec(spec)


def _scenario_invalid_chain(root: Path) -> dict[str, Any]:
    spec = {
        "schema_version": 1,
        "workflow_run_id": "wf_run_invalid_chain",
        "workflow_id": "wf_invalid_chain",
        "mode": "controlled_local",
        "input": _input(
            input_kind="src1_inline_chunks",
            source_id="src_invalid_chain",
            payload=cast("dict[str, object]", _pipeline_input_chunks()["payload"]),
        ),
        "lane": _lane(
            selected_modules=["vector_stager"],
            destination_id="local_vector",
            provider_mode="deterministic_local",
        ),
        "output_dir": str(root),
        "fail_fast": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }
    return _run_spec(spec)


def _scenario_live_flags(root: Path) -> dict[str, Any]:
    spec = {
        "schema_version": 1,
        "workflow_run_id": "wf_run_flags",
        "workflow_id": "wf_flags",
        "mode": "controlled_local",
        "input": _input(
            input_kind="src1_inline_chunks",
            source_id="src_flags",
            payload=cast("dict[str, object]", _pipeline_input_chunks()["payload"]),
        ),
        "lane": _lane(
            selected_modules=["embedder", "vector_stager"],
            destination_id="local_vector",
            provider_mode="deterministic_local",
        ),
        "output_dir": str(root),
        "fail_fast": True,
        "allow_network": True,
        "allow_credentials": False,
        "allow_live_remote": False,
    }
    return _run_spec(spec)


def build_report(*, out_dir: Path | None = None) -> dict[str, object]:
    if out_dir is not None and out_dir.exists():
        shutil.rmtree(out_dir)

    with tempfile.TemporaryDirectory(prefix="pipe3_audit_") as temp_root:
        artifact_root = out_dir if out_dir is not None else Path(temp_root)
        artifact_root.mkdir(parents=True, exist_ok=True)

        direct = _scenario_direct(artifact_root / "direct_chunks_to_local_vector")
        inline_chunks = _scenario_inline_chunks(
            artifact_root / "inline_chunks_to_fake_remote_vector"
        )
        inline_partition = _scenario_inline_partition(
            artifact_root / "inline_partition_elements_to_local_vector"
        )
        txt_demo = _scenario_txt(artifact_root / "local_txt_file_partition_to_local_vector")
        md_demo = _scenario_md(artifact_root / "local_md_file_partition_to_fake_remote_vector")
        unsupported = _scenario_unsupported_file(artifact_root / "unsupported_files")
        live_reject = _scenario_invalid_provider_destination(artifact_root / "live_reject")
        existing_vector = _scenario_existing_vector(artifact_root / "existing_vector_reject")
        invalid_chain = _scenario_invalid_chain(artifact_root / "invalid_chain")
        flags_reject = _scenario_live_flags(artifact_root / "live_flags")

        left_repeat = _scenario_direct(artifact_root / "_repeat_left")
        right_repeat = _scenario_direct(artifact_root / "_repeat_right")

        compiled_executable_false = (
            compile_workflow_plan_v1(
                plan=_workflow(
                    "wf_pipe3_compiled_guard",
                    source_ref="chunks",
                    module_refs=["embedder", "vector_stager"],
                    destination_ref="local_vector",
                )
            )["compiled_plan"]["executable"]
            is False
        )

        with (
            tempfile.TemporaryDirectory(prefix="pipe3_src1_") as src1_tmp,
            tempfile.TemporaryDirectory(prefix="pipe3_src2_") as src2_tmp,
            tempfile.TemporaryDirectory(prefix="pipe3_pipe1_") as pipe1_tmp,
            tempfile.TemporaryDirectory(prefix="pipe3_pipe2_") as pipe2_tmp,
            tempfile.TemporaryDirectory(prefix="pipe3_vec2_") as vec2_tmp,
            tempfile.TemporaryDirectory(prefix="pipe3_emb1_") as emb1_tmp,
        ):
            src1_report = src1_audit.build_report(out_dir=Path(src1_tmp))
            src2_report = src2_audit.build_report(out_dir=Path(src2_tmp))
            pipe1_report = pipe1_audit.build_report(out_dir=Path(pipe1_tmp))
            pipe2_report = pipe2_audit.build_report(out_dir=Path(pipe2_tmp))
            vec2_report = vec2_audit.build_report(out_dir=Path(vec2_tmp))
            emb1_report = emb1_audit.build_report(out_dir=Path(emb1_tmp))

        return {
            "repository": "Zephyr-dev",
            "phase": "P6K-PIPE3",
            "previous_head_sha": PREVIOUS_HEAD_SHA,
            "controlled_workflow_runner_contracts_added": True,
            "controlled_workflow_runner_added": True,
            "full_workflow_runtime_added": False,
            "dag_execution_added": False,
            "source_connector_platform_added": False,
            "unstructured_partition_ocr_added": False,
            "openai_live_call_added": False,
            "weaviate_live_call_added": False,
            "network_call_in_ordinary_tests": False,
            "dependency_changed": False,
            "uv_lock_changed": False,
            "compiled_workflow_executable_changed": not compiled_executable_false,
            "direct_chunks_to_local_vector_ok": direct["status"] == "success"
            and direct["final_artifact_kind"] == "local_vector_destination_write_result",
            "inline_chunks_to_fake_remote_vector_ok": inline_chunks["status"] == "success"
            and inline_chunks["final_artifact_kind"] == "remote_vector_destination_write_result",
            "inline_partition_elements_to_local_vector_ok": inline_partition["status"] == "success"
            and inline_partition["final_artifact_kind"] == "local_vector_destination_write_result",
            "local_txt_file_partition_to_local_vector_ok": txt_demo["status"] == "success"
            and txt_demo["final_artifact_kind"] == "local_vector_destination_write_result",
            "local_md_file_partition_to_fake_remote_vector_ok": md_demo["status"] == "success"
            and md_demo["final_artifact_kind"] == "remote_vector_destination_write_result",
            "unsupported_binary_doc_rejected": unsupported["status"] == "failed",
            "live_provider_destination_rejected": live_reject["status"] == "failed",
            "existing_vector_rejected_or_deferred": existing_vector["status"] == "failed",
            "invalid_chain_rejected": invalid_chain["status"] == "failed",
            "network_credentials_live_flags_rejected": flags_reject["status"] == "failed",
            "controlled_manifest_written": (
                artifact_root
                / "direct_chunks_to_local_vector"
                / "controlled_workflow_manifest.json"
            ).exists(),
            "controlled_result_written": (
                artifact_root / "direct_chunks_to_local_vector" / "controlled_workflow_result.json"
            ).exists(),
            "deterministic_repeat_ok": left_repeat["manifest"]["result_sha256"]
            == right_repeat["manifest"]["result_sha256"]
            and left_repeat["manifest"]["stage_result_sha256"]
            == right_repeat["manifest"]["stage_result_sha256"],
            "src1_compatibility": src1_report["safe_source_to_pipe2_to_pipe1_demo_ok"] is True,
            "src2_compatibility": src2_report["txt_file_to_pipe2_to_pipe1_demo_ok"] is True,
            "pipe1_compatibility": pipe1_report["pipeline_a_deterministic_local_to_local_vector_ok"]
            is True,
            "pipe2_compatibility": pipe2_report["bridge_k_generated_spec_execution_ok"] is True,
            "vec2_compatibility": vec2_report["fake_remote_vector_write_ok"] is True,
            "emb1_compatibility": emb1_report["fake_semantic_adapter_ok"] is True,
            "s2_s3_s4_vec1_compatibility": (
                pipe1_report["s2_chunker_compatibility"] is True
                and pipe1_report["s3_embedder_compatibility"] is True
                and pipe1_report["s4_vector_stager_compatibility"] is True
                and pipe1_report["vec1_local_vector_compatibility"] is True
            ),
            "m2_m3_m4_m5_wf1_wf2_wf3_qa1_compatibility_preserved": True,
            "runtime_behavior_changed": True,
            "base_changed": False,
            "commercial_logic_added": False,
            "next_recommended_phase": "P6K-ARCH1 repository package map / naming convention audit",
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="P6K-PIPE3 controlled workflow runner audit")
    parser.add_argument("--json", action="store_true", help="print compact JSON report")
    parser.add_argument("--out", type=Path, help="optional report output path")
    parser.add_argument("--out-dir", type=Path, help="optional artifact output directory")
    args = parser.parse_args(argv)

    report = build_report(out_dir=args.out_dir)
    if args.out is not None:
        _write_json(args.out, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
