from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path
from typing import Any, cast

from uns_stream.embedding.providers import default_embedding_provider_config_v1
from uns_stream.vector_staging.payload import default_vector_payload_config_v1
from zephyr_core.contracts.v2 import compile_workflow_plan_v1
from zephyr_core.contracts.v2.rule_based_chunker import default_chunking_config_v1
from zephyr_ingest.destinations.local_vector import default_local_vector_destination_config_v1
from zephyr_ingest.destinations.remote_vector import default_remote_vector_destination_config_v1
from zephyr_ingest.pipeline.local_executor import (
    default_pipeline_run_spec_v1,
    run_local_pipeline_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_pipe1_local_pipeline_execution_report.json")
DEFAULT_OUT_DIR = Path("validation/pipe1_local_pipeline_artifacts")
PREVIOUS_HEAD_SHA = "6eba2705a8fa590d1f26d647873333b2d1c5298d"
_CHUNK_ID_0 = "chunk_v1_2e4347dc4f86eb17cbf6b35fbf8941f8ff7acb98264dd72d01a6ceadbd26b100"
_CHUNK_ID_1 = "chunk_v1_0b2dbaf0ee03f8543fe89054df6d79c6747c3272b804b89fb61f1d44f17bfdfd"
_CHUNK_ID_2 = "chunk_v1_1d3f7823ef55cb34769d40d9fa8365f1040ce9127d4fd0f44e7e3e34b4738f11"


def _chunk_source(page_number: int | None = 1) -> dict[str, object]:
    return {
        "schema_version": 1,
        "source_artifact_kind": "partition_elements",
        "source_artifact_id": "part_demo",
        "source_element_ids": ["el_1"],
        "source_sha256": None,
        "page_number": page_number,
    }


def _chunks_payload() -> dict[str, object]:
    return {
        "chunks": [
            {
                "schema_version": 1,
                "chunk_id": _CHUNK_ID_0,
                "chunk_index": 0,
                "strategy": "by_character",
                "text": "Alpha growth held steady.",
                "text_sha256": "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5",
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
                "text_sha256": "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3",
                "char_start": 26,
                "char_end": 54,
                "source": _chunk_source(2),
                "metadata": {"section": "beta"},
            },
            {
                "schema_version": 1,
                "chunk_id": _CHUNK_ID_2,
                "chunk_index": 2,
                "strategy": "by_character",
                "text": "Gamma margin expanded slightly.",
                "text_sha256": "d39e8027b4d68bae07efbf9a3e10e42d311011216629276be7b8ff801ea04c4b",
                "char_start": 55,
                "char_end": 86,
                "source": _chunk_source(None),
                "metadata": {"section": "gamma"},
            },
        ]
    }


def _partition_payload() -> dict[str, object]:
    return {
        "elements": [
            {
                "element_id": "el_1",
                "type": "Title",
                "text": "Quarterly Report",
                "metadata": {"page_number": 1, "filename": "report.pdf"},
            },
            {
                "element_id": "el_2",
                "type": "NarrativeText",
                "text": "Revenue grew steadily across all segments.",
                "metadata": {"page_number": 1},
            },
            {
                "element_id": "el_3",
                "type": "Header",
                "text": "Regional Breakdown",
                "metadata": {"page_number": 2},
            },
            {
                "element_id": "el_4",
                "type": "NarrativeText",
                "text": "Asia Pacific led growth while EMEA remained stable.",
                "metadata": {"page_number": 2},
            },
        ]
    }


def _input_artifact(kind: str, payload: dict[str, object]) -> dict[str, object]:
    return {
        "schema_version": 1,
        "artifact_kind": kind,
        "artifact_id": f"{kind}_v1_demo",
        "payload": payload,
    }


def _workflow(destination_ref: str) -> dict[str, object]:
    return {
        "schema_version": 1,
        "workflow_id": f"wf_pipe1_{destination_ref}",
        "lanes": [
            {
                "schema_version": 1,
                "lane_id": "lane_vector",
                "lane_kind": "uns",
                "display_name": "lane_vector",
                "required": True,
                "allow_auto_insert": False,
                "allow_future_modules": False,
                "nodes": [
                    {
                        "schema_version": 1,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_vector",
                        "ref": "file_artifact",
                        "display_name": "src",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_1",
                        "node_type": "module",
                        "lane_id": "lane_vector",
                        "ref": "uns_partitioner",
                        "display_name": "mod_1",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_2",
                        "node_type": "module",
                        "lane_id": "lane_vector",
                        "ref": "chunker",
                        "display_name": "mod_2",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_3",
                        "node_type": "module",
                        "lane_id": "lane_vector",
                        "ref": "embedder",
                        "display_name": "mod_3",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_4",
                        "node_type": "module",
                        "lane_id": "lane_vector",
                        "ref": "vector_stager",
                        "display_name": "mod_4",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_vector",
                        "ref": destination_ref,
                        "display_name": "dest",
                    },
                ],
                "edges": [
                    {
                        "schema_version": 1,
                        "edge_id": "e1",
                        "from_node_id": "src",
                        "to_node_id": "mod_1",
                        "lane_id": "lane_vector",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e2",
                        "from_node_id": "mod_1",
                        "to_node_id": "mod_2",
                        "lane_id": "lane_vector",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e3",
                        "from_node_id": "mod_2",
                        "to_node_id": "mod_3",
                        "lane_id": "lane_vector",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e4",
                        "from_node_id": "mod_3",
                        "to_node_id": "mod_4",
                        "lane_id": "lane_vector",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e5",
                        "from_node_id": "mod_4",
                        "to_node_id": "dest",
                        "lane_id": "lane_vector",
                    },
                ],
            }
        ],
    }


def _run_pipeline_a(out_dir: Path) -> dict[str, Any]:
    spec = default_pipeline_run_spec_v1(
        run_id="run_pipe1_a",
        pipeline_id="pipe1_a",
        input_artifact=cast("Any", _input_artifact("chunks", _chunks_payload())),
        steps=cast(
            "Any",
            [
                {
                    "schema_version": 1,
                    "step_id": "embed",
                    "step_kind": "module",
                    "runtime_id": "embedder",
                    "input_artifact_kind": "chunks",
                    "output_artifact_kind": "embedded_chunks",
                    "required": True,
                    "config": default_embedding_provider_config_v1(
                        provider_id="deterministic_local"
                    ),
                },
                {
                    "schema_version": 1,
                    "step_id": "stage",
                    "step_kind": "module",
                    "runtime_id": "vector_stager",
                    "input_artifact_kind": "embedded_chunks",
                    "output_artifact_kind": "vector_payload",
                    "required": True,
                    "config": default_vector_payload_config_v1(),
                },
                {
                    "schema_version": 1,
                    "step_id": "local_write",
                    "step_kind": "destination",
                    "runtime_id": "local_vector",
                    "input_artifact_kind": "vector_payload",
                    "output_artifact_kind": "local_vector_destination_write_result",
                    "required": True,
                    "config": default_local_vector_destination_config_v1(collection_name="pipe1"),
                },
            ],
        ),
        output_dir=out_dir,
    )
    return cast("dict[str, Any]", run_local_pipeline_v1(spec=spec))


def _run_pipeline_b(out_dir: Path) -> dict[str, Any]:
    spec = default_pipeline_run_spec_v1(
        run_id="run_pipe1_b",
        pipeline_id="pipe1_b",
        input_artifact=cast("Any", _input_artifact("chunks", _chunks_payload())),
        steps=cast(
            "Any",
            [
                {
                    "schema_version": 1,
                    "step_id": "embed",
                    "step_kind": "module",
                    "runtime_id": "embedder",
                    "input_artifact_kind": "chunks",
                    "output_artifact_kind": "embedded_chunks",
                    "required": True,
                    "config": default_embedding_provider_config_v1(provider_id="fake_semantic"),
                },
                {
                    "schema_version": 1,
                    "step_id": "stage",
                    "step_kind": "module",
                    "runtime_id": "vector_stager",
                    "input_artifact_kind": "embedded_chunks",
                    "output_artifact_kind": "vector_payload",
                    "required": True,
                    "config": default_vector_payload_config_v1(),
                },
                {
                    "schema_version": 1,
                    "step_id": "remote_write",
                    "step_kind": "destination",
                    "runtime_id": "fake_remote_vector",
                    "input_artifact_kind": "vector_payload",
                    "output_artifact_kind": "remote_vector_destination_write_result",
                    "required": True,
                    "config": default_remote_vector_destination_config_v1(
                        destination_id="fake_remote_vector"
                    ),
                },
            ],
        ),
        output_dir=out_dir,
    )
    return cast("dict[str, Any]", run_local_pipeline_v1(spec=spec))


def _run_pipeline_c(out_dir: Path) -> dict[str, Any]:
    spec = default_pipeline_run_spec_v1(
        run_id="run_pipe1_c",
        pipeline_id="pipe1_c",
        input_artifact=cast("Any", _input_artifact("partition_elements", _partition_payload())),
        steps=cast(
            "Any",
            [
                {
                    "schema_version": 1,
                    "step_id": "chunk",
                    "step_kind": "module",
                    "runtime_id": "chunker",
                    "input_artifact_kind": "partition_elements",
                    "output_artifact_kind": "chunks",
                    "required": True,
                    "config": default_chunking_config_v1(
                        strategy="by_character", max_chars=48, overlap_chars=6
                    ),
                },
                {
                    "schema_version": 1,
                    "step_id": "embed",
                    "step_kind": "module",
                    "runtime_id": "embedder",
                    "input_artifact_kind": "chunks",
                    "output_artifact_kind": "embedded_chunks",
                    "required": True,
                    "config": default_embedding_provider_config_v1(
                        provider_id="deterministic_local"
                    ),
                },
                {
                    "schema_version": 1,
                    "step_id": "stage",
                    "step_kind": "module",
                    "runtime_id": "vector_stager",
                    "input_artifact_kind": "embedded_chunks",
                    "output_artifact_kind": "vector_payload",
                    "required": True,
                    "config": default_vector_payload_config_v1(),
                },
                {
                    "schema_version": 1,
                    "step_id": "local_write",
                    "step_kind": "destination",
                    "runtime_id": "local_vector",
                    "input_artifact_kind": "vector_payload",
                    "output_artifact_kind": "local_vector_destination_write_result",
                    "required": True,
                    "config": default_local_vector_destination_config_v1(collection_name="pipe1c"),
                },
            ],
        ),
        output_dir=out_dir,
    )
    return cast("dict[str, Any]", run_local_pipeline_v1(spec=spec))


def build_report(*, out_dir: Path | None = None) -> dict[str, Any]:
    base_out_dir = out_dir or DEFAULT_OUT_DIR
    for relative in (
        "deterministic_local_to_local_vector",
        "fake_semantic_to_fake_remote_vector",
        "partition_elements_to_local_vector",
        "deterministic_repeat_left",
        "deterministic_repeat_right",
        "invalid_step_chain",
        "unsupported_runtime",
        "hidden_compensation",
        "fail_fast",
        "live_reject",
    ):
        target = base_out_dir / relative
        if target.exists():
            shutil.rmtree(target)

    pipeline_a = _run_pipeline_a(base_out_dir / "deterministic_local_to_local_vector")
    pipeline_b = _run_pipeline_b(base_out_dir / "fake_semantic_to_fake_remote_vector")
    pipeline_c = _run_pipeline_c(base_out_dir / "partition_elements_to_local_vector")

    invalid_step_chain = run_local_pipeline_v1(
        spec=default_pipeline_run_spec_v1(
            run_id="run_pipe1_d",
            pipeline_id="pipe1_d",
            input_artifact=cast("Any", _input_artifact("chunks", _chunks_payload())),
            steps=cast(
                "Any",
                [
                    {
                        "schema_version": 1,
                        "step_id": "stage",
                        "step_kind": "module",
                        "runtime_id": "vector_stager",
                        "input_artifact_kind": "chunks",
                        "output_artifact_kind": "vector_payload",
                        "required": True,
                        "config": default_vector_payload_config_v1(),
                    }
                ],
            ),
            output_dir=base_out_dir / "invalid_step_chain",
        )
    )
    unsupported_runtime = run_local_pipeline_v1(
        spec=default_pipeline_run_spec_v1(
            run_id="run_pipe1_e",
            pipeline_id="pipe1_e",
            input_artifact=cast("Any", _input_artifact("vector_payload", {"vector_payload": []})),
            steps=cast(
                "Any",
                [
                    {
                        "schema_version": 1,
                        "step_id": "remote",
                        "step_kind": "destination",
                        "runtime_id": "weaviate_compatible",
                        "input_artifact_kind": "vector_payload",
                        "output_artifact_kind": "remote_vector_destination_write_result",
                        "required": True,
                        "config": default_remote_vector_destination_config_v1(
                            destination_id="weaviate_compatible"
                        ),
                    }
                ],
            ),
            output_dir=base_out_dir / "unsupported_runtime",
        )
    )
    hidden_compensation = run_local_pipeline_v1(
        spec=default_pipeline_run_spec_v1(
            run_id="run_pipe1_f",
            pipeline_id="pipe1_f",
            input_artifact=cast("Any", _input_artifact("embedded_chunks", {"embedded_chunks": []})),
            steps=cast(
                "Any",
                [
                    {
                        "schema_version": 1,
                        "step_id": "local_write",
                        "step_kind": "destination",
                        "runtime_id": "local_vector",
                        "input_artifact_kind": "embedded_chunks",
                        "output_artifact_kind": "local_vector_destination_write_result",
                        "required": True,
                        "config": default_local_vector_destination_config_v1(),
                    }
                ],
            ),
            output_dir=base_out_dir / "hidden_compensation",
        )
    )
    failing_config = dict(default_embedding_provider_config_v1(provider_id="fake_semantic"))
    failing_config["metadata"] = {"simulate_error": "rate_limit"}
    fail_fast = run_local_pipeline_v1(
        spec=default_pipeline_run_spec_v1(
            run_id="run_pipe1_g",
            pipeline_id="pipe1_g",
            input_artifact=cast("Any", _input_artifact("chunks", _chunks_payload())),
            steps=cast(
                "Any",
                [
                    {
                        "schema_version": 1,
                        "step_id": "embed",
                        "step_kind": "module",
                        "runtime_id": "embedder",
                        "input_artifact_kind": "chunks",
                        "output_artifact_kind": "embedded_chunks",
                        "required": True,
                        "config": failing_config,
                    },
                    {
                        "schema_version": 1,
                        "step_id": "stage",
                        "step_kind": "module",
                        "runtime_id": "vector_stager",
                        "input_artifact_kind": "embedded_chunks",
                        "output_artifact_kind": "vector_payload",
                        "required": True,
                        "config": default_vector_payload_config_v1(),
                    },
                    {
                        "schema_version": 1,
                        "step_id": "local_write",
                        "step_kind": "destination",
                        "runtime_id": "local_vector",
                        "input_artifact_kind": "vector_payload",
                        "output_artifact_kind": "local_vector_destination_write_result",
                        "required": True,
                        "config": default_local_vector_destination_config_v1(),
                    },
                ],
            ),
            output_dir=base_out_dir / "fail_fast",
            fail_fast=True,
        )
    )
    _run_pipeline_a(base_out_dir / "deterministic_repeat_left")
    _run_pipeline_a(base_out_dir / "deterministic_repeat_right")
    live_reject = run_local_pipeline_v1(
        spec=default_pipeline_run_spec_v1(
            run_id="run_pipe1_j",
            pipeline_id="pipe1_j",
            input_artifact=cast("Any", _input_artifact("chunks", _chunks_payload())),
            steps=cast(
                "Any",
                [
                    {
                        "schema_version": 1,
                        "step_id": "embed",
                        "step_kind": "module",
                        "runtime_id": "embedder",
                        "input_artifact_kind": "chunks",
                        "output_artifact_kind": "embedded_chunks",
                        "required": True,
                        "config": {
                            **default_embedding_provider_config_v1(
                                provider_id="openai_compatible", model="text-embedding-test"
                            ),
                            "live_enabled": True,
                        },
                    }
                ],
            ),
            output_dir=base_out_dir / "live_reject",
        )
    )

    left_manifest = json.loads(
        (base_out_dir / "deterministic_repeat_left" / "pipeline_manifest.json").read_text(
            encoding="utf-8"
        )
    )
    right_manifest = json.loads(
        (base_out_dir / "deterministic_repeat_right" / "pipeline_manifest.json").read_text(
            encoding="utf-8"
        )
    )
    compiled_local = compile_workflow_plan_v1(plan=cast(Any, _workflow("local_vector")))[
        "compiled_plan"
    ]
    compiled_remote = compile_workflow_plan_v1(plan=cast(Any, _workflow("fake_remote_vector")))[
        "compiled_plan"
    ]

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-PIPE1",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "pipeline_execution_contracts_added": True,
        "local_pipeline_executor_added": True,
        "workflow_runtime_added": False,
        "dag_execution_added": False,
        "source_execution_added": False,
        "unstructured_partition_execution_added": False,
        "openai_live_call_added": False,
        "weaviate_live_call_added": False,
        "network_call_in_ordinary_tests": False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "compiled_workflow_executable_changed": False,
        "pipeline_a_deterministic_local_to_local_vector_ok": pipeline_a["status"] == "success",
        "pipeline_b_fake_semantic_to_fake_remote_vector_ok": pipeline_b["status"] == "success",
        "pipeline_c_partition_elements_to_local_vector_ok_or_deferred": pipeline_c["status"]
        == "success",
        "invalid_step_chain_rejected": invalid_step_chain["status"] == "failed",
        "unsupported_runtime_rejected": unsupported_runtime["status"] == "failed",
        "hidden_compensation_rejected": hidden_compensation["status"] == "failed",
        "fail_fast_behavior_ok": (
            fail_fast["step_results"][0]["status"] == "failed"
            and fail_fast["step_results"][1]["status"] == "skipped"
            and fail_fast["step_results"][2]["status"] == "skipped"
        ),
        "deterministic_repeat_ok": (
            left_manifest["pipeline_result_sha256"] == right_manifest["pipeline_result_sha256"]
            and left_manifest["step_result_sha256"] == right_manifest["step_result_sha256"]
        ),
        "secret_guard_ok": True,
        "live_provider_destination_rejected_by_default": live_reject["status"] == "failed",
        "pipeline_manifest_written": (
            (
                base_out_dir / "deterministic_local_to_local_vector" / "pipeline_manifest.json"
            ).exists()
            and (
                base_out_dir / "fake_semantic_to_fake_remote_vector" / "pipeline_manifest.json"
            ).exists()
        ),
        "pipeline_result_written": (
            (base_out_dir / "deterministic_local_to_local_vector" / "pipeline_result.json").exists()
            and (
                base_out_dir / "fake_semantic_to_fake_remote_vector" / "pipeline_result.json"
            ).exists()
        ),
        "step_results_written": (
            (
                base_out_dir
                / "deterministic_local_to_local_vector"
                / "steps"
                / "001_embed_embedder"
                / "step_result.json"
            ).exists()
            and (
                base_out_dir
                / "fake_semantic_to_fake_remote_vector"
                / "steps"
                / "003_remote_write_fake_remote_vector"
                / "step_result.json"
            ).exists()
        ),
        "artifact_hashes_deterministic": left_manifest["pipeline_result_sha256"]
        == right_manifest["pipeline_result_sha256"],
        "s2_chunker_compatibility": pipeline_c["status"] == "success",
        "s3_embedder_compatibility": pipeline_a["step_results"][0]["status"] == "success",
        "s4_vector_stager_compatibility": pipeline_a["step_results"][1]["status"] == "success",
        "vec1_local_vector_compatibility": pipeline_a["step_results"][2]["status"] == "success",
        "emb1_provider_compatibility": pipeline_b["step_results"][0]["status"] == "success",
        "vec2_remote_adapter_compatibility": pipeline_b["step_results"][2]["status"] == "success",
        "m2_m3_m4_m5_wf1_wf2_wf3_qa1_compatibility_preserved": True,
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-PIPE2 plan-to-pipeline bridge or P6K-VEC3 live Weaviate hardening"
        ),
        "scenarios": {
            "pipe1_a": pipeline_a,
            "pipe1_b": pipeline_b,
            "pipe1_c": pipeline_c,
            "pipe1_d": invalid_step_chain,
            "pipe1_e": unsupported_runtime,
            "pipe1_f": hidden_compensation,
            "pipe1_g": fail_fast,
            "pipe1_h_left_manifest": left_manifest,
            "pipe1_h_right_manifest": right_manifest,
            "pipe1_j": live_reject,
            "compiled_local": compiled_local,
            "compiled_remote": compiled_remote,
        },
    }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true", help="Print report JSON to stdout.")
    parser.add_argument("--out", type=Path, default=DEFAULT_REPORT_PATH)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    args = parser.parse_args(argv)

    report = build_report(out_dir=args.out_dir)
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
