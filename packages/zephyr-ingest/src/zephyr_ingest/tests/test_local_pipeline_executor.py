from __future__ import annotations

import json
from pathlib import Path
from typing import Any, cast

import pytest

from uns_stream.embedding.providers import default_embedding_provider_config_v1
from uns_stream.vector_staging.payload import default_vector_payload_config_v1
from zephyr_core.contracts.v2 import (
    CompiledWorkflowPlanV1,
    WorkflowPlanInputV1,
    compile_workflow_plan_v1,
    validate_pipeline_run_spec_v1,
)
from zephyr_core.contracts.v2.rule_based_chunker import default_chunking_config_v1
from zephyr_ingest.destinations.local_vector import default_local_vector_destination_config_v1
from zephyr_ingest.destinations.remote_vector import default_remote_vector_destination_config_v1
from zephyr_ingest.pipeline.local_executor import (
    default_pipeline_run_spec_v1,
    run_local_pipeline_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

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


def _workflow(destination_ref: str) -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": "wf_pipe1_guard",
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


def test_pipe1_a_chunks_to_deterministic_local_to_local_vector(tmp_path: Path) -> None:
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
        output_dir=tmp_path / "pipe1_a",
    )

    result = run_local_pipeline_v1(spec=spec)

    assert result["status"] == "success"
    assert result["final_artifact_kind"] == "local_vector_destination_write_result"
    assert [step["status"] for step in result["step_results"]] == ["success", "success", "success"]
    assert (tmp_path / "pipe1_a" / "pipeline_manifest.json").exists()
    assert (tmp_path / "pipe1_a" / "pipeline_result.json").exists()
    assert (
        tmp_path / "pipe1_a" / "steps" / "001_embed_embedder" / "embedding_manifest.json"
    ).exists()
    assert (
        tmp_path / "pipe1_a" / "steps" / "002_stage_vector_stager" / "vector_payload_manifest.json"
    ).exists()
    assert (
        tmp_path / "pipe1_a" / "steps" / "003_local_write_local_vector" / "local_vector_index.jsonl"
    ).exists()
    assert (
        tmp_path / "pipe1_a" / "steps" / "003_local_write_local_vector" / "step_result.json"
    ).exists()


def test_pipe1_b_chunks_to_fake_semantic_to_fake_remote_vector(tmp_path: Path) -> None:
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
        output_dir=tmp_path / "pipe1_b",
    )

    result = run_local_pipeline_v1(spec=spec)

    assert result["status"] == "success"
    assert result["final_artifact_kind"] == "remote_vector_destination_write_result"
    assert [step["status"] for step in result["step_results"]] == ["success", "success", "success"]
    assert (
        tmp_path / "pipe1_b" / "steps" / "001_embed_embedder" / "embedding_manifest.json"
    ).exists()
    assert (
        tmp_path
        / "pipe1_b"
        / "steps"
        / "003_remote_write_fake_remote_vector"
        / "remote_vector_destination_manifest.json"
    ).exists()
    assert (
        tmp_path
        / "pipe1_b"
        / "steps"
        / "003_remote_write_fake_remote_vector"
        / "remote_vector_request.json"
    ).exists()
    assert (
        tmp_path
        / "pipe1_b"
        / "steps"
        / "003_remote_write_fake_remote_vector"
        / "remote_vector_response.json"
    ).exists()


def test_pipe1_c_partition_elements_through_chunker_to_local_vector(tmp_path: Path) -> None:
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
        output_dir=tmp_path / "pipe1_c",
    )

    result = run_local_pipeline_v1(spec=spec)

    assert result["status"] == "success"
    assert len(result["step_results"]) == 4
    assert (tmp_path / "pipe1_c" / "steps" / "001_chunk_chunker" / "chunks.jsonl").exists()


def test_pipe1_d_invalid_step_chain_fails_preflight(tmp_path: Path) -> None:
    spec = default_pipeline_run_spec_v1(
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
        output_dir=tmp_path / "pipe1_d",
    )

    result = run_local_pipeline_v1(spec=spec)

    assert result["status"] == "failed"
    assert result["error_code"] == "pipeline_preflight_failed"
    assert result["step_results"] == []
    assert not (tmp_path / "pipe1_d" / "steps").exists()


def test_pipe1_e_and_f_reject_unsupported_runtime_and_hidden_compensation(tmp_path: Path) -> None:
    unsupported = default_pipeline_run_spec_v1(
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
        output_dir=tmp_path / "pipe1_e",
    )
    hidden = default_pipeline_run_spec_v1(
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
        output_dir=tmp_path / "pipe1_f",
    )

    unsupported_result = run_local_pipeline_v1(spec=unsupported)
    hidden_result = run_local_pipeline_v1(spec=hidden)

    assert unsupported_result["status"] == "failed"
    assert hidden_result["status"] == "failed"
    assert unsupported_result["error_code"] == "pipeline_preflight_failed"
    assert hidden_result["error_code"] == "pipeline_preflight_failed"


def test_pipe1_g_fail_fast_marks_later_steps_skipped(tmp_path: Path) -> None:
    failing_config = dict(default_embedding_provider_config_v1(provider_id="fake_semantic"))
    failing_config["metadata"] = {"simulate_error": "rate_limit"}
    spec = default_pipeline_run_spec_v1(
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
        output_dir=tmp_path / "pipe1_g",
        fail_fast=True,
    )

    result = run_local_pipeline_v1(spec=spec)

    assert result["status"] in {"failed", "partial"}
    assert result["step_results"][0]["status"] == "failed"
    assert result["step_results"][1]["status"] == "skipped"
    assert result["step_results"][2]["status"] == "skipped"


def test_pipe1_h_deterministic_repeat(tmp_path: Path) -> None:
    def _run(label: str) -> dict[str, Any]:
        spec = default_pipeline_run_spec_v1(
            run_id="run_pipe1_h",
            pipeline_id="pipe1_h",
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
                        "config": default_local_vector_destination_config_v1(
                            collection_name="pipe1h"
                        ),
                    },
                ],
            ),
            output_dir=tmp_path / label,
        )
        result = run_local_pipeline_v1(spec=spec)
        manifest = json.loads(
            (tmp_path / label / "pipeline_manifest.json").read_text(encoding="utf-8")
        )
        return {"result": result, "manifest": manifest}

    left = _run("left")
    right = _run("right")

    assert left["manifest"]["pipeline_result_sha256"] == right["manifest"]["pipeline_result_sha256"]
    assert left["manifest"]["step_result_sha256"] == right["manifest"]["step_result_sha256"]
    assert (
        left["result"]["step_results"][-1]["artifact_descriptors"][0]["sha256"]
        == right["result"]["step_results"][-1]["artifact_descriptors"][0]["sha256"]
    )


def test_pipe1_i_and_j_secret_guard_and_live_rejection(tmp_path: Path) -> None:
    secret_spec = {
        "schema_version": 1,
        "run_id": "run_pipe1_i",
        "pipeline_id": "pipe1_i",
        "mode": "local_deterministic",
        "input_artifact": _input_artifact("chunks", _chunks_payload()),
        "steps": [
            {
                "schema_version": 1,
                "step_id": "embed",
                "step_kind": "module",
                "runtime_id": "embedder",
                "input_artifact_kind": "chunks",
                "output_artifact_kind": "embedded_chunks",
                "required": True,
                "config": {"api_key": "sk-secret"},
            }
        ],
        "output_dir": str(tmp_path / "pipe1_i"),
        "fail_fast": True,
        "allow_network": False,
        "allow_credentials": False,
        "allow_live_remote": False,
    }
    live_spec = default_pipeline_run_spec_v1(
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
        output_dir=tmp_path / "pipe1_j",
    )

    with pytest.raises(ValueError):
        validate_pipeline_run_spec_v1(cast("Any", secret_spec))
    live_result = run_local_pipeline_v1(spec=live_spec)

    assert live_result["status"] == "failed"
    assert live_result["error_code"] == "pipeline_preflight_failed"


def test_pipe1_k_compiled_workflow_remains_non_executable() -> None:
    compiled: CompiledWorkflowPlanV1 = compile_workflow_plan_v1(plan=_workflow("local_vector"))[
        "compiled_plan"
    ]

    assert compiled["executable"] is False
