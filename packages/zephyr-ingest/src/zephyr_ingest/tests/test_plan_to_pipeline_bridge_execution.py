from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    bridge_static_plan_to_pipeline_spec_v1,
    build_pipeline_bridge_input_from_planning_diagnostic_v1,
    dry_run_plan_v1,
)
from zephyr_ingest.pipeline.local_executor import run_local_pipeline_v1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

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


def test_bridge_generated_chunks_to_local_vector_executes(tmp_path: Path) -> None:
    planning = dry_run_plan_v1(
        source_artifact_kind="chunks",
        selected_modules=["embedder", "vector_stager"],
        destination_id="local_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_exec_local",
        input_artifact=cast("Any", _chunks_input()),
        planning_diagnostic=planning,
        metadata={"collection_name": "pipe2_exec_local"},
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_exec_local",
        pipeline_id="pipe2_exec_local",
        output_dir=tmp_path / "pipe2_exec_local",
    )

    assert bridge_result["ok"] is True
    result = run_local_pipeline_v1(spec=cast("Any", bridge_result["pipeline_spec"]))
    assert result["status"] == "success"
    assert result["final_artifact_kind"] == "local_vector_destination_write_result"
    assert (tmp_path / "pipe2_exec_local" / "pipeline_manifest.json").exists()


def test_bridge_generated_chunks_to_fake_remote_vector_executes(tmp_path: Path) -> None:
    planning = dry_run_plan_v1(
        source_artifact_kind="chunks",
        selected_modules=["embedder", "vector_stager"],
        destination_id="fake_remote_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_exec_remote",
        input_artifact=cast("Any", _chunks_input()),
        planning_diagnostic=planning,
        provider_mode="fake_semantic",
        metadata={"collection_name": "pipe2_exec_remote"},
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_exec_remote",
        pipeline_id="pipe2_exec_remote",
        output_dir=tmp_path / "pipe2_exec_remote",
    )

    assert bridge_result["ok"] is True
    result = run_local_pipeline_v1(spec=cast("Any", bridge_result["pipeline_spec"]))
    assert result["status"] == "success"
    assert result["final_artifact_kind"] == "remote_vector_destination_write_result"
    assert (
        tmp_path
        / "pipe2_exec_remote"
        / "steps"
        / "003_write_fake_remote_vector"
        / "remote_vector_destination_manifest.json"
    ).exists()


def test_bridge_generated_partition_elements_to_local_vector_executes(tmp_path: Path) -> None:
    planning = dry_run_plan_v1(
        source_artifact_kind="partition_elements",
        selected_modules=["chunker", "embedder", "vector_stager"],
        destination_id="local_vector",
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id="bridge_exec_partition",
        input_artifact=cast("Any", _partition_input()),
        planning_diagnostic=planning,
        metadata={"collection_name": "pipe2_exec_partition"},
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id="run_pipe2_exec_partition",
        pipeline_id="pipe2_exec_partition",
        output_dir=tmp_path / "pipe2_exec_partition",
    )

    assert bridge_result["ok"] is True
    result = run_local_pipeline_v1(spec=cast("Any", bridge_result["pipeline_spec"]))
    assert result["status"] == "success"
    assert result["final_artifact_kind"] == "local_vector_destination_write_result"
    assert (
        tmp_path / "pipe2_exec_partition" / "steps" / "001_chunk_chunker" / "chunks.jsonl"
    ).exists()
