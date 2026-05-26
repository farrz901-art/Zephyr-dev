from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    bridge_static_plan_to_pipeline_spec_v1,
    build_pipeline_bridge_input_from_planning_diagnostic_v1,
    dry_run_plan_v1,
    source_artifact_read_result_to_pipeline_input_v1,
)
from zephyr_ingest.pipeline.local_executor import run_local_pipeline_v1
from zephyr_ingest.sources.source_artifacts import (
    default_source_artifact_config_v1,
    read_source_artifact_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_TEXT_SHA_ALPHA = "8ed3f6ad685b959ead7022518e1af76cd816f8e8ec7ccdda1ed4018e8f2223f8"
_TEXT_SHA_BETA = "f44e64e75f3948e9f73f8dfa94721c4ce8cbb4f265c4790c702b2d41cfbf2753"
_VECTOR_SHA = "b1957c9ccff6e9ac5a5d2e1bcc260ec633e3a4030e2db8279676c1ef602110ae"


def _run_demo_pipeline(
    *,
    read_result: dict[str, Any],
    destination_id: str,
    provider_mode: str = "deterministic_local",
    output_dir: Path,
) -> dict[str, Any]:
    pipeline_input_result = source_artifact_read_result_to_pipeline_input_v1(
        result=cast("Any", read_result)
    )
    assert pipeline_input_result["ok"] is True
    pipeline_input = pipeline_input_result["pipeline_input_artifact"]
    assert pipeline_input is not None

    planning = dry_run_plan_v1(
        source_artifact_kind=pipeline_input["artifact_kind"],
        selected_modules=(
            ["chunker", "embedder", "vector_stager"]
            if pipeline_input["artifact_kind"] in {"text_documents", "partition_elements"}
            else ["embedder", "vector_stager"]
        ),
        destination_id=destination_id,
        allow_auto_insert=False,
        allow_future_modules=False,
    )
    bridge_input = build_pipeline_bridge_input_from_planning_diagnostic_v1(
        bridge_id=f"bridge_{destination_id}",
        input_artifact=cast("Any", pipeline_input),
        planning_diagnostic=planning,
        provider_mode=cast("Any", provider_mode),
        metadata={"collection_name": destination_id},
    )
    bridge_result = bridge_static_plan_to_pipeline_spec_v1(
        bridge_input=bridge_input,
        run_id=f"run_{destination_id}",
        pipeline_id=f"pipe_{destination_id}",
        output_dir=output_dir,
    )
    assert bridge_result["ok"] is True
    assert bridge_result["pipeline_spec"] is not None
    return cast(
        "dict[str, Any]",
        run_local_pipeline_v1(spec=cast("Any", bridge_result["pipeline_spec"])),
    )


def test_local_text_file_to_pipe2_to_pipe1_demo(tmp_path: Path) -> None:
    source_path = tmp_path / "demo.txt"
    source_path.write_text("alpha beta gamma", encoding="utf-8")
    read_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="local_text_file",
            source_id="src_local_text",
            path=str(source_path),
        ),
        output_dir=tmp_path / "source_local_text",
    )

    pipeline_result = _run_demo_pipeline(
        read_result=cast("dict[str, Any]", read_result),
        destination_id="local_vector",
        output_dir=tmp_path / "pipeline_local_text",
    )

    assert pipeline_result["status"] == "success"
    assert pipeline_result["final_artifact_kind"] == "local_vector_destination_write_result"


def test_inline_chunks_to_pipe2_to_pipe1_demo(tmp_path: Path) -> None:
    read_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="inline_chunks",
            source_id="src_inline_chunks",
        ),
        inline_payload={
            "chunks": [
                {
                    "schema_version": 1,
                    "chunk_id": "chunk_v1_demo",
                    "chunk_index": 0,
                    "strategy": "by_character",
                    "text": "alpha",
                    "text_sha256": _TEXT_SHA_ALPHA,
                    "char_start": 0,
                    "char_end": 5,
                    "source": {
                        "schema_version": 1,
                        "source_artifact_kind": "partition_elements",
                        "source_artifact_id": "part_demo",
                        "source_element_ids": ["el_1"],
                        "source_sha256": None,
                        "page_number": 1,
                    },
                }
            ]
        },
        output_dir=tmp_path / "source_inline_chunks",
    )

    pipeline_result = _run_demo_pipeline(
        read_result=cast("dict[str, Any]", read_result),
        destination_id="local_vector",
        output_dir=tmp_path / "pipeline_inline_chunks",
    )

    assert pipeline_result["status"] == "success"
    assert pipeline_result["final_artifact_kind"] == "local_vector_destination_write_result"


def test_existing_chunk_records_to_fake_remote_pipeline_demo_and_existing_vector_deferral(
    tmp_path: Path,
) -> None:
    chunk_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="existing_chunk_records",
            source_id="src_existing_chunks",
        ),
        inline_payload={
            "records": [
                {
                    "id": "legacy_chunk_1",
                    "text": "beta",
                    "text_sha256": _TEXT_SHA_BETA,
                    "metadata": {"page_number": 2},
                }
            ]
        },
        output_dir=tmp_path / "source_existing_chunks",
    )
    vector_result = read_source_artifact_v1(
        config=default_source_artifact_config_v1(
            source_kind="existing_vector_records",
            source_id="src_existing_vectors",
        ),
        inline_payload={
            "existing_vectors": [
                {
                    "record_id": "vec_1",
                    "text": "alpha",
                    "vector": [0.1, 0.2],
                    "vector_sha256": _VECTOR_SHA,
                    "metadata": {"collection": "demo"},
                }
            ]
        },
        output_dir=tmp_path / "source_existing_vectors",
    )

    pipeline_result = _run_demo_pipeline(
        read_result=cast("dict[str, Any]", chunk_result),
        destination_id="fake_remote_vector",
        provider_mode="fake_semantic",
        output_dir=tmp_path / "pipeline_existing_chunks",
    )
    vector_mapping = source_artifact_read_result_to_pipeline_input_v1(
        result=cast("Any", vector_result)
    )

    assert pipeline_result["status"] == "success"
    assert pipeline_result["final_artifact_kind"] == "remote_vector_destination_write_result"
    assert vector_mapping["ok"] is False
    assert vector_mapping["reason_code"] == "existing_vector_pipeline_mapping_deferred"
