from __future__ import annotations

from pathlib import Path
from typing import Any, cast

import pytest

from uns_stream.partitioning.local_file_partition import (
    default_file_partition_config_v1,
    run_safe_local_file_partition_v1,
)
from zephyr_core.contracts.v2 import (
    bridge_static_plan_to_pipeline_spec_v1,
    build_pipeline_bridge_input_from_planning_diagnostic_v1,
    dry_run_plan_v1,
    file_partition_result_to_pipeline_input_v1,
)
from zephyr_ingest.pipeline.local_executor import run_local_pipeline_v1
from zephyr_ingest.sources.local_file_artifacts import build_local_file_artifact_v1

pytestmark = [pytest.mark.contract, pytest.mark.fixture]


def _run_demo(
    *,
    file_path: Path,
    source_id: str,
    strategy: str,
    provider_mode: str,
    destination_id: str,
    output_dir: Path,
) -> dict[str, Any]:
    artifact = build_local_file_artifact_v1(path=file_path, source_id=source_id)
    partition_result = run_safe_local_file_partition_v1(
        input_artifact=artifact,
        config=default_file_partition_config_v1(strategy=cast("Any", strategy)),
        output_dir=output_dir / "partition",
    )
    mapping = file_partition_result_to_pipeline_input_v1(result=cast("Any", partition_result))
    assert mapping["ok"] is True
    pipeline_input = mapping["pipeline_input_artifact"]
    assert pipeline_input is not None
    planning = dry_run_plan_v1(
        source_artifact_kind=pipeline_input["artifact_kind"],
        selected_modules=["chunker", "embedder", "vector_stager"],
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
        output_dir=output_dir / "pipeline",
    )
    assert bridge_result["ok"] is True
    assert bridge_result["pipeline_spec"] is not None
    pipeline_result = run_local_pipeline_v1(spec=cast("Any", bridge_result["pipeline_spec"]))
    return {
        "artifact": artifact,
        "partition_result": partition_result,
        "mapping": mapping,
        "planning": planning,
        "bridge_result": bridge_result,
        "pipeline_result": pipeline_result,
    }


def test_src2_txt_file_to_pipe2_to_pipe1_demo(tmp_path: Path) -> None:
    source_path = tmp_path / "demo.txt"
    source_path.write_text("alpha paragraph\n\nbeta paragraph\n", encoding="utf-8")

    demo = _run_demo(
        file_path=source_path,
        source_id="src_txt_demo",
        strategy="basic_text",
        provider_mode="deterministic_local",
        destination_id="local_vector",
        output_dir=tmp_path / "txt_demo",
    )

    assert demo["pipeline_result"]["status"] == "success"
    assert demo["pipeline_result"]["final_artifact_kind"] == "local_vector_destination_write_result"
    assert (tmp_path / "txt_demo" / "pipeline" / "pipeline_manifest.json").exists()


def test_src2_md_file_to_pipe2_to_pipe1_demo(tmp_path: Path) -> None:
    source_path = tmp_path / "demo.md"
    source_path.write_text("# Demo\n\n- first\n\nalpha beta\n", encoding="utf-8")

    demo = _run_demo(
        file_path=source_path,
        source_id="src_md_demo",
        strategy="markdown_blocks",
        provider_mode="fake_semantic",
        destination_id="fake_remote_vector",
        output_dir=tmp_path / "md_demo",
    )

    assert demo["pipeline_result"]["status"] == "success"
    assert (
        demo["pipeline_result"]["final_artifact_kind"] == "remote_vector_destination_write_result"
    )
    assert (
        tmp_path
        / "md_demo"
        / "pipeline"
        / "steps"
        / "004_write_fake_remote_vector"
        / "remote_vector_destination_manifest.json"
    ).exists()
