from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import query_artifact_lineage_v1
from zephyr_ingest.workflow import (
    build_artifact_registry_from_run_dirs_v1,
    default_artifact_registry_build_request_v1,
    default_controlled_workflow_run_spec_v1,
    default_workflow_run_replay_request_v1,
    read_artifact_registry_index_v1,
    replay_controlled_workflow_run_v1,
    run_controlled_workflow_v1,
    verify_artifact_registry_files_v1,
)

pytestmark = [pytest.mark.contract, pytest.mark.fixture]

_TEXT_SHA_ALPHA = "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
_TEXT_SHA_BETA = "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3"


def _chunk_source(page_number: int) -> dict[str, object]:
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


def _direct_spec(output_dir: Path, *, workflow_run_id: str, workflow_id: str) -> dict[str, object]:
    return cast(
        "dict[str, object]",
        default_controlled_workflow_run_spec_v1(
            workflow_run_id=workflow_run_id,
            workflow_id=workflow_id,
            input=cast(
                "Any",
                {
                    "schema_version": 1,
                    "input_kind": "pipeline_input_artifact",
                    "source_id": "src_direct",
                    "payload": _pipeline_input_chunks(),
                    "path": None,
                    "artifact_id": "chunks_v1_demo",
                },
            ),
            lane=cast(
                "Any",
                {
                    "schema_version": 1,
                    "lane_id": "lane_vector",
                    "source_kind": "manual_static_lane",
                    "selected_modules": ["embedder", "vector_stager"],
                    "destination_id": "local_vector",
                    "final_output": "vector_payload",
                    "provider_mode": "deterministic_local",
                    "contract_path_reachable": True,
                    "module_runtime_ready": True,
                    "destination_runtime_ready": True,
                },
            ),
            output_dir=output_dir,
        ),
    )


def _markdown_spec(
    output_dir: Path,
    file_path: Path,
    *,
    workflow_run_id: str,
    workflow_id: str,
) -> dict[str, object]:
    return cast(
        "dict[str, object]",
        default_controlled_workflow_run_spec_v1(
            workflow_run_id=workflow_run_id,
            workflow_id=workflow_id,
            input=cast(
                "Any",
                {
                    "schema_version": 1,
                    "input_kind": "src2_local_markdown_file_partition",
                    "source_id": "src_md",
                    "payload": None,
                    "path": str(file_path),
                    "artifact_id": None,
                },
            ),
            lane=cast(
                "Any",
                {
                    "schema_version": 1,
                    "lane_id": "lane_vector",
                    "source_kind": "manual_static_lane",
                    "selected_modules": ["chunker", "embedder", "vector_stager"],
                    "destination_id": "fake_remote_vector",
                    "final_output": "vector_payload",
                    "provider_mode": "fake_semantic",
                    "contract_path_reachable": True,
                    "module_runtime_ready": True,
                    "destination_runtime_ready": True,
                },
            ),
            output_dir=output_dir,
        ),
    )


def test_run_lineage_indexer_builds_source_and_replay_registry(tmp_path: Path) -> None:
    source_run_dir = tmp_path / "source_run"
    source_result = run_controlled_workflow_v1(
        spec=cast(
            "Any",
            _direct_spec(
                source_run_dir,
                workflow_run_id="wf_run_pipe5_source",
                workflow_id="wf_pipe5_source",
            ),
        )
    )

    source_only = build_artifact_registry_from_run_dirs_v1(
        request=default_artifact_registry_build_request_v1(
            registry_id="registry_pipe5_source",
            workflow_id="wf_pipe5_source",
            run_dirs=[source_run_dir],
            output_dir=tmp_path / "registry_source",
        )
    )
    source_registry = read_artifact_registry_index_v1(output_dir=tmp_path / "registry_source")
    source_lineage = source_registry["run_lineages"][0]
    by_run = query_artifact_lineage_v1(
        registry=source_registry,
        query={
            "schema_version": 1,
            "query_id": "query_source_run",
            "registry_id": "registry_pipe5_source",
            "query_kind": "artifacts_by_run",
            "workflow_run_id": "wf_run_pipe5_source",
            "artifact_id": None,
            "artifact_kind": None,
        },
    )
    parents = query_artifact_lineage_v1(
        registry=source_registry,
        query={
            "schema_version": 1,
            "query_id": "query_source_parents",
            "registry_id": "registry_pipe5_source",
            "query_kind": "parents_of_artifact",
            "workflow_run_id": None,
            "artifact_id": source_lineage["final_artifact_ids"][0],
            "artifact_kind": None,
        },
    )

    replay_result = replay_controlled_workflow_run_v1(
        request=default_workflow_run_replay_request_v1(
            replay_id="replay_pipe5_source",
            source_workflow_run_id="wf_run_pipe5_source",
            workflow_id="wf_pipe5_source",
            source_run_dir=source_run_dir,
            replay_output_dir=tmp_path / "replay_run",
        )
    )
    replay_build = build_artifact_registry_from_run_dirs_v1(
        request=default_artifact_registry_build_request_v1(
            registry_id="registry_pipe5_replay",
            workflow_id="wf_pipe5_source",
            run_dirs=[source_run_dir, tmp_path / "replay_run"],
            output_dir=tmp_path / "registry_replay",
        )
    )
    replay_registry = read_artifact_registry_index_v1(output_dir=tmp_path / "registry_replay")
    replay_links = query_artifact_lineage_v1(
        registry=replay_registry,
        query={
            "schema_version": 1,
            "query_id": "query_replay_links",
            "registry_id": "registry_pipe5_replay",
            "query_kind": "replay_links",
            "workflow_run_id": None,
            "artifact_id": None,
            "artifact_kind": None,
        },
    )
    replay_verification = verify_artifact_registry_files_v1(output_dir=tmp_path / "registry_replay")

    assert source_result["status"] == "success"
    assert source_only["status"] == "success"
    assert source_only["artifact_count"] > 0
    assert source_only["edge_count"] > 0
    assert source_only["run_lineage_count"] == 1
    assert by_run["ok"] is True
    assert by_run["result_artifact_ids"]
    assert parents["ok"] is True
    assert parents["result_edge_ids"]
    assert replay_result["status"] == "success"
    assert replay_result["replay_executed"] is True
    assert replay_build["status"] == "success"
    assert replay_build["run_lineage_count"] == 2
    assert replay_links["ok"] is True
    assert replay_links["result_edge_ids"]
    assert replay_verification["ok"] is True


def test_run_lineage_indexer_handles_markdown_missing_optional_and_rejects_flags(
    tmp_path: Path,
) -> None:
    md_file = tmp_path / "demo.md"
    md_file.write_text("# Demo\n\n- first\n\nalpha beta\n", encoding="utf-8")
    markdown_run_dir = tmp_path / "markdown_run"
    run_controlled_workflow_v1(
        spec=cast(
            "Any",
            _markdown_spec(
                markdown_run_dir,
                md_file,
                workflow_run_id="wf_run_pipe5_md",
                workflow_id="wf_pipe5_md",
            ),
        )
    )

    markdown_build = build_artifact_registry_from_run_dirs_v1(
        request=default_artifact_registry_build_request_v1(
            registry_id="registry_pipe5_md",
            workflow_id="wf_pipe5_md",
            run_dirs=[markdown_run_dir],
            output_dir=tmp_path / "registry_md",
        )
    )
    markdown_registry = read_artifact_registry_index_v1(output_dir=tmp_path / "registry_md")

    missing_optional_run_dir = tmp_path / "markdown_run_missing_optional"
    shutil.copytree(markdown_run_dir, missing_optional_run_dir)
    partition_manifest = missing_optional_run_dir / "partition" / "file_partition_manifest.json"
    partition_manifest.unlink()
    missing_optional_build = build_artifact_registry_from_run_dirs_v1(
        request=default_artifact_registry_build_request_v1(
            registry_id="registry_pipe5_md_missing",
            workflow_id="wf_pipe5_md",
            run_dirs=[missing_optional_run_dir],
            output_dir=tmp_path / "registry_md_missing",
            allow_missing_optional_evidence=True,
        )
    )
    invalid_request = build_artifact_registry_from_run_dirs_v1(
        request=cast(
            "Any",
            {
                "schema_version": 1,
                "registry_id": "registry_pipe5_invalid",
                "workflow_id": "wf_pipe5_md",
                "run_dirs": [str(markdown_run_dir)],
                "output_dir": str(tmp_path / "registry_invalid"),
                "include_replay_links": True,
                "allow_missing_optional_evidence": True,
                "allow_network": True,
                "allow_credentials": False,
                "allow_live_remote": False,
            },
        )
    )

    assert markdown_build["status"] == "success"
    assert any(
        artifact["artifact_path"] == "partition/file_partition_manifest.json"
        for artifact in markdown_registry["artifacts"]
    )
    assert markdown_registry["run_lineages"][0]["final_artifact_ids"]
    assert missing_optional_build["status"] == "partial"
    assert "missing_optional_partition_manifest" in str(missing_optional_build.get("metadata", {}))
    assert invalid_request["status"] == "failed"
    assert invalid_request["error_code"] == "invalid_build_request"


def test_run_lineage_indexer_is_deterministic_for_same_run_dirs(tmp_path: Path) -> None:
    source_run_dir = tmp_path / "repeat_source_run"
    run_controlled_workflow_v1(
        spec=cast(
            "Any",
            _direct_spec(
                source_run_dir,
                workflow_run_id="wf_run_pipe5_repeat",
                workflow_id="wf_pipe5_repeat",
            ),
        )
    )

    left = build_artifact_registry_from_run_dirs_v1(
        request=default_artifact_registry_build_request_v1(
            registry_id="registry_pipe5_repeat",
            workflow_id="wf_pipe5_repeat",
            run_dirs=[source_run_dir],
            output_dir=tmp_path / "registry_left",
        )
    )
    right = build_artifact_registry_from_run_dirs_v1(
        request=default_artifact_registry_build_request_v1(
            registry_id="registry_pipe5_repeat",
            workflow_id="wf_pipe5_repeat",
            run_dirs=[source_run_dir],
            output_dir=tmp_path / "registry_right",
        )
    )

    assert left["status"] == "success"
    assert right["status"] == "success"
    assert left["registry_index"] is not None
    assert right["registry_index"] is not None
    assert left["registry_index"]["registry_sha256"] == right["registry_index"]["registry_sha256"]
    assert (
        left["registry_index"]["run_lineages"][0]["lineage_sha256"]
        == right["registry_index"]["run_lineages"][0]["lineage_sha256"]
    )
