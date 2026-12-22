from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

import pytest

from zephyr_core.contracts.v2 import (
    canonical_controlled_workflow_json_v1,
    sha256_controlled_workflow_text_v1,
)
from zephyr_ingest.workflow.controlled_runner import (
    default_controlled_workflow_run_spec_v1,
    run_controlled_workflow_v1,
)
from zephyr_ingest.workflow.replay_runner import (
    decide_controlled_workflow_resume_v1,
    default_workflow_run_replay_request_v1,
    default_workflow_run_resume_request_v1,
    replay_controlled_workflow_run_v1,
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


def _normalize_for_identity(payload: object) -> object:
    if isinstance(payload, Mapping):
        normalized: dict[str, object] = {}
        for key, value in cast("Mapping[str, object]", payload).items():
            if key in {
                "bridge_id",
                "output_ref",
                "final_payload_ref",
                "output_artifact_id",
            } or key.endswith("_path"):
                normalized[key] = None
            elif key == "artifact_descriptors":
                normalized[key] = [
                    {
                        item_key: (
                            None
                            if item_key in {"artifact_id", "path", "sha256", "size_bytes"}
                            else _normalize_for_identity(item_value)
                        )
                        for item_key, item_value in cast("Mapping[str, object]", item).items()
                    }
                    for item in cast("list[object]", value)
                ]
            else:
                normalized[key] = _normalize_for_identity(value)
        return normalized
    if isinstance(payload, list):
        return [_normalize_for_identity(item) for item in cast("list[object]", payload)]
    return payload


def _rewrite_json(path: Path, payload: object) -> None:
    path.write_text(
        canonical_controlled_workflow_json_v1(payload, pretty=True),
        encoding="utf-8",
        newline="\n",
    )


def _direct_spec(output_dir: Path) -> dict[str, object]:
    return cast(
        "dict[str, object]",
        default_controlled_workflow_run_spec_v1(
            workflow_run_id="wf_run_pipe4_direct",
            workflow_id="wf_pipe4_direct",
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


def _markdown_spec(output_dir: Path, file_path: Path) -> dict[str, object]:
    return cast(
        "dict[str, object]",
        default_controlled_workflow_run_spec_v1(
            workflow_run_id="wf_run_pipe4_md",
            workflow_id="wf_pipe4_md",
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


def _make_failed_evidence(run_dir: Path) -> None:
    manifest_path = run_dir / "controlled_workflow_manifest.json"
    result_path = run_dir / "controlled_workflow_result.json"
    manifest = cast("dict[str, object]", json.loads(manifest_path.read_text(encoding="utf-8")))
    result = cast("dict[str, object]", json.loads(result_path.read_text(encoding="utf-8")))
    stage_results = cast("list[dict[str, object]]", result["stage_results"])
    stage_results[-1]["status"] = "failed"
    stage_results[-1]["output_artifact_kind"] = None
    stage_results[-1]["error_code"] = "pipeline_failed"
    stage_results[-1]["error_message"] = "Pipeline failed."
    result["status"] = "failed"
    result["final_artifact_kind"] = None
    result["error_code"] = "pipeline_failed"
    result["error_message"] = "Pipeline failed."
    stage_hash = sha256_controlled_workflow_text_v1(
        canonical_controlled_workflow_json_v1(_normalize_for_identity(stage_results))
    )
    result_material = {
        "workflow_id": result["workflow_id"],
        "status": result["status"],
        "final_artifact_kind": result["final_artifact_kind"],
        "final_payload_ref": result["final_payload_ref"],
        "stage_results": _normalize_for_identity(stage_results),
        "error_code": result["error_code"],
        "error_message": result["error_message"],
    }
    result_hash = sha256_controlled_workflow_text_v1(
        canonical_controlled_workflow_json_v1(_normalize_for_identity(result_material))
    )
    manifest["status"] = "failed"
    stage_count = cast("int", manifest["stage_count"])
    manifest["succeeded_stages"] = stage_count - 1
    manifest["failed_stages"] = 1
    manifest["skipped_stages"] = 0
    manifest["result_sha256"] = result_hash
    manifest["stage_result_sha256"] = stage_hash
    result["manifest"] = dict(manifest)
    _rewrite_json(manifest_path, manifest)
    _rewrite_json(result_path, result)


def test_replay_runner_direct_and_markdown_paths(tmp_path: Path) -> None:
    direct_run = tmp_path / "direct_source"
    source_result = run_controlled_workflow_v1(spec=cast("Any", _direct_spec(direct_run)))
    direct_replay = replay_controlled_workflow_run_v1(
        request=default_workflow_run_replay_request_v1(
            replay_id="replay_pipe4_direct",
            source_workflow_run_id="wf_run_pipe4_direct",
            workflow_id="wf_pipe4_direct",
            source_run_dir=direct_run,
            replay_output_dir=tmp_path / "direct_replay",
        )
    )

    md_file = tmp_path / "demo.md"
    md_file.write_text("# Demo\n\n- first\n\nalpha beta\n", encoding="utf-8")
    md_run = tmp_path / "md_source"
    md_source_result = run_controlled_workflow_v1(spec=cast("Any", _markdown_spec(md_run, md_file)))
    md_replay = replay_controlled_workflow_run_v1(
        request=default_workflow_run_replay_request_v1(
            replay_id="replay_pipe4_md",
            source_workflow_run_id="wf_run_pipe4_md",
            workflow_id="wf_pipe4_md",
            source_run_dir=md_run,
            replay_output_dir=tmp_path / "md_replay",
        )
    )

    assert source_result["status"] == "success"
    assert direct_replay["replay_executed"] is True
    assert direct_replay["status"] == "success"
    assert direct_replay["deterministic_match"] is True
    assert direct_replay["source_result_sha256"] == direct_replay["replay_result_sha256"]
    assert md_source_result["status"] == "success"
    assert md_replay["replay_executed"] is True
    assert md_replay["status"] == "success"
    assert md_replay["deterministic_match"] is True


def test_replay_runner_rejects_missing_spec_and_corrupt_evidence(tmp_path: Path) -> None:
    missing_spec_run = tmp_path / "missing_spec_source"
    run_controlled_workflow_v1(spec=cast("Any", _direct_spec(missing_spec_run)))
    (missing_spec_run / "controlled_workflow_run_spec.json").unlink()
    missing_spec = replay_controlled_workflow_run_v1(
        request=default_workflow_run_replay_request_v1(
            replay_id="replay_pipe4_missing_spec",
            source_workflow_run_id="wf_run_pipe4_direct",
            workflow_id="wf_pipe4_direct",
            source_run_dir=missing_spec_run,
            replay_output_dir=tmp_path / "missing_spec_replay",
        )
    )

    corrupt_run = tmp_path / "corrupt_source"
    run_controlled_workflow_v1(spec=cast("Any", _direct_spec(corrupt_run)))
    corrupt_result = cast(
        "dict[str, object]",
        json.loads((corrupt_run / "controlled_workflow_result.json").read_text(encoding="utf-8")),
    )
    corrupt_result["error_message"] = "tampered"
    _rewrite_json(corrupt_run / "controlled_workflow_result.json", corrupt_result)
    corrupt = replay_controlled_workflow_run_v1(
        request=default_workflow_run_replay_request_v1(
            replay_id="replay_pipe4_corrupt",
            source_workflow_run_id="wf_run_pipe4_direct",
            workflow_id="wf_pipe4_direct",
            source_run_dir=corrupt_run,
            replay_output_dir=tmp_path / "corrupt_replay",
        )
    )

    assert missing_spec["replay_executed"] is False
    assert missing_spec["status"] == "skipped"
    assert missing_spec["error_code"] == "missing_run_spec"
    assert corrupt["replay_executed"] is False
    assert corrupt["status"] == "failed"
    assert corrupt["error_code"] == "corrupt_evidence"


def test_resume_decision_only_and_live_flag_rejection(tmp_path: Path) -> None:
    complete_run = tmp_path / "complete_source"
    run_controlled_workflow_v1(spec=cast("Any", _direct_spec(complete_run)))
    complete = decide_controlled_workflow_resume_v1(
        request=default_workflow_run_resume_request_v1(
            resume_id="resume_pipe4_complete",
            source_workflow_run_id="wf_run_pipe4_direct",
            workflow_id="wf_pipe4_direct",
            source_run_dir=complete_run,
        )
    )

    failed_run = tmp_path / "failed_source"
    run_controlled_workflow_v1(spec=cast("Any", _direct_spec(failed_run)))
    _make_failed_evidence(failed_run)
    partial = decide_controlled_workflow_resume_v1(
        request=default_workflow_run_resume_request_v1(
            resume_id="resume_pipe4_failed",
            source_workflow_run_id="wf_run_pipe4_direct",
            workflow_id="wf_pipe4_direct",
            source_run_dir=failed_run,
        )
    )
    blocked = decide_controlled_workflow_resume_v1(
        request=cast(
            "Any",
            {
                "schema_version": 1,
                "resume_id": "resume_pipe4_live",
                "source_workflow_run_id": "wf_run_pipe4_direct",
                "workflow_id": "wf_pipe4_direct",
                "source_run_dir": str(complete_run),
                "allow_partial_resume": True,
                "allow_network": True,
                "allow_credentials": False,
                "allow_live_remote": False,
            },
        )
    )

    assert complete["eligible"] is False
    assert complete["reason_code"] == "already_complete"
    assert complete["executable_now"] is False
    assert partial["eligible"] is True
    assert partial["decision"] == "eligible_decision_only"
    assert partial["reason_code"] == "decision_only_resume_deferred"
    assert partial["executable_now"] is False
    assert blocked["eligible"] is False
    assert blocked["decision"] == "blocked"
    assert blocked["reason_code"] == "live_or_network_not_allowed"


def test_replay_runner_deterministic_repeat(tmp_path: Path) -> None:
    source_run = tmp_path / "repeat_source"
    run_controlled_workflow_v1(spec=cast("Any", _direct_spec(source_run)))

    left = replay_controlled_workflow_run_v1(
        request=default_workflow_run_replay_request_v1(
            replay_id="replay_pipe4_left",
            source_workflow_run_id="wf_run_pipe4_direct",
            workflow_id="wf_pipe4_direct",
            source_run_dir=source_run,
            replay_output_dir=tmp_path / "repeat_left",
        )
    )
    right = replay_controlled_workflow_run_v1(
        request=default_workflow_run_replay_request_v1(
            replay_id="replay_pipe4_right",
            source_workflow_run_id="wf_run_pipe4_direct",
            workflow_id="wf_pipe4_direct",
            source_run_dir=source_run,
            replay_output_dir=tmp_path / "repeat_right",
        )
    )

    assert left["status"] == "success"
    assert right["status"] == "success"
    assert left["replay_result_sha256"] == right["replay_result_sha256"]
    assert left["replay_stage_result_sha256"] == right["replay_stage_result_sha256"]
