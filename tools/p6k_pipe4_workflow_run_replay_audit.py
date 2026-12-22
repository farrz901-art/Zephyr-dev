from __future__ import annotations

import argparse
import importlib
import json
import shutil
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import (
    canonical_controlled_workflow_json_v1,
    sha256_controlled_workflow_text_v1,
)
from zephyr_ingest.workflow import (
    build_workflow_run_evidence_bundle_v1,
    decide_controlled_workflow_resume_v1,
    default_controlled_workflow_run_spec_v1,
    default_workflow_run_replay_request_v1,
    default_workflow_run_resume_request_v1,
    read_controlled_workflow_manifest_v1,
    replay_controlled_workflow_run_v1,
    run_controlled_workflow_v1,
    verify_workflow_run_manifest_v1,
)

PREVIOUS_HEAD_SHA = "92efa5d0d3c87e0357dd479218323dc30169ac81"


def _import_audit_module(module_name: str) -> Any:
    if __package__ in {None, ""}:
        return importlib.import_module(module_name)
    return importlib.import_module(f"tools.{module_name}")


pipe3_audit = _import_audit_module("p6k_pipe3_controlled_workflow_runner_audit")

_TEXT_SHA_ALPHA = "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
_TEXT_SHA_BETA = "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3"


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )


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


def _rewrite_json(path: Path, payload: object) -> None:
    path.write_text(
        canonical_controlled_workflow_json_v1(payload, pretty=True),
        encoding="utf-8",
        newline="\n",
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
    stage_count = cast("int", manifest["stage_count"])
    manifest["status"] = "failed"
    manifest["succeeded_stages"] = stage_count - 1
    manifest["failed_stages"] = 1
    manifest["skipped_stages"] = 0
    manifest["result_sha256"] = result_hash
    manifest["stage_result_sha256"] = stage_hash
    result["manifest"] = dict(manifest)
    _rewrite_json(manifest_path, manifest)
    _rewrite_json(result_path, result)


def build_report(*, out_dir: Path | None = None) -> dict[str, object]:
    if out_dir is not None and out_dir.exists():
        shutil.rmtree(out_dir)

    with tempfile.TemporaryDirectory(prefix="pipe4_audit_") as temp_root:
        artifact_root = out_dir if out_dir is not None else Path(temp_root)
        artifact_root.mkdir(parents=True, exist_ok=True)

        direct_run_dir = artifact_root / "direct_source"
        direct_result = run_controlled_workflow_v1(spec=cast("Any", _direct_spec(direct_run_dir)))
        manifest = read_controlled_workflow_manifest_v1(run_dir=direct_run_dir)
        verification = verify_workflow_run_manifest_v1(run_dir=direct_run_dir)
        bundle = build_workflow_run_evidence_bundle_v1(run_dir=direct_run_dir)

        direct_replay = replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe4_direct",
                source_workflow_run_id=manifest["workflow_run_id"],
                workflow_id=manifest["workflow_id"],
                source_run_dir=direct_run_dir,
                replay_output_dir=artifact_root / "direct_replay",
            )
        )
        left_repeat = replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe4_left",
                source_workflow_run_id=manifest["workflow_run_id"],
                workflow_id=manifest["workflow_id"],
                source_run_dir=direct_run_dir,
                replay_output_dir=artifact_root / "repeat_left",
            )
        )
        right_repeat = replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe4_right",
                source_workflow_run_id=manifest["workflow_run_id"],
                workflow_id=manifest["workflow_id"],
                source_run_dir=direct_run_dir,
                replay_output_dir=artifact_root / "repeat_right",
            )
        )

        md_file = artifact_root / "demo.md"
        md_file.write_text("# Demo\n\n- first\n\nalpha beta\n", encoding="utf-8")
        md_run_dir = artifact_root / "markdown_source"
        run_controlled_workflow_v1(spec=cast("Any", _markdown_spec(md_run_dir, md_file)))
        md_manifest = read_controlled_workflow_manifest_v1(run_dir=md_run_dir)
        markdown_replay = replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe4_md",
                source_workflow_run_id=md_manifest["workflow_run_id"],
                workflow_id=md_manifest["workflow_id"],
                source_run_dir=md_run_dir,
                replay_output_dir=artifact_root / "markdown_replay",
            )
        )

        missing_spec_dir = artifact_root / "missing_spec_source"
        run_controlled_workflow_v1(spec=cast("Any", _direct_spec(missing_spec_dir)))
        (missing_spec_dir / "controlled_workflow_run_spec.json").unlink()
        missing_spec = replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe4_missing_spec",
                source_workflow_run_id="wf_run_pipe4_direct",
                workflow_id="wf_pipe4_direct",
                source_run_dir=missing_spec_dir,
                replay_output_dir=artifact_root / "missing_spec_replay",
            )
        )

        corrupt_dir = artifact_root / "corrupt_source"
        run_controlled_workflow_v1(spec=cast("Any", _direct_spec(corrupt_dir)))
        corrupt_result = cast(
            "dict[str, object]",
            json.loads(
                (corrupt_dir / "controlled_workflow_result.json").read_text(encoding="utf-8")
            ),
        )
        corrupt_result["error_message"] = "tampered"
        _rewrite_json(corrupt_dir / "controlled_workflow_result.json", corrupt_result)
        corrupt_replay = replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe4_corrupt",
                source_workflow_run_id="wf_run_pipe4_direct",
                workflow_id="wf_pipe4_direct",
                source_run_dir=corrupt_dir,
                replay_output_dir=artifact_root / "corrupt_replay",
            )
        )

        live_dir = artifact_root / "live_source"
        run_controlled_workflow_v1(spec=cast("Any", _direct_spec(live_dir)))
        live_manifest_path = live_dir / "controlled_workflow_manifest.json"
        live_result_path = live_dir / "controlled_workflow_result.json"
        live_manifest = cast(
            "dict[str, object]",
            json.loads(live_manifest_path.read_text(encoding="utf-8")),
        )
        live_result = cast(
            "dict[str, object]",
            json.loads(live_result_path.read_text(encoding="utf-8")),
        )
        live_manifest["provider_mode"] = "openai_compatible"
        cast("dict[str, object]", live_result["manifest"])["provider_mode"] = "openai_compatible"
        _rewrite_json(live_manifest_path, live_manifest)
        _rewrite_json(live_result_path, live_result)
        live_replay = replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe4_live",
                source_workflow_run_id="wf_run_pipe4_direct",
                workflow_id="wf_pipe4_direct",
                source_run_dir=live_dir,
                replay_output_dir=artifact_root / "live_replay",
            )
        )

        complete_resume = decide_controlled_workflow_resume_v1(
            request=default_workflow_run_resume_request_v1(
                resume_id="resume_pipe4_complete",
                source_workflow_run_id=manifest["workflow_run_id"],
                workflow_id=manifest["workflow_id"],
                source_run_dir=direct_run_dir,
            )
        )

        failed_resume_dir = artifact_root / "failed_resume"
        run_controlled_workflow_v1(spec=cast("Any", _direct_spec(failed_resume_dir)))
        _make_failed_evidence(failed_resume_dir)
        partial_resume = decide_controlled_workflow_resume_v1(
            request=default_workflow_run_resume_request_v1(
                resume_id="resume_pipe4_failed",
                source_workflow_run_id="wf_run_pipe4_direct",
                workflow_id="wf_pipe4_direct",
                source_run_dir=failed_resume_dir,
            )
        )
        blocked_resume = decide_controlled_workflow_resume_v1(
            request=cast(
                "Any",
                {
                    "schema_version": 1,
                    "resume_id": "resume_pipe4_live",
                    "source_workflow_run_id": "wf_run_pipe4_direct",
                    "workflow_id": "wf_pipe4_direct",
                    "source_run_dir": str(direct_run_dir),
                    "allow_partial_resume": True,
                    "allow_network": True,
                    "allow_credentials": False,
                    "allow_live_remote": False,
                },
            )
        )

        with tempfile.TemporaryDirectory(prefix="pipe4_pipe3_compat_") as pipe3_tmp:
            pipe3_report = pipe3_audit.build_report(out_dir=Path(pipe3_tmp))

        return {
            "repository": "Zephyr-dev",
            "phase": "P6K-PIPE4",
            "previous_head_sha": PREVIOUS_HEAD_SHA,
            "workflow_run_replay_contracts_added": True,
            "manifest_store_added": True,
            "replay_runner_added": True,
            "resume_decision_added": True,
            "controlled_run_spec_persisted": (
                direct_run_dir / "controlled_workflow_run_spec.json"
            ).exists(),
            "full_workflow_runtime_added": False,
            "dag_execution_added": False,
            "multi_lane_execution_added": False,
            "retry_engine_added": False,
            "artifact_registry_added": False,
            "cloud_runtime_added": False,
            "source_connector_platform_added": False,
            "live_provider_call_added": False,
            "live_vector_db_call_added": False,
            "network_call_in_ordinary_tests": False,
            "dependency_changed": False,
            "uv_lock_changed": False,
            "compiled_workflow_executable_changed": False,
            "manifest_store_read_ok": (
                direct_result["status"] == "success" and manifest["status"] == "success"
            ),
            "manifest_verification_ok": verification["ok"] is True,
            "evidence_bundle_ok": bool(bundle["evidence_refs"]) and bool(bundle["bundle_sha256"]),
            "direct_chunks_local_vector_replay_ok": direct_replay["status"] == "success"
            and direct_replay["deterministic_match"] is True,
            "markdown_fake_remote_replay_ok": markdown_replay["status"] == "success"
            and markdown_replay["deterministic_match"] is True,
            "missing_run_spec_rejected": missing_spec["replay_executed"] is False
            and missing_spec["error_code"] == "missing_run_spec",
            "live_provider_destination_replay_rejected": live_replay["replay_executed"] is False,
            "corrupt_manifest_rejected": corrupt_replay["replay_executed"] is False
            and corrupt_replay["error_code"] == "corrupt_evidence",
            "resume_already_complete_decision_ok": complete_resume["eligible"] is False
            and complete_resume["reason_code"] == "already_complete",
            "resume_partial_decision_only_ok": partial_resume["eligible"] is True
            and partial_resume["decision"] == "eligible_decision_only"
            and partial_resume["executable_now"] is False,
            "resume_live_network_rejected": blocked_resume["eligible"] is False
            and blocked_resume["reason_code"] == "live_or_network_not_allowed",
            "deterministic_repeat_ok": left_repeat["status"] == "success"
            and right_repeat["status"] == "success"
            and left_repeat["replay_result_sha256"] == right_repeat["replay_result_sha256"]
            and left_repeat["replay_stage_result_sha256"]
            == right_repeat["replay_stage_result_sha256"],
            "pipe3_compatibility": pipe3_report["direct_chunks_to_local_vector_ok"] is True
            and pipe3_report["controlled_manifest_written"] is True,
            "pipe1_pipe2_src1_src2_compatibility": pipe3_report["pipe1_compatibility"] is True
            and pipe3_report["pipe2_compatibility"] is True
            and pipe3_report["src1_compatibility"] is True
            and pipe3_report["src2_compatibility"] is True,
            "no_bulky_pipe4_artifacts": out_dir is None,
            "runtime_behavior_changed": True,
            "base_changed": False,
            "commercial_logic_added": False,
            "recommended_next_phase": "P6K-PIPE5 artifact registry / run lineage boundary",
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="P6K-PIPE4 workflow run replay audit")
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
