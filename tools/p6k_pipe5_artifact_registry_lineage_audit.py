from __future__ import annotations

import argparse
import importlib
import json
import shutil
import tempfile
from pathlib import Path
from typing import Any, cast

from zephyr_core.contracts.v2 import (
    build_artifact_registry_sha256_v1,
    query_artifact_lineage_v1,
    validate_artifact_registry_index_v1,
)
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

PREVIOUS_HEAD_SHA = "cb62ca2c7acd8c60bcd5e944088bedfd2e8df8f3"

_TEXT_SHA_ALPHA = "0d4532c501d106999188898d13cfe7d39934f3d0656139e439f60a5768b755a5"
_TEXT_SHA_BETA = "89008f9b100067b42681d013279bb1f10df134902dd5ef7cb6caf42505d57dd3"


def _import_audit_module(module_name: str) -> Any:
    if __package__ in {None, ""}:
        return importlib.import_module(module_name)
    return importlib.import_module(f"tools.{module_name}")


pipe4_audit = _import_audit_module("p6k_pipe4_workflow_run_replay_audit")


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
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


def build_report(*, out_dir: Path | None = None) -> dict[str, object]:
    if out_dir is not None and out_dir.exists():
        shutil.rmtree(out_dir)

    with tempfile.TemporaryDirectory(prefix="pipe5_audit_") as temp_root:
        artifact_root = out_dir if out_dir is not None else Path(temp_root)
        artifact_root.mkdir(parents=True, exist_ok=True)

        source_run_dir = artifact_root / "source_run"
        run_controlled_workflow_v1(
            spec=cast(
                "Any",
                _direct_spec(
                    source_run_dir,
                    workflow_run_id="wf_run_pipe5_source",
                    workflow_id="wf_pipe5_source",
                ),
            )
        )
        source_registry_dir = artifact_root / "registry_source"
        source_build = build_artifact_registry_from_run_dirs_v1(
            request=default_artifact_registry_build_request_v1(
                registry_id="registry_pipe5_source",
                workflow_id="wf_pipe5_source",
                run_dirs=[source_run_dir],
                output_dir=source_registry_dir,
            )
        )
        source_registry = read_artifact_registry_index_v1(output_dir=source_registry_dir)
        source_verification = verify_artifact_registry_files_v1(output_dir=source_registry_dir)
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
        final_artifact_id = source_registry["run_lineages"][0]["final_artifact_ids"][0]
        parents = query_artifact_lineage_v1(
            registry=source_registry,
            query={
                "schema_version": 1,
                "query_id": "query_source_parents",
                "registry_id": "registry_pipe5_source",
                "query_kind": "parents_of_artifact",
                "workflow_run_id": None,
                "artifact_id": final_artifact_id,
                "artifact_kind": None,
            },
        )
        source_manifest_artifact_id = source_registry["run_lineages"][0]["root_artifact_ids"][0]
        children = query_artifact_lineage_v1(
            registry=source_registry,
            query={
                "schema_version": 1,
                "query_id": "query_source_children",
                "registry_id": "registry_pipe5_source",
                "query_kind": "children_of_artifact",
                "workflow_run_id": None,
                "artifact_id": source_manifest_artifact_id,
                "artifact_kind": None,
            },
        )

        replay_result = replay_controlled_workflow_run_v1(
            request=default_workflow_run_replay_request_v1(
                replay_id="replay_pipe5_source",
                source_workflow_run_id="wf_run_pipe5_source",
                workflow_id="wf_pipe5_source",
                source_run_dir=source_run_dir,
                replay_output_dir=artifact_root / "replay_run",
            )
        )
        replay_registry_dir = artifact_root / "registry_replay"
        replay_build = build_artifact_registry_from_run_dirs_v1(
            request=default_artifact_registry_build_request_v1(
                registry_id="registry_pipe5_replay",
                workflow_id="wf_pipe5_source",
                run_dirs=[source_run_dir, artifact_root / "replay_run"],
                output_dir=replay_registry_dir,
            )
        )
        replay_registry = read_artifact_registry_index_v1(output_dir=replay_registry_dir)
        replay_verification = verify_artifact_registry_files_v1(output_dir=replay_registry_dir)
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

        md_file = artifact_root / "demo.md"
        md_file.write_text("# Demo\n\n- first\n\nalpha beta\n", encoding="utf-8")
        markdown_run_dir = artifact_root / "markdown_run"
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
        markdown_registry_dir = artifact_root / "registry_md"
        markdown_build = build_artifact_registry_from_run_dirs_v1(
            request=default_artifact_registry_build_request_v1(
                registry_id="registry_pipe5_md",
                workflow_id="wf_pipe5_md",
                run_dirs=[markdown_run_dir],
                output_dir=markdown_registry_dir,
            )
        )
        markdown_registry = read_artifact_registry_index_v1(output_dir=markdown_registry_dir)
        markdown_verification = verify_artifact_registry_files_v1(output_dir=markdown_registry_dir)

        missing_optional_run_dir = artifact_root / "markdown_run_missing_optional"
        shutil.copytree(markdown_run_dir, missing_optional_run_dir)
        (missing_optional_run_dir / "partition" / "file_partition_manifest.json").unlink()
        missing_optional_build = build_artifact_registry_from_run_dirs_v1(
            request=default_artifact_registry_build_request_v1(
                registry_id="registry_pipe5_md_missing",
                workflow_id="wf_pipe5_md",
                run_dirs=[missing_optional_run_dir],
                output_dir=artifact_root / "registry_md_missing",
                allow_missing_optional_evidence=True,
            )
        )

        invalid_request = build_artifact_registry_from_run_dirs_v1(
            request=cast(
                "Any",
                {
                    "schema_version": 1,
                    "registry_id": "registry_pipe5_invalid",
                    "workflow_id": "wf_pipe5_source",
                    "run_dirs": [str(source_run_dir)],
                    "output_dir": str(artifact_root / "registry_invalid"),
                    "include_replay_links": True,
                    "allow_missing_optional_evidence": True,
                    "allow_network": True,
                    "allow_credentials": False,
                    "allow_live_remote": False,
                },
            )
        )

        corrupt_registry_dir = artifact_root / "registry_corrupt"
        shutil.copytree(source_registry_dir, corrupt_registry_dir)
        corrupt_registry_path = corrupt_registry_dir / "artifact_registry.json"
        corrupt_payload = json.loads(corrupt_registry_path.read_text(encoding="utf-8"))
        corrupt_payload["workflow_run_ids"] = ["wf_run_pipe5_tampered"]
        _write_json(corrupt_registry_path, corrupt_payload)
        corrupt_verification = verify_artifact_registry_files_v1(output_dir=corrupt_registry_dir)

        duplicate_payload = cast("dict[str, object]", json.loads(json.dumps(source_registry)))
        duplicate_artifacts = cast("list[dict[str, object]]", duplicate_payload["artifacts"])
        duplicate_artifacts.append(dict(duplicate_artifacts[0]))
        duplicate_ids_rejected = False
        try:
            validate_artifact_registry_index_v1(duplicate_payload)
        except ValueError:
            duplicate_ids_rejected = True

        deterministic_left = build_artifact_registry_from_run_dirs_v1(
            request=default_artifact_registry_build_request_v1(
                registry_id="registry_pipe5_repeat",
                workflow_id="wf_pipe5_source",
                run_dirs=[source_run_dir],
                output_dir=artifact_root / "registry_repeat_left",
            )
        )
        deterministic_right = build_artifact_registry_from_run_dirs_v1(
            request=default_artifact_registry_build_request_v1(
                registry_id="registry_pipe5_repeat",
                workflow_id="wf_pipe5_source",
                run_dirs=[source_run_dir],
                output_dir=artifact_root / "registry_repeat_right",
            )
        )

        with tempfile.TemporaryDirectory(prefix="pipe5_pipe4_compat_") as pipe4_tmp:
            pipe4_report = pipe4_audit.build_report(out_dir=Path(pipe4_tmp))

        left_registry = deterministic_left["registry_index"]
        right_registry = deterministic_right["registry_index"]
        deterministic_repeat_ok = (
            left_registry is not None
            and right_registry is not None
            and left_registry["registry_sha256"] == right_registry["registry_sha256"]
            and left_registry["run_lineages"][0]["lineage_sha256"]
            == right_registry["run_lineages"][0]["lineage_sha256"]
            and build_artifact_registry_sha256_v1(registry=left_registry)
            == build_artifact_registry_sha256_v1(registry=right_registry)
        )

        return {
            "repository": "Zephyr-dev",
            "phase": "P6K-PIPE5",
            "previous_head_sha": PREVIOUS_HEAD_SHA,
            "artifact_registry_contracts_added": True,
            "lineage_policy_added": True,
            "artifact_registry_store_added": True,
            "run_lineage_indexer_added": True,
            "database_registry_added": False,
            "object_storage_backend_added": False,
            "artifact_payload_copy_added": False,
            "full_workflow_runtime_added": False,
            "dag_execution_added": False,
            "multi_lane_execution_added": False,
            "retry_engine_added": False,
            "partial_resume_executor_added": False,
            "cloud_runtime_added": False,
            "source_connector_platform_added": False,
            "live_provider_call_added": False,
            "live_vector_db_call_added": False,
            "network_call_in_ordinary_tests": False,
            "dependency_changed": False,
            "uv_lock_changed": False,
            "compiled_workflow_executable_changed": False,
            "registry_from_source_run_ok": source_build["status"] == "success"
            and source_build["artifact_count"] > 0
            and source_build["edge_count"] > 0
            and source_build["run_lineage_count"] == 1,
            "registry_from_source_and_replay_ok": replay_build["status"] == "success"
            and replay_build["run_lineage_count"] == 2
            and replay_result["status"] == "success",
            "markdown_fake_remote_registry_ok": markdown_build["status"] == "success"
            and markdown_verification["ok"] is True
            and any(
                artifact["artifact_path"] == "partition/file_partition_manifest.json"
                for artifact in markdown_registry["artifacts"]
            ),
            "replay_link_indexed": replay_links["ok"] is True
            and bool(replay_links["result_edge_ids"]),
            "artifact_registry_written": (source_registry_dir / "artifact_registry.json").exists()
            and (replay_registry_dir / "artifact_registry.json").exists(),
            "run_lineage_written": (source_registry_dir / "run_lineage.json").exists()
            and (replay_registry_dir / "run_lineage.json").exists(),
            "registry_verification_ok": source_verification["ok"] is True
            and replay_verification["ok"] is True
            and markdown_verification["ok"] is True,
            "query_artifacts_by_run_ok": by_run["ok"] is True
            and bool(by_run["result_artifact_ids"]),
            "query_parents_children_ok": parents["ok"] is True
            and bool(parents["result_edge_ids"])
            and children["ok"] is True
            and bool(children["result_edge_ids"]),
            "corrupt_registry_rejected": corrupt_verification["ok"] is False,
            "duplicate_ids_rejected": duplicate_ids_rejected,
            "missing_optional_evidence_allowed": missing_optional_build["status"] == "partial"
            and "missing_optional_partition_manifest"
            in str(missing_optional_build.get("metadata", {})),
            "network_credentials_live_flags_rejected": invalid_request["status"] == "failed"
            and invalid_request["error_code"] == "invalid_build_request",
            "deterministic_repeat_ok": deterministic_repeat_ok,
            "pipe3_pipe4_compatibility": pipe4_report["pipe3_compatibility"] is True,
            "pipe1_pipe2_src1_src2_compatibility": (
                pipe4_report["pipe1_pipe2_src1_src2_compatibility"] is True
            ),
            "no_bulky_pipe5_artifacts": out_dir is None,
            "runtime_behavior_changed": True,
            "base_changed": False,
            "commercial_logic_added": False,
            "recommended_next_phase": ("P6K-PIPE6 failure policy / retry classification boundary"),
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="P6K-PIPE5 artifact registry and lineage audit")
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
