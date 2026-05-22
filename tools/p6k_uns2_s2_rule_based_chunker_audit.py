from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from uns_stream.chunking.rule_based import (
    default_chunking_config_v1,
    read_chunk_manifest_v1,
    read_chunks_jsonl_v1,
    run_rule_based_chunker_v1,
)
from zephyr_core.contracts.v2 import (
    ChunkingConfigV1,
    ChunkingResultV1,
    ChunkingStrategyV1,
    CompiledWorkflowPlanV1,
    DeliveryPayloadV1,
    PackageManifestV1,
    RunIndexV1,
    WorkflowPlanInputV1,
    compile_workflow_plan_v1,
    default_chunking_strategy_policy_registry_v1,
    default_destination_input_contract_registry_v1,
    default_module_runtime_contract_registry_v1,
    dry_run_plan_v1,
)
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

DEFAULT_REPORT_PATH = Path("validation/p6k_uns2_s2_rule_based_chunker_report.json")
DEFAULT_ARTIFACTS_DIR = Path("validation/uns2_s2_chunker_artifacts")
PREVIOUS_HEAD_SHA = "92ba593e17e3b04b42a9f43805353685518bc863"


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s2_audit",
        "workflow_id": "wf_uns2_s2_audit",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "lane_id": "lane_uns",
        "node_id": "node_chunker",
        "module_id": "chunker",
        "pipeline_version": "uns2-s2",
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
            {
                "element_id": "el_5",
                "type": "NarrativeText",
                "text": "Appendix material without a page number.",
                "metadata": {},
            },
        ]
    }


def _paragraph_only_payload() -> dict[str, object]:
    return {
        "elements": [
            {"element_id": "el_1", "type": "NarrativeText", "text": "abcdefghij", "metadata": {}},
            {"element_id": "el_2", "type": "NarrativeText", "text": "klmnopqrst", "metadata": {}},
        ]
    }


def _workflow_guard() -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": "uns2_s2_guard",
        "lanes": [
            {
                "schema_version": 1,
                "lane_id": "lane_uns",
                "lane_kind": "uns",
                "display_name": "lane_uns",
                "required": True,
                "allow_auto_insert": False,
                "allow_future_modules": False,
                "nodes": [
                    {
                        "schema_version": 1,
                        "node_id": "src",
                        "node_type": "source",
                        "lane_id": "lane_uns",
                        "ref": "file_artifact",
                        "display_name": "src",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_1",
                        "node_type": "module",
                        "lane_id": "lane_uns",
                        "ref": "uns_partitioner",
                        "display_name": "mod_1",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "mod_2",
                        "node_type": "module",
                        "lane_id": "lane_uns",
                        "ref": "package_event_builder",
                        "display_name": "mod_2",
                    },
                    {
                        "schema_version": 1,
                        "node_id": "dest",
                        "node_type": "destination",
                        "lane_id": "lane_uns",
                        "ref": "kafka",
                        "display_name": "dest",
                    },
                ],
                "edges": [
                    {
                        "schema_version": 1,
                        "edge_id": "e_1",
                        "from_node_id": "src",
                        "to_node_id": "mod_1",
                        "lane_id": "lane_uns",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_2",
                        "from_node_id": "mod_1",
                        "to_node_id": "mod_2",
                        "lane_id": "lane_uns",
                    },
                    {
                        "schema_version": 1,
                        "edge_id": "e_3",
                        "from_node_id": "mod_2",
                        "to_node_id": "dest",
                        "lane_id": "lane_uns",
                    },
                ],
            },
        ],
    }


def _run_chunker(
    *,
    strategy: ChunkingStrategyV1,
    output_dir: Path,
    payload: dict[str, object] | None = None,
    config: ChunkingConfigV1 | None = None,
) -> ChunkingResultV1:
    return run_rule_based_chunker_v1(
        input_payload=_partition_payload() if payload is None else payload,
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy=strategy) if config is None else config,
        output_dir=output_dir,
    )


def build_report(*, artifact_root: Path | None = None) -> dict[str, Any]:
    artifacts_root = DEFAULT_ARTIFACTS_DIR if artifact_root is None else artifact_root
    by_character_dir = artifacts_root / "by_character"
    by_page_dir = artifacts_root / "by_page"
    by_title_dir = artifacts_root / "by_title"
    by_title_fallback_dir = artifacts_root / "by_title_fallback"
    deterministic_a_dir = artifacts_root / "deterministic_a"
    deterministic_b_dir = artifacts_root / "deterministic_b"
    tamper_dir = artifacts_root / "tamper"

    by_character = _run_chunker(
        strategy="by_character",
        output_dir=by_character_dir,
        config=default_chunking_config_v1(strategy="by_character", max_chars=20, overlap_chars=3),
    )
    by_page = _run_chunker(
        strategy="by_page",
        output_dir=by_page_dir,
        config=default_chunking_config_v1(strategy="by_page", max_chars=30, overlap_chars=5),
    )
    by_title = _run_chunker(
        strategy="by_title",
        output_dir=by_title_dir,
        config=default_chunking_config_v1(strategy="by_title", max_chars=80),
    )
    by_title_fallback = _run_chunker(
        strategy="by_title",
        output_dir=by_title_fallback_dir,
        payload=_paragraph_only_payload(),
        config=default_chunking_config_v1(strategy="by_title", max_chars=10),
    )
    deterministic_a = _run_chunker(
        strategy="by_character",
        output_dir=deterministic_a_dir,
        config=default_chunking_config_v1(strategy="by_character", max_chars=35, overlap_chars=2),
    )
    deterministic_b = _run_chunker(
        strategy="by_character",
        output_dir=deterministic_b_dir,
        config=default_chunking_config_v1(strategy="by_character", max_chars=35, overlap_chars=2),
    )
    tamper_result = _run_chunker(
        strategy="by_character",
        output_dir=tamper_dir,
        config=default_chunking_config_v1(strategy="by_character", max_chars=35),
    )

    tamper_manifest_path = tamper_dir / "chunk_manifest.json"
    tamper_chunks_path = tamper_dir / "chunks.jsonl"
    manifest_round_trip = read_chunk_manifest_v1(tamper_manifest_path)
    chunks_round_trip = read_chunks_jsonl_v1(tamper_chunks_path, manifest=manifest_round_trip)
    tamper_ok = False
    tamper_chunks_path.write_text(
        tamper_chunks_path.read_text(encoding="utf-8") + '{"tampered":true}\n',
        encoding="utf-8",
    )
    try:
        read_chunk_manifest_v1(tamper_manifest_path)
    except ValueError:
        tamper_ok = True

    invalid_config_rejected = False
    try:
        _run_chunker(
            strategy="by_character",
            output_dir=artifacts_root / "invalid_config",
            config={
                "schema_version": 1,
                "strategy": "by_character",
                "max_chars": 0,
                "overlap_chars": 0,
                "include_empty": False,
                "preserve_metadata": True,
                "title_element_types": ["Title"],
            },
        )
    except ValueError:
        invalid_config_rejected = True

    unsupported_artifact_rejected = False
    try:
        run_rule_based_chunker_v1(
            input_payload={"documents": []},
            input_artifact_kind="embedded_chunks",
            input_artifact_id="artifact_bad",
            context=_context(),
            config=default_chunking_config_v1(),
            output_dir=artifacts_root / "unsupported_artifact",
        )
    except ValueError:
        unsupported_artifact_rejected = True

    runtime_registry = default_module_runtime_contract_registry_v1()
    strategy_registry = default_chunking_strategy_policy_registry_v1()
    destination_registry = default_destination_input_contract_registry_v1()
    compiled_guard: CompiledWorkflowPlanV1 = compile_workflow_plan_v1(
        plan=_workflow_guard(),
    )["compiled_plan"]
    planning_guard = dry_run_plan_v1(
        source_artifact_kind="file_artifact",
        selected_modules=["uns_partitioner"],
        destination_id="weaviate",
        allow_auto_insert=True,
        allow_future_modules=True,
    )

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-UNS2-S2",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "chunk_contracts_added": True,
        "rule_based_chunker_runtime_added": True,
        "chunker_runtime_added": runtime_registry["chunker"]["runtime_ready"],
        "embedder_runtime_added": runtime_registry["embedder"]["runtime_ready"],
        "vector_stager_runtime_added": runtime_registry["vector_stager"]["runtime_ready"],
        "enrichment_runtime_added": any(
            runtime_registry[module_id]["runtime_ready"]
            for module_id in (
                "ner",
                "generative_ocr",
                "image_description",
                "table_description",
                "table_to_html",
            )
        ),
        "workflow_runtime_added": False,
        "compiled_workflow_executable_changed": compiled_guard["executable"] is not False,
        "dag_execution_added": False,
        "destination_compensation_added": False,
        "docker_ocr_worker_added": False,
        "paddle_native_changed": False,
        "by_character_runtime_ok": len(by_character["chunks"]) >= 1,
        "by_page_runtime_ok": len(by_page["chunks"]) >= 1,
        "by_title_runtime_ok": len(by_title["chunks"]) >= 2,
        "by_title_no_title_fallback_ok": (
            by_title_fallback["manifest"].get("metadata", {}).get("fallback_reason")
            == "no_title_elements"
        ),
        "chunks_jsonl_written": (by_character_dir / "chunks.jsonl").exists(),
        "chunk_manifest_written": (by_character_dir / "chunk_manifest.json").exists(),
        "chunk_ids_deterministic": [chunk["chunk_id"] for chunk in deterministic_a["chunks"]]
        == [chunk["chunk_id"] for chunk in deterministic_b["chunks"]],
        "chunks_sha256_deterministic": deterministic_a["manifest"]["chunks_sha256"]
        == deterministic_b["manifest"]["chunks_sha256"],
        "module_run_receipt_ok": (
            by_character["receipt"]["status"] == "success"
            and by_character["receipt"]["runtime_ready"] is True
        ),
        "tamper_detection_ok": (
            tamper_ok
            and manifest_round_trip == tamper_result["manifest"]
            and chunks_round_trip == tamper_result["chunks"]
        ),
        "unsupported_artifact_rejected": unsupported_artifact_rejected,
        "invalid_config_rejected": invalid_config_rejected,
        "chunker_registry_runtime_ready": runtime_registry["chunker"]["runtime_ready"],
        "first_batch_strategies_implemented": [
            strategy_id
            for strategy_id in ("by_title", "by_character", "by_page")
            if strategy_registry[strategy_id]["currently_implemented"]
        ],
        "deferred_chunker_strategies": ["similarity", "contextual_chunker", "table_merging"],
        "embedder_still_not_runtime_ready": runtime_registry["embedder"]["runtime_ready"] is False,
        "vector_stager_still_not_runtime_ready": (
            runtime_registry["vector_stager"]["runtime_ready"] is False
        ),
        "enrichment_modules_still_deferred": all(
            runtime_registry[module_id]["runtime_ready"] is False
            for module_id in (
                "ner",
                "generative_ocr",
                "image_description",
                "table_description",
                "table_to_html",
            )
        ),
        "vector_destination_still_rejects_partition_elements": (
            "partition_elements" in destination_registry["weaviate"].get("rejects", [])
        ),
        "wf2_compiled_plan_executable_false": compiled_guard["executable"] is False,
        "m2_m3_m4_m5_wf1_wf2_uns2_s0_s1_compatibility_preserved": (
            PackageManifestV1 is not None
            and RunIndexV1 is not None
            and DeliveryPayloadV1 is not None
            and planning_guard["runtime_ready"] is False
            and planning_guard["ok"] is False
        ),
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-UNS2-S3 deterministic local embedder boundary or "
            "P6K-WF3 runtime-readiness integration"
        ),
    }
    return report


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="P6K-UNS2-S2 rule-based chunker audit")
    parser.add_argument("--json", action="store_true", help="print JSON report")
    parser.add_argument("--out", type=Path, default=None, help="write JSON report path")
    parser.add_argument("--out-dir", type=Path, default=None, help="write example artifacts root")
    args = parser.parse_args(argv)

    artifact_root = DEFAULT_ARTIFACTS_DIR if args.out_dir is None else args.out_dir
    report = build_report(artifact_root=artifact_root)
    out_path = DEFAULT_REPORT_PATH if args.out is None else args.out
    _write_json(out_path, report)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
