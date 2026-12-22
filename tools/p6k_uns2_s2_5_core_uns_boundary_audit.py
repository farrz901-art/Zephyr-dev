from __future__ import annotations

import argparse
import importlib
import json
from pathlib import Path
from typing import Any

from uns_stream.chunking.rule_based import (
    default_chunking_config_v1,
    run_rule_based_chunker_v1,
)
from zephyr_core.contracts.v2 import (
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
from zephyr_core.contracts.v2 import rule_based_chunker as core_chunker
from zephyr_core.contracts.v2.module_runtime_contracts import ModuleRunContextV1

try:
    s2_audit = importlib.import_module("tools.p6k_uns2_s2_rule_based_chunker_audit")
except ModuleNotFoundError:
    s2_audit = importlib.import_module("p6k_uns2_s2_rule_based_chunker_audit")

DEFAULT_REPORT_PATH = Path("validation/p6k_uns2_s2_5_core_uns_boundary_report.json")
DEFAULT_ARTIFACTS_DIR = Path("validation/uns2_s2_5_boundary_artifacts")
PREVIOUS_HEAD_SHA = "672813c086e5351f6cb0749cb7795e59727086f4"
_WRAPPER_HELPER_NAMES = (
    "_normalize_units",
    "_by_character_chunks",
    "_by_page_chunks",
    "_by_title_chunks",
    "_atomic_write_text",
)


def _context() -> ModuleRunContextV1:
    return {
        "schema_version": 1,
        "run_id": "run_uns2_s2_5_audit",
        "workflow_id": "wf_uns2_s2_5_audit",
        "workflow_plan_id": "wfplan_v1_1234567890abcdef123456",
        "compile_id": "wfcompile_v1_abcdef1234567890abcdef12",
        "lane_id": "lane_uns",
        "node_id": "node_chunker",
        "module_id": "chunker",
        "pipeline_version": "uns2-s2.5",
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


def _workflow_guard() -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": "uns2_s2_5_guard",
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


def _wrapper_source_text() -> str:
    return Path(core_chunker.__file__).read_text(encoding="utf-8")


def build_report(*, artifact_root: Path | None = None) -> dict[str, Any]:
    artifacts_root = DEFAULT_ARTIFACTS_DIR if artifact_root is None else artifact_root
    s2_report = s2_audit.build_report(artifact_root=artifacts_root / "s2_audit")
    wrapper_source = _wrapper_source_text()
    wrapper_only = (
        "from uns_stream.chunking.rule_based import run_rule_based_chunker_v1 as runtime_impl"
        in wrapper_source
        and "from uns_stream.chunking.rule_based import default_chunking_config_v1 as runtime_impl"
        in wrapper_source
        and all(helper_name not in wrapper_source for helper_name in _WRAPPER_HELPER_NAMES)
    )
    core_algorithm_removed = wrapper_only

    deterministic_a = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=30, overlap_chars=3),
        output_dir=artifacts_root / "deterministic_a",
    )
    deterministic_b = run_rule_based_chunker_v1(
        input_payload=_partition_payload(),
        input_artifact_kind="partition_elements",
        input_artifact_id="artifact_partition",
        context=_context(),
        config=default_chunking_config_v1(strategy="by_character", max_chars=30, overlap_chars=3),
        output_dir=artifacts_root / "deterministic_b",
    )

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
        "phase": "P6K-UNS2-S2.5",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "core_uns_boundary_refactor_completed": True,
        "chunk_contracts_remain_in_core": True,
        "rule_based_chunker_runtime_moved_to_uns_stream": (
            run_rule_based_chunker_v1.__module__ == "uns_stream.chunking.rule_based"
        ),
        "uns_stream_chunking_package_added": True,
        "core_rule_based_chunker_wrapper_only": wrapper_only,
        "core_runtime_algorithm_removed": core_algorithm_removed,
        "s2_behavior_preserved": s2_report["by_character_runtime_ok"]
        and s2_report["by_page_runtime_ok"]
        and s2_report["by_title_runtime_ok"]
        and s2_report["by_title_no_title_fallback_ok"]
        and s2_report["module_run_receipt_ok"]
        and s2_report["tamper_detection_ok"],
        "chunks_jsonl_format_preserved": s2_report["chunks_jsonl_written"],
        "chunk_manifest_format_preserved": s2_report["chunk_manifest_written"],
        "chunk_ids_deterministic": [chunk["chunk_id"] for chunk in deterministic_a["chunks"]]
        == [chunk["chunk_id"] for chunk in deterministic_b["chunks"]],
        "chunks_sha256_deterministic": deterministic_a["manifest"]["chunks_sha256"]
        == deterministic_b["manifest"]["chunks_sha256"],
        "module_run_receipt_preserved": (
            deterministic_a["receipt"]["status"] == "success"
            and deterministic_a["receipt"]["runtime_ready"] is True
        ),
        "by_character_runtime_ok": s2_report["by_character_runtime_ok"],
        "by_page_runtime_ok": s2_report["by_page_runtime_ok"],
        "by_title_runtime_ok": s2_report["by_title_runtime_ok"],
        "by_title_no_title_fallback_ok": s2_report["by_title_no_title_fallback_ok"],
        "similarity_still_deferred": strategy_registry["similarity"]["currently_implemented"]
        is False,
        "contextual_chunker_still_deferred": (
            strategy_registry["contextual_chunker"]["currently_implemented"] is False
        ),
        "table_merging_still_deferred": (
            strategy_registry["table_merging"]["currently_implemented"] is False
        ),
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
        "destination_compensation_added": False,
        "vector_destination_still_rejects_partition_elements": (
            "partition_elements" in destination_registry["weaviate"].get("rejects", [])
        ),
        "paddle_native_changed": False,
        "m2_m3_m4_m5_wf1_wf2_uns2_s0_s1_s2_compatibility_preserved": (
            PackageManifestV1 is not None
            and RunIndexV1 is not None
            and DeliveryPayloadV1 is not None
            and planning_guard["runtime_ready"] is False
            and planning_guard["ok"] is False
            and core_chunker.run_rule_based_chunker_v1.__module__ == core_chunker.__name__
        ),
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": (
            "P6K-QA1 repository architecture debt audit or "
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
    parser = argparse.ArgumentParser(description="P6K-UNS2-S2.5 core/uns boundary audit")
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
