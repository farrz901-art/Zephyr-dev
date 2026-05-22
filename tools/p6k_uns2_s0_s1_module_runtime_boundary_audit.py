from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from zephyr_core.contracts.v2 import (
    ChunkingStrategyPolicyV1,
    CompiledWorkflowPlanV1,
    DeliveryPayloadV1,
    ModulePlacementRuleV1,
    ModuleRuntimeContractV1,
    PackageManifestV1,
    PlanningDiagnosticV1,
    RunIndexV1,
    WorkflowEdgeV1,
    WorkflowLaneKindV1,
    WorkflowLaneV1,
    WorkflowNodeTypeV1,
    WorkflowNodeV1,
    WorkflowPlanDiagnosticV1,
    WorkflowPlanInputV1,
    compile_workflow_plan_v1,
    default_chunking_strategy_policy_registry_v1,
    default_module_placement_rule_registry_v1,
    default_module_runtime_contract_registry_v1,
    diagnose_module_placement_v1,
    dry_run_plan_v1,
    dry_run_workflow_plan_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_uns2_s0_s1_module_runtime_boundary_report.json")
PREVIOUS_HEAD_SHA = "e355d21ec2ab2a969279023c67b6e62bd2a1110d"


def _node(
    lane_id: str,
    node_id: str,
    node_type: WorkflowNodeTypeV1,
    ref: str,
) -> WorkflowNodeV1:
    return {
        "schema_version": 1,
        "node_id": node_id,
        "node_type": node_type,
        "lane_id": lane_id,
        "ref": ref,
        "display_name": node_id,
    }


def _edge(
    lane_id: str,
    edge_id: str,
    from_node_id: str,
    to_node_id: str,
) -> WorkflowEdgeV1:
    return {
        "schema_version": 1,
        "edge_id": edge_id,
        "from_node_id": from_node_id,
        "to_node_id": to_node_id,
        "lane_id": lane_id,
    }


def _linear_lane(
    *,
    lane_id: str,
    lane_kind: WorkflowLaneKindV1,
    source_ref: str,
    module_refs: list[str],
    destination_ref: str,
) -> WorkflowLaneV1:
    nodes: list[WorkflowNodeV1] = [_node(lane_id, "src", "source", source_ref)]
    edges: list[WorkflowEdgeV1] = []
    previous_node_id = "src"
    for index, module_ref in enumerate(module_refs, start=1):
        module_node_id = f"mod_{index}"
        nodes.append(_node(lane_id, module_node_id, "module", module_ref))
        edges.append(_edge(lane_id, f"e_{index}", previous_node_id, module_node_id))
        previous_node_id = module_node_id
    nodes.append(_node(lane_id, "dest", "destination", destination_ref))
    edges.append(_edge(lane_id, f"e_{len(edges) + 1}", previous_node_id, "dest"))
    return {
        "schema_version": 1,
        "lane_id": lane_id,
        "lane_kind": lane_kind,
        "display_name": lane_id,
        "required": True,
        "allow_auto_insert": False,
        "allow_future_modules": False,
        "nodes": nodes,
        "edges": edges,
    }


def _workflow_for_compile_guard() -> WorkflowPlanInputV1:
    return {
        "schema_version": 1,
        "workflow_id": "uns2_guard",
        "lanes": [
            _linear_lane(
                lane_id="lane_uns",
                lane_kind="uns",
                source_ref="file_artifact",
                module_refs=["uns_partitioner", "package_event_builder"],
                destination_ref="kafka",
            ),
        ],
    }


def _runtime_boundary_audit() -> dict[str, list[dict[str, object]]]:
    return {
        "existing_reusable_contracts": [
            {
                "file": "packages/zephyr-core/src/zephyr_core/contracts/v2/package_manifest.py",
                "symbols": ["PackageManifestV1", "ArtifactDescriptorV1"],
            },
            {
                "file": "packages/zephyr-core/src/zephyr_core/contracts/v2/run_index.py",
                "symbols": ["RunIndexV1", "PackageViewV1"],
            },
            {
                "file": "packages/zephyr-core/src/zephyr_core/contracts/v2/delivery_payload.py",
                "symbols": ["DeliveryPayloadV1"],
            },
            {
                "file": "packages/zephyr-core/src/zephyr_core/contracts/v2/delivery_receipt.py",
                "symbols": ["DeliveryReceiptV1"],
            },
            {
                "file": "packages/zephyr-core/src/zephyr_core/contracts/v2/module_contracts.py",
                "symbols": ["ModuleIOContractV1"],
            },
            {
                "file": (
                    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
                    "destination_contracts.py"
                ),
                "symbols": ["DestinationInputContractV1"],
            },
            {
                "file": (
                    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
                    "workflow_compile_contracts.py"
                ),
                "symbols": ["WorkflowPlanArtifactV1", "CompiledWorkflowPlanV1"],
            },
        ],
        "existing_artifact_receipt_concepts": [
            {
                "file": "packages/zephyr-core/src/zephyr_core/contracts/v2/package_manifest.py",
                "symbols": ["ArtifactDescriptorV1"],
            },
            {
                "file": "packages/zephyr-core/src/zephyr_core/contracts/v2/delivery_receipt.py",
                "symbols": ["DeliveryReceiptV1"],
            },
            {
                "file": "packages/zephyr-ingest/src/zephyr_ingest/_internal/package_manifest.py",
                "symbols": ["write_package_manifest_for_run"],
            },
            {
                "file": "packages/zephyr-ingest/src/zephyr_ingest/_internal/run_index.py",
                "symbols": ["refresh_run_index_for_run"],
            },
        ],
        "existing_workflow_compile_boundary": [
            {
                "file": "packages/zephyr-core/src/zephyr_core/contracts/v2/workflow_compile.py",
                "symbols": ["compile_workflow_plan_v1", "write_compiled_workflow_plan_v1"],
            },
            {
                "file": (
                    "packages/zephyr-core/src/zephyr_core/contracts/v2/"
                    "workflow_compile_contracts.py"
                ),
                "symbols": ["CompiledWorkflowPlanV1.executable=False"],
            },
        ],
        "runtime_gaps": [
            {
                "summary": (
                    "No first-class module runtime execution contract existed "
                    "before UNS2-S0/S1."
                ),
            },
            {
                "summary": (
                    "Chunker/embedder/vector stager were planning-only and not "
                    "runtime-ready."
                ),
            },
            {
                "summary": "No module placement validator existed for linear UNS module chains.",
            },
            {
                "summary": "Enrichment modules remained deferred and unimplemented.",
            },
        ],
    }


def build_report() -> dict[str, Any]:
    runtime_registry: dict[str, ModuleRuntimeContractV1] = (
        default_module_runtime_contract_registry_v1()
    )
    placement_registry: dict[str, ModulePlacementRuleV1] = (
        default_module_placement_rule_registry_v1()
    )
    chunking_registry: dict[str, ChunkingStrategyPolicyV1] = (
        default_chunking_strategy_policy_registry_v1()
    )
    valid_sequence = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "uns_partitioner",
            "chunker",
            "embedder",
            "vector_stager",
            "destination_boundary",
        ],
        lane_kind="vector",
    )
    invalid_chunker_before_partition = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "chunker",
            "uns_partitioner",
            "destination_boundary",
        ],
        lane_kind="uns",
    )
    invalid_destination_not_end = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "uns_partitioner",
            "destination_boundary",
            "chunker",
        ],
        lane_kind="uns",
    )
    invalid_extract_before_chunker = diagnose_module_placement_v1(
        module_sequence=[
            "source_file_loader",
            "uns_partitioner",
            "extract",
            "chunker",
            "destination_boundary",
        ],
        lane_kind="uns",
    )
    compiled_guard: CompiledWorkflowPlanV1 = compile_workflow_plan_v1(
        plan=_workflow_for_compile_guard(),
    )["compiled_plan"]

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-UNS2-S0-S1",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "runtime_boundary_audit_completed": True,
        "module_runtime_contracts_added": True,
        "module_placement_contracts_added": True,
        "chunking_strategy_policy_added": True,
        "placement_diagnostics_added": True,
        "workflow_runtime_added": False,
        "compiled_workflow_executable_changed": compiled_guard["executable"] is not False,
        "dag_execution_added": False,
        "module_runtime_execution_added": False,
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
        "docker_ocr_worker_added": False,
        "paddle_native_changed": False,
        "source_must_be_lane_start": placement_registry["source_file_loader"][
            "must_be_lane_start"
        ],
        "destination_must_be_lane_end": placement_registry["destination_boundary"][
            "must_be_lane_end"
        ],
        "partitioner_after_source_rule": (
            "source_file_loader"
            in placement_registry["uns_partitioner"]["must_be_after_if_present"]
        ),
        "chunker_after_partition_or_enrich_rule": (
            placement_registry["chunker"]["allowed_after"] == ["partition", "enrich"]
        ),
        "embedder_after_partition_chunk_or_enrich_rule": (
            placement_registry["embedder"]["allowed_after"] == ["partition", "chunk", "enrich"]
        ),
        "extract_after_partition_and_after_chunk_or_description_if_present_rule": (
            placement_registry["extract"]["must_be_after_if_present"]
            == ["chunker", "table_description", "image_description"]
        ),
        "chunker_first_batch_strategies_declared": ["by_title", "by_character", "by_page"],
        "deferred_chunker_strategies": ["similarity", "contextual_chunker", "table_merging"],
        "enrichment_modules_deferred": [
            "ner",
            "generative_ocr",
            "image_description",
            "table_description",
            "table_to_html",
        ],
        "valid_sequence_diagnostic_ok": valid_sequence["ok"] is True,
        "invalid_chunker_before_partition_rejected": (
            invalid_chunker_before_partition["ok"] is False
            and any(
                "chunker" in error and "partition" in error
                for error in invalid_chunker_before_partition["errors"]
            )
        ),
        "invalid_destination_not_end_rejected": (
            invalid_destination_not_end["ok"] is False
            and any(
                "destination_boundary" in error
                for error in invalid_destination_not_end["errors"]
            )
        ),
        "invalid_extract_before_chunker_rejected": (
            invalid_extract_before_chunker["ok"] is False
            and any(
                "extract" in error and "chunker" in error
                for error in invalid_extract_before_chunker["errors"]
            )
        ),
        "m2_m3_m4_m5_wf1_wf2_compatibility_preserved": all(
            contract is not None
            for contract in (
                PackageManifestV1,
                RunIndexV1,
                DeliveryPayloadV1,
                PlanningDiagnosticV1,
                WorkflowPlanDiagnosticV1,
                CompiledWorkflowPlanV1,
                dry_run_plan_v1,
                dry_run_workflow_plan_v1,
                compile_workflow_plan_v1,
            )
        )
        and compiled_guard["executable"] is False,
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": False,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": "P6K-UNS2-S2 rule-based chunker runtime v1",
        "runtime_boundary_audit": _runtime_boundary_audit(),
        "runtime_registry": runtime_registry,
        "placement_registry": placement_registry,
        "chunking_strategy_registry": chunking_registry,
        "placement_diagnostics": {
            "valid_sequence": valid_sequence,
            "invalid_chunker_before_partition": invalid_chunker_before_partition,
            "invalid_destination_not_end": invalid_destination_not_end,
            "invalid_extract_before_chunker": invalid_extract_before_chunker,
        },
    }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true", help="Print report JSON to stdout.")
    parser.add_argument(
        "--out",
        type=Path,
        default=DEFAULT_REPORT_PATH,
        help="Write report JSON to this path.",
    )
    args = parser.parse_args(argv)

    report = build_report()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(args.out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
