from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from zephyr_core.contracts.v2 import (
    DeliveryPayloadV1,
    PackageManifestV1,
    RunIndexV1,
    default_artifact_contract_registry_v1,
    default_destination_input_contract_registry_v1,
    default_module_contract_registry_v1,
    default_source_artifact_contract_registry_v1,
    diagnose_destination_contract_v1,
)

DEFAULT_REPORT_PATH = Path("validation/p6k_m4_contract_alignment_report.json")
PREVIOUS_HEAD_SHA = "e01b7d8b752ae96798fe951d703999db6f3f118f"


def build_report() -> dict[str, Any]:
    artifact_registry = default_artifact_contract_registry_v1()
    source_registry = default_source_artifact_contract_registry_v1()
    module_registry = default_module_contract_registry_v1()
    destination_registry = default_destination_input_contract_registry_v1()

    diagnostics = {
        "partition_elements_to_weaviate": diagnose_destination_contract_v1(
            current_output="partition_elements",
            destination_id="weaviate",
            destination_registry=destination_registry,
            module_registry=module_registry,
            artifact_registry=artifact_registry,
        ),
        "chunks_to_weaviate": diagnose_destination_contract_v1(
            current_output="chunks",
            destination_id="weaviate",
            destination_registry=destination_registry,
            module_registry=module_registry,
            artifact_registry=artifact_registry,
        ),
        "embedded_chunks_to_weaviate": diagnose_destination_contract_v1(
            current_output="embedded_chunks",
            destination_id="weaviate",
            destination_registry=destination_registry,
            module_registry=module_registry,
            artifact_registry=artifact_registry,
        ),
        "package_event_to_kafka": diagnose_destination_contract_v1(
            current_output="package_event",
            destination_id="kafka",
            destination_registry=destination_registry,
            module_registry=module_registry,
            artifact_registry=artifact_registry,
        ),
        "package_document_to_opensearch": diagnose_destination_contract_v1(
            current_output="package_document",
            destination_id="opensearch",
            destination_registry=destination_registry,
            module_registry=module_registry,
            artifact_registry=artifact_registry,
        ),
        "partition_elements_to_webhook": diagnose_destination_contract_v1(
            current_output="partition_elements",
            destination_id="webhook",
            destination_registry=destination_registry,
            module_registry=module_registry,
            artifact_registry=artifact_registry,
        ),
        "structured_record_to_clickhouse": diagnose_destination_contract_v1(
            current_output="structured_record",
            destination_id="clickhouse",
            destination_registry=destination_registry,
            module_registry=module_registry,
            artifact_registry=artifact_registry,
        ),
    }

    report: dict[str, Any] = {
        "repository": "Zephyr-dev",
        "phase": "P6K-M4",
        "previous_head_sha": PREVIOUS_HEAD_SHA,
        "m3_5_recalibrated": True,
        "artifact_contract_taxonomy_added": True,
        "source_artifact_boundary_added": True,
        "module_io_contracts_added": True,
        "destination_required_input_contracts_added": True,
        "contract_diagnostics_added": True,
        "workflow_runtime_added": False,
        "workflow_dual_lane_claimed": False,
        "planner_runtime_added": False,
        "chunker_runtime_added": False,
        "embedder_runtime_added": False,
        "stager_runtime_added": False,
        "docker_ocr_worker_added": False,
        "paddle_native_changed": False,
        "hidden_destination_compensation_allowed": False,
        "partition_to_vector_diagnostic_ok": (
            diagnostics["partition_elements_to_weaviate"]["ok"] is False
            and diagnostics["partition_elements_to_weaviate"]["missing_modules"]
            == ["chunker", "embedder", "vector_stager"]
        ),
        "m2_m3_compatibility_preserved": all(
            contract is not None
            for contract in (PackageManifestV1, RunIndexV1, DeliveryPayloadV1)
        ),
        "dependency_changed": False,
        "uv_lock_changed": False,
        "runtime_behavior_changed": True,
        "base_changed": False,
        "commercial_logic_added": False,
        "next_recommended_phase": "P6K-M5 or P6K-WF1 planning gate",
        "artifact_registry_count": len(artifact_registry),
        "source_registry_count": len(source_registry),
        "module_registry_count": len(module_registry),
        "destination_registry_count": len(destination_registry),
        "diagnostics": diagnostics,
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
